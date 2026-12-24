use crate::auth;
use crate::channels::{classify_http_status, classify_reqwest_error, ChannelSendError};
use crate::config::Config;
use crate::db::{self, Db, OutboxRow};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_128_GCM};
use ring::agreement::{agree_ephemeral, EphemeralPrivateKey, UnparsedPublicKey, ECDH_P256};
use ring::hkdf::{KeyType, Salt, HKDF_SHA256};
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{EcdsaKeyPair, KeyPair, ECDSA_P256_SHA256_FIXED_SIGNING};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const WEB_PUSH_KV_NS: &str = "web_push";
const MAX_PLAINTEXT_BYTES: usize = 3900;
const RECORD_SIZE: u32 = 4096;
const VAPID_EXP_SECS: u64 = 12 * 60 * 60;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VapidKeyPair {
    pub pkcs8_b64: String,
    pub public_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredSubscription {
    pub id: String,
    pub endpoint: String,
    pub p256dh: String,
    pub auth: String,
    pub label: String,
    pub created_at: i64,
}

struct HkdfLen(usize);

impl KeyType for HkdfLen {
    fn len(&self) -> usize {
        self.0
    }
}

fn build_pinned_push_client(
    endpoint_url: &reqwest::Url,
    validated_addrs: &[SocketAddr],
) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none());
    if let Some(host_raw) = endpoint_url.host_str() {
        let host = host_raw.trim_start_matches('[').trim_end_matches(']');
        if host.parse::<IpAddr>().is_err() && !validated_addrs.is_empty() {
            builder = builder.resolve_to_addrs(host, validated_addrs);
        }
    }
    builder
        .build()
        .map_err(|e| format!("Failed to build pinned Web Push HTTP client: {e}"))
}

pub fn vapid_kv_key(tenant_id: &str) -> String {
    format!("web_push:vapid:{tenant_id}")
}

pub fn sub_kv_key(tenant_id: &str, sub_id: &str) -> String {
    format!("web_push:sub:{tenant_id}:{sub_id}")
}

pub fn subscription_id(endpoint: &str) -> String {
    let hash = auth::sha256_hex(endpoint.trim());
    hash[..16].to_string()
}

pub fn decode_b64url(raw: &str) -> Result<Vec<u8>, String> {
    let trimmed = raw.trim().trim_end_matches('=');
    if trimmed.is_empty() {
        return Err("Base64url value is empty".into());
    }
    URL_SAFE_NO_PAD
        .decode(trimmed)
        .map_err(|e| format!("Invalid base64url encoding: {e}"))
}

pub fn validate_subscription_keys(p256dh: &str, auth_b64: &str) -> Result<([u8; 65], [u8; 16]), String> {
    let pub_bytes = decode_b64url(p256dh).map_err(|e| format!("Invalid p256dh key: {e}"))?;
    if pub_bytes.len() != 65 || pub_bytes[0] != 0x04 {
        return Err("p256dh must decode to a 65-byte uncompressed P-256 public key (0x04 prefix)".into());
    }
    let auth_bytes = decode_b64url(auth_b64).map_err(|e| format!("Invalid auth secret: {e}"))?;
    if auth_bytes.len() != 16 {
        return Err("auth must decode to 16 bytes".into());
    }
    let mut pub_arr = [0u8; 65];
    pub_arr.copy_from_slice(&pub_bytes);
    let mut auth_arr = [0u8; 16];
    auth_arr.copy_from_slice(&auth_bytes);
    Ok((pub_arr, auth_arr))
}

fn is_disallowed_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, d] = ip.octets();
    ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_unspecified()
        || ip.is_multicast()
        // Shared Address Space / CGNAT (100.64.0.0/10)
        || (a == 100 && (64..=127).contains(&b))
        // IETF Protocol Assignments (192.0.0.0/24)
        || (a == 192 && b == 0 && c == 0)
        // Benchmarking (198.18.0.0/15)
        || (a == 198 && (b == 18 || b == 19))
        // Reserved / Future use (240.0.0.0/4) or 0.0.0.0/8
        || a == 0
        || a >= 240
        // Explicit cloud metadata endpoint safeguard (already covered by link-local)
        || (a == 169 && b == 254 && c == 169 && d == 254)
}

fn is_disallowed_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_disallowed_ipv4(v4);
    }
    let segs = ip.segments();
    let seg0 = segs[0];
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        // IPv4-compatible deprecated ::/96
        || segs[0..6] == [0, 0, 0, 0, 0, 0]
        // IPv4-translated ::ffff:0:0:0/96
        || segs[0..6] == [0, 0, 0, 0, 0xffff, 0]
        // NAT64 Well-Known Prefix 64:ff9b::/96 (RFC 6052)
        || (segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2] == 0 && segs[3] == 0 && segs[4] == 0 && segs[5] == 0)
        // NAT64 Local-Use Prefix 64:ff9b:1::/48 (RFC 8215)
        || (segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2] == 0x0001)
        // 6to4 2002::/16 (RFC 3056)
        || seg0 == 0x2002
        // Teredo 2001:0000::/32 (RFC 4380)
        || (seg0 == 0x2001 && segs[1] == 0x0000)
        // Discard-only 100::/64 (RFC 6666)
        || (seg0 == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0)
        // Benchmarking 2001:2::/48 (RFC 5180)
        || (seg0 == 0x2001 && segs[1] == 0x0002 && segs[2] == 0x0000)
        // Documentation 2001:db8::/32 (RFC 3849) & 3fff::/20 (RFC 9637)
        || (seg0 == 0x2001 && segs[1] == 0x0db8)
        || (seg0 == 0x3fff && (segs[1] & 0xf000) == 0)
        // Unique local addresses fc00::/7
        || (seg0 & 0xfe00) == 0xfc00
        // Link-local fe80::/10
        || (seg0 & 0xffc0) == 0xfe80
        // Site-local deprecated fec0::/10
        || (seg0 & 0xffc0) == 0xfec0
}

pub fn is_disallowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_disallowed_ipv4(v4),
        IpAddr::V6(v6) => is_disallowed_ipv6(v6),
    }
}

fn is_test_loopback_allowed(url: &reqwest::Url) -> bool {
    #[cfg(test)]
    {
        url.scheme() == "http"
            && url.username().is_empty()
            && url.password().is_none()
            && url.host_str() == Some("127.0.0.1")
    }
    #[cfg(not(test))]
    {
        let _ = url;
        false
    }
}

pub fn validate_endpoint_syntax(endpoint: &str) -> Result<reqwest::Url, String> {
    let trimmed = endpoint.trim();
    if trimmed.is_empty() || trimmed.len() > 2048 || trimmed.chars().any(char::is_control) {
        return Err("Push endpoint URL is invalid".into());
    }
    let url = reqwest::Url::parse(trimmed).map_err(|_| "Push endpoint must be a valid URL".to_string())?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("Push endpoint must not include credentials".into());
    }
    let test_loopback = is_test_loopback_allowed(&url);
    if url.scheme() != "https" && !test_loopback {
        return Err("Push endpoint must use https://".into());
    }
    let Some(host_raw) = url.host_str() else {
        return Err("Push endpoint must include a host".into());
    };
    if test_loopback {
        return Ok(url);
    }
    let host_unbracketed = host_raw.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = host_unbracketed.parse::<IpAddr>() {
        if is_disallowed_ip(ip) {
            return Err("Push endpoint cannot target private, loopback, or metadata IP addresses".into());
        }
        return Ok(url);
    }
    let lower = host_unbracketed.trim_end_matches('.').to_ascii_lowercase();
    if lower.is_empty()
        || lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.ends_with(".local")
        || lower.ends_with(".internal")
        || lower == "metadata.google.internal"
        || lower == "metadata"
    {
        return Err("Push endpoint cannot target localhost or internal hostnames".into());
    }
    Ok(url)
}

pub async fn validate_endpoint(endpoint: &str) -> Result<(reqwest::Url, Vec<SocketAddr>), String> {
    let url = validate_endpoint_syntax(endpoint)?;
    if is_test_loopback_allowed(&url) {
        let port = url.port_or_known_default().unwrap_or(80);
        return Ok((url, vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)]));
    }
    let host_raw = url.host_str().ok_or("Push endpoint host missing")?;
    let host = host_raw.trim_start_matches('[').trim_end_matches(']');
    let port = url.port_or_known_default().unwrap_or(443);
    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_disallowed_ip(ip) {
            return Err("Push endpoint cannot target private, loopback, or metadata IP addresses".into());
        }
        return Ok((url, vec![SocketAddr::new(ip, port)]));
    }
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| "Push endpoint host could not be resolved".to_string())?
        .collect();
    if addrs.is_empty() {
        return Err("Push endpoint host resolved to no addresses".into());
    }
    for addr in &addrs {
        if is_disallowed_ip(addr.ip()) {
            return Err("Push endpoint resolves to a disallowed private, loopback, or metadata address".into());
        }
    }
    Ok((url, addrs))
}

pub fn generate_vapid_keypair() -> Result<VapidKeyPair, String> {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
        .map_err(|_| "Failed to generate P-256 VAPID keypair".to_string())?;
    let kp = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng)
        .map_err(|_| "Failed to parse generated VAPID keypair".to_string())?;
    let pub_bytes = kp.public_key().as_ref();
    if pub_bytes.len() != 65 || pub_bytes[0] != 0x04 {
        return Err("Unexpected VAPID public key format".into());
    }
    Ok(VapidKeyPair {
        pkcs8_b64: STANDARD.encode(pkcs8.as_ref()),
        public_key: URL_SAFE_NO_PAD.encode(pub_bytes),
    })
}

pub fn ensure_tenant_vapid_keypair(conn: &Connection, tenant_id: &str) -> Result<VapidKeyPair, String> {
    let key = vapid_kv_key(tenant_id);
    if let Some(existing) = load_vapid_keypair(conn, tenant_id)? {
        return Ok(existing);
    }
    let generated = generate_vapid_keypair()?;
    let raw = serde_json::to_string(&generated).map_err(|e| e.to_string())?;
    let now = db::now_ms();
    conn.execute(
        "INSERT OR IGNORE INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, 0, 0, ?5)",
        params![tenant_id, WEB_PUSH_KV_NS, key, raw, now],
    )
    .map_err(|e| e.to_string())?;
    load_vapid_keypair(conn, tenant_id)?.ok_or_else(|| "Failed to load persisted VAPID keypair".into())
}

fn load_vapid_keypair(conn: &Connection, tenant_id: &str) -> Result<Option<VapidKeyPair>, String> {
    let key = vapid_kv_key(tenant_id);
    let raw: Option<String> = conn
        .query_row(
            "SELECT val_text FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3",
            params![tenant_id, WEB_PUSH_KV_NS, key],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    match raw {
        Some(text) => serde_json::from_str::<VapidKeyPair>(&text)
            .map(Some)
            .map_err(|e| format!("Corrupt VAPID keypair in kv_state: {e}")),
        None => Ok(None),
    }
}

pub fn save_subscription(
    conn: &Connection,
    tenant_id: &str,
    endpoint: &str,
    p256dh: &str,
    auth_b64: &str,
    label: Option<&str>,
) -> Result<StoredSubscription, String> {
    let _ = validate_subscription_keys(p256dh, auth_b64)?;
    let trimmed_endpoint = endpoint.trim();
    let sub_id = subscription_id(trimmed_endpoint);
    let display_label = label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Browser Push")
        .chars()
        .take(80)
        .collect::<String>();
    let now = db::now_ms();

    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    if let Some(existing) = db::find_active_verified_link(&tx, "web_push", "", &sub_id, now).map_err(|e| e.to_string())? {
        if existing.tenant_id != tenant_id {
            return Err("Push subscription endpoint is already bound to another tenant".into());
        }
        tx.execute(
            "UPDATE verified_channel_links SET display_label=?1, updated_at=?2 WHERE id=?3",
            params![display_label, now, existing.id],
        )
        .map_err(|e| e.to_string())?;
    } else {
        let link_id = format!("lnk_wp_{}", uuid::Uuid::new_v4().simple());
        tx.execute(
            "INSERT INTO verified_channel_links(
                id, tenant_id, owner_id, channel_id, provider_account, peer_id,
                display_label, status, verified_at, updated_at
             ) VALUES (?1, ?2, 'owner', 'web_push', '', ?3, ?4, 'active', ?5, ?5)",
            params![link_id, tenant_id, sub_id, display_label, now],
        )
        .map_err(|e| e.to_string())?;
    }

    let stored = StoredSubscription {
        id: sub_id.clone(),
        endpoint: trimmed_endpoint.to_string(),
        p256dh: p256dh.trim().to_string(),
        auth: auth_b64.trim().to_string(),
        label: display_label,
        created_at: now,
    };
    let kv_key = sub_kv_key(tenant_id, &sub_id);
    let val_text = serde_json::to_string(&stored).map_err(|e| e.to_string())?;
    tx.execute(
        "INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, 0, 0, ?5)
         ON CONFLICT(tenant_id, ns, k) DO UPDATE SET val_text=excluded.val_text, updated_at=excluded.updated_at",
        params![tenant_id, WEB_PUSH_KV_NS, kv_key, val_text, now],
    )
    .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(stored)
}

pub fn load_subscription(conn: &Connection, tenant_id: &str, sub_id: &str) -> Result<Option<StoredSubscription>, String> {
    let key = sub_kv_key(tenant_id, sub_id);
    let raw: Option<String> = conn
        .query_row(
            "SELECT val_text FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3",
            params![tenant_id, WEB_PUSH_KV_NS, key],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    match raw {
        Some(text) => serde_json::from_str::<StoredSubscription>(&text)
            .map(Some)
            .map_err(|e| format!("Corrupt web push subscription: {e}")),
        None => Ok(None),
    }
}

pub fn list_subscriptions(conn: &Connection, tenant_id: &str) -> Result<Vec<Value>, String> {
    let now = db::now_ms();
    let mut stmt = conn
        .prepare(
            "SELECT peer_id, display_label, verified_at
             FROM verified_channel_links
             WHERE tenant_id=?1 AND channel_id='web_push' AND status='active'
               AND (expires_at IS NULL OR expires_at > ?2)
             ORDER BY updated_at DESC",
        )
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map(params![tenant_id, now], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?))
        })
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for item in rows {
        let (peer_id, label, verified_at) = item.map_err(|e| e.to_string())?;
        let created_at = load_subscription(conn, tenant_id, &peer_id)
            .ok()
            .flatten()
            .map(|s| s.created_at)
            .unwrap_or(verified_at);
        out.push(json!({
            "id": peer_id,
            "label": if label.is_empty() { "Browser Push" } else { label.as_str() },
            "created_at": created_at,
        }));
    }
    Ok(out)
}

pub fn find_active_subscription_link(
    conn: &Connection,
    tenant_id: &str,
    sub_id: Option<&str>,
) -> Result<Option<db::VerifiedChannelLink>, String> {
    let now = db::now_ms();
    if let Some(id) = sub_id.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(link) = db::find_active_verified_link(conn, "web_push", "", id, now).map_err(|e| e.to_string())? {
            if link.tenant_id == tenant_id {
                return Ok(Some(link));
            }
        }
        return Ok(None);
    }
    let links = db::list_verified_links(conn, tenant_id).map_err(|e| e.to_string())?;
    Ok(links
        .into_iter()
        .find(|l| l.channel_id == "web_push" && l.status == "active" && l.expires_at.is_none_or(|e| e > now)))
}

pub fn revoke_subscription(conn: &Connection, tenant_id: &str, target: Option<&str>) -> Result<usize, String> {
    let now = db::now_ms();
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    let mut link_ids: Vec<(String, String)> = Vec::new();
    if let Some(id) = target.map(str::trim).filter(|s| !s.is_empty()) {
        let mut stmt = tx
            .prepare(
                "SELECT id, peer_id FROM verified_channel_links
                 WHERE tenant_id=?1 AND channel_id='web_push' AND (peer_id=?2 OR id=?2)",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![tenant_id, id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| e.to_string())?;
        for row in rows {
            link_ids.push(row.map_err(|e| e.to_string())?);
        }
        tx.execute(
            "DELETE FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3",
            params![tenant_id, WEB_PUSH_KV_NS, sub_kv_key(tenant_id, id)],
        )
        .map_err(|e| e.to_string())?;
    } else {
        let mut stmt = tx
            .prepare(
                "SELECT id, peer_id FROM verified_channel_links
                 WHERE tenant_id=?1 AND channel_id='web_push' AND status='active'",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([tenant_id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| e.to_string())?;
        for row in rows {
            link_ids.push(row.map_err(|e| e.to_string())?);
        }
        tx.execute(
            "DELETE FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k LIKE ?3",
            params![tenant_id, WEB_PUSH_KV_NS, format!("web_push:sub:{tenant_id}:%")],
        )
        .map_err(|e| e.to_string())?;
    }

    let mut revoked = 0usize;
    for (link_id, peer_id) in &link_ids {
        let changed = tx
            .execute(
                "UPDATE verified_channel_links
                 SET status='revoked', revoked_at=COALESCE(revoked_at, ?1), updated_at=?1
                 WHERE id=?2 AND tenant_id=?3 AND status='active'",
                params![now, link_id, tenant_id],
            )
            .map_err(|e| e.to_string())?;
        revoked += changed;
        tx.execute(
            "UPDATE owner_preferences SET preferred_link_id=NULL, updated_at=?1
             WHERE tenant_id=?2 AND preferred_link_id=?3",
            params![now, tenant_id, link_id],
        )
        .map_err(|e| e.to_string())?;
        tx.execute(
            "DELETE FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3",
            params![tenant_id, WEB_PUSH_KV_NS, sub_kv_key(tenant_id, peer_id)],
        )
        .map_err(|e| e.to_string())?;
    }
    tx.commit().map_err(|e| e.to_string())?;
    Ok(revoked)
}

pub fn cleanup_kv_for_revoked_link(conn: &Connection, tenant_id: &str, channel_id: &str, peer_id: &str) {
    if channel_id == "web_push" {
        let _ = conn.execute(
            "DELETE FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3",
            params![tenant_id, WEB_PUSH_KV_NS, sub_kv_key(tenant_id, peer_id)],
        );
    }
}

pub fn build_vapid_auth_header(
    vapid: &VapidKeyPair,
    endpoint_url: &reqwest::Url,
    subject: &str,
    now_secs: u64,
) -> Result<String, String> {
    let pkcs8 = STANDARD
        .decode(vapid.pkcs8_b64.trim())
        .map_err(|e| format!("Invalid VAPID PKCS#8 base64: {e}"))?;
    let rng = SystemRandom::new();
    let kp = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &pkcs8, &rng)
        .map_err(|_| "Failed to load VAPID ES256 keypair".to_string())?;

    let aud = endpoint_origin(endpoint_url)?;
    let header_json = serde_json::to_vec(&json!({ "typ": "JWT", "alg": "ES256" })).map_err(|e| e.to_string())?;
    let claims_json = serde_json::to_vec(&json!({
        "aud": aud,
        "exp": now_secs + VAPID_EXP_SECS,
        "sub": subject,
    }))
    .map_err(|e| e.to_string())?;

    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header_json),
        URL_SAFE_NO_PAD.encode(claims_json)
    );
    let sig = kp
        .sign(&rng, signing_input.as_bytes())
        .map_err(|_| "Failed to sign VAPID JWT".to_string())?;
    let jwt = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()));
    Ok(format!("vapid t={jwt}, k={}", vapid.public_key))
}

fn endpoint_origin(url: &reqwest::Url) -> Result<String, String> {
    let host = url.host_str().ok_or("Push endpoint missing host")?;
    let scheme = url.scheme();
    let origin = match url.port() {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    };
    Ok(origin)
}

/// Encrypts `plaintext` according to RFC 8291 (`aes128gcm` content coding for Web Push)
/// using ephemeral P-256 ECDH, HKDF-SHA256, and AES-128-GCM.
pub fn encrypt_aes128gcm(
    ua_public: &[u8; 65],
    auth_secret: &[u8; 16],
    plaintext: &[u8],
) -> Result<Vec<u8>, String> {
    if plaintext.len() > MAX_PLAINTEXT_BYTES {
        return Err("Web Push payload exceeds maximum single-record size".into());
    }
    let rng = SystemRandom::new();
    let as_private = EphemeralPrivateKey::generate(&ECDH_P256, &rng)
        .map_err(|_| "Failed to generate ephemeral P-256 ECDH key".to_string())?;
    let as_pub_obj = as_private
        .compute_public_key()
        .map_err(|_| "Failed to compute ephemeral P-256 public key".to_string())?;
    let as_public: [u8; 65] = as_pub_obj
        .as_ref()
        .try_into()
        .map_err(|_| "Unexpected ephemeral P-256 public key length".to_string())?;

    let peer_pub = UnparsedPublicKey::new(&ECDH_P256, ua_public);
    let ecdh_secret: Vec<u8> = agree_ephemeral(as_private, &peer_pub, |shared| shared.to_vec())
        .map_err(|_| "ECDH P-256 key agreement failed (invalid subscriber p256dh point)".to_string())?;

    let mut salt = [0u8; 16];
    rng.fill(&mut salt)
        .map_err(|_| "Failed to generate random salt".to_string())?;

    encrypt_aes128gcm_with_materials(&ecdh_secret, &as_public, ua_public, auth_secret, &salt, plaintext)
}

fn encrypt_aes128gcm_with_materials(
    ecdh_secret: &[u8],
    as_public: &[u8; 65],
    ua_public: &[u8; 65],
    auth_secret: &[u8; 16],
    salt: &[u8; 16],
    plaintext: &[u8],
) -> Result<Vec<u8>, String> {
    if plaintext.len() > MAX_PLAINTEXT_BYTES {
        return Err("Web Push payload exceeds maximum single-record size".into());
    }
    // RFC 8291 Section 3.3: PRK_key = HKDF-Extract(auth_secret, ecdh_secret)
    let auth_salt = Salt::new(HKDF_SHA256, auth_secret);
    let prk_key = auth_salt.extract(ecdh_secret);
    let key_info: [&[u8]; 3] = [b"WebPush: info\0", ua_public, as_public];
    let mut ikm = [0u8; 32];
    prk_key
        .expand(&key_info, HkdfLen(32))
        .and_then(|okm| okm.fill(&mut ikm))
        .map_err(|_| "HKDF-Expand for Web Push IKM failed".to_string())?;

    // RFC 8188 Section 2.2 & 2.3: PRK = HKDF-Extract(salt, IKM)
    let content_salt = Salt::new(HKDF_SHA256, salt);
    let prk = content_salt.extract(&ikm);
    let mut cek = [0u8; 16];
    prk.expand(&[b"Content-Encoding: aes128gcm\0"], HkdfLen(16))
        .and_then(|okm| okm.fill(&mut cek))
        .map_err(|_| "HKDF-Expand for CEK failed".to_string())?;
    let mut nonce_bytes = [0u8; 12];
    prk.expand(&[b"Content-Encoding: nonce\0"], HkdfLen(12))
        .and_then(|okm| okm.fill(&mut nonce_bytes))
        .map_err(|_| "HKDF-Expand for nonce failed".to_string())?;

    // RFC 8188 single final record: plaintext || 0x02
    let mut record = Vec::with_capacity(plaintext.len() + 1 + AES_128_GCM.tag_len());
    record.extend_from_slice(plaintext);
    record.push(0x02);

    let unbound = UnboundKey::new(&AES_128_GCM, &cek).map_err(|_| "Invalid AES-128-GCM key".to_string())?;
    let key = LessSafeKey::new(unbound);
    let nonce = Nonce::assume_unique_for_key(nonce_bytes);
    key.seal_in_place_append_tag(nonce, Aad::empty(), &mut record)
        .map_err(|_| "AES-128-GCM encryption failed".to_string())?;

    // RFC 8188 86-byte header: salt (16) || rs (4) || idlen (1) || as_public (65)
    let mut out = Vec::with_capacity(16 + 4 + 1 + 65 + record.len());
    out.extend_from_slice(salt);
    out.extend_from_slice(&RECORD_SIZE.to_be_bytes());
    out.push(65u8);
    out.extend_from_slice(as_public);
    out.extend_from_slice(&record);
    Ok(out)
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes.saturating_sub(1);
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

fn push_title_for_category(category: &str) -> &'static str {
    match category {
        "approval" => "Yori — Approval needed",
        "question" => "Yori — Question",
        "reminder" => "Yori — Reminder",
        "digest" => "Yori — Daily brief",
        _ => "Yori",
    }
}

fn build_push_payload_bytes(row: &OutboxRow) -> Vec<u8> {
    let title = push_title_for_category(&row.category);
    let trimmed = row.body.trim();
    let tag = format!("yori-{}", row.id);
    let serialize = |body: &str| {
        serde_json::to_vec(&json!({
            "title": title,
            "body": body,
            "url": "/desk/",
            "category": row.category,
            "tag": tag,
        }))
        .unwrap_or_else(|_| br#"{"title":"Yori","body":"New update","url":"/desk/"}"#.to_vec())
    };

    let initial = truncate_utf8(trimmed, 2400);
    let initial_bytes = serialize(&initial);
    if initial_bytes.len() <= MAX_PLAINTEXT_BYTES {
        return initial_bytes;
    }

    let empty_bytes = serialize("");
    if empty_bytes.len() > MAX_PLAINTEXT_BYTES {
        return br#"{"title":"Yori","body":"New update","url":"/desk/"}"#.to_vec();
    }

    let mut hi = trimmed.len().min(2400);
    while hi > 0 && !trimmed.is_char_boundary(hi) {
        hi -= 1;
    }
    let mut lo = 0usize;
    let mut best = empty_bytes;
    while lo < hi {
        let mut mid = lo + (hi - lo).div_ceil(2);
        while mid > lo && !trimmed.is_char_boundary(mid) {
            mid -= 1;
        }
        if mid == lo {
            let step = trimmed[lo..].chars().next().map_or(0, char::len_utf8);
            if step == 0 || lo + step > hi {
                break;
            }
            mid = lo + step;
        }
        let candidate = if mid < trimmed.len() {
            format!("{}…", &trimmed[..mid])
        } else {
            trimmed[..mid].to_string()
        };
        let encoded = serialize(&candidate);
        if encoded.len() <= MAX_PLAINTEXT_BYTES {
            best = encoded;
            lo = mid;
        } else {
            let mut next_hi = mid.saturating_sub(1);
            while next_hi > lo && !trimmed.is_char_boundary(next_hi) {
                next_hi -= 1;
            }
            hi = next_hi;
        }
    }
    best
}

fn is_valid_vapid_subject(raw: &str) -> bool {
    let s = raw.trim();
    if s.is_empty() || s.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return false;
    }
    if let Some(addr) = s.strip_prefix("mailto:") {
        return addr
            .split_once('@')
            .is_some_and(|(local, domain)| !local.is_empty() && !domain.is_empty() && !domain.contains('@'));
    }
    if s.starts_with("https://") {
        return reqwest::Url::parse(s).ok().is_some_and(|u| {
            u.scheme() == "https" && u.host_str().is_some() && u.username().is_empty() && u.password().is_none()
        });
    }
    false
}

fn vapid_subject_with_env(public_url: &str, env_subject: Option<&str>) -> String {
    let trimmed = public_url.trim().trim_end_matches('/');
    if trimmed.starts_with("https://") && is_valid_vapid_subject(trimmed) {
        return trimmed.to_string();
    }
    if let Some(sub) = env_subject.map(str::trim).filter(|s| is_valid_vapid_subject(s)) {
        return sub.trim_end_matches('/').to_string();
    }
    "mailto:assistant@yori.local".into()
}

fn vapid_subject(public_url: &str) -> String {
    let env_subject = std::env::var("YORI_VAPID_SUBJECT").ok();
    vapid_subject_with_env(public_url, env_subject.as_deref())
}

pub async fn dispatch_outbox_row(
    db: &Db,
    cfg: &Config,
    row: &OutboxRow,
) -> Result<Option<String>, ChannelSendError> {
    let (vapid, sub, subject) = {
        let conn = db
            .lock()
            .map_err(|_| ChannelSendError::Retryable("Database unavailable".into()))?;
        let tenant = db::get_tenant(&conn, &row.tenant_id)
            .map_err(|e| ChannelSendError::Retryable(e.to_string()))?
            .ok_or_else(|| ChannelSendError::Permanent("Tenant not found".into()))?;
        let vapid = ensure_tenant_vapid_keypair(&conn, &row.tenant_id).map_err(ChannelSendError::Permanent)?;
        let Some(sub) = load_subscription(&conn, &row.tenant_id, &row.peer_id).map_err(ChannelSendError::Permanent)? else {
            let revoked_ok = revoke_subscription(&conn, &row.tenant_id, Some(&row.peer_id)).is_ok();
            let detail = if revoked_ok {
                "Web Push subscription not found; subscription revoked"
            } else {
                "Web Push subscription not found; subscription gone (revocation cleanup failed)"
            };
            return Err(ChannelSendError::Permanent(detail.into()));
        };
        let pub_url = db::effective_public_url(&tenant, &cfg.public_url);
        (vapid, sub, vapid_subject(&pub_url))
    };

    let (endpoint_url, validated_addrs) = validate_endpoint(&sub.endpoint)
        .await
        .map_err(ChannelSendError::Permanent)?;
    let pinned_client = build_pinned_push_client(&endpoint_url, &validated_addrs)
        .map_err(ChannelSendError::Permanent)?;
    let (ua_pub, auth_secret) = validate_subscription_keys(&sub.p256dh, &sub.auth)
        .map_err(ChannelSendError::Permanent)?;
    let plaintext = build_push_payload_bytes(row);
    let encrypted = encrypt_aes128gcm(&ua_pub, &auth_secret, &plaintext).map_err(ChannelSendError::Permanent)?;

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let auth_header = build_vapid_auth_header(&vapid, &endpoint_url, &subject, now_secs)
        .map_err(ChannelSendError::Permanent)?;
    let urgency = if matches!(row.category.as_str(), "approval" | "question") {
        "high"
    } else {
        "normal"
    };

    let res = pinned_client
        .post(endpoint_url)
        .header("Authorization", auth_header)
        .header("Content-Encoding", "aes128gcm")
        .header("Content-Type", "application/octet-stream")
        .header("TTL", "86400")
        .header("Urgency", urgency)
        .body(encrypted)
        .send()
        .await
        .map_err(|e| classify_reqwest_error("Web Push send", e))?;

    let status = res.status().as_u16();
    let location = res
        .headers()
        .get(reqwest::header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    if (200..300).contains(&status) {
        let receipt = location.unwrap_or_else(|| format!("webpush:{status}:{}", row.peer_id));
        return Ok(Some(receipt));
    }

    let body = res.text().await.unwrap_or_default();
    if status == 404 || status == 410 {
        let revoked_ok = match db.lock() {
            Ok(conn) => {
                let mut ok = revoke_subscription(&conn, &row.tenant_id, Some(&row.peer_id)).is_ok();
                if let Some(link_id) = row.destination_link_id.as_deref() {
                    if revoke_subscription(&conn, &row.tenant_id, Some(link_id)).is_err() {
                        ok = false;
                    }
                }
                ok
            }
            Err(_) => false,
        };
        let detail = if revoked_ok {
            format!("Web Push HTTP {status}: subscription revoked")
        } else {
            format!("Web Push HTTP {status}: subscription gone (revocation cleanup failed)")
        };
        return Err(ChannelSendError::Permanent(detail));
    }
    Err(classify_http_status("Web Push", status, &body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{UnparsedPublicKey as SigPublicKey, ECDSA_P256_SHA256_FIXED};

    fn decrypt_aes128gcm_for_test(
        ua_private: EphemeralPrivateKey,
        ua_public: &[u8; 65],
        auth_secret: &[u8; 16],
        body: &[u8],
    ) -> Vec<u8> {
        assert!(body.len() > 86 + 17, "encrypted body too short");
        let salt: [u8; 16] = body[0..16].try_into().unwrap();
        let rs = u32::from_be_bytes(body[16..20].try_into().unwrap());
        assert_eq!(rs, 4096);
        let idlen = body[20];
        assert_eq!(idlen, 65);
        let as_public: [u8; 65] = body[21..86].try_into().unwrap();
        assert_eq!(as_public[0], 0x04);
        let mut ciphertext = body[86..].to_vec();

        let peer = UnparsedPublicKey::new(&ECDH_P256, &as_public);
        let ecdh_secret: Vec<u8> = agree_ephemeral(ua_private, &peer, |s| s.to_vec()).unwrap();

        let auth_salt = Salt::new(HKDF_SHA256, auth_secret);
        let prk_key = auth_salt.extract(&ecdh_secret);
        let key_info: [&[u8]; 3] = [b"WebPush: info\0", ua_public, &as_public];
        let mut ikm = [0u8; 32];
        prk_key.expand(&key_info, HkdfLen(32)).unwrap().fill(&mut ikm).unwrap();

        let content_salt = Salt::new(HKDF_SHA256, &salt);
        let prk = content_salt.extract(&ikm);
        let mut cek = [0u8; 16];
        prk.expand(&[b"Content-Encoding: aes128gcm\0"], HkdfLen(16)).unwrap().fill(&mut cek).unwrap();
        let mut nonce_bytes = [0u8; 12];
        prk.expand(&[b"Content-Encoding: nonce\0"], HkdfLen(12)).unwrap().fill(&mut nonce_bytes).unwrap();

        let key = LessSafeKey::new(UnboundKey::new(&AES_128_GCM, &cek).unwrap());
        let plain = key
            .open_in_place(Nonce::assume_unique_for_key(nonce_bytes), Aad::empty(), &mut ciphertext)
            .unwrap();
        // Strip trailing 0x00 padding and 0x02 delimiter
        let mut end = plain.len();
        while end > 0 && plain[end - 1] == 0x00 {
            end -= 1;
        }
        assert!(end > 0 && plain[end - 1] == 0x02, "missing 0x02 record delimiter");
        plain[..end - 1].to_vec()
    }

    #[test]
    fn vapid_keygen_and_es256_jwt_signature_verify() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let kp1 = ensure_tenant_vapid_keypair(&conn, "default").unwrap();
        let kp2 = ensure_tenant_vapid_keypair(&conn, "default").unwrap();
        assert_eq!(kp1.public_key, kp2.public_key);
        assert_eq!(kp1.pkcs8_b64, kp2.pkcs8_b64);

        let pub_bytes = decode_b64url(&kp1.public_key).unwrap();
        assert_eq!(pub_bytes.len(), 65);
        assert_eq!(pub_bytes[0], 0x04);

        let url = reqwest::Url::parse("https://fcm.googleapis.com/fcm/send/abc123").unwrap();
        let authz = build_vapid_auth_header(&kp1, &url, "mailto:assistant@yori.local", 1_700_000_000).unwrap();
        let rest = authz.strip_prefix("vapid t=").unwrap();
        let (jwt, key_part) = rest.split_once(", k=").unwrap();
        assert_eq!(key_part, kp1.public_key);

        let parts: Vec<&str> = jwt.split('.').collect();
        assert_eq!(parts.len(), 3);
        let header: Value = serde_json::from_slice(&decode_b64url(parts[0]).unwrap()).unwrap();
        let claims: Value = serde_json::from_slice(&decode_b64url(parts[1]).unwrap()).unwrap();
        assert_eq!(header["alg"], "ES256");
        assert_eq!(header["typ"], "JWT");
        assert_eq!(claims["aud"], "https://fcm.googleapis.com");
        assert_eq!(claims["exp"], 1_700_000_000u64 + VAPID_EXP_SECS);
        assert_eq!(claims["sub"], "mailto:assistant@yori.local");

        let sig = decode_b64url(parts[2]).unwrap();
        assert_eq!(sig.len(), 64);
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        SigPublicKey::new(&ECDSA_P256_SHA256_FIXED, &pub_bytes)
            .verify(signing_input.as_bytes(), &sig)
            .expect("VAPID ES256 signature must verify");
    }

    #[test]
    fn rfc8291_aes128gcm_roundtrip_and_official_appendix_a_vector() {
        // 1. Live ephemeral round-trip decryption verification
        let rng = SystemRandom::new();
        let ua_priv = EphemeralPrivateKey::generate(&ECDH_P256, &rng).unwrap();
        let ua_pub: [u8; 65] = ua_priv.compute_public_key().unwrap().as_ref().try_into().unwrap();
        let mut auth_secret = [0u8; 16];
        rng.fill(&mut auth_secret).unwrap();

        let msg = br#"{"title":"Yori","body":"Hello encrypted Web Push!","url":"/desk/"}"#;
        let body = encrypt_aes128gcm(&ua_pub, &auth_secret, msg).unwrap();
        assert_eq!(body.len(), 86 + msg.len() + 1 + 16);
        let decrypted = decrypt_aes128gcm_for_test(ua_priv, &ua_pub, &auth_secret, &body);
        assert_eq!(decrypted, msg);

        // 2. Official RFC 8291 Appendix A test vector verification
        let ua_pub_vec: [u8; 65] = decode_b64url(
            "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4",
        )
        .unwrap()
        .try_into()
        .unwrap();
        let as_pub_vec: [u8; 65] = decode_b64url(
            "BP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8",
        )
        .unwrap()
        .try_into()
        .unwrap();
        let auth_vec: [u8; 16] = decode_b64url("BTBZMqHH6r4Tts7J_aSIgg")
            .unwrap()
            .try_into()
            .unwrap();
        let salt_vec: [u8; 16] = decode_b64url("DGv6ra1nlYgDCS1FRnbzlw")
            .unwrap()
            .try_into()
            .unwrap();
        let ecdh_vec = decode_b64url("kyrL1jIIOHEzg3sM2ZWRHDRB62YACZhhSlknJ672kSs").unwrap();
        let expected_body = decode_b64url(
            "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_yl95bQpu6cVPTpK4Mqgkf1CXztLVBSt2Ks3oZwbuwXPXLWyouBWLVWGNWQexSgSxsj_Qulcy4a-fN",
        )
        .unwrap();

        let actual_body = encrypt_aes128gcm_with_materials(
            &ecdh_vec,
            &as_pub_vec,
            &ua_pub_vec,
            &auth_vec,
            &salt_vec,
            b"When I grow up, I want to be a watermelon",
        )
        .unwrap();
        assert_eq!(
            actual_body, expected_body,
            "RFC 8291 Appendix A ciphertext must match byte-for-byte"
        );
    }

    #[test]
    fn ssrf_endpoint_validation_blocks_unsafe_targets() {
        for bad in [
            "",
            "http://fcm.googleapis.com/fcm/send/1",
            "ftp://fcm.googleapis.com/a",
            "https://user:pass@fcm.googleapis.com/a",
            "https://localhost/push",
            "https://sub.localhost/push",
            "https://foo.local/push",
            "https://metadata.google.internal/computeMetadata/v1/",
            "https://127.0.0.1/push",
            "https://10.0.0.1/push",
            "https://172.16.0.5/push",
            "https://192.168.1.10/push",
            "https://169.254.169.254/latest/meta-data/",
            "https://100.64.0.1/push",
            "https://[::1]/push",
            "https://[fc00::1]/push",
            "https://[fe80::1]/push",
            "https://[::ffff:169.254.169.254]/push",
            "https://[::ffff:127.0.0.1]/push",
        ] {
            assert!(
                validate_endpoint_syntax(bad).is_err(),
                "expected endpoint to be rejected: {bad}"
            );
        }
        assert!(validate_endpoint_syntax("https://fcm.googleapis.com/fcm/send/abc").is_ok());
        // Test-only loopback HTTP is allowed for local mock servers
        assert!(validate_endpoint_syntax("http://127.0.0.1:4199/push/1").is_ok());
    }

    #[test]
    fn subscription_key_validation_rejects_bad_lengths_and_prefixes() {
        let valid_pub = URL_SAFE_NO_PAD.encode({
            let mut b = [1u8; 65];
            b[0] = 0x04;
            b
        });
        let valid_auth = URL_SAFE_NO_PAD.encode([2u8; 16]);
        assert!(validate_subscription_keys(&valid_pub, &valid_auth).is_ok());

        let bad_prefix = URL_SAFE_NO_PAD.encode([0x02u8; 65]);
        assert!(validate_subscription_keys(&bad_prefix, &valid_auth).is_err());
        let short_pub = URL_SAFE_NO_PAD.encode([0x04u8; 32]);
        assert!(validate_subscription_keys(&short_pub, &valid_auth).is_err());
        let short_auth = URL_SAFE_NO_PAD.encode([2u8; 8]);
        assert!(validate_subscription_keys(&valid_pub, &short_auth).is_err());
    }

    #[tokio::test]
    async fn web_push_dispatch_201_delivery_and_410_auto_revocation_through_outbound_gate() {
        use crate::outbound_gate::{self as gate, DeliveryMeta, MessageCategory, OutboundRequest};
        use axum::body::Bytes;
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::post;
        use axum::Router;
        use std::sync::{Arc, Mutex};

        type CapturedPushes = Arc<Mutex<Vec<(String, String, Vec<u8>)>>>;
        let captured: CapturedPushes = Arc::new(Mutex::new(Vec::new()));
        let cap_c = captured.clone();
        let app = Router::new()
            .route(
                "/push/ok",
                post(move |headers: HeaderMap, body: Bytes| {
                    let cap = cap_c.clone();
                    async move {
                        let authz = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let enc = headers
                            .get("content-encoding")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        cap.lock().unwrap().push((authz, enc, body.to_vec()));
                        (StatusCode::CREATED, [("location", "https://push.example/msg/1")])
                    }
                }),
            )
            .route("/push/gone", post(|| async { StatusCode::GONE }));
        let addr = crate::integration_tests::spawn_router(app).await;

        let rng = SystemRandom::new();
        let ua_priv = EphemeralPrivateKey::generate(&ECDH_P256, &rng).unwrap();
        let ua_pub: [u8; 65] = ua_priv.compute_public_key().unwrap().as_ref().try_into().unwrap();
        let mut auth_secret = [0u8; 16];
        rng.fill(&mut auth_secret).unwrap();
        let p256dh_b64 = URL_SAFE_NO_PAD.encode(ua_pub);
        let auth_b64 = URL_SAFE_NO_PAD.encode(auth_secret);

        let db = db::open_memory().unwrap();
        let mut cfg = Config::from_env();
        cfg.proactive_cap_per_hour = 3;
        let now = db::now_ms();

        let (tenant, ok_sub, ok_link_id, gone_sub, gone_link_id) = {
            let conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 0, 0).unwrap();
            let ok_sub = save_subscription(
                &conn,
                &tenant.id,
                &format!("http://{addr}/push/ok"),
                &p256dh_b64,
                &auth_b64,
                Some("Laptop Chrome"),
            )
            .unwrap();
            let ok_link = find_active_subscription_link(&conn, &tenant.id, Some(&ok_sub.id))
                .unwrap()
                .unwrap();

            let gone_sub = save_subscription(
                &conn,
                &tenant.id,
                &format!("http://{addr}/push/gone"),
                &p256dh_b64,
                &auth_b64,
                Some("Old Phone"),
            )
            .unwrap();
            let gone_link = find_active_subscription_link(&conn, &tenant.id, Some(&gone_sub.id))
                .unwrap()
                .unwrap();
            (tenant, ok_sub, ok_link.id, gone_sub, gone_link.id)
        };

        // 1. Enqueue & dispatch 201 Created via outbound_gate
        let ok_row = {
            let conn = db.lock().unwrap();
            gate::enqueue_gated_with_meta(
                &conn,
                &OutboundRequest {
                    tenant: &tenant,
                    channel_id: "web_push",
                    peer_id: &ok_sub.id,
                    thread_id: None,
                    category: MessageCategory::Event,
                    dedupe_key: Some("wp-ok-1"),
                    body: "Flight check-in is open",
                    media: &[],
                    source_due_at: Some(now),
                    proactive_cap_per_hour: 3,
                },
                &DeliveryMeta {
                    destination_link_id: Some(&ok_link_id),
                    provider_account: "",
                    ..Default::default()
                },
                now,
            )
            .unwrap()
            .unwrap();
            gate::claim_batch(&conn, Some("web_push"), Some(&tenant.id), 4, 3, Some(false))
                .unwrap()
                .pop()
                .unwrap()
        };

        let http = reqwest::Client::new();
        let outcome = crate::channels::dispatch_claimed_row(&http, &db, &cfg, &ok_row).await;
        assert!(
            matches!(outcome, crate::channels::DispatchOutcome::Accepted(Some(ref r)) if r == "https://push.example/msg/1"),
            "expected Accepted receipt from 201 Created"
        );
        let (authz, enc, raw_body) = captured.lock().unwrap().pop().unwrap();
        assert!(authz.starts_with("vapid t=") && authz.contains(", k="));
        assert_eq!(enc, "aes128gcm");
        let decrypted = decrypt_aes128gcm_for_test(ua_priv, &ua_pub, &auth_secret, &raw_body);
        let parsed: Value = serde_json::from_slice(&decrypted).unwrap();
        assert_eq!(parsed["body"], "Flight check-in is open");
        assert_eq!(parsed["url"], "/desk/");

        // 2. Enqueue & dispatch 410 Gone -> Permanent error + auto-revoked link + deleted kv_state sub
        let gone_row = {
            let conn = db.lock().unwrap();
            gate::enqueue_gated_with_meta(
                &conn,
                &OutboundRequest {
                    tenant: &tenant,
                    channel_id: "web_push",
                    peer_id: &gone_sub.id,
                    thread_id: None,
                    category: MessageCategory::Event,
                    dedupe_key: Some("wp-gone-1"),
                    body: "Should auto-revoke",
                    media: &[],
                    source_due_at: Some(now),
                    proactive_cap_per_hour: 3,
                },
                &DeliveryMeta {
                    destination_link_id: Some(&gone_link_id),
                    provider_account: "",
                    ..Default::default()
                },
                now,
            )
            .unwrap()
            .unwrap();
            gate::claim_batch(&conn, Some("web_push"), Some(&tenant.id), 4, 3, Some(false))
                .unwrap()
                .pop()
                .unwrap()
        };

        let gone_outcome = crate::channels::dispatch_claimed_row(&http, &db, &cfg, &gone_row).await;
        assert!(matches!(gone_outcome, crate::channels::DispatchOutcome::Permanent(_)));
        {
            let conn = db.lock().unwrap();
            let link = db::get_verified_link_by_id(&conn, &tenant.id, &gone_link_id)
                .unwrap()
                .unwrap();
            assert_eq!(link.status, "revoked", "410 Gone must auto-revoke verified_channel_links row");
            assert!(
                load_subscription(&conn, &tenant.id, &gone_sub.id).unwrap().is_none(),
                "410 Gone must delete kv_state subscription entry"
            );
            // Active laptop subscription must remain untouched
            assert!(find_active_subscription_link(&conn, &tenant.id, Some(&ok_sub.id))
                .unwrap()
                .is_some());
        }
    }

    #[test]
    fn ipv6_ssrf_blocks_nat64_6to4_teredo_and_special_ranges() {
        for bad in [
            // NAT64 well-known (64:ff9b::/96) & local-use (64:ff9b:1::/48)
            "64:ff9b::169.254.169.254",
            "64:ff9b::127.0.0.1",
            "64:ff9b::10.0.0.1",
            "64:ff9b:1::10.0.0.1",
            "64:ff9b:1::8.8.8.8",
            // 6to4 (2002::/16)
            "2002:7f00:0001::1",
            "2002:a9fe:a9fe::1",
            "2002:0a00:0001::1",
            // Teredo (2001:0000::/32)
            "2001:0000:4136:e378:8000:63bf:3fff:fdd2",
            "2001:0::5601:5601",
            // IPv4-compatible (::/96) & IPv4-translated (::ffff:0:0:0/96)
            "::127.0.0.1",
            "::169.254.169.254",
            "::ffff:0:127.0.0.1",
            // IPv4-mapped private/loopback/metadata
            "::ffff:10.0.0.1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            // Documentation, site-local, benchmarking, discard-only, multicast, ULA, link-local, loopback, unspecified
            "2001:db8::1",
            "3fff::1",
            "fec0::1",
            "2001:2::1",
            "100::1",
            "ff02::1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "::1",
            "::",
        ] {
            let ip: IpAddr = bad.parse().unwrap();
            assert!(is_disallowed_ip(ip), "expected IPv6 address to be blocked: {bad}");
            let endpoint = format!("https://[{bad}]/push");
            assert!(
                validate_endpoint_syntax(&endpoint).is_err(),
                "expected endpoint syntax to reject {endpoint}"
            );
        }

        // Legitimate public IPv6 & public IPv4-mapped remain allowed
        for ok in [
            "2607:f8b0:4005:80b::200e",
            "2001:4860:4860::8888",
            "2606:4700::1111",
            "::ffff:8.8.8.8",
        ] {
            let ip: IpAddr = ok.parse().unwrap();
            assert!(!is_disallowed_ip(ip), "expected public IPv6 to be allowed: {ok}");
        }
    }

    #[test]
    fn json_first_payload_truncation_fits_3900_bytes_even_with_2400_control_chars_and_newlines() {
        let make_row = |body: String| OutboxRow {
            id: "ob_ctrl_test".into(),
            tenant_id: "default".into(),
            channel_id: "web_push".into(),
            peer_id: "sub_1".into(),
            thread_id: None,
            category: "event".into(),
            dedupe_key: None,
            body,
            media_json: "[]".into(),
            status: "claimed".into(),
            suppression_reason: None,
            attempts: 1,
            next_attempt_at: 0,
            created_at: 0,
            result_ref: None,
            part_index: 0,
            provider_request_key: None,
            provider_receipt: None,
            delivery_state: "sending".into(),
            sent_at: None,
            confirmed_at: None,
            source_due_at: None,
            notification_created_at: None,
            responsibility_id: None,
            responsibility_revision: None,
            expires_at: None,
            destination_link_id: None,
            provider_account: String::new(),
        };

        let rng = SystemRandom::new();
        let ua_priv = EphemeralPrivateKey::generate(&ECDH_P256, &rng).unwrap();
        let ua_pub: [u8; 65] = ua_priv.compute_public_key().unwrap().as_ref().try_into().unwrap();
        let mut auth_secret = [0u8; 16];
        rng.fill(&mut auth_secret).unwrap();

        for (label, body) in [
            ("2400 control chars", "\x01".repeat(2400)),
            ("2400 newlines", format!("A{}B", "\n".repeat(2400))),
            ("mixed quotes/backslashes/emoji", "😀\"\\\x07\n".repeat(700)),
        ] {
            let payload = build_push_payload_bytes(&make_row(body));
            assert!(
                payload.len() <= MAX_PLAINTEXT_BYTES,
                "{label}: serialized payload {} exceeded {MAX_PLAINTEXT_BYTES}",
                payload.len()
            );
            let parsed: Value = serde_json::from_slice(&payload).expect("truncated payload must be valid JSON");
            assert!(parsed["body"].as_str().is_some_and(|s| !s.is_empty()));
            assert!(
                encrypt_aes128gcm(&ua_pub, &auth_secret, &payload).is_ok(),
                "{label}: encryption must succeed without permanent length error"
            );
        }
    }

    #[test]
    fn vapid_subject_honors_validated_env_fallback() {
        assert_eq!(
            vapid_subject_with_env("https://yori.example.com/", Some("mailto:ops@example.com")),
            "https://yori.example.com"
        );
        assert_eq!(
            vapid_subject_with_env("http://127.0.0.1:4141", Some("mailto:ops@example.com")),
            "mailto:ops@example.com"
        );
        assert_eq!(
            vapid_subject_with_env("http://127.0.0.1:4141", Some("https://push.example.com/")),
            "https://push.example.com"
        );
        for bad in [
            "http://insecure.example.com",
            "mailto:missing-at",
            "mailto:@no-user.com",
            "mailto:user@",
            "mailto:user@host.com\r\nX-Bad: 1",
            "javascript:alert(1)",
            "",
        ] {
            assert_eq!(
                vapid_subject_with_env("http://127.0.0.1:4141", Some(bad)),
                "mailto:assistant@yori.local",
                "invalid YORI_VAPID_SUBJECT must fall back: {bad:?}"
            );
        }
    }

    #[tokio::test]
    async fn pinned_push_client_routes_hostname_to_validated_addrs() {
        use axum::http::StatusCode;
        use axum::routing::post;
        use axum::Router;

        let app = Router::new().route("/push/pinned", post(|| async { StatusCode::CREATED }));
        let addr = crate::integration_tests::spawn_router(app).await;
        let url = reqwest::Url::parse(&format!("http://pinned-push.invalid:{}/push/pinned", addr.port())).unwrap();
        let client = build_pinned_push_client(&url, &[addr]).unwrap();
        let res = client.post(url).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
    }
}
