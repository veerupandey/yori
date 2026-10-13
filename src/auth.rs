use crate::db::now_ms;
use base64::Engine;
use hmac::{Hmac, Mac};
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension};
use sha1::Sha1;
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;
type HmacSha1 = Hmac<Sha1>;

pub const SESSION_COOKIE_NAME: &str = "yori_session";
const SESSION_TTL_MS: i64 = 14 * 24 * 60 * 60 * 1000; // 14-day sliding cookie
const MAGIC_LINK_TTL_MS: i64 = 15 * 60 * 1000; // 15 minutes

#[derive(Debug, Clone)]
pub struct SessionAuth {
    pub tenant_id: String,
    pub role: String,
}

pub fn random_token(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn create_session(conn: &Connection, tenant_id: &str, role: &str) -> rusqlite::Result<String> {
    let raw = random_token(32);
    let hash = sha256_hex(&raw);
    let now = now_ms();
    conn.execute(
        "INSERT INTO auth_sessions(token_hash, tenant_id, role, expires_at, last_seen_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![hash, tenant_id, role, now + SESSION_TTL_MS, now],
    )?;
    Ok(raw)
}

pub fn verify_and_slide_session(
    conn: &Connection,
    raw_token: &str,
) -> rusqlite::Result<Option<SessionAuth>> {
    let hash = sha256_hex(raw_token);
    let now = now_ms();
    let found: Option<(String, String, i64)> = conn
        .query_row(
            "SELECT tenant_id, role, expires_at FROM auth_sessions WHERE token_hash=?1",
            [&hash],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((tenant_id, role, expires_at)) = found else {
        return Ok(None);
    };
    if expires_at <= now {
        let _ = conn.execute("DELETE FROM auth_sessions WHERE token_hash=?1", [&hash]);
        return Ok(None);
    }
    let _ = conn.execute(
        "UPDATE auth_sessions SET last_seen_at=?1, expires_at=?2 WHERE token_hash=?3",
        params![now, now + SESSION_TTL_MS, &hash],
    );
    Ok(Some(SessionAuth { tenant_id, role }))
}

pub fn sign_magic_token(secret: &str, tenant_id: &str, now: i64) -> String {
    let exp = now + MAGIC_LINK_TTL_MS;
    let payload = format!("{tenant_id}:{exp}");
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("hmac key");
    mac.update(payload.as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    format!("{payload}:{sig}")
}

pub fn verify_magic_token(secret: &str, token: &str, now: i64) -> Option<String> {
    let parts: Vec<&str> = token.split(':').collect();
    if parts.len() != 3 {
        return None;
    }
    let (tenant_id, exp_str, sig_hex) = (parts[0], parts[1], parts[2]);
    let exp: i64 = exp_str.parse().ok()?;
    if exp < now || tenant_id.is_empty() {
        return None;
    }
    let payload = format!("{tenant_id}:{exp_str}");
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).ok()?;
    mac.update(payload.as_bytes());
    let expected = hex::encode(mac.finalize().into_bytes());
    if ct_eq(expected.as_bytes(), sig_hex.as_bytes()) {
        Some(tenant_id.to_string())
    } else {
        None
    }
}

pub fn sign_media_token(secret: &str, token: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("hmac key");
    mac.update(b"media:");
    mac.update(token.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

pub fn verify_media_token(secret: &str, token: &str, sig: &str) -> bool {
    let expected = sign_media_token(secret, token);
    ct_eq(expected.as_bytes(), sig.trim().as_bytes())
}

pub fn create_invite(conn: &Connection, tenant_id: &str, ttl_ms: i64) -> rusqlite::Result<String> {
    let code = random_token(18);
    let hash = sha256_hex(&code);
    conn.execute(
        "INSERT INTO invites(code_hash, tenant_id, expires_at) VALUES (?1, ?2, ?3)",
        params![hash, tenant_id, now_ms() + ttl_ms],
    )?;
    Ok(code)
}

pub fn redeem_invite(conn: &Connection, code: &str) -> rusqlite::Result<Option<String>> {
    let hash = sha256_hex(code);
    let now = now_ms();
    let row: Option<(String, i64, Option<i64>)> = conn
        .query_row(
            "SELECT tenant_id, expires_at, used_at FROM invites WHERE code_hash=?1",
            [&hash],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((tenant_id, expires_at, used_at)) = row else {
        return Ok(None);
    };
    if used_at.is_some() || expires_at < now {
        return Ok(None);
    }
    conn.execute(
        "UPDATE invites SET used_at=?1 WHERE code_hash=?2",
        params![now, &hash],
    )?;
    Ok(Some(tenant_id))
}

pub fn issue_bridge_token(conn: &Connection, tenant_id: &str) -> rusqlite::Result<String> {
    let token = format!("yori_br_{}", random_token(24));
    let hash = sha256_hex(&token);
    conn.execute(
        "UPDATE tenants SET bridge_token_hash=?1 WHERE id=?2",
        params![hash, tenant_id],
    )?;
    Ok(token)
}

pub fn verify_bridge_token(conn: &Connection, bearer: &str) -> rusqlite::Result<Option<String>> {
    let hash = sha256_hex(bearer);
    conn.query_row(
        "SELECT id FROM tenants WHERE bridge_token_hash=?1",
        [&hash],
        |r| r.get(0),
    )
    .optional()
}

pub fn parse_cookie<'a>(cookie_header: &'a str, name: &str) -> Option<&'a str> {
    for part in cookie_header.split(';') {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            if k.trim() == name {
                return Some(v.trim());
            }
        }
    }
    None
}

pub fn verify_linq_signature(
    secret: &str,
    timestamp: &str,
    body: &[u8],
    signature_hex: &str,
) -> bool {
    let mut mac = match HmacSha256::new_from_slice(secret.as_bytes()) {
        Ok(m) => m,
        Err(_) => return false,
    };
    if !timestamp.is_empty() {
        mac.update(timestamp.as_bytes());
        mac.update(b".");
    }
    mac.update(body);
    let expected = hex::encode(mac.finalize().into_bytes());
    let cleaned = signature_hex
        .strip_prefix("sha256=")
        .unwrap_or(signature_hex)
        .trim();
    ct_eq(expected.as_bytes(), cleaned.as_bytes())
}

pub fn verify_twilio_signature(
    auth_token: &str,
    full_url: &str,
    sorted_params: &[(String, String)],
    header_sig: &str,
) -> bool {
    let mut data = String::from(full_url);
    for (k, v) in sorted_params {
        data.push_str(k);
        data.push_str(v);
    }
    let mut mac = match HmacSha1::new_from_slice(auth_token.as_bytes()) {
        Ok(m) => m,
        Err(_) => return false,
    };
    mac.update(data.as_bytes());
    let expected = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    ct_eq(expected.as_bytes(), header_sig.trim().as_bytes())
}

pub fn verify_telegram_secret(expected: &str, provided: Option<&str>) -> bool {
    match provided {
        Some(actual) => ct_eq(expected.as_bytes(), actual.as_bytes()),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    #[test]
    fn magic_link_and_session_lifecycle() {
        let conn = db::open_memory().unwrap();
        let conn = conn.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let now = now_ms();
        let magic = sign_magic_token("super-secret", "default", now);
        assert_eq!(
            verify_magic_token("super-secret", &magic, now + 1000).as_deref(),
            Some("default")
        );
        assert!(verify_magic_token("wrong", &magic, now + 1000).is_none());
        assert!(verify_magic_token("super-secret", &magic, now + MAGIC_LINK_TTL_MS + 1).is_none());

        let raw = create_session(&conn, "default", "owner").unwrap();
        let verified = verify_and_slide_session(&conn, &raw).unwrap().unwrap();
        assert_eq!(verified.tenant_id, "default");
        assert!(verify_and_slide_session(&conn, "bogus").unwrap().is_none());
    }

    #[test]
    fn invite_single_use_and_webhook_signatures() {
        let conn = db::open_memory().unwrap();
        let conn = conn.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let code = create_invite(&conn, "default", 60_000).unwrap();
        assert_eq!(
            redeem_invite(&conn, &code).unwrap().as_deref(),
            Some("default")
        );
        assert!(redeem_invite(&conn, &code).unwrap().is_none());

        // Linq HMAC-SHA256
        let mut mac = HmacSha256::new_from_slice(b"linq-sec").unwrap();
        mac.update(b"1700000000.{\"hello\":1}");
        let sig = hex::encode(mac.finalize().into_bytes());
        assert!(verify_linq_signature(
            "linq-sec",
            "1700000000",
            br#"{"hello":1}"#,
            &sig
        ));
        assert!(!verify_linq_signature(
            "linq-sec",
            "1700000000",
            br#"{"hello":2}"#,
            &sig
        ));

        // Twilio HMAC-SHA1
        let params = vec![
            ("Body".to_string(), "Hi".to_string()),
            ("From".to_string(), "+1555".to_string()),
        ];
        let mut tmac = HmacSha1::new_from_slice(b"tw-auth").unwrap();
        tmac.update(b"https://yori.example/hooks/twilio/smsBodyHiFrom+1555");
        let tsig = base64::engine::general_purpose::STANDARD.encode(tmac.finalize().into_bytes());
        assert!(verify_twilio_signature(
            "tw-auth",
            "https://yori.example/hooks/twilio/sms",
            &params,
            &tsig
        ));
        assert!(!verify_twilio_signature(
            "tw-auth",
            "https://yori.example/hooks/twilio/sms",
            &params,
            "bad"
        ));

        // Telegram secret token
        assert!(verify_telegram_secret("tg-sec", Some("tg-sec")));
        assert!(!verify_telegram_secret("tg-sec", Some("wrong")));
    }
}
