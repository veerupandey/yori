use crate::db::now_ms;
use base64::Engine;
use rand::RngCore;
use ring::rand::{SecureRandom, SystemRandom};
use rusqlite::{params, Connection, OptionalExtension};
use std::num::NonZeroU32;
use std::sync::OnceLock;

pub const SESSION_COOKIE_NAME: &str = "yori_session";
const SESSION_TTL_MS: i64 = 14 * 24 * 60 * 60 * 1000; // 14-day sliding cookie
const SESSION_SLIDE_DEBOUNCE_MS: i64 = 5 * 60 * 1000; // 5-min write debounce (0ms logout/revocation lag)
pub const MAGIC_LINK_TTL_MS: i64 = 15 * 60 * 1000; // 15 minutes
pub const PAIR_CODE_TTL_MS: i64 = 5 * 60 * 1000; // 5 minutes
const PBKDF2_ITERS: u32 = if cfg!(test) { 10_000 } else { 600_000 };

#[derive(Debug, Clone)]
pub struct SessionAuth {
    pub tenant_id: String,
    pub role: String,
    pub token_hash: Option<String>,
}

/// Volatile zeroization preventing LLVM dead-store elimination under thin LTO.
pub(crate) fn zeroize_bytes(buf: &mut [u8]) {
    for b in buf.iter_mut() {
        // SAFETY: `b` is a valid, aligned, mutable reference inside `buf`.
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
}

pub fn random_token(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::rng().fill_bytes(&mut buf);
    let out = hex::encode(&buf);
    zeroize_bytes(&mut buf);
    out
}

pub fn sha256_bytes(input: &[u8]) -> [u8; 32] {
    let d = ring::digest::digest(&ring::digest::SHA256, input);
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

pub fn sha256_hex(input: &str) -> String {
    hex::encode(sha256_bytes(input.as_bytes()))
}

pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() { return false; }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= std::hint::black_box(x ^ y);
    }
    std::hint::black_box(diff) == 0
}

/// Blinded constant-time secret comparison via per-boot random `ring::hmac::verify`.
pub fn ct_eq_secret(expected: &[u8], provided: &[u8]) -> bool {
    static BLIND_KEY: OnceLock<ring::hmac::Key> = OnceLock::new();
    let key = BLIND_KEY.get_or_init(|| {
        let mut raw = [0u8; 32];
        SystemRandom::new().fill(&mut raw).expect("system CSPRNG unavailable");
        let k = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &raw);
        zeroize_bytes(&mut raw);
        k
    });
    let tag = ring::hmac::sign(key, expected);
    ring::hmac::verify(key, provided, tag.as_ref()).is_ok()
}

pub fn create_session(conn: &Connection, tenant_id: &str, role: &str) -> rusqlite::Result<String> {
    let raw = random_token(32);
    let hash = sha256_hex(&raw);
    let now = now_ms();
    conn.prepare_cached(
        "INSERT INTO auth_sessions(token_hash, tenant_id, role, expires_at, last_seen_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
    )?
    .execute(params![hash, tenant_id, role, now + SESSION_TTL_MS, now])?;
    Ok(raw)
}

pub fn verify_and_slide_session(
    conn: &Connection,
    raw_token: &str,
) -> rusqlite::Result<Option<SessionAuth>> {
    let hash = sha256_hex(raw_token);
    let now = now_ms();
    let found: Option<(String, String, i64, i64, String)> = conn
        .prepare_cached(
            "SELECT s.tenant_id, s.role, s.expires_at, s.last_seen_at, t.status
             FROM auth_sessions s JOIN tenants t ON t.id = s.tenant_id WHERE s.token_hash=?1",
        )?
        .query_row([&hash], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
        .optional()?;
    let Some((tenant_id, role, expires_at, last_seen_at, tenant_status)) = found else {
        return Ok(None);
    };
    if expires_at <= now || tenant_status != "active" {
        if expires_at <= now {
            if let Ok(mut stmt) = conn.prepare_cached("DELETE FROM auth_sessions WHERE token_hash=?1") {
                let _ = stmt.execute([&hash]);
            }
        }
        return Ok(None);
    }
    if now.saturating_sub(last_seen_at) >= SESSION_SLIDE_DEBOUNCE_MS {
        if let Ok(mut stmt) = conn.prepare_cached(
            "UPDATE auth_sessions SET last_seen_at=?1, expires_at=?2 WHERE token_hash=?3 AND last_seen_at < ?4",
        ) {
            let _ = stmt.execute(params![now, now + SESSION_TTL_MS, &hash, now - SESSION_SLIDE_DEBOUNCE_MS + 1]);
        }
    }
    Ok(Some(SessionAuth { tenant_id, role, token_hash: Some(hash) }))
}

pub fn hash_password(password: &str) -> Result<String, String> {
    if !(8..=128).contains(&password.len()) {
        return Err("Password must be between 8 and 128 bytes".into());
    }
    let mut salt = [0u8; 16];
    rand::rng().fill_bytes(&mut salt);
    let mut dk = [0u8; 32];
    ring::pbkdf2::derive(
        ring::pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(PBKDF2_ITERS).expect("non-zero PBKDF2 iterations"),
        &salt,
        password.as_bytes(),
        &mut dk,
    );
    let out = format!("pbkdf2_sha256${PBKDF2_ITERS}${}${}", hex::encode(salt), hex::encode(dk));
    zeroize_bytes(&mut dk);
    Ok(out)
}

pub fn verify_password(password: &str, encoded: &str) -> bool {
    let mut parts = encoded.split('$');
    let (Some(scheme), Some(iters_str), Some(salt_hex), Some(dk_hex), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    if scheme != "pbkdf2_sha256" || salt_hex.len() != 32 || dk_hex.len() != 64 {
        return false;
    }
    let Ok(iters) = iters_str.parse::<u32>() else {
        return false;
    };
    if !(10_000..=2_000_000).contains(&iters) {
        return false;
    }
    let Some(iters_nz) = NonZeroU32::new(iters) else {
        return false;
    };
    let (Ok(salt), Ok(dk)) = (hex::decode(salt_hex), hex::decode(dk_hex)) else {
        return false;
    };
    if salt.len() != 16 || dk.len() != 32 {
        return false;
    }
    ring::pbkdf2::verify(
        ring::pbkdf2::PBKDF2_HMAC_SHA256,
        iters_nz,
        &salt,
        password.as_bytes(),
        &dk,
    )
    .is_ok()
}

pub fn verify_password_dummy(password: &str) {
    const DUMMY_SALT: [u8; 16] = [
        0x59, 0x6f, 0x72, 0x69, 0x44, 0x75, 0x6d, 0x6d,
        0x79, 0x53, 0x61, 0x6c, 0x74, 0x30, 0x30, 0x31,
    ];
    const DUMMY_DK: [u8; 32] = [0x42; 32];
    let _ = std::hint::black_box(
        ring::pbkdf2::verify(
            ring::pbkdf2::PBKDF2_HMAC_SHA256,
            NonZeroU32::new(PBKDF2_ITERS).expect("non-zero PBKDF2 iterations"),
            &DUMMY_SALT,
            password.as_bytes(),
            &DUMMY_DK,
        )
        .is_ok(),
    );
}

pub fn create_pair_code(conn: &Connection, tenant_id: &str) -> rusqlite::Result<(String, i64)> {
    let now = now_ms();
    let expires_at = now + PAIR_CODE_TTL_MS;
    let code = format!("pair_{}", random_token(20));
    let hash = sha256_hex(&code);
    conn.prepare_cached("DELETE FROM pair_codes WHERE tenant_id=?1")?
        .execute([tenant_id])?;
    conn.prepare_cached(
        "INSERT INTO pair_codes(code_hash, tenant_id, expires_at) VALUES (?1, ?2, ?3)",
    )?
    .execute(params![hash, tenant_id, expires_at])?;
    Ok((code, expires_at))
}

pub fn consume_pair_code(conn: &Connection, raw_code: &str) -> rusqlite::Result<Option<String>> {
    let trimmed = raw_code.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let hash = sha256_hex(trimmed);
    let now = now_ms();
    let tid: Option<String> = conn
        .prepare_cached(
            "DELETE FROM pair_codes WHERE code_hash=?1 AND expires_at>?2 RETURNING tenant_id",
        )?
        .query_row(params![hash, now], |r| r.get(0))
        .optional()?;
    let Some(tid) = tid else {
        return Ok(None);
    };
    let active: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM tenants WHERE id=?1 AND status='active')")?
        .query_row([&tid], |r| r.get(0))?;
    if !active {
        return Ok(None);
    }
    crate::db::mark_tenant_claimed(conn, &tid)?;
    Ok(Some(tid))
}

pub(crate) fn hmac_sha256_hex(secret: &str, parts: &[&[u8]]) -> String {
    let mut ctx = ring::hmac::Context::with_key(&ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes()));
    for part in parts { ctx.update(part); }
    hex::encode(ctx.sign().as_ref())
}

pub(crate) fn hmac_sha1_b64(secret: &str, parts: &[&[u8]]) -> String {
    let mut ctx = ring::hmac::Context::with_key(&ring::hmac::Key::new(
        ring::hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY,
        secret.as_bytes(),
    ));
    for part in parts { ctx.update(part); }
    base64::engine::general_purpose::STANDARD.encode(ctx.sign().as_ref())
}

pub fn sign_magic_token(secret: &str, tenant_id: &str, now: i64) -> String {
    let payload = format!("{tenant_id}:{}", now + MAGIC_LINK_TTL_MS);
    format!("{payload}:{}", hmac_sha256_hex(secret, &[payload.as_bytes()]))
}

pub fn verify_magic_token(secret: &str, token: &str, now: i64) -> Option<String> {
    let (payload, sig_hex) = token.rsplit_once(':')?;
    if !ct_eq(hmac_sha256_hex(secret, &[payload.as_bytes()]).as_bytes(), sig_hex.as_bytes()) { return None; }
    let (tenant_id, exp_str) = payload.split_once(':')?;
    let exp: i64 = exp_str.parse().ok()?;
    (exp >= now && !tenant_id.is_empty()).then(|| tenant_id.to_string())
}

pub fn sign_media_token(secret: &str, token: &str) -> String {
    hmac_sha256_hex(secret, &[b"media:", token.as_bytes()])
}

pub fn verify_media_token(secret: &str, token: &str, sig: &str) -> bool {
    ct_eq(sign_media_token(secret, token).as_bytes(), sig.trim().as_bytes())
}

fn signed_payload(secret: &str, domain: &[u8], payload: String) -> String {
    let encoded = hex::encode(payload);
    format!("{encoded}.{}", hmac_sha256_hex(secret, &[domain, encoded.as_bytes()]))
}

fn verified_payload(secret: &str, domain: &[u8], token: &str) -> Option<String> {
    let (encoded, sig) = token.split_once('.')?;
    if !ct_eq(hmac_sha256_hex(secret, &[domain, encoded.as_bytes()]).as_bytes(), sig.as_bytes()) { return None; }
    String::from_utf8(hex::decode(encoded).ok()?).ok()
}

pub fn sign_secret_handoff_token(
    secret: &str, tenant: &str, session: &str, thread: &str, challenge: &str, ttl_ms: i64,
) -> String {
    let exp = now_ms() + ttl_ms.min(900_000);
    let nonce = random_token(16);
    signed_payload(secret, b"secret-handoff:", format!("{tenant}|{session}|{thread}|{challenge}|{nonce}|{exp}"))
}

pub fn verify_secret_handoff_token(secret: &str, token: &str) -> Option<(String, String, String, String, i64)> {
    let raw = verified_payload(secret, b"secret-handoff:", token)?;
    let mut p = raw.split('|');
    let (tenant, session, thread, challenge, nonce) = (p.next()?, p.next()?, p.next()?, p.next()?, p.next()?);
    let exp: i64 = p.next()?.parse().ok()?;
    if p.next().is_some() || exp <= now_ms() || [tenant, session, thread, challenge, nonce].contains(&"")
        || !challenge.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_:.".contains(&b)) || matches!(challenge, "." | "..") {
        return None;
    }
    Some((tenant.into(), session.into(), thread.into(), challenge.into(), exp))
}

pub fn secret_handoff_url(base: &str, secret: &str, tenant: &str, session: &str, thread: &str, id: &str) -> String {
    let token = sign_secret_handoff_token(secret, tenant, session, thread, id, 900_000);
    format!("{}/handoff/secret/{token}", base.trim_end_matches('/'))
}

pub fn sign_handoff_token(secret: &str, tenant_id: &str, session_id: &str, thread_id: &str, ttl_ms: i64) -> String {
    let exp = now_ms() + ttl_ms.clamp(30_000, 3_600_000);
    signed_payload(secret, b"handoff:", format!("{tenant_id}|{session_id}|{thread_id}|{exp}"))
}

pub fn verify_handoff_token_with_exp(secret: &str, token: &str) -> Option<(String, String, String, i64)> {
    let raw = verified_payload(secret, b"handoff:", token.trim())?;
    let mut parts = raw.splitn(4, '|');
    let (tid, sid, thr, exp) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?.parse::<i64>().ok()?);
    (exp >= now_ms() && !tid.is_empty() && !sid.is_empty()).then(|| (tid.into(), sid.into(), thr.into(), exp))
}

pub fn handoff_url(public_url: &str, secret: &str, tenant_id: &str, session_id: &str, thread_id: &str) -> String {
    let tok = sign_handoff_token(secret, tenant_id, session_id, thread_id, 15 * 60_000);
    format!("{}/handoff/{tok}", public_url.trim_end_matches('/'))
}

pub fn sign_voice_stream_token(secret: &str, tenant_id: &str, call_id: &str, call_sid: &str, ttl_ms: i64) -> String {
    let (exp, nonce) = (now_ms() + ttl_ms.clamp(30_000, 600_000), random_token(12));
    signed_payload(secret, b"voice-ws:", format!("{tenant_id}|{call_id}|{call_sid}|{exp}|{nonce}"))
}

pub fn verify_voice_stream_token(secret: &str, token: &str) -> Option<(String, String, String, String, i64)> {
    let raw = verified_payload(secret, b"voice-ws:", token.trim())?;
    let mut p = raw.splitn(5, '|');
    let (tid, cid, sid, exp, nonce) = (p.next()?, p.next()?, p.next()?, p.next()?.parse::<i64>().ok()?, p.next()?);
    (exp >= now_ms() && !tid.is_empty() && !cid.is_empty() && !nonce.is_empty()).then(|| (tid.into(), cid.into(), sid.into(), nonce.into(), exp))
}

pub fn sign_provision_retry_token(secret: &str, op_id: &str, invite_code_hash: &str) -> String {
    let exp = (now_ms() + 3_600_000).to_string();
    let sig = hmac_sha256_hex(secret, &[b"prov-retry:", op_id.as_bytes(), b"|", invite_code_hash.as_bytes(), b"|", exp.as_bytes()]);
    format!("{exp}.{sig}")
}

pub fn verify_provision_retry_token(secret: &str, token: &str, op_id: &str, invite_code_hash: &str) -> bool {
    let Some((exp_s, sig_hex)) = token.trim().split_once('.') else { return false; };
    let Ok(exp) = exp_s.parse::<i64>() else { return false; };
    exp >= now_ms()
        && ct_eq(hmac_sha256_hex(secret, &[b"prov-retry:", op_id.as_bytes(), b"|", invite_code_hash.as_bytes(), b"|", exp_s.as_bytes()]).as_bytes(), sig_hex.as_bytes())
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

fn redeem_invite_by_hash(conn: &Connection, hash: &str, now: i64) -> rusqlite::Result<Option<String>> {
    let changed = conn.execute(
        "UPDATE invites SET used_at=?1
         WHERE code_hash=?2 AND used_at IS NULL AND expires_at >= ?1
           AND EXISTS (SELECT 1 FROM tenants t WHERE t.id = invites.tenant_id AND t.status IN ('active', 'provisioning'))",
        params![now, hash],
    )?;
    if changed == 0 {
        return Ok(None);
    }
    conn.query_row("SELECT tenant_id FROM invites WHERE code_hash=?1", [hash], |r| r.get(0)).optional()
}

/// Atomically redeems a single-use invite so concurrent redemptions can NEVER both succeed.
pub fn redeem_invite(conn: &Connection, code: &str) -> rusqlite::Result<Option<String>> {
    redeem_invite_by_hash(conn, &sha256_hex(code.trim()), now_ms())
}

pub fn revoke_unused_invites(conn: &Connection, tenant_id: &str) -> rusqlite::Result<usize> {
    conn.prepare_cached("DELETE FROM invites WHERE tenant_id=?1 AND used_at IS NULL")?
        .execute([tenant_id])
}

#[derive(Debug, Clone)]
pub enum ProvisionClaimOutcome {
    Created(crate::db::ProvisioningOpRow),
    IdempotentExisting(crate::db::ProvisioningOpRow),
    Conflict(String),
    InvalidOrExpired,
}

/// Atomically claims a single-use invite and creates (or returns idempotently for the same
/// `redeemer_id`) a durable `tenant_provisioning_ops` record. Concurrent claims by a different
/// redeemer are rejected with `Conflict`.
pub fn claim_invite_for_provisioning(
    conn: &mut Connection,
    code: &str,
    redeemer_id: &str,
    runtime_version: &str,
    worker_data_root: &std::path::Path,
    email_domain: &str,
) -> Result<ProvisionClaimOutcome, String> {
    let hash = sha256_hex(code.trim());
    let now = now_ms();
    let tx = conn.transaction().map_err(|e| e.to_string())?;

    // Check if an op already exists for this invite code hash (idempotent retry vs conflict).
    let existing_id: Option<(String, String)> = tx
        .query_row(
            "SELECT id, redeemer_id FROM tenant_provisioning_ops WHERE invite_code_hash=?1",
            [&hash],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    if let Some((op_id, prev_redeemer)) = existing_id {
        if prev_redeemer == redeemer_id {
            let op = crate::db::get_provisioning_op(&tx, &op_id)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "Provisioning op disappeared".to_string())?;
            if op.state == "released" {
                return Ok(ProvisionClaimOutcome::Conflict(
                    "This provisioning operation has been released and cannot be resumed".into(),
                ));
            }
            tx.commit().map_err(|e| e.to_string())?;
            return Ok(ProvisionClaimOutcome::IdempotentExisting(op));
        }
        return Ok(ProvisionClaimOutcome::Conflict(
            "This invitation code has already been claimed by another redeemer".into(),
        ));
    }

    // Atomically mark invite used if unexpired, unused, and target tenant is active.
    let Some(tenant_id) = redeem_invite_by_hash(&tx, &hash, now).map_err(|e| e.to_string())? else {
        return Ok(ProvisionClaimOutcome::InvalidOrExpired);
    };
    let slug: String = tx
        .query_row("SELECT slug FROM tenants WHERE id=?1", [&tenant_id], |r| r.get(0))
        .map_err(|e| e.to_string())?;

    let op_id = format!("prov_{}", uuid::Uuid::new_v4().simple());
    let worker_dir = worker_data_root.join("tenants").join(&tenant_id).to_string_lossy().to_string();
    let assigned_email = format!("{slug}@{email_domain}");
    tx.execute(
        "INSERT INTO tenant_provisioning_ops(
            id, tenant_id, invite_code_hash, redeemer_id, state, runtime_version,
            worker_data_dir, assigned_email, attempts, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, 'reserved', ?5, ?6, ?7, 1, ?8, ?8)",
        params![op_id, tenant_id, hash, redeemer_id, runtime_version, worker_dir, assigned_email, now],
    )
    .map_err(|e| e.to_string())?;
    let _ = tx.execute(
        "UPDATE tenants SET assigned_email=COALESCE(assigned_email, ?1) WHERE id=?2",
        params![assigned_email, tenant_id],
    );
    let op = crate::db::get_provisioning_op(&tx, &op_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "Provisioning op creation failed".to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(ProvisionClaimOutcome::Created(op))
}

fn issue_scoped_token(
    conn: &Connection,
    tenant_id: &str,
    scope: &str,
    prefix: &str,
) -> rusqlite::Result<String> {
    let token = format!("{prefix}{}", random_token(24));
    let hash = sha256_hex(&token);
    conn.execute(
        "INSERT INTO managed_gateway_tokens(token_hash, tenant_id, scope, created_at)
         VALUES (?1, ?2, ?3, ?4)",
        params![hash, tenant_id, scope, now_ms()],
    )?;
    Ok(token)
}

pub fn issue_gateway_token(
    conn: &Connection,
    tenant_id: &str,
    scope: &str,
) -> rusqlite::Result<String> {
    issue_scoped_token(conn, tenant_id, scope, "yori_gw_")
}

pub fn rotate_gateway_token(
    conn: &Connection,
    tenant_id: &str,
    scope: &str,
) -> rusqlite::Result<String> {
    let now = now_ms();
    conn.prepare_cached(
        "UPDATE managed_gateway_tokens SET revoked_at=?1
         WHERE tenant_id=?2 AND scope=?3 AND revoked_at IS NULL",
    )?
    .execute(params![now, tenant_id, scope])?;
    let token = if scope == "llm_proxy" {
        format!("yori_vkey_{}", random_token(32))
    } else {
        random_token(32)
    };
    let hash = sha256_hex(&token);
    conn.prepare_cached(
        "INSERT INTO managed_gateway_tokens(token_hash, tenant_id, scope, created_at)
         VALUES (?1, ?2, ?3, ?4)",
    )?
    .execute(params![hash, tenant_id, scope, now])?;
    Ok(token)
}

/// Revokes any active capture tokens for `tenant_id` and issues a fresh `yori_cap_` token.
pub fn rotate_capture_token(conn: &Connection, tenant_id: &str) -> rusqlite::Result<(String, i64)> {
    let now = now_ms();
    let tx = conn.unchecked_transaction()?;
    tx.execute(
        "UPDATE managed_gateway_tokens SET revoked_at=?1
         WHERE tenant_id=?2 AND scope='capture' AND revoked_at IS NULL",
        params![now, tenant_id],
    )?;
    let token = issue_scoped_token(&tx, tenant_id, "capture", "yori_cap_")?;
    tx.commit()?;
    Ok((token, now))
}

pub fn revoke_capture_tokens(conn: &Connection, tenant_id: &str) -> rusqlite::Result<usize> {
    conn.prepare_cached(
        "UPDATE managed_gateway_tokens SET revoked_at=?1
         WHERE tenant_id=?2 AND scope='capture' AND revoked_at IS NULL",
    )?
    .execute(params![now_ms(), tenant_id])
}

pub fn capture_token_info(conn: &Connection, tenant_id: &str) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached(
        "SELECT created_at FROM managed_gateway_tokens
         WHERE tenant_id=?1 AND scope='capture' AND revoked_at IS NULL
         ORDER BY created_at DESC LIMIT 1",
    )?
    .query_row(params![tenant_id], |r| r.get(0))
    .optional()
}

pub fn verify_gateway_token(
    conn: &Connection,
    bearer: &str,
    required_scope: &str,
) -> rusqlite::Result<Option<String>> {
    let hash = sha256_hex(bearer);
    conn.prepare_cached(
        "SELECT g.tenant_id FROM managed_gateway_tokens g
         JOIN tenants t ON t.id = g.tenant_id
         WHERE g.token_hash=?1 AND g.scope=?2 AND g.revoked_at IS NULL AND t.status='active'",
    )?
    .query_row(params![hash, required_scope], |r| r.get(0))
    .optional()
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
    conn.prepare_cached("SELECT id FROM tenants WHERE bridge_token_hash=?1 AND status='active'")?
        .query_row([&hash], |r| r.get(0))
        .optional()
}

pub const LINK_CHALLENGE_TTL_MS: i64 = 10 * 60 * 1000; // 10 minutes

fn keyed_challenge_hash(secret: &str, code: &str) -> String {
    hmac_sha256_hex(secret, &[b"link-challenge:", code.trim().to_ascii_uppercase().as_bytes()])
}

/// Issues a short-lived, single-use, cryptographically random channel verification challenge
/// from an authenticated owner session, bound strictly to `(tenant_id, channel_id, provider_account, peer_id)`
/// and private conversations only.
#[allow(clippy::too_many_arguments)]
pub fn issue_channel_link_challenge(
    conn: &Connection,
    secret: &str,
    tenant_id: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    conversation_kind: &str,
    issued_by: &str,
    ttl_ms: i64,
) -> Result<(String, i64), String> {
    if conversation_kind != "private" {
        return Err("Channel verification challenges are only allowed for private conversations".into());
    }
    if channel_id.trim().is_empty() || peer_id.trim().is_empty() {
        return Err("channel_id and peer_id are required".into());
    }
    let raw = random_token(8).to_ascii_uppercase(); // 16 hex chars (64-bit entropy)
    let full_code = format!("{}-{}-{}-{}", &raw[0..4], &raw[4..8], &raw[8..12], &raw[12..16]);
    let hash = keyed_challenge_hash(secret, &full_code);
    let now = now_ms();
    let expires_at = now + ttl_ms.clamp(60_000, 30 * 60 * 1000);
    // Invalidate any prior unused challenge for this exact binding.
    let _ = conn.execute(
        "UPDATE channel_link_challenges SET revoked_at=?1
         WHERE tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5
           AND used_at IS NULL AND revoked_at IS NULL",
        params![now, tenant_id, channel_id, provider_account, peer_id],
    );
    conn.execute(
        "INSERT INTO channel_link_challenges(
            code_hash, tenant_id, channel_id, provider_account, peer_id,
            conversation_kind, issued_by, attempts, max_attempts, expires_at, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, 'private', ?6, 0, 5, ?7, ?8)",
        params![hash, tenant_id, channel_id, provider_account, peer_id, issued_by, expires_at, now],
    )
    .map_err(|e| e.to_string())?;
    Ok((full_code, expires_at))
}

/// Matches an owner-entered identity (e.g. phone `+1 (236) 978-0550` or chat ID) against
/// the channel-reported `peer_id` or `sender_id`.
fn identity_matches(expected: &str, actual: &str) -> bool {
    let e = expected.trim();
    let a = actual.trim();
    if e.is_empty() || a.is_empty() {
        return false;
    }
    if e.eq_ignore_ascii_case(a) {
        return true;
    }
    let norm_phone = |s: &str| -> Option<String> {
        let digits: String = s.chars().filter(|c| c.is_ascii_digit()).collect();
        let non_phone = s
            .chars()
            .any(|c| !c.is_ascii_digit() && !matches!(c, '+' | '-' | '(' | ')' | ' ' | '.'));
        (!non_phone && digits.len() >= 7).then_some(digits)
    };
    matches!((norm_phone(e), norm_phone(a)), (Some(ed), Some(ad)) if ed == ad)
}

/// Verifies a challenge arriving directly from the actual channel `(channel_id, provider_account, peer_id)`.
/// Enforces single-use atomic consumption, attempt limits, expiry, private conversation binding,
/// and cross-tenant uniqueness.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn verify_channel_link_from_channel(
    conn: &mut Connection,
    secret: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    conversation_kind: &str,
    code: &str,
    display_label: &str,
) -> Result<crate::db::VerifiedChannelLink, String> {
    verify_channel_link_from_channel_with_sender(
        conn,
        secret,
        channel_id,
        provider_account,
        peer_id,
        None,
        conversation_kind,
        code,
        display_label,
    )
}

/// Same as `verify_channel_link_from_channel`, also matching `sender_id` when the channel's
/// `peer_id` is an opaque conversation UUID (e.g., Linq iMessage `chat_id`) while the owner
/// entered their phone number/handle in Owner Desk, and binding optional empty `provider_account`
/// on the challenge to the actual inbound provider account.
#[allow(clippy::too_many_arguments)]
pub fn verify_channel_link_from_channel_with_sender(
    conn: &mut Connection,
    secret: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    sender_id: Option<&str>,
    conversation_kind: &str,
    code: &str,
    display_label: &str,
) -> Result<crate::db::VerifiedChannelLink, String> {
    if conversation_kind != "private" {
        return Err("Verification must be sent in a private direct conversation".into());
    }
    let now = now_ms();
    let hash = keyed_challenge_hash(secret, code);
    let tx = conn.transaction().map_err(|e| e.to_string())?;

    struct ChallengeRow {
        tenant_id: String,
        provider_account: String,
        peer_id: String,
        kind: String,
        attempts: i64,
        max_attempts: i64,
        expires_at: i64,
        used_at: Option<i64>,
        revoked_at: Option<i64>,
    }

    let matches_sender = |acct: &str, c_peer: &str| -> bool {
        let acct_ok = acct.trim().is_empty()
            || acct.trim().eq_ignore_ascii_case(provider_account.trim());
        let peer_ok = identity_matches(c_peer, peer_id)
            || sender_id.is_some_and(|s| identity_matches(c_peer, s));
        acct_ok && peer_ok
    };

    let found: Option<ChallengeRow> = tx
        .query_row(
            "SELECT tenant_id, provider_account, peer_id, conversation_kind, attempts, max_attempts, expires_at, used_at, revoked_at
             FROM channel_link_challenges WHERE code_hash=?1 AND channel_id=?2",
            params![hash, channel_id],
            |r| {
                Ok(ChallengeRow {
                    tenant_id: r.get(0)?, provider_account: r.get(1)?, peer_id: r.get(2)?,
                    kind: r.get(3)?, attempts: r.get(4)?, max_attempts: r.get(5)?,
                    expires_at: r.get(6)?, used_at: r.get(7)?, revoked_at: r.get(8)?,
                })
            },
        )
        .optional()
        .map_err(|e| e.to_string())?;

    let Some(ChallengeRow { tenant_id, kind, attempts, max_attempts, expires_at, used_at, revoked_at, .. }) =
        found.filter(|c| matches_sender(&c.provider_account, &c.peer_id))
    else {
        // Increment attempt counter on any active challenge for this peer/sender to rate-limit brute force.
        let candidate_hashes: Vec<String> = tx
            .prepare(
                "SELECT code_hash, provider_account, peer_id FROM channel_link_challenges
                 WHERE channel_id=?1 AND used_at IS NULL AND revoked_at IS NULL AND expires_at >= ?2",
            )
            .and_then(|mut stmt| {
                let rows = stmt.query_map(params![channel_id, now], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
                })?;
                Ok(rows.flatten().filter(|(_, acct, cp)| matches_sender(acct, cp)).map(|(h, _, _)| h).collect())
            })
            .unwrap_or_default();
        for ch_hash in candidate_hashes {
            let _ = tx.execute(
                "UPDATE channel_link_challenges
                 SET attempts = attempts + 1,
                     revoked_at = CASE WHEN attempts + 1 >= max_attempts THEN ?1 ELSE revoked_at END
                 WHERE code_hash=?2 AND used_at IS NULL AND revoked_at IS NULL AND expires_at >= ?1",
                params![now, ch_hash],
            );
        }
        let _ = tx.commit();
        return Err("Invalid or expired verification code".into());
    };

    if kind != "private" || used_at.is_some() || revoked_at.is_some() || expires_at < now || attempts >= max_attempts {
        return Err("Verification code is expired, revoked, or already used".into());
    }

    // Atomically consume the challenge.
    let consumed = tx
        .execute(
            "UPDATE channel_link_challenges
             SET used_at=?1, attempts=attempts+1
             WHERE code_hash=?2 AND used_at IS NULL AND revoked_at IS NULL AND expires_at >= ?1 AND attempts < max_attempts",
            params![now, hash],
        )
        .map_err(|e| e.to_string())?;
    if consumed != 1 {
        return Err("Verification code was already consumed".into());
    }

    // Retire any expired active links first so expired cross-tenant bindings never block reassignment.
    let _ = crate::db::retire_expired_verified_links(&tx, now);

    // Check if another tenant holds an active verified link for this exact shared identity.
    let other_tenant: Option<String> = tx
        .query_row(
            "SELECT tenant_id FROM verified_channel_links
             WHERE channel_id=?1 AND provider_account=?2 AND peer_id=?3
               AND status='active' AND tenant_id != ?4
               AND (expires_at IS NULL OR expires_at > ?5)
             LIMIT 1",
            params![channel_id, provider_account, peer_id, tenant_id, now],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    if other_tenant.is_some() {
        return Err("This channel identity is already linked to another owner; unlink it first".into());
    }

    // Revoke any previous link for this same tenant+channel+account+peer before inserting the fresh verified link.
    let _ = tx.execute(
        "UPDATE verified_channel_links
         SET status='revoked', revoked_at=COALESCE(revoked_at, ?1), updated_at=?1
         WHERE tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5 AND status='active'",
        params![now, tenant_id, channel_id, provider_account, peer_id],
    );

    let bound_sender = sender_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(peer_id);
    let label = if bound_sender != peer_id {
        format!("{channel_id}:{bound_sender}")
    } else {
        display_label.to_string()
    };

    let link_id = format!("lnk_{}", uuid::Uuid::new_v4().simple());
    tx.execute(
        "INSERT INTO verified_channel_links(
            id, tenant_id, owner_id, channel_id, provider_account, peer_id,
            display_label, status, verified_at, updated_at, sender_id
         ) VALUES (?1, ?2, 'owner', ?3, ?4, ?5, ?6, 'active', ?7, ?7, ?8)",
        params![link_id, tenant_id, channel_id, provider_account, peer_id, label, now, bound_sender],
    )
    .map_err(|e| e.to_string())?;

    // Set preferred link automatically if owner has not chosen one yet.
    let _ = tx.execute(
        "INSERT OR IGNORE INTO owner_preferences(tenant_id, preferred_link_id, updated_at) VALUES (?1, ?2, ?3)",
        params![tenant_id, link_id, now],
    );

    tx.commit().map_err(|e| e.to_string())?;
    crate::db::get_verified_link_by_id(conn, &tenant_id, &link_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "Verified link creation failed".into())
}

/// Immediately revokes a verified channel link and invalidates all open challenges for that binding.
pub fn revoke_channel_link(conn: &mut Connection, tenant_id: &str, link_id: &str) -> Result<bool, String> {
    (|| -> rusqlite::Result<bool> {
        let now = now_ms();
        let tx = conn.transaction()?;
        let Some((channel_id, provider_account, peer_id)): Option<(String, String, String)> = tx
            .query_row(
                "SELECT channel_id, provider_account, peer_id FROM verified_channel_links WHERE id=?1 AND tenant_id=?2",
                params![link_id, tenant_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
        else {
            return Ok(false);
        };
        tx.execute(
            "UPDATE verified_channel_links SET status='revoked', revoked_at=COALESCE(revoked_at, ?1), updated_at=?1
             WHERE id=?2 AND tenant_id=?3",
            params![now, link_id, tenant_id],
        )?;
        let _ = tx.execute(
            "UPDATE channel_link_challenges SET revoked_at=COALESCE(revoked_at, ?1)
             WHERE tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5 AND used_at IS NULL",
            params![now, tenant_id, channel_id, provider_account, peer_id],
        );
        // Hold any queued outbox rows targeted at this revoked link immediately (by link ID or binding).
        let _ = tx.execute(
            "UPDATE outbox SET delivery_state='held', status='held', suppression_reason='link_revoked_or_expired',
                 fence=((fence >> 4) << 4) + 3
             WHERE delivery_state='queued'
               AND (destination_link_id=?1 OR (tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5))",
            params![link_id, tenant_id, channel_id, provider_account, peer_id],
        );
        let _ = tx.execute(
            "UPDATE schedule_deliveries SET delivery_state='held'
             WHERE outbox_id IN (
                 SELECT id FROM outbox
                 WHERE delivery_state='held'
                   AND (destination_link_id=?1 OR (tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5))
             )",
            params![link_id, tenant_id, channel_id, provider_account, peer_id],
        );
        tx.commit()?;
        Ok(true)
    })()
    .map_err(|e| e.to_string())
}

pub fn parse_cookie<'a>(cookie_header: &'a str, name: &str) -> Option<&'a str> {
    cookie_header.split(';').find_map(|part| {
        let (k, v) = part.trim().split_once('=')?;
        (k.trim() == name).then_some(v.trim())
    })
}

pub const LINQ_WEBHOOK_SKEW_SECS: i64 = 300;

pub fn verify_linq_signature_at(
    secret: &str, timestamp: &str, body: &[u8], signature_hex: &str, now_secs: i64,
) -> bool {
    let ts_trimmed = timestamp.trim();
    let Ok(raw_ts) = ts_trimmed.parse::<i64>() else { return false; };
    if raw_ts <= 0 { return false; }
    let ts_secs = if raw_ts >= 100_000_000_000 { raw_ts / 1000 } else { raw_ts };
    if now_secs.abs_diff(ts_secs) > LINQ_WEBHOOK_SKEW_SECS as u64 { return false; }
    let expected = hmac_sha256_hex(secret, &[ts_trimmed.as_bytes(), b".", body]);
    let cleaned = signature_hex.strip_prefix("sha256=").unwrap_or(signature_hex).trim();
    ct_eq(expected.as_bytes(), cleaned.as_bytes())
}

pub fn verify_linq_signature(secret: &str, timestamp: &str, body: &[u8], signature_hex: &str) -> bool {
    verify_linq_signature_at(secret, timestamp, body, signature_hex, now_ms() / 1000)
}

pub fn verify_twilio_signature(
    auth_token: &str, full_url: &str, sorted_params: &[(String, String)], header_sig: &str,
) -> bool {
    let mut parts: Vec<&[u8]> = Vec::with_capacity(1 + sorted_params.len() * 2);
    parts.push(full_url.as_bytes());
    for (k, v) in sorted_params { parts.push(k.as_bytes()); parts.push(v.as_bytes()); }
    ct_eq(hmac_sha1_b64(auth_token, &parts).as_bytes(), header_sig.trim().as_bytes())
}

pub fn verify_telegram_secret(expected: &str, provided: Option<&str>) -> bool {
    provided.is_some_and(|actual| ct_eq_secret(expected.as_bytes(), actual.as_bytes()))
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
        assert_eq!(verified.token_hash.as_deref(), Some(sha256_hex(&raw).as_str()));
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

        // Known-answer vectors (FIPS 180-4 SHA-256 + RFC 4231 test case 2 HMAC-SHA256)
        assert_eq!(sha256_hex("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        assert_eq!(hmac_sha256_hex("Jefe", &[b"what do ya want for nothing?"]), "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");

        // Linq HMAC-SHA256 with ±5 min timestamp freshness window & overflow-proof negative/i64::MIN guard
        let fresh_ts = (now_ms() / 1000).to_string();
        let sig = hmac_sha256_hex("linq-sec", &[fresh_ts.as_bytes(), b".", br#"{"hello":1}"#]);
        assert!(verify_linq_signature("linq-sec", &fresh_ts, br#"{"hello":1}"#, &sig));
        assert!(!verify_linq_signature("linq-sec", &fresh_ts, br#"{"hello":2}"#, &sig));
        assert!(!verify_linq_signature_at("linq-sec", &i64::MIN.to_string(), br#"{"hello":1}"#, &sig, 1_700_000_000));
        let stale_sig = hmac_sha256_hex("linq-sec", &[b"1700000000.", br#"{"hello":1}"#]);
        assert!(!verify_linq_signature("linq-sec", "1700000000", br#"{"hello":1}"#, &stale_sig));

        // Twilio HMAC-SHA1
        let params = vec![("Body".to_string(), "Hi".to_string()), ("From".to_string(), "+1555".to_string())];
        let tsig = hmac_sha1_b64("tw-auth", &[b"https://yori.example/hooks/twilio/smsBodyHiFrom+1555"]);
        assert!(verify_twilio_signature("tw-auth", "https://yori.example/hooks/twilio/sms", &params, &tsig));
        assert!(!verify_twilio_signature("tw-auth", "https://yori.example/hooks/twilio/sms", &params, "bad"));

        // Telegram secret token
        assert!(verify_telegram_secret("tg-sec", Some("tg-sec")));
        assert!(!verify_telegram_secret("tg-sec", Some("wrong")));
    }

    #[test]
    fn linq_channel_verify_matches_sender_phone_and_binds_chat_uuid_and_bot_account() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        // Owner issues challenge with phone number & empty optional provider_account
        let (code, _) = issue_channel_link_challenge(
            &conn,
            "sec",
            "default",
            "linq",
            "",
            "+1 (555) 010-0550",
            "private",
            "owner",
            LINK_CHALLENGE_TTL_MS,
        )
        .unwrap();

        // Wrong sender must fail closed
        assert!(verify_channel_link_from_channel_with_sender(
            &mut conn,
            "sec",
            "linq",
            "+15550100100",
            "6c1b1405-chat-uuid",
            Some("+19995550000"),
            "private",
            &code,
            "linq:6c1b1405-chat-uuid",
        )
        .is_err());

        // Real Linq webhook with opaque chat UUID peer_id, matching E.164 sender_id, and bot provider_account succeeds
        let link = verify_channel_link_from_channel_with_sender(
            &mut conn,
            "sec",
            "linq",
            "+15550100100",
            "6c1b1405-chat-uuid",
            Some("+15550100550"),
            "private",
            &code,
            "linq:6c1b1405-chat-uuid",
        )
        .unwrap();
        assert_eq!(link.channel_id, "linq");
        assert_eq!(link.provider_account, "+15550100100");
        assert_eq!(link.peer_id, "6c1b1405-chat-uuid");
        assert_eq!(link.sender_id, "+15550100550");
        assert_eq!(link.display_label, "linq:+15550100550");
    }

    #[test]
    fn verify_bridge_token_rejects_suspended_and_teardown_tenants() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
             VALUES ('ten_b', 'bob', 'http://127.0.0.1:8787', '', 'UTC', 22, 8, 1)",
            [],
        )
        .unwrap();

        let tok = issue_bridge_token(&conn, "ten_b").unwrap();
        assert_eq!(
            verify_bridge_token(&conn, &tok).unwrap().as_deref(),
            Some("ten_b")
        );

        assert!(db::set_tenant_status(&conn, "ten_b", "suspended").unwrap());
        assert!(verify_bridge_token(&conn, &tok).unwrap().is_none());

        assert!(db::set_tenant_status(&conn, "ten_b", "active").unwrap());
        assert_eq!(
            verify_bridge_token(&conn, &tok).unwrap().as_deref(),
            Some("ten_b")
        );

        db::teardown_tenant_access(&mut conn, "ten_b").unwrap();
        assert!(verify_bridge_token(&conn, &tok).unwrap().is_none());
    }

    #[test]
    fn redeem_invite_trims_whitespace_and_rejects_inactive_tenant() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at, status)
             VALUES ('ten_susp', 'susp', 'http://127.0.0.1:8787', '', 'UTC', 22, 8, 1, 'suspended')",
            [],
        )
        .unwrap();

        let susp_code = create_invite(&conn, "ten_susp", 60_000).unwrap();
        assert!(redeem_invite(&conn, &susp_code).unwrap().is_none());

        // Reactivating allows the still-unused invite to be redeemed even with surrounding whitespace
        db::set_tenant_status(&conn, "ten_susp", "active").unwrap();
        let padded = format!("  {susp_code}\n\t");
        assert_eq!(
            redeem_invite(&conn, &padded).unwrap().as_deref(),
            Some("ten_susp")
        );
        // Single-use: second redemption fails
        assert!(redeem_invite(&conn, &susp_code).unwrap().is_none());
    }

    #[test]
    fn link_challenge_failed_attempts_accumulate_across_phone_variants() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let (code, _) = issue_channel_link_challenge(
            &conn,
            "sec",
            "default",
            "twilio_sms",
            "+15550001111",
            "+15551234567",
            "private",
            "owner",
            LINK_CHALLENGE_TTL_MS,
        )
        .unwrap();

        let variants = [
            "+15551234567",
            "1 (555) 123-4567",
            "+1-555-123-4567",
            "1.555.123.4567",
            "15551234567",
        ];
        for (idx, variant) in variants.iter().enumerate() {
            let err = verify_channel_link_from_channel_with_sender(
                &mut conn,
                "sec",
                "twilio_sms",
                "+15550001111",
                variant,
                Some(variant),
                "private",
                &format!("WRONG-{idx}"),
                variant,
            )
            .unwrap_err();
            assert!(err.contains("Invalid or expired"));
        }

        // At max_attempts (5), challenge is revoked and even the real code must be rejected
        let locked = verify_channel_link_from_channel_with_sender(
            &mut conn,
            "sec",
            "twilio_sms",
            "+15550001111",
            "+15551234567",
            None,
            "private",
            &code,
            "+15551234567",
        );
        assert!(locked.is_err());
    }

    #[test]
    fn claim_invite_for_provisioning_cannot_resurrect_released_op() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
             VALUES ('ten_rel', 'rel', 'http://127.0.0.1:8787', '', 'UTC', 22, 8, 1)",
            [],
        )
        .unwrap();
        let code = create_invite(&conn, "ten_rel", 60_000).unwrap();
        let tmp = tempfile::tempdir().unwrap();

        let op = match claim_invite_for_provisioning(
            &mut conn,
            &code,
            "dev-1",
            "0.3.1",
            tmp.path(),
            "yori.local",
        )
        .unwrap()
        {
            ProvisionClaimOutcome::Created(op) => op,
            other => panic!("expected Created, got {other:?}"),
        };

        conn.execute(
            "UPDATE tenant_provisioning_ops SET state='released' WHERE id=?1",
            [&op.id],
        )
        .unwrap();

        let retry = claim_invite_for_provisioning(
            &mut conn,
            &code,
            "dev-1",
            "0.3.1",
            tmp.path(),
            "yori.local",
        )
        .unwrap();
        assert!(matches!(retry, ProvisionClaimOutcome::Conflict(_)));
    }

    #[test]
    fn password_pbkdf2_validation_and_verification() {
        assert!(hash_password("short7b").is_err());
        assert!(hash_password("exact8ch").is_ok());
        assert!(hash_password(&"a".repeat(129)).is_err());

        // Leading/trailing spaces are preserved (no trimming)
        let pw = "  secret pass 12  ";
        let hash = hash_password(pw).unwrap();
        let parts: Vec<&str> = hash.split('$').collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0], "pbkdf2_sha256");
        assert_eq!(parts[1], "10000");
        assert_eq!(parts[2].len(), 32);
        assert_eq!(parts[3].len(), 64);

        assert!(verify_password(pw, &hash));
        assert!(!verify_password(pw.trim(), &hash));
        assert!(!verify_password("wrong password 12", &hash));
        assert!(!verify_password(pw, &format!("pbkdf2_sha256$9999${}${}", parts[2], parts[3])));
        assert!(!verify_password(pw, &format!("pbkdf2_sha256$2000001${}${}", parts[2], parts[3])));
        assert!(!verify_password(pw, "bad$format"));
        assert!(hash_password(&"x".repeat(128)).is_ok());
        verify_password_dummy(pw);
    }

    #[test]
    fn pair_codes_revoke_unused_invites_and_rotate_gateway_tokens() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
             VALUES ('ten_p', 'pairer', 'http://127.0.0.1:8787', '', 'UTC', 22, 8, 1)",
            [],
        )
        .unwrap();

        // Pair code replaces previous code, consumes once, marks tenant claimed
        let (code1, _) = create_pair_code(&conn, "ten_p").unwrap();
        assert!(code1.starts_with("pair_"));
        let (code2, exp2) = create_pair_code(&conn, "ten_p").unwrap();
        assert!(exp2 > now_ms());
        assert!(consume_pair_code(&conn, &code1).unwrap().is_none());
        assert_eq!(consume_pair_code(&conn, &code2).unwrap().as_deref(), Some("ten_p"));
        assert!(consume_pair_code(&conn, &code2).unwrap().is_none());
        assert!(db::is_tenant_claimed(&conn, "ten_p").unwrap());

        // Inactive tenant rejects pair code
        let (code3, _) = create_pair_code(&conn, "ten_p").unwrap();
        db::set_tenant_status(&conn, "ten_p", "suspended").unwrap();
        assert!(consume_pair_code(&conn, &code3).unwrap().is_none());
        db::set_tenant_status(&conn, "ten_p", "active").unwrap();

        // revoke_unused_invites deletes unused rows ONLY, preserving used_at IS NOT NULL rows
        let used_inv = create_invite(&conn, "ten_p", 60_000).unwrap();
        assert_eq!(redeem_invite(&conn, &used_inv).unwrap().as_deref(), Some("ten_p"));
        let _unused_1 = create_invite(&conn, "ten_p", 60_000).unwrap();
        let _unused_2 = create_invite(&conn, "ten_p", 60_000).unwrap();
        assert_eq!(revoke_unused_invites(&conn, "ten_p").unwrap(), 2);
        let remaining_used: i64 = conn
            .query_row("SELECT COUNT(*) FROM invites WHERE tenant_id='ten_p' AND used_at IS NOT NULL", [], |r| r.get(0))
            .unwrap();
        assert_eq!(remaining_used, 1);

        // rotate_gateway_token revokes old token of same scope without affecting other scopes
        let llm_1 = rotate_gateway_token(&conn, "ten_p", "llm_proxy").unwrap();
        assert!(llm_1.starts_with("yori_vkey_"));
        let del_1 = rotate_gateway_token(&conn, "ten_p", "deliver").unwrap();
        assert!(!del_1.starts_with("yori_vkey_"));
        assert_eq!(verify_gateway_token(&conn, &llm_1, "llm_proxy").unwrap().as_deref(), Some("ten_p"));
        assert_eq!(verify_gateway_token(&conn, &del_1, "deliver").unwrap().as_deref(), Some("ten_p"));

        let llm_2 = rotate_gateway_token(&conn, "ten_p", "llm_proxy").unwrap();
        assert!(verify_gateway_token(&conn, &llm_1, "llm_proxy").unwrap().is_none());
        assert_eq!(verify_gateway_token(&conn, &llm_2, "llm_proxy").unwrap().as_deref(), Some("ten_p"));
        assert_eq!(verify_gateway_token(&conn, &del_1, "deliver").unwrap().as_deref(), Some("ten_p"));
    }
}
