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

/// Atomically redeems a single-use invite so concurrent redemptions can NEVER both succeed.
pub fn redeem_invite(conn: &Connection, code: &str) -> rusqlite::Result<Option<String>> {
    let hash = sha256_hex(code);
    let now = now_ms();
    let changed = conn.execute(
        "UPDATE invites SET used_at=?1 WHERE code_hash=?2 AND used_at IS NULL AND expires_at >= ?1",
        params![now, &hash],
    )?;
    if changed == 0 {
        return Ok(None);
    }
    conn.query_row(
        "SELECT tenant_id FROM invites WHERE code_hash=?1",
        [&hash],
        |r| r.get(0),
    )
    .optional()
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
            tx.commit().map_err(|e| e.to_string())?;
            return Ok(ProvisionClaimOutcome::IdempotentExisting(op));
        }
        return Ok(ProvisionClaimOutcome::Conflict(
            "This invitation code has already been claimed by another redeemer".into(),
        ));
    }

    // Atomically mark invite used if unexpired and unused.
    let changed = tx
        .execute(
            "UPDATE invites SET used_at=?1 WHERE code_hash=?2 AND used_at IS NULL AND expires_at >= ?1",
            params![now, &hash],
        )
        .map_err(|e| e.to_string())?;
    if changed == 0 {
        return Ok(ProvisionClaimOutcome::InvalidOrExpired);
    }
    let tenant_id: String = tx
        .query_row(
            "SELECT tenant_id FROM invites WHERE code_hash=?1",
            [&hash],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    let slug: String = tx
        .query_row("SELECT slug FROM tenants WHERE id=?1", [&tenant_id], |r| {
            r.get(0)
        })
        .map_err(|e| e.to_string())?;

    let op_id = format!("prov_{}", uuid::Uuid::new_v4().simple());
    let worker_dir = worker_data_root
        .join("tenants")
        .join(&tenant_id)
        .to_string_lossy()
        .to_string();
    let assigned_email = format!("{slug}@{email_domain}");
    tx.execute(
        "INSERT INTO tenant_provisioning_ops(
            id, tenant_id, invite_code_hash, redeemer_id, state, runtime_version,
            worker_data_dir, assigned_email, attempts, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, 'reserved', ?5, ?6, ?7, 1, ?8, ?8)",
        params![
            op_id,
            tenant_id,
            hash,
            redeemer_id,
            runtime_version,
            worker_dir,
            assigned_email,
            now
        ],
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

pub fn issue_gateway_token(
    conn: &Connection,
    tenant_id: &str,
    scope: &str,
) -> rusqlite::Result<String> {
    let token = format!("yori_gw_{}", random_token(24));
    let hash = sha256_hex(&token);
    conn.execute(
        "INSERT INTO managed_gateway_tokens(token_hash, tenant_id, scope, created_at)
         VALUES (?1, ?2, ?3, ?4)",
        params![hash, tenant_id, scope, now_ms()],
    )?;
    Ok(token)
}

pub fn verify_gateway_token(
    conn: &Connection,
    bearer: &str,
    required_scope: &str,
) -> rusqlite::Result<Option<String>> {
    let hash = sha256_hex(bearer);
    conn.query_row(
        "SELECT g.tenant_id FROM managed_gateway_tokens g
         JOIN tenants t ON t.id = g.tenant_id
         WHERE g.token_hash=?1 AND g.scope=?2 AND g.revoked_at IS NULL AND t.status='active'",
        params![hash, required_scope],
        |r| r.get(0),
    )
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
    conn.query_row(
        "SELECT id FROM tenants WHERE bridge_token_hash=?1",
        [&hash],
        |r| r.get(0),
    )
    .optional()
}

pub const LINK_CHALLENGE_TTL_MS: i64 = 10 * 60 * 1000; // 10 minutes

fn keyed_challenge_hash(secret: &str, code: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("hmac key");
    mac.update(b"link-challenge:");
    mac.update(code.trim().to_ascii_uppercase().as_bytes());
    hex::encode(mac.finalize().into_bytes())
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
    let code = format!("{}-{}", &raw[0..4], &raw[4..8]);
    let full_code = format!("{code}-{}-{}", &raw[8..12], &raw[12..16]);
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
        params![
            hash,
            tenant_id,
            channel_id,
            provider_account,
            peer_id,
            issued_by,
            expires_at,
            now
        ],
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

    let found: Option<ChallengeRow> = tx
        .query_row(
            "SELECT tenant_id, provider_account, peer_id, conversation_kind, attempts, max_attempts, expires_at, used_at, revoked_at
             FROM channel_link_challenges
             WHERE code_hash=?1 AND channel_id=?2",
            params![hash, channel_id],
            |r| {
                Ok(ChallengeRow {
                    tenant_id: r.get(0)?,
                    provider_account: r.get(1)?,
                    peer_id: r.get(2)?,
                    kind: r.get(3)?,
                    attempts: r.get(4)?,
                    max_attempts: r.get(5)?,
                    expires_at: r.get(6)?,
                    used_at: r.get(7)?,
                    revoked_at: r.get(8)?,
                })
            },
        )
        .optional()
        .map_err(|e| e.to_string())?;

    let matched = found.filter(|c| {
        let acct_ok = c.provider_account.trim().is_empty()
            || c.provider_account.trim().eq_ignore_ascii_case(provider_account.trim());
        let peer_ok = identity_matches(&c.peer_id, peer_id)
            || sender_id.is_some_and(|s| identity_matches(&c.peer_id, s));
        acct_ok && peer_ok
    });

    let Some(ChallengeRow {
        tenant_id,
        kind,
        attempts,
        max_attempts,
        expires_at,
        used_at,
        revoked_at,
        ..
    }) = matched
    else {
        // Increment attempt counter on any active challenge for this peer/sender to rate-limit brute force.
        let sender_val = sender_id.unwrap_or("");
        let _ = tx.execute(
            "UPDATE channel_link_challenges
             SET attempts = attempts + 1,
                 revoked_at = CASE WHEN attempts + 1 >= max_attempts THEN ?1 ELSE revoked_at END
             WHERE channel_id=?2
               AND (provider_account=?3 OR provider_account='')
               AND (peer_id=?4 OR (?5 != '' AND peer_id=?5))
               AND used_at IS NULL AND revoked_at IS NULL AND expires_at >= ?1",
            params![now, channel_id, provider_account, peer_id, sender_val],
        );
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
        params![
            link_id,
            tenant_id,
            channel_id,
            provider_account,
            peer_id,
            label,
            now,
            bound_sender,
        ],
    )
    .map_err(|e| e.to_string())?;

    // Set preferred link automatically if owner has not chosen one yet.
    let _ = tx.execute(
        "INSERT OR IGNORE INTO owner_preferences(tenant_id, preferred_link_id, updated_at)
         VALUES (?1, ?2, ?3)",
        params![tenant_id, link_id, now],
    );

    tx.commit().map_err(|e| e.to_string())?;
    crate::db::get_verified_link_by_id(conn, &tenant_id, &link_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "Verified link creation failed".into())
}

/// Immediately revokes a verified channel link and invalidates all open challenges for that binding.
pub fn revoke_channel_link(
    conn: &mut Connection,
    tenant_id: &str,
    link_id: &str,
) -> Result<bool, String> {
    let now = now_ms();
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let binding: Option<(String, String, String)> = tx
        .query_row(
            "SELECT channel_id, provider_account, peer_id FROM verified_channel_links
             WHERE id=?1 AND tenant_id=?2",
            params![link_id, tenant_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    let Some((channel_id, provider_account, peer_id)) = binding else {
        return Ok(false);
    };
    tx.execute(
        "UPDATE verified_channel_links
         SET status='revoked', revoked_at=COALESCE(revoked_at, ?1), updated_at=?1
         WHERE id=?2 AND tenant_id=?3",
        params![now, link_id, tenant_id],
    )
    .map_err(|e| e.to_string())?;
    let _ = tx.execute(
        "UPDATE channel_link_challenges
         SET revoked_at=COALESCE(revoked_at, ?1)
         WHERE tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5
           AND used_at IS NULL",
        params![now, tenant_id, channel_id, provider_account, peer_id],
    );
    // Hold any queued outbox rows targeted at this revoked link immediately (by link ID or binding).
    let _ = tx.execute(
        "UPDATE outbox
         SET delivery_state='held', status='held', suppression_reason='link_revoked_or_expired'
         WHERE delivery_state='queued'
           AND (destination_link_id=?1
                OR (tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5))",
        params![link_id, tenant_id, channel_id, provider_account, peer_id],
    );
    let _ = tx.execute(
        "UPDATE schedule_deliveries
         SET delivery_state='held'
         WHERE outbox_id IN (
             SELECT id FROM outbox
             WHERE delivery_state='held'
               AND (destination_link_id=?1
                    OR (tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5))
         )",
        params![link_id, tenant_id, channel_id, provider_account, peer_id],
    );
    tx.commit().map_err(|e| e.to_string())?;
    Ok(true)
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
            "+1 (236) 978-0550",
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
            "+12054015445",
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
            "+12054015445",
            "6c1b1405-chat-uuid",
            Some("+12369780550"),
            "private",
            &code,
            "linq:6c1b1405-chat-uuid",
        )
        .unwrap();
        assert_eq!(link.channel_id, "linq");
        assert_eq!(link.provider_account, "+12054015445");
        assert_eq!(link.peer_id, "6c1b1405-chat-uuid");
        assert_eq!(link.sender_id, "+12369780550");
        assert_eq!(link.display_label, "linq:+12369780550");
    }
}
