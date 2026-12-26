use crate::api::{extract_session, AppState};
use crate::auth;
use crate::config::Mode;
use crate::db;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

const LOGIN_WINDOW_MS: i64 = 15 * 60 * 1000;
const SLUG_FAIL_LIMIT: usize = 5;
const IP_FAIL_LIMIT: usize = 20;
const MAX_TRACKED_KEYS: usize = 1024;
const PBKDF2_MAX_CONCURRENCY: usize = 6;

struct RateState {
    slugs: HashMap<String, Vec<i64>>,
    ips: HashMap<String, Vec<i64>>,
}

struct LoginRateLimiter {
    state: Mutex<RateState>,
}

impl LoginRateLimiter {
    fn new() -> Self {
        Self {
            state: Mutex::new(RateState {
                slugs: HashMap::new(),
                ips: HashMap::new(),
            }),
        }
    }

    fn evict_bucket(map: &mut HashMap<String, Vec<i64>>, limit: usize, cutoff: i64) {
        if map.len() <= MAX_TRACKED_KEYS {
            return;
        }
        for times in map.values_mut() {
            times.retain(|&ts| ts > cutoff);
        }
        map.retain(|_, times| !times.is_empty());
        if map.len() <= MAX_TRACKED_KEYS {
            return;
        }
        let excess = map.len() - MAX_TRACKED_KEYS;
        // Prefer evicting non-locked entries first so high-cardinality floods cannot wipe active lockouts.
        let mut candidates: Vec<(String, bool, i64)> = map
            .iter()
            .map(|(k, v)| (k.clone(), v.len() >= limit, v.last().copied().unwrap_or(0)))
            .collect();
        candidates.sort_by_key(|(_, locked, ts)| (*locked, *ts));
        for (k, _, _) in candidates.into_iter().take(excess) {
            map.remove(&k);
        }
    }

    /// Atomically checks rate limits and reserves an attempt slot before PBKDF2 runs,
    /// preventing concurrent burst bypasses.
    fn try_reserve_attempt(&self, slug: &str, ip: &str, now: i64) -> bool {
        let cutoff = now - LOGIN_WINDOW_MS;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let slug_exceeded = st.slugs.get_mut(slug).is_some_and(|times| {
            times.retain(|&ts| ts > cutoff);
            times.len() >= SLUG_FAIL_LIMIT
        });
        let ip_exceeded = st.ips.get_mut(ip).is_some_and(|times| {
            times.retain(|&ts| ts > cutoff);
            times.len() >= IP_FAIL_LIMIT
        });
        if slug_exceeded || ip_exceeded {
            return false;
        }
        let stimes = st.slugs.entry(slug.to_string()).or_default();
        stimes.retain(|&ts| ts > cutoff);
        stimes.push(now);
        let itimes = st.ips.entry(ip.to_string()).or_default();
        itimes.retain(|&ts| ts > cutoff);
        itimes.push(now);
        Self::evict_bucket(&mut st.slugs, SLUG_FAIL_LIMIT, cutoff);
        Self::evict_bucket(&mut st.ips, IP_FAIL_LIMIT, cutoff);
        true
    }

    fn refund_attempt(&self, slug: &str, ip: &str, ts: i64) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let st = &mut *guard;
        for (map, key) in [(&mut st.slugs, slug), (&mut st.ips, ip)] {
            if let Some(times) = map.get_mut(key) {
                if let Some(pos) = times.iter().rposition(|&t| t == ts) {
                    times.remove(pos);
                }
                if times.is_empty() {
                    map.remove(key);
                }
            }
        }
    }

    fn on_login_success(&self, slug: &str, ip: &str, ts: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.slugs.remove(slug);
        if let Some(times) = st.ips.get_mut(ip) {
            if let Some(pos) = times.iter().rposition(|&t| t == ts) {
                times.remove(pos);
            }
            if times.is_empty() {
                st.ips.remove(ip);
            }
        }
    }

    #[cfg(test)]
    fn is_limited(&self, slug: &str, ip: &str, now: i64) -> bool {
        let cutoff = now - LOGIN_WINDOW_MS;
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let slug_exceeded = st.slugs.get_mut(slug).is_some_and(|times| {
            times.retain(|&ts| ts > cutoff);
            times.len() >= SLUG_FAIL_LIMIT
        });
        let ip_exceeded = st.ips.get_mut(ip).is_some_and(|times| {
            times.retain(|&ts| ts > cutoff);
            times.len() >= IP_FAIL_LIMIT
        });
        slug_exceeded || ip_exceeded
    }
}

static LOGIN_RATE_LIMITER: OnceLock<LoginRateLimiter> = OnceLock::new();
static PBKDF2_SEM: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();

fn login_limiter() -> &'static LoginRateLimiter {
    LOGIN_RATE_LIMITER.get_or_init(LoginRateLimiter::new)
}

fn pbkdf2_sem() -> &'static Arc<tokio::sync::Semaphore> {
    PBKDF2_SEM.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(PBKDF2_MAX_CONCURRENCY)))
}

fn no_store_json(status: StatusCode, payload: Value) -> Response {
    (status, [(header::CACHE_CONTROL, "no-store")], Json(payload)).into_response()
}

fn no_store_err(status: StatusCode, msg: impl Into<String>) -> Response {
    no_store_json(status, json!({ "ok": false, "error": msg.into() }))
}

fn err_500(e: impl ToString) -> Response {
    no_store_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

fn lock_db(st: &AppState) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, Response> {
    st.db
        .lock()
        .map_err(|_| no_store_err(StatusCode::INTERNAL_SERVER_ERROR, "Database unavailable"))
}

fn require_session(st: &AppState, headers: &HeaderMap) -> Result<auth::SessionAuth, Response> {
    extract_session(st, headers)
        .map_err(|code| (code, [(header::CACHE_CONTROL, "no-store")]).into_response())
}

fn client_ip(st: &AppState, headers: &HeaderMap) -> String {
    if st.cfg.mode == Mode::Hub {
        if let Some(xff) = super::hdr(headers, "x-forwarded-for") {
            // Use the rightmost XFF entry appended by our trusted reverse proxy (Caddy),
            // preventing clients from spoofing the leftmost entry.
            if let Some(last) = xff.rsplit(',').next().map(str::trim).filter(|s| !s.is_empty()) {
                return last.to_string();
            }
        }
    }
    "local".to_string()
}

fn session_no_store_response(
    st: &AppState,
    headers: &HeaderMap,
    tenant_id: &str,
    raw_token: &str,
) -> Response {
    let secure = super::is_https_request(st, headers);
    (
        StatusCode::OK,
        [
            (header::SET_COOKIE, super::session_cookie_header(raw_token, secure)),
            (header::CACHE_CONTROL, "no-store".to_string()),
        ],
        Json(json!({ "ok": true, "tenant_id": tenant_id })),
    )
        .into_response()
}

pub async fn auth_password_login(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if st.cfg.mode != Mode::Hub {
        return no_store_err(StatusCode::FORBIDDEN, "Password login is only enabled in hub mode");
    }
    let slug = body["slug"].as_str().unwrap_or("").trim().to_ascii_lowercase();
    let password = body["password"].as_str().unwrap_or("");
    if slug.is_empty() || password.is_empty() {
        return no_store_err(StatusCode::BAD_REQUEST, "slug and password are required");
    }

    let ip = client_ip(&st, &headers);
    let attempt_ts = db::now_ms();
    if !login_limiter().try_reserve_attempt(&slug, &ip, attempt_ts) {
        return no_store_err(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many failed login attempts; please try again later",
        );
    }

    let permit = match pbkdf2_sem().clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            login_limiter().refund_attempt(&slug, &ip, attempt_ts);
            return no_store_err(
                StatusCode::TOO_MANY_REQUESTS,
                "Too many concurrent sign-in requests; please try again shortly",
            );
        }
    };

    let candidate: Option<(String, String)> = {
        let conn = match lock_db(&st) {
            Ok(c) => c,
            Err(r) => {
                login_limiter().refund_attempt(&slug, &ip, attempt_ts);
                return r;
            }
        };
        let tenant = match db::get_tenant_by_slug(&conn, &slug) {
            Ok(t) => t,
            Err(e) => {
                login_limiter().refund_attempt(&slug, &ip, attempt_ts);
                return err_500(e);
            }
        };
        tenant.and_then(|t| {
            if t.status == "active" {
                t.password_hash.map(|hash| (t.id, hash))
            } else {
                None
            }
        })
    };

    let pw_owned = password.to_string();
    let hash_opt = candidate.as_ref().map(|(_, h)| h.clone());
    let verified = tokio::task::spawn_blocking(move || match hash_opt {
        Some(hash) => auth::verify_password(&pw_owned, &hash),
        None => {
            auth::verify_password_dummy(&pw_owned);
            false
        }
    })
    .await
    .unwrap_or(false);
    drop(permit);

    let Some((tenant_id, _)) = candidate.filter(|_| verified) else {
        return no_store_err(StatusCode::UNAUTHORIZED, "Invalid credentials");
    };

    let raw_token = {
        let conn = try_res!(lock_db(&st));
        let still_active = try_res!(db::get_tenant(&conn, &tenant_id).map_err(err_500))
            .is_some_and(|t| t.status == "active");
        if !still_active {
            return no_store_err(StatusCode::UNAUTHORIZED, "Invalid credentials");
        }
        let raw = try_res!(auth::create_session(&conn, &tenant_id, "owner").map_err(err_500));
        try_res!(db::mark_tenant_claimed(&conn, &tenant_id).map_err(err_500));
        raw
    };
    login_limiter().on_login_success(&slug, &ip, attempt_ts);
    session_no_store_response(&st, &headers, &tenant_id, &raw_token)
}

pub async fn auth_pair_redeem(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let code = body["code"].as_str().unwrap_or("").trim();
    if code.is_empty() {
        return no_store_err(StatusCode::BAD_REQUEST, "code is required");
    }
    let (tid, raw_token) = {
        let conn = try_res!(lock_db(&st));
        let Some(tid) = try_res!(auth::consume_pair_code(&conn, code).map_err(err_500)) else {
            return no_store_err(StatusCode::UNAUTHORIZED, "Invalid or expired pairing code");
        };
        let raw = try_res!(auth::create_session(&conn, &tid, "owner").map_err(err_500));
        (tid, raw)
    };
    session_no_store_response(&st, &headers, &tid, &raw_token)
}

pub async fn desk_auth_security(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = try_res!(require_session(&st, &headers));
    let (tenant, sessions) = {
        let conn = try_res!(lock_db(&st));
        let Some(t) = try_res!(db::get_tenant(&conn, &sess.tenant_id).map_err(err_500)) else {
            return no_store_err(StatusCode::NOT_FOUND, "Tenant not found");
        };
        let rows = try_res!(
            db::list_tenant_sessions(&conn, &sess.tenant_id, db::now_ms()).map_err(err_500)
        );
        (t, rows)
    };
    let items: Vec<Value> = sessions
        .iter()
        .map(|(hash, last_seen_at, expires_at)| {
            let short_id: String = hash.chars().take(8).collect();
            json!({
                "id": short_id,
                "last_seen_at": last_seen_at,
                "expires_at": expires_at,
                "is_current": sess.token_hash.as_deref() == Some(hash.as_str()),
            })
        })
        .collect();
    no_store_json(
        StatusCode::OK,
        json!({
            "slug": tenant.slug,
            "has_password": tenant.password_hash.is_some(),
            "active_sessions": items.len(),
            "sessions": items,
        }),
    )
}

pub async fn desk_set_password(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let sess = try_res!(require_session(&st, &headers));
    let Some(new_password) = body["new_password"].as_str() else {
        return no_store_err(StatusCode::BAD_REQUEST, "new_password is required");
    };
    if !(8..=128).contains(&new_password.len()) {
        return no_store_err(
            StatusCode::BAD_REQUEST,
            "Password must be between 8 and 128 characters",
        );
    }
    let current_password = body["current_password"].as_str().map(str::to_string);
    let revoke_others = body["revoke_others"].as_bool().unwrap_or(false);

    let existing_hash = {
        let conn = try_res!(lock_db(&st));
        let Some(t) = try_res!(db::get_tenant(&conn, &sess.tenant_id).map_err(err_500)) else {
            return no_store_err(StatusCode::NOT_FOUND, "Tenant not found");
        };
        if t.status != "active" {
            return no_store_err(StatusCode::FORBIDDEN, "Workspace is not active");
        }
        t.password_hash
    };

    if let Some(existing) = existing_hash.clone() {
        let Some(cur) = current_password.filter(|s| !s.is_empty()) else {
            return no_store_err(StatusCode::UNAUTHORIZED, "Current password is incorrect");
        };
        let permit = match pbkdf2_sem().clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                return no_store_err(
                    StatusCode::TOO_MANY_REQUESTS,
                    "Too many concurrent password operations; please retry shortly",
                );
            }
        };
        let ok = tokio::task::spawn_blocking(move || auth::verify_password(&cur, &existing))
            .await
            .unwrap_or(false);
        drop(permit);
        if !ok {
            return no_store_err(StatusCode::UNAUTHORIZED, "Current password is incorrect");
        }
    }

    let permit = match pbkdf2_sem().clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            return no_store_err(
                StatusCode::TOO_MANY_REQUESTS,
                "Too many concurrent password operations; please retry shortly",
            );
        }
    };
    let pw_owned = new_password.to_string();
    let hashed = tokio::task::spawn_blocking(move || auth::hash_password(&pw_owned)).await;
    drop(permit);
    let new_hash = match hashed {
        Ok(Ok(h)) => h,
        Ok(Err(msg)) => return no_store_err(StatusCode::BAD_REQUEST, msg),
        Err(_) => return no_store_err(StatusCode::INTERNAL_SERVER_ERROR, "Password hashing failed"),
    };

    let revoked = {
        let conn = try_res!(lock_db(&st));
        // Re-verify caller session survived async PBKDF2 (prevents revoked session from overwriting password).
        if let Some(ref tok_hash) = sess.token_hash {
            let alive: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM auth_sessions WHERE token_hash=?1 AND tenant_id=?2 AND expires_at>?3)",
                    rusqlite::params![tok_hash, &sess.tenant_id, db::now_ms()],
                    |r| r.get(0),
                )
                .unwrap_or(false);
            if !alive {
                return no_store_err(StatusCode::UNAUTHORIZED, "Session is no longer active");
            }
        }
        let updated = try_res!(
            db::update_tenant_password_hash_cas(
                &conn,
                &sess.tenant_id,
                existing_hash.as_deref(),
                &new_hash,
            )
            .map_err(err_500)
        );
        if !updated {
            return no_store_err(
                StatusCode::CONFLICT,
                "Password or workspace status changed concurrently; please refresh and retry",
            );
        }
        // Invalidate pending pair codes whenever password changes.
        let _ = conn.execute("DELETE FROM pair_codes WHERE tenant_id=?1", [&sess.tenant_id]);
        if revoke_others {
            try_res!(
                db::revoke_other_sessions(&conn, &sess.tenant_id, sess.token_hash.as_deref())
                    .map_err(err_500)
            )
        } else {
            0
        }
    };

    no_store_json(
        StatusCode::OK,
        json!({
            "ok": true,
            "has_password": true,
            "revoked_sessions": revoked,
        }),
    )
}

pub async fn desk_create_pair_code(State(st): State<AppState>, headers: HeaderMap) -> Response {
    if st.cfg.mode != Mode::Hub {
        return no_store_err(StatusCode::FORBIDDEN, "Device pairing is only enabled in hub mode");
    }
    let sess = try_res!(require_session(&st, &headers));
    let (code, expires_at) = {
        let conn = try_res!(lock_db(&st));
        try_res!(auth::create_pair_code(&conn, &sess.tenant_id).map_err(err_500))
    };
    let base = st.cfg.public_url.trim_end_matches('/');
    no_store_json(
        StatusCode::OK,
        json!({
            "ok": true,
            "code": code,
            "pair_url": format!("{base}/desk/#pair={code}"),
            "expires_at": expires_at,
        }),
    )
}

pub async fn desk_revoke_other_sessions(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = try_res!(require_session(&st, &headers));
    let revoked = {
        let conn = try_res!(lock_db(&st));
        try_res!(
            db::revoke_other_sessions(&conn, &sess.tenant_id, sess.token_hash.as_deref())
                .map_err(err_500)
        )
    };
    no_store_json(
        StatusCode::OK,
        json!({
            "ok": true,
            "revoked": revoked,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn login_rate_limiter_enforces_slug_ip_windows_clear_and_cap() {
        let limiter = LoginRateLimiter::new();
        let t0 = 1_000_000i64;

        // Per-slug limit is 5 within 15 minutes
        for i in 0..5 {
            assert!(limiter.try_reserve_attempt("alice", &format!("10.0.0.{i}"), t0 + i));
        }
        assert!(!limiter.try_reserve_attempt("alice", "10.0.0.99", t0 + 5));
        assert!(limiter.is_limited("alice", "10.0.0.99", t0 + 5));
        assert!(!limiter.is_limited("bob", "10.0.0.99", t0 + 5));

        // on_login_success removes slug failures without lifting unrelated IP failures
        limiter.on_login_success("alice", "10.0.0.99", t0 + 6);
        assert!(!limiter.is_limited("alice", "10.0.0.99", t0 + 6));

        // Lock victim slug and verify high-cardinality flood does not evict active lockout
        for i in 0..5 {
            assert!(limiter.try_reserve_attempt("victim", &format!("10.1.0.{i}"), t0 + 8 + i));
        }
        assert!(limiter.is_limited("victim", "10.9.9.9", t0 + 15));

        // Per-IP limit is 20 within 15 minutes across distinct slugs
        for i in 0..20 {
            assert!(limiter.try_reserve_attempt(&format!("u{i}"), "203.0.113.7", t0 + 20 + i));
        }
        assert!(!limiter.try_reserve_attempt("fresh", "203.0.113.7", t0 + 41));

        // Window expiry lifts the block
        assert!(!limiter.is_limited("fresh", "203.0.113.7", t0 + 40 + LOGIN_WINDOW_MS + 1));

        // Bounded map size stays <= 1024 even under high-cardinality churn, preserving active lockout
        for i in 0..1200 {
            let _ = limiter.try_reserve_attempt(&format!("slug_{i}"), &format!("198.51.100.{}", i % 250), t0 + 100 + i);
        }
        let st = limiter.state.lock().unwrap();
        assert!(st.slugs.len() <= MAX_TRACKED_KEYS, "expected <= {MAX_TRACKED_KEYS}, got {}", st.slugs.len());
        assert!(st.slugs.contains_key("victim"), "locked-out victim must survive low-count flood eviction");
    }
}
