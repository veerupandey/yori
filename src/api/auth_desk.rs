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
use std::time::Instant;

const LOGIN_WINDOW_MS: i64 = 15 * 60 * 1000;
const SLUG_FAIL_LIMIT: usize = 5;
const IP_FAIL_LIMIT: usize = 20;
const MAX_TRACKED_KEYS: usize = 1024;
const PBKDF2_MAX_CONCURRENCY: usize = 6;

/// Fixed-capacity inline rolling-window timestamp buffer (`CAP` in `{5, 20}`),
/// eliminating per-key heap `Vec` allocations while preserving exact rolling-window semantics.
#[derive(Clone, Copy)]
struct FixedWindow<const CAP: usize> {
    times: [i64; CAP],
    len: usize,
}

impl<const CAP: usize> Default for FixedWindow<CAP> {
    fn default() -> Self { Self { times: [0; CAP], len: 0 } }
}

impl<const CAP: usize> FixedWindow<CAP> {
    fn prune(&mut self, cutoff: i64) {
        let mut w = 0usize;
        for i in 0..self.len {
            if self.times[i] > cutoff {
                self.times[w] = self.times[i];
                w += 1;
            }
        }
        self.len = w;
    }

    #[inline]
    fn is_locked(&self) -> bool { self.len >= CAP }

    #[inline]
    fn last_ts(&self) -> i64 { if self.len == 0 { 0 } else { self.times[self.len - 1] } }

    fn push(&mut self, ts: i64) {
        if self.len < CAP {
            self.times[self.len] = ts;
            self.len += 1;
        }
    }

    fn remove_last_matching(&mut self, ts: i64) {
        if let Some(pos) = (0..self.len).rev().find(|&i| self.times[i] == ts) {
            self.times.copy_within((pos + 1)..self.len, pos);
            self.len -= 1;
        }
    }
}

struct RateState {
    epoch: Instant,
    slugs: HashMap<String, FixedWindow<SLUG_FAIL_LIMIT>>,
    ips: HashMap<String, FixedWindow<IP_FAIL_LIMIT>>,
}

struct LoginRateLimiter {
    state: Mutex<RateState>,
}

impl LoginRateLimiter {
    fn new() -> Self {
        Self {
            state: Mutex::new(RateState {
                epoch: Instant::now(),
                slugs: HashMap::new(),
                ips: HashMap::new(),
            }),
        }
    }

    /// Single-pass O(M) eviction preserving the Locked-Eviction Impossibility Theorem:
    /// inserting 1 new key into a map of size <= MAX_TRACKED_KEYS creates an unlocked entry
    /// (since CAP > 1), so preferring `(is_locked, last_ts)` NEVER evicts any locked bucket.
    fn evict_bucket<const CAP: usize>(map: &mut HashMap<String, FixedWindow<CAP>>, cutoff: i64) {
        if map.len() <= MAX_TRACKED_KEYS { return; }
        map.retain(|_, w| { w.prune(cutoff); w.len > 0 });
        while map.len() > MAX_TRACKED_KEYS {
            let victim = map.iter()
                .min_by_key(|(_, w)| (w.is_locked(), w.last_ts()))
                .map(|(k, _)| k.clone());
            let Some(k) = victim else { break };
            map.remove(&k);
        }
    }

    fn check_and_reserve<const CAP: usize>(
        map: &mut HashMap<String, FixedWindow<CAP>>, key: &str, now: i64, cutoff: i64,
    ) {
        if let Some(w) = map.get_mut(key) {
            w.prune(cutoff);
            w.push(now);
        } else {
            let mut w = FixedWindow::<CAP>::default();
            w.push(now);
            map.insert(key.to_string(), w);
        }
        Self::evict_bucket(map, cutoff);
    }

    fn exceeded(st: &mut RateState, slug: &str, ip: &str, cutoff: i64) -> bool {
        let slug_over = st.slugs.get_mut(slug).is_some_and(|w| { w.prune(cutoff); w.is_locked() });
        let ip_over = st.ips.get_mut(ip).is_some_and(|w| { w.prune(cutoff); w.is_locked() });
        slug_over || ip_over
    }

    fn prune_ts<const CAP: usize>(map: &mut HashMap<String, FixedWindow<CAP>>, key: &str, ts: i64) {
        if let Some(w) = map.get_mut(key) {
            w.remove_last_matching(ts);
            if w.len == 0 { map.remove(key); }
        }
    }

    /// Atomically checks rate limits and reserves an attempt slot using a monotonic clock
    /// sampled INSIDE the mutex (immune to `SystemTime` backward jumps), returning the
    /// reservation timestamp token for exact refund or post-login cleanup.
    fn try_reserve_now(&self, slug: &str, ip: &str) -> Option<i64> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = guard.epoch.elapsed().as_millis().min(i64::MAX as u128) as i64 + 1;
        let cutoff = now.saturating_sub(LOGIN_WINDOW_MS);
        if Self::exceeded(&mut guard, slug, ip, cutoff) { return None; }
        Self::check_and_reserve(&mut guard.slugs, slug, now, cutoff);
        Self::check_and_reserve(&mut guard.ips, ip, now, cutoff);
        Some(now)
    }

    #[cfg(test)]
    fn try_reserve_attempt(&self, slug: &str, ip: &str, now: i64) -> bool {
        let cutoff = now.saturating_sub(LOGIN_WINDOW_MS);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if Self::exceeded(&mut guard, slug, ip, cutoff) { return false; }
        Self::check_and_reserve(&mut guard.slugs, slug, now, cutoff);
        Self::check_and_reserve(&mut guard.ips, ip, now, cutoff);
        true
    }

    fn refund_attempt(&self, slug: &str, ip: &str, ts: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::prune_ts(&mut st.slugs, slug, ts);
        Self::prune_ts(&mut st.ips, ip, ts);
    }

    fn on_login_success(&self, slug: &str, ip: &str, ts: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.slugs.remove(slug);
        Self::prune_ts(&mut st.ips, ip, ts);
    }

    #[cfg(test)]
    fn is_limited(&self, slug: &str, ip: &str, now: i64) -> bool {
        Self::exceeded(&mut self.state.lock().unwrap_or_else(|e| e.into_inner()), slug, ip, now.saturating_sub(LOGIN_WINDOW_MS))
    }
}

static LOGIN_RATE_LIMITER: OnceLock<LoginRateLimiter> = OnceLock::new();
static PBKDF2_SEM: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
fn login_limiter() -> &'static LoginRateLimiter { LOGIN_RATE_LIMITER.get_or_init(LoginRateLimiter::new) }
fn pbkdf2_sem() -> &'static Arc<tokio::sync::Semaphore> {
    PBKDF2_SEM.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(PBKDF2_MAX_CONCURRENCY)))
}
async fn run_pbkdf2<T: Send + 'static>(busy_msg: &str, f: impl FnOnce() -> T + Send + 'static) -> Result<T, Response> {
    let permit = pbkdf2_sem().clone().try_acquire_owned().map_err(|_| no_store_err(StatusCode::TOO_MANY_REQUESTS, busy_msg))?;
    tokio::task::spawn_blocking(move || { let _guard = permit; f() })
        .await
        .map_err(|_| no_store_err(StatusCode::INTERNAL_SERVER_ERROR, "Password hashing failed"))
}
fn no_store_json(status: StatusCode, payload: Value) -> Response { (status, [(header::CACHE_CONTROL, "no-store")], Json(payload)).into_response() }
fn no_store_err(status: StatusCode, msg: impl Into<String>) -> Response { no_store_json(status, json!({ "ok": false, "error": msg.into() })) }
fn err_500(e: impl ToString) -> Response { no_store_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()) }
fn lock_db(st: &AppState) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, Response> {
    st.db.lock().map_err(|_| no_store_err(StatusCode::INTERNAL_SERVER_ERROR, "Database unavailable"))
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

fn session_no_store_response(st: &AppState, headers: &HeaderMap, tenant_id: &str, raw_token: &str) -> Response {
    super::session_cookie_response(st, headers, tenant_id, raw_token, false)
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
    let Some(attempt_ts) = login_limiter().try_reserve_now(&slug, &ip) else {
        return no_store_err(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many failed login attempts; please try again later",
        );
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
        tenant.and_then(|t| (t.status == "active").then_some(t.password_hash.map(|hash| (t.id, hash))).flatten())
    };

    let pw_owned = password.to_string();
    let hash_opt = candidate.as_ref().map(|(_, h)| h.clone());
    let verified = match run_pbkdf2("Too many concurrent sign-in requests; please try again shortly", move || match hash_opt {
        Some(hash) => auth::verify_password(&pw_owned, &hash),
        None => { auth::verify_password_dummy(&pw_owned); false }
    }).await {
        Ok(ok) => ok,
        Err(resp) => { login_limiter().refund_attempt(&slug, &ip, attempt_ts); return resp; }
    };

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
        let ok = try_res!(run_pbkdf2("Too many concurrent password operations; please retry shortly", move || auth::verify_password(&cur, &existing)).await);
        if !ok { return no_store_err(StatusCode::UNAUTHORIZED, "Current password is incorrect"); }
    }
    let pw_owned = new_password.to_string();
    let new_hash = match try_res!(run_pbkdf2("Too many concurrent password operations; please retry shortly", move || auth::hash_password(&pw_owned)).await) {
        Ok(h) => h,
        Err(msg) => return no_store_err(StatusCode::BAD_REQUEST, msg),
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
        drop(st);

        // Locked-Eviction Impossibility Theorem: even when ALL 1024 buckets are locked,
        // a Sybil flood of 200 additional fresh slugs CANNOT evict ANY of the 1024 locked victims!
        let sat = LoginRateLimiter::new();
        let ts = 10_000_000i64;
        for k in 0..MAX_TRACKED_KEYS {
            let s = format!("locked_{k}");
            for j in 0..SLUG_FAIL_LIMIT {
                assert!(sat.try_reserve_attempt(&s, &format!("10.2.{}.{}", k / 250, k % 250), ts + j as i64));
            }
        }
        for flood in 0..200 {
            let _ = sat.try_reserve_attempt(&format!("sybil_{flood}"), &format!("10.9.0.{}", flood % 200), ts + 100 + flood);
        }
        for k in 0..MAX_TRACKED_KEYS {
            assert!(sat.is_limited(&format!("locked_{k}"), "10.8.8.8", ts + 500), "locked_{k} evicted!");
        }
    }
}
