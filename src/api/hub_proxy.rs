use crate::api::{bearer_token, err_json as json_err, extract_session, AppState};
use crate::auth;
use crate::channels::read_capped_text;
use crate::config::{Config, Mode};
use crate::db;
use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

const MAX_INFLIGHT_PER_TENANT: usize = 6;
const HUB_ADMISSION_BUDGET: usize = 64;   // Global concurrent LLM/search slots B
const HUB_PROTECTED_TENANTS: usize = 16;  // Protected newcomer slots H
const HUB_PROTECTED_FLOOR: usize = 2;     // Guaranteed initial slots W per protected tenant (H*W=32 <= B)
const MAX_LLM_RESPONSE_BYTES: usize = 10 * 1024 * 1024;
const MAX_SEARCH_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_UPSTREAM_ERR_BYTES: usize = 8192;
const MAX_LLM_DAILY_LIMIT: u32 = 50_000;
const MAX_SEARCH_DAILY_LIMIT: u32 = 10_000;

fn err_500(e: impl ToString) -> Response { json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()) }

fn lock_db(st: &AppState) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, Response> {
    st.db.lock().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn require_admin(st: &AppState, headers: &HeaderMap) -> Result<(), Response> {
    if let Some(admin) = st.cfg.admin_token.as_deref() {
        let provided = bearer_token(headers).unwrap_or("");
        return if auth::ct_eq_secret(admin.as_bytes(), provided.as_bytes()) {
            Ok(())
        } else {
            Err(StatusCode::UNAUTHORIZED.into_response())
        };
    }
    if st.cfg.mode == Mode::Local && extract_session(st, headers).is_ok() { return Ok(()); }
    Err(StatusCode::FORBIDDEN.into_response())
}

fn openai_err(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, [(header::CACHE_CONTROL, "no-store")], Json(json!({ "error": { "message": msg.into() } }))).into_response()
}

fn proxy_http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(300))
            .build()
            .expect("hub proxy http client")
    })
}

/// Departure-safe Hub admission via the Ky Fan H-norm closed form:
///   F(x) = max(sum_i x_i, H*W + sum_i (x_i - W)_+) <= B
/// Prevents heavy tenants exceeding W slots from exhausting the H*W protected pool, in O(1).
#[derive(Default)]
struct HubAdmissionState {
    per_tenant: HashMap<String, usize>,
    total: usize,
    excess: usize,
}

impl HubAdmissionState {
    fn try_acquire(&mut self, tenant_id: &str, budget: usize, h: usize, w: usize, per_cap: usize) -> bool {
        let cur = self.per_tenant.get(tenant_id).copied().unwrap_or(0);
        if cur >= per_cap { return false; }
        let new_total = self.total + 1;
        let new_excess = self.excess + usize::from(cur >= w);
        if new_total > budget || h * w + new_excess > budget { return false; }
        self.total = new_total;
        self.excess = new_excess;
        self.per_tenant.insert(tenant_id.to_string(), cur + 1);
        true
    }

    fn release(&mut self, tenant_id: &str, w: usize) {
        if let Some(cur) = self.per_tenant.get_mut(tenant_id) {
            let prev = *cur;
            if prev > w { self.excess = self.excess.saturating_sub(1); }
            self.total = self.total.saturating_sub(1);
            if prev <= 1 { self.per_tenant.remove(tenant_id); } else { *cur = prev - 1; }
        }
    }
}

#[derive(Debug)]
struct InflightPermit(String);
impl Drop for InflightPermit {
    fn drop(&mut self) {
        if let Some(m) = HUB_ADMISSION.get() {
            m.lock().unwrap_or_else(|e| e.into_inner()).release(&self.0, HUB_PROTECTED_FLOOR);
        }
    }
}

static HUB_ADMISSION: OnceLock<Mutex<HubAdmissionState>> = OnceLock::new();

fn acquire_inflight_permit(tenant_id: &str) -> Result<InflightPermit, Response> {
    let mut guard = HUB_ADMISSION.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner());
    if guard.try_acquire(tenant_id, HUB_ADMISSION_BUDGET, HUB_PROTECTED_TENANTS, HUB_PROTECTED_FLOOR, MAX_INFLIGHT_PER_TENANT) {
        Ok(InflightPermit(tenant_id.to_string()))
    } else {
        Err(openai_err(StatusCode::TOO_MANY_REQUESTS, "Too many concurrent Hub AI requests. Please retry shortly."))
    }
}

fn utc_day_string() -> String { jiff::Timestamp::now().strftime("%Y-%m-%d").to_string() }

fn llm_proxy_configured(cfg: &Config) -> bool {
    cfg.mode == Mode::Hub && cfg.hub_llm_upstream_url.is_some() && cfg.hub_llm_api_key.is_some() && !cfg.hub_llm_models.is_empty()
}

fn search_proxy_configured(cfg: &Config) -> bool {
    cfg.mode == Mode::Hub && cfg.hub_search_backend.is_some() && cfg.hub_search_api_key.is_some()
}

fn is_tok_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'+' | b'/' | b'=' | b':' | b'~')
}

fn is_query_delim(b: u8) -> bool {
    b.is_ascii_whitespace() || matches!(b, b'"' | b'\'' | b')' | b']' | b'}' | b'<' | b'>' | b',')
}

/// Single-pass control-normalized, UTF-8-safe upstream error scrubber.
pub(crate) fn scrub_upstream_error(status: StatusCode, raw: &str, secrets: &[&str]) -> (StatusCode, String) {
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return (StatusCode::SERVICE_UNAVAILABLE, "Hub AI provider credentials are unavailable. Contact the Hub operator.".into());
    }
    let mapped = if status == StatusCode::TOO_MANY_REQUESTS { StatusCode::TOO_MANY_REQUESTS }
        else if status.is_client_error() { StatusCode::BAD_REQUEST }
        else { StatusCode::BAD_GATEWAY };

    // Normalize control chars BEFORE token matching so `Bearer\n<tok>` cannot evade redaction.
    let mut text: String = raw.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    for s in secrets.iter().map(|s| s.trim()).filter(|s| !s.is_empty()) {
        text = text.replace(s, "[REDACTED]");
    }
    const PREFIXES: &[&str] = &["sk-", "AIza", "tvly-", "BSA", "yori_vkey_", "yori_gw_", "gsk_", "xai-", "hf_", "eyJ"];
    let bytes = text.as_bytes();
    let (mut out, mut i) = (String::with_capacity(text.len().min(516)), 0usize);
    while i < bytes.len() {
        let boundary = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        if boundary && (bytes[i..].len() > 6 && bytes[i..i + 6].eq_ignore_ascii_case(b"bearer") && bytes[i + 6] == b' ') {
            let mut j = i + 6;
            while j < bytes.len() && bytes[j] == b' ' { j += 1; }
            let start = j;
            while j < bytes.len() && is_tok_byte(bytes[j]) { j += 1; }
            if j > start { out.push_str("Bearer [REDACTED]"); i = j; continue; }
        }
        if boundary && (bytes[i..].len() > 5 && bytes[i..i + 5].eq_ignore_ascii_case(b"basic") && bytes[i + 5] == b' ') {
            let mut j = i + 5;
            while j < bytes.len() && bytes[j] == b' ' { j += 1; }
            let start = j;
            while j < bytes.len() && is_tok_byte(bytes[j]) { j += 1; }
            if j > start { out.push_str("Basic [REDACTED]"); i = j; continue; }
        }
        if boundary {
            if let Some(p) = PREFIXES.iter().find(|p| text[i..].starts_with(**p)) {
                let mut j = i + p.len();
                while j < bytes.len() && is_tok_byte(bytes[j]) { j += 1; }
                if j > i + p.len() { out.push_str("[REDACTED]"); i = j; continue; }
            }
        }
        if bytes[i] == b'?' && bytes.get(i + 1).is_some_and(|&b| b.is_ascii_alphanumeric() || b == b'_') {
            let mut j = i + 1;
            while j < bytes.len() && !is_query_delim(bytes[j]) { j += 1; }
            out.push_str("?[REDACTED]");
            i = j;
            continue;
        }
        let ch = text[i..].chars().next().expect("valid char boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    let trimmed = out.trim();
    let msg = if trimmed.is_empty() { "Hub AI upstream request failed".into() }
        else if trimmed.chars().count() > 512 { format!("{}…", trimmed.chars().take(511).collect::<String>()) }
        else { trimmed.into() };
    (mapped, msg)
}

fn release_quota_best_effort(st: &AppState, tenant_id: &str, day: &str, kind: &str) {
    if let Ok(conn) = st.db.lock() { let _ = db::release_proxy_quota(&conn, tenant_id, day, kind); }
}

enum ReadCapError {
    TooLarge,
    Transport,
}

async fn read_capped_bytes(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, ReadCapError> {
    if resp
        .content_length()
        .is_some_and(|len| len > max_bytes as u64)
    {
        return Err(ReadCapError::TooLarge);
    }
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|_| ReadCapError::Transport)? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(ReadCapError::TooLarge);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

fn parse_optional_limit(obj: &serde_json::Map<String, Value>, key: &str, max: u32) -> Result<Option<u32>, Response> {
    let Some(val) = obj.get(key).filter(|v| !v.is_null()) else { return Ok(None); };
    let Some(n) = val.as_u64() else { return Err(json_err(StatusCode::BAD_REQUEST, format!("{key} must be an integer between 0 and {max}"))); };
    if n > u64::from(max) { return Err(json_err(StatusCode::BAD_REQUEST, format!("{key} cannot exceed {max}"))); }
    Ok(Some(n as u32))
}

fn verify_proxy_caller(st: &AppState, headers: &HeaderMap) -> Result<db::Tenant, Response> {
    let Some(tok) = bearer_token(headers).filter(|s| !s.is_empty()) else {
        return Err(openai_err(StatusCode::UNAUTHORIZED, "Missing Hub AI proxy authorization token"));
    };
    let conn = lock_db(st)?;
    let Some(tid) = auth::verify_gateway_token(&conn, tok, "llm_proxy").map_err(err_500)? else {
        return Err(openai_err(StatusCode::UNAUTHORIZED, "Invalid or revoked Hub AI proxy token"));
    };
    let Some(tenant) = db::get_tenant(&conn, &tid).map_err(err_500)? else {
        return Err(openai_err(StatusCode::UNAUTHORIZED, "Tenant not found"));
    };
    if tenant.status != "active" {
        return Err(openai_err(StatusCode::FORBIDDEN, "Tenant Hub AI access is suspended or torn down"));
    }
    Ok(tenant)
}

pub async fn issue_tenant_proxy_token(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    try_res!(require_admin(&st, &headers));
    let conn = try_res!(lock_db(&st));
    let Some(tenant) = try_res!(db::get_tenant(&conn, &tenant_id).map_err(err_500)) else { return StatusCode::NOT_FOUND.into_response(); };
    if tenant.status != "active" { return json_err(StatusCode::CONFLICT, "Tenant is not active"); }
    let raw_tok = try_res!(auth::rotate_gateway_token(&conn, &tenant_id, "llm_proxy").map_err(err_500));
    let base = st.cfg.public_url.trim_end_matches('/');
    (StatusCode::OK, [(header::CACHE_CONTROL, "no-store")], Json(json!({
        "ok": true, "tenant_id": tenant_id, "token": raw_tok,
        "base_url": format!("{base}/api/managed/v1"), "search_url": format!("{base}/api/managed/search"),
        "models": st.cfg.hub_llm_models, "llm_daily_limit": tenant.llm_daily_limit, "search_daily_limit": tenant.search_daily_limit,
    }))).into_response()
}

pub async fn set_tenant_proxy_limits(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>, Json(body): Json<Value>) -> Response {
    try_res!(require_admin(&st, &headers));
    let Some(obj) = body.as_object() else { return json_err(StatusCode::BAD_REQUEST, "JSON object body is required"); };
    let llm = try_res!(parse_optional_limit(obj, "llm_daily_limit", MAX_LLM_DAILY_LIMIT));
    let search = try_res!(parse_optional_limit(obj, "search_daily_limit", MAX_SEARCH_DAILY_LIMIT));
    if llm.is_none() && search.is_none() { return json_err(StatusCode::BAD_REQUEST, "At least one of llm_daily_limit or search_daily_limit is required"); }
    let conn = try_res!(lock_db(&st));
    match db::set_tenant_proxy_limits(&conn, &tenant_id, llm, search) {
        Ok(Some((l, s))) => { st.notify(&tenant_id, "update"); Json(json!({ "ok": true, "tenant_id": tenant_id, "llm_daily_limit": l, "search_daily_limit": s })).into_response() }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => err_500(e),
    }
}

pub async fn desk_managed_proxy_status(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = try_res!(extract_session(&st, &headers).map_err(IntoResponse::into_response));
    let conn = try_res!(lock_db(&st));
    let Some(tenant) = try_res!(db::get_tenant(&conn, &sess.tenant_id).map_err(err_500)) else { return StatusCode::NOT_FOUND.into_response(); };
    let (llm_used, search_used) = try_res!(db::get_proxy_usage(&conn, &sess.tenant_id, &utc_day_string()).map_err(err_500));
    let (llm_enabled, search_enabled) = (llm_proxy_configured(&st.cfg), search_proxy_configured(&st.cfg));
    let models: &[String] = if llm_enabled { &st.cfg.hub_llm_models } else { &[] };
    Json(json!({
        "enabled": llm_enabled, "models": models, "llm_used_today": llm_used, "llm_daily_limit": tenant.llm_daily_limit,
        "search_enabled": search_enabled, "search_used_today": search_used, "search_daily_limit": tenant.search_daily_limit,
    })).into_response()
}

pub async fn managed_llm_models(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let _tenant = try_res!(verify_proxy_caller(&st, &headers));
    if !llm_proxy_configured(&st.cfg) { return openai_err(StatusCode::SERVICE_UNAVAILABLE, "Hub managed AI proxy is not configured on this server."); }
    let data: Vec<Value> = st.cfg.hub_llm_models.iter().map(|id| json!({ "id": id, "object": "model", "owned_by": "yori-hub" })).collect();
    (StatusCode::OK, [(header::CACHE_CONTROL, "no-store")], Json(json!({ "object": "list", "data": data }))).into_response()
}

pub async fn managed_llm_chat(State(st): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    forward_managed_llm(&st, &headers, body, "/chat/completions").await
}

pub async fn managed_llm_responses(State(st): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    forward_managed_llm(&st, &headers, body, "/responses").await
}

async fn forward_managed_llm(st: &AppState, headers: &HeaderMap, body: Bytes, suffix: &str) -> Response {
    let tenant = try_res!(verify_proxy_caller(st, headers));
    let (Some(upstream_url), Some(api_key)) = (st.cfg.hub_llm_upstream_url.as_deref(), st.cfg.hub_llm_api_key.as_deref())
    else { return openai_err(StatusCode::SERVICE_UNAVAILABLE, "Hub managed AI proxy is not configured on this server."); };
    if !llm_proxy_configured(&st.cfg) { return openai_err(StatusCode::SERVICE_UNAVAILABLE, "Hub managed AI proxy is not configured on this server."); }

    let mut body_json: Value = match serde_json::from_slice(&body) {
        Ok(v) => v, Err(_) => return openai_err(StatusCode::BAD_REQUEST, "Request body must be valid JSON"),
    };
    let Some(obj) = body_json.as_object_mut() else { return openai_err(StatusCode::BAD_REQUEST, "Request body must be a JSON object"); };
    let Some(model) = obj.get("model").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string) else {
        return openai_err(StatusCode::BAD_REQUEST, "Request body must specify a model");
    };
    if !st.cfg.hub_llm_models.iter().any(|m| m == &model) { return openai_err(StatusCode::FORBIDDEN, "Model not enabled on this Hub"); }
    obj.remove("models"); obj.remove("route"); obj.insert("model".into(), json!(model));
    let is_stream_req = obj.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);
    let Ok(canonical_body) = serde_json::to_vec(&body_json) else { return openai_err(StatusCode::BAD_REQUEST, "Failed to encode request JSON"); };

    let permit = try_res!(acquire_inflight_permit(&tenant.id));
    let day = utc_day_string();
    let allowed = try_res!(db::try_reserve_proxy_quota(&*try_res!(lock_db(st)), &tenant.id, &day, "llm", tenant.llm_daily_limit).map_err(err_500)).0;
    if !allowed { return openai_err(StatusCode::TOO_MANY_REQUESTS, "Daily Hub AI request limit reached. Add your own API key in Settings or try again tomorrow."); }

    let target_url = format!("{}{}", upstream_url.trim_end_matches('/'), suffix);
    let Ok(upstream_resp) = proxy_http_client().post(&target_url)
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {api_key}"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(canonical_body).send().await
    else {
        release_quota_best_effort(st, &tenant.id, &day, "llm");
        return openai_err(StatusCode::BAD_GATEWAY, "Hub AI upstream provider could not be reached. Please try again shortly.");
    };
    let status = upstream_resp.status();
    if !status.is_success() {
        let raw_err = read_capped_text(upstream_resp, MAX_UPSTREAM_ERR_BYTES).await;
        if status.is_server_error() { release_quota_best_effort(st, &tenant.id, &day, "llm"); }
        let (mapped_status, msg) = scrub_upstream_error(status, &raw_err, &[api_key]);
        return openai_err(mapped_status, msg);
    }
    let upstream_ct = upstream_resp.headers().get(reqwest::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("").to_ascii_lowercase();
    if upstream_ct.contains("text/event-stream") || is_stream_req {
        let stream = futures_util::stream::unfold((Some(upstream_resp), permit, 0usize), |(resp_opt, permit, sent)| async move {
            let mut resp = resp_opt?;
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    let next = sent.saturating_add(chunk.len());
                    if next > MAX_LLM_RESPONSE_BYTES { return Some((Err(std::io::Error::other("upstream stream exceeded size cap")), (None, permit, next))); }
                    Some((Ok::<Bytes, std::io::Error>(chunk), (Some(resp), permit, next)))
                }
                Ok(None) => None,
                Err(_) => Some((Err(std::io::Error::other("upstream stream interrupted")), (None, permit, sent))),
            }
        });
        return (StatusCode::OK, [(header::CONTENT_TYPE, "text/event-stream"), (header::CACHE_CONTROL, "no-cache, no-store"), (header::HeaderName::from_static("x-accel-buffering"), "no")], Body::from_stream(stream)).into_response();
    }
    match read_capped_bytes(upstream_resp, MAX_LLM_RESPONSE_BYTES).await {
        Ok(bytes) => {
            let safe_ct = if (upstream_ct.starts_with("application/json") || upstream_ct.starts_with("text/plain")) && !upstream_ct.chars().any(char::is_control) {
                header::HeaderValue::from_str(&upstream_ct).unwrap_or_else(|_| header::HeaderValue::from_static("application/json"))
            } else { header::HeaderValue::from_static("application/json") };
            (StatusCode::OK, [(header::CONTENT_TYPE, safe_ct), (header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"))], bytes).into_response()
        }
        Err(ReadCapError::TooLarge) => openai_err(StatusCode::BAD_GATEWAY, "Hub AI upstream response exceeded maximum allowed size."),
        Err(ReadCapError::Transport) => openai_err(StatusCode::BAD_GATEWAY, "Hub AI upstream response was interrupted."),
    }
}

fn search_upstream_url(backend: &str) -> Option<String> {
    #[cfg(test)]
    if let Ok(v) = std::env::var("YORI_TEST_SEARCH_UPSTREAM_URL") {
        let t = v.trim();
        if !t.is_empty() { return Some(t.to_string()); }
    }
    match backend {
        "tavily" => Some("https://api.tavily.com/search".into()),
        "brave" => Some("https://api.search.brave.com/res/v1/web/search".into()),
        "exa" => Some("https://api.exa.ai/search".into()),
        _ => None,
    }
}

pub async fn managed_search(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = try_res!(verify_proxy_caller(&st, &headers));
    let (Some(backend), Some(api_key)) = (st.cfg.hub_search_backend.as_deref(), st.cfg.hub_search_api_key.as_deref())
    else { return openai_err(StatusCode::SERVICE_UNAVAILABLE, "Hub managed web search proxy is not configured on this server."); };
    if !search_proxy_configured(&st.cfg) { return openai_err(StatusCode::SERVICE_UNAVAILABLE, "Hub managed web search proxy is not configured on this server."); }
    let Some(upstream_url) = search_upstream_url(backend) else { return openai_err(StatusCode::SERVICE_UNAVAILABLE, "Hub managed web search backend is not supported."); };
    let query = body["query"].as_str().unwrap_or("").trim();
    if query.is_empty() || query.chars().count() > 500 || query.chars().any(char::is_control) {
        return openai_err(StatusCode::BAD_REQUEST, "query must be 1..=500 printable characters");
    }
    let max_results = body["max_results"].as_u64().unwrap_or(5).clamp(1, 10) as u32;
    let _permit = try_res!(acquire_inflight_permit(&tenant.id));
    let day = utc_day_string();
    let allowed = try_res!(db::try_reserve_proxy_quota(&*try_res!(lock_db(&st)), &tenant.id, &day, "search", tenant.search_daily_limit).map_err(err_500)).0;
    if !allowed { return openai_err(StatusCode::TOO_MANY_REQUESTS, "Daily Hub web search limit reached. Add your own search key in Settings or try again tomorrow."); }
    let client = proxy_http_client();
    let req = match backend {
        "tavily" => client.post(&upstream_url).header(reqwest::header::CONTENT_TYPE, "application/json").json(&json!({ "api_key": api_key, "query": query, "max_results": max_results })),
        "brave" => client.get(&upstream_url).header("X-Subscription-Token", api_key).header(reqwest::header::ACCEPT, "application/json").query(&[("q", query), ("count", &max_results.to_string())]),
        "exa" => client.post(&upstream_url).header("x-api-key", api_key).header(reqwest::header::CONTENT_TYPE, "application/json").json(&json!({ "query": query, "numResults": max_results })),
        _ => { release_quota_best_effort(&st, &tenant.id, &day, "search"); return openai_err(StatusCode::SERVICE_UNAVAILABLE, "Hub managed web search backend is not supported."); }
    };
    let Ok(upstream_resp) = req.send().await else {
        release_quota_best_effort(&st, &tenant.id, &day, "search");
        return openai_err(StatusCode::BAD_GATEWAY, "Hub web search upstream could not be reached. Please try again shortly.");
    };
    let status = upstream_resp.status();
    if !status.is_success() {
        let raw_err = read_capped_text(upstream_resp, MAX_UPSTREAM_ERR_BYTES).await;
        if status.is_server_error() { release_quota_best_effort(&st, &tenant.id, &day, "search"); }
        let (mapped_status, msg) = scrub_upstream_error(status, &raw_err, &[api_key]);
        return openai_err(mapped_status, msg);
    }
    match read_capped_bytes(upstream_resp, MAX_SEARCH_RESPONSE_BYTES).await {
        Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(parsed) => (StatusCode::OK, [(header::CACHE_CONTROL, "no-store")], Json(parsed)).into_response(),
            Err(_) => openai_err(StatusCode::BAD_GATEWAY, "Hub web search upstream returned invalid JSON."),
        },
        Err(ReadCapError::TooLarge) => openai_err(StatusCode::BAD_GATEWAY, "Hub web search upstream response exceeded maximum allowed size."),
        Err(ReadCapError::Transport) => { release_quota_best_effort(&st, &tenant.id, &day, "search"); openai_err(StatusCode::BAD_GATEWAY, "Hub web search upstream response was interrupted.") }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrub_upstream_error_hides_auth_and_redacts_secrets() {
        for auth_status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
            let (code, msg) = scrub_upstream_error(
                auth_status,
                "Invalid API key sk-live-secret999 for org_123",
                &["sk-live-secret999"],
            );
            assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                msg,
                "Hub AI provider credentials are unavailable. Contact the Hub operator."
            );
            assert!(!msg.contains("sk-live-secret999"));
        }

        let (code, msg) = scrub_upstream_error(
            StatusCode::BAD_REQUEST,
            "Upstream failed with Bearer abc123.xyz, sk-proj-999, AIzaSyTestKey, tvly-dev-42, BSAbraveKey, my-custom-secret, https://api.example.com/v1?api_key=leak&q=hi",
            &["my-custom-secret"],
        );
        assert_eq!(code, StatusCode::BAD_REQUEST);
        for leaked in [
            "abc123.xyz",
            "sk-proj-999",
            "AIzaSyTestKey",
            "tvly-dev-42",
            "BSAbraveKey",
            "my-custom-secret",
            "api_key=leak",
        ] {
            assert!(!msg.contains(leaked), "leaked {leaked:?} in {msg:?}");
        }
        assert!(msg.contains("Bearer [REDACTED]"));
        assert!(msg.contains("https://api.example.com/v1?[REDACTED]"));

        assert_eq!(
            scrub_upstream_error(StatusCode::TOO_MANY_REQUESTS, "rate limited", &[]).0,
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(
            scrub_upstream_error(StatusCode::INTERNAL_SERVER_ERROR, "boom", &[]).0,
            StatusCode::BAD_GATEWAY
        );

        let long_raw = "é".repeat(700);
        let (_, truncated) = scrub_upstream_error(StatusCode::BAD_REQUEST, &long_raw, &[]);
        assert_eq!(truncated.chars().count(), 512);
        assert!(truncated.ends_with('…'));
    }

    #[test]
    fn utc_day_and_inflight_limiter_behave_cleanly() {
        let day = utc_day_string();
        assert_eq!(day.len(), 10);
        assert_eq!(&day[4..5], "-");
        assert_eq!(&day[7..8], "-");

        let tid = format!("ten_inflight_{}", uuid::Uuid::new_v4().simple());
        let mut permits = Vec::new();
        for _ in 0..MAX_INFLIGHT_PER_TENANT {
            permits.push(acquire_inflight_permit(&tid).expect("permit available"));
        }
        let err = acquire_inflight_permit(&tid).unwrap_err();
        assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS);
        permits.pop();
        assert!(acquire_inflight_permit(&tid).is_ok());

        // Ky Fan H-norm departure-safe admission: B=5, H=2, W=2 -> x=(4,1) rejected since F(4,1)=max(5, 4+2)=6>5.
        let mut adm = HubAdmissionState::default();
        for _ in 0..3 { assert!(adm.try_acquire("a", 5, 2, 2, 6)); }
        assert!(adm.try_acquire("b", 5, 2, 2, 6));
        assert!(!adm.try_acquire("a", 5, 2, 2, 6), "4th slot for a would violate departure-safe reserve");
        assert!(adm.try_acquire("b", 5, 2, 2, 6), "newcomer b up to W=2 must still succeed");
    }
}
