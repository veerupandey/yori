use crate::api::{bearer_token, err_json as json_err, extract_session, AppState};
use crate::auth;
use crate::config::{Config, Mode};
use crate::db;
use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

const MAX_INFLIGHT_PER_TENANT: usize = 6;
const MAX_SEMAPHORE_ENTRIES: usize = 256;
const MAX_LLM_RESPONSE_BYTES: usize = 10 * 1024 * 1024;
const MAX_SEARCH_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_UPSTREAM_ERR_BYTES: usize = 8192;
const MAX_LLM_DAILY_LIMIT: u32 = 50_000;
const MAX_SEARCH_DAILY_LIMIT: u32 = 10_000;

fn err_500(e: impl ToString) -> Response {
    json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

fn lock_db(st: &AppState) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, Response> {
    st.db
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn require_admin(st: &AppState, headers: &HeaderMap) -> Result<(), Response> {
    if let Some(admin) = st.cfg.admin_token.as_deref() {
        let provided = bearer_token(headers).unwrap_or("");
        return if auth::ct_eq(admin.as_bytes(), provided.as_bytes()) {
            Ok(())
        } else {
            Err(StatusCode::UNAUTHORIZED.into_response())
        };
    }
    if st.cfg.mode == Mode::Local && extract_session(st, headers).is_ok() {
        return Ok(());
    }
    Err(StatusCode::FORBIDDEN.into_response())
}

fn openai_err(status: StatusCode, msg: impl Into<String>) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "error": { "message": msg.into() } })),
    )
        .into_response()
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

fn acquire_inflight_permit(tenant_id: &str) -> Result<tokio::sync::OwnedSemaphorePermit, Response> {
    static LIMITERS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>> =
        OnceLock::new();
    let map = LIMITERS.get_or_init(|| Mutex::new(HashMap::new()));
    let sem = {
        let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() > MAX_SEMAPHORE_ENTRIES {
            guard.retain(|_, v| Arc::strong_count(v) > 1);
        }
        guard
            .entry(tenant_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(MAX_INFLIGHT_PER_TENANT)))
            .clone()
    };
    sem.try_acquire_owned().map_err(|_| {
        openai_err(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many concurrent Hub AI requests. Please retry shortly.",
        )
    })
}

fn utc_day_string() -> String {
    jiff::Timestamp::now().strftime("%Y-%m-%d").to_string()
}

fn llm_proxy_configured(cfg: &Config) -> bool {
    cfg.mode == Mode::Hub
        && cfg.hub_llm_upstream_url.is_some()
        && cfg.hub_llm_api_key.is_some()
        && !cfg.hub_llm_models.is_empty()
}

fn search_proxy_configured(cfg: &Config) -> bool {
    cfg.mode == Mode::Hub
        && cfg.hub_search_backend.is_some()
        && cfg.hub_search_api_key.is_some()
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(b, b'-' | b'_' | b'.' | b'+' | b'/' | b'=' | b':' | b'~')
}

fn redact_bearer_tokens(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        let boundary_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        if boundary_ok
            && i + 6 < bytes.len()
            && bytes[i..i + 6].eq_ignore_ascii_case(b"bearer")
            && matches!(bytes[i + 6], b' ' | b'\t')
        {
            let mut j = i + 6;
            while j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
                j += 1;
            }
            let tok_start = j;
            while j < bytes.len() && is_token_char(bytes[j]) {
                j += 1;
            }
            if j > tok_start {
                out.push_str("Bearer [REDACTED]");
                i = j;
                continue;
            }
        }
        let ch = input[i..].chars().next().expect("valid char boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn redact_prefixed_tokens(input: &str) -> String {
    const PREFIXES: &[&str] = &["sk-", "AIza", "tvly-", "BSA", "yori_vkey_", "yori_gw_"];
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        let boundary_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        let mut matched_end = None;
        if boundary_ok {
            for prefix in PREFIXES {
                if input[i..].starts_with(prefix) {
                    let mut j = i + prefix.len();
                    while j < bytes.len() && is_token_char(bytes[j]) {
                        j += 1;
                    }
                    if j > i + prefix.len() {
                        matched_end = Some(j);
                        break;
                    }
                }
            }
        }
        if let Some(end) = matched_end {
            out.push_str("[REDACTED]");
            i = end;
        } else {
            let ch = input[i..].chars().next().expect("valid char boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

fn is_query_delim(b: u8) -> bool {
    b.is_ascii_whitespace()
        || matches!(b, b'"' | b'\'' | b')' | b']' | b'}' | b'<' | b'>' | b',')
}

fn redact_url_queries(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'?'
            && i + 1 < bytes.len()
            && (bytes[i + 1].is_ascii_alphanumeric() || bytes[i + 1] == b'_')
        {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii() && !is_query_delim(bytes[j]) {
                j += 1;
            }
            out.push_str("?[REDACTED]");
            i = j;
        } else {
            let ch = input[i..].chars().next().expect("valid char boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

pub(crate) fn scrub_upstream_error(
    status: StatusCode,
    raw: &str,
    secrets: &[&str],
) -> (StatusCode, String) {
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "Hub AI provider credentials are unavailable. Contact the Hub operator.".into(),
        );
    }

    let mapped = if status == StatusCode::TOO_MANY_REQUESTS {
        StatusCode::TOO_MANY_REQUESTS
    } else if status.is_client_error() {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::BAD_GATEWAY
    };

    let mut text = raw.to_string();
    for secret in secrets {
        let s = secret.trim();
        if !s.is_empty() {
            text = text.replace(s, "[REDACTED]");
        }
    }
    text = redact_bearer_tokens(&text);
    text = redact_prefixed_tokens(&text);
    text = redact_url_queries(&text);

    let cleaned: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    let final_msg = if trimmed.is_empty() {
        "Hub AI upstream request failed".to_string()
    } else if trimmed.chars().count() > 512 {
        let mut s: String = trimmed.chars().take(511).collect();
        s.push('…');
        s
    } else {
        trimmed.to_string()
    };
    (mapped, final_msg)
}

fn release_quota_best_effort(st: &AppState, tenant_id: &str, day: &str, kind: &str) {
    if let Ok(conn) = st.db.lock() {
        let _ = db::release_proxy_quota(&conn, tenant_id, day, kind);
    }
}

async fn read_capped_text(mut resp: reqwest::Response, max_bytes: usize) -> String {
    let mut buf = Vec::with_capacity(max_bytes.min(4096));
    while let Ok(Some(chunk)) = resp.chunk().await {
        let remaining = max_bytes.saturating_sub(buf.len());
        if remaining == 0 {
            break;
        }
        let take = chunk.len().min(remaining);
        buf.extend_from_slice(&chunk[..take]);
        if buf.len() >= max_bytes {
            break;
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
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

fn parse_optional_limit(
    obj: &serde_json::Map<String, Value>,
    key: &str,
    max: u32,
) -> Result<Option<u32>, Response> {
    let Some(val) = obj.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(n) = val.as_u64() else {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            format!("{key} must be an integer between 0 and {max}"),
        ));
    };
    if n > u64::from(max) {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            format!("{key} cannot exceed {max}"),
        ));
    }
    Ok(Some(n as u32))
}

fn verify_proxy_caller(st: &AppState, headers: &HeaderMap) -> Result<db::Tenant, Response> {
    let Some(tok) = bearer_token(headers).filter(|s| !s.is_empty()) else {
        return Err(openai_err(
            StatusCode::UNAUTHORIZED,
            "Missing Hub AI proxy authorization token",
        ));
    };
    let conn = lock_db(st)?;
    let Some(tid) = auth::verify_gateway_token(&conn, tok, "llm_proxy").map_err(err_500)? else {
        return Err(openai_err(
            StatusCode::UNAUTHORIZED,
            "Invalid or revoked Hub AI proxy token",
        ));
    };
    let Some(tenant) = db::get_tenant(&conn, &tid).map_err(err_500)? else {
        return Err(openai_err(StatusCode::UNAUTHORIZED, "Tenant not found"));
    };
    if tenant.status != "active" {
        return Err(openai_err(
            StatusCode::FORBIDDEN,
            "Tenant Hub AI access is suspended or torn down",
        ));
    }
    Ok(tenant)
}

pub async fn issue_tenant_proxy_token(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(tenant_id): Path<String>,
) -> Response {
    try_res!(require_admin(&st, &headers));
    let conn = try_res!(lock_db(&st));
    let Some(tenant) = try_res!(db::get_tenant(&conn, &tenant_id).map_err(err_500)) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if tenant.status != "active" {
        return json_err(StatusCode::CONFLICT, "Tenant is not active");
    }
    let raw_tok = try_res!(auth::rotate_gateway_token(&conn, &tenant_id, "llm_proxy").map_err(err_500));
    let public_base = st.cfg.public_url.trim_end_matches('/');
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "ok": true,
            "tenant_id": tenant_id,
            "token": raw_tok,
            "base_url": format!("{public_base}/api/managed/v1"),
            "search_url": format!("{public_base}/api/managed/search"),
            "models": st.cfg.hub_llm_models,
            "llm_daily_limit": tenant.llm_daily_limit,
            "search_daily_limit": tenant.search_daily_limit,
        })),
    )
        .into_response()
}

pub async fn set_tenant_proxy_limits(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(tenant_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    try_res!(require_admin(&st, &headers));
    let Some(obj) = body.as_object() else {
        return json_err(StatusCode::BAD_REQUEST, "JSON object body is required");
    };
    let llm = try_res!(parse_optional_limit(obj, "llm_daily_limit", MAX_LLM_DAILY_LIMIT));
    let search = try_res!(parse_optional_limit(
        obj,
        "search_daily_limit",
        MAX_SEARCH_DAILY_LIMIT
    ));
    if llm.is_none() && search.is_none() {
        return json_err(
            StatusCode::BAD_REQUEST,
            "At least one of llm_daily_limit or search_daily_limit is required",
        );
    }
    let conn = try_res!(lock_db(&st));
    match db::set_tenant_proxy_limits(&conn, &tenant_id, llm, search) {
        Ok(Some((l, s))) => {
            st.notify(&tenant_id, "update");
            Json(json!({
                "ok": true,
                "tenant_id": tenant_id,
                "llm_daily_limit": l,
                "search_daily_limit": s,
            }))
            .into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => err_500(e),
    }
}

pub async fn desk_managed_proxy_status(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = try_res!(extract_session(&st, &headers).map_err(IntoResponse::into_response));
    let conn = try_res!(lock_db(&st));
    let Some(tenant) = try_res!(db::get_tenant(&conn, &sess.tenant_id).map_err(err_500)) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (llm_used, search_used) =
        try_res!(db::get_proxy_usage(&conn, &sess.tenant_id, &utc_day_string()).map_err(err_500));
    let llm_enabled = llm_proxy_configured(&st.cfg);
    let search_enabled = search_proxy_configured(&st.cfg);
    let empty_models: &[String] = &[];
    let models: &[String] = if llm_enabled {
        &st.cfg.hub_llm_models
    } else {
        empty_models
    };
    Json(json!({
        "enabled": llm_enabled,
        "models": models,
        "llm_used_today": llm_used,
        "llm_daily_limit": tenant.llm_daily_limit,
        "search_enabled": search_enabled,
        "search_used_today": search_used,
        "search_daily_limit": tenant.search_daily_limit,
    }))
    .into_response()
}

pub async fn managed_llm_models(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let _tenant = try_res!(verify_proxy_caller(&st, &headers));
    if !llm_proxy_configured(&st.cfg) {
        return openai_err(
            StatusCode::SERVICE_UNAVAILABLE,
            "Hub managed AI proxy is not configured on this server.",
        );
    }
    let data: Vec<Value> = st
        .cfg
        .hub_llm_models
        .iter()
        .map(|id| json!({ "id": id, "object": "model", "owned_by": "yori-hub" }))
        .collect();
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "object": "list", "data": data })),
    )
        .into_response()
}

pub async fn managed_llm_chat(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    forward_managed_llm(&st, &headers, body, "/chat/completions").await
}

pub async fn managed_llm_responses(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    forward_managed_llm(&st, &headers, body, "/responses").await
}

async fn forward_managed_llm(
    st: &AppState,
    headers: &HeaderMap,
    body: Bytes,
    suffix: &str,
) -> Response {
    // Authenticate caller BEFORE checking hub config so unauthenticated requests never leak proxy status.
    let tenant = try_res!(verify_proxy_caller(st, headers));
    if !llm_proxy_configured(&st.cfg) {
        return openai_err(
            StatusCode::SERVICE_UNAVAILABLE,
            "Hub managed AI proxy is not configured on this server.",
        );
    }
    let (Some(upstream_url), Some(api_key)) = (
        st.cfg.hub_llm_upstream_url.as_deref(),
        st.cfg.hub_llm_api_key.as_deref(),
    ) else {
        return openai_err(
            StatusCode::SERVICE_UNAVAILABLE,
            "Hub managed AI proxy is not configured on this server.",
        );
    };

    let mut body_json: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => return openai_err(StatusCode::BAD_REQUEST, "Request body must be valid JSON"),
    };
    let Some(obj) = body_json.as_object_mut() else {
        return openai_err(StatusCode::BAD_REQUEST, "Request body must be a JSON object");
    };
    let Some(model) = obj
        .get("model")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
    else {
        return openai_err(StatusCode::BAD_REQUEST, "Request body must specify a model");
    };
    if !st.cfg.hub_llm_models.iter().any(|m| m == &model) {
        return openai_err(StatusCode::FORBIDDEN, "Model not enabled on this Hub");
    }
    // Prevent duplicate-key parser differentials and OpenRouter fallback-routing bypasses ("models"/"route").
    obj.remove("models");
    obj.remove("route");
    obj.insert("model".into(), json!(model));
    let is_stream_req = obj.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);
    let canonical_body = match serde_json::to_vec(&body_json) {
        Ok(b) => b,
        Err(_) => return openai_err(StatusCode::BAD_REQUEST, "Failed to encode request JSON"),
    };

    let permit = try_res!(acquire_inflight_permit(&tenant.id));
    let day = utc_day_string();
    let allowed = {
        let conn = try_res!(lock_db(st));
        let (ok, _used) = try_res!(
            db::try_reserve_proxy_quota(&conn, &tenant.id, &day, "llm", tenant.llm_daily_limit)
                .map_err(err_500)
        );
        ok
    };
    if !allowed {
        return openai_err(
            StatusCode::TOO_MANY_REQUESTS,
            "Daily Hub AI request limit reached. Add your own API key in Settings or try again tomorrow.",
        );
    }

    let target_url = format!("{}{}", upstream_url.trim_end_matches('/'), suffix);
    let upstream_resp = match proxy_http_client()
        .post(&target_url)
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {api_key}"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(canonical_body)
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => {
            release_quota_best_effort(st, &tenant.id, &day, "llm");
            return openai_err(
                StatusCode::BAD_GATEWAY,
                "Hub AI upstream provider could not be reached. Please try again shortly.",
            );
        }
    };

    let status = upstream_resp.status();
    if !status.is_success() {
        let raw_err = read_capped_text(upstream_resp, MAX_UPSTREAM_ERR_BYTES).await;
        if status.is_server_error() {
            release_quota_best_effort(st, &tenant.id, &day, "llm");
        }
        let (mapped_status, msg) = scrub_upstream_error(status, &raw_err, &[api_key]);
        return openai_err(mapped_status, msg);
    }

    let upstream_ct = upstream_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let is_stream = upstream_ct.contains("text/event-stream") || is_stream_req;

    if is_stream {
        let stream = futures_util::stream::unfold(
            (Some(upstream_resp), permit),
            |(resp_opt, permit)| async move {
                let mut resp = resp_opt?;
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        Some((Ok::<Bytes, std::io::Error>(chunk), (Some(resp), permit)))
                    }
                    Ok(None) => None,
                    Err(_) => Some((
                        Err(std::io::Error::other("upstream stream interrupted")),
                        (None, permit),
                    )),
                }
            },
        );
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache, no-store"),
                (header::HeaderName::from_static("x-accel-buffering"), "no"),
            ],
            Body::from_stream(stream),
        )
            .into_response();
    }

    match read_capped_bytes(upstream_resp, MAX_LLM_RESPONSE_BYTES).await {
        Ok(bytes) => {
            let safe_ct = if (upstream_ct.starts_with("application/json")
                || upstream_ct.starts_with("text/plain"))
                && !upstream_ct.chars().any(char::is_control)
            {
                header::HeaderValue::from_str(&upstream_ct)
                    .unwrap_or_else(|_| header::HeaderValue::from_static("application/json"))
            } else {
                header::HeaderValue::from_static("application/json")
            };
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, safe_ct),
                    (header::CACHE_CONTROL, header::HeaderValue::from_static("no-store")),
                ],
                bytes,
            )
                .into_response()
        }
        Err(ReadCapError::TooLarge) => openai_err(
            StatusCode::BAD_GATEWAY,
            "Hub AI upstream response exceeded maximum allowed size.",
        ),
        Err(ReadCapError::Transport) => openai_err(
            StatusCode::BAD_GATEWAY,
            "Hub AI upstream response was interrupted.",
        ),
    }
}

fn search_upstream_url(backend: &str) -> Option<String> {
    #[cfg(test)]
    if let Ok(override_url) = std::env::var("YORI_TEST_SEARCH_UPSTREAM_URL") {
        let trimmed = override_url.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    match backend {
        "tavily" => Some("https://api.tavily.com/search".into()),
        "brave" => Some("https://api.search.brave.com/res/v1/web/search".into()),
        "exa" => Some("https://api.exa.ai/search".into()),
        _ => None,
    }
}

pub async fn managed_search(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = try_res!(verify_proxy_caller(&st, &headers));
    if !search_proxy_configured(&st.cfg) {
        return openai_err(
            StatusCode::SERVICE_UNAVAILABLE,
            "Hub managed web search proxy is not configured on this server.",
        );
    }
    let (Some(backend), Some(api_key)) = (
        st.cfg.hub_search_backend.as_deref(),
        st.cfg.hub_search_api_key.as_deref(),
    ) else {
        return openai_err(
            StatusCode::SERVICE_UNAVAILABLE,
            "Hub managed web search proxy is not configured on this server.",
        );
    };
    let Some(upstream_url) = search_upstream_url(backend) else {
        return openai_err(
            StatusCode::SERVICE_UNAVAILABLE,
            "Hub managed web search backend is not supported.",
        );
    };
    let query = body["query"].as_str().unwrap_or("").trim();
    if query.is_empty() || query.chars().count() > 500 || query.chars().any(char::is_control) {
        return openai_err(
            StatusCode::BAD_REQUEST,
            "query must be 1..=500 printable characters",
        );
    }
    let max_results = body["max_results"].as_u64().unwrap_or(5).clamp(1, 10) as u32;

    let _permit = try_res!(acquire_inflight_permit(&tenant.id));
    let day = utc_day_string();
    let allowed = {
        let conn = try_res!(lock_db(&st));
        let (ok, _used) = try_res!(
            db::try_reserve_proxy_quota(
                &conn,
                &tenant.id,
                &day,
                "search",
                tenant.search_daily_limit,
            )
            .map_err(err_500)
        );
        ok
    };
    if !allowed {
        return openai_err(
            StatusCode::TOO_MANY_REQUESTS,
            "Daily Hub web search limit reached. Add your own search key in Settings or try again tomorrow.",
        );
    }

    let client = proxy_http_client();
    let req = match backend {
        "tavily" => client
            .post(&upstream_url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .json(&json!({
                "api_key": api_key,
                "query": query,
                "max_results": max_results,
            })),
        "brave" => client
            .get(&upstream_url)
            .header("X-Subscription-Token", api_key)
            .header(reqwest::header::ACCEPT, "application/json")
            .query(&[("q", query), ("count", &max_results.to_string())]),
        "exa" => client
            .post(&upstream_url)
            .header("x-api-key", api_key)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .json(&json!({
                "query": query,
                "numResults": max_results,
            })),
        _ => {
            release_quota_best_effort(&st, &tenant.id, &day, "search");
            return openai_err(
                StatusCode::SERVICE_UNAVAILABLE,
                "Hub managed web search backend is not supported.",
            );
        }
    };

    let upstream_resp = match req.send().await {
        Ok(r) => r,
        Err(_) => {
            release_quota_best_effort(&st, &tenant.id, &day, "search");
            return openai_err(
                StatusCode::BAD_GATEWAY,
                "Hub web search upstream could not be reached. Please try again shortly.",
            );
        }
    };

    let status = upstream_resp.status();
    if !status.is_success() {
        let raw_err = read_capped_text(upstream_resp, MAX_UPSTREAM_ERR_BYTES).await;
        if status.is_server_error() {
            release_quota_best_effort(&st, &tenant.id, &day, "search");
        }
        let (mapped_status, msg) = scrub_upstream_error(status, &raw_err, &[api_key]);
        return openai_err(mapped_status, msg);
    }

    match read_capped_bytes(upstream_resp, MAX_SEARCH_RESPONSE_BYTES).await {
        Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(parsed) => (
                StatusCode::OK,
                [(header::CACHE_CONTROL, "no-store")],
                Json(parsed),
            )
                .into_response(),
            Err(_) => openai_err(
                StatusCode::BAD_GATEWAY,
                "Hub web search upstream returned invalid JSON.",
            ),
        },
        Err(ReadCapError::TooLarge) => openai_err(
            StatusCode::BAD_GATEWAY,
            "Hub web search upstream response exceeded maximum allowed size.",
        ),
        Err(ReadCapError::Transport) => {
            release_quota_best_effort(&st, &tenant.id, &day, "search");
            openai_err(
                StatusCode::BAD_GATEWAY,
                "Hub web search upstream response was interrupted.",
            )
        }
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
    }
}
