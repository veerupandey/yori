use crate::api::{bearer_token, err_json, extract_session, serve_blob_response_with_options, AppState};
use crate::auth;
use crate::channels::{email, linq, mac_messages, telegram, twilio, web_push, whatsapp_qr, InboundMessage};
use crate::db::{self, Tenant};
use crate::kageha::KagehaClient;
use crate::outbound_gate::{self, MessageCategory, OutboundRequest};
use crate::{router, turn_runner};
use axum::body::Bytes;
use axum::extract::{FromRequest, Multipart, Path, Query, State};
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

const MAX_UPLOAD_BYTES: usize = 16 * 1024 * 1024;
const MEDIA_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const MAX_SHARE_FILES: usize = 4;
const MAX_SHARE_TEXT_BYTES: usize = 64 * 1024;
const SHARE_DRAFT_TTL_MS: i64 = 10 * 60 * 1000;
const SHARE_DRAFT_KV_NS: &str = "share_draft";

struct SseStream(tokio::sync::mpsc::Receiver<Result<Event, Infallible>>);

impl futures_core::Stream for SseStream {
    type Item = Result<Event, Infallible>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

macro_rules! require_tenant {
    ($st:expr, $headers:expr) => {
        try_res!(authed_tenant(&$st, &$headers))
    };
}

macro_rules! lock_db {
    ($st:expr) => {
        match $st.db.lock() {
            Ok(c) => c,
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
}

macro_rules! json_res {
    ($($t:tt)+) => { Json(json!($($t)+)).into_response() };
}

fn with_authed_tenant_result<T, F>(st: &AppState, headers: &HeaderMap, f: F) -> Result<T, Response>
where
    F: FnOnce(&mut Connection, Tenant) -> Result<T, Response>,
{
    let sess = extract_session(st, headers).map_err(IntoResponse::into_response)?;
    let mut conn = st.db.lock().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    let mut tenant = db::get_tenant(&conn, &sess.tenant_id)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?
        .ok_or_else(|| StatusCode::NOT_FOUND.into_response())?;
    if tenant.id == db::DEFAULT_TENANT {
        if let Some(ref url) = st.cfg.kageha_url {
            tenant.kageha_url = url.clone();
            tenant.kageha_token = st.cfg.kageha_token.clone().unwrap_or_default();
            tenant.kageha_source = "env".into();
        }
    }
    f(&mut conn, tenant)
}

fn with_authed_tenant<F>(st: &AppState, headers: &HeaderMap, f: F) -> Response
where
    F: FnOnce(&mut Connection, &Tenant) -> Response,
{
    match with_authed_tenant_result(st, headers, |conn, tenant| Ok(f(conn, &tenant))) {
        Ok(r) | Err(r) => r,
    }
}

fn authed_tenant(st: &AppState, headers: &HeaderMap) -> Result<Tenant, Response> {
    with_authed_tenant_result(st, headers, |_, tenant| Ok(tenant))
}

fn db_read_or<T>(st: &AppState, default: T, f: impl FnOnce(&Connection) -> T) -> T {
    st.db.lock().map(|c| f(&c)).unwrap_or(default)
}

fn ok_json(v: Value) -> Response { Json(v).into_response() }
fn json_status(code: StatusCode, v: Value) -> Response { (code, Json(v)).into_response() }
fn bad_req(msg: impl Into<String>) -> Response { err_json(StatusCode::BAD_REQUEST, msg) }
fn bad_gw(msg: impl Into<String>) -> Response { err_json(StatusCode::BAD_GATEWAY, msg) }
fn db_err(e: impl std::fmt::Display) -> Response { err_json(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()) }
fn kageha_for(t: &Tenant) -> KagehaClient { KagehaClient::new(&t.kageha_url, &t.kageha_token) }
fn trimmed_str<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v[key].as_str().map(str::trim).filter(|s| !s.is_empty())
}
fn validate_http_url(s: &str, field: &str) -> Result<(), Response> {
    if crate::config::is_valid_http_url(s) {
        Ok(())
    } else {
        Err(bad_req(format!("{field} must be a valid http:// or https:// URL")))
    }
}
fn with_field(mut v: Value, k: &str, val: Value) -> Value {
    if let Some(m) = v.as_object_mut() { m.insert(k.into(), val); }
    v
}

fn query_json_rows<F>(conn: &Connection, sql: &str, tenant_id: &str, f: F) -> Vec<Value>
where
    F: FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<Value>,
{
    conn.prepare(sql)
        .ok()
        .and_then(|mut s| s.query_map([tenant_id], f).ok().map(|rows| rows.flatten().collect()))
        .unwrap_or_default()
}

fn load_channel_cfg(conn: &Connection, tenant_id: &str, ch: &str) -> Value {
    db::get_channel_config(conn, tenant_id, ch)
        .ok()
        .flatten()
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}))
}

fn copy_bool_fields(saved: &mut Value, body: &Value, fields: &[&str]) {
    for &f in fields {
        if let Some(v) = body[f].as_bool() { saved[f] = json!(v); }
    }
}

fn set_url_field(saved: &mut Value, body: &Value, field: &str) -> Result<(), Response> {
    if let Some(u) = trimmed_str(body, field) {
        validate_http_url(u, field)?;
        saved[field] = json!(u.trim_end_matches('/'));
    }
    Ok(())
}

fn apply_secret_fields(saved: &mut Value, body: &Value, pairs: &[(&str, &str)]) {
    for &(field, clear_key) in pairs {
        if let Some(val) = trimmed_str(body, field) { saved[field] = json!(val); }
        if body[clear_key].as_bool() == Some(true) {
            if let Some(m) = saved.as_object_mut() { m.remove(field); }
        }
    }
}

fn parse_string_list(val: &Value) -> Vec<String> {
    if let Some(arr) = val.as_array() {
        arr.iter().filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty())).map(str::to_string).collect()
    } else if let Some(csv) = val.as_str() {
        csv.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect()
    } else {
        Vec::new()
    }
}

async fn resolve_tg_username(http: &reqwest::Client, cfg: &crate::config::TelegramConfig, username: &mut Option<String>) {
    if username.is_none() {
        if let Some(tok) = cfg.bot_token.as_deref() {
            if let Ok((_, Some(u))) = telegram::get_me(http, tok).await { *username = Some(u); }
        }
    }
}

fn linq_json(cfg: &crate::config::LinqConfig, pending: &[db::PendingSender]) -> Value {
    json!({
        "configured": cfg.api_token.is_some(), "has_api_token": cfg.api_token.is_some(),
        "has_webhook_secret": cfg.webhook_secret.is_some(),
        "from_number": cfg.from_number.as_deref().unwrap_or(""),
        "allowed_senders": cfg.allowed_senders, "pending_senders": pending,
    })
}

fn telegram_json(cfg: &crate::config::TelegramConfig, bot_username: Option<&str>) -> Value {
    json!({
        "configured": cfg.bot_token.is_some(), "has_bot_token": cfg.bot_token.is_some(),
        "has_webhook_secret": cfg.webhook_secret.is_some(), "bot_username": bot_username.unwrap_or(""),
        "polling": cfg.poll, "allowed_chat_ids": cfg.allowed_chat_ids,
    })
}

fn email_json(cfg: &email::EmailConfig) -> Value {
    json!({
        "configured": cfg.enabled && !cfg.agent_email.is_empty(), "enabled": cfg.enabled,
        "provider": cfg.provider, "agent_email": cfg.agent_email,
        "inbox_id": cfg.inbox_id.as_deref().unwrap_or(""), "polling": cfg.poll,
        "has_api_key": cfg.api_key.is_some(), "has_webhook_secret": cfg.webhook_secret.is_some(),
    })
}

fn raw_proxy_response(status: u16, content_type: Option<String>, location: Option<String>, bytes: Vec<u8>) -> Response {
    let mut b = Response::builder().status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY));
    if let Some(c) = content_type { b = b.header(header::CONTENT_TYPE, c); }
    if let Some(loc) = location { b = b.header(header::LOCATION, loc); }
    b.body(axum::body::Body::from(bytes)).unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

type RawProxyRes = Result<(u16, Option<String>, Option<String>, Vec<u8>), String>;

fn forward_kageha_res(st: &AppState, tenant_id: Option<&str>, notify_max: u16, res: RawProxyRes) -> Response {
    match res {
        Ok((status, ct, loc, bytes)) => {
            if (200..notify_max).contains(&status) {
                if let Some(tid) = tenant_id { st.notify(tid, "update"); }
            }
            raw_proxy_response(status, ct, loc, bytes)
        }
        Err(e) => bad_gw(e),
    }
}

async fn kageha_json<F, Fut>(st: &AppState, headers: &HeaderMap, err_status: StatusCode, notify: bool, f: F) -> Response
where
    F: FnOnce(KagehaClient) -> Fut,
    Fut: Future<Output = Result<Value, String>>,
{
    let tenant = try_res!(authed_tenant(st, headers));
    match f(kageha_for(&tenant)).await {
        Ok(v) => {
            if notify { st.notify(&tenant.id, "update"); }
            ok_json(v)
        }
        Err(e) => err_json(err_status, e),
    }
}

async fn kageha_status_json<F, Fut>(st: &AppState, headers: &HeaderMap, notify: bool, f: F) -> Response
where
    F: FnOnce(KagehaClient) -> Fut,
    Fut: Future<Output = Result<(u16, Value), String>>,
{
    let tenant = try_res!(authed_tenant(st, headers));
    match f(kageha_for(&tenant)).await {
        Ok((status, val)) => {
            if notify && (200..300).contains(&status) {
                st.notify(&tenant.id, "update");
            }
            json_status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), val)
        }
        Err(e) => bad_gw(e),
    }
}

fn parse_optional_json_body(bytes: &[u8]) -> Result<Value, Response> {
    if bytes.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(json!({}));
    }
    serde_json::from_slice::<Value>(bytes).map_err(|e| bad_req(format!("Invalid JSON body: {e}")))
}

fn parse_expected_revision(body: &Value, q: Option<&HashMap<String, String>>) -> Result<Option<i64>, Response> {
    if let Some(raw) = q.and_then(|m| m.get("expected_revision")).map(String::as_str).map(str::trim).filter(|s| !s.is_empty()) {
        return raw
            .parse::<i64>()
            .map(Some)
            .map_err(|_| bad_req("expected_revision query parameter must be an integer"));
    }
    match body.get("expected_revision") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_i64()
            .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
            .map(Some)
            .ok_or_else(|| bad_req("expected_revision must be an integer")),
    }
}

async fn kageha_delete<F, Fut>(st: &AppState, headers: &HeaderMap, f: F) -> Response
where
    F: FnOnce(KagehaClient) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let tenant = try_res!(authed_tenant(st, headers));
    match f(kageha_for(&tenant)).await {
        Ok(()) => json_res!({ "deleted": true }),
        Err(e) => bad_gw(e),
    }
}

pub(super) async fn kageha_proxy_json(kageha: &KagehaClient, method: reqwest::Method, path: &str, body: &Value) -> Result<(u16, Option<String>, Vec<u8>), String> {
    kageha
        .proxy_raw(method, path, None, serde_json::to_vec(body).unwrap_or_default(), Some("application/json"))
        .await
        .map(|(s, ct, _, b)| (s, ct, b))
}

async fn fetch_voice_carrier_sid(kageha: &KagehaClient, call_id: &str) -> Option<String> {
    kageha
        .proxy_raw(reqwest::Method::GET, &format!("voice/calls/{call_id}"), None, Vec::new(), None)
        .await
        .ok()
        .and_then(|(s, _, _, b)| (200..300).contains(&s).then_some(b))
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|v| trimmed_str(&v["call"], "carrier_leg_id").map(str::to_string))
}

pub(crate) async fn post_voice_event(kageha: &KagehaClient, call_id: &str, body: &Value) -> Result<(u16, Option<String>, Vec<u8>), String> {
    kageha_proxy_json(kageha, reqwest::Method::POST, &format!("voice/calls/{call_id}/event"), body).await
}

fn resume_thread_after_decision(
    st: &AppState,
    tenant: Tenant,
    thread_id: Option<&str>,
    kind: &str,
    decision_id: &str,
    status: &str,
    record_answer: Option<&str>,
) {
    st.notify(&tenant.id, "update");
    let Some(tid) = thread_id else { return };
    let wake = st.db.lock().ok().and_then(|conn| {
        let t = db::get_thread(&conn, tid).ok()??;
        if t.tenant_id != tenant.id { return None; }
        let tx = conn.unchecked_transaction().ok()?;
        let (rid, legacy) = db::resume_decision(&tx, &t, kind, Some(decision_id), status, None).ok()?;
        if let Some(ans) = record_answer.filter(|s| !s.is_empty()) {
            db::record_message(&tx, &tenant.id, tid, "desk", None, "in", ans, &[], None).ok()?;
        }
        tx.commit().ok()?;
        Some((t, rid, legacy))
    });
    if let Some((thread, rid, legacy)) = wake {
        spawn_resume(st.clone(), tenant, thread, rid, legacy);
    }
}

pub(super) fn spawn_resume(st: AppState, tenant: Tenant, thread: db::ThreadRow, rid: Option<String>, legacy: bool) {
    tokio::spawn(async move {
        if let Some(id) = rid {
            let _ = turn_runner::reconcile_request_by_id_with_queues(&st.db, &st.cfg, &st.queues, &id).await;
        } else if legacy && thread.state == "waiting" {
            let kageha = kageha_for(&tenant);
            let ctx = turn_runner::TurnCtx { db: &st.db, cfg: &st.cfg, tenant: &tenant, kageha: &kageha, thread: &thread, queues: Some(&st.queues) };
            let _ = turn_runner::poll_until_settled(&ctx, None, thread.last_turn_id.as_deref(), thread.last_event_seq).await;
        }
        st.notify(&tenant.id, "update");
    });
}

pub async fn event_stream(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = match extract_session(&st, &headers) { Ok(s) => s, Err(c) => return c.into_response() };
    let mut rx = st.events.subscribe();
    let (tx, mpsc_rx) = tokio::sync::mpsc::channel(32);
    let tenant_id = sess.tenant_id;
    tokio::spawn(async move {
        let _ = tx.send(Ok(Event::default().event("ready").data("connected"))).await;
        loop {
            let ev = match rx.recv().await {
                Ok(ev) if ev.tenant_id == tenant_id => {
                    if !crate::api::SSE_EVENT_ALLOWLIST.contains(&ev.kind) {
                        continue;
                    }
                    let data = ev.payload.unwrap_or_else(|| ev.kind.to_string());
                    Event::default().event(ev.kind).data(data)
                }
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => Event::default().event("update").data("sync"),
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            };
            if tx.send(Ok(ev)).await.is_err() { break; }
        }
    });
    Sse::new(SseStream(mpsc_rx)).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("ping")).into_response()
}

pub async fn overview(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let public_url = db::effective_public_url(tenant, &st.cfg.public_url);
        let thread_filter = q.get("thread_id").map(String::as_str).map(str::trim).filter(|s| !s.is_empty());
        let limit = q.get("limit").and_then(|s| s.parse::<usize>().ok()).unwrap_or(40);
        let msg_page = db::query_desk_messages(conn, &tenant.id, thread_filter, None, None, limit)
            .unwrap_or(db::DeskMessagesPage { messages: Vec::new(), has_more: false, next_before: None });
        let pending_decisions: Vec<Value> = db::list_pending_decisions(conn, &tenant.id, None).unwrap_or_default().into_iter().map(|d| {
            let meta: Value = serde_json::from_str(&d.meta_json)
                .ok()
                .filter(Value::is_object)
                .unwrap_or_else(|| json!({}));
            let title: Option<&str> = match d.kind.as_str() {
                "secret_handoff" => Some(trimmed_str(&meta, "label").unwrap_or("Secure input required")),
                "approval" => trimmed_str(&meta, "action"),
                "browser_handoff" => Some(trimmed_str(&meta, "title").unwrap_or("Browser handoff")),
                _ => trimmed_str(&meta, "title"),
            };
            let purpose = trimmed_str(&meta, "purpose");
            let sid = d.kageha_session_id.trim();
            let handoff_url = (!sid.is_empty()).then(|| match d.kind.as_str() {
                "browser_handoff" => Some(auth::handoff_url(&public_url, &st.cfg.auth_secret, &tenant.id, sid, &d.thread_id)),
                "secret_handoff" => Some(auth::secret_handoff_url(&public_url, &st.cfg.auth_secret, &tenant.id, sid, &d.thread_id, &d.decision_id)),
                _ => None,
            }).flatten();
            let mut v = json!(d);
            v["title"] = json!(title);
            v["purpose"] = json!(purpose);
            v["handoff_url"] = json!(handoff_url);
            v["meta"] = meta;
            v
        }).collect();
        let deliveries = query_json_rows(
            conn,
            "SELECT id, thread_id, channel_id, peer_id, category, delivery_state, provider_receipt, suppression_reason, created_at, sent_at, confirmed_at FROM outbox WHERE tenant_id=?1 ORDER BY created_at DESC LIMIT 30",
            &tenant.id,
            |r| Ok(json!({
                "id": r.get::<_, String>(0)?, "thread_id": r.get::<_, Option<String>>(1)?, "channel_id": r.get::<_, String>(2)?,
                "peer_id": r.get::<_, String>(3)?, "category": r.get::<_, String>(4)?, "delivery_state": r.get::<_, String>(5)?,
                "provider_receipt": r.get::<_, Option<String>>(6)?, "suppression_reason": r.get::<_, Option<String>>(7)?,
                "created_at": r.get::<_, i64>(8)?, "sent_at": r.get::<_, Option<i64>>(9)?, "confirmed_at": r.get::<_, Option<i64>>(10)?,
            })),
        );
        let usage_today = db::query_usage_report(conn, &tenant.id, "today", Some(db::now_ms() - 86_400_000), 0).map(|r| r["summary"].clone()).unwrap_or(Value::Null);
        let cutoff = db::now_ms() - 300_000;
        let pending_requests: Vec<Value> = conn
            .prepare(
                "SELECT id, client_request_id, provider_event_id, local_message_id, raw_text, admission_state, result_status, error_detail, created_at, updated_at
                 FROM inbound_requests
                 WHERE tenant_id=?1
                   AND ((channel_id='desk' AND (admission_state IN ('received','routing','submitting','uncertain','accepted','waiting','steered_queued')
                                                OR (admission_state='rejected' AND updated_at > ?2)))
                        OR (admission_state='steer_uncertain' AND updated_at > ?2))
                 ORDER BY created_at DESC LIMIT 12",
            )
            .and_then(|mut s| {
                s.query_map(params![tenant.id, cutoff], |r| Ok(json!({
                    "id": r.get::<_, String>(0)?, "client_request_id": r.get::<_, String>(1)?,
                    "client_send_id": r.get::<_, Option<String>>(2)?, "local_message_id": r.get::<_, Option<String>>(3)?,
                    "text": r.get::<_, String>(4)?, "admission_state": r.get::<_, String>(5)?,
                    "result_status": r.get::<_, Option<String>>(6)?, "error_detail": r.get::<_, Option<String>>(7)?,
                    "created_at": r.get::<_, i64>(8)?, "updated_at": r.get::<_, i64>(9)?,
                })))?.collect()
            })
            .unwrap_or_default();
        let live_plans = st.queues.live_plans_for_tenant(&tenant.id);
        let morning_brief = db::get_morning_brief_snapshot(conn, &tenant.id)
            .ok()
            .flatten()
            .filter(|snap| snap["silent_ok"].as_bool() != Some(true));
        json_res!({
            "tenant": {
                "id": tenant.id, "slug": tenant.slug, "timezone": tenant.timezone,
                "quiet_start": tenant.quiet_start, "quiet_end": tenant.quiet_end,
                "digest_hour": tenant.digest_hour, "autonomy": tenant.autonomy,
                "kageha_url": crate::config::redact_url_credentials(&tenant.kageha_url),
                "kageha_url_has_credentials": crate::config::url_has_credentials(&tenant.kageha_url),
                "kageha_source": tenant.kageha_source,
                "public_url": crate::config::redact_url_credentials(&public_url),
            },
            "mode": st.cfg.mode, "threads": db::list_threads_for_tenant(conn, &tenant.id, 30).unwrap_or_default(),
            "reminders": [], "events": [],
            "morning_brief": morning_brief,
            "messages": msg_page.messages,
            "has_more_messages": msg_page.has_more,
            "next_before": msg_page.next_before,
            "live_plans": live_plans,
            "pending_decisions": pending_decisions,
            "pending_requests": pending_requests,
            "deliveries": deliveries, "links": db::list_verified_links(conn, &tenant.id).unwrap_or_default(),
            "preferred_link_id": db::get_preferred_link_id(conn, &tenant.id).ok().flatten(), "usage_today": usage_today,
        })
    })
}

pub async fn list_messages(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let thread_id = q.get("thread_id").map(String::as_str).map(str::trim).filter(|s| !s.is_empty());
        let before_ts = q.get("before_ts").and_then(|s| s.parse::<i64>().ok());
        let before_id = q.get("before_id").map(String::as_str).map(str::trim).filter(|s| !s.is_empty());
        let limit = q.get("limit").and_then(|s| s.parse::<usize>().ok()).unwrap_or(40);
        match db::query_desk_messages(conn, &tenant.id, thread_id, before_ts, before_id, limit) {
            Ok(page) => json_res!({
                "messages": page.messages,
                "has_more": page.has_more,
                "next_before": page.next_before,
            }),
            Err(e) => db_err(e),
        }
    })
}

pub async fn readiness(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let rt = if tenant.id == db::DEFAULT_TENANT {
        st.runtime.lock().ok().map(|r| r.clone()).unwrap_or_default()
    } else {
        crate::api::RuntimeDiagnostics { kageha_source: tenant.kageha_source.clone(), ..Default::default() }
    };
    let env_keys = if st.cfg.mode == crate::config::Mode::Local && tenant.id == db::DEFAULT_TENANT {
        crate::cli::detected_llm_env_keys()
    } else {
        Vec::new()
    };
    let pr = kageha_for(&tenant).evaluate_readiness(4, &rt.kageha_state, rt.kageha_error.clone()).await;
    json_res!({
        "runtime": {
            "state": pr.runtime_state, "reachable": pr.reachable, "source": tenant.kageha_source,
            "url": crate::config::redact_url_credentials(&tenant.kageha_url),
            "has_credentials": crate::config::url_has_credentials(&tenant.kageha_url),
            "error": pr.error,
        },
        "vault": { "state": pr.vault_state },
        "chat": {
            "state": pr.chat_state,
            "default_model": pr.default_model,
            "ready_count": pr.ready_count,
            "supported_reasoning_efforts": pr.supported_reasoning_efforts,
        },
        "diagnostics": {
            "kageha_bin_detected": rt.kageha_bin_detected, "browser_state": rt.browser_state,
            "mac_messages_state": rt.mac_messages_state, "mac_messages_error": rt.mac_messages_error,
            "detected_env_keys": env_keys, "channel_models": st.cfg.channel_models,
        },
        "next_action": pr.next_action,
    })
}

pub async fn send_message(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let reasoning_effort: Option<String> = match body.get("reasoning_effort") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else if matches!(trimmed, "low" | "medium" | "high" | "xhigh") {
                Some(trimmed.to_string())
            } else {
                return bad_req("reasoning_effort must be one of low, medium, high, or xhigh");
            }
        }
        Some(_) => return bad_req("reasoning_effort must be a string (low, medium, high, or xhigh)"),
    };
    let replay_message_id = trimmed_str(&body, "replay_message_id").map(str::to_string);
    let requested_thread_id = trimmed_str(&body, "thread_id").map(str::to_string);
    let (text, bound_thread, is_local_ctrl): (String, Option<(String, String)>, bool) = if let Some(ref replay_id) = replay_message_id {
        let origin = {
            let conn = lock_db!(st);
            match db::resolve_verified_replay_origin(&conn, &tenant.id, replay_id) {
                Ok(v) => v,
                Err(e) => return db_err(e),
            }
        };
        let Some((orig_tid, orig_sid, orig_text)) = origin else {
            return bad_req("Think harder is only available for completed replies to direct owner prompts");
        };
        if let Some(ref req_tid) = requested_thread_id {
            if req_tid != &orig_tid {
                return err_json(StatusCode::CONFLICT, "replay_message_id does not belong to the requested thread");
            }
        }
        if router::parse_control(&orig_text).is_some() {
            return bad_req("Cannot re-run a local control command with Think harder");
        }
        (orig_text, Some((orig_tid, orig_sid)), false)
    } else {
        let Some(text) = trimmed_str(&body, "text").map(str::to_string) else {
            return bad_req("text is required");
        };
        let parsed_ctrl = router::parse_control(&text);
        let is_local_ctrl = parsed_ctrl.is_some();
        let is_new_topic_ctrl = matches!(parsed_ctrl, Some(router::ControlCommand::NewTopic(_)));
        let bound_thread: Option<(String, String)> = if let Some(ref tid) = requested_thread_id {
            let conn = lock_db!(st);
            let thread = match db::get_thread(&conn, tid) {
                Ok(Some(t)) if t.tenant_id == tenant.id => t,
                Ok(_) => return err_json(StatusCode::NOT_FOUND, "Thread not found"),
                Err(e) => return db_err(e),
            };
            if thread.kageha_session_id.trim().is_empty() {
                return bad_req("Selected thread does not have an active Kageha session");
            }
            (!is_new_topic_ctrl).then_some((thread.id, thread.kageha_session_id))
        } else {
            None
        };
        (text, bound_thread, is_local_ctrl)
    };
    let client_send_id = trimmed_str(&body, "client_send_id").or_else(|| trimmed_str(&body, "idempotency_key")).map(str::to_string);
    // Check for an existing durable admission BEFORE repeating readiness preflight so retries remain idempotent.
    if body["async"] == true {
        if let Some(ref csid) = client_send_id {
            let existing = st.db.lock().ok().and_then(|conn| {
                db::find_inbound_by_event(&conn, &tenant.id, "desk", "", "owner", csid)
                    .ok()
                    .flatten()
            });
            if let Some(row) = existing {
                if let (Some((ref req_tid, _)), Some(ref existing_tid)) = (&bound_thread, &row.thread_id) {
                    if req_tid != existing_tid {
                        return err_json(StatusCode::CONFLICT, "client_send_id was already used for a different thread");
                    }
                }
                return json_status(StatusCode::ACCEPTED, json!({
                    "ok": true, "request_id": row.id, "thread_id": row.thread_id
                }));
            }
        }
    }
    if !is_local_ctrl {
        if tenant.kageha_url.trim().is_empty() {
            return json_status(StatusCode::SERVICE_UNAVAILABLE, json!({
                "ok": false, "code": "kageha_unconfigured",
                "error": "Kageha runtime isn't connected yet. Open Settings -> Runtime to install or connect Kageha."
            }));
        }
        if body["async"] == true {
            let pr = kageha_for(&tenant).evaluate_readiness(3, "unconfigured", None).await;
            match pr.next_action {
                "setup_runtime" | "check_runtime" => return json_status(StatusCode::SERVICE_UNAVAILABLE, json!({
                    "ok": false, "code": "kageha_unreachable",
                    "error": "Yori couldn't reach Kageha right now. Check Settings -> Runtime."
                })),
                "update_runtime_credentials" => return json_status(StatusCode::BAD_GATEWAY, json!({
                    "ok": false, "code": "kageha_auth_rejected",
                    "error": "Kageha rejected authentication. Update your runtime token in Settings -> Runtime."
                })),
                "unlock_vault" => return json_status(StatusCode::BAD_REQUEST, json!({
                    "ok": false, "code": "vault_locked",
                    "error": "Kageha's credential vault is locked. Unlock it to start chatting."
                })),
                "configure_model" => return json_status(StatusCode::BAD_REQUEST, json!({
                    "ok": false, "code": "no_ready_model",
                    "error": "No AI model is connected yet. Open Settings -> AI Models to connect one."
                })),
                "choose_model" => return json_status(StatusCode::BAD_REQUEST, json!({
                    "ok": false, "code": "no_default_model",
                    "error": "No valid default AI model is selected. Open Settings -> AI Models to pick a default model."
                })),
                _ => {}
            }
        }
    }
    let tid = tenant.id.clone();
    let msg = InboundMessage {
        tenant_id: tenant.id, channel_id: "desk".into(), peer_id: "owner".into(), text,
        external_msg_id: client_send_id,
        reply_to_external_id: body["reply_to"].as_str().map(str::to_string),
        media: body["media"].as_array().cloned().unwrap_or_default(),
        received_at: db::now_ms(), provider_account: String::new(), sender_id: Some("owner".into()),
        conversation_kind: "private".into(),
        reasoning_effort,
    };
    let binding = bound_thread.as_ref().map(|(t, s)| (t.as_str(), s.as_str()));
    let intake = {
        let conn = lock_db!(st);
        try_res!(super::record_inbound_with_thread(&conn, &msg, binding).map_err(IntoResponse::into_response))
    };
    if let db::IntakeOutcome::Duplicate(ref row) = intake {
        if let (Some((ref req_tid, _)), Some(ref existing_tid)) = (&bound_thread, &row.thread_id) {
            if req_tid != existing_tid {
                return err_json(StatusCode::CONFLICT, "client_send_id was already used for a different thread");
            }
        }
    }
    if body["async"] == true {
        let (request_id, resp_tid) = match intake {
            db::IntakeOutcome::Created(row) => {
                let (id, r_tid) = (row.id.clone(), row.thread_id.clone());
                super::spawn_durable_inbound(&st, row, msg, false);
                (id, r_tid)
            }
            db::IntakeOutcome::Duplicate(row) => (row.id, row.thread_id),
        };
        return json_status(StatusCode::ACCEPTED, json!({
            "ok": true, "request_id": request_id, "thread_id": resp_tid
        }));
    }
    let res = match intake {
        db::IntakeOutcome::Created(row) => {
            router::handle_durable_inbound(st.db.clone(), st.cfg.clone(), st.queues.clone(), row, msg).await
        }
        db::IntakeOutcome::Duplicate(row) => Ok(row.result_summary.unwrap_or_default()),
    };
    st.notify(tid, "update");
    match res {
        Ok(reply) => json_res!({ "ok": true, "reply": reply }),
        Err(e) => bad_gw(e),
    }
}

fn approval_conflict_response(msg: impl Into<String>) -> Response {
    json_status(StatusCode::CONFLICT, json!({
        "ok": false,
        "conflict": true,
        "code": "approval_conflict",
        "error": msg.into(),
    }))
}

pub async fn decide_approval(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    decide_approval_inner(st, headers, None, body).await
}

pub async fn decide_approval_by_id(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    decide_approval_inner(st, headers, Some(id), body).await
}

async fn decide_approval_inner(
    st: AppState,
    headers: HeaderMap,
    path_id: Option<String>,
    body: Value,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let body_id = body["approval_id"].as_str().unwrap_or("").trim();
    let approval_id = match path_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(pid) => {
            if !body_id.is_empty() && body_id != pid {
                return bad_req("approval_id in body does not match path id");
            }
            pid
        }
        None => body_id,
    };
    let decision = body["decision"].as_str().unwrap_or("");
    if approval_id.is_empty() || !matches!(decision, "approve" | "deny") {
        return bad_req("approval_id and decision (approve|deny) required");
    }
    let scope = body["scope"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("once");
    if !matches!(scope, "once" | "session" | "full") {
        return bad_req("scope must be once, session, or full");
    }
    let client_expected_rev = body.get("expected_revision")
        .and_then(|v| v.as_i64().or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok())));

    let row = {
        let conn = lock_db!(st);
        match db::get_pending_decision_by_id(&conn, &tenant.id, "approval", approval_id) {
            Ok(Some(r)) => r,
            Ok(None) => return approval_conflict_response("This approval is no longer pending."),
            Err(e) => return db_err(e),
        }
    };
    if row.status != "pending" {
        return approval_conflict_response(format!("This approval is already {}.", row.status));
    }
    if let Some(exp) = row.expires_at {
        let exp_ms = crate::proactive::normalize_epoch_ms(exp, None);
        if exp_ms > 0 && db::now_ms() >= exp_ms {
            if let Ok(conn) = st.db.lock() {
                let _ = db::resolve_pending_decision(&conn, &tenant.id, &row.kageha_session_id, "approval", approval_id, "expired");
            }
            st.notify(&tenant.id, "update");
            return approval_conflict_response("This approval has expired and was not executed.");
        }
    }
    let Some(expected_revision) = row.expected_revision else {
        router::mark_approval_stale_and_refresh(
            &st.db, &st.cfg, &st.queues, &tenant.id, &row.kageha_session_id, approval_id, None, row.request_id.as_deref(),
        );
        return approval_conflict_response("This approval predates revision checks and must be refreshed before deciding.");
    };
    if client_expected_rev.is_some_and(|rev| rev != expected_revision) {
        st.notify(&tenant.id, "update");
        return approval_conflict_response("Approval details changed since you loaded them. Review the latest version before deciding.");
    }
    let meta: Value = serde_json::from_str(&row.meta_json).unwrap_or(Value::Null);
    if decision == "approve" {
        if let Some(eligible) = meta.get("eligible_scopes").and_then(Value::as_array).filter(|a| !a.is_empty()) {
            let allowed = eligible.iter().any(|v| v.as_str().is_some_and(|s| s.trim() == scope));
            if !allowed {
                return bad_req(format!("Requested scope '{scope}' is not eligible for this approval"));
            }
        }
        if meta["restricted"].as_bool() == Some(true) && scope != "once" {
            return bad_req("Requested scope is not eligible for this restricted approval");
        }
    }
    let expected_input_digest = meta["input_digest"].as_str().filter(|s| !s.trim().is_empty());
    let submission = crate::kageha::ApprovalSubmission {
        approval_id,
        session_id: &row.kageha_session_id,
        approved: decision == "approve",
        expected_revision,
        scope,
        expected_input_digest,
    };
    match kageha_for(&tenant).submit_approval(&submission).await {
        Ok(crate::kageha::ApprovalOutcome::Decided { effective_scope, receipt: val }) => {
            let status = if decision == "approve" { "approved" } else { "denied" };
            resume_thread_after_decision(&st, tenant, Some(&row.thread_id), "approval", approval_id, status, None);
            let allowlisted = val["allowlisted"].as_bool().unwrap_or(false);
            let mut resp = json!({
                "ok": true,
                "approval_id": approval_id,
                "decision": decision,
                "scope": effective_scope,
                "allowlisted": allowlisted,
                "kageha": val,
                "result": val,
            });
            if effective_scope != scope {
                resp["requested_scope"] = json!(scope);
            }
            ok_json(resp)
        }
        Ok(crate::kageha::ApprovalOutcome::Conflict { message, .. }) => {
            router::mark_approval_stale_and_refresh(
                &st.db, &st.cfg, &st.queues, &tenant.id, &row.kageha_session_id, approval_id, Some(expected_revision), row.request_id.as_deref(),
            );
            approval_conflict_response(message)
        }
        Ok(crate::kageha::ApprovalOutcome::Rejected { message, .. }) => bad_req(message),
        Err(e) => bad_gw(e),
    }
}

pub async fn answer_question(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let (question_id, session_id) = (body["question_id"].as_str().unwrap_or("").trim(), body["session_id"].as_str().unwrap_or("").trim());
    let skip = body["skip"].as_bool().unwrap_or(false);
    let answer = body["answer"].as_str().map(str::trim);
    let structured = body.get("answers").filter(|v| v.is_object());
    if question_id.is_empty() || session_id.is_empty() || (!skip && answer.is_none_or(str::is_empty) && structured.is_none()) {
        return bad_req("question_id, session_id, and answer/answers (or skip=true) required");
    }
    match kageha_for(&tenant).answer_question_structured(session_id, question_id, answer, structured, skip).await {
        Ok(val) => {
            let summary = answer.filter(|s| !s.is_empty()).or_else(|| structured.map(|_| "(structured answer)"));
            resume_thread_after_decision(&st, tenant, body["thread_id"].as_str(), "question", question_id, "resolved", summary);
            json_res!({ "ok": true, "result": val })
        }
        Err(e) => bad_gw(e),
    }
}

pub async fn thread_control(State(st): State<AppState>, headers: HeaderMap, Path(id): Path<String>, Json(body): Json<Value>) -> Response {
    let (tenant, thread) = try_res!(with_authed_tenant_result(&st, &headers, |conn, tenant| match db::get_thread(conn, &id) {
        Ok(Some(t)) if t.tenant_id == tenant.id => Ok((tenant, t)),
        _ => Err(StatusCode::NOT_FOUND.into_response()),
    }));
    let action = body["action"].as_str().unwrap_or("");
    if !matches!(action, "stop" | "cancel" | "pause" | "resume") {
        return bad_req("action must be stop, cancel, pause, or resume");
    }
    let next_state = try_res!(router::control_thread(&st.db, &st.queues, &kageha_for(&tenant), &thread, action)
        .await.map_err(bad_gw));
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "state": next_state })
}

pub async fn get_profile(State(st): State<AppState>, headers: HeaderMap) -> Response {
    kageha_json(&st, &headers, StatusCode::BAD_GATEWAY, false, |k| async move { k.get_owner_profile().await }).await
}

pub async fn put_profile(State(st): State<AppState>, headers: HeaderMap, Json(mut body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let kageha = kageha_for(&tenant);
    let expected_rev = body.get("expected_revision").and_then(Value::as_i64);
    let current = kageha.get_owner_profile().await.ok();
    let current_rev = current.as_ref().and_then(|v| v.get("profile").unwrap_or(v).get("revision").and_then(Value::as_i64)).unwrap_or(0);
    if expected_rev.is_some_and(|exp| exp != current_rev) {
        return json_status(StatusCode::CONFLICT, json!({
            "error": "Your remembered facts were updated on another device. Reloading the latest version before saving.",
            "conflict": true,
            "current_revision": current_rev,
            "current_profile": current.as_ref().and_then(|v| v.get("profile")).cloned().unwrap_or(Value::Null),
        }));
    }
    if let Some(obj) = body.as_object_mut() { obj.insert("revision".into(), json!(current_rev + 1)); }
    if expected_rev.is_some() {
        let raw = serde_json::to_vec(&body).unwrap_or_default();
        if let Ok((st_code, ct, loc, bytes)) = kageha.proxy_raw(reqwest::Method::PUT, "owner-profile", None, raw, Some("application/json")).await {
            if st_code != 400 || !String::from_utf8_lossy(&bytes).contains("expected_revision") {
                if (200..300).contains(&st_code) { st.notify(&tenant.id, "update"); }
                return raw_proxy_response(st_code, ct, loc, bytes);
            }
        }
    }
    if let Some(obj) = body.as_object_mut() { obj.remove("expected_revision"); }
    match kageha.put_owner_profile(&body).await {
        Ok(v) => { st.notify(&tenant.id, "update"); ok_json(v) }
        Err(e) => bad_req(e),
    }
}

pub async fn delete_profile(State(st): State<AppState>, headers: HeaderMap) -> Response {
    kageha_delete(&st, &headers, |k| async move { k.delete_owner_profile().await }).await
}

pub async fn list_schedules(State(st): State<AppState>, headers: HeaderMap) -> Response {
    kageha_json(&st, &headers, StatusCode::BAD_GATEWAY, false, |k| async move { k.list_schedules().await }).await
}

pub async fn get_schedule(State(st): State<AppState>, headers: HeaderMap, Path(id): Path<String>) -> Response {
    kageha_status_json(&st, &headers, false, |k| async move { k.get_schedule_status(&id).await }).await
}

pub async fn create_schedule(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    kageha_status_json(&st, &headers, true, |k| async move { k.create_schedule_checked(&body).await }).await
}

pub async fn update_schedule(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let expected_revision = try_res!(parse_expected_revision(&body, None));
    let client_request_id = trimmed_str(&body, "client_request_id").map(str::to_string);
    let job = if let Some(j) = body.get("job").filter(|v| v.is_object()) {
        j.clone()
    } else if let Some(obj) = body.as_object() {
        let mut cleaned = obj.clone();
        cleaned.remove("expected_revision");
        cleaned.remove("client_request_id");
        cleaned.remove("op");
        cleaned.remove("id");
        Value::Object(cleaned)
    } else {
        return bad_req("Schedule update body must be a JSON object");
    };
    kageha_status_json(&st, &headers, true, |k| async move {
        k.update_schedule(&id, expected_revision, client_request_id.as_deref(), &job).await
    })
    .await
}

pub async fn pause_schedule(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    let parsed = try_res!(parse_optional_json_body(&body));
    let expected_revision = try_res!(parse_expected_revision(&parsed, None));
    let client_request_id = trimmed_str(&parsed, "client_request_id").map(str::to_string);
    kageha_status_json(&st, &headers, true, |k| async move {
        k.pause_schedule(&id, expected_revision, client_request_id.as_deref()).await
    })
    .await
}

pub async fn resume_schedule(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    let parsed = try_res!(parse_optional_json_body(&body));
    let expected_revision = try_res!(parse_expected_revision(&parsed, None));
    let client_request_id = trimmed_str(&parsed, "client_request_id").map(str::to_string);
    kageha_status_json(&st, &headers, true, |k| async move {
        k.resume_schedule(&id, expected_revision, client_request_id.as_deref()).await
    })
    .await
}

pub async fn run_schedule(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    let parsed = try_res!(parse_optional_json_body(&body));
    let expected_revision = try_res!(parse_expected_revision(&parsed, None));
    let client_request_id = trimmed_str(&parsed, "client_request_id").map(str::to_string);
    kageha_status_json(&st, &headers, true, |k| async move {
        k.run_existing_schedule(&id, expected_revision, client_request_id.as_deref()).await
    })
    .await
}

pub async fn delete_schedule(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let parsed = try_res!(parse_optional_json_body(&body));
    let expected_revision = try_res!(parse_expected_revision(&parsed, Some(&q)));
    let client_request_id = q
        .get("client_request_id")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| trimmed_str(&parsed, "client_request_id"))
        .map(str::to_string);
    let tenant = require_tenant!(st, headers);
    match kageha_for(&tenant)
        .delete_schedule_checked(&id, expected_revision, client_request_id.as_deref())
        .await
    {
        Ok((status, mut val)) => {
            if (200..300).contains(&status) {
                st.notify(&tenant.id, "update");
                if let Some(obj) = val.as_object_mut() {
                    obj.entry("deleted").or_insert(json!(true));
                } else {
                    val = json!({ "deleted": true });
                }
            }
            json_status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), val)
        }
        Err(e) => bad_gw(e),
    }
}

pub async fn channels_status(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let ((linq_cfg, pending_senders), (tg_cfg, mut tg_username), (wa_cfg, wa_allow_self), email_cfg, has_mac_bridge) = db_read_or(
        &st,
        ((st.cfg.linq.clone(), Vec::new()), (st.cfg.telegram.clone(), None), (st.cfg.whatsapp_qr.clone(), true), email::EmailConfig::default(), false),
        |conn| {
            let has_bridge = conn
                .query_row("SELECT bridge_token_hash IS NOT NULL FROM tenants WHERE id=?1", [&tenant.id], |r| r.get::<_, bool>(0))
                .unwrap_or(false)
                || db::list_verified_links(conn, &tenant.id).unwrap_or_default().iter().any(|l| l.channel_id == "mac_imessage" && l.status == "active");
            (
                db::resolve_linq_config(conn, &tenant.id, &st.cfg.linq),
                db::resolve_telegram_config(conn, &tenant.id, &st.cfg.telegram),
                db::resolve_whatsapp_qr_config(conn, &tenant.id, &st.cfg.whatsapp_qr),
                db::resolve_email_config(conn, &tenant.id),
                has_bridge,
            )
        },
    );
    resolve_tg_username(&st.http, &tg_cfg, &mut tg_username).await;
    let wa_probe = whatsapp_qr::probe_sidecar(&st.cfg.data_dir);
    let mut wa = whatsapp_qr::status(&st.http, &wa_cfg).await;
    if let Some(obj) = wa.as_object_mut() {
        obj.insert("configured".into(), json!(wa_cfg.enabled));
        obj.insert("sidecar_url".into(), json!(wa_cfg.sidecar_url));
        obj.insert("allow_self".into(), json!(wa_allow_self));
        obj.insert("managed_running".into(), json!(st.whatsapp.is_running().await));
        obj.insert("sidecar_available".into(), json!(wa_probe.is_ok()));
        if let Err(e) = wa_probe {
            obj.insert("sidecar_error".into(), json!(e));
        }
    }
    let (mac_fda_ok, mac_fda_error) = if st.cfg.mac_messages_local && cfg!(target_os = "macos") {
        match crate::channels::mac_messages::probe_chat_db_access() {
            Ok(()) => (Some(true), None),
            Err(e) => (Some(false), Some(e)),
        }
    } else {
        (None, None)
    };
    json_res!({
        "public_url": public_url,
        "public_url_is_https": public_url.starts_with("https://"),
        "channels": {
            "mac_imessage": {
                "configured": st.cfg.mac_messages_local || has_mac_bridge,
                "local_enabled": st.cfg.mac_messages_local,
                "supported_locally": cfg!(target_os = "macos"),
                "fda_ok": mac_fda_ok,
                "fda_error": mac_fda_error,
                "mode": if st.cfg.mac_messages_local { "local" } else { "bridge" },
            },
            "linq": with_field(linq_json(&linq_cfg, &pending_senders), "webhook_url", json!(format!("{public_url}/hooks/linq"))),
            "telegram": with_field(telegram_json(&tg_cfg, tg_username.as_deref()), "webhook_url", json!(format!("{public_url}/hooks/telegram"))),
            "email": with_field(email_json(&email_cfg), "webhook_url", json!(format!("{public_url}/hooks/email"))),
            "twilio_sms": { "configured": st.cfg.twilio.account_sid.is_some() && st.cfg.twilio.sms_from.is_some() },
            "twilio_whatsapp": { "configured": st.cfg.twilio.account_sid.is_some() && st.cfg.twilio.whatsapp_from.is_some() },
            "twilio_voice": {
                "configured": st.cfg.twilio.voice_configured(),
                "from": st.cfg.twilio.effective_voice_from().unwrap_or(""),
                "delegated_voice_ready": false,
            },
            "whatsapp_qr": wa,
        }
    })
}

fn save_channel_and_respond<R>(conn: &Connection, st: &AppState, tenant: &Tenant, ch: &str, saved: &Value, resolve: R) -> Response
where
    R: FnOnce(&Connection, &Tenant) -> Value,
{
    if let Err(e) = db::upsert_channel_config(conn, &tenant.id, ch, saved) { return db_err(e); }
    let out = resolve(conn, tenant);
    st.notify(&tenant.id, "update");
    ok_json(with_field(out, "ok", json!(true)))
}

fn update_channel_cfg<M, R>(st: &AppState, headers: &HeaderMap, ch: &str, mutate: M, resolve: R) -> Response
where
    M: FnOnce(&mut Value) -> Result<(), Response>,
    R: FnOnce(&Connection, &Tenant) -> Value,
{
    with_authed_tenant(st, headers, |conn, tenant| {
        let mut saved = load_channel_cfg(conn, &tenant.id, ch);
        if let Err(r) = mutate(&mut saved) { return r; }
        save_channel_and_respond(conn, st, tenant, ch, &saved, resolve)
    })
}

pub async fn update_whatsapp_channel(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    update_channel_cfg(
        &st,
        &headers,
        "whatsapp_qr",
        |saved| {
            copy_bool_fields(saved, &body, &["enabled", "allow_self"]);
            set_url_field(saved, &body, "sidecar_url")?;
            if let Some(sec) = trimmed_str(&body, "shared_secret") { saved["shared_secret"] = json!(sec); }
            Ok(())
        },
        |conn, tenant| {
            let (wa_cfg, allow_self) = db::resolve_whatsapp_qr_config(conn, &tenant.id, &st.cfg.whatsapp_qr);
            json!({ "enabled": wa_cfg.enabled, "sidecar_url": wa_cfg.sidecar_url, "allow_self": allow_self })
        },
    )
}

pub async fn start_whatsapp_sidecar(State(st): State<AppState>, headers: HeaderMap, body: Option<Json<Value>>) -> Response {
    let req_body = body.map(|b| b.0).unwrap_or_else(|| json!({}));
    let (tenant, saved, wa_cfg, allow_self) = try_res!(with_authed_tenant_result(&st, &headers, |conn, tenant| {
        if st.cfg.mode != crate::config::Mode::Local || tenant.id != db::DEFAULT_TENANT {
            return Err(err_json(StatusCode::FORBIDDEN, "Managed WhatsApp QR sidecar is only available in local single-owner mode."));
        }
        let mut saved = load_channel_cfg(conn, &tenant.id, "whatsapp_qr");
        saved["enabled"] = json!(true);
        if saved["sidecar_url"].as_str().is_none_or(str::is_empty) { saved["sidecar_url"] = json!("http://127.0.0.1:4143"); }
        if saved["shared_secret"].as_str().is_none_or(str::is_empty) { saved["shared_secret"] = json!(format!("wa_{}", auth::random_token(16))); }
        if let Some(v) = req_body["allow_self"].as_bool() { saved["allow_self"] = json!(v); } else if saved.get("allow_self").is_none() { saved["allow_self"] = json!(true); }
        let wa_cfg = crate::config::WhatsappQrConfig {
            enabled: true,
            sidecar_url: saved["sidecar_url"].as_str().unwrap_or("http://127.0.0.1:4143").trim_end_matches('/').to_string(),
            shared_secret: saved["shared_secret"].as_str().map(str::to_string),
        };
        let allow = saved["allow_self"].as_bool().unwrap_or(true);
        Ok((tenant, saved, wa_cfg, allow))
    }));
    let port = wa_cfg.sidecar_url.rsplit_once(':').and_then(|(_, p)| p.split('/').next()).and_then(|p| p.parse::<u16>().ok()).unwrap_or(4143);
    let restart = req_body["restart"].as_bool() == Some(true);
    let mut spawned = false;
    if restart { st.whatsapp.stop().await; }
    if restart || !whatsapp_qr::probe_running(&st.http, &wa_cfg).await {
        if let Err(e) = st.whatsapp.start(&st.cfg.data_dir, &st.cfg.bind, port, wa_cfg.shared_secret.as_deref(), allow_self).await {
            return bad_req(e);
        }
        spawned = true;
    }
    let mut status = json!({ "enabled": true, "connected": false, "error": "sidecar offline" });
    let mut reachable = false;
    for _ in 0..10 {
        status = whatsapp_qr::status(&st.http, &wa_cfg).await;
        if status.get("error").is_none() {
            reachable = true;
            if status["connected"] == true || status["qrDataUrl"].is_string() { break; }
        }
        if spawned && !st.whatsapp.is_running().await { break; }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    if !reachable {
        if spawned { st.whatsapp.stop().await; }
        return bad_req("WhatsApp sidecar started but did not answer /status; previous configuration was preserved.");
    }
    if let Ok(conn) = st.db.lock() {
        if let Err(e) = db::upsert_channel_config(&conn, &tenant.id, "whatsapp_qr", &saved) { return db_err(e); }
    }
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "whatsapp_qr": status })
}

pub async fn stop_whatsapp_sidecar(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    if st.cfg.mode != crate::config::Mode::Local || tenant.id != db::DEFAULT_TENANT {
        return err_json(StatusCode::FORBIDDEN, "Managed WhatsApp QR sidecar is only available in local single-owner mode.");
    }
    st.whatsapp.stop().await;
    if let Ok(conn) = st.db.lock() {
        let mut saved = load_channel_cfg(&conn, &tenant.id, "whatsapp_qr");
        saved["enabled"] = json!(false);
        let _ = db::upsert_channel_config(&conn, &tenant.id, "whatsapp_qr", &saved);
    }
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "stopped": true })
}

pub async fn update_email_channel(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    update_channel_cfg(
        &st,
        &headers,
        "email",
        |saved| {
            copy_bool_fields(saved, &body, &["enabled", "poll"]);
            if saved.get("enabled").is_none() { saved["enabled"] = json!(true); }
            if let Some(provider) = trimmed_str(&body, "provider") {
                if !matches!(provider, "agentmail" | "resend") { return Err(bad_req("provider must be agentmail or resend")); }
                saved["provider"] = json!(provider);
            }
            if let Some(addr) = body["agent_email"].as_str().map(str::trim) {
                if !addr.is_empty() && !addr.contains('@') { return Err(bad_req("agent_email must be a valid email address")); }
                saved["agent_email"] = json!(addr.to_ascii_lowercase());
            }
            if let Some(inbox) = body["inbox_id"].as_str().map(str::trim) { saved["inbox_id"] = json!(inbox); }
            if let Some(base) = trimmed_str(&body, "api_base") { saved["api_base"] = json!(base.trim_end_matches('/')); }
            apply_secret_fields(saved, &body, &[("api_key", "clear_api_key"), ("webhook_secret", "clear_webhook_secret")]);
            Ok(())
        },
        |conn, tenant| {
            let resolved = db::resolve_email_config(conn, &tenant.id);
            if !resolved.agent_email.is_empty() {
                let _ = conn.execute("UPDATE tenants SET assigned_email=?1 WHERE id=?2", params![resolved.agent_email, tenant.id]);
            }
            email_json(&resolved)
        },
    )
}

pub async fn update_telegram_channel(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let (tenant, mut saved) = try_res!(with_authed_tenant_result(&st, &headers, |conn, tenant| {
        let mut saved = load_channel_cfg(conn, &tenant.id, "telegram");
        apply_secret_fields(&mut saved, &body, &[("bot_token", "clear_bot_token"), ("webhook_secret", "clear_webhook_secret")]);
        if body["clear_bot_token"].as_bool() == Some(true) { if let Some(m) = saved.as_object_mut() { m.remove("bot_username"); } }
        copy_bool_fields(&mut saved, &body, &["poll"]);
        if saved.get("poll").is_none() { saved["poll"] = json!(true); }
        if let Some(chats_val) = body.get("allowed_chat_ids") { saved["allowed_chat_ids"] = json!(parse_string_list(chats_val)); }
        Ok((tenant, saved))
    }));
    let effective_tok = trimmed_str(&saved, "bot_token").map(str::to_string).or_else(|| st.cfg.telegram.bot_token.clone());
    if let Some(tok) = effective_tok.as_deref() {
        match telegram::get_me(&st.http, tok).await {
            Ok((bot_id, bot_username)) => {
                saved["bot_id"] = json!(bot_id);
                if let Some(u) = bot_username { saved["bot_username"] = json!(u); }
                if saved["poll"].as_bool().unwrap_or(true) { telegram::delete_webhook(&st.http, tok).await; }
            }
            Err(e) => return bad_req(e),
        }
    }
    let conn = lock_db!(st);
    save_channel_and_respond(&conn, &st, &tenant, "telegram", &saved, |c, t| {
        let (resolved, bot_username) = db::resolve_telegram_config(c, &t.id, &st.cfg.telegram);
        telegram_json(&resolved, bot_username.as_deref())
    })
}

pub async fn update_linq_channel(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    update_channel_cfg(
        &st,
        &headers,
        "linq",
        |saved| {
            apply_secret_fields(saved, &body, &[("api_token", "clear_api_token"), ("webhook_secret", "clear_webhook_secret")]);
            if let Some(from) = body["from_number"].as_str() { saved["from_number"] = json!(from.trim()); }
            set_url_field(saved, &body, "api_base")?;
            if let Some(senders_val) = body.get("allowed_senders") { saved["allowed_senders"] = json!(parse_string_list(senders_val)); }
            Ok(())
        },
        |conn, tenant| {
            let (resolved, pending) = db::resolve_linq_config(conn, &tenant.id, &st.cfg.linq);
            linq_json(&resolved, &pending)
        },
    )
}

pub async fn resolve_linq_pending(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let (sender, action) = (body["sender"].as_str().unwrap_or("").trim(), body["action"].as_str().unwrap_or(""));
    if sender.is_empty() || !matches!(action, "approve" | "dismiss") {
        return bad_req("sender and action (approve|dismiss) are required");
    }
    with_authed_tenant(&st, &headers, |conn, tenant| {
        match db::resolve_pending_linq_sender(conn, &tenant.id, &st.cfg.linq, sender, action == "approve") {
            Ok(allowed) => { st.notify(&tenant.id, "update"); json_res!({ "ok": true, "allowed_senders": allowed }) }
            Err(e) => db_err(e),
        }
    })
}

pub async fn tunnel_status(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let _ = require_tenant!(st, headers);
    ok_json(st.tunnel.status().await)
}

pub async fn tunnel_start(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    if st.cfg.mode != crate::config::Mode::Local {
        return err_json(StatusCode::FORBIDDEN, "Built-in local tunnels are only available in local mode.");
    }
    let res = match body["provider"].as_str().unwrap_or("cloudflared_quick") {
        "cloudflared_quick" => st.tunnel.start_cloudflared_quick(&st.cfg.bind).await,
        "cloudflared_token" => st.tunnel.start_cloudflared_token(body["token"].as_str().unwrap_or(""), body["public_url"].as_str().unwrap_or("")).await,
        "tailscale_funnel" => {
            let port = st.cfg.bind.rsplit_once(':').and_then(|(_, p)| p.parse::<u16>().ok()).unwrap_or(4141);
            st.tunnel.start_tailscale_funnel(port).await
        }
        _ => Err("Unsupported tunnel provider (use cloudflared_quick, cloudflared_token, or tailscale_funnel)".into()),
    };
    match res {
        Ok(url) => {
            if let Ok(conn) = st.db.lock() { let _ = db::set_tenant_public_url(&conn, &tenant.id, Some(&url)); }
            st.notify(&tenant.id, "update");
            json_res!({ "ok": true, "url": url, "tunnel": st.tunnel.status().await })
        }
        Err(e) => bad_req(e),
    }
}

pub async fn tunnel_stop(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    st.tunnel.stop().await;
    if let Ok(conn) = st.db.lock() { let _ = db::set_tenant_public_url(&conn, &tenant.id, None); }
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "tunnel": st.tunnel.status().await })
}

pub async fn update_tenant_settings(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let tz = body["timezone"].as_str().unwrap_or(&tenant.timezone);
        let qs = body["quiet_start"].as_u64().map(|v| v.min(23) as i64).unwrap_or(tenant.quiet_start as i64);
        let qe = body["quiet_end"].as_u64().map(|v| v.min(23) as i64).unwrap_or(tenant.quiet_end as i64);
        let digest_hour = if body.get("digest_hour").is_some() { body["digest_hour"].as_u64().map(|v| v.min(23) as i64) } else { tenant.digest_hour.map(|h| h as i64) };
        let next_public_url = match body.get("public_url") {
            Some(val) => match val.as_str().unwrap_or("").trim().trim_end_matches('/') {
                "" => None,
                raw => {
                    if let Err(r) = validate_http_url(raw, "public_url") { return r; }
                    Some(raw.to_string())
                }
            },
            None => tenant.public_url.clone(),
        };
        let next_autonomy = match body.get("autonomy") {
            Some(val) => {
                let raw = val.as_str().unwrap_or("").trim().to_ascii_lowercase();
                if !matches!(raw.as_str(), "full" | "auto_review" | "ask") { return bad_req("autonomy must be full, auto_review, or ask"); }
                raw
            }
            None => tenant.autonomy.clone(),
        };
        if let Err(e) = conn.execute(
            "UPDATE tenants SET timezone=?1, quiet_start=?2, quiet_end=?3, digest_hour=?4, public_url=?5, autonomy=?6 WHERE id=?7",
            params![tz, qs, qe, digest_hour, next_public_url, next_autonomy, tenant.id],
        ) {
            return db_err(e);
        }
        st.notify(&tenant.id, "update");
        if next_autonomy != tenant.autonomy && !tenant.kageha_url.is_empty() {
            let (k_url, k_tok, auto) = (tenant.kageha_url.clone(), tenant.kageha_token.clone(), next_autonomy.clone());
            tokio::spawn(async move {
                let _ = KagehaClient::new(&k_url, &k_tok).set_global_permissions(&auto).await;
            });
        }
        json_res!({
            "ok": true, "timezone": tz, "quiet_start": qs, "quiet_end": qe,
            "digest_hour": digest_hour, "autonomy": next_autonomy,
            "public_url": next_public_url.unwrap_or_else(|| st.cfg.public_url.clone()),
        })
    })
}

pub async fn update_kageha_connection(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    if st.cfg.mode == crate::config::Mode::Hub {
        let is_admin = st.cfg.admin_token.as_deref().is_some_and(|admin| bearer_token(&headers).is_some_and(|tok| auth::ct_eq(tok.as_bytes(), admin.as_bytes())));
        if !is_admin { return err_json(StatusCode::FORBIDDEN, "Only Hub administrators can change tenant Kageha URLs"); }
    }
    if body["reset_to_managed"] == true {
        let conn = lock_db!(st);
        if let Err(e) = conn.execute("UPDATE tenants SET kageha_source='managed' WHERE id=?1", [&tenant.id]) {
            return db_err(e);
        }
        drop(conn);
        if tenant.id == db::DEFAULT_TENANT {
            if let Ok(mut rt) = st.runtime.lock() { rt.kageha_source = "managed".into(); }
        }
        st.notify(&tenant.id, "update");
        return json_res!({ "ok": true, "kageha_source": "managed", "restart_note": "Restart Yori to auto-spawn your local kageha-loop." });
    }
    let persisted = st.db.lock().ok().and_then(|c| db::get_tenant(&c, &tenant.id).ok().flatten());
    let (prev_url, prev_tok, prev_src) = persisted
        .map(|t| (t.kageha_url, t.kageha_token, t.kageha_source))
        .unwrap_or_else(|| (tenant.kageha_url.clone(), tenant.kageha_token.clone(), tenant.kageha_source.clone()));
    let submitted_url = body.get("kageha_url").and_then(Value::as_str).map(|s| s.trim().trim_end_matches('/').to_string()).filter(|s| !s.is_empty());
    let url = match submitted_url {
        Some(u) => {
            if let Err(r) = validate_http_url(&u, "kageha_url") { return r; }
            if crate::config::url_has_credentials(&u) {
                return bad_req("Do not embed credentials in kageha_url; use kageha_token instead.");
            }
            u
        }
        None if !prev_url.trim().is_empty() => prev_url.clone(),
        None => return bad_req("kageha_url must be a valid http:// or https:// URL"),
    };
    let clear_token = body["clear_token"].as_bool().unwrap_or(false);
    let url_changed = url != prev_url;
    let token = match body.get("kageha_token").and_then(Value::as_str).map(str::trim) {
        Some(t) if !t.is_empty() => t.to_string(),
        _ if clear_token || url_changed => String::new(),
        _ => prev_tok.clone(),
    };
    let next_source = if prev_src == "managed" && !url_changed && token == prev_tok { "managed" } else { "configured" };
    let probe = KagehaClient::new(&url, &token).health_check().await;
    let (reachable, probe_error) = match probe {
        Ok(_) => (true, None),
        Err(e) => (false, Some(e)),
    };
    let conn = lock_db!(st);
    if let Err(e) = conn.execute(
        "UPDATE tenants SET kageha_url=?1, kageha_token=?2, kageha_source=?3 WHERE id=?4",
        params![url, token, next_source, tenant.id],
    ) {
        return db_err(e);
    }
    drop(conn);
    if tenant.id == db::DEFAULT_TENANT {
        if let Ok(mut rt) = st.runtime.lock() {
            rt.kageha_source = next_source.into();
            rt.kageha_state = if reachable { next_source.into() } else { "unreachable".into() };
            rt.kageha_error = probe_error.clone();
        }
    }
    st.notify(&tenant.id, "update");
    json_res!({
        "ok": true,
        "kageha_url": crate::config::redact_url_credentials(&url),
        "kageha_source": next_source,
        "kageha_reachable": reachable,
        "probe_error": probe_error,
    })
}

pub async fn get_allowance(State(st): State<AppState>, headers: HeaderMap) -> Response {
    kageha_json(&st, &headers, StatusCode::BAD_GATEWAY, false, |k| async move { k.allowance_status().await }).await
}

pub async fn set_allowance_consent(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let Some(consent) = body.get("personal_fallback_consent").and_then(Value::as_bool) else {
        return bad_req("personal_fallback_consent boolean is required");
    };
    kageha_json(&st, &headers, StatusCode::BAD_GATEWAY, true, |k| async move { k.set_allowance_consent(consent).await }).await
}

fn file_entry_json(token: &str, filename: &str, mime_type: &str, size_bytes: i64, expires_at: i64) -> Value {
    json!({
        "token": token, "url": format!("/api/desk/files/{token}"),
        "filename": filename, "mime_type": mime_type, "size_bytes": size_bytes, "expires_at": expires_at,
    })
}

pub async fn list_files(State(st): State<AppState>, headers: HeaderMap) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let files = query_json_rows(
            conn,
            "SELECT token, filename, mime_type, size_bytes, expires_at FROM media_blobs WHERE tenant_id=?1 ORDER BY expires_at DESC LIMIT 50",
            &tenant.id,
            |r| Ok(file_entry_json(&r.get::<_, String>(0)?, &r.get::<_, String>(1)?, &r.get::<_, String>(2)?, r.get(3)?, r.get(4)?)),
        );
        json_res!({ "files": files })
    })
}

pub async fn upload_file(State(st): State<AppState>, headers: HeaderMap, mut multipart: Multipart) -> Response {
    let tenant = require_tenant!(st, headers);
    let mut uploaded = Vec::new();
    let media_dir = st.cfg.media_dir();
    let _ = std::fs::create_dir_all(&media_dir);
    while let Ok(Some(field)) = multipart.next_field().await {
        let filtered: String = field.file_name().unwrap_or("upload.bin").chars().filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' ')).take(120).collect();
        let filename = match filtered.trim() { "" => "upload.bin".to_string(), s => s.to_string() };
        let mime_type = turn_runner::infer_mime_for_filename(&filename, field.content_type().unwrap_or("application/octet-stream"));
        let bytes = match field.bytes().await {
            Ok(b) if b.len() <= MAX_UPLOAD_BYTES => b,
            Ok(_) => return err_json(StatusCode::PAYLOAD_TOO_LARGE, "File exceeds 16 MB limit"),
            Err(e) => return bad_req(e.to_string()),
        };
        if bytes.is_empty() { continue; }
        let token = format!("fil_{}", auth::random_token(16));
        let disk_path = media_dir.join(&token);
        if let Err(e) = tokio::fs::write(&disk_path, &bytes).await { return db_err(e); }
        let (expires_at, size_bytes) = (db::now_ms() + MEDIA_TTL_MS, bytes.len() as i64);
        if let Ok(conn) = st.db.lock() {
            let _ = conn.execute(
                "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![token, tenant.id, filename, mime_type, disk_path.to_string_lossy().to_string(), size_bytes, expires_at],
            );
        }
        uploaded.push(file_entry_json(&token, &filename, &mime_type, size_bytes, expires_at));
    }
    if uploaded.is_empty() { return bad_req("No file uploaded"); }
    st.notify(&tenant.id, "update");
    json_res!({ "files": uploaded })
}

pub async fn download_file(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(token): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (filename, mime_type, path) = try_res!(with_authed_tenant_result(&st, &headers, |conn, tenant| {
        conn.query_row("SELECT filename, mime_type, path FROM media_blobs WHERE token=?1 AND tenant_id=?2", params![token, tenant.id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))
            .map_err(|_| StatusCode::NOT_FOUND.into_response())
    }));
    let Ok(bytes) = tokio::fs::read(&path).await else { return StatusCode::NOT_FOUND.into_response(); };
    let is_truthy = |k: &str| {
        q.get(k)
            .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
    };
    serve_blob_response_with_options(&filename, mime_type, bytes, None, is_truthy("inline"), is_truthy("preview"))
}

pub async fn delete_file(State(st): State<AppState>, headers: HeaderMap, Path(token): Path<String>) -> Response {
    let (tenant_id, path) = try_res!(with_authed_tenant_result(&st, &headers, |conn, tenant| {
        let p: String = conn.query_row("SELECT path FROM media_blobs WHERE token=?1 AND tenant_id=?2", params![token, tenant.id], |r| r.get(0)).map_err(|_| StatusCode::NOT_FOUND.into_response())?;
        let _ = conn.execute("DELETE FROM media_blobs WHERE token=?1 AND tenant_id=?2", params![token, tenant.id]);
        Ok((tenant.id, p))
    }));
    let _ = tokio::fs::remove_file(path).await;
    st.notify(&tenant_id, "update");
    json_res!({ "deleted": true })
}

pub async fn list_integrations(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let kageha = kageha_for(&tenant);
    let oauth_defaults_available: serde_json::Map<String, Value> = ["gmail", "google-calendar", "google-drive", "instagram", "meta", "shopify", "github", "linkedin", "twitter"]
        .into_iter().map(|k| (k.to_string(), json!(st.cfg.oauth_defaults.contains_key(k)))).collect();
    if tenant.kageha_url.trim().is_empty() || kageha.health_check_timeout(3).await.is_err() {
        let off = json!({ "connected": false, "available": false });
        let unconf = json!({ "configured": false });
        return json_res!({
            "kageha_reachable": false,
            "public_url": public_url,
            "integration_callback_base": tenant_integration_base(st.cfg.mode, &public_url, &tenant.id),
            "oauth_defaults_available": oauth_defaults_available,
            "providers": { "gmail": off, "google-calendar": off, "google-drive": off, "github": off, "linkedin": off, "twitter": off },
            "shopify": { "configured": false, "stores": [] }, "shopify_setup": unconf,
            "social": { "accounts": [] }, "instagram": unconf, "instagram_setup": unconf, "meta": unconf, "meta_setup": unconf,
            "email_commands": { "state": "unconfigured", "accounts": [] }, "mcp": { "servers": [] },
            "media_providers": {},
            "models": { "default": Value::Null, "credentials_locked": false, "ready": Value::Null, "channel_models": st.cfg.channel_models }
        });
    }
    let (gmail, cal, drive, github, linkedin, twitter, shopify, shopify_setup, social, instagram, instagram_setup, meta, meta_setup, email_commands, mcp, models, media_providers) = tokio::join!(
        kageha.integration_status("gmail"), kageha.integration_status("google-calendar"), kageha.integration_status("google-drive"),
        kageha.integration_status("github"), kageha.integration_status("linkedin"), kageha.integration_status("twitter"),
        kageha.integration_status("shopify"), kageha.get_json("/api/integrations/shopify/setup", 8), kageha.integration_status("social"),
        kageha.integration_status("instagram"), kageha.get_json("/api/integrations/instagram/setup", 8), kageha.integration_status("meta"),
        kageha.get_json("/api/integrations/meta/setup", 8), kageha.get_json("/api/email-commands", 8), kageha.list_mcp(),
        kageha.list_models(), kageha.media_providers(),
    );
    let summarize = |res: Result<Value, String>| res.unwrap_or_else(|_| json!({ "connected": false, "available": false }));
    let or_unconf = |res: Result<Value, String>| res.unwrap_or_else(|_| json!({ "configured": false }));
    let models_json = models.unwrap_or_else(|_| json!({ "all": [] }));
    let ready_models: Vec<Value> = models_json["all"].as_array().map(|arr| {
        arr.iter().filter(|m| m["ready"] == true).map(|m| json!({ "id": m["id"], "display_name": m["display_name"], "provider": m["provider"], "capabilities": m["capabilities"] })).collect()
    }).unwrap_or_default();
    json_res!({
        "kageha_reachable": true,
        "public_url": public_url,
        "integration_callback_base": tenant_integration_base(st.cfg.mode, &public_url, &tenant.id),
        "oauth_defaults_available": oauth_defaults_available,
        "providers": {
            "gmail": summarize(gmail), "google-calendar": summarize(cal), "google-drive": summarize(drive),
            "github": summarize(github), "linkedin": summarize(linkedin), "twitter": summarize(twitter),
        },
        "shopify": shopify.unwrap_or_else(|_| json!({ "configured": false, "stores": [] })),
        "shopify_setup": or_unconf(shopify_setup),
        "social": social.unwrap_or_else(|_| json!({ "accounts": [] })),
        "instagram": or_unconf(instagram), "instagram_setup": or_unconf(instagram_setup),
        "meta": or_unconf(meta), "meta_setup": or_unconf(meta_setup),
        "email_commands": email_commands.unwrap_or_else(|_| json!({ "state": "unconfigured", "accounts": [] })),
        "mcp": mcp.unwrap_or_else(|_| json!({ "servers": [] })),
        "media_providers": media_providers.unwrap_or_else(|_| json!({})),
        "models": {
            "default": models_json["default"],
            "credentials_locked": models_json["credentials_locked"].as_bool().unwrap_or(false),
            "ready": ready_models,
            "channel_models": st.cfg.channel_models,
        }
    })
}

pub async fn apply_oauth_defaults(State(st): State<AppState>, headers: HeaderMap, Path(provider): Path<String>) -> Response {
    let tenant = require_tenant!(st, headers);
    let Some(def) = st.cfg.oauth_defaults.get(&provider) else {
        return err_json(StatusCode::NOT_FOUND, format!("No workspace OAuth defaults configured for {provider}"));
    };
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let redirect_uri = format!("{}/{provider}/callback", tenant_integration_base(st.cfg.mode, &public_url, &tenant.id));
    let kageha = kageha_for(&tenant);
    let mut payload = json!({ "client_id": def.client_id, "client_secret": def.client_secret, "redirect_uri": redirect_uri });
    match provider.as_str() {
        "shopify" => { payload["api_version"] = json!("2026-07"); payload["mode"] = json!("oauth"); payload["scopes"] = json!(["read_products", "read_inventory", "read_orders"]); }
        "instagram" => { payload["api_version"] = json!("v25.0"); payload["features"] = json!(["read", "publish", "comments", "messages", "insights"]); payload["webhook_verify_token"] = json!(def.webhook_verify_token.clone().unwrap_or_default()); }
        "meta" => { payload["config_id"] = json!(def.config_id.clone().unwrap_or_default()); payload["api_version"] = json!("v25.0"); payload["webhook_verify_token"] = json!(def.webhook_verify_token.clone().unwrap_or_default()); }
        "twitter" => if let Ok(existing) = kageha.get_json("/api/integrations/twitter/setup", 8).await {
            if let Some(rev) = existing["revision"].as_u64() { payload["expected_revision"] = json!(rev); }
        },
        _ => {}
    }
    let res = kageha.proxy_raw(reqwest::Method::PUT, &format!("integrations/{provider}/setup"), None, serde_json::to_vec(&payload).unwrap_or_default(), Some("application/json")).await;
    forward_kageha_res(&st, Some(&tenant.id), 300, res)
}

fn has_unsafe_path_chars(clean: &str) -> bool {
    clean.is_empty() || clean.contains(['\\', '%', '?', '#']) || clean.chars().any(char::is_control) || clean.split('/').any(|seg| seg == "." || seg == "..")
}

pub const KAGEHA_PROXY_EXACT: &[&str] = &[
    "meta", "email-commands", "permissions", "extensions/skills",
    "work-inbox", "eval/summary", "eval/insights",
];
pub const KAGEHA_PROXY_PREFIXES: &[&str] = &[
    "mcp", "models", "provider-setup", "integrations", "grants",
    "responsibilities", "monitoring", "continuity", "allowance", "voice", "media-providers",
    "activity",
];

pub fn allowed_kageha_proxy_path(subpath: &str) -> bool {
    let clean = subpath.trim_start_matches('/');
    if has_unsafe_path_chars(clean) { return false; }
    // Existing continuity routes include memory and the consolidate action.
    KAGEHA_PROXY_EXACT.contains(&clean)
        || KAGEHA_PROXY_PREFIXES.iter().any(|p| clean == *p || clean.strip_prefix(p).is_some_and(|r| r.starts_with('/')))
}

pub fn tenant_integration_base(mode: crate::config::Mode, public_url: &str, tenant_id: &str) -> String {
    let base = public_url.trim_end_matches('/');
    if mode == crate::config::Mode::Hub && tenant_id != db::DEFAULT_TENANT { format!("{base}/t/{tenant_id}/api/integrations") } else { format!("{base}/api/integrations") }
}

pub fn allowed_public_integration_path(method: &Method, subpath: &str) -> bool {
    let clean = subpath.trim_start_matches('/');
    if has_unsafe_path_chars(clean) { return false; }
    let Some((provider, rest)) = clean.split_once('/') else { return false; };
    matches!(
        (method, provider, rest),
        (&Method::GET | &Method::HEAD, "gmail" | "google-calendar" | "google-drive" | "github" | "linkedin" | "twitter" | "instagram" | "meta" | "shopify", "callback")
            | (&Method::GET, "instagram" | "meta", "webhook" | "deletion-status")
            | (&Method::POST, "instagram" | "meta", "webhook" | "deauthorize" | "delete-data")
            | (&Method::POST, "shopify", "webhook")
    )
}

pub async fn public_integration_proxy(State(st): State<AppState>, headers: HeaderMap, method: Method, uri: Uri, Path(subpath): Path<String>, body: Bytes) -> Response {
    let tenant_id = uri.query().and_then(|q| q.split('&').filter_map(|p| p.split_once('=')).find(|(k, _)| *k == "tenant").map(|(_, v)| v.to_string())).filter(|s| !s.is_empty()).unwrap_or_else(|| db::DEFAULT_TENANT.to_string());
    forward_public_integration(st, headers, method, uri, tenant_id, subpath, body).await
}

pub async fn public_tenant_integration_proxy(State(st): State<AppState>, headers: HeaderMap, method: Method, uri: Uri, Path((tenant_id, subpath)): Path<(String, String)>, body: Bytes) -> Response {
    forward_public_integration(st, headers, method, uri, tenant_id, subpath, body).await
}

async fn forward_public_integration(st: AppState, headers: HeaderMap, method: Method, uri: Uri, tenant_id: String, subpath: String, body: Bytes) -> Response {
    if !allowed_public_integration_path(&method, &subpath) { return err_json(StatusCode::FORBIDDEN, "Public integration path is not allowlisted"); }
    let tenant = {
        let conn = lock_db!(st);
        match db::get_tenant(&conn, &tenant_id) { Ok(Some(t)) => t, _ => return StatusCode::NOT_FOUND.into_response() }
    };
    let ct = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok());
    let forwarded_headers: Vec<(String, String)> = ["x-hub-signature-256", "x-shopify-hmac-sha256", "x-shopify-topic", "x-shopify-shop-domain", "x-shopify-api-version", "x-shopify-webhook-id"]
        .into_iter().filter_map(|name| headers.get(name).and_then(|v| v.to_str().ok()).map(|v| (name.into(), v.into()))).collect();
    let res = kageha_for(&tenant).proxy_raw_with_headers(method, &format!("integrations/{}", subpath.trim_start_matches('/')), uri.query(), body.to_vec(), ct, &forwarded_headers).await;
    forward_kageha_res(&st, Some(&tenant.id), 400, res)
}

fn is_mcp_authorize_subpath(clean_sub: &str) -> bool {
    let mut parts = clean_sub.trim_end_matches('/').split('/');
    matches!(
        (parts.next(), parts.next(), parts.next(), parts.next()),
        (Some("mcp"), Some(name), Some("authorize"), None) if !name.is_empty()
    )
}

pub async fn proxy_kageha(State(st): State<AppState>, headers: HeaderMap, method: Method, uri: Uri, Path(subpath): Path<String>, body: Bytes) -> Response {
    let tenant = require_tenant!(st, headers);
    if !allowed_kageha_proxy_path(&subpath) { return err_json(StatusCode::FORBIDDEN, "Kageha proxy path is not allowlisted"); }
    // Owners may read allowance/voice status via Desk proxy, but mutations must go through
    // Hub administration (allowance) or Yori's gated voice handlers (outbound gate & verified takeover).
    let clean_sub = subpath.trim_start_matches('/');
    if (clean_sub == "allowance" || clean_sub.starts_with("allowance/")) && method != Method::GET {
        return err_json(StatusCode::FORBIDDEN, "Managed allowance mutations are restricted to Hub administration");
    }
    if (clean_sub == "voice" || clean_sub.starts_with("voice/")) && method != Method::GET {
        return err_json(StatusCode::FORBIDDEN, "Voice call mutations must go through Yori's gated /api/desk/voice/* endpoints");
    }
    if (clean_sub == "activity" || clean_sub.starts_with("activity/")) && method != Method::GET {
        return err_json(StatusCode::FORBIDDEN, "Activity ledger is read-only");
    }
    let mut ct = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_string);
    let mut forward_body = body.to_vec();
    if st.cfg.mode == crate::config::Mode::Hub && method == Method::POST && is_mcp_authorize_subpath(clean_sub) {
        let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
        if public_url.starts_with("https://") {
            let parsed_obj = if forward_body.iter().all(u8::is_ascii_whitespace) {
                Some(json!({}))
            } else {
                serde_json::from_slice::<Value>(&forward_body).ok().filter(Value::is_object)
            };
            if let Some(mut val) = parsed_obj {
                let has_callback = trimmed_str(&val, "callback_url").is_some();
                if !has_callback {
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert(
                            "callback_url".into(),
                            json!(format!(
                                "{}/t/{}/api/mcp/oauth/callback",
                                public_url.trim_end_matches('/'),
                                tenant.slug
                            )),
                        );
                    }
                    if let Ok(encoded) = serde_json::to_vec(&val) {
                        forward_body = encoded;
                        ct = Some("application/json".into());
                    }
                }
            }
        }
    }
    let res = kageha_for(&tenant).proxy_raw(method, &subpath, uri.query(), forward_body, ct.as_deref()).await;
    forward_kageha_res(&st, None, 0, res)
}

pub async fn test_channel(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let (channel, target) = (body["channel"].as_str().unwrap_or(""), body["to"].as_str().unwrap_or("").trim());
    let ping = "Yori test ping — your channel is connected and working.";
    let mut delivery_status = "accepted";
    let mut delivery_message = format!("Test ping accepted by {channel}.");
    let res: Result<Option<String>, String> = match channel {
        "telegram" => {
            let tg_cfg = db_read_or(&st, st.cfg.telegram.clone(), |c| db::resolve_telegram_config(c, &tenant.id, &st.cfg.telegram).0);
            let chat = if !target.is_empty() { target.to_string() } else { tg_cfg.allowed_chat_ids.first().cloned().unwrap_or_default() };
            if chat.is_empty() { Err("Specify a Telegram chat ID or configure Allowed Chat IDs".into()) } else { telegram::send(&st.http, &tg_cfg, &chat, ping, &[], None).await.map_err(|e| e.into_message()) }
        }
        "linq" if target.is_empty() => Err("Specify a phone number or Linq chat_id in `to`".into()),
        "linq" => {
            let cfg = db_read_or(&st, st.cfg.linq.clone(), |c| db::resolve_linq_config(c, &tenant.id, &st.cfg.linq).0);
            linq::send(&st.http, &cfg, target, ping, &[]).await.map_err(|e| e.into_message())
        }
        "twilio_sms" | "twilio_whatsapp" if target.is_empty() => Err(if channel == "twilio_sms" { "Specify a destination phone number in `to`" } else { "Specify a destination WhatsApp number in `to`" }.into()),
        "twilio_sms" | "twilio_whatsapp" => twilio::send(&st.http, &st.cfg.twilio, channel == "twilio_whatsapp", target, ping, &[]).await.map_err(|e| e.into_message()),
        "whatsapp_qr" if target.is_empty() => Err("Specify a WhatsApp phone/JID in `to`".into()),
        "whatsapp_qr" => {
            let cfg = db_read_or(&st, st.cfg.whatsapp_qr.clone(), |c| db::resolve_whatsapp_qr_config(c, &tenant.id, &st.cfg.whatsapp_qr).0);
            whatsapp_qr::send(&st.http, &cfg, target, ping, &[]).await.map_err(|e| e.into_message())
        }
        "email" if target.is_empty() || !target.contains('@') => Err("Specify a destination email address in `to`".into()),
        "email" => {
            let cfg = db_read_or(&st, email::EmailConfig::default(), |c| db::resolve_email_config(c, &tenant.id));
            email::send(&st.http, &cfg, target, "Yori Email Test", None, ping, &[]).await.map_err(|e| e.into_message())
        }
        "mac_imessage" => {
            let handle = if !target.is_empty() { target.to_string() } else { st.cfg.mac_allowed_handle.clone().unwrap_or_default() };
            if handle.is_empty() {
                Err("Specify an iMessage handle in `to` or set YORI_MAC_ALLOWED_HANDLE".into())
            } else if st.cfg.mac_messages_local {
                mac_messages::send_local_applescript(&handle, ping, &[]).await.map(|()| None)
            } else {
                delivery_status = "queued";
                delivery_message = "Test ping queued in outbox for `yori mac-bridge` delivery (not yet delivered).".to_string();
                let conn = lock_db!(st);
                outbound_gate::enqueue_gated(
                    &conn,
                    &OutboundRequest {
                        tenant: &tenant, channel_id: "mac_imessage", peer_id: &handle, thread_id: None,
                        category: MessageCategory::Reply, dedupe_key: None, body: ping, media: &[],
                        source_due_at: None, proactive_cap_per_hour: st.cfg.proactive_cap_per_hour,
                    },
                    db::now_ms(),
                ).map(|_| None).map_err(|e| e.to_string())
            }
        }
        _ => Err("Unsupported channel (use telegram, linq, twilio_sms, twilio_whatsapp, whatsapp_qr, or mac_imessage)".into()),
    };
    match res {
        Ok(receipt) => json_res!({ "ok": true, "channel": channel, "status": delivery_status, "receipt": receipt, "message": delivery_message }),
        Err(e) => bad_req(e),
    }
}

pub async fn list_channel_links(State(st): State<AppState>, headers: HeaderMap) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        json_res!({
            "ok": true,
            "links": db::list_verified_links(conn, &tenant.id).unwrap_or_default(),
            "preferred_link_id": db::get_preferred_link_id(conn, &tenant.id).ok().flatten(),
        })
    })
}

pub async fn issue_channel_link_challenge(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let channel_id = body["channel_id"].as_str().unwrap_or("").trim();
    let provider_account = body["provider_account"].as_str().unwrap_or("").trim();
    let peer_id = body["peer_id"].as_str().unwrap_or("").trim();
    let conversation_kind = body["conversation_kind"].as_str().unwrap_or("private").trim();
    let ttl_ms = body["ttl_ms"].as_i64().unwrap_or(auth::LINK_CHALLENGE_TTL_MS);
    let (issued, tg_cfg, mut tg_username) = try_res!(with_authed_tenant_result(&st, &headers, |conn, tenant| {
        let res = auth::issue_channel_link_challenge(conn, &st.cfg.auth_secret, &tenant.id, channel_id, provider_account, peer_id, conversation_kind, "owner", ttl_ms);
        let (tc, tu) = if channel_id == "telegram" { db::resolve_telegram_config(conn, &tenant.id, &st.cfg.telegram) } else { (st.cfg.telegram.clone(), None) };
        Ok((res, tc, tu))
    }));
    if channel_id == "telegram" { resolve_tg_username(&st.http, &tg_cfg, &mut tg_username).await; }
    match issued {
        Ok((code, expires_at)) => {
            let deep_link = (channel_id == "telegram").then(|| tg_username.as_deref().map(|u| format!("https://t.me/{u}?start=verify_{code}"))).flatten();
            json_res!({
                "ok": true, "code": code, "expires_at": expires_at, "deep_link": deep_link,
                "instruction": format!("Send `verify {code}` from your private {channel_id} chat to complete linking."),
            })
        }
        Err(e) => bad_req(e),
    }
}

pub async fn revoke_channel_link(State(st): State<AppState>, headers: HeaderMap, Path(link_id): Path<String>) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let existing = db::get_verified_link_by_id(conn, &tenant.id, &link_id).ok().flatten();
        match auth::revoke_channel_link(conn, &tenant.id, &link_id) {
            Ok(true) => {
                if let Some(link) = existing {
                    web_push::cleanup_kv_for_revoked_link(conn, &tenant.id, &link.channel_id, &link.peer_id);
                }
                st.notify(&tenant.id, "update");
                json_res!({ "ok": true, "revoked": true, "id": link_id })
            }
            Ok(false) => err_json(StatusCode::NOT_FOUND, "Channel link not found"),
            Err(e) => err_json(StatusCode::INTERNAL_SERVER_ERROR, e),
        }
    })
}

pub async fn test_verified_link(State(st): State<AppState>, headers: HeaderMap, Path(link_id): Path<String>) -> Response {
    let now = db::now_ms();
    let (tenant_id, outbox_row) = try_res!(with_authed_tenant_result(&st, &headers, |conn, tenant| {
        let link = match db::get_verified_link_by_id(conn, &tenant.id, &link_id) {
            Ok(Some(l)) if l.status == "active" && l.expires_at.is_none_or(|e| e > now) => l,
            Ok(_) => return Err(err_json(StatusCode::NOT_FOUND, "Active verified channel link not found")),
            Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        };
        let dedupe = format!("test-ping:{}:{}:{}", tenant.id, link.id, now);
        let row = match outbound_gate::enqueue_gated_with_meta(
            conn,
            &OutboundRequest {
                tenant: &tenant, channel_id: &link.channel_id, peer_id: &link.peer_id, thread_id: None,
                category: MessageCategory::Reply, dedupe_key: Some(&dedupe),
                body: "Yori test ping: your verified channel is connected and receiving updates.", media: &[],
                source_due_at: None, proactive_cap_per_hour: st.cfg.proactive_cap_per_hour,
            },
            &outbound_gate::DeliveryMeta {
                result_ref: Some(&dedupe),
                destination_link_id: Some(&link.id), provider_account: &link.provider_account,
                ..Default::default()
            },
            now,
        ) {
            Ok(Some(r)) => r,
            Ok(None) => return Err(err_json(StatusCode::CONFLICT, "Duplicate test ping")),
            Err(e) => return Err(db_err(e)),
        };
        // Mark `sending` before synchronous receipt-backed dispatch so outbox dispatcher doesn't race.
        let _ = conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', attempts=attempts+1 WHERE id=?1", [&row.id]);
        Ok((tenant.id, row))
    }));
    let _outcome = crate::channels::dispatch_claimed_row(&st.http, &st.db, &st.cfg, &outbox_row).await;
    let final_row = db_read_or(&st, None, |conn| {
        conn.query_row(&format!("SELECT {} FROM outbox WHERE id=?1", db::OUTBOX_SELECT_COLS), [&outbox_row.id], db::map_outbox).ok()
    });
    st.notify(&tenant_id, "update");
    match final_row {
        Some(row) => json_res!({
            "ok": matches!(row.delivery_state.as_str(), "accepted" | "delivered"),
            "outbox_id": row.id, "channel_id": row.channel_id, "peer_id": row.peer_id,
            "delivery_state": row.delivery_state, "provider_receipt": row.provider_receipt, "suppression_reason": row.suppression_reason,
        }),
        None => err_json(StatusCode::INTERNAL_SERVER_ERROR, "Could not verify delivery receipt"),
    }
}

pub(crate) fn carrier_public_url(st: &AppState, tenant: &db::Tenant) -> String {
    if st.cfg.mode == crate::config::Mode::Hub { st.cfg.public_url.trim_end_matches('/').to_string() } else { db::effective_public_url(tenant, &st.cfg.public_url) }
}

pub async fn start_delegated_voice_call(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let now = db::now_ms();
    let (tenant, gate) = try_res!(with_authed_tenant_result(&st, &headers, |conn, tenant| {
        let g = outbound_gate::authorize_proactive_voice_call(conn, &tenant, st.cfg.proactive_cap_per_hour, now).map_err(db_err)?;
        Ok((tenant, g))
    }));
    match gate {
        outbound_gate::GateDecision::Allow => {}
        outbound_gate::GateDecision::Defer { next_attempt_at, reason } => {
            return json_status(StatusCode::TOO_MANY_REQUESTS, json!({ "ok": false, "deferred": true, "reason": reason, "next_attempt_at": next_attempt_at }));
        }
        outbound_gate::GateDecision::Suppress { reason } => {
            return json_status(StatusCode::FORBIDDEN, json!({ "ok": false, "suppressed": true, "reason": reason }));
        }
    }
    let should_dial = match body.get("dial").and_then(Value::as_bool) {
        Some(true) if !st.cfg.twilio.voice_configured() => return bad_req("Twilio Voice is not configured (set TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, and TWILIO_VOICE_FROM or TWILIO_SMS_FROM)"),
        Some(v) => v,
        None => st.cfg.twilio.voice_configured(),
    };
    let mut sanitized = json!({ "destination": body["destination"], "purpose": body["purpose"] });
    for f in ["counterparty", "assistant_disclosure", "permitted_disclosures", "spending_ceiling_cents", "currency", "callback_instructions", "task_id", "session_id"] {
        if let Some(v) = body.get(f) { sanitized[f] = v.clone(); }
    }
    let kageha = kageha_for(&tenant);
    let (status, ct, bytes) = match kageha_proxy_json(&kageha, reqwest::Method::POST, "voice/calls", &sanitized).await {
        Ok(res) => res,
        Err(e) => return bad_gw(e),
    };
    if !(200..300).contains(&status) || !should_dial {
        return raw_proxy_response(status, ct, None, bytes);
    }
    let mut created: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    let (call_id, destination) = (created["call"]["id"].as_str().unwrap_or("").to_string(), created["call"]["destination"].as_str().unwrap_or("").to_string());
    if call_id.is_empty() || destination.is_empty() { return ok_json(created); }
    let public_url = carrier_public_url(&st, &tenant);
    let twiml_url = format!("{public_url}/hooks/twilio/voice/delegated/{call_id}?tenant={}", tenant.id);
    let status_url = format!("{public_url}/hooks/twilio/voice/status/{call_id}?tenant={}", tenant.id);
    match twilio::place_call(&st.http, &st.cfg.twilio, &destination, &twiml_url, &status_url).await {
        Ok(call_sid) => {
            if let Ok((200..=299, _, ev_bytes)) = post_voice_event(&kageha, &call_id, &json!({ "event_id": format!("dial:{call_sid}"), "kind": "dialed", "carrier_leg_id": call_sid })).await {
                if let Ok(ev_json) = serde_json::from_slice::<Value>(&ev_bytes) {
                    if ev_json.get("call").is_some() { created["call"] = ev_json["call"].clone(); }
                }
            }
            created["dialed"] = json!(true);
            created["carrier_call_sid"] = json!(call_sid);
            st.notify(&tenant.id, "update");
            ok_json(created)
        }
        Err(err) => {
            let _ = post_voice_event(&kageha, &call_id, &json!({ "event_id": format!("dial-fail:{call_id}"), "kind": "terminated", "error": err })).await;
            json_status(StatusCode::BAD_GATEWAY, json!({ "ok": false, "dialed": false, "call_id": call_id, "error": err }))
        }
    }
}

/// Initiates an owner takeover bridge on an active delegated Twilio call.
/// Strips caller-supplied verification flags, requires an active unexpired verified phone link
/// (matching `peer_id` only), and never claims `owner_leg_verified: true` from a TwiML submission alone.
pub async fn takeover_voice_call(State(st): State<AppState>, headers: HeaderMap, Path(call_id): Path<String>, Json(mut body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let kageha = kageha_for(&tenant);
    // Callers can never forge carrier-verified owner leg state.
    if let Some(map) = body.as_object_mut() { map.insert("owner_leg_verified".into(), json!(false)); }
    let (mut transfer_error, mut transfer_initiated) = (None, false);
    if let Some(owner_phone) = trimmed_str(&body, "owner_phone").map(str::to_string) {
        let now = db::now_ms();
        let links = {
            let conn = lock_db!(st);
            match db::list_verified_links(&conn, &tenant.id) {
                Ok(l) => l,
                Err(_) => return err_json(StatusCode::INTERNAL_SERVER_ERROR, "Could not verify owner phone links"),
            }
        };
        let norm = |s: &str| s.chars().filter(char::is_ascii_digit).collect::<String>();
        let want = norm(&owner_phone);
        let verified_link = (!want.is_empty()).then(|| {
            links.into_iter().find(|l| {
                l.status == "active" && l.revoked_at.is_none() && l.expires_at.is_none_or(|exp| exp > now)
                    && matches!(l.channel_id.as_str(), "linq" | "twilio_sms" | "twilio_whatsapp" | "mac_imessage" | "whatsapp_qr")
                    && norm(&l.peer_id) == want
            })
        }).flatten();
        let Some(verified_link) = verified_link else {
            return err_json(StatusCode::FORBIDDEN, "owner_phone must match an active, unexpired verified phone channel before bridging a live call");
        };
        let canonical_owner_phone = verified_link.peer_id;
        if st.cfg.twilio.voice_configured() {
            let Some(sid) = fetch_voice_carrier_sid(&kageha, &call_id).await else {
                return json_status(StatusCode::BAD_GATEWAY, json!({
                    "ok": false, "transfer_initiated": false, "takeover_completed": false,
                    "error": "Could not resolve active carrier call leg for transfer; call state is uncertain."
                }));
            };
            match kageha_proxy_json(&kageha, reqwest::Method::POST, &format!("voice/calls/{call_id}/transfer-pending"), &json!({"owner_phone": canonical_owner_phone})).await {
                Ok((200..=299, _, _)) => {}
                Ok((code, ct, bytes)) => return raw_proxy_response(code, ct, None, bytes),
                Err(e) => return bad_gw(e),
            }
            crate::api::voice_ws::clear_active_stream(&tenant.id, &call_id);
            let public_url = carrier_public_url(&st, &tenant);
            let attempt_id = crate::api::voice_ws::register_bridge_attempt(&tenant.id, &call_id, &sid, &canonical_owner_phone);
            let base = format!("{public_url}/hooks/twilio/voice/owner-leg/{call_id}?tenant={}&attempt={attempt_id}", tenant.id);
            let twiml = twilio::voice_twiml_bridge(&canonical_owner_phone, &format!("{base}&phase=dial"), &format!("{base}&phase=number"));
            match twilio::update_call_twiml(&st.http, &st.cfg.twilio, &sid, &twiml).await {
                Ok(()) => transfer_initiated = true,
                Err(e) => transfer_error = Some(e),
            }
        }
    }
    // Keep takeover pending until carrier join confirmation arrives; never post `owner_leg_verified: false`.
    if transfer_initiated && transfer_error.is_none() {
        st.notify(&tenant.id, "update");
        return json_status(StatusCode::ACCEPTED, json!({
            "ok": true, "transfer_initiated": true, "carrier_join_verified": false, "takeover_completed": false, "status": "transfer_initiated"
        }));
    }
    match kageha_proxy_json(&kageha, reqwest::Method::POST, &format!("voice/calls/{call_id}/takeover"), &body).await {
        Ok((status, _, bytes)) => {
            let mut val: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
            val["transfer_initiated"] = json!(transfer_initiated);
            val["carrier_join_verified"] = json!(false);
            if let Some(err) = transfer_error { val["transfer_error"] = json!(err); }
            st.notify(&tenant.id, "update");
            json_status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), val)
        }
        Err(e) => bad_gw(e),
    }
}

/// Terminates an active delegated voice call at Twilio (when configured) and records termination in Kageha.
/// Never discards missing carrier leg lookups or carrier termination errors silently.
pub async fn hangup_voice_call(State(st): State<AppState>, headers: HeaderMap, Path(call_id): Path<String>) -> Response {
    let tenant = require_tenant!(st, headers);
    let kageha = kageha_for(&tenant);
    crate::api::voice_ws::close_active_stream(&tenant.id, &call_id);
    if st.cfg.twilio.voice_configured() {
        let Some(sid) = fetch_voice_carrier_sid(&kageha, &call_id).await else {
            return json_status(StatusCode::BAD_GATEWAY, json!({
                "ok": false, "terminated": false, "error": "Could not resolve carrier call leg; termination status is uncertain."
            }));
        };
        if let Err(err) = twilio::terminate_call(&st.http, &st.cfg.twilio, &sid).await {
            return json_status(StatusCode::BAD_GATEWAY, json!({ "ok": false, "terminated": false, "carrier_error": err }));
        }
    }
    let res = kageha.proxy_raw(
        reqwest::Method::POST,
        &format!("voice/calls/{call_id}/event"),
        None,
        serde_json::to_vec(&json!({ "event_id": format!("hangup:{call_id}:{}", db::now_ms()), "kind": "terminated" })).unwrap_or_default(),
        Some("application/json"),
    ).await;
    forward_kageha_res(&st, Some(&tenant.id), u16::MAX, res)
}

async fn proxy_voice_post(st: &AppState, headers: &HeaderMap, subpath: &str, payload: &Value) -> Response {
    let tenant = try_res!(authed_tenant(st, headers));
    let res = kageha_for(&tenant).proxy_raw(reqwest::Method::POST, subpath, None, serde_json::to_vec(payload).unwrap_or_default(), Some("application/json")).await;
    forward_kageha_res(st, Some(&tenant.id), u16::MAX, res)
}

pub async fn decide_voice_offer(State(st): State<AppState>, headers: HeaderMap, Path((call_id, offer_id)): Path<(String, String)>, Json(body): Json<Value>) -> Response {
    let Some(approved) = body.get("approved").and_then(Value::as_bool) else { return bad_req("approved boolean is required"); };
    let Some(terms) = trimmed_str(&body, "terms_digest") else { return bad_req("terms_digest is required to confirm exact offer terms"); };
    proxy_voice_post(&st, &headers, &format!("voice/calls/{call_id}/offer/{offer_id}/decide"), &json!({"approved": approved, "terms_digest": terms})).await
}

pub async fn return_voice_control(State(st): State<AppState>, headers: HeaderMap, Path(call_id): Path<String>) -> Response {
    proxy_voice_post(&st, &headers, &format!("voice/calls/{call_id}/return-control"), &json!({})).await
}

pub async fn usage_report(State(st): State<AppState>, headers: HeaderMap, Query(q): Query<HashMap<String, String>>) -> Response {
    let tenant = require_tenant!(st, headers);
    let window = q.get("window").map(String::as_str).unwrap_or("all");
    let limit = q.get("limit").and_then(|v| v.parse().ok()).unwrap_or(50);
    let synced = if q.get("sync").is_some_and(|v| matches!(v.as_str(), "1" | "true")) {
        turn_runner::sync_usage_from_kageha(&st.db, &tenant, limit).await
    } else {
        0
    };
    let since = match window {
        "today" | "24h" => Some(db::now_ms() - 86_400_000),
        "7d" => Some(db::now_ms() - 7 * 86_400_000),
        "30d" => Some(db::now_ms() - 30 * 86_400_000),
        _ => None,
    };
    let conn = lock_db!(st);
    match db::query_usage_report(&conn, &tenant.id, window, since, limit) {
        Ok(r) => ok_json(with_field(r, "synced", json!(synced))),
        Err(e) => db_err(e),
    }
}

pub async fn update_owner_preferences(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let preferred_link_id = trimmed_str(&body, "preferred_link_id");
        match db::set_preferred_link(conn, &tenant.id, preferred_link_id) {
            Ok(()) => { st.notify(&tenant.id, "update"); json_res!({ "ok": true, "preferred_link_id": preferred_link_id }) }
            Err(_) => bad_req("preferred_link_id must reference an active verified channel link"),
        }
    })
}

fn filter_mcp_oauth_query(q: &HashMap<String, String>) -> Option<String> {
    let mut url = reqwest::Url::parse("http://localhost/callback").ok()?;
    let mut added = false;
    {
        let mut pairs = url.query_pairs_mut();
        for key in ["state", "code", "iss", "error", "error_description"] {
            if let Some(val) = q.get(key) {
                pairs.append_pair(key, val);
                added = true;
            }
        }
    }
    added.then(|| url.query().unwrap_or("").to_string())
}

fn safe_oauth_callback_response(status: StatusCode, content_type: &str, body: Vec<u8>) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(axum::body::Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn forward_mcp_oauth_callback(
    st: AppState,
    tenant_key: String,
    q: HashMap<String, String>,
) -> Response {
    let tenant = {
        let conn = lock_db!(st);
        let resolved_id: Option<String> = conn
            .query_row(
                "SELECT id FROM tenants WHERE id=?1 OR slug=?1 LIMIT 1",
                [&tenant_key],
                |r| r.get(0),
            )
            .ok();
        match resolved_id.and_then(|id| db::get_tenant(&conn, &id).ok().flatten()) {
            Some(t) => t,
            None => {
                return safe_oauth_callback_response(
                    StatusCode::NOT_FOUND,
                    "text/plain; charset=utf-8",
                    b"Workspace not found.".to_vec(),
                );
            }
        }
    };
    if tenant.status != "active" {
        return safe_oauth_callback_response(
            StatusCode::FORBIDDEN,
            "text/plain; charset=utf-8",
            b"Workspace is inactive.".to_vec(),
        );
    }
    let (kageha_url, kageha_token, _) = db::effective_kageha(&st.cfg, &tenant);
    if kageha_url.trim().is_empty() {
        return safe_oauth_callback_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "text/plain; charset=utf-8",
            b"Assistant runtime is not configured.".to_vec(),
        );
    }
    let filtered_query = filter_mcp_oauth_query(&q);
    match KagehaClient::new(kageha_url, kageha_token)
        .proxy_raw(
            reqwest::Method::GET,
            "mcp/oauth/callback",
            filtered_query.as_deref(),
            Vec::new(),
            None,
        )
        .await
    {
        Ok((status, ct, _, bytes)) => {
            if (200..300).contains(&status) {
                st.notify(&tenant.id, "update");
            }
            let safe_ct = match ct.as_deref().map(|s| s.split(';').next().unwrap_or("").trim().to_ascii_lowercase()) {
                Some(ref s) if s == "text/html" => "text/html; charset=utf-8",
                _ => "text/plain; charset=utf-8",
            };
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            safe_oauth_callback_response(code, safe_ct, bytes)
        }
        Err(_) => safe_oauth_callback_response(
            StatusCode::BAD_GATEWAY,
            "text/plain; charset=utf-8",
            b"Could not reach assistant runtime to complete OAuth callback.".to_vec(),
        ),
    }
}

pub async fn public_mcp_oauth_callback(
    State(st): State<AppState>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let tenant_key = q
        .get("tenant")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(db::DEFAULT_TENANT)
        .to_string();
    forward_mcp_oauth_callback(st, tenant_key, q).await
}

pub async fn public_tenant_mcp_oauth_callback(
    State(st): State<AppState>,
    Path(tenant_key): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    forward_mcp_oauth_callback(st, tenant_key, q).await
}

fn compose_shared_text(title: &str, text: &str, url: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    let title = title.trim();
    let text = text.trim();
    let url = url.trim();
    if !title.is_empty() && title != text && title != url {
        parts.push(title);
    }
    if !text.is_empty() {
        parts.push(text);
    }
    if !url.is_empty() && !text.contains(url) {
        parts.push(url);
    }
    parts.join("\n")
}

async fn cleanup_staged_blobs(st: &AppState, tenant_id: &str, staged: &[(String, std::path::PathBuf)]) {
    if staged.is_empty() {
        return;
    }
    if let Ok(conn) = st.db.lock() {
        for (token, _) in staged {
            let _ = conn.execute(
                "DELETE FROM media_blobs WHERE token=?1 AND tenant_id=?2",
                params![token, tenant_id],
            );
        }
    }
    for (_, path) in staged {
        let _ = tokio::fs::remove_file(path).await;
    }
}

pub async fn share_target(
    State(st): State<AppState>,
    headers: HeaderMap,
    req: axum::extract::Request,
) -> Response {
    let Ok(tenant) = authed_tenant(&st, &headers) else {
        return (
            StatusCode::SEE_OTHER,
            [(header::LOCATION, "/desk/"), (header::CACHE_CONTROL, "no-store")],
        )
            .into_response();
    };
    let mut multipart = match Multipart::from_request(req, &st).await {
        Ok(mp) => mp,
        Err(e) => return bad_req(format!("Invalid share payload: {e}")),
    };

    let mut title = String::new();
    let mut text = String::new();
    let mut url = String::new();
    let mut files: Vec<Value> = Vec::new();
    let mut staged_cleanup: Vec<(String, std::path::PathBuf)> = Vec::new();
    let media_dir = st.cfg.media_dir();
    let _ = std::fs::create_dir_all(&media_dir);

    loop {
        let field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(_) => {
                cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
                return bad_req("Shared upload failed or exceeded size limit");
            }
        };
        let field_name = field.name().unwrap_or("").to_string();
        let raw_filename = field.file_name().map(str::to_string);
        let is_file = raw_filename.is_some() || matches!(field_name.as_str(), "files" | "file");
        if is_file {
            if files.len() >= MAX_SHARE_FILES {
                cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
                return bad_req("At most 4 files may be shared at once");
            }
            let filtered: String = raw_filename
                .as_deref()
                .unwrap_or("shared.bin")
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' '))
                .take(120)
                .collect();
            let filename = match filtered.trim() {
                "" => "shared.bin".to_string(),
                s => s.to_string(),
            };
            let raw_ct = field.content_type().unwrap_or("application/octet-stream").to_string();
            let inferred = turn_runner::infer_mime_for_filename(&filename, &raw_ct);
            let mime_type = turn_runner::sanitize_mime_type(&inferred);
            let bytes = match field.bytes().await {
                Ok(b) if b.len() <= MAX_UPLOAD_BYTES => b,
                Ok(_) => {
                    cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
                    return err_json(StatusCode::PAYLOAD_TOO_LARGE, "Shared file exceeds 16 MB limit");
                }
                Err(e) => {
                    cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
                    return bad_req(e.to_string());
                }
            };
            if bytes.is_empty() {
                continue;
            }
            let token = format!("fil_{}", auth::random_token(16));
            let disk_path = media_dir.join(&token);
            if let Err(e) = tokio::fs::write(&disk_path, &bytes).await {
                let _ = tokio::fs::remove_file(&disk_path).await;
                cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
                return db_err(e);
            }
            let (expires_at, size_bytes) = (db::now_ms() + MEDIA_TTL_MS, bytes.len() as i64);
            let insert_res = st.db.lock().map_err(|_| "Database lock failed".to_string()).and_then(|conn| {
                conn.execute(
                    "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        token,
                        tenant.id,
                        filename,
                        mime_type,
                        disk_path.to_string_lossy().to_string(),
                        size_bytes,
                        expires_at
                    ],
                )
                .map_err(|e| e.to_string())
            });
            if let Err(e) = insert_res {
                let _ = tokio::fs::remove_file(&disk_path).await;
                cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
                return db_err(e);
            }
            staged_cleanup.push((token.clone(), disk_path));
            files.push(file_entry_json(&token, &filename, &mime_type, size_bytes, expires_at));
        } else if matches!(field_name.as_str(), "title" | "text" | "url") {
            let bytes = match field.bytes().await {
                Ok(b) if b.len() <= MAX_SHARE_TEXT_BYTES => b,
                Ok(_) => {
                    cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
                    return err_json(StatusCode::PAYLOAD_TOO_LARGE, "Shared text field is too large");
                }
                Err(e) => {
                    cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
                    return bad_req(e.to_string());
                }
            };
            let val = String::from_utf8_lossy(&bytes).trim().to_string();
            match field_name.as_str() {
                "title" => title = val,
                "text" => text = val,
                "url" => url = val,
                _ => {}
            }
        }
    }

    let combined_text = compose_shared_text(&title, &text, &url);
    let draft_id = auth::random_token(16);
    let now = db::now_ms();
    let expires_at = now + SHARE_DRAFT_TTL_MS;
    let draft_json = json!({
        "text": combined_text,
        "files": files,
        "expires_at": expires_at,
    })
    .to_string();
    let kv_key = format!("share_draft:{}:{draft_id}", tenant.id);
    let save_err = match st.db.lock() {
        Ok(conn) => {
            let _ = conn.execute(
                "DELETE FROM kv_state WHERE ns=?1 AND expires_at > 0 AND expires_at <= ?2",
                params![SHARE_DRAFT_KV_NS, now],
            );
            conn.execute(
                "INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 0, ?5, ?6)
                 ON CONFLICT(tenant_id, ns, k) DO UPDATE SET val_text=excluded.val_text, expires_at=excluded.expires_at, updated_at=excluded.updated_at",
                params![tenant.id, SHARE_DRAFT_KV_NS, kv_key, draft_json, expires_at, now],
            )
            .err()
            .map(|e| e.to_string())
        }
        Err(_) => Some("Database lock failed".to_string()),
    };
    if let Some(e) = save_err {
        cleanup_staged_blobs(&st, &tenant.id, &staged_cleanup).await;
        return db_err(e);
    }
    let location = format!("/desk/#desk?share_draft={draft_id}");
    (
        StatusCode::SEE_OTHER,
        [(header::LOCATION, location), (header::CACHE_CONTROL, "no-store".to_string())],
    )
        .into_response()
}

pub async fn get_share_draft(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
) -> Response {
    use rusqlite::OptionalExtension;
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let now = db::now_ms();
        if let Err(e) = conn.execute(
            "DELETE FROM kv_state WHERE ns=?1 AND expires_at > 0 AND expires_at <= ?2",
            params![SHARE_DRAFT_KV_NS, now],
        ) {
            return db_err(e);
        }
        let kv_key = format!("share_draft:{}:{draft_id}", tenant.id);
        let found: Option<(String, i64)> = match conn
            .query_row(
                "DELETE FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3 RETURNING val_text, expires_at",
                params![tenant.id, SHARE_DRAFT_KV_NS, kv_key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
        {
            Ok(row) => row,
            Err(e) => return db_err(e),
        };
        let Some((raw, expires_at)) = found else {
            return err_json(StatusCode::NOT_FOUND, "Share draft not found or already consumed");
        };
        if expires_at > 0 && now > expires_at {
            return err_json(StatusCode::NOT_FOUND, "Share draft expired");
        }
        let parsed: Value = serde_json::from_str(&raw).unwrap_or_else(|_| json!({}));
        let payload = json!({
            "text": parsed["text"].as_str().unwrap_or(""),
            "files": parsed["files"].as_array().cloned().unwrap_or_default(),
        });
        (StatusCode::OK, [(header::CACHE_CONTROL, "no-store")], Json(payload)).into_response()
    })
}

pub async fn push_vapid_key(State(st): State<AppState>, headers: HeaderMap) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let vapid = match web_push::ensure_tenant_vapid_keypair(conn, &tenant.id) {
            Ok(v) => v,
            Err(e) => return db_err(e),
        };
        let subscriptions = match web_push::list_subscriptions(conn, &tenant.id) {
            Ok(s) => s,
            Err(e) => return db_err(e),
        };
        json_res!({
            "public_key": vapid.public_key,
            "subscriptions": subscriptions,
        })
    })
}

pub async fn push_subscribe(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let Some(endpoint) = trimmed_str(&body, "endpoint") else {
        return bad_req("endpoint is required");
    };
    let Some(p256dh) = body["keys"]["p256dh"].as_str().map(str::trim).filter(|s| !s.is_empty()) else {
        return bad_req("keys.p256dh is required");
    };
    let Some(auth_key) = body["keys"]["auth"].as_str().map(str::trim).filter(|s| !s.is_empty()) else {
        return bad_req("keys.auth is required");
    };
    let label = trimmed_str(&body, "label");

    if let Err(e) = web_push::validate_endpoint(endpoint).await {
        return bad_req(e);
    }
    if let Err(e) = web_push::validate_subscription_keys(p256dh, auth_key) {
        return bad_req(e);
    }

    let stored = {
        let conn = lock_db!(st);
        if let Err(e) = web_push::ensure_tenant_vapid_keypair(&conn, &tenant.id) {
            return db_err(e);
        }
        match web_push::save_subscription(&conn, &tenant.id, endpoint, p256dh, auth_key, label) {
            Ok(s) => s,
            Err(e) if e.contains("another tenant") => return err_json(StatusCode::CONFLICT, e),
            Err(e) => return bad_req(e),
        }
    };
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "id": stored.id })
}

pub async fn push_unsubscribe(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let parsed = try_res!(parse_optional_json_body(&body));
    let target = q
        .get("id")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| trimmed_str(&parsed, "id").map(str::to_string))
        .or_else(|| trimmed_str(&parsed, "endpoint").map(web_push::subscription_id));
    with_authed_tenant(&st, &headers, |conn, tenant| {
        match web_push::revoke_subscription(conn, &tenant.id, target.as_deref()) {
            Ok(count) => {
                st.notify(&tenant.id, "update");
                json_res!({ "ok": true, "revoked": count })
            }
            Err(e) => db_err(e),
        }
    })
}

pub async fn push_unsubscribe_by_id(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    with_authed_tenant(&st, &headers, |conn, tenant| {
        match web_push::revoke_subscription(conn, &tenant.id, Some(&id)) {
            Ok(count) => {
                st.notify(&tenant.id, "update");
                json_res!({ "ok": true, "id": id, "revoked": count })
            }
            Err(e) => db_err(e),
        }
    })
}

pub async fn push_test(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let parsed = try_res!(parse_optional_json_body(&body));
    let requested_id = trimmed_str(&parsed, "subscription_id")
        .or_else(|| trimmed_str(&parsed, "id"))
        .map(str::to_string);
    with_authed_tenant(&st, &headers, |conn, tenant| {
        let link = match web_push::find_active_subscription_link(conn, &tenant.id, requested_id.as_deref()) {
            Ok(Some(l)) => l,
            Ok(None) => {
                return if requested_id.is_some() {
                    err_json(StatusCode::NOT_FOUND, "Browser push subscription not found")
                } else {
                    bad_req("No active browser push subscription found")
                };
            }
            Err(e) => return db_err(e),
        };
        if requested_id.is_some() {
            match web_push::load_subscription(conn, &tenant.id, &link.peer_id) {
                Ok(Some(_)) => {}
                Ok(None) => return err_json(StatusCode::NOT_FOUND, "Browser push subscription not found"),
                Err(e) => return db_err(e),
            }
        }
        let now = db::now_ms();
        let dedupe = format!("push-test:{}:{}:{}", tenant.id, link.peer_id, now);
        match outbound_gate::enqueue_gated_with_meta(
            conn,
            &OutboundRequest {
                tenant,
                channel_id: "web_push",
                peer_id: &link.peer_id,
                thread_id: None,
                category: MessageCategory::Event,
                dedupe_key: Some(&dedupe),
                body: "Yori test notification — browser push is connected.",
                media: &[],
                source_due_at: Some(now),
                proactive_cap_per_hour: st.cfg.proactive_cap_per_hour,
            },
            &outbound_gate::DeliveryMeta {
                result_ref: Some(&dedupe),
                notification_created_at: Some(now),
                destination_link_id: Some(&link.id),
                provider_account: &link.provider_account,
                ..Default::default()
            },
            now,
        ) {
            Ok(Some(row)) => {
                st.notify(&tenant.id, "update");
                json_res!({
                    "ok": true,
                    "subscription_id": link.peer_id,
                    "delivery_state": row.delivery_state,
                    "outbox_id": row.id,
                    "suppression_reason": row.suppression_reason,
                })
            }
            Ok(None) => err_json(StatusCode::CONFLICT, "Duplicate test push notification"),
            Err(e) => db_err(e),
        }
    })
}
