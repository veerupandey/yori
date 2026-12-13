use crate::api::{bearer_token, err_json, extract_session, serve_blob_response, AppState};
use crate::auth;
use crate::channels::{email, linq, mac_messages, telegram, twilio, whatsapp_qr, InboundMessage};
use crate::db::{self, Tenant};
use crate::kageha::KagehaClient;
use crate::outbound_gate::{self, MessageCategory, OutboundRequest};
use crate::{proactive, router, turn_runner};
use axum::body::Bytes;
use axum::extract::{Multipart, Path, Query, State};
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

const MAX_UPLOAD_BYTES: usize = 16 * 1024 * 1024;
const MEDIA_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

struct SseStream(tokio::sync::mpsc::Receiver<Result<Event, Infallible>>);

impl futures_core::Stream for SseStream {
    type Item = Result<Event, Infallible>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

macro_rules! require_tenant {
    ($st:expr, $headers:expr) => {
        match tenant_for(&$st, &$headers) {
            Ok(t) => t,
            Err(r) => return r,
        }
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
    ($($t:tt)+) => {
        Json(json!($($t)+)).into_response()
    };
}

fn ok_json(v: Value) -> Response {
    Json(v).into_response()
}

fn bad_req(msg: impl Into<String>) -> Response {
    err_json(StatusCode::BAD_REQUEST, msg)
}

fn bad_gw(msg: impl Into<String>) -> Response {
    err_json(StatusCode::BAD_GATEWAY, msg)
}

fn db_err(e: impl std::fmt::Display) -> Response {
    err_json(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

fn kageha_for(t: &Tenant) -> KagehaClient {
    KagehaClient::new(&t.kageha_url, &t.kageha_token)
}

fn json_or_err(res: Result<Value, String>, err_status: StatusCode) -> Response {
    match res {
        Ok(v) => ok_json(v),
        Err(e) => err_json(err_status, e),
    }
}

fn trimmed_str<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v[key].as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn validate_http_url(s: &str, field: &str) -> Result<(), Response> {
    if s.starts_with("http://") || s.starts_with("https://") {
        Ok(())
    } else {
        Err(bad_req(format!("{field} must start with http:// or https://")))
    }
}

fn with_field(mut v: Value, k: &str, val: Value) -> Value {
    if let Some(m) = v.as_object_mut() {
        m.insert(k.into(), val);
    }
    v
}

fn tenant_for(st: &AppState, headers: &HeaderMap) -> Result<Tenant, Response> {
    let sess = extract_session(st, headers).map_err(IntoResponse::into_response)?;
    let conn = st.db.lock().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    db::get_tenant(&conn, &sess.tenant_id)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?
        .ok_or_else(|| StatusCode::NOT_FOUND.into_response())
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
        .filter(|v| v.is_object())
        .unwrap_or_else(|| json!({}))
}

fn apply_secret_fields(saved: &mut Value, body: &Value, pairs: &[(&str, &str)]) {
    for &(field, clear_key) in pairs {
        if let Some(val) = trimmed_str(body, field) {
            saved[field] = json!(val);
        }
        if body[clear_key].as_bool() == Some(true) {
            if let Some(m) = saved.as_object_mut() {
                m.remove(field);
            }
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
            if let Ok((_, Some(u))) = telegram::get_me(http, tok).await {
                *username = Some(u);
            }
        }
    }
}

fn linq_json(cfg: &crate::config::LinqConfig, pending: &[db::PendingSender]) -> Value {
    json!({
        "configured": cfg.api_token.is_some(),
        "has_api_token": cfg.api_token.is_some(),
        "has_webhook_secret": cfg.webhook_secret.is_some(),
        "from_number": cfg.from_number.as_deref().unwrap_or(""),
        "allowed_senders": cfg.allowed_senders,
        "pending_senders": pending,
    })
}

fn telegram_json(cfg: &crate::config::TelegramConfig, bot_username: Option<&str>) -> Value {
    json!({
        "configured": cfg.bot_token.is_some(),
        "has_bot_token": cfg.bot_token.is_some(),
        "has_webhook_secret": cfg.webhook_secret.is_some(),
        "bot_username": bot_username.unwrap_or(""),
        "polling": cfg.poll,
        "allowed_chat_ids": cfg.allowed_chat_ids,
    })
}

fn email_json(cfg: &email::EmailConfig) -> Value {
    json!({
        "configured": cfg.enabled && !cfg.agent_email.is_empty(),
        "enabled": cfg.enabled,
        "provider": cfg.provider,
        "agent_email": cfg.agent_email,
        "inbox_id": cfg.inbox_id.as_deref().unwrap_or(""),
        "polling": cfg.poll,
        "has_api_key": cfg.api_key.is_some(),
        "has_webhook_secret": cfg.webhook_secret.is_some(),
    })
}

fn raw_proxy_response(
    status: u16,
    content_type: Option<String>,
    location: Option<String>,
    bytes: Vec<u8>,
) -> Response {
    let mut b = Response::builder().status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY));
    if let Some(c) = content_type {
        b = b.header(header::CONTENT_TYPE, c);
    }
    if let Some(loc) = location {
        b = b.header(header::LOCATION, loc);
    }
    b.body(axum::body::Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn kageha_proxy_json(
    kageha: &KagehaClient,
    method: reqwest::Method,
    path: &str,
    body: &Value,
) -> Result<(u16, Option<String>, Vec<u8>), String> {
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

pub(crate) async fn post_voice_event(
    kageha: &KagehaClient,
    call_id: &str,
    body: &Value,
) -> Result<(u16, Option<String>, Vec<u8>), String> {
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
    let wake = thread_id.and_then(|tid| {
        let conn = st.db.lock().ok()?;
        let t = db::get_thread(&conn, tid).ok()??;
        if t.tenant_id != tenant.id {
            return None;
        }
        let now = db::now_ms();
        let _ = db::resolve_pending_decision(&conn, &tenant.id, &t.kageha_session_id, kind, decision_id, status);
        let req_id = db::wake_waiting_inbound_request(&conn, &tenant.id, tid, kind, Some(decision_id), now)
            .ok()
            .flatten();
        let has_durable = db::thread_has_inbound_requests(&conn, &tenant.id, tid).unwrap_or(true);
        if req_id.is_some() || !has_durable {
            let _ = db::update_thread_state(&conn, tid, "working", None, t.last_turn_id.as_deref());
        }
        let _ = db::touch_thread_owner(&conn, &tenant.id, tid, now);
        if let Some(ans) = record_answer.filter(|s| !s.is_empty()) {
            let _ = db::record_message(&conn, &tenant.id, tid, "desk", None, "in", ans, &[], None);
        }
        Some((t, req_id, has_durable))
    });
    st.notify(&tenant.id, "update");
    if let Some((t, req_id, has_durable)) = wake {
        let (db_c, cfg_c, q_c, ev_c) = (st.db.clone(), st.cfg.clone(), st.queues.clone(), st.events.clone());
        let tid_owner = tenant.id.clone();
        if let Some(rid) = req_id {
            // Wake the single authoritative leased recovery path for this specific request.
            tokio::spawn(async move {
                let _ = turn_runner::reconcile_request_by_id_with_queues(&db_c, &cfg_c, &q_c, &rid).await;
                let _ = ev_c.send(crate::api::DeskEvent { tenant_id: tid_owner, kind: "update" });
            });
        } else if !has_durable {
            // Legacy fixture path with zero durable `inbound_requests` rows.
            let kageha = kageha_for(&tenant);
            tokio::spawn(async move {
                let _ = turn_runner::poll_until_settled(
                    db_c, cfg_c, tenant, kageha, t.clone(), None, t.last_turn_id.clone(), t.last_event_seq,
                )
                .await;
                let _ = ev_c.send(crate::api::DeskEvent { tenant_id: tid_owner, kind: "update" });
            });
        }
    }
}

pub async fn event_stream(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = match extract_session(&st, &headers) {
        Ok(s) => s,
        Err(code) => return code.into_response(),
    };
    let mut rx = st.events.subscribe();
    let (tx, mpsc_rx) = tokio::sync::mpsc::channel(32);
    let tenant_id = sess.tenant_id;
    tokio::spawn(async move {
        let _ = tx.send(Ok(Event::default().event("ready").data("connected"))).await;
        loop {
            let ev = match rx.recv().await {
                Ok(ev) if ev.tenant_id == tenant_id => Event::default().event(ev.kind).data(ev.kind),
                Ok(_) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    Event::default().event("update").data("sync")
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            };
            if tx.send(Ok(ev)).await.is_err() {
                break;
            }
        }
    });
    Sse::new(SseStream(mpsc_rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("ping"))
        .into_response()
}

pub async fn overview(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let payload = {
        let conn = lock_db!(st);
        let threads = db::list_threads_for_tenant(&conn, &tenant.id, 30).unwrap_or_default();
        let reminders = query_json_rows(
            &conn,
            "SELECT id, title, due_at, status, channel_id FROM reminders WHERE tenant_id=?1 ORDER BY due_at ASC LIMIT 30",
            &tenant.id,
            |r| Ok(json!({ "id": r.get::<_, String>(0)?, "title": r.get::<_, String>(1)?, "due_at": r.get::<_, i64>(2)?, "status": r.get::<_, String>(3)?, "channel_id": r.get::<_, String>(4)? })),
        );
        let events = query_json_rows(
            &conn,
            "SELECT id, title, start_at, timezone, location, status FROM event_follows WHERE tenant_id=?1 AND status='active' ORDER BY start_at ASC LIMIT 20",
            &tenant.id,
            |r| Ok(json!({ "id": r.get::<_, String>(0)?, "title": r.get::<_, String>(1)?, "start_at": r.get::<_, i64>(2)?, "timezone": r.get::<_, String>(3)?, "location": r.get::<_, Option<String>>(4)?, "status": r.get::<_, String>(5)? })),
        );
        let recent_messages = query_json_rows(
            &conn,
            "SELECT id, thread_id, channel_id, direction, body, media_json, created_at FROM messages WHERE tenant_id=?1 ORDER BY created_at DESC LIMIT 40",
            &tenant.id,
            |r| {
                let media_raw = r.get::<_, String>(5).unwrap_or_else(|_| "[]".into());
                let media: Value = serde_json::from_str(&media_raw).unwrap_or_else(|_| json!([]));
                Ok(json!({ "id": r.get::<_, String>(0)?, "thread_id": r.get::<_, String>(1)?, "channel_id": r.get::<_, String>(2)?, "direction": r.get::<_, String>(3)?, "body": r.get::<_, String>(4)?, "media": media, "created_at": r.get::<_, i64>(6)? }))
            },
        );
        let pending_decisions: Vec<Value> = db::list_pending_decisions(&conn, &tenant.id, None)
            .unwrap_or_default()
            .into_iter()
            .map(|d| {
                let mut v = json!(d);
                if v["kind"] == "browser_handoff" {
                    if let Some(sid) = trimmed_str(&v, "kageha_session_id") {
                        let url = auth::handoff_url(
                            &public_url,
                            &st.cfg.auth_secret,
                            &tenant.id,
                            sid,
                            v["thread_id"].as_str().unwrap_or(""),
                        );
                        v["handoff_url"] = json!(url);
                    }
                }
                v
            })
            .collect();
        let deliveries = query_json_rows(
            &conn,
            "SELECT id, thread_id, channel_id, peer_id, category, delivery_state, provider_receipt, suppression_reason, created_at, sent_at, confirmed_at
             FROM outbox WHERE tenant_id=?1 ORDER BY created_at DESC LIMIT 30",
            &tenant.id,
            |r| Ok(json!({
                "id": r.get::<_, String>(0)?, "thread_id": r.get::<_, Option<String>>(1)?,
                "channel_id": r.get::<_, String>(2)?, "peer_id": r.get::<_, String>(3)?,
                "category": r.get::<_, String>(4)?, "delivery_state": r.get::<_, String>(5)?,
                "provider_receipt": r.get::<_, Option<String>>(6)?, "suppression_reason": r.get::<_, Option<String>>(7)?,
                "created_at": r.get::<_, i64>(8)?, "sent_at": r.get::<_, Option<i64>>(9)?,
                "confirmed_at": r.get::<_, Option<i64>>(10)?,
            })),
        );
        let links = db::list_verified_links(&conn, &tenant.id).unwrap_or_default();
        let preferred_link_id = db::get_preferred_link_id(&conn, &tenant.id).ok().flatten();
        let usage_today = db::query_usage_report(&conn, &tenant.id, "today", Some(db::now_ms() - 86_400_000), 0)
            .map(|r| r["summary"].clone())
            .unwrap_or(Value::Null);
        json!({
            "tenant": {
                "id": tenant.id, "slug": tenant.slug, "timezone": tenant.timezone,
                "quiet_start": tenant.quiet_start, "quiet_end": tenant.quiet_end,
                "digest_hour": tenant.digest_hour, "autonomy": tenant.autonomy,
                "kageha_url": tenant.kageha_url, "public_url": public_url,
            },
            "mode": st.cfg.mode,
            "threads": threads,
            "reminders": reminders,
            "events": events,
            "messages": recent_messages,
            "pending_decisions": pending_decisions,
            "deliveries": deliveries,
            "links": links,
            "preferred_link_id": preferred_link_id,
            "usage_today": usage_today,
        })
    };
    ok_json(payload)
}

pub async fn send_message(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let Some(text) = trimmed_str(&body, "text").map(str::to_string) else {
        return bad_req("text is required");
    };
    let tid = tenant.id.clone();
    let client_send_id = trimmed_str(&body, "client_send_id")
        .or_else(|| trimmed_str(&body, "idempotency_key"))
        .map(str::to_string);
    let msg = InboundMessage {
        tenant_id: tenant.id,
        channel_id: "desk".into(),
        peer_id: "owner".into(),
        text,
        external_msg_id: client_send_id,
        reply_to_external_id: body["reply_to"].as_str().map(str::to_string),
        media: body["media"].as_array().cloned().unwrap_or_default(),
        received_at: db::now_ms(),
        provider_account: String::new(),
        sender_id: Some("owner".into()),
        conversation_kind: "private".into(),
    };
    let res = router::handle_inbound(st.db.clone(), st.cfg.clone(), st.queues.clone(), msg).await;
    st.notify(tid, "update");
    match res {
        Ok(reply) => json_res!({ "ok": true, "reply": reply }),
        Err(e) => bad_gw(e),
    }
}

pub async fn decide_approval(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let approval_id = body["approval_id"].as_str().unwrap_or("");
    let decision = body["decision"].as_str().unwrap_or("");
    if approval_id.is_empty() || !matches!(decision, "approve" | "deny") {
        return bad_req("approval_id and decision (approve|deny) required");
    }
    match kageha_for(&tenant).submit_approval(approval_id, decision, body["session_id"].as_str()).await {
        Ok(val) => {
            let status = if decision == "approve" { "approved" } else { "denied" };
            resume_thread_after_decision(&st, tenant, body["thread_id"].as_str(), "approval", approval_id, status, None);
            json_res!({ "ok": true, "result": val })
        }
        Err(e) => bad_gw(e),
    }
}

pub async fn answer_question(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let question_id = body["question_id"].as_str().unwrap_or("").trim();
    let session_id = body["session_id"].as_str().unwrap_or("").trim();
    let skip = body["skip"].as_bool().unwrap_or(false);
    let answer = body["answer"].as_str().map(str::trim);
    let structured = body.get("answers").filter(|v| v.is_object());
    if question_id.is_empty()
        || session_id.is_empty()
        || (!skip && answer.is_none_or(str::is_empty) && structured.is_none())
    {
        return bad_req("question_id, session_id, and answer/answers (or skip=true) required");
    }
    match kageha_for(&tenant)
        .answer_question_structured(session_id, question_id, answer, structured, skip)
        .await
    {
        Ok(val) => {
            let summary = answer.filter(|s| !s.is_empty()).or_else(|| structured.map(|_| "(structured answer)"));
            resume_thread_after_decision(&st, tenant, body["thread_id"].as_str(), "question", question_id, "resolved", summary);
            json_res!({ "ok": true, "result": val })
        }
        Err(e) => bad_gw(e),
    }
}

pub async fn thread_control(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let action = body["action"].as_str().unwrap_or("");
    let thread = {
        let conn = lock_db!(st);
        match db::get_thread(&conn, &id) {
            Ok(Some(t)) if t.tenant_id == tenant.id => t,
            _ => return StatusCode::NOT_FOUND.into_response(),
        }
    };
    let kageha = kageha_for(&tenant);
    let next_state = match action {
        "stop" => {
            let _ = kageha.cancel_chat(&thread.kageha_session_id).await;
            "done"
        }
        "pause" => {
            let _ = kageha.cancel_chat(&thread.kageha_session_id).await;
            "paused"
        }
        "resume" => "active",
        _ => return bad_req("action must be stop, pause, or resume"),
    };
    if let Ok(conn) = st.db.lock() {
        let _ = db::update_thread_state(&conn, &thread.id, next_state, None, None);
        if action == "resume" {
            let _ = db::touch_thread_owner(&conn, &tenant.id, &thread.id, db::now_ms());
        }
    }
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "state": next_state })
}

pub async fn get_profile(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    json_or_err(kageha_for(&tenant).get_owner_profile().await, StatusCode::BAD_GATEWAY)
}

pub async fn put_profile(State(st): State<AppState>, headers: HeaderMap, Json(mut body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let kageha = kageha_for(&tenant);
    let expected_rev = body.get("expected_revision").and_then(|v| v.as_i64());

    let current = kageha.get_owner_profile().await.ok();
    let current_rev = current
        .as_ref()
        .and_then(|v| v.get("profile").unwrap_or(v).get("revision").and_then(|r| r.as_i64()))
        .unwrap_or(0);
    if expected_rev.is_some_and(|exp| exp != current_rev) {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "Your remembered facts were updated on another device. Reloading the latest version before saving.",
                "conflict": true,
                "current_revision": current_rev,
                "current_profile": current.as_ref().and_then(|v| v.get("profile")).cloned().unwrap_or(Value::Null),
            })),
        )
            .into_response();
    }
    if let Some(obj) = body.as_object_mut() {
        obj.insert("revision".into(), json!(current_rev + 1));
    }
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
        Ok(v) => {
            st.notify(&tenant.id, "update");
            ok_json(v)
        }
        Err(e) => bad_req(e),
    }
}

pub async fn delete_profile(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    match kageha_for(&tenant).delete_owner_profile().await {
        Ok(()) => json_res!({ "deleted": true }),
        Err(e) => bad_gw(e),
    }
}

pub async fn list_reminders(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let conn = lock_db!(st);
    let items = query_json_rows(
        &conn,
        "SELECT id, channel_id, peer_id, title, due_at, status, created_at
         FROM reminders WHERE tenant_id=?1 ORDER BY due_at ASC LIMIT 100",
        &tenant.id,
        |r| Ok(json!({
            "id": r.get::<_, String>(0)?, "channel_id": r.get::<_, String>(1)?,
            "peer_id": r.get::<_, String>(2)?, "title": r.get::<_, String>(3)?,
            "due_at": r.get::<_, i64>(4)?, "status": r.get::<_, String>(5)?,
            "created_at": r.get::<_, i64>(6)?,
        })),
    );
    json_res!({ "reminders": items })
}

pub async fn create_reminder(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let title = body["title"].as_str().unwrap_or("").trim();
    let due_at = body["due_at"].as_i64().unwrap_or(0);
    if title.is_empty() || due_at <= 0 {
        return bad_req("title and due_at (epoch ms) required");
    }
    let channel_id = body["channel_id"].as_str().unwrap_or("desk");
    let peer_id = body["peer_id"].as_str().unwrap_or("owner");
    let conn = lock_db!(st);
    match proactive::create_reminder(&conn, &tenant.id, channel_id, peer_id, None, title, due_at) {
        Ok(rem) => json_res!({ "reminder": rem }),
        Err(e) => db_err(e),
    }
}

pub async fn cancel_reminder(State(st): State<AppState>, headers: HeaderMap, Path(id): Path<String>) -> Response {
    let tenant = require_tenant!(st, headers);
    let conn = lock_db!(st);
    let changed = conn
        .execute("UPDATE reminders SET status='cancelled' WHERE id=?1 AND tenant_id=?2", params![id, tenant.id])
        .unwrap_or(0);
    json_res!({ "cancelled": changed > 0 })
}

pub async fn import_ics(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let ics = body["ics"].as_str().unwrap_or("");
    let channel_id = body["channel_id"].as_str().unwrap_or("desk");
    let peer_id = body["peer_id"].as_str().unwrap_or("owner");
    let parsed = proactive::parse_ics_events(ics, &tenant.timezone);
    let conn = lock_db!(st);
    let imported = parsed
        .iter()
        .filter(|ev| proactive::upsert_event_follow(&conn, &tenant.id, channel_id, peer_id, ev).is_ok())
        .count();
    json_res!({ "imported": imported })
}

pub async fn list_schedules(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    json_or_err(kageha_for(&tenant).list_schedules().await, StatusCode::BAD_GATEWAY)
}

pub async fn create_schedule(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    json_or_err(kageha_for(&tenant).create_schedule(&body).await, StatusCode::BAD_REQUEST)
}

pub async fn delete_schedule(State(st): State<AppState>, headers: HeaderMap, Path(id): Path<String>) -> Response {
    let tenant = require_tenant!(st, headers);
    match kageha_for(&tenant).delete_schedule(&id).await {
        Ok(()) => json_res!({ "deleted": true }),
        Err(e) => bad_gw(e),
    }
}

pub async fn channels_status(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let ((linq_cfg, pending_senders), (tg_cfg, mut tg_username), (wa_cfg, wa_allow_self), email_cfg) = st
        .db
        .lock()
        .map(|conn| {
            (
                db::resolve_linq_config(&conn, &tenant.id, &st.cfg.linq),
                db::resolve_telegram_config(&conn, &tenant.id, &st.cfg.telegram),
                db::resolve_whatsapp_qr_config(&conn, &tenant.id, &st.cfg.whatsapp_qr),
                db::resolve_email_config(&conn, &tenant.id),
            )
        })
        .unwrap_or_else(|_| {
            (
                (st.cfg.linq.clone(), Vec::new()),
                (st.cfg.telegram.clone(), None),
                (st.cfg.whatsapp_qr.clone(), true),
                email::EmailConfig::default(),
            )
        });
    resolve_tg_username(&st.http, &tg_cfg, &mut tg_username).await;
    let mut wa = whatsapp_qr::status(&st.http, &wa_cfg).await;
    if let Some(obj) = wa.as_object_mut() {
        obj.insert("configured".into(), json!(wa_cfg.enabled));
        obj.insert("sidecar_url".into(), json!(wa_cfg.sidecar_url));
        obj.insert("allow_self".into(), json!(wa_allow_self));
        obj.insert("managed_running".into(), json!(st.whatsapp.is_running().await));
    }
    json_res!({
        "public_url": public_url,
        "public_url_is_https": public_url.starts_with("https://"),
        "channels": {
            "mac_imessage": {
                "configured": true,
                "local_enabled": st.cfg.mac_messages_local,
                "mode": if st.cfg.mac_messages_local { "local" } else { "bridge" },
            },
            "linq": with_field(linq_json(&linq_cfg, &pending_senders), "webhook_url", json!(format!("{public_url}/hooks/linq"))),
            "telegram": with_field(telegram_json(&tg_cfg, tg_username.as_deref()), "webhook_url", json!(format!("{public_url}/hooks/telegram"))),
            "email": with_field(email_json(&email_cfg), "webhook_url", json!(format!("{public_url}/hooks/email"))),
            "twilio_sms": { "configured": st.cfg.twilio.account_sid.is_some() && st.cfg.twilio.sms_from.is_some() },
            "twilio_whatsapp": { "configured": st.cfg.twilio.account_sid.is_some() && st.cfg.twilio.whatsapp_from.is_some() },
            "twilio_voice": { "configured": st.cfg.twilio.voice_configured(), "from": st.cfg.twilio.effective_voice_from().unwrap_or("") },
            "whatsapp_qr": wa,
        }
    })
}

pub async fn update_whatsapp_channel(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let conn = lock_db!(st);
    let mut saved = load_channel_cfg(&conn, &tenant.id, "whatsapp_qr");
    if let Some(enabled) = body["enabled"].as_bool() {
        saved["enabled"] = json!(enabled);
    }
    if let Some(url) = trimmed_str(&body, "sidecar_url") {
        if let Err(r) = validate_http_url(url, "sidecar_url") {
            return r;
        }
        saved["sidecar_url"] = json!(url.trim_end_matches('/'));
    }
    if let Some(sec) = trimmed_str(&body, "shared_secret") {
        saved["shared_secret"] = json!(sec);
    }
    if let Some(v) = body["allow_self"].as_bool() {
        saved["allow_self"] = json!(v);
    }
    if let Err(e) = db::upsert_channel_config(&conn, &tenant.id, "whatsapp_qr", &saved) {
        return db_err(e);
    }
    let (wa_cfg, allow_self) = db::resolve_whatsapp_qr_config(&conn, &tenant.id, &st.cfg.whatsapp_qr);
    drop(conn);
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "enabled": wa_cfg.enabled, "sidecar_url": wa_cfg.sidecar_url, "allow_self": allow_self })
}

pub async fn start_whatsapp_sidecar(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let req_body = body.map(|b| b.0).unwrap_or_else(|| json!({}));
    let (wa_cfg, allow_self) = {
        let conn = lock_db!(st);
        let mut saved = load_channel_cfg(&conn, &tenant.id, "whatsapp_qr");
        saved["enabled"] = json!(true);
        if saved["sidecar_url"].as_str().is_none_or(str::is_empty) {
            saved["sidecar_url"] = json!("http://127.0.0.1:4143");
        }
        if saved["shared_secret"].as_str().is_none_or(str::is_empty) {
            saved["shared_secret"] = json!(format!("wa_{}", auth::random_token(16)));
        }
        if let Some(v) = req_body["allow_self"].as_bool() {
            saved["allow_self"] = json!(v);
        } else if saved.get("allow_self").is_none() {
            saved["allow_self"] = json!(true);
        }
        if let Err(e) = db::upsert_channel_config(&conn, &tenant.id, "whatsapp_qr", &saved) {
            return db_err(e);
        }
        db::resolve_whatsapp_qr_config(&conn, &tenant.id, &st.cfg.whatsapp_qr)
    };
    let port = wa_cfg
        .sidecar_url
        .rsplit_once(':')
        .and_then(|(_, p)| p.split('/').next())
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(4143);
    if req_body["restart"].as_bool() == Some(true) {
        st.whatsapp.stop().await;
    }
    if let Err(e) = st.whatsapp.start(&st.cfg.data_dir, &st.cfg.bind, port, wa_cfg.shared_secret.as_deref(), allow_self).await {
        return bad_req(e);
    }
    let mut status = json!({ "enabled": true, "connected": false });
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        status = whatsapp_qr::status(&st.http, &wa_cfg).await;
        if status["connected"] == true || status["qrDataUrl"].is_string() {
            break;
        }
    }
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "whatsapp_qr": status })
}

pub async fn stop_whatsapp_sidecar(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    st.whatsapp.stop().await;
    if let Ok(conn) = st.db.lock() {
        let mut saved = load_channel_cfg(&conn, &tenant.id, "whatsapp_qr");
        saved["enabled"] = json!(false);
        let _ = db::upsert_channel_config(&conn, &tenant.id, "whatsapp_qr", &saved);
    }
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "stopped": true })
}

pub async fn update_email_channel(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let conn = lock_db!(st);
    let mut saved = load_channel_cfg(&conn, &tenant.id, "email");
    if let Some(enabled) = body["enabled"].as_bool() {
        saved["enabled"] = json!(enabled);
    } else if saved.get("enabled").is_none() {
        saved["enabled"] = json!(true);
    }
    if let Some(provider) = trimmed_str(&body, "provider") {
        if !matches!(provider, "agentmail" | "resend") {
            return bad_req("provider must be agentmail or resend");
        }
        saved["provider"] = json!(provider);
    }
    if let Some(addr) = body["agent_email"].as_str().map(str::trim) {
        if !addr.is_empty() && !addr.contains('@') {
            return bad_req("agent_email must be a valid email address");
        }
        saved["agent_email"] = json!(addr.to_ascii_lowercase());
    }
    if let Some(inbox) = body["inbox_id"].as_str().map(str::trim) {
        saved["inbox_id"] = json!(inbox);
    }
    if let Some(base) = trimmed_str(&body, "api_base") {
        saved["api_base"] = json!(base.trim_end_matches('/'));
    }
    if let Some(poll) = body["poll"].as_bool() {
        saved["poll"] = json!(poll);
    }
    apply_secret_fields(&mut saved, &body, &[("api_key", "clear_api_key"), ("webhook_secret", "clear_webhook_secret")]);
    if let Err(e) = db::upsert_channel_config(&conn, &tenant.id, "email", &saved) {
        return db_err(e);
    }
    let resolved = db::resolve_email_config(&conn, &tenant.id);
    if !resolved.agent_email.is_empty() {
        let _ = conn.execute("UPDATE tenants SET assigned_email=?1 WHERE id=?2", params![resolved.agent_email, tenant.id]);
    }
    drop(conn);
    st.notify(&tenant.id, "update");
    ok_json(with_field(email_json(&resolved), "ok", json!(true)))
}

pub async fn update_telegram_channel(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let mut saved = {
        let conn = lock_db!(st);
        load_channel_cfg(&conn, &tenant.id, "telegram")
    };
    apply_secret_fields(&mut saved, &body, &[("bot_token", "clear_bot_token"), ("webhook_secret", "clear_webhook_secret")]);
    if body["clear_bot_token"].as_bool() == Some(true) {
        if let Some(m) = saved.as_object_mut() {
            m.remove("bot_username");
        }
    }
    if let Some(poll) = body["poll"].as_bool() {
        saved["poll"] = json!(poll);
    } else if saved.get("poll").is_none() {
        saved["poll"] = json!(true);
    }
    if let Some(chats_val) = body.get("allowed_chat_ids") {
        saved["allowed_chat_ids"] = json!(parse_string_list(chats_val));
    }
    let effective_tok = trimmed_str(&saved, "bot_token")
        .map(str::to_string)
        .or_else(|| st.cfg.telegram.bot_token.clone());
    if let Some(tok) = effective_tok.as_deref() {
        match telegram::get_me(&st.http, tok).await {
            Ok((bot_id, bot_username)) => {
                saved["bot_id"] = json!(bot_id);
                if let Some(u) = bot_username {
                    saved["bot_username"] = json!(u);
                }
                if saved["poll"].as_bool().unwrap_or(true) {
                    telegram::delete_webhook(&st.http, tok).await;
                }
            }
            Err(e) => return bad_req(e),
        }
    }
    let (resolved, bot_username) = {
        let conn = lock_db!(st);
        if let Err(e) = db::upsert_channel_config(&conn, &tenant.id, "telegram", &saved) {
            return db_err(e);
        }
        db::resolve_telegram_config(&conn, &tenant.id, &st.cfg.telegram)
    };
    st.notify(&tenant.id, "update");
    ok_json(with_field(telegram_json(&resolved, bot_username.as_deref()), "ok", json!(true)))
}

pub async fn update_linq_channel(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let conn = lock_db!(st);
    let mut saved = load_channel_cfg(&conn, &tenant.id, "linq");
    apply_secret_fields(&mut saved, &body, &[("api_token", "clear_api_token"), ("webhook_secret", "clear_webhook_secret")]);
    if let Some(from) = body["from_number"].as_str() {
        saved["from_number"] = json!(from.trim());
    }
    if let Some(base) = trimmed_str(&body, "api_base") {
        if let Err(r) = validate_http_url(base, "api_base") {
            return r;
        }
        saved["api_base"] = json!(base.trim_end_matches('/'));
    }
    if let Some(senders_val) = body.get("allowed_senders") {
        saved["allowed_senders"] = json!(parse_string_list(senders_val));
    }
    if let Err(e) = db::upsert_channel_config(&conn, &tenant.id, "linq", &saved) {
        return db_err(e);
    }
    let (resolved, pending) = db::resolve_linq_config(&conn, &tenant.id, &st.cfg.linq);
    drop(conn);
    st.notify(&tenant.id, "update");
    ok_json(with_field(linq_json(&resolved, &pending), "ok", json!(true)))
}

pub async fn resolve_linq_pending(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let sender = body["sender"].as_str().unwrap_or("").trim();
    let action = body["action"].as_str().unwrap_or("");
    if sender.is_empty() || !matches!(action, "approve" | "dismiss") {
        return bad_req("sender and action (approve|dismiss) are required");
    }
    let conn = lock_db!(st);
    match db::resolve_pending_linq_sender(&conn, &tenant.id, &st.cfg.linq, sender, action == "approve") {
        Ok(allowed) => {
            drop(conn);
            st.notify(&tenant.id, "update");
            json_res!({ "ok": true, "allowed_senders": allowed })
        }
        Err(e) => db_err(e),
    }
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
        "cloudflared_token" => {
            st.tunnel
                .start_cloudflared_token(body["token"].as_str().unwrap_or(""), body["public_url"].as_str().unwrap_or(""))
                .await
        }
        "tailscale_funnel" => {
            let port = st.cfg.bind.rsplit_once(':').and_then(|(_, p)| p.parse::<u16>().ok()).unwrap_or(4141);
            st.tunnel.start_tailscale_funnel(port).await
        }
        _ => Err("Unsupported tunnel provider (use cloudflared_quick, cloudflared_token, or tailscale_funnel)".into()),
    };
    match res {
        Ok(url) => {
            if let Ok(conn) = st.db.lock() {
                let _ = db::set_tenant_public_url(&conn, &tenant.id, Some(&url));
            }
            st.notify(&tenant.id, "update");
            json_res!({ "ok": true, "url": url, "tunnel": st.tunnel.status().await })
        }
        Err(e) => bad_req(e),
    }
}

pub async fn tunnel_stop(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    st.tunnel.stop().await;
    if let Ok(conn) = st.db.lock() {
        let _ = db::set_tenant_public_url(&conn, &tenant.id, None);
    }
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "tunnel": st.tunnel.status().await })
}

pub async fn update_tenant_settings(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let tz = body["timezone"].as_str().unwrap_or(&tenant.timezone);
    let qs = body["quiet_start"].as_u64().map(|v| v.min(23) as i64).unwrap_or(tenant.quiet_start as i64);
    let qe = body["quiet_end"].as_u64().map(|v| v.min(23) as i64).unwrap_or(tenant.quiet_end as i64);
    let digest_hour = if body.get("digest_hour").is_some() {
        body["digest_hour"].as_u64().map(|v| v.min(23) as i64)
    } else {
        tenant.digest_hour.map(|h| h as i64)
    };
    let next_public_url = if let Some(val) = body.get("public_url") {
        let raw = val.as_str().unwrap_or("").trim().trim_end_matches('/');
        if raw.is_empty() {
            None
        } else {
            if let Err(r) = validate_http_url(raw, "public_url") {
                return r;
            }
            Some(raw.to_string())
        }
    } else {
        tenant.public_url.clone()
    };
    let next_autonomy = if let Some(val) = body.get("autonomy") {
        let raw = val.as_str().unwrap_or("").trim().to_ascii_lowercase();
        if !matches!(raw.as_str(), "full" | "auto_review" | "ask") {
            return bad_req("autonomy must be full, auto_review, or ask");
        }
        raw
    } else {
        tenant.autonomy.clone()
    };
    let conn = lock_db!(st);
    if let Err(e) = conn.execute(
        "UPDATE tenants SET timezone=?1, quiet_start=?2, quiet_end=?3, digest_hour=?4, public_url=?5, autonomy=?6 WHERE id=?7",
        params![tz, qs, qe, digest_hour, next_public_url, next_autonomy, tenant.id],
    ) {
        return db_err(e);
    }
    drop(conn);
    st.notify(&tenant.id, "update");
    json_res!({
        "ok": true,
        "timezone": tz,
        "quiet_start": qs,
        "quiet_end": qe,
        "digest_hour": digest_hour,
        "autonomy": next_autonomy,
        "public_url": next_public_url.unwrap_or_else(|| st.cfg.public_url.clone()),
    })
}

pub async fn update_kageha_connection(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    if st.cfg.mode == crate::config::Mode::Hub {
        let is_admin = st.cfg.admin_token.as_deref().is_some_and(|admin| {
            bearer_token(&headers).is_some_and(|tok| auth::ct_eq(tok.as_bytes(), admin.as_bytes()))
        });
        if !is_admin {
            return err_json(StatusCode::FORBIDDEN, "Only Hub administrators can change tenant Kageha URLs");
        }
    }
    let url = body["kageha_url"].as_str().map(|s| s.trim().trim_end_matches('/').to_string()).unwrap_or_default();
    if let Err(r) = validate_http_url(&url, "kageha_url") {
        return r;
    }
    let token = body["kageha_token"].as_str().map(str::trim).unwrap_or(&tenant.kageha_token).to_string();
    let reachable = KagehaClient::new(&url, &token).health_check().await.is_ok();
    let conn = lock_db!(st);
    if let Err(e) = conn.execute("UPDATE tenants SET kageha_url=?1, kageha_token=?2 WHERE id=?3", params![url, token, tenant.id]) {
        return db_err(e);
    }
    drop(conn);
    st.notify(&tenant.id, "update");
    json_res!({ "ok": true, "kageha_url": url, "kageha_reachable": reachable })
}

pub async fn get_allowance(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    match KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token).allowance_status().await {
        Ok(v) => Json(v).into_response(),
        Err(e) => err_json(StatusCode::BAD_GATEWAY, e),
    }
}

pub async fn set_allowance_consent(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let Some(consent) = body.get("personal_fallback_consent").and_then(Value::as_bool) else {
        return bad_req("personal_fallback_consent boolean is required");
    };
    match KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token).set_allowance_consent(consent).await {
        Ok(v) => { st.notify(&tenant.id, "update"); Json(v).into_response() }
        Err(e) => err_json(StatusCode::BAD_GATEWAY, e),
    }
}

pub async fn list_files(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let conn = lock_db!(st);
    let files = query_json_rows(
        &conn,
        "SELECT token, filename, mime_type, size_bytes, expires_at FROM media_blobs WHERE tenant_id=?1 ORDER BY expires_at DESC LIMIT 50",
        &tenant.id,
        |r| {
            let token = r.get::<_, String>(0)?;
            Ok(json!({
                "token": token, "url": format!("/api/desk/files/{token}"),
                "filename": r.get::<_, String>(1)?, "mime_type": r.get::<_, String>(2)?,
                "size_bytes": r.get::<_, i64>(3)?, "expires_at": r.get::<_, i64>(4)?,
            }))
        },
    );
    json_res!({ "files": files })
}

pub async fn upload_file(State(st): State<AppState>, headers: HeaderMap, mut multipart: Multipart) -> Response {
    let tenant = require_tenant!(st, headers);
    let mut uploaded = Vec::new();
    let media_dir = st.cfg.media_dir();
    let _ = std::fs::create_dir_all(&media_dir);

    while let Ok(Some(field)) = multipart.next_field().await {
        let filtered: String = field
            .file_name()
            .unwrap_or("upload.bin")
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' '))
            .take(120)
            .collect();
        let filename = match filtered.trim() {
            "" => "upload.bin".to_string(),
            s => s.to_string(),
        };
        let raw_mime = field.content_type().unwrap_or("application/octet-stream").to_string();
        let mime_type = turn_runner::infer_mime_for_filename(&filename, &raw_mime);
        let bytes = match field.bytes().await {
            Ok(b) if b.len() <= MAX_UPLOAD_BYTES => b,
            Ok(_) => return err_json(StatusCode::PAYLOAD_TOO_LARGE, "File exceeds 16 MB limit"),
            Err(e) => return bad_req(e.to_string()),
        };
        if bytes.is_empty() {
            continue;
        }
        let token = format!("fil_{}", auth::random_token(16));
        let disk_path = media_dir.join(&token);
        if let Err(e) = tokio::fs::write(&disk_path, &bytes).await {
            return db_err(e);
        }
        let expires_at = db::now_ms() + MEDIA_TTL_MS;
        let size_bytes = bytes.len() as i64;
        if let Ok(conn) = st.db.lock() {
            let _ = conn.execute(
                "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![token, tenant.id, filename, mime_type, disk_path.to_string_lossy().to_string(), size_bytes, expires_at],
            );
        }
        uploaded.push(json!({
            "token": token, "url": format!("/api/desk/files/{token}"),
            "filename": filename, "mime_type": mime_type,
            "size_bytes": size_bytes, "expires_at": expires_at,
        }));
    }
    if uploaded.is_empty() {
        return bad_req("No file uploaded");
    }
    st.notify(&tenant.id, "update");
    json_res!({ "files": uploaded })
}

pub async fn download_file(State(st): State<AppState>, headers: HeaderMap, Path(token): Path<String>) -> Response {
    let tenant = require_tenant!(st, headers);
    let row: Option<(String, String, String)> = {
        let conn = lock_db!(st);
        conn.query_row(
            "SELECT filename, mime_type, path FROM media_blobs WHERE token=?1 AND tenant_id=?2",
            params![token, tenant.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .ok()
    };
    let Some((filename, mime_type, path)) = row else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Ok(bytes) = tokio::fs::read(&path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    serve_blob_response(&filename, mime_type, bytes, None)
}

pub async fn delete_file(State(st): State<AppState>, headers: HeaderMap, Path(token): Path<String>) -> Response {
    let tenant = require_tenant!(st, headers);
    let path: Option<String> = {
        let conn = lock_db!(st);
        let p = conn
            .query_row("SELECT path FROM media_blobs WHERE token=?1 AND tenant_id=?2", params![token, tenant.id], |r| r.get(0))
            .ok();
        if p.is_some() {
            let _ = conn.execute("DELETE FROM media_blobs WHERE token=?1 AND tenant_id=?2", params![token, tenant.id]);
        }
        p
    };
    let Some(p) = path else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let _ = tokio::fs::remove_file(p).await;
    st.notify(&tenant.id, "update");
    json_res!({ "deleted": true })
}

pub async fn list_integrations(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let kageha = kageha_for(&tenant);
    let (
        gmail, cal, drive, github, linkedin, twitter, shopify, shopify_setup, social,
        instagram, instagram_setup, meta, meta_setup, email_commands, mcp, models, media_providers,
    ) = tokio::join!(
        kageha.integration_status("gmail"),
        kageha.integration_status("google-calendar"),
        kageha.integration_status("google-drive"),
        kageha.integration_status("github"),
        kageha.integration_status("linkedin"),
        kageha.integration_status("twitter"),
        kageha.integration_status("shopify"),
        kageha.get_json("/api/integrations/shopify/setup", 8),
        kageha.integration_status("social"),
        kageha.integration_status("instagram"),
        kageha.get_json("/api/integrations/instagram/setup", 8),
        kageha.integration_status("meta"),
        kageha.get_json("/api/integrations/meta/setup", 8),
        kageha.get_json("/api/email-commands", 8),
        kageha.list_mcp(),
        kageha.list_models(),
        kageha.media_providers(),
    );
    let summarize = |res: Result<Value, String>| res.unwrap_or_else(|_| json!({ "connected": false, "available": false }));
    let or_unconf = |res: Result<Value, String>| res.unwrap_or_else(|_| json!({ "configured": false }));
    let models_json = models.unwrap_or_else(|_| json!({ "all": [] }));
    let ready_models: Vec<Value> = models_json["all"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter(|m| m["ready"] == true)
                .map(|m| json!({ "id": m["id"], "display_name": m["display_name"], "provider": m["provider"], "capabilities": m["capabilities"] }))
                .collect()
        })
        .unwrap_or_default();
    let oauth_defaults_available: serde_json::Map<String, Value> = [
        "gmail", "google-calendar", "google-drive", "instagram", "meta", "shopify", "github", "linkedin", "twitter",
    ]
    .into_iter()
    .map(|k| (k.to_string(), json!(st.cfg.oauth_defaults.contains_key(k))))
    .collect();

    json_res!({
        "public_url": public_url,
        "integration_callback_base": tenant_integration_base(st.cfg.mode, &public_url, &tenant.id),
        "oauth_defaults_available": oauth_defaults_available,
        "providers": {
            "gmail": summarize(gmail),
            "google-calendar": summarize(cal),
            "google-drive": summarize(drive),
            "github": summarize(github),
            "linkedin": summarize(linkedin),
            "twitter": summarize(twitter),
        },
        "shopify": shopify.unwrap_or_else(|_| json!({ "configured": false, "stores": [] })),
        "shopify_setup": or_unconf(shopify_setup),
        "social": social.unwrap_or_else(|_| json!({ "accounts": [] })),
        "instagram": or_unconf(instagram),
        "instagram_setup": or_unconf(instagram_setup),
        "meta": or_unconf(meta),
        "meta_setup": or_unconf(meta_setup),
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

pub async fn apply_oauth_defaults(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(provider): Path<String>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let Some(def) = st.cfg.oauth_defaults.get(&provider) else {
        return err_json(StatusCode::NOT_FOUND, format!("No workspace OAuth defaults configured for {provider}"));
    };
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let redirect_uri = format!("{}/{provider}/callback", tenant_integration_base(st.cfg.mode, &public_url, &tenant.id));
    let kageha = kageha_for(&tenant);
    let mut payload = json!({
        "client_id": def.client_id,
        "client_secret": def.client_secret,
        "redirect_uri": redirect_uri,
    });
    match provider.as_str() {
        "shopify" => {
            payload["api_version"] = json!("2026-07");
            payload["mode"] = json!("oauth");
            payload["scopes"] = json!(["read_products", "read_inventory", "read_orders"]);
        }
        "instagram" => {
            payload["api_version"] = json!("v25.0");
            payload["features"] = json!(["read", "publish", "comments", "messages", "insights"]);
            payload["webhook_verify_token"] = json!(def.webhook_verify_token.clone().unwrap_or_default());
        }
        "meta" => {
            payload["config_id"] = json!(def.config_id.clone().unwrap_or_default());
            payload["api_version"] = json!("v25.0");
            payload["webhook_verify_token"] = json!(def.webhook_verify_token.clone().unwrap_or_default());
        }
        "twitter" => {
            if let Ok(existing) = kageha.get_json("/api/integrations/twitter/setup", 8).await {
                if let Some(rev) = existing["revision"].as_u64() {
                    payload["expected_revision"] = json!(rev);
                }
            }
        }
        _ => {}
    }
    match kageha_proxy_json(&kageha, reqwest::Method::PUT, &format!("integrations/{provider}/setup"), &payload).await {
        Ok((status, ct, bytes)) => {
            if (200..300).contains(&status) {
                st.notify(&tenant.id, "update");
            }
            raw_proxy_response(status, ct, None, bytes)
        }
        Err(e) => bad_gw(e),
    }
}

fn has_unsafe_path_chars(clean: &str) -> bool {
    clean.is_empty()
        || clean.contains(['\\', '%', '?', '#'])
        || clean.chars().any(char::is_control)
        || clean.split('/').any(|seg| seg == "." || seg == "..")
}

pub fn allowed_kageha_proxy_path(subpath: &str) -> bool {
    let clean = subpath.trim_start_matches('/');
    if has_unsafe_path_chars(clean) {
        return false;
    }
    const EXACT: &[&str] = &["meta", "email-commands", "permissions", "extensions/skills"];
    const PREFIXES: &[&str] = &[
        "mcp", "models", "provider-setup", "integrations", "grants",
        "responsibilities", "monitoring", "continuity", "allowance", "voice", "media-providers",
    ];
    EXACT.contains(&clean)
        || PREFIXES
            .iter()
            .any(|p| clean == *p || clean.strip_prefix(p).is_some_and(|r| r.starts_with('/')))
}

pub fn tenant_integration_base(mode: crate::config::Mode, public_url: &str, tenant_id: &str) -> String {
    let base = public_url.trim_end_matches('/');
    if mode == crate::config::Mode::Hub && tenant_id != db::DEFAULT_TENANT {
        format!("{base}/t/{tenant_id}/api/integrations")
    } else {
        format!("{base}/api/integrations")
    }
}

pub fn allowed_public_integration_path(method: &Method, subpath: &str) -> bool {
    let clean = subpath.trim_start_matches('/');
    if has_unsafe_path_chars(clean) {
        return false;
    }
    let Some((provider, rest)) = clean.split_once('/') else {
        return false;
    };
    matches!(
        (method, provider, rest),
        (
            &Method::GET | &Method::HEAD,
            "gmail" | "google-calendar" | "google-drive" | "github" | "linkedin" | "twitter" | "instagram" | "meta" | "shopify",
            "callback",
        ) | (&Method::GET, "instagram" | "meta", "webhook" | "deletion-status")
            | (&Method::POST, "instagram" | "meta", "webhook" | "deauthorize" | "delete-data")
            | (&Method::POST, "shopify", "webhook")
    )
}

fn reqwest_method(m: &Method) -> Result<reqwest::Method, Response> {
    reqwest::Method::from_bytes(m.as_str().as_bytes()).map_err(|_| StatusCode::METHOD_NOT_ALLOWED.into_response())
}

pub async fn public_integration_proxy(
    State(st): State<AppState>,
    headers: HeaderMap,
    method: Method,
    uri: Uri,
    Path(subpath): Path<String>,
    body: Bytes,
) -> Response {
    let tenant_id = uri
        .query()
        .and_then(|q| q.split('&').filter_map(|p| p.split_once('=')).find(|(k, _)| *k == "tenant").map(|(_, v)| v.to_string()))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| db::DEFAULT_TENANT.to_string());
    forward_public_integration(st, headers, method, uri, tenant_id, subpath, body).await
}

pub async fn public_tenant_integration_proxy(
    State(st): State<AppState>,
    headers: HeaderMap,
    method: Method,
    uri: Uri,
    Path((tenant_id, subpath)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    forward_public_integration(st, headers, method, uri, tenant_id, subpath, body).await
}

async fn forward_public_integration(
    st: AppState,
    headers: HeaderMap,
    method: Method,
    uri: Uri,
    tenant_id: String,
    subpath: String,
    body: Bytes,
) -> Response {
    if !allowed_public_integration_path(&method, &subpath) {
        return err_json(StatusCode::FORBIDDEN, "Public integration path is not allowlisted");
    }
    let tenant = {
        let conn = lock_db!(st);
        match db::get_tenant(&conn, &tenant_id) {
            Ok(Some(t)) => t,
            _ => return StatusCode::NOT_FOUND.into_response(),
        }
    };
    let req_method = match reqwest_method(&method) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let ct = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok());
    let forwarded_headers: Vec<(String, String)> = [
        "x-hub-signature-256",
        "x-shopify-hmac-sha256",
        "x-shopify-topic",
        "x-shopify-shop-domain",
        "x-shopify-api-version",
        "x-shopify-webhook-id",
    ]
    .into_iter()
    .filter_map(|name| headers.get(name).and_then(|v| v.to_str().ok()).map(|v| (name.into(), v.into())))
    .collect();
    match kageha_for(&tenant)
        .proxy_raw_with_headers(
            req_method,
            &format!("integrations/{}", subpath.trim_start_matches('/')),
            uri.query(),
            body.to_vec(),
            ct,
            &forwarded_headers,
        )
        .await
    {
        Ok((status, content_type, location, bytes)) => {
            if status < 400 {
                st.notify(&tenant.id, "update");
            }
            raw_proxy_response(status, content_type, location, bytes)
        }
        Err(e) => bad_gw(e),
    }
}

pub async fn proxy_kageha(
    State(st): State<AppState>,
    headers: HeaderMap,
    method: Method,
    uri: Uri,
    Path(subpath): Path<String>,
    body: Bytes,
) -> Response {
    let tenant = require_tenant!(st, headers);
    if !allowed_kageha_proxy_path(&subpath) {
        return err_json(StatusCode::FORBIDDEN, "Kageha proxy path is not allowlisted");
    }
    // Owners may read allowance/voice status via Desk proxy, but mutations must go through
    // Hub administration (allowance) or Yori's gated voice handlers (outbound gate & verified takeover).
    let clean_sub = subpath.trim_start_matches('/');
    if (clean_sub == "allowance" || clean_sub.starts_with("allowance/")) && method != Method::GET {
        return err_json(StatusCode::FORBIDDEN, "Managed allowance mutations are restricted to Hub administration");
    }
    if (clean_sub == "voice" || clean_sub.starts_with("voice/")) && method != Method::GET {
        return err_json(StatusCode::FORBIDDEN, "Voice call mutations must go through Yori's gated /api/desk/voice/* endpoints");
    }
    let req_method = match reqwest_method(&method) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let ct = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok());
    match kageha_for(&tenant).proxy_raw(req_method, &subpath, uri.query(), body.to_vec(), ct).await {
        Ok((status, content_type, location, bytes)) => raw_proxy_response(status, content_type, location, bytes),
        Err(e) => bad_gw(e),
    }
}

pub async fn test_channel(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant = require_tenant!(st, headers);
    let channel = body["channel"].as_str().unwrap_or("");
    let target = body["to"].as_str().unwrap_or("").trim();
    let ping = "Yori test ping — your channel is connected and working.";
    let mut delivery_status = "accepted";
    let mut delivery_message = format!("Test ping accepted by {channel}.");
    let res: Result<Option<String>, String> = match channel {
        "telegram" => {
            let tg_cfg = st.db.lock().map(|c| db::resolve_telegram_config(&c, &tenant.id, &st.cfg.telegram).0).unwrap_or_else(|_| st.cfg.telegram.clone());
            let chat = if !target.is_empty() { target.to_string() } else { tg_cfg.allowed_chat_ids.first().cloned().unwrap_or_default() };
            if chat.is_empty() {
                Err("Specify a Telegram chat ID or configure Allowed Chat IDs".into())
            } else {
                telegram::send(&st.http, &tg_cfg, &chat, ping, &[]).await.map_err(|e| e.into_message())
            }
        }
        "linq" if target.is_empty() => Err("Specify a phone number or Linq chat_id in `to`".into()),
        "linq" => {
            let cfg = st.db.lock().map(|c| db::resolve_linq_config(&c, &tenant.id, &st.cfg.linq).0).unwrap_or_else(|_| st.cfg.linq.clone());
            linq::send(&st.http, &cfg, target, ping, &[]).await.map_err(|e| e.into_message())
        }
        "twilio_sms" if target.is_empty() => Err("Specify a destination phone number in `to`".into()),
        "twilio_sms" => twilio::send(&st.http, &st.cfg.twilio, false, target, ping, &[]).await.map_err(|e| e.into_message()),
        "twilio_whatsapp" if target.is_empty() => Err("Specify a destination WhatsApp number in `to`".into()),
        "twilio_whatsapp" => twilio::send(&st.http, &st.cfg.twilio, true, target, ping, &[]).await.map_err(|e| e.into_message()),
        "whatsapp_qr" if target.is_empty() => Err("Specify a WhatsApp phone/JID in `to`".into()),
        "whatsapp_qr" => {
            let cfg = st.db.lock().map(|c| db::resolve_whatsapp_qr_config(&c, &tenant.id, &st.cfg.whatsapp_qr).0).unwrap_or_else(|_| st.cfg.whatsapp_qr.clone());
            whatsapp_qr::send(&st.http, &cfg, target, ping, &[]).await.map_err(|e| e.into_message())
        }
        "email" if target.is_empty() || !target.contains('@') => Err("Specify a destination email address in `to`".into()),
        "email" => {
            let cfg = st.db.lock().map(|c| db::resolve_email_config(&c, &tenant.id)).unwrap_or_default();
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
                        tenant: &tenant,
                        channel_id: "mac_imessage",
                        peer_id: &handle,
                        thread_id: None,
                        category: MessageCategory::Reply,
                        dedupe_key: None,
                        body: ping,
                        media: &[],
                        source_due_at: None,
                        proactive_cap_per_hour: st.cfg.proactive_cap_per_hour,
                    },
                    db::now_ms(),
                )
                .map(|_| None)
                .map_err(|e| e.to_string())
            }
        }
        _ => Err("Unsupported channel (use telegram, linq, twilio_sms, twilio_whatsapp, whatsapp_qr, or mac_imessage)".into()),
    };
    match res {
        Ok(receipt) => json_res!({
            "ok": true, "channel": channel, "status": delivery_status,
            "receipt": receipt, "message": delivery_message,
        }),
        Err(e) => bad_req(e),
    }
}

pub async fn list_channel_links(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = require_tenant!(st, headers);
    let conn = lock_db!(st);
    let links = db::list_verified_links(&conn, &tenant.id).unwrap_or_default();
    let preferred_link_id = db::get_preferred_link_id(&conn, &tenant.id).ok().flatten();
    json_res!({ "ok": true, "links": links, "preferred_link_id": preferred_link_id })
}

pub async fn issue_channel_link_challenge(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let channel_id = body["channel_id"].as_str().unwrap_or("").trim();
    let provider_account = body["provider_account"].as_str().unwrap_or("").trim();
    let peer_id = body["peer_id"].as_str().unwrap_or("").trim();
    let conversation_kind = body["conversation_kind"].as_str().unwrap_or("private").trim();
    let ttl_ms = body["ttl_ms"].as_i64().unwrap_or(auth::LINK_CHALLENGE_TTL_MS);
    let (issued, tg_cfg, mut tg_username) = {
        let conn = lock_db!(st);
        let res = auth::issue_channel_link_challenge(
            &conn, &st.cfg.auth_secret, &tenant.id, channel_id, provider_account, peer_id, conversation_kind, "owner", ttl_ms,
        );
        let (tc, tu) = if channel_id == "telegram" {
            db::resolve_telegram_config(&conn, &tenant.id, &st.cfg.telegram)
        } else {
            (st.cfg.telegram.clone(), None)
        };
        (res, tc, tu)
    };
    if channel_id == "telegram" {
        resolve_tg_username(&st.http, &tg_cfg, &mut tg_username).await;
    }
    match issued {
        Ok((code, expires_at)) => {
            let deep_link = (channel_id == "telegram")
                .then(|| tg_username.as_deref().map(|u| format!("https://t.me/{u}?start=verify_{code}")))
                .flatten();
            json_res!({
                "ok": true,
                "code": code,
                "expires_at": expires_at,
                "deep_link": deep_link,
                "instruction": format!("Send `verify {code}` from your private {channel_id} chat to complete linking."),
            })
        }
        Err(e) => bad_req(e),
    }
}

pub async fn revoke_channel_link(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(link_id): Path<String>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let mut conn = lock_db!(st);
    match auth::revoke_channel_link(&mut conn, &tenant.id, &link_id) {
        Ok(true) => {
            st.notify(&tenant.id, "update");
            json_res!({ "ok": true, "revoked": true, "id": link_id })
        }
        Ok(false) => err_json(StatusCode::NOT_FOUND, "Channel link not found"),
        Err(e) => err_json(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

pub async fn test_verified_link(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(link_id): Path<String>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let now = db::now_ms();
    let link = {
        let conn = lock_db!(st);
        match db::get_verified_link_by_id(&conn, &tenant.id, &link_id) {
            Ok(Some(l)) if l.status == "active" && l.expires_at.is_none_or(|e| e > now) => l,
            Ok(_) => return err_json(StatusCode::NOT_FOUND, "Active verified channel link not found"),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    let dedupe = format!("test-ping:{}:{}:{}", tenant.id, link.id, now);
    let outbox_row = {
        let conn = lock_db!(st);
        let row = match outbound_gate::enqueue_gated_with_meta(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: &link.channel_id,
                peer_id: &link.peer_id,
                thread_id: None,
                category: MessageCategory::Reply,
                dedupe_key: Some(&dedupe),
                body: "Yori test ping: your verified channel is connected and receiving updates.",
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: st.cfg.proactive_cap_per_hour,
            },
            &outbound_gate::DeliveryMeta {
                result_ref: Some(&dedupe),
                part_index: 0,
                notification_created_at: None,
                destination_link_id: Some(&link.id),
                provider_account: &link.provider_account,
            },
            now,
        ) {
            Ok(Some(r)) => r,
            Ok(None) => return err_json(StatusCode::CONFLICT, "Duplicate test ping"),
            Err(e) => return db_err(e),
        };
        // Mark `sending` before synchronous receipt-backed dispatch so outbox dispatcher doesn't race.
        let _ = conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', attempts=attempts+1 WHERE id=?1", [&row.id]);
        row
    };
    let _outcome = crate::channels::dispatch_claimed_row(&st.http, &st.db, &st.cfg, &outbox_row).await;
    let final_row = st.db.lock().ok().and_then(|conn| {
        conn.query_row(&format!("SELECT {} FROM outbox WHERE id=?1", db::OUTBOX_SELECT_COLS), [&outbox_row.id], db::map_outbox).ok()
    });
    st.notify(&tenant.id, "update");
    match final_row {
        Some(row) => json_res!({
            "ok": matches!(row.delivery_state.as_str(), "accepted" | "delivered"),
            "outbox_id": row.id,
            "channel_id": row.channel_id,
            "peer_id": row.peer_id,
            "delivery_state": row.delivery_state,
            "provider_receipt": row.provider_receipt,
            "suppression_reason": row.suppression_reason,
        }),
        None => err_json(StatusCode::INTERNAL_SERVER_ERROR, "Could not verify delivery receipt"),
    }
}

pub(crate) fn carrier_public_url(st: &AppState, tenant: &db::Tenant) -> String {
    if st.cfg.mode == crate::config::Mode::Hub { st.cfg.public_url.trim_end_matches('/').to_string() }
    else { db::effective_public_url(tenant, &st.cfg.public_url) }
}

pub async fn start_delegated_voice_call(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let now = db::now_ms();
    let gate = {
        let conn = lock_db!(st);
        outbound_gate::authorize_proactive_voice_call(&conn, &tenant, st.cfg.proactive_cap_per_hour, now)
    };
    match gate {
        Ok(outbound_gate::GateDecision::Allow) => {}
        Ok(outbound_gate::GateDecision::Defer { next_attempt_at, reason }) => {
            return (StatusCode::TOO_MANY_REQUESTS, Json(json!({ "ok": false, "deferred": true, "reason": reason, "next_attempt_at": next_attempt_at }))).into_response();
        }
        Ok(outbound_gate::GateDecision::Suppress { reason }) => {
            return (StatusCode::FORBIDDEN, Json(json!({ "ok": false, "suppressed": true, "reason": reason }))).into_response();
        }
        Err(e) => return db_err(e),
    }
    let should_dial = match body.get("dial").and_then(|v| v.as_bool()) {
        Some(true) if !st.cfg.twilio.voice_configured() => {
            return bad_req("Twilio Voice is not configured (set TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, and TWILIO_VOICE_FROM or TWILIO_SMS_FROM)");
        }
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
    let call_id = created["call"]["id"].as_str().unwrap_or("").to_string();
    let destination = created["call"]["destination"].as_str().unwrap_or("").to_string();
    if call_id.is_empty() || destination.is_empty() {
        return ok_json(created);
    }
    let public_url = carrier_public_url(&st, &tenant);
    let twiml_url = format!("{public_url}/hooks/twilio/voice/delegated/{call_id}?tenant={}", tenant.id);
    let status_url = format!("{public_url}/hooks/twilio/voice/status/{call_id}?tenant={}", tenant.id);
    match twilio::place_call(&st.http, &st.cfg.twilio, &destination, &twiml_url, &status_url).await {
        Ok(call_sid) => {
            if let Ok((200..=299, _, ev_bytes)) = post_voice_event(
                &kageha,
                &call_id,
                &json!({ "event_id": format!("dial:{call_sid}"), "kind": "dialed", "carrier_leg_id": call_sid }),
            )
            .await
            {
                if let Ok(ev_json) = serde_json::from_slice::<Value>(&ev_bytes) {
                    if ev_json.get("call").is_some() {
                        created["call"] = ev_json["call"].clone();
                    }
                }
            }
            created["dialed"] = json!(true);
            created["carrier_call_sid"] = json!(call_sid);
            st.notify(&tenant.id, "update");
            ok_json(created)
        }
        Err(err) => {
            let _ = post_voice_event(&kageha, &call_id, &json!({ "event_id": format!("dial-fail:{call_id}"), "kind": "terminated", "error": err })).await;
            (StatusCode::BAD_GATEWAY, Json(json!({ "ok": false, "dialed": false, "call_id": call_id, "error": err }))).into_response()
        }
    }
}

/// Initiates an owner takeover bridge on an active delegated Twilio call.
/// Strips caller-supplied verification flags, requires an active unexpired verified phone link
/// (matching `peer_id` only), and never claims `owner_leg_verified: true` from a TwiML submission alone.
pub async fn takeover_voice_call(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(call_id): Path<String>,
    Json(mut body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let kageha = kageha_for(&tenant);
    // Callers can never forge carrier-verified owner leg state.
    if let Some(map) = body.as_object_mut() {
        map.insert("owner_leg_verified".into(), json!(false));
    }
    let mut transfer_error: Option<String> = None;
    let mut transfer_initiated = false;
    if let Some(owner_phone) = trimmed_str(&body, "owner_phone").map(str::to_string) {
        let now = db::now_ms();
        let links = match st.db.lock() {
            Ok(c) => match db::list_verified_links(&c, &tenant.id) {
                Ok(l) => l,
                Err(_) => return err_json(StatusCode::INTERNAL_SERVER_ERROR, "Could not verify owner phone links"),
            },
            Err(_) => return err_json(StatusCode::INTERNAL_SERVER_ERROR, "Database unavailable"),
        };
        let norm = |s: &str| s.chars().filter(|c| c.is_ascii_digit()).collect::<String>();
        let want = norm(&owner_phone);
        let verified_link = (!want.is_empty()).then(|| {
            links.into_iter().find(|l| {
                l.status == "active"
                    && l.revoked_at.is_none()
                    && l.expires_at.is_none_or(|exp| exp > now)
                    && matches!(l.channel_id.as_str(), "linq" | "twilio_sms" | "twilio_whatsapp" | "mac_imessage" | "whatsapp_qr")
                    && norm(&l.peer_id) == want
            })
        }).flatten();
        let Some(verified_link) = verified_link else {
            return err_json(
                StatusCode::FORBIDDEN,
                "owner_phone must match an active, unexpired verified phone channel before bridging a live call",
            );
        };
        // Dial the canonical stored verified peer_id rather than trusting raw caller input.
        let canonical_owner_phone = verified_link.peer_id;
        if st.cfg.twilio.voice_configured() {
            let Some(sid) = fetch_voice_carrier_sid(&kageha, &call_id).await else {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({
                        "ok": false,
                        "transfer_initiated": false,
                        "takeover_completed": false,
                        "error": "Could not resolve active carrier call leg for transfer; call state is uncertain."
                    })),
                )
                    .into_response();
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
                Ok(()) => {
                    transfer_initiated = true;
                }
                Err(e) => {
                    transfer_error = Some(e);
                }
            }
        }
    }
    // If Twilio transfer was initiated successfully, keep takeover pending until carrier join
    // confirmation arrives — do NOT post `owner_leg_verified: false` to Kageha (which interprets
    // that as owner unavailable and schedules an unintended callback).
    if transfer_initiated && transfer_error.is_none() {
        st.notify(&tenant.id, "update");
        return (
            StatusCode::ACCEPTED,
            Json(json!({
                "ok": true,
                "transfer_initiated": true,
                "carrier_join_verified": false,
                "takeover_completed": false,
                "status": "transfer_initiated"
            })),
        )
            .into_response();
    }
    match kageha_proxy_json(&kageha, reqwest::Method::POST, &format!("voice/calls/{call_id}/takeover"), &body).await {
        Ok((status, _, bytes)) => {
            let mut val: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
            val["transfer_initiated"] = json!(transfer_initiated);
            val["carrier_join_verified"] = json!(false);
            if let Some(err) = transfer_error {
                val["transfer_error"] = json!(err);
            }
            st.notify(&tenant.id, "update");
            (StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), Json(val)).into_response()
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
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "ok": false,
                    "terminated": false,
                    "error": "Could not resolve carrier call leg; termination status is uncertain."
                })),
            )
                .into_response();
        };
        if let Err(err) = twilio::terminate_call(&st.http, &st.cfg.twilio, &sid).await {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "terminated": false, "carrier_error": err })),
            )
                .into_response();
        }
    }
    match post_voice_event(&kageha, &call_id, &json!({ "event_id": format!("hangup:{call_id}:{}", db::now_ms()), "kind": "terminated" })).await {
        Ok((status, ct, bytes)) => {
            st.notify(&tenant.id, "update");
            raw_proxy_response(status, ct, None, bytes)
        }
        Err(e) => bad_gw(e),
    }
}

async fn proxy_voice_post(st: &AppState, headers: &HeaderMap, subpath: &str, payload: &Value) -> Response {
    let tenant = require_tenant!(*st, headers);
    match kageha_proxy_json(&kageha_for(&tenant), reqwest::Method::POST, subpath, payload).await {
        Ok((status, ct, bytes)) => { st.notify(&tenant.id, "update"); raw_proxy_response(status, ct, None, bytes) }
        Err(e) => bad_gw(e),
    }
}

pub async fn decide_voice_offer(State(st): State<AppState>, headers: HeaderMap, Path((call_id, offer_id)): Path<(String, String)>, Json(body): Json<Value>) -> Response {
    let Some(approved) = body.get("approved").and_then(Value::as_bool) else { return bad_req("approved boolean is required"); };
    let Some(terms) = trimmed_str(&body, "terms_digest") else { return bad_req("terms_digest is required to confirm exact offer terms"); };
    proxy_voice_post(&st, &headers, &format!("voice/calls/{call_id}/offer/{offer_id}/decide"), &json!({"approved": approved, "terms_digest": terms})).await
}

pub async fn return_voice_control(State(st): State<AppState>, headers: HeaderMap, Path(call_id): Path<String>) -> Response {
    proxy_voice_post(&st, &headers, &format!("voice/calls/{call_id}/return-control"), &json!({})).await
}

pub async fn usage_report(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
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

pub async fn update_owner_preferences(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = require_tenant!(st, headers);
    let preferred_link_id = trimmed_str(&body, "preferred_link_id");
    let conn = lock_db!(st);
    match db::set_preferred_link(&conn, &tenant.id, preferred_link_id) {
        Ok(()) => {
            st.notify(&tenant.id, "update");
            json_res!({ "ok": true, "preferred_link_id": preferred_link_id })
        }
        Err(_) => bad_req("preferred_link_id must reference an active verified channel link"),
    }
}
