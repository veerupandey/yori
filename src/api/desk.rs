use crate::api::{extract_session, AppState};
use crate::auth;
use crate::channels::{linq, mac_messages, telegram, twilio, whatsapp_qr, InboundMessage};
use crate::db::{self, Tenant};
use crate::kageha::KagehaClient;
use crate::outbound_gate::{self, MessageCategory, OutboundRequest};
use crate::proactive;
use crate::router;
use crate::turn_runner;
use axum::body::Bytes;
use axum::extract::{Multipart, Path, State};
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use rusqlite::params;
use serde_json::{json, Value};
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

pub async fn event_stream(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = match extract_session(&st, &headers) {
        Ok(s) => s,
        Err(code) => return code.into_response(),
    };
    let mut rx = st.events.subscribe();
    let (tx, mpsc_rx) = tokio::sync::mpsc::channel(32);
    let tenant_id = sess.tenant_id;
    tokio::spawn(async move {
        let _ = tx
            .send(Ok(Event::default().event("ready").data("connected")))
            .await;
        loop {
            match rx.recv().await {
                Ok(ev) if ev.tenant_id == tenant_id => {
                    if tx
                        .send(Ok(Event::default().event(ev.kind).data(ev.kind)))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(_) => {}
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    if tx
                        .send(Ok(Event::default().event("update").data("sync")))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    Sse::new(SseStream(mpsc_rx))
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("ping"),
        )
        .into_response()
}

fn tenant_for(st: &AppState, headers: &HeaderMap) -> Result<Tenant, Response> {
    let sess = extract_session(st, headers).map_err(|s| s.into_response())?;
    let conn = st
        .db
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    db::get_tenant(&conn, &sess.tenant_id)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?
        .ok_or_else(|| StatusCode::NOT_FOUND.into_response())
}

pub async fn overview(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let (threads, reminders, events, recent_messages, pending_decisions, deliveries, links, preferred_link_id) = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        let threads = db::list_threads_for_tenant(&conn, &tenant.id, 30).unwrap_or_default();
        let reminders: Vec<Value> = conn
            .prepare(
                "SELECT id, title, due_at, status, channel_id FROM reminders
                 WHERE tenant_id=?1 ORDER BY due_at ASC LIMIT 30",
            )
            .ok()
            .and_then(|mut s| {
                s.query_map([&tenant.id], |r| {
                    Ok(json!({
                        "id": r.get::<_, String>(0)?,
                        "title": r.get::<_, String>(1)?,
                        "due_at": r.get::<_, i64>(2)?,
                        "status": r.get::<_, String>(3)?,
                        "channel_id": r.get::<_, String>(4)?,
                    }))
                })
                .ok()
                .map(|rows| rows.flatten().collect())
            })
            .unwrap_or_default();
        let events: Vec<Value> = conn
            .prepare(
                "SELECT id, title, start_at, timezone, location, status FROM event_follows
                 WHERE tenant_id=?1 AND status='active' ORDER BY start_at ASC LIMIT 20",
            )
            .ok()
            .and_then(|mut s| {
                s.query_map([&tenant.id], |r| {
                    Ok(json!({
                        "id": r.get::<_, String>(0)?,
                        "title": r.get::<_, String>(1)?,
                        "start_at": r.get::<_, i64>(2)?,
                        "timezone": r.get::<_, String>(3)?,
                        "location": r.get::<_, Option<String>>(4)?,
                        "status": r.get::<_, String>(5)?,
                    }))
                })
                .ok()
                .map(|rows| rows.flatten().collect())
            })
            .unwrap_or_default();
        let recent_messages: Vec<Value> = conn
            .prepare(
                "SELECT id, thread_id, channel_id, direction, body, media_json, created_at FROM messages
                 WHERE tenant_id=?1 ORDER BY created_at DESC LIMIT 40",
            )
            .ok()
            .and_then(|mut s| {
                s.query_map([&tenant.id], |r| {
                    let media_raw = r.get::<_, String>(5).unwrap_or_else(|_| "[]".into());
                    let media: Value = serde_json::from_str(&media_raw).unwrap_or_else(|_| json!([]));
                    Ok(json!({
                        "id": r.get::<_, String>(0)?,
                        "thread_id": r.get::<_, String>(1)?,
                        "channel_id": r.get::<_, String>(2)?,
                        "direction": r.get::<_, String>(3)?,
                        "body": r.get::<_, String>(4)?,
                        "media": media,
                        "created_at": r.get::<_, i64>(6)?,
                    }))
                })
                .ok()
                .map(|rows| rows.flatten().collect())
            })
            .unwrap_or_default();
        let pending_decisions = db::list_pending_decisions(&conn, &tenant.id, None).unwrap_or_default();
        let deliveries: Vec<Value> = conn
            .prepare(
                "SELECT id, thread_id, channel_id, peer_id, category, delivery_state,
                        provider_receipt, suppression_reason, created_at, sent_at, confirmed_at
                 FROM outbox
                 WHERE tenant_id=?1 ORDER BY created_at DESC LIMIT 30",
            )
            .ok()
            .and_then(|mut s| {
                s.query_map([&tenant.id], |r| {
                    Ok(json!({
                        "id": r.get::<_, String>(0)?,
                        "thread_id": r.get::<_, Option<String>>(1)?,
                        "channel_id": r.get::<_, String>(2)?,
                        "peer_id": r.get::<_, String>(3)?,
                        "category": r.get::<_, String>(4)?,
                        "delivery_state": r.get::<_, String>(5)?,
                        "provider_receipt": r.get::<_, Option<String>>(6)?,
                        "suppression_reason": r.get::<_, Option<String>>(7)?,
                        "created_at": r.get::<_, i64>(8)?,
                        "sent_at": r.get::<_, Option<i64>>(9)?,
                        "confirmed_at": r.get::<_, Option<i64>>(10)?,
                    }))
                })
                .ok()
                .map(|rows| rows.flatten().collect())
            })
            .unwrap_or_default();
        let links = db::list_verified_links(&conn, &tenant.id).unwrap_or_default();
        let preferred_link_id = db::get_preferred_link_id(&conn, &tenant.id)
            .ok()
            .flatten();
        (
            threads,
            reminders,
            events,
            recent_messages,
            pending_decisions,
            deliveries,
            links,
            preferred_link_id,
        )
    };

    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    Json(json!({
        "tenant": {
            "id": tenant.id,
            "slug": tenant.slug,
            "timezone": tenant.timezone,
            "quiet_start": tenant.quiet_start,
            "quiet_end": tenant.quiet_end,
            "digest_hour": tenant.digest_hour,
            "autonomy": tenant.autonomy,
            "kageha_url": tenant.kageha_url,
            "public_url": public_url,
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
    }))
    .into_response()
}

pub async fn send_message(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let text = body["text"].as_str().unwrap_or("").trim().to_string();
    if text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "text is required"})),
        )
            .into_response();
    }
    let tid = tenant.id.clone();
    let client_send_id = body["client_send_id"]
        .as_str()
        .or_else(|| body["idempotency_key"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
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
    match router::handle_inbound(st.db.clone(), st.cfg.clone(), st.queues.clone(), msg).await {
        Ok(reply) => {
            st.notify(tid, "update");
            Json(json!({ "ok": true, "reply": reply })).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn decide_approval(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let approval_id = body["approval_id"].as_str().unwrap_or("");
    let decision = body["decision"].as_str().unwrap_or("");
    let session_id = body["session_id"].as_str();
    let thread_id = body["thread_id"].as_str();
    if approval_id.is_empty() || !matches!(decision, "approve" | "deny") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "approval_id and decision (approve|deny) required"})),
        )
            .into_response();
    }
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha
        .submit_approval(approval_id, decision, session_id)
        .await
    {
        Ok(val) => {
            let resumed_thread = thread_id.and_then(|tid| {
                let conn = st.db.lock().ok()?;
                let t = db::get_thread(&conn, tid).ok()??;
                if t.tenant_id != tenant.id {
                    return None;
                }
                let _ = db::resolve_pending_decision(
                    &conn,
                    &tenant.id,
                    &t.kageha_session_id,
                    "approval",
                    approval_id,
                    if decision == "approve" { "approved" } else { "denied" },
                );
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL,
                         lease_owner=NULL, lease_expires_at=0, next_check_at=?1, updated_at=?1
                     WHERE tenant_id=?2 AND thread_id=?3 AND admission_state='waiting'",
                    rusqlite::params![db::now_ms(), tenant.id, tid],
                );
                let _ =
                    db::update_thread_state(&conn, tid, "working", None, t.last_turn_id.as_deref());
                Some(t)
            });
            st.notify(&tenant.id, "update");
            if let Some(t) = resumed_thread {
                let db_c = st.db.clone();
                let cfg_c = st.cfg.clone();
                let ev_c = st.events.clone();
                let tid_owner = tenant.id.clone();
                tokio::spawn(async move {
                    let _ = turn_runner::poll_until_settled(
                        db_c,
                        cfg_c,
                        tenant,
                        kageha,
                        t.clone(),
                        None,
                        t.last_turn_id.clone(),
                        t.last_event_seq,
                    )
                    .await;
                    let _ = ev_c.send(crate::api::DeskEvent {
                        tenant_id: tid_owner,
                        kind: "update",
                    });
                });
            }
            Json(json!({ "ok": true, "result": val })).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn answer_question(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let question_id = body["question_id"].as_str().unwrap_or("").trim();
    let session_id = body["session_id"].as_str().unwrap_or("").trim();
    let thread_id = body["thread_id"].as_str();
    let skip = body["skip"].as_bool().unwrap_or(false);
    let answer = body["answer"].as_str().map(str::trim);
    if question_id.is_empty()
        || session_id.is_empty()
        || (!skip && answer.is_none_or(str::is_empty))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "question_id, session_id, and answer (or skip=true) required"})),
        )
            .into_response();
    }
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha
        .answer_question(session_id, question_id, answer, skip)
        .await
    {
        Ok(val) => {
            let resumed_thread = thread_id.and_then(|tid| {
                let conn = st.db.lock().ok()?;
                let t = db::get_thread(&conn, tid).ok()??;
                if t.tenant_id != tenant.id {
                    return None;
                }
                let _ = db::resolve_pending_decision(
                    &conn,
                    &tenant.id,
                    &t.kageha_session_id,
                    "question",
                    question_id,
                    "resolved",
                );
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL,
                         lease_owner=NULL, lease_expires_at=0, next_check_at=?1, updated_at=?1
                     WHERE tenant_id=?2 AND thread_id=?3 AND admission_state='waiting'",
                    rusqlite::params![db::now_ms(), tenant.id, tid],
                );
                let _ =
                    db::update_thread_state(&conn, tid, "working", None, t.last_turn_id.as_deref());
                if let Some(ans) = answer.filter(|s| !s.is_empty()) {
                    let _ = db::record_message(
                        &conn,
                        &tenant.id,
                        tid,
                        "desk",
                        None,
                        "in",
                        ans,
                        &[],
                        None,
                    );
                }
                Some(t)
            });
            st.notify(&tenant.id, "update");
            if let Some(t) = resumed_thread {
                let db_c = st.db.clone();
                let cfg_c = st.cfg.clone();
                let ev_c = st.events.clone();
                let tid_owner = tenant.id.clone();
                tokio::spawn(async move {
                    let _ = turn_runner::poll_until_settled(
                        db_c,
                        cfg_c,
                        tenant,
                        kageha,
                        t.clone(),
                        None,
                        t.last_turn_id.clone(),
                        t.last_event_seq,
                    )
                    .await;
                    let _ = ev_c.send(crate::api::DeskEvent {
                        tenant_id: tid_owner,
                        kind: "update",
                    });
                });
            }
            Json(json!({ "ok": true, "result": val })).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn thread_control(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let action = body["action"].as_str().unwrap_or("");
    let thread = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        match db::get_thread(&conn, &id) {
            Ok(Some(t)) if t.tenant_id == tenant.id => t,
            _ => return StatusCode::NOT_FOUND.into_response(),
        }
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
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
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "action must be stop, pause, or resume"})),
            )
                .into_response()
        }
    };
    if let Ok(conn) = st.db.lock() {
        let _ = db::update_thread_state(&conn, &thread.id, next_state, None, None);
    }
    st.notify(&tenant.id, "update");
    Json(json!({ "ok": true, "state": next_state })).into_response()
}

pub async fn get_profile(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha.get_owner_profile().await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn put_profile(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(mut body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    // Optimistic revision check so stale screens after reconnect never silently overwrite newer memory edits.
    let expected_rev = body.get("expected_revision").and_then(|v| v.as_i64());
    let current = kageha.get_owner_profile().await.ok();
    let current_rev = current
        .as_ref()
        .and_then(|v| v.get("profile").unwrap_or(v).get("revision").and_then(|r| r.as_i64()))
        .unwrap_or(0);
    if let Some(exp) = expected_rev {
        if exp != current_rev {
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
    }
    if let Some(obj) = body.as_object_mut() {
        obj.remove("expected_revision");
        obj.insert("revision".into(), json!(current_rev + 1));
    }
    match kageha.put_owner_profile(&body).await {
        Ok(v) => {
            st.notify(&tenant.id, "update");
            Json(v).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn delete_profile(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha.delete_owner_profile().await {
        Ok(()) => Json(json!({ "deleted": true })).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn list_reminders(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut stmt = match conn.prepare(
        "SELECT id, channel_id, peer_id, title, due_at, status, created_at
         FROM reminders WHERE tenant_id=?1 ORDER BY due_at ASC LIMIT 100",
    ) {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };
    let items: Vec<Value> = stmt
        .query_map([&tenant.id], |r| {
            Ok(json!({
                "id": r.get::<_, String>(0)?,
                "channel_id": r.get::<_, String>(1)?,
                "peer_id": r.get::<_, String>(2)?,
                "title": r.get::<_, String>(3)?,
                "due_at": r.get::<_, i64>(4)?,
                "status": r.get::<_, String>(5)?,
                "created_at": r.get::<_, i64>(6)?,
            }))
        })
        .ok()
        .map(|rows| rows.flatten().collect())
        .unwrap_or_default();
    Json(json!({ "reminders": items })).into_response()
}

pub async fn create_reminder(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let title = body["title"].as_str().unwrap_or("").trim();
    let due_at = body["due_at"].as_i64().unwrap_or(0);
    if title.is_empty() || due_at <= 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "title and due_at (epoch ms) required"})),
        )
            .into_response();
    }
    let channel_id = body["channel_id"].as_str().unwrap_or("desk");
    let peer_id = body["peer_id"].as_str().unwrap_or("owner");
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    match proactive::create_reminder(&conn, &tenant.id, channel_id, peer_id, None, title, due_at) {
        Ok(rem) => Json(json!({ "reminder": rem })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

pub async fn cancel_reminder(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let changed = conn
        .execute(
            "UPDATE reminders SET status='cancelled' WHERE id=?1 AND tenant_id=?2",
            params![id, tenant.id],
        )
        .unwrap_or(0);
    Json(json!({ "cancelled": changed > 0 })).into_response()
}

pub async fn import_ics(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let ics = body["ics"].as_str().unwrap_or("");
    let channel_id = body["channel_id"].as_str().unwrap_or("desk");
    let peer_id = body["peer_id"].as_str().unwrap_or("owner");
    let parsed = proactive::parse_ics_events(ics, &tenant.timezone);
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut imported = 0;
    for ev in &parsed {
        if proactive::upsert_event_follow(&conn, &tenant.id, channel_id, peer_id, ev).is_ok() {
            imported += 1;
        }
    }
    Json(json!({ "imported": imported })).into_response()
}

pub async fn list_schedules(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha.list_schedules().await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn create_schedule(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha.create_schedule(&body).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn delete_schedule(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha.delete_schedule(&id).await {
        Ok(()) => Json(json!({ "deleted": true })).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn channels_status(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let (linq_cfg, pending_senders) = st
        .db
        .lock()
        .map(|conn| db::resolve_linq_config(&conn, &tenant.id, &st.cfg.linq))
        .unwrap_or_else(|_| (st.cfg.linq.clone(), Vec::new()));
    let wa = whatsapp_qr::status(&st.http, &st.cfg.whatsapp_qr).await;
    Json(json!({
        "public_url": public_url,
        "public_url_is_https": public_url.starts_with("https://"),
        "channels": {
            "mac_imessage": { "configured": true, "local_enabled": st.cfg.mac_messages_local, "mode": if st.cfg.mac_messages_local { "local" } else { "bridge" } },
            "linq": {
                "configured": linq_cfg.api_token.is_some(),
                "has_api_token": linq_cfg.api_token.is_some(),
                "has_webhook_secret": linq_cfg.webhook_secret.is_some(),
                "from_number": linq_cfg.from_number.unwrap_or_default(),
                "allowed_senders": linq_cfg.allowed_senders,
                "pending_senders": pending_senders,
                "webhook_url": format!("{public_url}/hooks/linq"),
            },
            "telegram": { "configured": st.cfg.telegram.bot_token.is_some(), "polling": st.cfg.telegram.poll },
            "twilio_sms": { "configured": st.cfg.twilio.account_sid.is_some() && st.cfg.twilio.sms_from.is_some() },
            "twilio_whatsapp": { "configured": st.cfg.twilio.account_sid.is_some() && st.cfg.twilio.whatsapp_from.is_some() },
            "twilio_voice": { "configured": st.cfg.twilio.voice_configured(), "from": st.cfg.twilio.effective_voice_from().unwrap_or("") },
            "whatsapp_qr": wa,
        }
    }))
    .into_response()
}

pub async fn update_linq_channel(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut saved = db::get_channel_config(&conn, &tenant.id, "linq")
        .ok()
        .flatten()
        .filter(|v| v.is_object())
        .unwrap_or_else(|| json!({}));

    if let Some(tok) = body["api_token"].as_str().map(str::trim) {
        if !tok.is_empty() {
            saved["api_token"] = json!(tok);
        }
    }
    if body["clear_api_token"].as_bool() == Some(true) {
        saved.as_object_mut().map(|m| m.remove("api_token"));
    }
    if let Some(sec) = body["webhook_secret"].as_str().map(str::trim) {
        if !sec.is_empty() {
            saved["webhook_secret"] = json!(sec);
        }
    }
    if body["clear_webhook_secret"].as_bool() == Some(true) {
        saved.as_object_mut().map(|m| m.remove("webhook_secret"));
    }
    if let Some(from) = body["from_number"].as_str() {
        saved["from_number"] = json!(from.trim());
    }
    if let Some(base) = body["api_base"].as_str().map(str::trim) {
        if !base.is_empty() {
            if !(base.starts_with("http://") || base.starts_with("https://")) {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "api_base must start with http:// or https://" })),
                )
                    .into_response();
            }
            saved["api_base"] = json!(base.trim_end_matches('/'));
        }
    }
    if let Some(senders_val) = body.get("allowed_senders") {
        let parsed: Vec<String> = if let Some(arr) = senders_val.as_array() {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                .map(str::to_string)
                .collect()
        } else if let Some(csv) = senders_val.as_str() {
            csv.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        } else {
            Vec::new()
        };
        saved["allowed_senders"] = json!(parsed);
    }

    if let Err(e) = db::upsert_channel_config(&conn, &tenant.id, "linq", &saved) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }
    let (resolved, pending) = db::resolve_linq_config(&conn, &tenant.id, &st.cfg.linq);
    drop(conn);
    st.notify(&tenant.id, "update");
    Json(json!({
        "ok": true,
        "configured": resolved.api_token.is_some(),
        "has_api_token": resolved.api_token.is_some(),
        "has_webhook_secret": resolved.webhook_secret.is_some(),
        "from_number": resolved.from_number.unwrap_or_default(),
        "allowed_senders": resolved.allowed_senders,
        "pending_senders": pending,
    }))
    .into_response()
}

pub async fn resolve_linq_pending(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let sender = body["sender"].as_str().unwrap_or("").trim();
    let action = body["action"].as_str().unwrap_or("");
    if sender.is_empty() || !matches!(action, "approve" | "dismiss") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "sender and action (approve|dismiss) are required" })),
        )
            .into_response();
    }
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    match db::resolve_pending_linq_sender(
        &conn,
        &tenant.id,
        &st.cfg.linq,
        sender,
        action == "approve",
    ) {
        Ok(allowed) => {
            drop(conn);
            st.notify(&tenant.id, "update");
            Json(json!({ "ok": true, "allowed_senders": allowed })).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

pub async fn tunnel_status(State(st): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(r) = tenant_for(&st, &headers) {
        return r;
    }
    Json(st.tunnel.status().await).into_response()
}

pub async fn tunnel_start(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if st.cfg.mode != crate::config::Mode::Local {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Built-in local tunnels are only available in local mode." })),
        )
            .into_response();
    }
    let provider = body["provider"].as_str().unwrap_or("cloudflared_quick");
    let res = match provider {
        "cloudflared_quick" => st.tunnel.start_cloudflared_quick(&st.cfg.bind).await,
        "cloudflared_token" => {
            let token = body["token"].as_str().unwrap_or("");
            let public_url = body["public_url"].as_str().unwrap_or("");
            st.tunnel.start_cloudflared_token(token, public_url).await
        }
        "tailscale_funnel" => {
            let port = st
                .cfg
                .bind
                .rsplit_once(':')
                .and_then(|(_, p)| p.parse::<u16>().ok())
                .unwrap_or(4141);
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
            Json(json!({ "ok": true, "url": url, "tunnel": st.tunnel.status().await }))
                .into_response()
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": e })),
        )
            .into_response(),
    }
}

pub async fn tunnel_stop(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    st.tunnel.stop().await;
    if let Ok(conn) = st.db.lock() {
        let _ = db::set_tenant_public_url(&conn, &tenant.id, None);
    }
    st.notify(&tenant.id, "update");
    Json(json!({ "ok": true, "tunnel": st.tunnel.status().await })).into_response()
}

pub async fn update_tenant_settings(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let tz = body["timezone"].as_str().unwrap_or(&tenant.timezone);
    let qs = body["quiet_start"]
        .as_u64()
        .map(|v| v.min(23) as i64)
        .unwrap_or(tenant.quiet_start as i64);
    let qe = body["quiet_end"]
        .as_u64()
        .map(|v| v.min(23) as i64)
        .unwrap_or(tenant.quiet_end as i64);
    let digest_hour: Option<i64> = if body.get("digest_hour").is_some() {
        body["digest_hour"].as_u64().map(|v| v.min(23) as i64)
    } else {
        tenant.digest_hour.map(|h| h as i64)
    };
    let next_public_url: Option<String> = if let Some(val) = body.get("public_url") {
        let raw = val.as_str().unwrap_or("").trim().trim_end_matches('/');
        if raw.is_empty() {
            None
        } else if raw.starts_with("http://") || raw.starts_with("https://") {
            Some(raw.to_string())
        } else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "public_url must start with http:// or https://" })),
            )
                .into_response();
        }
    } else {
        tenant.public_url.clone()
    };
    let next_autonomy: String = if let Some(val) = body.get("autonomy") {
        let raw = val.as_str().unwrap_or("").trim().to_ascii_lowercase();
        match raw.as_str() {
            "full" | "auto_review" | "ask" => raw,
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "autonomy must be full, auto_review, or ask" })),
                )
                    .into_response();
            }
        }
    } else {
        tenant.autonomy.clone()
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if let Err(e) = conn.execute(
        "UPDATE tenants SET timezone=?1, quiet_start=?2, quiet_end=?3, digest_hour=?4, public_url=?5, autonomy=?6 WHERE id=?7",
        params![tz, qs, qe, digest_hour, next_public_url, next_autonomy, tenant.id],
    ) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }
    drop(conn);
    st.notify(&tenant.id, "update");
    Json(json!({
        "ok": true,
        "timezone": tz,
        "quiet_start": qs,
        "quiet_end": qe,
        "digest_hour": digest_hour,
        "autonomy": next_autonomy,
        "public_url": next_public_url.unwrap_or_else(|| st.cfg.public_url.clone()),
    }))
    .into_response()
}

pub async fn update_kageha_connection(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if st.cfg.mode == crate::config::Mode::Hub {
        let is_admin = st.cfg.admin_token.as_deref().is_some_and(|admin| {
            headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.strip_prefix("Bearer "))
                .is_some_and(|tok| auth::ct_eq(tok.trim().as_bytes(), admin.as_bytes()))
        });
        if !is_admin {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "Only Hub administrators can change tenant Kageha URLs" })),
            )
                .into_response();
        }
    }
    let url = body["kageha_url"]
        .as_str()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .unwrap_or_default();
    if url.is_empty() || !(url.starts_with("http://") || url.starts_with("https://")) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "kageha_url must start with http:// or https://" })),
        )
            .into_response();
    }
    let token = body["kageha_token"]
        .as_str()
        .map(str::trim)
        .unwrap_or(&tenant.kageha_token)
        .to_string();

    let reachable = KagehaClient::new(&url, &token).health_check().await.is_ok();
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if let Err(e) = conn.execute(
        "UPDATE tenants SET kageha_url=?1, kageha_token=?2 WHERE id=?3",
        params![url, token, tenant.id],
    ) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }
    drop(conn);
    st.notify(&tenant.id, "update");
    Json(json!({
        "ok": true,
        "kageha_url": url,
        "kageha_reachable": reachable,
    }))
    .into_response()
}

pub async fn list_files(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut stmt = match conn.prepare(
        "SELECT token, filename, mime_type, size_bytes, expires_at
         FROM media_blobs WHERE tenant_id=?1 ORDER BY expires_at DESC LIMIT 50",
    ) {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    };
    let files: Vec<Value> = stmt
        .query_map([&tenant.id], |r| {
            let token = r.get::<_, String>(0)?;
            Ok(json!({
                "token": token,
                "url": format!("/api/desk/files/{token}"),
                "filename": r.get::<_, String>(1)?,
                "mime_type": r.get::<_, String>(2)?,
                "size_bytes": r.get::<_, i64>(3)?,
                "expires_at": r.get::<_, i64>(4)?,
            }))
        })
        .ok()
        .map(|rows| rows.flatten().collect())
        .unwrap_or_default();
    Json(json!({ "files": files })).into_response()
}

pub async fn upload_file(
    State(st): State<AppState>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let mut uploaded = Vec::new();
    let media_dir = st.cfg.media_dir();
    let _ = std::fs::create_dir_all(&media_dir);

    while let Ok(Some(field)) = multipart.next_field().await {
        let raw_name = field.file_name().unwrap_or("upload.bin").to_string();
        let filename: String = raw_name
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' '))
            .take(120)
            .collect();
        let filename = if filename.trim().is_empty() {
            "upload.bin".to_string()
        } else {
            filename.trim().to_string()
        };
        let raw_mime = field
            .content_type()
            .unwrap_or("application/octet-stream")
            .to_string();
        let mime_type = turn_runner::infer_mime_for_filename(&filename, &raw_mime);
        let bytes = match field.bytes().await {
            Ok(b) if b.len() <= MAX_UPLOAD_BYTES => b,
            Ok(_) => {
                return (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    Json(json!({ "error": "File exceeds 16 MB limit" })),
                )
                    .into_response()
            }
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": e.to_string() })),
                )
                    .into_response()
            }
        };
        if bytes.is_empty() {
            continue;
        }
        let token = format!("fil_{}", auth::random_token(16));
        let disk_path = media_dir.join(&token);
        if let Err(e) = tokio::fs::write(&disk_path, &bytes).await {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
        let expires_at = db::now_ms() + MEDIA_TTL_MS;
        let size_bytes = bytes.len() as i64;
        if let Ok(conn) = st.db.lock() {
            let _ = conn.execute(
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
            );
        }
        uploaded.push(json!({
            "token": token,
            "url": format!("/api/desk/files/{token}"),
            "filename": filename,
            "mime_type": mime_type,
            "size_bytes": size_bytes,
            "expires_at": expires_at,
        }));
    }
    if uploaded.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "No file uploaded" })),
        )
            .into_response();
    }
    st.notify(&tenant.id, "update");
    Json(json!({ "files": uploaded })).into_response()
}

pub async fn download_file(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let row: Option<(String, String, String)> = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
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
    let disp = crate::api::content_disposition(&filename, &mime_type);
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, mime_type),
            (header::CONTENT_DISPOSITION, disp),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_string()),
        ],
        bytes,
    )
        .into_response()
}

pub async fn delete_file(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let path: Option<String> = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        let p = conn
            .query_row(
                "SELECT path FROM media_blobs WHERE token=?1 AND tenant_id=?2",
                params![token, tenant.id],
                |r| r.get(0),
            )
            .ok();
        if p.is_some() {
            let _ = conn.execute(
                "DELETE FROM media_blobs WHERE token=?1 AND tenant_id=?2",
                params![token, tenant.id],
            );
        }
        p
    };
    if let Some(p) = path {
        let _ = tokio::fs::remove_file(p).await;
        st.notify(&tenant.id, "update");
        Json(json!({ "deleted": true })).into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

pub async fn list_integrations(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    let (
        gmail,
        cal,
        drive,
        github,
        linkedin,
        twitter,
        shopify,
        shopify_setup,
        social,
        instagram,
        instagram_setup,
        meta,
        meta_setup,
        email_commands,
        mcp,
        models,
        media_providers,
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
    let summarize = |res: Result<Value, String>| match res {
        Ok(v) => v,
        Err(_) => json!({ "connected": false, "available": false }),
    };
    let models_json = models.unwrap_or_else(|_| json!({ "all": [] }));
    let ready_models: Vec<Value> = models_json["all"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter(|m| m["ready"] == true)
                .map(|m| {
                    json!({
                        "id": m["id"],
                        "display_name": m["display_name"],
                        "provider": m["provider"],
                        "capabilities": m["capabilities"],
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let mut oauth_defaults_available = serde_json::Map::new();
    for key in [
        "gmail",
        "google-calendar",
        "google-drive",
        "instagram",
        "meta",
        "shopify",
        "github",
        "linkedin",
        "twitter",
    ] {
        oauth_defaults_available.insert(
            key.to_string(),
            json!(st.cfg.oauth_defaults.contains_key(key)),
        );
    }

    let integration_callback_base = tenant_integration_base(st.cfg.mode, &public_url, &tenant.id);
    Json(json!({
        "public_url": public_url,
        "integration_callback_base": integration_callback_base,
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
        "shopify_setup": shopify_setup.unwrap_or_else(|_| json!({ "configured": false })),
        "social": social.unwrap_or_else(|_| json!({ "accounts": [] })),
        "instagram": instagram.unwrap_or_else(|_| json!({ "configured": false })),
        "instagram_setup": instagram_setup.unwrap_or_else(|_| json!({ "configured": false })),
        "meta": meta.unwrap_or_else(|_| json!({ "configured": false })),
        "meta_setup": meta_setup.unwrap_or_else(|_| json!({ "configured": false })),
        "email_commands": email_commands.unwrap_or_else(|_| json!({ "state": "unconfigured", "accounts": [] })),
        "mcp": mcp.unwrap_or_else(|_| json!({ "servers": [] })),
        "media_providers": media_providers.unwrap_or_else(|_| json!({})),
        "models": {
            "default": models_json["default"],
            "credentials_locked": models_json["credentials_locked"].as_bool().unwrap_or(false),
            "ready": ready_models,
            "channel_models": st.cfg.channel_models,
        }
    }))
    .into_response()
}

pub async fn apply_oauth_defaults(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(provider): Path<String>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let Some(def) = st.cfg.oauth_defaults.get(&provider) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("No workspace OAuth defaults configured for {provider}") })),
        )
            .into_response();
    };
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let integration_base = tenant_integration_base(st.cfg.mode, &public_url, &tenant.id);
    let redirect_uri = format!("{integration_base}/{provider}/callback");
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    let mut payload = match provider.as_str() {
        "shopify" => json!({
            "client_id": def.client_id,
            "client_secret": def.client_secret,
            "redirect_uri": redirect_uri,
            "api_version": "2026-07",
            "mode": "oauth",
            "scopes": ["read_products", "read_inventory", "read_orders"],
        }),
        "instagram" => json!({
            "client_id": def.client_id,
            "client_secret": def.client_secret,
            "redirect_uri": redirect_uri,
            "api_version": "v25.0",
            "features": ["read", "publish", "comments", "messages", "insights"],
            "webhook_verify_token": def.webhook_verify_token.clone().unwrap_or_default(),
        }),
        "meta" => json!({
            "client_id": def.client_id,
            "client_secret": def.client_secret,
            "config_id": def.config_id.clone().unwrap_or_default(),
            "redirect_uri": redirect_uri,
            "api_version": "v25.0",
            "webhook_verify_token": def.webhook_verify_token.clone().unwrap_or_default(),
        }),
        _ => json!({
            "client_id": def.client_id,
            "client_secret": def.client_secret,
            "redirect_uri": redirect_uri,
        }),
    };
    if provider == "twitter" {
        if let Ok(existing) = kageha.get_json("/api/integrations/twitter/setup", 8).await {
            if let Some(rev) = existing["revision"].as_u64() {
                payload["expected_revision"] = json!(rev);
            }
        }
    }
    let body = serde_json::to_vec(&payload).unwrap_or_default();
    match kageha
        .proxy_raw(
            reqwest::Method::PUT,
            &format!("integrations/{provider}/setup"),
            None,
            body,
            Some("application/json"),
        )
        .await
    {
        Ok((status, ct, _, bytes)) => {
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            if code.is_success() {
                st.notify(&tenant.id, "update");
            }
            let mut builder = Response::builder().status(code);
            if let Some(c) = ct {
                builder = builder.header(header::CONTENT_TYPE, c);
            }
            builder
                .body(axum::body::Body::from(bytes))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

fn has_unsafe_path_chars(clean: &str) -> bool {
    clean.is_empty()
        || clean.contains('\\')
        || clean.contains('%')
        || clean.contains('?')
        || clean.contains('#')
        || clean.chars().any(char::is_control)
        || clean.split('/').any(|seg| seg == "." || seg == "..")
}

pub fn allowed_kageha_proxy_path(subpath: &str) -> bool {
    let clean = subpath.trim_start_matches('/');
    if has_unsafe_path_chars(clean) {
        return false;
    }
    clean == "meta"
        || clean == "mcp"
        || clean.starts_with("mcp/")
        || clean == "models"
        || clean.starts_with("models/")
        || clean == "provider-setup"
        || clean.starts_with("provider-setup/")
        || clean == "email-commands"
        || clean == "integrations"
        || clean.starts_with("integrations/")
        || clean == "permissions"
        || clean == "grants"
        || clean.starts_with("grants/")
        || clean == "responsibilities"
        || clean.starts_with("responsibilities/")
        || clean == "monitoring"
        || clean.starts_with("monitoring/")
        || clean == "continuity"
        || clean.starts_with("continuity/")
        || clean == "allowance"
        || clean.starts_with("allowance/")
        || clean == "voice"
        || clean.starts_with("voice/")
        || clean == "extensions/skills"
        || clean == "media-providers"
        || clean.starts_with("media-providers/")
        || clean == "extensions/skills"
}

pub fn tenant_integration_base(
    mode: crate::config::Mode,
    public_url: &str,
    tenant_id: &str,
) -> String {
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
            "gmail"
                | "google-calendar"
                | "google-drive"
                | "github"
                | "linkedin"
                | "twitter"
                | "instagram"
                | "meta"
                | "shopify",
            "callback",
        ) | (
            &Method::GET,
            "instagram" | "meta",
            "webhook" | "deletion-status"
        ) | (
            &Method::POST,
            "instagram" | "meta",
            "webhook" | "deauthorize" | "delete-data"
        ) | (&Method::POST, "shopify", "webhook")
    )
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
        .and_then(|q| {
            q.split('&')
                .filter_map(|p| p.split_once('='))
                .find(|(k, _)| *k == "tenant")
                .map(|(_, v)| v.to_string())
        })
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
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Public integration path is not allowlisted" })),
        )
            .into_response();
    }
    let tenant = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        match db::get_tenant(&conn, &tenant_id) {
            Ok(Some(t)) => t,
            _ => return StatusCode::NOT_FOUND.into_response(),
        }
    };
    let req_method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(m) => m,
        Err(_) => return StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok());
    let mut forwarded_headers = Vec::new();
    for name in [
        "x-hub-signature-256",
        "x-shopify-hmac-sha256",
        "x-shopify-topic",
        "x-shopify-shop-domain",
        "x-shopify-api-version",
        "x-shopify-webhook-id",
    ] {
        if let Some(val) = headers.get(name).and_then(|v| v.to_str().ok()) {
            forwarded_headers.push((name.to_string(), val.to_string()));
        }
    }
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha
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
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(code);
            if let Some(c) = content_type {
                builder = builder.header(header::CONTENT_TYPE, c);
            }
            if let Some(loc) = location {
                builder = builder.header(header::LOCATION, loc);
            }
            builder
                .body(axum::body::Body::from(bytes))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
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
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    if !allowed_kageha_proxy_path(&subpath) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Kageha proxy path is not allowlisted" })),
        )
            .into_response();
    }
    // Owners may read allowance status via Desk proxy, but cannot mutate managed allowance limits!
    let clean_sub = subpath.trim_start_matches('/');
    if (clean_sub == "allowance" || clean_sub.starts_with("allowance/")) && method != Method::GET {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Managed allowance mutations are restricted to Hub administration" })),
        )
            .into_response();
    }
    let req_method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(m) => m,
        Err(_) => return StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok());
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha
        .proxy_raw(req_method, &subpath, uri.query(), body.to_vec(), ct)
        .await
    {
        Ok((status, content_type, location, bytes)) => {
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut builder = Response::builder().status(code);
            if let Some(c) = content_type {
                builder = builder.header(header::CONTENT_TYPE, c);
            }
            if let Some(loc) = location {
                builder = builder.header(header::LOCATION, loc);
            }
            builder
                .body(axum::body::Body::from(bytes))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn test_channel(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let channel = body["channel"].as_str().unwrap_or("");
    let target = body["to"].as_str().unwrap_or("").trim();
    let ping = "Yori test ping — your channel is connected and working.";
    let mut delivery_status = "accepted";
    let mut delivery_message = format!("Test ping accepted by {channel}.");
    let res: Result<Option<String>, String> = match channel {
        "telegram" => {
            let chat = if !target.is_empty() {
                target.to_string()
            } else {
                st.cfg
                    .telegram
                    .allowed_chat_ids
                    .first()
                    .cloned()
                    .unwrap_or_default()
            };
            if chat.is_empty() {
                Err("Specify a Telegram chat ID or set TELEGRAM_ALLOWED_CHAT_IDS".into())
            } else {
                telegram::send(&st.http, &st.cfg.telegram, &chat, ping, &[])
                    .await
                    .map_err(|e| e.into_message())
            }
        }
        "linq" => {
            if target.is_empty() {
                Err("Specify a phone number or Linq chat_id in `to`".into())
            } else {
                let linq_cfg = st
                    .db
                    .lock()
                    .map(|conn| db::resolve_linq_config(&conn, &tenant.id, &st.cfg.linq).0)
                    .unwrap_or_else(|_| st.cfg.linq.clone());
                linq::send(&st.http, &linq_cfg, target, ping, &[])
                    .await
                    .map_err(|e| e.into_message())
            }
        }
        "twilio_sms" => {
            if target.is_empty() {
                Err("Specify a destination phone number in `to`".into())
            } else {
                twilio::send(&st.http, &st.cfg.twilio, false, target, ping, &[])
                    .await
                    .map_err(|e| e.into_message())
            }
        }
        "twilio_whatsapp" => {
            if target.is_empty() {
                Err("Specify a destination WhatsApp number in `to`".into())
            } else {
                twilio::send(&st.http, &st.cfg.twilio, true, target, ping, &[])
                    .await
                    .map_err(|e| e.into_message())
            }
        }
        "whatsapp_qr" => {
            if target.is_empty() {
                Err("Specify a WhatsApp phone/JID in `to`".into())
            } else {
                whatsapp_qr::send(&st.http, &st.cfg.whatsapp_qr, target, ping, &[])
                    .await
                    .map_err(|e| e.into_message())
            }
        }
        "mac_imessage" => {
            let handle = if !target.is_empty() {
                target.to_string()
            } else {
                st.cfg.mac_allowed_handle.clone().unwrap_or_default()
            };
            if handle.is_empty() {
                Err("Specify an iMessage handle in `to` or set YORI_MAC_ALLOWED_HANDLE".into())
            } else if st.cfg.mac_messages_local {
                mac_messages::send_local_applescript(&handle, ping, &[])
                    .await
                    .map(|()| None)
            } else {
                delivery_status = "queued";
                delivery_message =
                    "Test ping queued in outbox for `yori mac-bridge` delivery (not yet delivered)."
                        .to_string();
                let Ok(conn) = st.db.lock() else {
                    return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                };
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
        Ok(receipt) => Json(json!({
            "ok": true,
            "channel": channel,
            "status": delivery_status,
            "receipt": receipt,
            "message": delivery_message,
        }))
        .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": e })),
        )
            .into_response(),
    }
}

pub async fn list_channel_links(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let links = db::list_verified_links(&conn, &tenant.id).unwrap_or_default();
    let preferred_link_id = db::get_preferred_link_id(&conn, &tenant.id)
        .ok()
        .flatten();
    Json(json!({
        "ok": true,
        "links": links,
        "preferred_link_id": preferred_link_id,
    }))
    .into_response()
}

pub async fn issue_channel_link_challenge(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let channel_id = body["channel_id"].as_str().unwrap_or("").trim();
    let provider_account = body["provider_account"].as_str().unwrap_or("").trim();
    let peer_id = body["peer_id"].as_str().unwrap_or("").trim();
    let conversation_kind = body["conversation_kind"].as_str().unwrap_or("private").trim();
    let ttl_ms = body["ttl_ms"]
        .as_i64()
        .unwrap_or(crate::auth::LINK_CHALLENGE_TTL_MS);
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    match crate::auth::issue_channel_link_challenge(
        &conn,
        &st.cfg.auth_secret,
        &tenant.id,
        channel_id,
        provider_account,
        peer_id,
        conversation_kind,
        "owner",
        ttl_ms,
    ) {
        Ok((code, expires_at)) => Json(json!({
            "ok": true,
            "code": code,
            "expires_at": expires_at,
            "instruction": format!("Send `verify {code}` from your private {channel_id} chat to complete linking."),
        }))
        .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e }))).into_response(),
    }
}

pub async fn revoke_channel_link(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(link_id): Path<String>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let Ok(mut conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    match crate::auth::revoke_channel_link(&mut conn, &tenant.id, &link_id) {
        Ok(true) => {
            st.notify(&tenant.id, "update");
            Json(json!({ "ok": true, "revoked": true, "id": link_id })).into_response()
        }
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "Channel link not found" })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e })),
        )
            .into_response(),
    }
}

pub async fn test_verified_link(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(link_id): Path<String>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let now = db::now_ms();
    let link = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        match db::get_verified_link_by_id(&conn, &tenant.id, &link_id) {
            Ok(Some(l)) if l.status == "active" && l.expires_at.is_none_or(|e| e > now) => l,
            Ok(_) => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "ok": false, "error": "Active verified channel link not found" })),
                )
                    .into_response();
            }
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    let dedupe = format!("test-ping:{}:{}:{}", tenant.id, link.id, now);
    let outbox_row = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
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
            Ok(None) => {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({ "ok": false, "error": "Duplicate test ping" })),
                )
                    .into_response();
            }
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": e.to_string() })),
                )
                    .into_response();
            }
        };
        // Mark `sending` before synchronous receipt-backed dispatch so outbox dispatcher doesn't race.
        let _ = conn.execute(
            "UPDATE outbox SET delivery_state='sending', status='claimed', attempts=attempts+1 WHERE id=?1",
            [&row.id],
        );
        row
    };
    let _outcome =
        crate::channels::dispatch_claimed_row(&st.http, &st.db, &st.cfg, &outbox_row).await;
    let final_row = st
        .db
        .lock()
        .ok()
        .and_then(|conn| {
            conn.query_row(
                &format!("SELECT {} FROM outbox WHERE id=?1", db::OUTBOX_SELECT_COLS),
                [&outbox_row.id],
                db::map_outbox,
            )
            .ok()
        });
    st.notify(&tenant.id, "update");
    match final_row {
        Some(row) => Json(json!({
            "ok": matches!(row.delivery_state.as_str(), "accepted" | "delivered"),
            "outbox_id": row.id,
            "channel_id": row.channel_id,
            "peer_id": row.peer_id,
            "delivery_state": row.delivery_state,
            "provider_receipt": row.provider_receipt,
            "suppression_reason": row.suppression_reason,
        }))
        .into_response(),
        None => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": "Could not verify delivery receipt" })),
        )
            .into_response(),
    }
}

pub async fn start_delegated_voice_call(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let now = db::now_ms();
    let gate = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        outbound_gate::authorize_proactive_voice_call(
            &conn,
            &tenant,
            st.cfg.proactive_cap_per_hour,
            now,
        )
    };
    match gate {
        Ok(outbound_gate::GateDecision::Allow) => {}
        Ok(outbound_gate::GateDecision::Defer {
            next_attempt_at,
            reason,
        }) => {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({
                    "ok": false,
                    "deferred": true,
                    "reason": reason,
                    "next_attempt_at": next_attempt_at,
                })),
            )
                .into_response();
        }
        Ok(outbound_gate::GateDecision::Suppress { reason }) => {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "ok": false,
                    "suppressed": true,
                    "reason": reason,
                })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": e.to_string() })),
            )
                .into_response();
        }
    }
    let explicit_dial = body.get("dial").and_then(|v| v.as_bool());
    let should_dial = match explicit_dial {
        Some(true) => {
            if !st.cfg.twilio.voice_configured() {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "ok": false,
                        "error": "Twilio Voice is not configured (set TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, and TWILIO_VOICE_FROM or TWILIO_SMS_FROM)",
                    })),
                )
                    .into_response();
            }
            true
        }
        Some(false) => false,
        None => st.cfg.twilio.voice_configured(),
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    let payload = serde_json::to_vec(&body).unwrap_or_default();
    let (status, ct, bytes) = match kageha
        .proxy_raw(
            reqwest::Method::POST,
            "voice/calls",
            None,
            payload,
            Some("application/json"),
        )
        .await
    {
        Ok((s, c, _, b)) => (s, c, b),
        Err(e) => return (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    };
    if !(200..300).contains(&status) || !should_dial {
        let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
        let mut b = Response::builder().status(code);
        if let Some(c) = ct {
            b = b.header(header::CONTENT_TYPE, c);
        }
        return b
            .body(axum::body::Body::from(bytes))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    let mut created: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    let call_id = created["call"]["id"].as_str().unwrap_or("").to_string();
    let destination = created["call"]["destination"]
        .as_str()
        .unwrap_or("")
        .to_string();
    if call_id.is_empty() || destination.is_empty() {
        return Json(created).into_response();
    }
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    let twiml_url = format!(
        "{public_url}/hooks/twilio/voice/delegated/{call_id}?tenant={}",
        tenant.id
    );
    let status_url = format!(
        "{public_url}/hooks/twilio/voice/status/{call_id}?tenant={}",
        tenant.id
    );
    match twilio::place_call(&st.http, &st.cfg.twilio, &destination, &twiml_url, &status_url).await
    {
        Ok(call_sid) => {
            let ev_body = serde_json::to_vec(&json!({
                "event_id": format!("dial:{call_sid}"),
                "kind": "dialed",
                "carrier_leg_id": call_sid,
            }))
            .unwrap_or_default();
            if let Ok((200..=299, _, _, ev_bytes)) = kageha
                .proxy_raw(
                    reqwest::Method::POST,
                    &format!("voice/calls/{call_id}/event"),
                    None,
                    ev_body,
                    Some("application/json"),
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
            Json(created).into_response()
        }
        Err(err) => {
            let term_body = serde_json::to_vec(&json!({
                "event_id": format!("dial-fail:{call_id}"),
                "kind": "terminated",
                "error": err,
            }))
            .unwrap_or_default();
            let _ = kageha
                .proxy_raw(
                    reqwest::Method::POST,
                    &format!("voice/calls/{call_id}/event"),
                    None,
                    term_body,
                    Some("application/json"),
                )
                .await;
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "ok": false,
                    "dialed": false,
                    "call_id": call_id,
                    "error": err,
                })),
            )
                .into_response()
        }
    }
}

/// Bridges an active delegated Twilio call to the verified owner phone and immediately silences Yori
/// in Kageha; if the carrier transfer fails, preserves pending decisions and schedules a callback.
pub async fn takeover_voice_call(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(call_id): Path<String>,
    Json(mut body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    let mut transfer_error: Option<String> = None;
    if let Some(owner_phone) = body["owner_phone"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if st.cfg.twilio.voice_configured() {
            let carrier_sid = kageha
                .proxy_raw(
                    reqwest::Method::GET,
                    &format!("voice/calls/{call_id}"),
                    None,
                    Vec::new(),
                    None,
                )
                .await
                .ok()
                .and_then(|(_, _, _, b)| serde_json::from_slice::<Value>(&b).ok())
                .and_then(|v| {
                    v["call"]["carrier_leg_id"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                });
            if let Some(sid) = carrier_sid {
                let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
                let status_url = format!(
                    "{public_url}/hooks/twilio/voice/status/{call_id}?tenant={}",
                    tenant.id
                );
                let twiml = twilio::voice_twiml_bridge(owner_phone, &status_url);
                match twilio::update_call_twiml(&st.http, &st.cfg.twilio, &sid, &twiml).await {
                    Ok(()) => {
                        body["owner_leg_verified"] = json!(true);
                    }
                    Err(e) => {
                        transfer_error = Some(e);
                        body["owner_leg_verified"] = json!(false);
                    }
                }
            }
        }
    }
    let payload = serde_json::to_vec(&body).unwrap_or_default();
    match kageha
        .proxy_raw(
            reqwest::Method::POST,
            &format!("voice/calls/{call_id}/takeover"),
            None,
            payload,
            Some("application/json"),
        )
        .await
    {
        Ok((status, _, _, bytes)) => {
            let mut val: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
            if let Some(err) = transfer_error {
                val["transfer_error"] = json!(err);
            }
            st.notify(&tenant.id, "update");
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            (code, Json(val)).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

/// Terminates an active delegated voice call at Twilio (when dialed) and records termination in Kageha.
pub async fn hangup_voice_call(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(call_id): Path<String>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    if st.cfg.twilio.voice_configured() {
        if let Ok((200..=299, _, _, bytes)) = kageha
            .proxy_raw(
                reqwest::Method::GET,
                &format!("voice/calls/{call_id}"),
                None,
                Vec::new(),
                None,
            )
            .await
        {
            if let Some(sid) = serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|v| {
                    v["call"]["carrier_leg_id"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
            {
                let _ = twilio::terminate_call(&st.http, &st.cfg.twilio, &sid).await;
            }
        }
    }
    let payload = serde_json::to_vec(&json!({
        "event_id": format!("hangup:{call_id}:{}", db::now_ms()),
        "kind": "terminated",
    }))
    .unwrap_or_default();
    match kageha
        .proxy_raw(
            reqwest::Method::POST,
            &format!("voice/calls/{call_id}/event"),
            None,
            payload,
            Some("application/json"),
        )
        .await
    {
        Ok((status, ct, _, bytes)) => {
            st.notify(&tenant.id, "update");
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut b = Response::builder().status(code);
            if let Some(c) = ct {
                b = b.header(header::CONTENT_TYPE, c);
            }
            b.body(axum::body::Body::from(bytes))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn update_owner_preferences(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let preferred_link_id = body["preferred_link_id"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    match db::set_preferred_link(&conn, &tenant.id, preferred_link_id) {
        Ok(()) => {
            st.notify(&tenant.id, "update");
            Json(json!({ "ok": true, "preferred_link_id": preferred_link_id })).into_response()
        }
        Err(_) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "preferred_link_id must reference an active verified channel link" })),
        )
            .into_response(),
    }
}
