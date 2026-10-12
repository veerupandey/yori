use crate::api::{extract_session, AppState};
use crate::auth;
use crate::channels::{linq, mac_messages, telegram, twilio, whatsapp_qr, InboundMessage};
use crate::db::{self, Tenant};
use crate::kageha::KagehaClient;
use crate::outbound_gate::{self, MessageCategory, OutboundRequest};
use crate::proactive;
use crate::router;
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

const MAX_UPLOAD_BYTES: usize = 10 * 1024 * 1024;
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
    let (threads, reminders, events, recent_messages) = {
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
                "SELECT id, thread_id, channel_id, direction, body, created_at FROM messages
                 WHERE tenant_id=?1 ORDER BY created_at DESC LIMIT 40",
            )
            .ok()
            .and_then(|mut s| {
                s.query_map([&tenant.id], |r| {
                    Ok(json!({
                        "id": r.get::<_, String>(0)?,
                        "thread_id": r.get::<_, String>(1)?,
                        "channel_id": r.get::<_, String>(2)?,
                        "direction": r.get::<_, String>(3)?,
                        "body": r.get::<_, String>(4)?,
                        "created_at": r.get::<_, i64>(5)?,
                    }))
                })
                .ok()
                .map(|rows| rows.flatten().collect())
            })
            .unwrap_or_default();
        (threads, reminders, events, recent_messages)
    };

    Json(json!({
        "tenant": {
            "id": tenant.id,
            "slug": tenant.slug,
            "timezone": tenant.timezone,
            "quiet_start": tenant.quiet_start,
            "quiet_end": tenant.quiet_end,
            "digest_hour": tenant.digest_hour,
            "kageha_url": tenant.kageha_url,
        },
        "mode": st.cfg.mode,
        "threads": threads,
        "reminders": reminders,
        "events": events,
        "messages": recent_messages,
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
    let msg = InboundMessage {
        tenant_id: tenant.id,
        channel_id: "desk".into(),
        peer_id: "owner".into(),
        text,
        external_msg_id: None,
        reply_to_external_id: body["reply_to"].as_str().map(str::to_string),
        media: body["media"].as_array().cloned().unwrap_or_default(),
        received_at: db::now_ms(),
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
            if let Some(tid) = thread_id {
                if let Ok(conn) = st.db.lock() {
                    let _ = db::update_thread_state(&conn, tid, "working", None, None);
                }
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
    Json(body): Json<Value>,
) -> Response {
    let tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    match kageha.put_owner_profile(&body).await {
        Ok(v) => Json(v).into_response(),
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
    let _tenant = match tenant_for(&st, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let wa = whatsapp_qr::status(&st.http, &st.cfg.whatsapp_qr).await;
    Json(json!({
        "channels": {
            "mac_imessage": { "configured": true, "mode": "bridge" },
            "linq": { "configured": st.cfg.linq.api_token.is_some() },
            "telegram": { "configured": st.cfg.telegram.bot_token.is_some(), "polling": st.cfg.telegram.poll },
            "twilio_sms": { "configured": st.cfg.twilio.account_sid.is_some() && st.cfg.twilio.sms_from.is_some() },
            "twilio_whatsapp": { "configured": st.cfg.twilio.account_sid.is_some() && st.cfg.twilio.whatsapp_from.is_some() },
            "whatsapp_qr": wa,
        }
    }))
    .into_response()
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
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if let Err(e) = conn.execute(
        "UPDATE tenants SET timezone=?1, quiet_start=?2, quiet_end=?3, digest_hour=?4 WHERE id=?5",
        params![tz, qs, qe, digest_hour, tenant.id],
    ) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }
    Json(json!({
        "ok": true,
        "timezone": tz,
        "quiet_start": qs,
        "quiet_end": qe,
        "digest_hour": digest_hour,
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
        let mime_type = field
            .content_type()
            .unwrap_or("application/octet-stream")
            .to_string();
        let bytes = match field.bytes().await {
            Ok(b) if b.len() <= MAX_UPLOAD_BYTES => b,
            Ok(_) => {
                return (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    Json(json!({ "error": "File exceeds 10 MB limit" })),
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
    let disp = format!("attachment; filename=\"{}\"", filename.replace('"', ""));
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
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    let (gmail, cal, drive, github, mcp, models) = tokio::join!(
        kageha.integration_status("gmail"),
        kageha.integration_status("google-calendar"),
        kageha.integration_status("google-drive"),
        kageha.integration_status("github"),
        kageha.list_mcp(),
        kageha.list_models(),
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
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    Json(json!({
        "providers": {
            "gmail": summarize(gmail),
            "google-calendar": summarize(cal),
            "google-drive": summarize(drive),
            "github": summarize(github),
        },
        "mcp": mcp.unwrap_or_else(|_| json!({ "servers": [] })),
        "models": {
            "default": models_json["default"],
            "ready": ready_models,
        }
    }))
    .into_response()
}

pub fn allowed_kageha_proxy_path(subpath: &str) -> bool {
    let clean = subpath.trim_start_matches('/');
    if clean.contains("..") || clean.contains('\\') {
        return false;
    }
    clean == "mcp"
        || clean.starts_with("mcp/")
        || clean == "models"
        || clean.starts_with("models/")
        || clean == "provider-setup"
        || clean.starts_with("provider-setup/")
        || clean.starts_with("integrations/")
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
    let res = match channel {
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
                telegram::send(&st.http, &st.cfg.telegram, &chat, ping, &[]).await
            }
        }
        "linq" => {
            if target.is_empty() {
                Err("Specify a phone number or Linq chat_id in `to`".into())
            } else {
                linq::send(&st.http, &st.cfg.linq, target, ping, &[]).await
            }
        }
        "twilio_sms" => {
            if target.is_empty() {
                Err("Specify a destination phone number in `to`".into())
            } else {
                twilio::send(&st.http, &st.cfg.twilio, false, target, ping, &[]).await
            }
        }
        "twilio_whatsapp" => {
            if target.is_empty() {
                Err("Specify a destination WhatsApp number in `to`".into())
            } else {
                twilio::send(&st.http, &st.cfg.twilio, true, target, ping, &[]).await
            }
        }
        "whatsapp_qr" => {
            if target.is_empty() {
                Err("Specify a WhatsApp phone/JID in `to`".into())
            } else {
                whatsapp_qr::send(&st.http, &st.cfg.whatsapp_qr, target, ping, &[]).await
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
                mac_messages::send_local_applescript(&handle, ping, &[]).await
            } else {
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
                .map(|_| ())
                .map_err(|e| e.to_string())
            }
        }
        _ => Err("Unsupported channel (use telegram, linq, twilio_sms, twilio_whatsapp, whatsapp_qr, or mac_imessage)".into()),
    };
    match res {
        Ok(()) => Json(json!({ "ok": true, "channel": channel })).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": e })),
        )
            .into_response(),
    }
}
