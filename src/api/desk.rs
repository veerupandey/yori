use crate::api::{extract_session, AppState};
use crate::channels::{whatsapp_qr, InboundMessage};
use crate::db::{self, Tenant};
use crate::kageha::KagehaClient;
use crate::proactive;
use crate::router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use rusqlite::params;
use serde_json::{json, Value};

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
        Ok(reply) => Json(json!({ "ok": true, "reply": reply })).into_response(),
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
            Ok(json!({
                "token": r.get::<_, String>(0)?,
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
