use crate::api::{extract_session, AppState};
use crate::auth;
use crate::channels::InboundMessage;
use crate::db;
use crate::outbound_gate;
use crate::router;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use rusqlite::params;
use serde_json::{json, Value};

fn require_admin(st: &AppState, headers: &HeaderMap) -> Result<(), StatusCode> {
    if let Some(admin) = st.cfg.admin_token.as_deref() {
        let provided = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .map(str::trim)
            .unwrap_or("");
        if auth::ct_eq(admin.as_bytes(), provided.as_bytes()) {
            return Ok(());
        }
        return Err(StatusCode::UNAUTHORIZED);
    }
    // In local mode without explicit admin token, an authenticated owner session is allowed
    if st.cfg.mode == crate::config::Mode::Local && extract_session(st, headers).is_ok() {
        return Ok(());
    }
    Err(StatusCode::FORBIDDEN)
}

fn require_bridge(st: &AppState, headers: &HeaderMap) -> Result<String, StatusCode> {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let conn = st
        .db
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    auth::verify_bridge_token(&conn, bearer)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::UNAUTHORIZED)
}

pub async fn list_tenants(State(st): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(code) = require_admin(&st, &headers) {
        return code.into_response();
    }
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    match db::list_tenants(&conn) {
        Ok(tenants) => Json(json!({ "tenants": tenants })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

pub async fn create_tenant(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(code) = require_admin(&st, &headers) {
        return code.into_response();
    }
    let slug = body["slug"].as_str().unwrap_or("").trim().to_lowercase();
    let kageha_url = body["kageha_url"].as_str().unwrap_or("").trim();
    if slug.is_empty() || kageha_url.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "slug and kageha_url are required"})),
        )
            .into_response();
    }
    let id = format!("ten_{}", uuid::Uuid::new_v4().simple());
    let kageha_token = body["kageha_token"].as_str().unwrap_or("");
    let timezone = body["timezone"].as_str().unwrap_or(&st.cfg.timezone);
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if let Err(e) = conn.execute(
        "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, 22, 8, ?6)",
        params![id, slug, kageha_url, kageha_token, timezone, db::now_ms()],
    ) {
        return (StatusCode::CONFLICT, Json(json!({ "error": e.to_string() }))).into_response();
    }
    let invite = auth::create_invite(&conn, &id, 7 * 24 * 60 * 60 * 1000).ok();
    let invite_url = invite
        .as_deref()
        .map(|code| format!("{}/desk/#invite={code}", st.cfg.public_url));
    Json(json!({
        "tenant_id": id,
        "slug": slug,
        "invite_code": invite,
        "invite_url": invite_url,
    }))
    .into_response()
}

pub async fn create_invite(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(code) = require_admin(&st, &headers) {
        return code.into_response();
    }
    let tenant_id = body["tenant_id"].as_str().unwrap_or(db::DEFAULT_TENANT);
    let ttl_hours = body["ttl_hours"].as_i64().unwrap_or(168).clamp(1, 720);
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    match auth::create_invite(&conn, tenant_id, ttl_hours * 3_600_000) {
        Ok(code) => Json(json!({
            "invite_code": code,
            "invite_url": format!("{}/desk/#invite={code}", st.cfg.public_url),
        }))
        .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

pub async fn issue_bridge_token(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = match extract_session(&st, &headers) {
        Ok(s) => s,
        Err(code) => return code.into_response(),
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    match auth::issue_bridge_token(&conn, &sess.tenant_id) {
        Ok(token) => Json(json!({
            "tenant_id": sess.tenant_id,
            "bridge_token": token,
            "hub_url": st.cfg.public_url,
        }))
        .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

pub async fn bridge_inbound(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant_id = match require_bridge(&st, &headers) {
        Ok(t) => t,
        Err(code) => return code.into_response(),
    };
    let peer_id = body["peer_id"].as_str().unwrap_or("").trim().to_string();
    let text = body["text"].as_str().unwrap_or("").trim().to_string();
    if peer_id.is_empty() || text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "peer_id and text required"})),
        )
            .into_response();
    }
    let conv_kind = if peer_id.contains(";+;") {
        "group".to_string()
    } else {
        "private".to_string()
    };
    let mut msg = InboundMessage {
        tenant_id,
        channel_id: "mac_imessage".into(),
        sender_id: Some(peer_id.clone()),
        peer_id,
        text,
        external_msg_id: body["external_msg_id"].as_str().map(str::to_string),
        reply_to_external_id: body["reply_to_external_id"].as_str().map(str::to_string),
        media: body["media"].as_array().cloned().unwrap_or_default(),
        received_at: db::now_ms(),
        provider_account: "bridge".into(),
        conversation_kind: conv_kind,
    };
    let intake = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        if let Ok(Some(link)) = db::find_active_verified_link(
            &conn,
            &msg.channel_id,
            &msg.provider_account,
            &msg.peer_id,
            db::now_ms(),
        ) {
            msg.tenant_id = link.tenant_id;
        }
        match db::record_inbound_request_with_meta(
            &conn,
            &msg.tenant_id,
            &msg.channel_id,
            &msg.provider_account,
            &msg.peer_id,
            msg.sender_id.as_deref().unwrap_or(""),
            &msg.conversation_kind,
            msg.external_msg_id.as_deref(),
            &msg.text,
            &msg.media,
            msg.reply_to_external_id.as_deref(),
            msg.received_at,
        ) {
            Ok(outcome) => outcome,
            Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
    };
    if let db::IntakeOutcome::Created(req_row) = intake {
        let db = st.db.clone();
        let cfg = st.cfg.clone();
        let queues = st.queues.clone();
        let events = st.events.clone();
        let tid = msg.tenant_id.clone();
        tokio::spawn(async move {
            let _ = events.send(crate::api::DeskEvent {
                tenant_id: tid.clone(),
                kind: "inbound",
            });
            if let Err(e) = router::handle_durable_inbound(db, cfg, queues, req_row, msg).await {
                eprintln!("Mac bridge inbound error: {e}");
            }
            let _ = events.send(crate::api::DeskEvent {
                tenant_id: tid,
                kind: "update",
            });
        });
    }
    Json(json!({ "accepted": true })).into_response()
}

pub async fn bridge_outbox(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant_id = match require_bridge(&st, &headers) {
        Ok(t) => t,
        Err(code) => return code.into_response(),
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let rows = outbound_gate::claim_due_outbox_with_cap(
        &conn,
        Some("mac_imessage"),
        Some(&tenant_id),
        20,
        st.cfg.proactive_cap_per_hour,
    )
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let media: Value = serde_json::from_str(&r.media_json).unwrap_or_else(|_| json!([]));
            json!({
                "id": r.id,
                "peer_id": r.peer_id,
                "body": r.body,
                "media": media,
                "category": r.category,
            })
        })
        .collect();
    Json(json!({ "items": items })).into_response()
}

pub async fn bridge_ack(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let tenant_id = match require_bridge(&st, &headers) {
        Ok(t) => t,
        Err(code) => return code.into_response(),
    };
    let id = body["id"].as_str().unwrap_or("");
    let ok = body["ok"].as_bool().unwrap_or(false);
    let err = body["error"]
        .as_str()
        .unwrap_or("Mac bridge delivery failed");
    let receipt = body["receipt"]
        .as_str()
        .or_else(|| body["external_msg_id"].as_str());
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let row = conn
        .query_row(
            &format!(
                "SELECT {} FROM outbox WHERE id=?1 AND tenant_id=?2",
                db::OUTBOX_SELECT_COLS
            ),
            params![id, tenant_id],
            db::map_outbox,
        )
        .ok();
    let Some(row) = row else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if ok {
        let _ = outbound_gate::mark_accepted(&conn, &row, receipt);
    } else {
        let _ = outbound_gate::mark_retry_or_fail(&conn, &row.id, row.attempts, err);
    }
    Json(json!({ "ok": true })).into_response()
}
