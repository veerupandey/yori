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

fn json_err(code: StatusCode, msg: impl Into<String>) -> Response {
    (code, Json(json!({ "error": msg.into() }))).into_response()
}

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
        Err(e) => json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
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
        return json_err(StatusCode::BAD_REQUEST, "slug and kageha_url are required");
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
        return json_err(StatusCode::CONFLICT, e.to_string());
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
        Err(e) => json_err(StatusCode::BAD_REQUEST, e.to_string()),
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
        Err(e) => json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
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
    let msg = InboundMessage {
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
            // Never allow an authenticated bridge token to switch to another tenant!
            if link.tenant_id != msg.tenant_id {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({"error": "Cross-tenant bridge routing rejected"})),
                )
                    .into_response();
            }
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

/// Redeems a single-use managed invitation and executes durable, resumable tenant provisioning:
/// `reserved -> provisioning -> healthy -> active` with isolated worker data dir, unique assigned
/// email, and a scoped tenant-bound gateway delivery token.
pub async fn provision_redeem(
    State(st): State<AppState>,
    Json(body): Json<Value>,
) -> Response {
    let code = body["code"].as_str().unwrap_or("").trim();
    let redeemer_id = body["redeemer_id"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("owner");
    if code.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "code is required");
    }
    let email_domain = std::env::var("YORI_MANAGED_EMAIL_DOMAIN")
        .unwrap_or_else(|_| "yori.local".into());
    let claim = {
        let Ok(mut conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        auth::claim_invite_for_provisioning(
            &mut conn,
            code,
            redeemer_id,
            env!("CARGO_PKG_VERSION"),
            &st.cfg.data_dir,
            &email_domain,
        )
    };
    let op = match claim {
        Ok(auth::ProvisionClaimOutcome::Created(op))
        | Ok(auth::ProvisionClaimOutcome::IdempotentExisting(op)) => op,
        Ok(auth::ProvisionClaimOutcome::Conflict(msg)) => return json_err(StatusCode::CONFLICT, msg),
        Ok(auth::ProvisionClaimOutcome::InvalidOrExpired) => {
            return json_err(StatusCode::UNAUTHORIZED, "Invalid or expired invitation code");
        }
        Err(e) => return json_err(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    advance_provisioning_op(&st, op, body["simulate_interrupt"].as_bool().unwrap_or(false)).await
}

/// Retries an interrupted or failed provisioning operation idempotently without duplicate allocation.
pub async fn provision_retry(
    State(st): State<AppState>,
    axum::extract::Path(op_id): axum::extract::Path<String>,
) -> Response {
    let op = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        match db::get_provisioning_op(&conn, &op_id) {
            Ok(Some(o)) => o,
            Ok(None) => return json_err(StatusCode::NOT_FOUND, "Provisioning operation not found"),
            Err(e) => return json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        }
    };
    if let Ok(conn) = st.db.lock() {
        let _ = conn.execute(
            "UPDATE tenant_provisioning_ops SET attempts=attempts+1, updated_at=?1 WHERE id=?2",
            params![db::now_ms(), op.id],
        );
    }
    advance_provisioning_op(&st, op, false).await
}

async fn advance_provisioning_op(
    st: &AppState,
    mut op: db::ProvisioningOpRow,
    simulate_interrupt: bool,
) -> Response {
    if op.state == "active" {
        return Json(json!({
            "ok": true,
            "operation": op,
            "tenant_id": op.tenant_id,
            "assigned_email": op.assigned_email,
        }))
        .into_response();
    }
    // 1. Transition to `provisioning` and create isolated per-tenant storage directory.
    if let Ok(conn) = st.db.lock() {
        let _ = conn.execute(
            "UPDATE tenant_provisioning_ops SET state='provisioning', last_error=NULL, updated_at=?1 WHERE id=?2",
            params![db::now_ms(), op.id],
        );
    }
    let worker_path = std::path::Path::new(&op.worker_data_dir);
    if let Err(e) = std::fs::create_dir_all(worker_path.join("kageha")) {
        if let Ok(conn) = st.db.lock() {
            let _ = conn.execute(
                "UPDATE tenant_provisioning_ops SET state='failed', last_error=?1, updated_at=?2 WHERE id=?3",
                params![e.to_string(), db::now_ms(), op.id],
            );
        }
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string(), "operation_id": op.id})),
        )
            .into_response();
    }
    if simulate_interrupt {
        if let Ok(conn) = st.db.lock() {
            let _ = conn.execute(
                "UPDATE tenant_provisioning_ops SET state='provisioning', last_error='interrupted_mid_setup', updated_at=?1 WHERE id=?2",
                params![db::now_ms(), op.id],
            );
        }
        op.state = "provisioning".into();
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "ok": false,
                "interrupted": true,
                "operation": op,
                "retry_url": format!("/api/hub/provision/{}/retry", op.id),
            })),
        )
            .into_response();
    }

    // 2. Ensure isolated per-tenant Kageha worker is running and healthy before activation.
    let mut tenant = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        match db::get_tenant(&conn, &op.tenant_id).ok().flatten() {
            Some(t) => t,
            None => return json_err(StatusCode::NOT_FOUND, "Tenant not found"),
        }
    };
    let mut health = if !tenant.kageha_url.trim().is_empty() {
        crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token)
            .health_check()
            .await
    } else {
        Err("No tenant runtime URL assigned yet".into())
    };
    let mut worker_spawned = false;
    if health.is_err() && st.cfg.kageha_bin.is_some() {
        match st
            .workers
            .ensure_worker(&op.tenant_id, worker_path, &st.cfg)
            .await
        {
            Ok((url, token)) => {
                if let Ok(conn) = st.db.lock() {
                    let _ = conn.execute(
                        "UPDATE tenants SET kageha_url=?1, kageha_token=?2 WHERE id=?3",
                        params![url, token, op.tenant_id],
                    );
                }
                tenant.kageha_url = url;
                tenant.kageha_token = token;
                worker_spawned = true;
                health = crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token)
                    .health_check()
                    .await;
            }
            Err(spawn_err) => {
                health = Err(spawn_err);
            }
        }
    }
    if let Err(e) = health {
        if let Ok(conn) = st.db.lock() {
            let _ = conn.execute(
                "UPDATE tenant_provisioning_ops SET state='failed', last_error=?1, updated_at=?2 WHERE id=?3",
                params![e, db::now_ms(), op.id],
            );
        }
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "ok": false,
                "operation_id": op.id,
                "state": "failed",
                "error": format!("Tenant runtime health check failed: {e}"),
            })),
        )
            .into_response();
    }

    // 3. Mark healthy -> active and issue a tenant-bound gateway delivery token.
    let gw_token = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        let now = db::now_ms();
        let _ = conn.execute(
            "UPDATE tenant_provisioning_ops SET state='active', last_error=NULL, updated_at=?1 WHERE id=?2",
            params![now, op.id],
        );
        let _ = db::set_tenant_status(&conn, &op.tenant_id, "active");
        auth::issue_gateway_token(&conn, &op.tenant_id, "deliver").ok()
    };
    op.state = "active".into();
    Json(json!({
        "ok": true,
        "operation": op,
        "tenant_id": op.tenant_id,
        "assigned_email": op.assigned_email,
        "worker_spawned": worker_spawned,
        "kageha_url": tenant.kageha_url,
        "gateway_token": gw_token,
    }))
    .into_response()
}

pub async fn list_workers(State(st): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(code) = require_admin(&st, &headers) {
        return code.into_response();
    }
    let workers = st.workers.list_workers().await;
    Json(json!({ "ok": true, "workers": workers })).into_response()
}

/// Releases abandoned reserved/failed provisioning operations past TTL so capacity isn't leaked.
pub async fn provision_reap(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(code) = require_admin(&st, &headers) {
        return code.into_response();
    }
    let max_age_ms = body["max_age_ms"].as_i64().unwrap_or(30 * 60 * 1000).max(0);
    let cutoff = db::now_ms() - max_age_ms;
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let released = conn
        .execute(
            "UPDATE tenant_provisioning_ops SET state='released', updated_at=?1
             WHERE state IN ('reserved', 'failed') AND updated_at <= ?2",
            params![db::now_ms(), cutoff],
        )
        .unwrap_or(0);
    Json(json!({ "ok": true, "released": released })).into_response()
}

/// Pauses inbound/outbound routing for a tenant and stops its managed worker process.
pub async fn suspend_tenant(
    State(st): State<AppState>,
    headers: HeaderMap,
    axum::extract::Path(tenant_id): axum::extract::Path<String>,
) -> Response {
    if let Err(code) = require_admin(&st, &headers) {
        return code.into_response();
    }
    let updated = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        db::set_tenant_status(&conn, &tenant_id, "suspended")
    };
    match updated {
        Ok(true) => {
            let worker_stopped = st.workers.stop_worker(&tenant_id).await;
            Json(json!({
                "ok": true,
                "tenant_id": tenant_id,
                "status": "suspended",
                "worker_stopped": worker_stopped,
            }))
            .into_response()
        }
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

/// Tears down a managed tenant: stops its isolated worker, revokes all links/challenges/tokens, and holds queued sends.
pub async fn teardown_tenant(
    State(st): State<AppState>,
    headers: HeaderMap,
    axum::extract::Path(tenant_id): axum::extract::Path<String>,
) -> Response {
    if let Err(code) = require_admin(&st, &headers) {
        return code.into_response();
    }
    let worker_stopped = st.workers.stop_worker(&tenant_id).await;
    let res = {
        let Ok(mut conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        db::teardown_tenant_access(&mut conn, &tenant_id)
    };
    match res {
        Ok(held_rows) => Json(json!({
            "ok": true,
            "tenant_id": tenant_id,
            "status": "teardown",
            "worker_stopped": worker_stopped,
            "held_outbox_rows": held_rows,
        }))
        .into_response(),
        Err(e) => json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

/// Authenticated, tenant-bound gateway delivery endpoint for isolated workers after their outbound gate.
pub async fn gateway_deliver(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
        .unwrap_or("");
    let auth_tenant_id = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        match auth::verify_gateway_token(&conn, bearer, "deliver") {
            Ok(Some(tid)) => tid,
            Ok(None) => return StatusCode::UNAUTHORIZED.into_response(),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    let claimed_tenant = body["tenant_id"].as_str().unwrap_or(&auth_tenant_id);
    if claimed_tenant != auth_tenant_id {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "Cross-tenant delivery request rejected"})),
        )
            .into_response();
    }
    let channel_id = body["channel_id"].as_str().unwrap_or("").trim();
    let peer_id = body["peer_id"].as_str().unwrap_or("").trim();
    let provider_account = body["provider_account"].as_str().unwrap_or("").trim();
    let link_id = body["destination_link_id"].as_str().map(str::trim).filter(|s| !s.is_empty());
    let text = body["body"].as_str().unwrap_or("");
    let dedupe_key = body["dedupe_key"].as_str().map(str::trim).filter(|s| !s.is_empty());
    if channel_id.is_empty() || peer_id.is_empty() || text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "channel_id, peer_id, and body are required"})),
        )
            .into_response();
    }
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let Some(tenant) = db::get_tenant(&conn, &auth_tenant_id).ok().flatten() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if tenant.status != "active" {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "Tenant routing is paused or torn down"})),
        )
            .into_response();
    }
    let now = db::now_ms();
    // Require an active verified link belonging strictly to THIS tenant AND matching the FULL
    // `(channel_id, provider_account, peer_id)` binding before queuing shared-gateway delivery!
    let link_ok = if let Some(lid) = link_id {
        db::get_verified_link_by_id(&conn, &auth_tenant_id, lid)
            .ok()
            .flatten()
            .is_some_and(|l| {
                l.status == "active"
                    && l.expires_at.is_none_or(|e| e > now)
                    && l.channel_id == channel_id
                    && l.provider_account == provider_account
                    && l.peer_id == peer_id
            })
    } else {
        db::find_active_verified_link(&conn, channel_id, provider_account, peer_id, now)
            .ok()
            .flatten()
            .is_some_and(|l| l.tenant_id == auth_tenant_id)
    };
    if !link_ok {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "Destination channel link is not verified or has been revoked"})),
        )
            .into_response();
    }
    match outbound_gate::enqueue_gated_with_meta(
        &conn,
        &outbound_gate::OutboundRequest {
            tenant: &tenant,
            channel_id,
            peer_id,
            thread_id: None,
            category: outbound_gate::MessageCategory::Reply,
            dedupe_key,
            body: text,
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: st.cfg.proactive_cap_per_hour,
        },
        &outbound_gate::DeliveryMeta {
            result_ref: dedupe_key,
            part_index: 0,
            notification_created_at: None,
            destination_link_id: link_id,
            provider_account,
        },
        now,
    ) {
        Ok(Some(row)) => Json(json!({
            "ok": true,
            "outbox_id": row.id,
            "delivery_state": row.delivery_state,
        }))
        .into_response(),
        Ok(None) => Json(json!({ "ok": true, "deduped": true })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

/// Shared email gateway inbound route: unique `to` address identifies the tenant destination,
/// and `from` sender is verified SEPARATELY against active verified links before executing instructions.
pub async fn shared_email_inbound(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if let Err(code) = require_admin(&st, &headers) {
        return code.into_response();
    }
    let to_addr = body["to"].as_str().unwrap_or("").trim().to_ascii_lowercase();
    let from_addr = body["from"].as_str().unwrap_or("").trim().to_ascii_lowercase();
    let text = body["body"]
        .as_str()
        .or_else(|| body["text"].as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let msg_id = body["message_id"].as_str().map(str::to_string);
    if to_addr.is_empty() || from_addr.is_empty() || text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "to, from, and body are required"})),
        )
            .into_response();
    }
    let tenant = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        match db::get_tenant_by_email(&conn, &to_addr) {
            Ok(Some(t)) if t.status == "active" => t,
            Ok(Some(_)) => {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({"error": "Destination assistant is suspended or torn down"})),
                )
                    .into_response();
            }
            Ok(None) => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({"error": "No assistant matched destination email address"})),
                )
                    .into_response();
            }
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    let msg = InboundMessage {
        tenant_id: tenant.id,
        channel_id: "email".into(),
        peer_id: from_addr.clone(),
        text,
        external_msg_id: msg_id,
        reply_to_external_id: body["in_reply_to"].as_str().map(str::to_string),
        media: vec![],
        received_at: db::now_ms(),
        provider_account: to_addr,
        sender_id: Some(from_addr),
        conversation_kind: "private".into(),
    };
    match router::handle_inbound(st.db.clone(), st.cfg.clone(), st.queues.clone(), msg).await {
        Ok(reply) => Json(json!({ "ok": true, "reply": reply })).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}
