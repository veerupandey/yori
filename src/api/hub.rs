use crate::api::{bearer_token, err_json as json_err, extract_session, record_inbound, spawn_durable_inbound, AppState};
use crate::auth;
use crate::channels::InboundMessage;
use crate::db;
use crate::outbound_gate;
use crate::router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use rusqlite::params;
use serde_json::{json, Value};

macro_rules! or_resp {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(r) => return r,
        }
    };
}

fn err_500(e: impl ToString) -> Response {
    json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

fn lock_db(st: &AppState) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, Response> {
    st.db.lock().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn req_str<'a>(body: &'a Value, key: &str) -> &'a str {
    body[key].as_str().unwrap_or("").trim()
}

fn opt_str<'a>(body: &'a Value, key: &str) -> Option<&'a str> {
    body[key].as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn set_op_state(conn: &rusqlite::Connection, op_id: &str, state: &str, last_error: Option<&str>) -> usize {
    conn.execute(
        "UPDATE tenant_provisioning_ops SET state=?1, last_error=?2, updated_at=?3 WHERE id=?4 AND state != 'released'",
        params![state, last_error, db::now_ms(), op_id],
    )
    .unwrap_or(0)
}

fn set_op_state_db(db: &db::Db, op_id: &str, state: &str, last_error: Option<&str>) {
    if let Ok(conn) = db.lock() {
        set_op_state(&conn, op_id, state, last_error);
    }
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
    // In local mode without explicit admin token, an authenticated owner session is allowed.
    if st.cfg.mode == crate::config::Mode::Local && extract_session(st, headers).is_ok() {
        return Ok(());
    }
    Err(StatusCode::FORBIDDEN.into_response())
}

fn require_bridge(st: &AppState, headers: &HeaderMap) -> Result<String, Response> {
    let bearer = bearer_token(headers).ok_or_else(|| StatusCode::UNAUTHORIZED.into_response())?;
    let conn = lock_db(st)?;
    auth::verify_bridge_token(&conn, bearer)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?
        .ok_or_else(|| StatusCode::UNAUTHORIZED.into_response())
}

pub async fn list_tenants(State(st): State<AppState>, headers: HeaderMap) -> Response {
    or_resp!(require_admin(&st, &headers));
    let conn = or_resp!(lock_db(&st));
    let tenants = or_resp!(db::list_tenants(&conn).map_err(err_500));
    Json(json!({ "tenants": tenants })).into_response()
}

pub async fn create_tenant(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let slug = req_str(&body, "slug").to_lowercase();
    let kageha_url = req_str(&body, "kageha_url");
    if slug.is_empty() || kageha_url.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "slug and kageha_url are required");
    }
    let id = format!("ten_{}", uuid::Uuid::new_v4().simple());
    let kageha_token = body["kageha_token"].as_str().unwrap_or("");
    let timezone = body["timezone"].as_str().unwrap_or(&st.cfg.timezone);
    let conn = or_resp!(lock_db(&st));
    if let Err(e) = conn.execute(
        "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, 22, 8, ?6)",
        params![id, slug, kageha_url, kageha_token, timezone, db::now_ms()],
    ) {
        return json_err(StatusCode::CONFLICT, e.to_string());
    }
    let invite = auth::create_invite(&conn, &id, 7 * 24 * 60 * 60 * 1000).ok();
    let invite_url = invite.as_deref().map(|code| format!("{}/desk/#invite={code}", st.cfg.public_url));
    Json(json!({ "tenant_id": id, "slug": slug, "invite_code": invite, "invite_url": invite_url })).into_response()
}

pub async fn create_invite(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let tenant_id = body["tenant_id"].as_str().unwrap_or(db::DEFAULT_TENANT);
    let ttl_hours = body["ttl_hours"].as_i64().unwrap_or(168).clamp(1, 720);
    let conn = or_resp!(lock_db(&st));
    match auth::create_invite(&conn, tenant_id, ttl_hours * 3_600_000) {
        Ok(code) => Json(json!({
            "invite_code": code,
            "invite_url": format!("{}/desk/#invite={code}", st.cfg.public_url),
        })).into_response(),
        Err(e) => json_err(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

pub async fn issue_bridge_token(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = or_resp!(extract_session(&st, &headers).map_err(IntoResponse::into_response));
    let conn = or_resp!(lock_db(&st));
    let token = or_resp!(auth::issue_bridge_token(&conn, &sess.tenant_id).map_err(err_500));
    Json(json!({ "tenant_id": sess.tenant_id, "bridge_token": token, "hub_url": st.cfg.public_url })).into_response()
}

pub async fn bridge_inbound(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant_id = or_resp!(require_bridge(&st, &headers));
    let (peer_id, text) = (req_str(&body, "peer_id").to_string(), req_str(&body, "text").to_string());
    if peer_id.is_empty() || text.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "peer_id and text required");
    }
    let is_group = body["is_group"].as_bool().unwrap_or(false) || peer_id.contains(";+;");
    let msg = InboundMessage {
        tenant_id,
        channel_id: "mac_imessage".into(),
        sender_id: Some(peer_id.clone()),
        conversation_kind: if is_group { "group" } else { "private" }.into(),
        peer_id,
        text,
        external_msg_id: body["external_msg_id"].as_str().map(str::to_string),
        reply_to_external_id: body["reply_to_external_id"].as_str().map(str::to_string),
        media: body["media"].as_array().cloned().unwrap_or_default(),
        received_at: db::now_ms(),
        provider_account: "bridge".into(),
    };
    let intake = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        if let Ok(Some(link)) = db::find_active_verified_link(
            &conn, &msg.channel_id, &msg.provider_account, &msg.peer_id, db::now_ms(),
        ) {
            // Never allow an authenticated bridge token to switch to another tenant!
            if link.tenant_id != msg.tenant_id {
                return json_err(StatusCode::FORBIDDEN, "Cross-tenant bridge routing rejected");
            }
        }
        or_resp!(record_inbound(&conn, &msg).map_err(IntoResponse::into_response))
    };
    if let db::IntakeOutcome::Created(req_row) = intake {
        spawn_durable_inbound(&st, req_row, msg, false);
    }
    Json(json!({ "accepted": true })).into_response()
}

pub async fn bridge_outbox(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant_id = or_resp!(require_bridge(&st, &headers));
    let conn = or_resp!(lock_db(&st));
    let rows = outbound_gate::claim_due_outbox_with_cap(
        &conn, Some("mac_imessage"), Some(&tenant_id), 20, st.cfg.proactive_cap_per_hour,
    )
    .unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let media: Value = serde_json::from_str(&r.media_json).unwrap_or_else(|_| json!([]));
            json!({ "id": r.id, "peer_id": r.peer_id, "body": r.body, "media": media, "category": r.category })
        })
        .collect();
    Json(json!({ "items": items })).into_response()
}

pub async fn bridge_ack(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant_id = or_resp!(require_bridge(&st, &headers));
    let id = body["id"].as_str().unwrap_or("");
    let ok = body["ok"].as_bool().unwrap_or(false);
    let err = body["error"].as_str().unwrap_or("Mac bridge delivery failed");
    let receipt = body["receipt"].as_str().or_else(|| body["external_msg_id"].as_str());
    let conn = or_resp!(lock_db(&st));
    let Some(row) = conn
        .query_row(
            &format!("SELECT {} FROM outbox WHERE id=?1 AND tenant_id=?2", db::OUTBOX_SELECT_COLS),
            params![id, tenant_id],
            db::map_outbox,
        )
        .ok()
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if ok {
        let _ = outbound_gate::mark_accepted(&conn, &row, receipt);
    } else {
        let _ = outbound_gate::mark_retry_or_fail(&conn, &row.id, row.attempts, err);
    }
    Json(json!({ "ok": true })).into_response()
}

/// Redeems a single-use managed invitation and executes durable, resumable tenant provisioning.
pub async fn provision_redeem(State(st): State<AppState>, Json(body): Json<Value>) -> Response {
    let code = req_str(&body, "code");
    let redeemer_id = opt_str(&body, "redeemer_id").unwrap_or("owner");
    if code.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "code is required");
    }
    let email_domain = std::env::var("YORI_MANAGED_EMAIL_DOMAIN").unwrap_or_else(|_| "yori.local".into());
    let claim = {
        let mut conn = or_resp!(lock_db(&st));
        auth::claim_invite_for_provisioning(
            &mut conn, code, redeemer_id, env!("CARGO_PKG_VERSION"), &st.cfg.data_dir, &email_domain,
        )
    };
    let op = match claim {
        Ok(auth::ProvisionClaimOutcome::Created(op) | auth::ProvisionClaimOutcome::IdempotentExisting(op)) => op,
        Ok(auth::ProvisionClaimOutcome::Conflict(msg)) => return json_err(StatusCode::CONFLICT, msg),
        Ok(auth::ProvisionClaimOutcome::InvalidOrExpired) => {
            return json_err(StatusCode::UNAUTHORIZED, "Invalid or expired invitation code");
        }
        Err(e) => return json_err(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    advance_provisioning_op(&st, op, body["simulate_interrupt"].as_bool().unwrap_or(false)).await
}

/// Retries an interrupted or failed provisioning operation idempotently without duplicate allocation.
pub async fn provision_retry(State(st): State<AppState>, Path(op_id): Path<String>) -> Response {
    let op = {
        let conn = or_resp!(lock_db(&st));
        let op = or_resp!(db::get_provisioning_op(&conn, &op_id).map_err(err_500))
            .ok_or_else(|| json_err(StatusCode::NOT_FOUND, "Provisioning operation not found"));
        let op = or_resp!(op);
        if op.state == "released" {
            return json_err(StatusCode::CONFLICT, "Provisioning operation has been released and cannot be retried");
        }
        let _ = conn.execute(
            "UPDATE tenant_provisioning_ops SET attempts=attempts+1, updated_at=?1 WHERE id=?2",
            params![db::now_ms(), op.id],
        );
        op
    };
    advance_provisioning_op(&st, op, false).await
}

async fn advance_provisioning_op(st: &AppState, mut op: db::ProvisioningOpRow, simulate_interrupt: bool) -> Response {
    if op.state == "released" {
        return json_err(StatusCode::CONFLICT, "Provisioning operation has been released and cannot be resumed");
    }
    if op.state == "active" {
        return Json(json!({
            "ok": true, "operation": op, "tenant_id": op.tenant_id, "assigned_email": op.assigned_email,
        })).into_response();
    }
    set_op_state_db(&st.db, &op.id, "provisioning", None);
    let worker_path = std::path::Path::new(&op.worker_data_dir);
    if let Err(e) = std::fs::create_dir_all(worker_path.join("kageha")) {
        set_op_state_db(&st.db, &op.id, "failed", Some(&e.to_string()));
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string(), "operation_id": op.id }))).into_response();
    }
    if simulate_interrupt {
        set_op_state_db(&st.db, &op.id, "provisioning", Some("interrupted_mid_setup"));
        op.state = "provisioning".into();
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "ok": false,
                "interrupted": true,
                "operation": op,
                "retry_url": format!("/api/hub/provision/{}/retry", op.id),
            })),
        ).into_response();
    }
    let mut tenant = {
        let conn = or_resp!(lock_db(st));
        match db::get_tenant(&conn, &op.tenant_id).ok().flatten() {
            Some(t) => t,
            None => return json_err(StatusCode::NOT_FOUND, "Tenant not found"),
        }
    };
    let mut health = if !tenant.kageha_url.trim().is_empty() {
        crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token).health_check().await
    } else {
        Err("No tenant runtime URL assigned yet".into())
    };
    let mut worker_spawned = false;
    if health.is_err() && st.cfg.kageha_bin.is_some() {
        match st.workers.ensure_worker(&op.tenant_id, worker_path, &st.cfg).await {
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
                health = crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token).health_check().await;
            }
            Err(e) => health = Err(e),
        }
    }
    if let Err(e) = health {
        set_op_state_db(&st.db, &op.id, "failed", Some(&e));
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "ok": false,
                "operation_id": op.id,
                "state": "failed",
                "error": format!("Tenant runtime health check failed: {e}"),
            })),
        ).into_response();
    }
    let gw_token = {
        let conn = or_resp!(lock_db(st));
        if set_op_state(&conn, &op.id, "active", None) == 0 {
            return json_err(StatusCode::CONFLICT, "Provisioning operation has been released and cannot be activated");
        }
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
    })).into_response()
}

pub async fn list_workers(State(st): State<AppState>, headers: HeaderMap) -> Response {
    or_resp!(require_admin(&st, &headers));
    Json(json!({ "ok": true, "workers": st.workers.list_workers().await })).into_response()
}

pub async fn provision_reap(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let max_age_ms = body["max_age_ms"].as_i64().unwrap_or(30 * 60 * 1000).max(0);
    let now = db::now_ms();
    let conn = or_resp!(lock_db(&st));
    let released = conn
        .execute(
            "UPDATE tenant_provisioning_ops SET state='released', updated_at=?1
             WHERE state IN ('reserved', 'failed') AND updated_at <= ?2",
            params![now, now - max_age_ms],
        )
        .unwrap_or(0);
    Json(json!({ "ok": true, "released": released })).into_response()
}

pub async fn suspend_tenant(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let updated = {
        let conn = or_resp!(lock_db(&st));
        or_resp!(db::set_tenant_status(&conn, &tenant_id, "suspended").map_err(err_500))
    };
    if !updated {
        return StatusCode::NOT_FOUND.into_response();
    }
    crate::api::handoff::revoke_tenant_relays(&tenant_id);
    let worker_stopped = st.workers.stop_worker(&tenant_id).await;
    Json(json!({ "ok": true, "tenant_id": tenant_id, "status": "suspended", "worker_stopped": worker_stopped })).into_response()
}

pub async fn teardown_tenant(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    or_resp!(require_admin(&st, &headers));
    crate::api::handoff::revoke_tenant_relays(&tenant_id);
    let worker_stopped = st.workers.stop_worker(&tenant_id).await;
    let held_rows = {
        let mut conn = or_resp!(lock_db(&st));
        or_resp!(db::teardown_tenant_access(&mut conn, &tenant_id).map_err(err_500))
    };
    Json(json!({
        "ok": true,
        "tenant_id": tenant_id,
        "status": "teardown",
        "worker_stopped": worker_stopped,
        "held_outbox_rows": held_rows,
    })).into_response()
}

/// Authenticated, tenant-bound gateway delivery endpoint for isolated workers after their outbound gate.
pub async fn gateway_deliver(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let bearer = bearer_token(&headers).unwrap_or("");
    let auth_tenant_id = {
        let conn = or_resp!(lock_db(&st));
        match auth::verify_gateway_token(&conn, bearer, "deliver") {
            Ok(Some(tid)) => tid,
            Ok(None) => return StatusCode::UNAUTHORIZED.into_response(),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    if body["tenant_id"].as_str().unwrap_or(&auth_tenant_id) != auth_tenant_id {
        return json_err(StatusCode::FORBIDDEN, "Cross-tenant delivery request rejected");
    }
    let (channel_id, peer_id, provider_account) = (
        req_str(&body, "channel_id"), req_str(&body, "peer_id"), req_str(&body, "provider_account"),
    );
    let (link_id, dedupe_key) = (opt_str(&body, "destination_link_id"), opt_str(&body, "dedupe_key"));
    let text = body["body"].as_str().unwrap_or("");
    if channel_id.is_empty() || peer_id.is_empty() || text.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "channel_id, peer_id, and body are required");
    }
    let conn = or_resp!(lock_db(&st));
    let Some(tenant) = db::get_tenant(&conn, &auth_tenant_id).ok().flatten() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if tenant.status != "active" {
        return json_err(StatusCode::FORBIDDEN, "Tenant routing is paused or torn down");
    }
    let now = db::now_ms();
    // Require an active verified link belonging strictly to THIS tenant AND matching the FULL
    // `(channel_id, provider_account, peer_id)` binding before queuing shared-gateway delivery.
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
        return json_err(StatusCode::FORBIDDEN, "Destination channel link is not verified or has been revoked");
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
        Ok(Some(row)) => Json(json!({ "ok": true, "outbox_id": row.id, "delivery_state": row.delivery_state })).into_response(),
        Ok(None) => Json(json!({ "ok": true, "deduped": true })).into_response(),
        Err(e) => err_500(e),
    }
}

pub async fn shared_email_inbound(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let (to_addr, from_addr) = (req_str(&body, "to").to_ascii_lowercase(), req_str(&body, "from").to_ascii_lowercase());
    let text = body["body"].as_str().or_else(|| body["text"].as_str()).unwrap_or("").trim().to_string();
    if to_addr.is_empty() || from_addr.is_empty() || text.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "to, from, and body are required");
    }
    let tenant = {
        let conn = or_resp!(lock_db(&st));
        match db::get_tenant_by_email(&conn, &to_addr) {
            Ok(Some(t)) if t.status == "active" => t,
            Ok(Some(_)) => return json_err(StatusCode::FORBIDDEN, "Destination assistant is suspended or torn down"),
            Ok(None) => return json_err(StatusCode::NOT_FOUND, "No assistant matched destination email address"),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    let msg = InboundMessage {
        tenant_id: tenant.id,
        channel_id: "email".into(),
        peer_id: from_addr.clone(),
        text,
        external_msg_id: body["message_id"].as_str().map(str::to_string),
        reply_to_external_id: body["in_reply_to"].as_str().map(str::to_string),
        media: vec![],
        received_at: db::now_ms(),
        provider_account: to_addr,
        sender_id: Some(from_addr),
        conversation_kind: "private".into(),
    };
    match router::handle_inbound(st.db.clone(), st.cfg.clone(), st.queues.clone(), msg).await {
        Ok(reply) => Json(json!({ "ok": true, "reply": reply })).into_response(),
        Err(e) => json_err(StatusCode::BAD_GATEWAY, e),
    }
}
