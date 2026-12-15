use crate::api::{bearer_token, err_json as json_err, extract_session, record_inbound, spawn_durable_inbound, AppState};
use crate::auth;
use crate::channels::InboundMessage;
use crate::db;
use crate::outbound_gate;
use crate::router;
use axum::body::Bytes;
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

fn public_op_json(op: &db::ProvisioningOpRow) -> Value {
    json!({"id": op.id, "tenant_id": op.tenant_id, "state": op.state, "runtime_version": op.runtime_version,
           "assigned_email": op.assigned_email, "attempts": op.attempts, "last_error": op.last_error,
           "created_at": op.created_at, "updated_at": op.updated_at})
}

pub async fn create_tenant(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let slug = req_str(&body, "slug").to_lowercase();
    let kageha_url = req_str(&body, "kageha_url");
    let managed = st.cfg.mode == crate::config::Mode::Hub
        || st.cfg.kageha_bin.is_some()
        || body["managed"].as_bool().unwrap_or(false);
    if slug.is_empty() || (kageha_url.is_empty() && !managed) {
        return json_err(StatusCode::BAD_REQUEST, "slug and kageha_url are required");
    }
    let status = if kageha_url.is_empty() { "provisioning" } else { "active" };
    let id = format!("ten_{}", uuid::Uuid::new_v4().simple());
    let kageha_token = body["kageha_token"].as_str().unwrap_or("");
    let timezone = body["timezone"].as_str().unwrap_or(&st.cfg.timezone);
    let conn = or_resp!(lock_db(&st));
    if let Err(e) = conn.execute(
        "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, status, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, 22, 8, ?6, ?7)",
        params![id, slug, kageha_url, kageha_token, timezone, status, db::now_ms()],
    ) {
        return json_err(StatusCode::CONFLICT, e.to_string());
    }
    let invite = auth::create_invite(&conn, &id, 7 * 24 * 60 * 60 * 1000).ok();
    let invite_url = invite.as_deref().map(|code| format!("{}/desk/#invite={code}", st.cfg.public_url));
    Json(json!({ "tenant_id": id, "slug": slug, "status": status, "invite_code": invite, "invite_url": invite_url })).into_response()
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
        or_resp!(outbound_gate::mark_accepted(&conn, &row, receipt).map_err(err_500));
    } else {
        let _ = outbound_gate::mark_retry_or_fail(&conn, &row.id, row.attempts, err);
    }
    Json(json!({ "ok": true })).into_response()
}

pub(crate) async fn provision_redeem_for_auth(st: &AppState, code: &str, redeemer_id: &str) -> Result<String, Response> {
    let domain = std::env::var("YORI_MANAGED_EMAIL_DOMAIN").unwrap_or_else(|_| "yori.local".into());
    let claim = {
        let mut conn = lock_db(st)?;
        auth::claim_invite_for_provisioning(&mut conn, code, redeemer_id, env!("CARGO_PKG_VERSION"), &st.cfg.data_dir, &domain)
    };
    let op = match claim {
        Ok(auth::ProvisionClaimOutcome::Created(op) | auth::ProvisionClaimOutcome::IdempotentExisting(op)) => op,
        Ok(auth::ProvisionClaimOutcome::Conflict(msg)) => return Err(json_err(StatusCode::CONFLICT, msg)),
        Ok(auth::ProvisionClaimOutcome::InvalidOrExpired) => return Err(json_err(StatusCode::UNAUTHORIZED, "Invalid or expired invitation code")),
        Err(e) => return Err(json_err(StatusCode::INTERNAL_SERVER_ERROR, e)),
    };
    let (op_id, tenant_id) = (op.id.clone(), op.tenant_id.clone());
    let resp = advance_provisioning_op(st, op, false).await;
    if !resp.status().is_success() { return Err(resp); }
    let consumed = lock_db(st)?.execute(
        "UPDATE tenant_provisioning_ops SET session_issued_at=?1 WHERE id=?2 AND state='active' AND session_issued_at IS NULL",
        params![db::now_ms(), op_id],
    ).map_err(err_500)?;
    if consumed != 1 { return Err(json_err(StatusCode::UNAUTHORIZED, "Invitation code has already been redeemed")); }
    Ok(tenant_id)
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
    #[cfg(test)]
    let simulate_interrupt = body["simulate_interrupt"].as_bool().unwrap_or(false);
    #[cfg(not(test))]
    let simulate_interrupt = false;
    advance_provisioning_op(&st, op, simulate_interrupt).await
}

/// Retries an interrupted or failed provisioning operation idempotently without duplicate allocation.
pub async fn provision_retry(State(st): State<AppState>, headers: HeaderMap, Path(op_id): Path<String>, body: Bytes) -> Response {
    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let retry_tok = headers.get("x-yori-retry-token").and_then(|v| v.to_str().ok()).map(str::trim).filter(|s| !s.is_empty()).or_else(|| opt_str(&parsed, "retry_token"));
    let is_admin = require_admin(&st, &headers).is_ok();
    let op = {
        let conn = or_resp!(lock_db(&st));
        let op = or_resp!(or_resp!(db::get_provisioning_op(&conn, &op_id).map_err(err_500)).ok_or_else(|| json_err(StatusCode::NOT_FOUND, "Provisioning operation not found")));
        if !is_admin && !retry_tok.is_some_and(|t| auth::verify_provision_retry_token(&st.cfg.auth_secret, t, &op.id, &op.invite_code_hash)) {
            return json_err(StatusCode::UNAUTHORIZED, "Valid retry_token or admin credentials required");
        }
        if op.state == "released" { return json_err(StatusCode::CONFLICT, "Provisioning operation has been released and cannot be retried"); }
        let _ = conn.execute("UPDATE tenant_provisioning_ops SET attempts=attempts+1, updated_at=?1 WHERE id=?2", params![db::now_ms(), op.id]);
        op
    };
    advance_provisioning_op(&st, op, false).await
}

async fn advance_provisioning_op(st: &AppState, mut op: db::ProvisioningOpRow, simulate_interrupt: bool) -> Response {
    let lifecycle = st.workers.lifecycle_lock(&op.tenant_id).await;
    let _lifecycle_guard = lifecycle.lock().await;
    if let Ok(conn) = st.db.lock() {
        if let Ok(Some(fresh)) = db::get_provisioning_op(&conn, &op.id) { op = fresh; }
        if db::get_tenant(&conn, &op.tenant_id).ok().flatten().is_some_and(|t| matches!(t.status.as_str(), "suspended" | "teardown")) {
            return json_err(StatusCode::CONFLICT, "Tenant is suspended or torn down and cannot be activated");
        }
    }
    if op.state == "released" { return json_err(StatusCode::CONFLICT, "Provisioning operation has been released and cannot be resumed"); }
    if op.state == "active" {
        return Json(json!({"ok": true, "operation": public_op_json(&op), "tenant_id": op.tenant_id, "assigned_email": op.assigned_email})).into_response();
    }
    let retry_token = || auth::sign_provision_retry_token(&st.cfg.auth_secret, &op.id, &op.invite_code_hash);
    set_op_state_db(&st.db, &op.id, "provisioning", None);
    let worker_path = std::path::Path::new(&op.worker_data_dir);
    if let Err(e) = std::fs::create_dir_all(worker_path.join("kageha")) {
        set_op_state_db(&st.db, &op.id, "failed", Some(&e.to_string()));
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string(), "operation_id": op.id, "retry_token": retry_token()}))).into_response();
    }
    if simulate_interrupt {
        set_op_state_db(&st.db, &op.id, "provisioning", Some("interrupted_mid_setup"));
        op.state = "provisioning".into();
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"ok": false, "interrupted": true, "operation": public_op_json(&op), "retry_url": format!("/api/hub/provision/{}/retry", op.id), "retry_token": retry_token()}))).into_response();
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
        let worker_gw_token = st
            .db
            .lock()
            .ok()
            .and_then(|conn| auth::issue_gateway_token(&conn, &op.tenant_id, "deliver").ok());
        match st
            .workers
            .ensure_worker(&op.tenant_id, worker_path, &st.cfg, worker_gw_token.as_deref())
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
                health = crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token).health_check().await;
            }
            Err(e) => health = Err(e),
        }
    }
    if let Err(e) = health {
        set_op_state_db(&st.db, &op.id, "failed", Some(&e));
        return (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "operation_id": op.id, "state": "failed", "retry_token": retry_token(), "error": format!("Tenant runtime health check failed: {e}")}))).into_response();
    }
    let activation_ok = {
        let conn = or_resp!(lock_db(st));
        if conn.execute("UPDATE tenants SET status='active' WHERE id=?1 AND status IN ('provisioning','active')", [&op.tenant_id]).unwrap_or(0) != 1 {
            Err("Tenant is suspended or torn down and cannot be activated")
        } else if set_op_state(&conn, &op.id, "active", None) == 0 {
            Err("Provisioning operation has been released and cannot be activated")
        } else { Ok(()) }
    };
    if let Err(msg) = activation_ok {
        let _ = st.workers.stop_worker(&op.tenant_id).await;
        return json_err(StatusCode::CONFLICT, msg);
    }
    op.state = "active".into();
    Json(json!({"ok": true, "operation": public_op_json(&op), "tenant_id": op.tenant_id, "assigned_email": op.assigned_email, "worker_spawned": worker_spawned})).into_response()
}

pub async fn issue_tenant_gateway_token(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let conn = or_resp!(lock_db(&st));
    let Some(t) = db::get_tenant(&conn, &tenant_id).ok().flatten() else { return StatusCode::NOT_FOUND.into_response(); };
    if t.status != "active" { return json_err(StatusCode::CONFLICT, "Tenant is not active"); }
    let token = or_resp!(auth::issue_gateway_token(&conn, &tenant_id, "deliver").map_err(err_500));
    Json(json!({"ok": true, "tenant_id": tenant_id, "gateway_token": token})).into_response()
}

pub async fn configure_tenant_allowance(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>, Json(body): Json<Value>) -> Response {
    or_resp!(require_admin(&st, &headers));
    if body.as_object().is_some_and(|o| o.contains_key("personal_fallback_consent")) {
        return json_err(StatusCode::FORBIDDEN, "Operators cannot mutate personal_fallback_consent; only the owner can grant personal-provider fallback consent");
    }
    let tenant = {
        let conn = or_resp!(lock_db(&st));
        match db::get_tenant(&conn, &tenant_id).ok().flatten() { Some(t) => t, None => return StatusCode::NOT_FOUND.into_response() }
    };
    if tenant.kageha_url.trim().is_empty() { return json_err(StatusCode::CONFLICT, "Tenant runtime is not provisioned yet"); }
    match crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token).configure_allowance(&body).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => json_err(StatusCode::BAD_GATEWAY, e),
    }
}

pub async fn list_workers(State(st): State<AppState>, headers: HeaderMap) -> Response {
    or_resp!(require_admin(&st, &headers));
    Json(json!({ "ok": true, "workers": st.workers.list_workers().await })).into_response()
}

pub async fn provision_reap(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let max_age_ms = body["max_age_ms"].as_i64().unwrap_or(30 * 60 * 1000).max(0);
    let now = db::now_ms();
    let cutoff = now - max_age_ms;
    let stop_tenants: Vec<String> = {
        let conn = or_resp!(lock_db(&st));
        let rows: Vec<(String, String)> = or_resp!(conn.prepare("SELECT id, tenant_id FROM tenant_provisioning_ops WHERE state IN ('reserved','provisioning','failed') AND updated_at<=?1").map_err(err_500))
            .query_map([cutoff], |r| Ok((r.get(0)?, r.get(1)?))).ok().map(|it| it.flatten().collect()).unwrap_or_default();
        let mut out = Vec::new();
        for (op_id, tid) in rows {
            if conn.execute("UPDATE tenant_provisioning_ops SET state='released', updated_at=?1 WHERE id=?2 AND state IN ('reserved','provisioning','failed') AND updated_at<=?3", params![now, op_id, cutoff]).unwrap_or(0) == 1 {
                let has_active: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM tenant_provisioning_ops WHERE tenant_id=?1 AND state='active')", [&tid], |r| r.get(0)).unwrap_or(false);
                if !has_active {
                    let _ = conn.execute("UPDATE managed_gateway_tokens SET revoked_at=COALESCE(revoked_at,?1) WHERE tenant_id=?2 AND revoked_at IS NULL", params![now, tid]);
                    out.push(tid);
                }
            }
        }
        out
    };
    let mut stopped_workers = 0usize;
    for tid in &stop_tenants { if st.workers.stop_worker(tid).await { stopped_workers += 1; } }
    Json(json!({"ok": true, "released": stop_tenants.len(), "stopped_workers": stopped_workers})).into_response()
}

pub async fn suspend_tenant(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let lifecycle = st.workers.lifecycle_lock(&tenant_id).await;
    let _lifecycle_guard = lifecycle.lock().await;
    let updated = {
        let conn = or_resp!(lock_db(&st));
        or_resp!(db::set_tenant_status(&conn, &tenant_id, "suspended").map_err(err_500))
    };
    if !updated {
        return StatusCode::NOT_FOUND.into_response();
    }
    crate::api::handoff::revoke_tenant_relays(&tenant_id);
    crate::api::voice_ws::close_tenant_streams(&tenant_id);
    let worker_stopped = st.workers.stop_worker(&tenant_id).await;
    Json(json!({ "ok": true, "tenant_id": tenant_id, "status": "suspended", "worker_stopped": worker_stopped })).into_response()
}

pub async fn teardown_tenant(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    or_resp!(require_admin(&st, &headers));
    let lifecycle = st.workers.lifecycle_lock(&tenant_id).await;
    let _lifecycle_guard = lifecycle.lock().await;
    crate::api::handoff::revoke_tenant_relays(&tenant_id);
    crate::api::voice_ws::close_tenant_streams(&tenant_id);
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
    let reply_ref = opt_str(&body, "in_reply_to_request_id");
    let reply_result_ref = reply_ref.map(|id| format!("gw-reply:{id}"));
    let has_inbound = reply_ref.is_some_and(|rid| {
        conn.query_row(
            "SELECT 1 FROM inbound_requests WHERE id=?1 AND tenant_id=?2 AND channel_id=?3 AND (provider_account=?4 OR provider_account='') AND peer_id=?5 AND received_at>=?6",
            params![rid, auth_tenant_id, channel_id, provider_account, peer_id, now - 15 * 60_000], |_| Ok(()),
        ).is_ok() && !conn.query_row("SELECT EXISTS(SELECT 1 FROM outbox WHERE tenant_id=?1 AND result_ref=?2)", params![auth_tenant_id, format!("gw-reply:{rid}")], |r| r.get::<_, bool>(0)).unwrap_or(true)
    });
    let category = if has_inbound { outbound_gate::MessageCategory::Reply } else {
        match opt_str(&body, "category") {
            Some("reminder") => outbound_gate::MessageCategory::Reminder,
            Some("digest") => outbound_gate::MessageCategory::Digest,
            _ => outbound_gate::MessageCategory::Event,
        }
    };
    let effective_result_ref = if has_inbound { reply_result_ref.as_deref() } else { dedupe_key };
    let (source_due_at, notification_created_at) = (body["source_due_at"].as_i64(), body["notification_created_at"].as_i64());
    match outbound_gate::enqueue_gated_with_meta(
        &conn,
        &outbound_gate::OutboundRequest {
            tenant: &tenant,
            channel_id,
            peer_id,
            thread_id: None,
            category,
            dedupe_key,
            body: text,
            media: &[],
            source_due_at,
            proactive_cap_per_hour: st.cfg.proactive_cap_per_hour,
        },
        &outbound_gate::DeliveryMeta {
            hold_reason: None, message_id: None,
            result_ref: effective_result_ref,
            part_index: 0,
            notification_created_at,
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
    if let Some(obj) = body.as_object() {
        if obj.contains_key("personal_fallback_consent") {
            return json_err(
                StatusCode::FORBIDDEN,
                "Operators cannot mutate personal_fallback_consent; only the owner can grant personal-provider fallback consent",
            );
        }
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
