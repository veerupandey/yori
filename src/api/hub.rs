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

pub(super) fn err_500(e: impl ToString) -> Response { json_err(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()) }
pub(super) fn lock_db(st: &AppState) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, Response> {
    st.db.lock().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
fn req_str<'a>(body: &'a Value, key: &str) -> &'a str { body[key].as_str().unwrap_or("").trim() }
fn opt_str<'a>(body: &'a Value, key: &str) -> Option<&'a str> { body[key].as_str().map(str::trim).filter(|s| !s.is_empty()) }

fn set_op_state(conn: &rusqlite::Connection, op_id: &str, state: &str, last_error: Option<&str>) -> usize {
    conn.execute("UPDATE tenant_provisioning_ops SET state=?1, last_error=?2, updated_at=?3 WHERE id=?4 AND state != 'released'", params![state, last_error, db::now_ms(), op_id]).unwrap_or(0)
}
fn set_op_state_db(db: &db::Db, op_id: &str, state: &str, last_error: Option<&str>) {
    if let Ok(conn) = db.lock() { set_op_state(&conn, op_id, state, last_error); }
}

pub(super) fn require_admin(st: &AppState, headers: &HeaderMap) -> Result<(), Response> {
    if let Some(admin) = st.cfg.admin_token.as_deref() {
        let provided = bearer_token(headers).unwrap_or("");
        return if auth::ct_eq_secret(admin.as_bytes(), provided.as_bytes()) { Ok(()) } else { Err(StatusCode::UNAUTHORIZED.into_response()) };
    }
    if st.cfg.mode == crate::config::Mode::Local && extract_session(st, headers).is_ok() { return Ok(()); }
    Err(StatusCode::FORBIDDEN.into_response())
}

fn require_bridge(st: &AppState, headers: &HeaderMap) -> Result<String, Response> {
    let bearer = bearer_token(headers).ok_or_else(|| StatusCode::UNAUTHORIZED.into_response())?;
    let conn = lock_db(st)?;
    auth::verify_bridge_token(&conn, bearer).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?.ok_or_else(|| StatusCode::UNAUTHORIZED.into_response())
}

pub async fn list_tenants(State(st): State<AppState>, headers: HeaderMap) -> Response {
    try_res!(require_admin(&st, &headers));
    let conn = try_res!(lock_db(&st));
    let tenants = try_res!(db::list_tenants(&conn).map_err(err_500));
    Json(json!({ "tenants": tenants })).into_response()
}

fn public_op_json(op: &db::ProvisioningOpRow) -> Value {
    json!({"id": op.id, "tenant_id": op.tenant_id, "state": op.state, "runtime_version": op.runtime_version,
           "assigned_email": op.assigned_email, "attempts": op.attempts, "last_error": op.last_error,
           "created_at": op.created_at, "updated_at": op.updated_at})
}

pub async fn create_tenant(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    try_res!(require_admin(&st, &headers));
    let slug = req_str(&body, "slug").to_lowercase();
    let kageha_url = req_str(&body, "kageha_url");
    let managed = st.cfg.mode == crate::config::Mode::Hub
        || st.cfg.kageha_bin.is_some()
        || body["managed"].as_bool().unwrap_or(false);
    if slug.is_empty() || (kageha_url.is_empty() && !managed) {
        return json_err(StatusCode::BAD_REQUEST, "slug and kageha_url are required");
    }
    if !kageha_url.is_empty() && !crate::config::is_valid_http_url(kageha_url) {
        return json_err(StatusCode::BAD_REQUEST, "kageha_url must be a valid http:// or https:// URL");
    }
    if !kageha_url.is_empty() && crate::config::url_has_credentials(kageha_url) {
        return json_err(StatusCode::BAD_REQUEST, "Do not embed credentials in kageha_url; use kageha_token instead");
    }
    let status = if kageha_url.is_empty() { "provisioning" } else { "active" };
    let kageha_source = if kageha_url.is_empty() { "managed" } else { "configured" };
    let id = format!("ten_{}", uuid::Uuid::new_v4().simple());
    let kageha_token = body["kageha_token"].as_str().unwrap_or("").trim();
    if st.cfg.mode == crate::config::Mode::Hub && !kageha_url.is_empty() && kageha_token.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "kageha_token is required for configured Hub tenant runtimes");
    }
    let timezone = body["timezone"].as_str().unwrap_or(&st.cfg.timezone);
    let invite_quota = body["invite_quota"]
        .as_u64()
        .map(|v| v.min(1000) as u32)
        .unwrap_or(st.cfg.hub_default_invite_quota);
    let invited_by = opt_str(&body, "invited_by").map(str::to_string);
    let mut conn = try_res!(lock_db(&st));
    if let Some(ref inviter) = invited_by {
        if db::get_tenant(&conn, inviter).ok().flatten().is_none() {
            return json_err(StatusCode::BAD_REQUEST, "invited_by tenant not found");
        }
    }
    if st.cfg.mode == crate::config::Mode::Hub && !kageha_url.is_empty() {
        try_res!(crate::api::desk::check_unique_hub_kageha_endpoint(&conn, &st.cfg, kageha_url, None));
    }
    let tx = try_res!(conn.transaction().map_err(err_500));
    if let Err(e) = tx.execute(
        "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, invite_quota, invited_by_tenant_id, llm_daily_limit, search_daily_limit, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 22, 8, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            id,
            slug,
            kageha_url,
            kageha_token,
            kageha_source,
            timezone,
            status,
            invite_quota as i64,
            invited_by,
            st.cfg.hub_llm_daily_limit as i64,
            st.cfg.hub_search_daily_limit as i64,
            db::now_ms()
        ],
    ) {
        return json_err(StatusCode::CONFLICT, e.to_string());
    }
    let invite = try_res!(auth::create_invite(&tx, &id, crate::config::policy::INVITE_TTL_MS).map_err(err_500));
    try_res!(tx.commit().map_err(err_500));
    let invite_url = format!("{}/desk/#invite={invite}", st.cfg.public_url);
    Json(json!({
        "tenant_id": id, "slug": slug, "status": status,
        "invite_quota": invite_quota, "invited_by": invited_by,
        "invite_code": invite, "invite_url": invite_url
    })).into_response()
}

pub async fn set_tenant_invite_quota(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(tenant_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    try_res!(require_admin(&st, &headers));
    let Some(raw) = body["invite_quota"].as_u64() else {
        return json_err(StatusCode::BAD_REQUEST, "invite_quota must be a non-negative integer");
    };
    if raw > 1000 {
        return json_err(StatusCode::BAD_REQUEST, "invite_quota cannot exceed 1000");
    }
    let conn = try_res!(lock_db(&st));
    match db::set_tenant_invite_quota(&conn, &tenant_id, raw as u32) {
        Ok(Some(t)) => {
            st.notify(&t.id, "update");
            Json(json!({
                "ok": true,
                "tenant_id": t.id,
                "slug": t.slug,
                "invite_quota": t.invite_quota,
                "invites_used": t.invites_used,
                "invites_remaining": t.invite_quota.saturating_sub(t.invites_used),
            })).into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => err_500(e),
    }
}

pub async fn create_invite(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    try_res!(require_admin(&st, &headers));
    let tenant_id = body["tenant_id"].as_str().unwrap_or(db::DEFAULT_TENANT);
    let ttl_hours = body["ttl_hours"].as_i64().unwrap_or(168).clamp(1, 720);
    let conn = try_res!(lock_db(&st));
    match auth::create_invite(&conn, tenant_id, ttl_hours * 3_600_000) {
        Ok(code) => Json(json!({
            "invite_code": code,
            "invite_url": format!("{}/desk/#invite={code}", st.cfg.public_url),
        })).into_response(),
        Err(e) => json_err(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

pub async fn issue_bridge_token(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = try_res!(extract_session(&st, &headers).map_err(IntoResponse::into_response));
    let conn = try_res!(lock_db(&st));
    let token = try_res!(auth::issue_bridge_token(&conn, &sess.tenant_id).map_err(err_500));
    Json(json!({ "tenant_id": sess.tenant_id, "bridge_token": token, "hub_url": st.cfg.public_url })).into_response()
}

pub async fn bridge_inbound(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant_id = try_res!(require_bridge(&st, &headers));
    let (peer_id, text) = (req_str(&body, "peer_id").to_string(), req_str(&body, "text").to_string());
    if peer_id.is_empty() || text.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "peer_id and text required");
    }
    let is_group = body["is_group"].as_bool().unwrap_or(false) || peer_id.contains(";+;");
    let bridge_account = if tenant_id == db::DEFAULT_TENANT { "bridge".to_string() } else { format!("bridge:{tenant_id}") };
    let msg = InboundMessage::new(&tenant_id, "mac_imessage", peer_id.clone(), text)
        .with_ids(body["external_msg_id"].as_str().map(str::to_string),
            body["reply_to_external_id"].as_str().map(str::to_string), Some(peer_id))
        .with_context(bridge_account, body["media"].as_array().cloned().unwrap_or_default(), is_group);
    let intake = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let Ok(tx) = conn.unchecked_transaction() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let Ok(link) = db::find_active_verified_link(
            &tx, &msg.channel_id, &msg.provider_account, &msg.peer_id, db::now_ms(),
        ) else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let active_link_id = match link {
            Some(l) if l.tenant_id != msg.tenant_id => {
                return json_err(StatusCode::FORBIDDEN, "Cross-tenant bridge routing rejected");
            }
            Some(l) => Some(l.id),
            None => None,
        };
        let mut outcome = try_res!(record_inbound(&tx, &msg).map_err(IntoResponse::into_response));
        if let db::IntakeOutcome::Created(ref mut req_row) = outcome {
            if crate::router::finalize_inbound_intake_tx(&tx, req_row, &msg, active_link_id.as_deref()).is_err() {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
        if tx.commit().is_err() {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        outcome
    };
    if let db::IntakeOutcome::Created(req_row) = intake {
        spawn_durable_inbound(&st, req_row, msg, false);
    }
    Json(json!({ "accepted": true })).into_response()
}

pub async fn bridge_outbox(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let tenant_id = try_res!(require_bridge(&st, &headers));
    let rows = outbound_gate::claim_validated(
        &st.db, &st.cfg, 20, st.cfg.proactive_cap_per_hour, true, Some((&tenant_id, bearer_token(&headers).unwrap_or_default())),
    ).await.unwrap_or_default();
    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            let media: Value = serde_json::from_str(&r.media_json).unwrap_or_else(|_| json!([]));
            json!({ "id": r.id, "peer_id": r.peer_id, "body": r.body, "media": media, "category": r.category, "fence": r.fence })
        })
        .collect();
    Json(json!({ "items": items })).into_response()
}

pub async fn bridge_ack(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let tenant_id = try_res!(require_bridge(&st, &headers));
    let id = body["id"].as_str().unwrap_or("");
    let Some(ok) = body["ok"].as_bool() else {
        return json_err(StatusCode::BAD_REQUEST, "Missing ok boolean");
    };
    let err = body["error"].as_str().unwrap_or("Mac bridge delivery failed");
    let Some(req_fence) = body["fence"].as_i64().filter(|&f| f >= 0 && (f & 15) == outbound_gate::FENCE_CLAIMED) else {
        return json_err(StatusCode::BAD_REQUEST, "Missing or invalid claimed outbox fence");
    };
    let receipt = body["receipt"].as_str().or_else(|| body["external_msg_id"].as_str()).map(str::trim).filter(|s| !s.is_empty());
    if ok && receipt.is_none() {
        return json_err(StatusCode::BAD_REQUEST, "Missing delivery receipt");
    }
    let conn = try_res!(lock_db(&st));
    let Some(mut row) = conn
        .query_row(
            &format!("SELECT {} FROM outbox WHERE id=?1 AND tenant_id=?2 AND channel_id='mac_imessage'", db::OUTBOX_SELECT_COLS),
            params![id, tenant_id],
            db::map_outbox,
        )
        .ok()
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    row.fence = req_fence;
    let explicitly_retryable = body["retryable"].as_bool() == Some(true);
    let applied = if ok {
        try_res!(outbound_gate::mark_accepted(&conn, &row, receipt).map_err(err_500))
    } else if explicitly_retryable {
        try_res!(outbound_gate::mark_retry_or_fail_fenced(&conn, &row, row.attempts, err).map_err(err_500))
    } else {
        // Ambiguous negative Mac bridge acks (e.g., attachment failure after text already sent)
        // must never replay the entire row; record honestly as unconfirmed.
        try_res!(outbound_gate::mark_unconfirmed_fenced(&conn, &row, err).map_err(err_500))
    };
    Json(json!({ "ok": true, "applied": applied })).into_response()
}

fn claim_provisioning(st: &AppState, code: &str, redeemer_id: &str) -> Result<db::ProvisioningOpRow, Response> {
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
    Ok(op)
}

pub(crate) async fn provision_redeem_for_auth(st: &AppState, code: &str, redeemer_id: &str) -> Result<String, Response> {
    let op = claim_provisioning(st, code, redeemer_id)?;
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
    let op = try_res!(claim_provisioning(&st, code, redeemer_id));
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
        let conn = try_res!(lock_db(&st));
        let Some(op) = try_res!(db::get_provisioning_op(&conn, &op_id).map_err(err_500)) else {
            return json_err(StatusCode::NOT_FOUND, "Provisioning operation not found");
        };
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
        let conn = try_res!(lock_db(st));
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
    if health.is_err() && st.cfg.kageha_bin.is_some() && tenant.kageha_source != "configured" {
        match ensure_managed_tenant_worker_locked(
            &st.db, &st.workers, &st.cfg, &op.tenant_id, Some(worker_path), &["provisioning", "active"],
        ).await {
            Ok(Some((url, token, spawned))) => {
                tenant.kageha_url = url;
                tenant.kageha_token = token;
                worker_spawned = spawned;
                health = crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token).health_check().await;
            }
            Ok(None) => health = Err("Tenant is no longer eligible for managed worker spawning".into()),
            Err(e) => health = Err(e),
        }
    }
    if let Err(e) = health {
        set_op_state_db(&st.db, &op.id, "failed", Some(&e));
        return (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "operation_id": op.id, "state": "failed", "retry_token": retry_token(), "error": format!("Tenant runtime health check failed: {e}")}))).into_response();
    }
    let activation_ok = {
        let conn = try_res!(lock_db(st));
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
    try_res!(require_admin(&st, &headers));
    let conn = try_res!(lock_db(&st));
    let Some(t) = db::get_tenant(&conn, &tenant_id).ok().flatten() else { return StatusCode::NOT_FOUND.into_response(); };
    if t.status != "active" { return json_err(StatusCode::CONFLICT, "Tenant is not active"); }
    let token = try_res!(auth::issue_gateway_token(&conn, &tenant_id, "deliver").map_err(err_500));
    Json(json!({"ok": true, "tenant_id": tenant_id, "gateway_token": token})).into_response()
}

pub async fn configure_tenant_allowance(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>, Json(body): Json<Value>) -> Response {
    try_res!(require_admin(&st, &headers));
    if body.as_object().is_some_and(|o| o.contains_key("personal_fallback_consent")) {
        return json_err(StatusCode::FORBIDDEN, "Operators cannot mutate personal_fallback_consent; only the owner can grant personal-provider fallback consent");
    }
    let tenant = {
        let conn = try_res!(lock_db(&st));
        match db::get_tenant(&conn, &tenant_id).ok().flatten() { Some(t) => t, None => return StatusCode::NOT_FOUND.into_response() }
    };
    if tenant.kageha_url.trim().is_empty() { return json_err(StatusCode::CONFLICT, "Tenant runtime is not provisioned yet"); }
    match crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token).configure_allowance(&body).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => json_err(StatusCode::BAD_GATEWAY, e),
    }
}

pub async fn list_workers(State(st): State<AppState>, headers: HeaderMap) -> Response {
    try_res!(require_admin(&st, &headers));
    Json(json!({ "ok": true, "workers": st.workers.list_workers().await })).into_response()
}

pub async fn provision_reap(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    try_res!(require_admin(&st, &headers));
    let max_age_ms = body["max_age_ms"].as_i64().unwrap_or(30 * 60 * 1000).max(0);
    let now = db::now_ms();
    let cutoff = now - max_age_ms;
    let stop_tenants: Vec<String> = {
        let conn = try_res!(lock_db(&st));
        let rows: Vec<(String, String)> = try_res!(conn.prepare("SELECT id, tenant_id FROM tenant_provisioning_ops WHERE state IN ('reserved','provisioning','failed') AND updated_at<=?1").map_err(err_500))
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

async fn stop_tenant_runtime(st: &AppState, tenant_id: &str) -> bool {
    crate::api::handoff::revoke_tenant_relays(tenant_id);
    st.queues.clear_live_plans_for_tenant(tenant_id);
    st.workers.stop_worker(tenant_id).await
}

pub async fn suspend_tenant(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    try_res!(require_admin(&st, &headers));
    let lifecycle = st.workers.lifecycle_lock(&tenant_id).await;
    let _guard = lifecycle.lock().await;
    {
        let conn = try_res!(lock_db(&st));
        let Some(t) = try_res!(db::get_tenant(&conn, &tenant_id).map_err(err_500)) else { return StatusCode::NOT_FOUND.into_response(); };
        if !matches!(t.status.as_str(), "active" | "suspended") { return json_err(StatusCode::CONFLICT, format!("Tenant in '{}' state cannot be suspended", t.status)); }
        try_res!(db::set_tenant_status(&conn, &tenant_id, "suspended").map_err(err_500));
    }
    let worker_stopped = stop_tenant_runtime(&st, &tenant_id).await;
    Json(json!({ "ok": true, "tenant_id": tenant_id, "status": "suspended", "worker_stopped": worker_stopped })).into_response()
}

/// Ensures a Hub-managed tenant (`kageha_source != "configured"`) has a live `kageha-loop` worker
/// while caller holds the tenant lifecycle lock. Re-reads authoritative tenant status/source inside
/// the lock, fails closed if `KAGEHA_BIN` is missing or DB persistence fails, and mints a gateway
/// token ONLY when spawning a new worker process.
async fn ensure_managed_tenant_worker_locked(
    db: &db::Db,
    workers: &crate::kageha::WorkerPool,
    cfg: &crate::config::Config,
    tenant_id: &str,
    worker_dir_override: Option<&std::path::Path>,
    allowed_statuses: &[&str],
) -> Result<Option<(String, String, bool)>, String> {
    let (tenant, worker_dir) = {
        let conn = db.lock().map_err(|_| "Database lock unavailable".to_string())?;
        let Some(t) = db::get_tenant(&conn, tenant_id).map_err(|e| e.to_string())? else {
            return Ok(None);
        };
        if !allowed_statuses.contains(&t.status.as_str()) || t.kageha_source == "configured" {
            return Ok(None);
        }
        let dir = worker_dir_override.map(std::path::Path::to_path_buf).unwrap_or_else(|| {
            conn.query_row(
                "SELECT worker_data_dir FROM tenant_provisioning_ops WHERE tenant_id=?1 AND state='active' ORDER BY updated_at DESC LIMIT 1",
                [&t.id], |r| r.get::<_, String>(0),
            )
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| cfg.data_dir.join("tenants").join(&t.id))
        });
        (t, dir)
    };
    if cfg.kageha_bin.is_none() {
        return Err("KAGEHA_BIN is not configured for managed tenant worker".into());
    }
    std::fs::create_dir_all(worker_dir.join("kageha")).map_err(|e| e.to_string())?;
    let tid_for_mint = tenant.id.clone();
    let (url, token, spawned) = workers
        .ensure_worker(&tenant.id, &worker_dir, cfg, || {
            let conn = db.lock().map_err(|_| "Database lock unavailable".to_string())?;
            auth::issue_gateway_token(&conn, &tid_for_mint, "deliver")
                .map(Some)
                .map_err(|e| format!("Failed to mint managed worker gateway token: {e}"))
        })
        .await?;
    let persist_res = db
        .lock()
        .map_err(|_| "Database lock unavailable".to_string())
        .and_then(|conn| {
            conn.execute(
                "UPDATE tenants SET kageha_url=?1, kageha_token=?2 WHERE id=?3",
                params![url, token, tenant.id],
            )
            .map_err(|e| e.to_string())
        });
    if let Err(e) = persist_res {
        if spawned {
            let _ = workers.stop_worker(&tenant.id).await;
        }
        return Err(format!("Failed to persist managed worker endpoint: {e}"));
    }
    Ok(Some((url, token, spawned)))
}

pub(crate) async fn ensure_managed_tenant_worker(
    db: &db::Db, workers: &crate::kageha::WorkerPool, cfg: &crate::config::Config, tenant_id: &str, allowed_statuses: &[&str],
) -> Result<bool, String> {
    Ok(ensure_managed_tenant_worker_locked(db, workers, cfg, tenant_id, None, allowed_statuses)
        .await?
        .is_some_and(|(_, _, spawned)| spawned))
}

pub async fn resume_tenant(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    try_res!(require_admin(&st, &headers));
    let lifecycle = st.workers.lifecycle_lock(&tenant_id).await;
    let _guard = lifecycle.lock().await;
    let tenant = {
        let conn = try_res!(lock_db(&st));
        let Some(t) = try_res!(db::get_tenant(&conn, &tenant_id).map_err(err_500)) else { return StatusCode::NOT_FOUND.into_response(); };
        match t.status.as_str() {
            "active" | "suspended" => t,
            other => return json_err(StatusCode::CONFLICT, format!("Tenant in '{other}' state cannot be resumed")),
        }
    };
    let worker_started = match ensure_managed_tenant_worker(&st.db, &st.workers, &st.cfg, &tenant.id, &["active", "suspended"]).await {
        Ok(started) => started,
        Err(e) => return json_err(StatusCode::BAD_GATEWAY, format!("Failed to restart managed tenant worker: {e}")),
    };
    if tenant.status == "suspended" {
        let conn = try_res!(lock_db(&st));
        try_res!(db::set_tenant_status(&conn, &tenant_id, "active").map_err(err_500));
    }
    Json(json!({ "ok": true, "tenant_id": tenant_id, "status": "active", "worker_started": worker_started })).into_response()
}

pub async fn teardown_tenant(State(st): State<AppState>, headers: HeaderMap, Path(tenant_id): Path<String>) -> Response {
    try_res!(require_admin(&st, &headers));
    let lifecycle = st.workers.lifecycle_lock(&tenant_id).await;
    let _guard = lifecycle.lock().await;
    let worker_stopped = stop_tenant_runtime(&st, &tenant_id).await;
    let held_rows = try_res!(db::teardown_tenant_access(&mut *try_res!(lock_db(&st)), &tenant_id).map_err(err_500));
    Json(json!({ "ok": true, "tenant_id": tenant_id, "status": "teardown", "worker_stopped": worker_stopped, "held_outbox_rows": held_rows })).into_response()
}

/// Authenticated, tenant-bound gateway delivery endpoint for isolated workers after their outbound gate.
pub async fn gateway_deliver(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let bearer = bearer_token(&headers).unwrap_or("");
    let auth_tenant_id = {
        let conn = try_res!(lock_db(&st));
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
    let conn = try_res!(lock_db(&st));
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
            result_ref: effective_result_ref,
            notification_created_at,
            destination_link_id: link_id,
            provider_account,
            ..Default::default()
        },
        now,
    ) {
        Ok(Some(row)) => Json(json!({ "ok": true, "outbox_id": row.id, "delivery_state": row.delivery_state })).into_response(),
        Ok(None) => Json(json!({ "ok": true, "deduped": true })).into_response(),
        Err(e) => err_500(e),
    }
}

pub async fn shared_email_inbound(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    try_res!(require_admin(&st, &headers));
    if let Some(obj) = body.as_object() {
        if obj.contains_key("personal_fallback_consent") {
            return json_err(
                StatusCode::FORBIDDEN,
                "Operators cannot mutate personal_fallback_consent; only the owner can grant personal-provider fallback consent",
            );
        }
    }
    let Some(to_addr) = crate::channels::email::extract_to_addr(&body) else {
        return json_err(StatusCode::BAD_REQUEST, "to, from, and body are required");
    };
    let tenant = {
        let conn = try_res!(lock_db(&st));
        match db::get_tenant_by_email(&conn, &to_addr) {
            Ok(Some(t)) if t.status == "active" => t,
            Ok(Some(_)) => return json_err(StatusCode::FORBIDDEN, "Destination assistant is suspended or torn down"),
            Ok(None) => return json_err(StatusCode::NOT_FOUND, "No assistant matched destination email address"),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    let env = crate::channels::email::parse_email_envelope(&body, &to_addr);
    if crate::channels::email::is_incomplete_email_summary(&env) {
        if !env.from_addr.is_empty() {
            if let Err(code) = crate::channels::email::record_unusable_webhook_email(
                &st.db, &st.cfg, &body, &env, &tenant.id, &to_addr, super::extract_email_delivery_id(&headers),
            ) {
                return code.into_response();
            }
        }
        return json_err(StatusCode::BAD_REQUEST, "Email payload is an incomplete summary without body or usable attachment content");
    }
    let Some(mut msg) = crate::channels::email::parse_webhook_from_envelope(&body, &env, &tenant.id) else {
        return json_err(StatusCode::BAD_REQUEST, "Email rejected by authentication/validation checks or missing required fields");
    };
    if msg.peer_id == to_addr {
        return Json(json!({ "ok": true, "ignored": true })).into_response();
    }
    let http_delivery_id = super::extract_email_delivery_id(&headers);
    let ident = crate::channels::email::canonical_email_identity(&env, Some(&to_addr), http_delivery_id);
    match crate::channels::email::admit_inbound_email_with_identity(&st.db, &st.cfg, &mut msg, &ident, false) {
        Ok(db::IntakeOutcome::Created(req_row)) => {
            match router::handle_durable_inbound(st.db.clone(), st.cfg.clone(), st.queues.clone(), req_row, msg).await {
                Ok(reply) => Json(json!({ "ok": true, "reply": reply })).into_response(),
                Err(e) => json_err(StatusCode::BAD_GATEWAY, e),
            }
        }
        Ok(db::IntakeOutcome::Duplicate(row)) => {
            Json(json!({ "ok": true, "reply": row.result_summary.unwrap_or_default(), "deduped": true })).into_response()
        }
        Err(StatusCode::FORBIDDEN) => json_err(StatusCode::FORBIDDEN, "Destination assistant is suspended or torn down"),
        Err(code) => code.into_response(),
    }
}

pub(crate) fn is_valid_hub_slug(slug: &str) -> bool {
    let bytes = slug.as_bytes();
    if bytes.is_empty() || bytes.len() > 12 {
        return false;
    }
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    if !bytes.iter().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-') {
        return false;
    }
    !matches!(
        slug,
        "default" | "admin" | "root" | "yori" | "caddy" | "hub" | "system" | "api" | "desk" | "hooks" | "health"
    )
}

#[cfg(unix)]
async fn call_provisioner_add(
    sock_path: &std::path::Path,
    slug: &str,
    invited_by: &str,
) -> Result<Value, (StatusCode, String)> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let stream = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        UnixStream::connect(sock_path),
    )
    .await
    .map_err(|_| (StatusCode::BAD_GATEWAY, "Hub provisioner timed out connecting".into()))?
    .map_err(|e| (StatusCode::BAD_GATEWAY, format!("Hub provisioner unavailable: {e}")))?;

    let (read_half, mut write_half) = stream.into_split();
    let req_line = format!(
        "{}\n",
        json!({ "action": "add", "slug": slug, "invited_by": invited_by })
    );
    write_half
        .write_all(req_line.as_bytes())
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("Failed sending invite request: {e}")))?;
    let _ = write_half.shutdown().await;

    let mut reader = BufReader::new(read_half);
    let mut resp_line = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(60),
        reader.read_line(&mut resp_line),
    )
    .await
    .map_err(|_| (StatusCode::GATEWAY_TIMEOUT, "Timed out waiting for workspace provisioning".into()))?
    .map_err(|e| (StatusCode::BAD_GATEWAY, format!("Provisioner read error: {e}")))?;

    let parsed: Value = serde_json::from_str(resp_line.trim())
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("Invalid provisioner response: {e}")))?;
    if parsed["ok"] == true {
        return Ok(parsed);
    }
    let code = parsed["status"]
        .as_u64()
        .and_then(|c| StatusCode::from_u16(c as u16).ok())
        .unwrap_or(StatusCode::BAD_GATEWAY);
    let msg = parsed["error"]
        .as_str()
        .unwrap_or("Provisioner rejected the invite request")
        .to_string();
    Err((code, msg))
}

#[cfg(not(unix))]
async fn call_provisioner_add(
    _sock_path: &std::path::Path,
    _slug: &str,
    _invited_by: &str,
) -> Result<Value, (StatusCode, String)> {
    Err((StatusCode::NOT_IMPLEMENTED, "Unix socket hub provisioner requires Unix".into()))
}

pub async fn desk_list_invites(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let sess = try_res!(extract_session(&st, &headers).map_err(IntoResponse::into_response));
    let conn = try_res!(lock_db(&st));
    let Some(tenant) = db::get_tenant(&conn, &sess.tenant_id).ok().flatten() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let invited_rows = db::list_invited_tenants(&conn, &tenant.id).unwrap_or_default();
    let provisioner_ready = st.cfg.mode == crate::config::Mode::Hub
        && st.cfg.hub_provisioner_sock.as_deref().is_some_and(std::path::Path::exists);
    let remaining = tenant.invite_quota.saturating_sub(tenant.invites_used);
    let enabled = st.cfg.mode == crate::config::Mode::Hub
        && (tenant.invite_quota > 0 || tenant.invites_used > 0 || !invited_rows.is_empty());
    let invited: Vec<Value> = invited_rows
        .into_iter()
        .map(|(id, slug, status, created_at)| {
            let claimed = db::is_tenant_claimed(&conn, &id).unwrap_or(false);
            json!({ "id": id, "slug": slug, "status": status, "created_at": created_at, "claimed": claimed })
        })
        .collect();
    Json(json!({
        "enabled": enabled,
        "can_invite": enabled && provisioner_ready && remaining > 0,
        "provisioner_ready": provisioner_ready,
        "invite_quota": tenant.invite_quota,
        "invites_used": tenant.invites_used,
        "invites_remaining": remaining,
        "invited": invited,
    }))
    .into_response()
}

pub async fn desk_create_invite(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if st.cfg.mode != crate::config::Mode::Hub {
        return json_err(StatusCode::FORBIDDEN, "User invites are only available in Hub mode.");
    }
    let Some(sock_path) = st.cfg.hub_provisioner_sock.clone() else {
        return json_err(StatusCode::SERVICE_UNAVAILABLE, "Hub self-serve invite provisioner is not configured on this server.");
    };
    let sess = try_res!(extract_session(&st, &headers).map_err(IntoResponse::into_response));
    let slug = req_str(&body, "slug").to_ascii_lowercase();
    if !is_valid_hub_slug(&slug) {
        return json_err(
            StatusCode::BAD_REQUEST,
            "Handle must be 1–12 lowercase letters, digits, or hyphens (starting with a letter or digit, non-reserved).",
        );
    }
    {
        let conn = try_res!(lock_db(&st));
        let exists: bool = conn
            .query_row("SELECT EXISTS(SELECT 1 FROM tenants WHERE slug=?1)", [&slug], |r| r.get(0))
            .unwrap_or(false);
        if exists {
            return json_err(StatusCode::CONFLICT, format!("Handle '{slug}' is already taken."));
        }
        match db::reserve_invite_slot(&conn, &sess.tenant_id) {
            Ok(true) => {}
            Ok(false) => return json_err(StatusCode::FORBIDDEN, "You have no invites remaining."),
            Err(e) => return err_500(e),
        }
    }
    match call_provisioner_add(&sock_path, &slug, &sess.tenant_id).await {
        Ok(res) => {
            let (quota, used) = st
                .db
                .lock()
                .ok()
                .and_then(|c| db::get_tenant(&c, &sess.tenant_id).ok().flatten())
                .map(|t| (t.invite_quota, t.invites_used))
                .unwrap_or((0, 0));
            st.notify(&sess.tenant_id, "update");
            (
                StatusCode::OK,
                [(axum::http::header::CACHE_CONTROL, "no-store")],
                Json(json!({
                    "ok": true,
                    "tenant_id": res["tenant_id"],
                    "slug": res["slug"].as_str().unwrap_or(&slug),
                    "invite_url": res["invite_url"],
                    "invite_quota": quota,
                    "invites_used": used,
                    "invites_remaining": quota.saturating_sub(used),
                })),
            )
                .into_response()
        }
        Err((code, msg)) => {
            if let Ok(conn) = st.db.lock() {
                let _ = db::release_invite_slot(&conn, &sess.tenant_id);
            }
            json_err(code, msg)
        }
    }
}

pub async fn desk_reissue_invite(
    State(st): State<AppState>,
    headers: HeaderMap,
    Path(target_id): Path<String>,
) -> Response {
    if st.cfg.mode != crate::config::Mode::Hub {
        return json_err(StatusCode::FORBIDDEN, "User invites are only available in Hub mode.");
    }
    let sess = try_res!(extract_session(&st, &headers).map_err(IntoResponse::into_response));
    let mut conn = try_res!(lock_db(&st));
    let tx = try_res!(conn.transaction().map_err(err_500));
    let Some(target) = db::get_tenant(&tx, &target_id).ok().flatten() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if target.invited_by_tenant_id.as_deref() != Some(sess.tenant_id.as_str()) {
        return json_err(StatusCode::FORBIDDEN, "You can only reissue links for people you invited.");
    }
    if target.status != "active" {
        return json_err(StatusCode::CONFLICT, "That invited workspace is not active.");
    }
    if try_res!(db::is_tenant_claimed(&tx, &target.id).map_err(err_500)) {
        return json_err(
            StatusCode::CONFLICT,
            "This workspace has already been claimed by its owner and can no longer be reissued.",
        );
    }
    try_res!(auth::revoke_unused_invites(&tx, &target.id).map_err(err_500));
    let code = try_res!(auth::create_invite(&tx, &target.id, crate::config::policy::INVITE_TTL_MS).map_err(err_500));
    try_res!(tx.commit().map_err(err_500));
    (
        StatusCode::OK,
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "ok": true,
            "tenant_id": target.id,
            "slug": target.slug,
            "invite_url": format!("{}/desk/#invite={code}", st.cfg.public_url),
        })),
    )
        .into_response()
}
