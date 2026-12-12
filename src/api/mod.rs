pub mod desk;
pub mod hub;

use crate::auth;
use crate::channels::{linq, telegram, twilio, whatsapp_qr};
use crate::config::Config;
use crate::db::{self, Db};
use crate::kageha::KagehaClient;
use crate::router::{self, ChannelQueues};
use axum::body::Bytes;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{header, Extensions, HeaderMap, StatusCode, Uri};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{any, delete, get, post, put};
use axum::{Json, Router};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::broadcast;

include!(concat!(env!("OUT_DIR"), "/web_assets.rs"));

#[derive(Debug, Clone)]
pub struct DeskEvent {
    pub tenant_id: String,
    pub kind: &'static str,
}

#[derive(Clone)]
pub struct AppState {
    pub db: Db,
    pub cfg: Arc<Config>,
    pub queues: Arc<ChannelQueues>,
    pub http: reqwest::Client,
    pub local_bootstrap_token: String,
    pub events: broadcast::Sender<DeskEvent>,
    pub tunnel: Arc<crate::tunnel::TunnelManager>,
}

impl AppState {
    pub fn notify(&self, tenant_id: impl Into<String>, kind: &'static str) {
        let _ = self.events.send(DeskEvent {
            tenant_id: tenant_id.into(),
            kind,
        });
    }
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        // Health & public auth
        .route("/health", get(health))
        .route("/api/auth/magic", post(auth_magic_exchange))
        .route("/api/auth/invite", post(auth_invite_redeem))
        .route("/api/auth/local", post(auth_local_login))
        .route("/api/auth/me", get(auth_me))
        // Owner Desk API
        .route("/api/desk/overview", get(desk::overview))
        .route("/api/desk/stream", get(desk::event_stream))
        .route("/api/desk/send", post(desk::send_message))
        .route("/api/desk/approvals", post(desk::decide_approval))
        .route("/api/desk/questions", post(desk::answer_question))
        .route("/api/desk/threads/{id}/control", post(desk::thread_control))
        .route("/api/desk/profile", get(desk::get_profile))
        .route("/api/desk/profile", put(desk::put_profile))
        .route("/api/desk/profile", delete(desk::delete_profile))
        .route("/api/desk/reminders", get(desk::list_reminders))
        .route("/api/desk/reminders", post(desk::create_reminder))
        .route("/api/desk/reminders/{id}", delete(desk::cancel_reminder))
        .route("/api/desk/events/ics", post(desk::import_ics))
        .route("/api/desk/schedules", get(desk::list_schedules))
        .route("/api/desk/schedules", post(desk::create_schedule))
        .route("/api/desk/schedules/{id}", delete(desk::delete_schedule))
        .route("/api/desk/channels", get(desk::channels_status))
        .route("/api/desk/channels/linq", put(desk::update_linq_channel))
        .route(
            "/api/desk/channels/linq/pending",
            post(desk::resolve_linq_pending),
        )
        .route("/api/desk/channels/test", post(desk::test_channel))
        .route("/api/desk/links", get(desk::list_channel_links))
        .route("/api/desk/links/challenge", post(desk::issue_channel_link_challenge))
        .route("/api/desk/links/{id}/revoke", post(desk::revoke_channel_link))
        .route("/api/desk/links/{id}/test-ping", post(desk::test_verified_link))
        .route("/api/desk/voice/calls", post(desk::start_delegated_voice_call))
        .route("/api/desk/voice/calls/{id}/takeover", post(desk::takeover_voice_call))
        .route("/api/desk/voice/calls/{id}/hangup", post(desk::hangup_voice_call))
        .route("/api/desk/preferences", put(desk::update_owner_preferences))
        .route("/api/desk/tunnel", get(desk::tunnel_status))
        .route("/api/desk/tunnel/start", post(desk::tunnel_start))
        .route("/api/desk/tunnel/stop", post(desk::tunnel_stop))
        .route("/api/desk/settings", put(desk::update_tenant_settings))
        .route("/api/desk/kageha", put(desk::update_kageha_connection))
        .route("/api/desk/integrations", get(desk::list_integrations))
        .route(
            "/api/desk/integrations/{provider}/apply-defaults",
            post(desk::apply_oauth_defaults),
        )
        .route("/api/desk/kageha/{*path}", any(desk::proxy_kageha))
        // Public OAuth callbacks & signed provider webhooks proxied strictly to Kageha
        .route(
            "/api/integrations/{*path}",
            any(desk::public_integration_proxy),
        )
        .route(
            "/t/{tenant}/api/integrations/{*path}",
            any(desk::public_tenant_integration_proxy),
        )
        .route("/api/desk/files", get(desk::list_files))
        .route(
            "/api/desk/files",
            post(desk::upload_file).layer(axum::extract::DefaultBodyLimit::max(18 * 1024 * 1024)),
        )
        .route("/api/desk/files/{token}", get(desk::download_file))
        .route("/api/desk/files/{token}", delete(desk::delete_file))
        // Signed public media URLs for channel attachments (Linq iMessage, Twilio, Telegram)
        .route(
            "/api/media/{token}/{sig}/{filename}",
            get(serve_signed_media),
        )
        // Hub & Mac Bridge API
        .route("/api/hub/tenants", get(hub::list_tenants))
        .route("/api/hub/tenants", post(hub::create_tenant))
        .route("/api/hub/tenants/{id}/suspend", post(hub::suspend_tenant))
        .route("/api/hub/tenants/{id}/teardown", post(hub::teardown_tenant))
        .route("/api/hub/invites", post(hub::create_invite))
        .route("/api/hub/provision/redeem", post(hub::provision_redeem))
        .route("/api/hub/provision/{id}/retry", post(hub::provision_retry))
        .route("/api/hub/provision/reap", post(hub::provision_reap))
        .route("/api/hub/gateway/deliver", post(hub::gateway_deliver))
        .route("/api/hub/email/inbound", post(hub::shared_email_inbound))
        .route("/api/hub/bridge/token", post(hub::issue_bridge_token))
        .route("/api/hub/bridge/inbound", post(hub::bridge_inbound))
        .route("/api/hub/bridge/outbox", get(hub::bridge_outbox))
        .route("/api/hub/bridge/ack", post(hub::bridge_ack))
        // Channel Webhooks
        .route("/hooks/telegram", post(hook_telegram))
        .route("/hooks/linq", post(hook_linq))
        .route("/hooks/twilio/sms", post(hook_twilio_sms))
        .route("/hooks/twilio/whatsapp", post(hook_twilio_whatsapp))
        .route("/hooks/twilio/voice", post(hook_twilio_voice))
        .route(
            "/hooks/twilio/voice/delegated/{call_id}",
            post(hook_twilio_delegated_voice),
        )
        .route(
            "/hooks/twilio/voice/status/{call_id}",
            post(hook_twilio_voice_status),
        )
        .route("/hooks/whatsapp-qr", post(hook_whatsapp_qr))
        // Embedded Owner Desk PWA
        .route("/", get(serve_desk_index))
        .route("/desk", get(serve_desk_index))
        .route("/desk/", get(serve_desk_index))
        .route("/desk/{*path}", get(serve_desk_asset))
        .route("/assets/{*path}", get(serve_root_asset))
        .with_state(state)
}

async fn health(State(st): State<AppState>) -> Json<Value> {
    let (kageha_ok, tenant_count) = {
        let conn = st.db.lock().ok();
        let tenants = conn
            .as_ref()
            .and_then(|c| db::list_tenants(c).ok())
            .unwrap_or_default();
        let default = tenants.iter().find(|t| t.id == db::DEFAULT_TENANT).cloned();
        (default, tenants.len())
    };
    let kageha_status = if let Some(t) = kageha_ok {
        KagehaClient::new(&t.kageha_url, &t.kageha_token)
            .health_check()
            .await
            .is_ok()
    } else {
        false
    };
    Json(json!({
        "ok": true,
        "service": "yori",
        "version": env!("CARGO_PKG_VERSION"),
        "git_sha": env!("YORI_GIT_SHA"),
        "mode": st.cfg.mode,
        "tenants": tenant_count,
        "kageha_reachable": kageha_status,
    }))
}

pub fn extract_session(
    st: &AppState,
    headers: &HeaderMap,
) -> Result<auth::SessionAuth, StatusCode> {
    if let Some(cookie) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
        if let Some(raw) = auth::parse_cookie(cookie, auth::SESSION_COOKIE_NAME) {
            let conn = st
                .db
                .lock()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            if let Ok(Some(sess)) = auth::verify_and_slide_session(&conn, raw) {
                return Ok(sess);
            }
        }
    }
    if let Some(auth_hdr) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(token) = auth_hdr.strip_prefix("Bearer ").map(str::trim) {
            if st.cfg.mode == crate::config::Mode::Local
                && auth::ct_eq(token.as_bytes(), st.local_bootstrap_token.as_bytes())
            {
                return Ok(auth::SessionAuth {
                    tenant_id: db::DEFAULT_TENANT.into(),
                    role: "owner".into(),
                });
            }
            let conn = st
                .db
                .lock()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            if let Ok(Some(sess)) = auth::verify_and_slide_session(&conn, token) {
                return Ok(sess);
            }
        }
    }
    Err(StatusCode::UNAUTHORIZED)
}

fn session_cookie_header(raw_token: &str, secure: bool) -> String {
    let sec = if secure { "; Secure" } else { "" };
    format!(
        "{}={}; Path=/; HttpOnly; SameSite=Lax; Max-Age=1209600{}",
        auth::SESSION_COOKIE_NAME,
        raw_token,
        sec
    )
}

fn has_proxy_headers(headers: &HeaderMap) -> bool {
    [
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
        "forwarded",
        "cf-connecting-ip",
        "cf-ray",
        "x-real-ip",
        "true-client-ip",
        "via",
    ]
    .iter()
    .any(|h| headers.contains_key(*h))
}

fn is_loopback_origin_url(val: &str) -> bool {
    let trimmed = val.trim();
    let Some(rest) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or("");
    let host_only = if authority.starts_with('[') {
        authority
            .split(']')
            .next()
            .unwrap_or("")
            .trim_start_matches('[')
    } else {
        authority.split(':').next().unwrap_or("")
    };
    matches!(host_only, "127.0.0.1" | "localhost" | "::1")
}

fn is_loopback_host(headers: &HeaderMap) -> bool {
    if has_proxy_headers(headers) {
        return false;
    }
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let host_only = if host.starts_with('[') {
        host.split(']').next().unwrap_or("").trim_start_matches('[')
    } else {
        host.split(':').next().unwrap_or("")
    };
    if !matches!(host_only, "127.0.0.1" | "localhost" | "::1") {
        return false;
    }
    if let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
        if !is_loopback_origin_url(origin) {
            return false;
        }
    }
    if let Some(referer) = headers.get(header::REFERER).and_then(|v| v.to_str().ok()) {
        if !is_loopback_origin_url(referer) {
            return false;
        }
    }
    true
}

fn is_https_request(st: &AppState, headers: &HeaderMap) -> bool {
    if headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|p| p.eq_ignore_ascii_case("https"))
    {
        return true;
    }
    !is_loopback_host(headers) && st.cfg.public_url.starts_with("https://")
}

fn enqueue_inbound_error(db: &Db, cfg: &Config, msg: &crate::channels::InboundMessage, err: &str) {
    let short: String = err.chars().take(180).collect();
    let body = format!(
        "Sorry, I hit a snag handling that ({short}). You can see the full details in Owner Desk."
    );
    if let Ok(conn) = db.lock() {
        if let Ok(Some(tenant)) = db::get_tenant(&conn, &msg.tenant_id) {
            let _ = crate::outbound_gate::enqueue_gated(
                &conn,
                &crate::outbound_gate::OutboundRequest {
                    tenant: &tenant,
                    channel_id: &msg.channel_id,
                    peer_id: &msg.peer_id,
                    thread_id: None,
                    category: crate::outbound_gate::MessageCategory::Reply,
                    dedupe_key: None,
                    body: &body,
                    media: &[],
                    source_due_at: None,
                    proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                },
                db::now_ms(),
            );
        }
    }
}

async fn auth_local_login(
    State(st): State<AppState>,
    extensions: Extensions,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if st.cfg.mode != crate::config::Mode::Local {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "Local login disabled in hub mode"})),
        )
            .into_response();
    }
    let token = body["token"].as_str().unwrap_or("");
    if !token.is_empty() {
        if !auth::ct_eq(token.as_bytes(), st.local_bootstrap_token.as_bytes()) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "Invalid local token"})),
            )
                .into_response();
        }
    } else if !is_loopback_host(&headers)
        || extensions
            .get::<ConnectInfo<SocketAddr>>()
            .is_some_and(|ConnectInfo(addr)| !addr.ip().is_loopback())
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "Local sign-in requires localhost or a valid bootstrap token"})),
        )
            .into_response();
    }
    let raw = match st.db.lock() {
        Ok(conn) => match auth::create_session(&conn, db::DEFAULT_TENANT, "owner") {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": e.to_string()})),
                )
                    .into_response()
            }
        },
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let secure = is_https_request(&st, &headers);
    (
        StatusCode::OK,
        [(header::SET_COOKIE, session_cookie_header(&raw, secure))],
        Json(json!({ "ok": true, "tenant_id": db::DEFAULT_TENANT, "token": raw })),
    )
        .into_response()
}

async fn auth_magic_exchange(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let token = body["token"].as_str().unwrap_or("");
    let Some(tenant_id) = auth::verify_magic_token(&st.cfg.auth_secret, token, db::now_ms()) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "Invalid or expired sign-in link"})),
        )
            .into_response();
    };
    let raw = match st.db.lock() {
        Ok(conn) => match auth::create_session(&conn, &tenant_id, "owner") {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": e.to_string()})),
                )
                    .into_response()
            }
        },
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let secure = is_https_request(&st, &headers);
    (
        StatusCode::OK,
        [(header::SET_COOKIE, session_cookie_header(&raw, secure))],
        Json(json!({ "ok": true, "tenant_id": tenant_id })),
    )
        .into_response()
}

async fn auth_invite_redeem(
    State(st): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let code = body["code"].as_str().unwrap_or("");
    let tenant_id = match st.db.lock() {
        Ok(conn) => match auth::redeem_invite(&conn, code) {
            Ok(Some(t)) => t,
            Ok(None) => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error": "Invalid or expired invite"})),
                )
                    .into_response()
            }
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": e.to_string()})),
                )
                    .into_response()
            }
        },
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let raw = match st.db.lock() {
        Ok(conn) => match auth::create_session(&conn, &tenant_id, "owner") {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": e.to_string()})),
                )
                    .into_response()
            }
        },
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let secure = is_https_request(&st, &headers);
    (
        StatusCode::OK,
        [(header::SET_COOKIE, session_cookie_header(&raw, secure))],
        Json(json!({ "ok": true, "tenant_id": tenant_id })),
    )
        .into_response()
}

async fn auth_me(State(st): State<AppState>, headers: HeaderMap) -> Response {
    match extract_session(&st, &headers) {
        Ok(sess) => Json(json!({
            "authenticated": true,
            "tenant_id": sess.tenant_id,
            "role": sess.role,
            "mode": st.cfg.mode,
        }))
        .into_response(),
        Err(_) => (
            StatusCode::OK,
            Json(json!({
                "authenticated": false,
                "mode": st.cfg.mode,
            })),
        )
            .into_response(),
    }
}

fn persist_webhook_inbound(
    st: &AppState,
    mut msg: crate::channels::InboundMessage,
    provider_account: &str,
) -> Result<(), StatusCode> {
    let eff_account = if msg.provider_account.is_empty() {
        provider_account.to_string()
    } else {
        msg.provider_account.clone()
    };
    msg.provider_account = eff_account.clone();
    let intake = {
        let Ok(conn) = st.db.lock() else {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        };
        // Resolve authoritative tenant BEFORE durable intake so crash recovery always loads the right owner.
        if msg.channel_id != "desk" {
            let now = db::now_ms();
            if let Ok(Some(link)) = db::find_active_verified_link(
                &conn,
                &msg.channel_id,
                &eff_account,
                &msg.peer_id,
                now,
            ) {
                msg.tenant_id = link.tenant_id;
            }
        }
        db::record_inbound_request_with_meta(
            &conn,
            &msg.tenant_id,
            &msg.channel_id,
            &eff_account,
            &msg.peer_id,
            msg.sender_id.as_deref().unwrap_or(""),
            &msg.conversation_kind,
            msg.external_msg_id.as_deref(),
            &msg.text,
            &msg.media,
            msg.reply_to_external_id.as_deref(),
            msg.received_at,
        )
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
    };
    if let db::IntakeOutcome::Created(req_row) = intake {
        let db = st.db.clone();
        let cfg = st.cfg.clone();
        let queues = st.queues.clone();
        let events = st.events.clone();
        let tid = msg.tenant_id.clone();
        tokio::spawn(async move {
            let _ = events.send(DeskEvent {
                tenant_id: tid.clone(),
                kind: "inbound",
            });
            if let Err(e) =
                router::handle_durable_inbound(db.clone(), cfg.clone(), queues, req_row, msg.clone())
                    .await
            {
                eprintln!("{} hook error: {e}", msg.channel_id);
                enqueue_inbound_error(&db, &cfg, &msg, &e);
            }
            let _ = events.send(DeskEvent {
                tenant_id: tid,
                kind: "update",
            });
        });
    }
    Ok(())
}

async fn hook_telegram(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(payload): Json<Value>,
) -> StatusCode {
    if let Some(secret) = st.cfg.telegram.webhook_secret.as_deref() {
        let provided = headers
            .get("x-telegram-bot-api-secret-token")
            .and_then(|v| v.to_str().ok());
        if !auth::verify_telegram_secret(secret, provided) {
            return StatusCode::UNAUTHORIZED;
        }
    }
    let tenant_id = q
        .get("tenant")
        .map(String::as_str)
        .unwrap_or(db::DEFAULT_TENANT);
    if let Some(mut msg) =
        telegram::parse_update(&payload, tenant_id, &st.cfg.telegram.allowed_chat_ids)
    {
        if let Some(uid) = payload["update_id"].as_i64() {
            msg.external_msg_id = Some(format!("upd:{uid}"));
        }
        let account = st
            .cfg
            .telegram
            .bot_token
            .as_deref()
            .and_then(|t| t.split(':').next())
            .unwrap_or("bot");
        if let Err(code) = persist_webhook_inbound(&st, msg, account) {
            return code;
        }
    }
    StatusCode::OK
}

async fn hook_linq(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> StatusCode {
    let tenant_id = q
        .get("tenant")
        .map(String::as_str)
        .unwrap_or(db::DEFAULT_TENANT);
    let linq_cfg = st
        .db
        .lock()
        .map(|conn| db::resolve_linq_config(&conn, tenant_id, &st.cfg.linq).0)
        .unwrap_or_else(|_| st.cfg.linq.clone());

    let Some(secret) = linq_cfg
        .webhook_secret
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return StatusCode::UNAUTHORIZED;
    };
    let sig = headers
        .get("x-webhook-signature")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let ts = headers
        .get("x-webhook-timestamp")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !auth::verify_linq_signature(secret, ts, &body, sig) {
        return StatusCode::UNAUTHORIZED;
    }
    let Ok(payload) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    match linq::parse_webhook(&payload, tenant_id, &linq_cfg.allowed_senders) {
        linq::LinqWebhookOutcome::Ignored => {}
        linq::LinqWebhookOutcome::PendingSender {
            sender,
            chat_id,
            preview,
        } => {
            if let Ok(conn) = st.db.lock() {
                let _ = db::record_pending_linq_sender(
                    &conn,
                    tenant_id,
                    &sender,
                    chat_id.as_deref(),
                    &preview,
                );
            }
            st.notify(tenant_id, "update");
        }
        linq::LinqWebhookOutcome::Accepted(msg) => {
            let account = linq_cfg.from_number.as_deref().unwrap_or("");
            let ext_for_tapback = msg.external_msg_id.clone();
            if let Err(code) = persist_webhook_inbound(&st, msg, account) {
                return code;
            }
            // Best-effort subtle tapback ack on receipt when Linq API token is configured
            if linq_cfg.api_token.is_some() {
                if let Some(ext_id) = ext_for_tapback {
                    let http = st.http.clone();
                    let cfg_clone = linq_cfg.clone();
                    tokio::spawn(async move {
                        let _ = linq::send_tapback(&http, &cfg_clone, &ext_id, "like").await;
                    });
                }
            }
        }
    }
    StatusCode::OK
}

fn parse_form_urlencoded(bytes: &[u8]) -> HashMap<String, String> {
    let mut url = reqwest::Url::parse("http://localhost/").unwrap();
    url.set_query(std::str::from_utf8(bytes).ok());
    url.query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect()
}

fn verify_twilio_req(
    st: &AppState,
    tenant_id: &str,
    headers: &HeaderMap,
    uri: &Uri,
    form: &HashMap<String, String>,
) -> bool {
    let Some(token) = st.cfg.twilio.auth_token.as_deref() else {
        return false;
    };
    let sig = headers
        .get("x-twilio-signature")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let mut pairs: Vec<(String, String)> =
        form.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    let path_and_query = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or(uri.path());
    let public_url = st
        .db
        .lock()
        .ok()
        .and_then(|conn| db::get_tenant(&conn, tenant_id).ok().flatten())
        .map(|t| db::effective_public_url(&t, &st.cfg.public_url))
        .unwrap_or_else(|| st.cfg.public_url.clone());
    let full_url = format!("{public_url}{path_and_query}");
    auth::verify_twilio_signature(token, &full_url, &pairs, sig)
}

async fn hook_twilio_sms(
    State(st): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let form = parse_form_urlencoded(&body);
    let tenant_id = q
        .get("tenant")
        .map(String::as_str)
        .unwrap_or(db::DEFAULT_TENANT);
    if !verify_twilio_req(&st, tenant_id, &headers, &uri, &form) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if let Some(msg) = twilio::parse_inbound_form(&form, tenant_id, false) {
        let account = st.cfg.twilio.account_sid.as_deref().unwrap_or("");
        if let Err(code) = persist_webhook_inbound(&st, msg, account) {
            return code.into_response();
        }
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        "<Response></Response>",
    )
        .into_response()
}

async fn hook_twilio_whatsapp(
    State(st): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let form = parse_form_urlencoded(&body);
    let tenant_id = q
        .get("tenant")
        .map(String::as_str)
        .unwrap_or(db::DEFAULT_TENANT);
    if !verify_twilio_req(&st, tenant_id, &headers, &uri, &form) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if let Some(msg) = twilio::parse_inbound_form(&form, tenant_id, true) {
        let account = st.cfg.twilio.account_sid.as_deref().unwrap_or("");
        if let Err(code) = persist_webhook_inbound(&st, msg, account) {
            return code.into_response();
        }
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        "<Response></Response>",
    )
        .into_response()
}

async fn hook_twilio_voice(
    State(st): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let form = parse_form_urlencoded(&body);
    let tenant_id = q
        .get("tenant")
        .map(String::as_str)
        .unwrap_or(db::DEFAULT_TENANT);
    if !verify_twilio_req(&st, tenant_id, &headers, &uri, &form) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let gather_action = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/hooks/twilio/voice");
    let twiml = if let Some(mut msg) = twilio::parse_inbound_form(&form, tenant_id, false) {
        msg.channel_id = "twilio_voice".into();
        // Voice calls share one CallSid across multiple turns; build a stable per-turn event ID
        // so webhook retries deduplicate while distinct turns within the same call remain distinct.
        let call_sid = form.get("CallSid").map(String::as_str).unwrap_or("call");
        let seq = form
            .get("SequenceNumber")
            .or_else(|| form.get("CallDuration"))
            .map(String::as_str)
            .unwrap_or("0");
        let turn_digest = auth::sha256_hex(&format!(
            "{}:{}:{}:{}",
            call_sid,
            seq,
            form.get("Digits").map(String::as_str).unwrap_or(""),
            msg.text
        ));
        msg.external_msg_id = Some(format!("voice:{call_sid}:{}", &turn_digest[..16]));
        match router::handle_inbound(st.db.clone(), st.cfg.clone(), st.queues.clone(), msg).await {
            Ok(reply) => twilio::voice_twiml(&reply, Some(gather_action)),
            Err(_) => twilio::voice_twiml("Sorry, I ran into an issue. Please try again.", None),
        }
    } else {
        twilio::voice_twiml("Hi, this is Yori. How can I help?", Some(gather_action))
    };
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        twiml,
    )
        .into_response()
}

/// Signed Twilio webhook driving live delegated calls from Kageha's authoritative voice state machine:
/// - Enforces immediate silence when `yori_silenced` or owner takeover is active
/// - Places third party on live hold loop (`<Pause>` + `<Redirect>`) while waiting for owner approval
/// - Validates every spoken assistant utterance through Kageha `/api/voice/calls/{id}/speak` (scoped disclosure)
/// - Supports barge-in (`bargeIn="true"`) and deduplicated multi-turn events per `CallSid`
async fn hook_twilio_delegated_voice(
    State(st): State<AppState>,
    Path(call_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let form = parse_form_urlencoded(&body);
    let tenant_id = q
        .get("tenant")
        .map(String::as_str)
        .unwrap_or(db::DEFAULT_TENANT);
    if !verify_twilio_req(&st, tenant_id, &headers, &uri, &form) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(tenant) = st
        .db
        .lock()
        .ok()
        .and_then(|conn| db::get_tenant(&conn, tenant_id).ok().flatten())
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    let call = match kageha
        .proxy_raw(
            reqwest::Method::GET,
            &format!("voice/calls/{call_id}"),
            None,
            Vec::new(),
            None,
        )
        .await
    {
        Ok((200..=299, _, _, bytes)) => serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|v| v.get("call").cloned()),
        _ => None,
    };
    let Some(call) = call else {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/xml")],
            twilio::voice_twiml_hangup(Some("This call session is no longer active. Goodbye.")),
        )
            .into_response();
    };

    let call_sid = form.get("CallSid").map(String::as_str).unwrap_or("call");
    let gather_action = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/hooks/twilio/voice");

    // 1. Owner takeover / silence MUST be respected fail-closed — Yori NEVER speaks while silenced!
    if call["yori_silenced"].as_bool() == Some(true)
        || call["speaking_authority"].as_str() != Some("assistant")
    {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/xml")],
            twilio::voice_twiml_silent(),
        )
            .into_response();
    }

    let call_status = call["call_status"].as_str().unwrap_or("dialing");
    if matches!(call_status, "disconnected" | "terminated") {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/xml")],
            twilio::voice_twiml_hangup(Some("Thank you, goodbye.")),
        )
            .into_response();
    }
    if call_status == "on_hold_for_owner" {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/xml")],
            twilio::voice_twiml_hold(
                "One moment please, I am checking with the owner.",
                gather_action,
            ),
        )
            .into_response();
    }

    // Record deduplicated connected event on first answer.
    if call["call_connected_at"].is_null() {
        let ev_body = serde_json::to_vec(&json!({
            "event_id": format!("tw-conn:{call_sid}"),
            "kind": "connected",
            "carrier_leg_id": call_sid,
        }))
        .unwrap_or_default();
        let _ = kageha
            .proxy_raw(
                reqwest::Method::POST,
                &format!("voice/calls/{call_id}/event"),
                None,
                ev_body,
                Some("application/json"),
            )
            .await;
    }

    let speech = form
        .get("SpeechResult")
        .or_else(|| form.get("Digits"))
        .map(|s| s.trim())
        .unwrap_or("");

    let candidate_utterance = if speech.is_empty() {
        let disclosure = call["assistant_disclosure"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("Hi, I am Yori, an AI assistant calling on behalf of my owner.");
        let purpose = call["purpose"].as_str().unwrap_or("");
        if purpose.is_empty() {
            disclosure.to_string()
        } else {
            format!("{disclosure} I am calling regarding {purpose}.")
        }
    } else {
        let seq = form
            .get("SequenceNumber")
            .or_else(|| form.get("CallDuration"))
            .map(String::as_str)
            .unwrap_or("0");
        let digest = auth::sha256_hex(&format!("{call_sid}:{seq}:{speech}"));
        let ev_body = serde_json::to_vec(&json!({
            "event_id": format!("tw-turn:{call_sid}:{}", &digest[..16]),
            "kind": "turn",
            "transcript": speech,
        }))
        .unwrap_or_default();
        let _ = kageha
            .proxy_raw(
                reqwest::Method::POST,
                &format!("voice/calls/{call_id}/event"),
                None,
                ev_body,
                Some("application/json"),
            )
            .await;
        match call["agreement_status"].as_str() {
            Some("approved") => {
                "Thank you. The owner has approved those terms. Please share the confirmation number when ready."
                    .to_string()
            }
            Some("declined") => {
                "Thank you for checking. The owner declined those terms, so we will not proceed today."
                    .to_string()
            }
            _ => "Thank you for the update. Please go ahead with any details or confirmation."
                .to_string(),
        }
    };

    // Every assistant utterance MUST clear Kageha's scoped disclosure & speaking-authority gate!
    let speak_payload = serde_json::to_vec(&json!({ "text": candidate_utterance })).unwrap_or_default();
    let twiml = match kageha
        .proxy_raw(
            reqwest::Method::POST,
            &format!("voice/calls/{call_id}/speak"),
            None,
            speak_payload,
            Some("application/json"),
        )
        .await
    {
        Ok((200..=299, _, _, _)) => twilio::voice_twiml(&candidate_utterance, Some(gather_action)),
        Ok((409, _, _, _)) => twilio::voice_twiml_silent(),
        _ => twilio::voice_twiml_hold(
            "One moment please while I confirm the details with the owner.",
            gather_action,
        ),
    };
    st.notify(tenant_id, "update");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        twiml,
    )
        .into_response()
}

/// Signed Twilio status callback webhook translating carrier lifecycle transitions (`in-progress`,
/// `failed`, `busy`, `no-answer`, `completed`, `canceled`) into deduplicated Kageha voice events.
async fn hook_twilio_voice_status(
    State(st): State<AppState>,
    Path(call_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let form = parse_form_urlencoded(&body);
    let tenant_id = q
        .get("tenant")
        .map(String::as_str)
        .unwrap_or(db::DEFAULT_TENANT);
    if !verify_twilio_req(&st, tenant_id, &headers, &uri, &form) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(tenant) = st
        .db
        .lock()
        .ok()
        .and_then(|conn| db::get_tenant(&conn, tenant_id).ok().flatten())
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let call_sid = form.get("CallSid").map(String::as_str).unwrap_or("call");
    let raw_status = form
        .get("CallStatus")
        .or_else(|| form.get("DialCallStatus"))
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    let seq = form.get("SequenceNumber").map(String::as_str).unwrap_or("0");
    let mapped_kind = match raw_status.as_str() {
        "in-progress" | "answered" => Some("connected"),
        "failed" | "busy" | "no-answer" => Some("audio_dropped"),
        "completed" | "canceled" => Some("terminated"),
        _ => None,
    };
    if let Some(kind) = mapped_kind {
        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
        let payload = serde_json::to_vec(&json!({
            "event_id": format!("tw-status:{call_sid}:{raw_status}:{seq}"),
            "kind": kind,
            "carrier_leg_id": call_sid,
            "twilio_status": raw_status,
        }))
        .unwrap_or_default();
        let _ = kageha
            .proxy_raw(
                reqwest::Method::POST,
                &format!("voice/calls/{call_id}/event"),
                None,
                payload,
                Some("application/json"),
            )
            .await;
        st.notify(tenant_id, "update");
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        "<Response></Response>",
    )
        .into_response()
}

async fn hook_whatsapp_qr(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(payload): Json<Value>,
) -> StatusCode {
    if let Some(secret) = st.cfg.whatsapp_qr.shared_secret.as_deref() {
        let provided = headers
            .get("x-yori-sidecar-secret")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !auth::ct_eq(secret.as_bytes(), provided.as_bytes()) {
            return StatusCode::UNAUTHORIZED;
        }
    }
    let tenant_id = q
        .get("tenant")
        .map(String::as_str)
        .unwrap_or(db::DEFAULT_TENANT);
    if let Some(msg) = whatsapp_qr::parse_webhook(&payload, tenant_id) {
        if let Err(code) = persist_webhook_inbound(&st, msg, "sidecar") {
            return code;
        }
    }
    StatusCode::OK
}

pub(crate) fn content_disposition(filename: &str, mime_type: &str) -> String {
    let is_inline = mime_type.starts_with("image/")
        || mime_type.starts_with("video/")
        || mime_type.starts_with("audio/")
        || mime_type == "application/pdf";
    format!(
        "{}; filename=\"{}\"",
        if is_inline { "inline" } else { "attachment" },
        filename.replace('"', "")
    )
}

async fn serve_signed_media(
    State(st): State<AppState>,
    Path((token, sig, _filename)): Path<(String, String, String)>,
) -> Response {
    if !auth::verify_media_token(&st.cfg.auth_secret, &token, &sig) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let row: Option<(String, String, String, i64)> = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        conn.query_row(
            "SELECT filename, mime_type, path, expires_at FROM media_blobs WHERE token=?1",
            [&token],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .ok()
    };
    let Some((filename, mime_type, path, expires_at)) = row else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if expires_at > 0 && db::now_ms() > expires_at {
        return StatusCode::GONE.into_response();
    }
    let Ok(bytes) = tokio::fs::read(&path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let disp = content_disposition(&filename, &mime_type);
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, mime_type),
            (header::CONTENT_DISPOSITION, disp),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_string()),
            (header::CACHE_CONTROL, "private, max-age=3600".to_string()),
        ],
        bytes,
    )
        .into_response()
}

async fn serve_desk_index() -> Response {
    if let Some((mime, bytes)) = embedded_asset("index.html") {
        return (StatusCode::OK, [(header::CONTENT_TYPE, mime)], bytes).into_response();
    }
    Html(
        "<!doctype html><html><body style='font-family:system-ui;padding:2rem'>\
         <h1>Yori</h1><p>Owner Desk assets not bundled yet. Run <code>npm --prefix web run build</code> and rebuild Yori.</p>\
         </body></html>",
    )
    .into_response()
}

async fn serve_desk_asset(Path(path): Path<String>) -> Response {
    let clean = path.trim_start_matches('/');
    if let Some((mime, bytes)) = embedded_asset(clean) {
        return (StatusCode::OK, [(header::CONTENT_TYPE, mime)], bytes).into_response();
    }
    serve_desk_index().await
}

async fn serve_root_asset(Path(path): Path<String>) -> Response {
    let key = format!("assets/{}", path.trim_start_matches('/'));
    if let Some((mime, bytes)) = embedded_asset(&key) {
        return (StatusCode::OK, [(header::CONTENT_TYPE, mime)], bytes).into_response();
    }
    StatusCode::NOT_FOUND.into_response()
}
