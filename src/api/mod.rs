macro_rules! try_res {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(r) => return r,
        }
    };
}

pub mod auth_desk;
pub mod desk;
pub mod handoff;
pub mod hub;
pub mod hub_proxy;
pub mod voice_ws;

use crate::auth;
use crate::channels::{email, linq, telegram, twilio, whatsapp_qr};
use crate::config::Config;
use crate::db::{self, Db};
use crate::kageha::KagehaClient;
use crate::router::{self, ChannelQueues};
use axum::body::Bytes;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{header, Extensions, HeaderMap, StatusCode, Uri};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{any, delete, get, patch, post, put};
use axum::{Json, Router};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::broadcast;

include!(concat!(env!("OUT_DIR"), "/web_assets.rs"));

pub const SSE_EVENT_ALLOWLIST: &[&str] = crate::manifest::MANIFEST_SSE_EVENT_ALLOWLIST;
const EMAIL_WEBHOOK_BODY_LIMIT: usize = 24 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct DeskEvent {
    pub tenant_id: String,
    pub kind: &'static str,
    pub payload: Option<String>,
}

impl DeskEvent {
    pub fn simple(tenant_id: impl Into<String>, kind: &'static str) -> Self {
        Self { tenant_id: tenant_id.into(), kind, payload: None }
    }

    pub fn with_json(tenant_id: impl Into<String>, kind: &'static str, payload: &Value) -> Self {
        Self { tenant_id: tenant_id.into(), kind, payload: Some(payload.to_string()) }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct RuntimeDiagnostics {
    pub kageha_state: String,
    pub kageha_source: String,
    pub kageha_error: Option<String>,
    pub kageha_bin_detected: bool,
    pub browser_state: String,
    pub mac_messages_state: String,
    pub mac_messages_error: Option<String>,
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
    pub workers: Arc<crate::kageha::WorkerPool>,
    pub whatsapp: Arc<whatsapp_qr::WhatsappSidecarManager>,
    pub runtime: Arc<std::sync::Mutex<RuntimeDiagnostics>>,
    pub shutdown: tokio::sync::watch::Receiver<bool>,
}

impl AppState {
    pub fn notify(&self, tenant_id: impl Into<String>, kind: &'static str) {
        let _ = self.events.send(DeskEvent::simple(tenant_id, kind));
    }
}

pub fn build_router(state: AppState) -> Router {
    use axum::extract::DefaultBodyLimit;
    Router::new()
        .route("/health", get(health))
        .route("/api/auth/magic", post(auth_magic_exchange))
        .route("/api/auth/invite", post(auth_invite_redeem))
        .route("/api/auth/login", post(auth_desk::auth_password_login).layer(DefaultBodyLimit::max(16 * 1024)))
        .route("/api/auth/pair", post(auth_desk::auth_pair_redeem).layer(DefaultBodyLimit::max(16 * 1024)))
        .route("/api/auth/local", post(auth_local_login))
        .route("/api/auth/me", get(auth_me))
        .route("/api/desk/auth/security", get(auth_desk::desk_auth_security))
        .route("/api/desk/auth/password", post(auth_desk::desk_set_password).layer(DefaultBodyLimit::max(16 * 1024)))
        .route("/api/desk/auth/pair-code", post(auth_desk::desk_create_pair_code))
        .route("/api/desk/auth/sessions/revoke-others", post(auth_desk::desk_revoke_other_sessions))
        .route("/api/desk/managed-proxy", get(hub_proxy::desk_managed_proxy_status))
        .route("/handoff/secret/{token}", get(handoff::secret).post(handoff::secret).layer(DefaultBodyLimit::max(64 * 1024)))
        .route("/connect/{token}", get(handoff::oauth_connect).head(handoff::oauth_connect).post(handoff::oauth_connect).layer(axum::middleware::from_fn(|req: axum::http::Request<axum::body::Body>, next: axum::middleware::Next| async move {
            const MAX_BYTES: usize = 8 * 1024;
            let err_headers = [
                ("cache-control", "no-store"),
                ("referrer-policy", "same-origin"),
                ("x-content-type-options", "nosniff"),
                ("content-security-policy", "default-src 'none'; form-action 'none'; frame-ancestors 'none'; base-uri 'none'"),
            ];
            let too_large = req
                .headers()
                .get(axum::http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<usize>().ok())
                .is_some_and(|n| n > MAX_BYTES);
            if too_large {
                return (StatusCode::PAYLOAD_TOO_LARGE, err_headers, "Request body too large.").into_response();
            }
            let (parts, body) = req.into_parts();
            let Ok(bytes) = axum::body::to_bytes(body, MAX_BYTES).await else {
                return (StatusCode::PAYLOAD_TOO_LARGE, err_headers, "Request body too large.").into_response();
            };
            next.run(axum::http::Request::from_parts(parts, axum::body::Body::from(bytes))).await
        })))
        .route("/handoff/{token}", get(handoff::page))
        .route("/handoff/{token}/state", get(handoff::state))
        .route("/handoff/{token}/frame", get(handoff::frame))
        .route("/handoff/{token}/op/{op}", post(handoff::op))
        .route("/handoff/{token}/done", post(handoff::done))
        .route("/handoff/{token}/live-ws", get(handoff::live_ws))
        .route("/handoff/{token}/ws", get(handoff::input_ws))
        .route("/api/desk/overview", get(desk::overview))
        .route("/api/desk/messages", get(desk::list_messages))
        .route("/api/desk/search", get(desk::search_messages))
        .route("/api/desk/outbox/{id}/cancel", post(desk::cancel_outbox))
        .route("/api/desk/readiness", get(desk::readiness))
        .route("/api/desk/ledger/verify", get(desk::verify_ledger))
        .route("/api/desk/ledger/checkpoint", post(desk::checkpoint_ledger))
        .route("/api/desk/usage", get(desk::usage_report))
        .route("/api/desk/allowance", get(desk::get_allowance))
        .route("/api/desk/allowance/consent", post(desk::set_allowance_consent))
        .route("/api/desk/stream", get(desk::event_stream))
        .route("/api/desk/send", post(desk::send_message))
        .route("/api/desk/approvals", post(desk::decide_approval))
        .route("/api/desk/approvals/{id}", post(desk::decide_approval_by_id))
        .route("/api/desk/questions", post(desk::answer_question))
        .route("/api/desk/decisions/{id}/refresh", post(desk::refresh_decision))
        .route("/api/desk/threads/{id}", patch(desk::rename_thread))
        .route("/api/desk/threads/{id}/control", post(desk::thread_control))
        .route("/api/desk/threads/{id}/staff", get(desk::thread_staff))
        .route("/api/desk/threads/{id}/staff/{job_id}/stop", post(desk::stop_thread_staff))
        .route("/api/desk/threads/{id}/browser/state", get(handoff::desk_browser_state))
        .route("/api/desk/threads/{id}/browser/frame", get(handoff::desk_browser_frame))
        .route("/api/desk/threads/{id}/browser/live-ws", get(handoff::desk_browser_live_ws))
        .route("/api/desk/threads/{id}/browser/ws", get(handoff::desk_browser_input_ws))
        .route("/api/desk/threads/{id}/browser/take", post(handoff::desk_browser_take))
        .route("/api/desk/threads/{id}/browser/renew", post(handoff::desk_browser_renew))
        .route("/api/desk/threads/{id}/browser/action", post(handoff::desk_browser_action))
        .route("/api/desk/threads/{id}/browser/return", post(handoff::desk_browser_return))
        .route("/api/desk/staff", get(desk::list_staff))
        .route("/api/desk/staff/draft", post(desk::draft_staff))
        .route("/api/desk/staff/{agent_id}", put(desk::upsert_staff).delete(desk::delete_staff))
        .route("/api/desk/profile", get(desk::get_profile).put(desk::put_profile).delete(desk::delete_profile))
        .route("/api/desk/schedules", get(desk::list_schedules).post(desk::create_schedule))
        .route("/api/desk/schedules/{id}", get(desk::get_schedule).patch(desk::update_schedule).delete(desk::delete_schedule))
        .route("/api/desk/schedules/{id}/pause", post(desk::pause_schedule))
        .route("/api/desk/schedules/{id}/resume", post(desk::resume_schedule))
        .route("/api/desk/schedules/{id}/run", post(desk::run_schedule))
        .route("/api/desk/channels", get(desk::channels_status))
        .route("/api/desk/channels/linq", put(desk::update_linq_channel))
        .route("/api/desk/channels/telegram", put(desk::update_telegram_channel))
        .route("/api/desk/channels/whatsapp", put(desk::update_whatsapp_channel))
        .route("/api/desk/channels/whatsapp/start", post(desk::start_whatsapp_sidecar))
        .route("/api/desk/channels/whatsapp/stop", post(desk::stop_whatsapp_sidecar))
        .route("/api/desk/channels/email", put(desk::update_email_channel))
        .route("/api/desk/channels/linq/pending", post(desk::resolve_linq_pending))
        .route("/api/desk/links", get(desk::list_channel_links))
        .route("/api/desk/links/challenge", post(desk::issue_channel_link_challenge))
        .route("/api/desk/links/{id}/revoke", post(desk::revoke_channel_link))
        .route("/api/desk/links/{id}/test-ping", post(desk::test_verified_link))
        .route("/api/desk/voice/calls", post(desk::start_delegated_voice_call))
        .route("/api/desk/voice/calls/{id}/takeover", post(desk::takeover_voice_call))
        .route("/api/desk/voice/calls/{id}/hangup", post(desk::hangup_voice_call))
        .route("/api/desk/voice/calls/{id}/offers/{offer_id}/decide", post(desk::decide_voice_offer))
        .route("/api/desk/voice/calls/{id}/return-control", post(desk::return_voice_control))
        .route("/api/desk/preferences", put(desk::update_owner_preferences))
        .route("/api/desk/tunnel", get(desk::tunnel_status))
        .route("/api/desk/tunnel/start", post(desk::tunnel_start))
        .route("/api/desk/tunnel/stop", post(desk::tunnel_stop))
        .route("/api/desk/settings", put(desk::update_tenant_settings))
        .route("/api/desk/kageha", put(desk::update_kageha_connection))
        .route("/api/desk/integrations", get(desk::list_integrations))
        .route("/api/desk/integrations/{provider}/apply-defaults", post(desk::apply_oauth_defaults))
        .route("/api/desk/kageha/{*path}", any(desk::proxy_kageha))
        .route("/api/mcp/oauth/callback", get(desk::public_mcp_oauth_callback))
        .route("/t/{tenant}/api/mcp/oauth/callback", get(desk::public_tenant_mcp_oauth_callback))
        .route("/api/integrations/{*path}", any(desk::public_integration_proxy))
        .route("/t/{tenant}/api/integrations/{*path}", any(desk::public_tenant_integration_proxy))
        .route("/api/desk/share-target", post(desk::share_target).layer(DefaultBodyLimit::max(66 * 1024 * 1024)))
        .route("/api/desk/share-draft/{draft_id}", get(desk::get_share_draft))
        .route("/api/desk/capture/token", get(desk::capture_token_status).post(desk::capture_token_mint).delete(desk::capture_token_revoke))
        .route("/api/desk/capture", post(desk::capture).layer(DefaultBodyLimit::max(18 * 1024 * 1024)))
        .route("/api/desk/push/vapid-key", get(desk::push_vapid_key))
        .route("/api/desk/push/subscribe", post(desk::push_subscribe).delete(desk::push_unsubscribe))
        .route("/api/desk/push/subscribe/{id}", delete(desk::push_unsubscribe_by_id))
        .route("/api/desk/push/test", post(desk::push_test))
        .route("/api/desk/files", get(desk::list_files).post(desk::upload_file).layer(DefaultBodyLimit::max(18 * 1024 * 1024)))
        .route("/api/desk/files/{token}", get(desk::download_file).delete(desk::delete_file))
        .route("/api/desk/invites", get(hub::desk_list_invites).post(hub::desk_create_invite))
        .route("/api/desk/invites/{id}/reissue", post(hub::desk_reissue_invite))
        .route("/api/media/{token}/{sig}/{filename}", get(serve_signed_media))
        .route("/api/hub/tenants", get(hub::list_tenants).post(hub::create_tenant))
        .route("/api/hub/tenants/{id}/suspend", post(hub::suspend_tenant))
        .route("/api/hub/tenants/{id}/resume", post(hub::resume_tenant))
        .route("/api/hub/tenants/{id}/teardown", post(hub::teardown_tenant))
        .route("/api/hub/tenants/{id}/gateway-token", post(hub::issue_tenant_gateway_token))
        .route("/api/hub/tenants/{id}/allowance", post(hub::configure_tenant_allowance))
        .route("/api/hub/tenants/{id}/invite-quota", put(hub::set_tenant_invite_quota))
        .route("/api/hub/tenants/{id}/proxy-token", post(hub_proxy::issue_tenant_proxy_token).layer(DefaultBodyLimit::max(64 * 1024)))
        .route("/api/hub/tenants/{id}/proxy-limits", put(hub_proxy::set_tenant_proxy_limits).layer(DefaultBodyLimit::max(64 * 1024)))
        .route("/api/managed/v1/models", get(hub_proxy::managed_llm_models))
        .route("/api/managed/v1/chat/completions", post(hub_proxy::managed_llm_chat).layer(DefaultBodyLimit::max(8 * 1024 * 1024)))
        .route("/api/managed/v1/responses", post(hub_proxy::managed_llm_responses).layer(DefaultBodyLimit::max(8 * 1024 * 1024)))
        .route("/api/managed/search", post(hub_proxy::managed_search).layer(DefaultBodyLimit::max(64 * 1024)))
        .route("/api/hub/workers", get(hub::list_workers))
        .route("/api/hub/invites", post(hub::create_invite))
        .route("/api/hub/provision/redeem", post(hub::provision_redeem))
        .route("/api/hub/provision/{id}/retry", post(hub::provision_retry))
        .route("/api/hub/provision/reap", post(hub::provision_reap))
        .route("/api/hub/gateway/deliver", post(hub::gateway_deliver))
        .route("/api/hub/email/inbound", post(hub::shared_email_inbound).layer(DefaultBodyLimit::max(EMAIL_WEBHOOK_BODY_LIMIT)))
        .route("/api/hub/bridge/token", post(hub::issue_bridge_token))
        .route("/api/hub/bridge/inbound", post(hub::bridge_inbound))
        .route("/api/hub/bridge/outbox", get(hub::bridge_outbox))
        .route("/api/hub/bridge/ack", post(hub::bridge_ack))
        .route("/hooks/telegram", post(hook_telegram))
        .route("/hooks/linq", post(hook_linq))
        .route("/hooks/twilio/sms", post(hook_twilio_sms))
        .route("/hooks/twilio/whatsapp", post(hook_twilio_whatsapp))
        .route("/hooks/twilio/voice", post(hook_twilio_voice))
        .route("/hooks/twilio/voice/delegated/{call_id}", post(hook_twilio_delegated_voice))
        .route("/hooks/twilio/voice/status/{call_id}", post(hook_twilio_voice_status))
        .route("/hooks/twilio/voice/owner-leg/{call_id}", post(hook_twilio_voice_owner_leg))
        .route("/hooks/whatsapp-qr", post(hook_whatsapp_qr))
        .route("/hooks/email", post(hook_email).layer(DefaultBodyLimit::max(EMAIL_WEBHOOK_BODY_LIMIT)))
        .route("/", get(serve_desk_index))
        .route("/desk", get(serve_desk_index))
        .route("/desk/", get(serve_desk_index))
        .route("/desk/{*path}", get(serve_desk_asset))
        .route("/assets/{*path}", get(serve_root_asset))
        .with_state(state)
}

async fn health(State(st): State<AppState>) -> Json<Value> {
    let tenants = st.db.lock().ok().and_then(|c| db::list_tenants(&c).ok()).unwrap_or_default();
    let kageha_reachable = match tenants.iter().find(|t| t.id == db::DEFAULT_TENANT) {
        Some(t) => {
            let (url, token, _) = db::effective_kageha(&st.cfg, t);
            !url.trim().is_empty() && KagehaClient::new(url, token).health_check_timeout(2).await.is_ok()
        }
        None => false,
    };
    let kageha_state = st.runtime.lock().ok().map(|r| r.kageha_state.clone()).unwrap_or_default();
    Json(json!({
        "ok": true,
        "service": "yori",
        "version": env!("CARGO_PKG_VERSION"),
        "git_sha": env!("YORI_GIT_SHA"),
        "mode": st.cfg.mode,
        "tenants": tenants.len(),
        "kageha_reachable": kageha_reachable,
        "kageha_state": kageha_state,
    }))
}

fn hdr(headers: &HeaderMap, name: impl header::AsHeaderName) -> Option<&str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

pub(crate) fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    hdr(headers, header::AUTHORIZATION)
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
}

pub fn extract_session(st: &AppState, headers: &HeaderMap) -> Result<auth::SessionAuth, StatusCode> {
    let verify = |tok: &str| -> Result<Option<auth::SessionAuth>, StatusCode> {
        let conn = st.db.lock().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok(auth::verify_and_slide_session(&conn, tok).ok().flatten())
    };
    if let Some(raw) = hdr(headers, header::COOKIE).and_then(|c| auth::parse_cookie(c, auth::SESSION_COOKIE_NAME)) {
        if let Some(sess) = verify(raw)? {
            return Ok(sess);
        }
    }
    if let Some(token) = bearer_token(headers) {
        if st.cfg.mode == crate::config::Mode::Local
            && auth::ct_eq(token.as_bytes(), st.local_bootstrap_token.as_bytes())
        {
            return Ok(auth::SessionAuth { tenant_id: db::DEFAULT_TENANT.into(), role: "owner".into(), token_hash: None });
        }
        if let Some(sess) = verify(token)? {
            return Ok(sess);
        }
    }
    Err(StatusCode::UNAUTHORIZED)
}

fn session_cookie_header(raw_token: &str, secure: bool) -> String {
    let sec = if secure { "; Secure" } else { "" };
    format!(
        "{}={}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}{}",
        auth::SESSION_COOKIE_NAME, raw_token, crate::config::policy::SESSION_TTL_MS / 1000, sec
    )
}

pub(crate) fn has_proxy_headers(headers: &HeaderMap) -> bool {
    [
        "x-forwarded-for", "x-forwarded-host", "x-forwarded-proto", "forwarded",
        "cf-connecting-ip", "cf-ray", "x-real-ip", "true-client-ip", "via",
    ]
    .iter()
    .any(|h| headers.contains_key(*h))
}

fn authority_host(authority: &str) -> &str {
    if authority.starts_with('[') {
        authority.split(']').next().unwrap_or("").trim_start_matches('[')
    } else {
        authority.split(':').next().unwrap_or("")
    }
}

fn is_loopback_host_str(host: &str) -> bool {
    matches!(authority_host(host), "127.0.0.1" | "localhost" | "::1")
}

fn is_loopback_origin_url(val: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(val.trim()) else { return false };
    matches!(url.scheme(), "http" | "https")
        && url.username().is_empty()
        && url.password().is_none()
        && matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "::1" | "[::1]"))
}

fn is_loopback_host(headers: &HeaderMap) -> bool {
    !has_proxy_headers(headers)
        && hdr(headers, header::HOST).is_some_and(is_loopback_host_str)
        && [header::ORIGIN, header::REFERER]
            .into_iter()
            .all(|h| hdr(headers, h).is_none_or(is_loopback_origin_url))
}

fn is_https_request(st: &AppState, headers: &HeaderMap) -> bool {
    hdr(headers, "x-forwarded-proto").is_some_and(|p| p.eq_ignore_ascii_case("https"))
        || (!is_loopback_host(headers) && st.cfg.public_url.starts_with("https://"))
}

fn is_tenant_active(conn: &rusqlite::Connection, tenant_id: &str) -> bool {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM tenants WHERE id=?1 AND status='active')")
        .and_then(|mut s| s.query_row([tenant_id], |r| r.get::<_, bool>(0)))
        .unwrap_or(false)
}

pub(crate) fn safe_external_error_summary(err: &str) -> String {
    let low = err.to_ascii_lowercase();
    if low.contains("no ready model") || low.contains("default model") {
        return "No AI model is connected yet. Open Personal Desk -> Settings -> AI Models to connect one.".into();
    }
    if low.contains("vault") && low.contains("lock") {
        return "Kageha's credential vault is locked. Open Personal Desk to unlock it.".into();
    }
    if low.contains("error sending request") || low.contains("connection refused") || low.contains("unreachable") {
        return "Yori couldn't reach Kageha right now. Check Personal Desk -> Settings -> Runtime.".into();
    }
    "Sorry, I hit a snag handling that. Check Personal Desk for details.".into()
}

pub(crate) fn enqueue_inbound_error(db: &Db, cfg: &Config, msg: &crate::channels::InboundMessage, err: &str) {
    let body = safe_external_error_summary(err);
    let now = db::now_ms();
    if let Ok(conn) = db.lock() {
        let Ok(Some(tenant)) = db::get_tenant(&conn, &msg.tenant_id) else { return };
        let Ok(Some(link)) = db::find_active_verified_link(&conn, &msg.channel_id, &msg.provider_account, &msg.peer_id, now) else {
            eprintln!("Suppressed error reply for {} peer={} (unverified or revoked link)", msg.channel_id, msg.peer_id);
            return;
        };
        if link.tenant_id != msg.tenant_id { return; }
        let dedupe = msg.external_msg_id.as_deref().map(|id| format!("err:{}:{id}", msg.channel_id));
        match crate::outbound_gate::enqueue_gated_with_meta(
            &conn,
            &crate::outbound_gate::OutboundRequest {
                tenant: &tenant,
                channel_id: &msg.channel_id,
                peer_id: &msg.peer_id,
                thread_id: None,
                category: crate::outbound_gate::MessageCategory::Reply,
                dedupe_key: dedupe.as_deref(),
                body: &body,
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: cfg.proactive_cap_per_hour,
            },
            &crate::outbound_gate::DeliveryMeta {
                destination_link_id: Some(&link.id),
                provider_account: &link.provider_account,
                ..Default::default()
            },
            now,
        ) {
            Ok(Some(row)) if row.delivery_state != "queued" => {
                eprintln!(
                    "Held/suppressed error reply for {} peer={} via outbound_gate (state={}, reason={})",
                    msg.channel_id, msg.peer_id, row.delivery_state, row.suppression_reason.as_deref().unwrap_or("none")
                );
            }
            Err(e) => eprintln!("Failed to enqueue gated error reply for {}: {e}", msg.channel_id),
            _ => {}
        }
    }
}

fn issue_session_response(st: &AppState, headers: &HeaderMap, tenant_id: &str, include_token: bool) -> Response {
    let raw = match st.db.lock() {
        Ok(conn) => {
            let _ = db::mark_tenant_claimed(&conn, tenant_id);
            match auth::create_session(&conn, tenant_id, "owner") {
                Ok(r) => r,
                Err(e) => return err_json(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            }
        }
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    session_cookie_response(st, headers, tenant_id, &raw, include_token)
}

pub(crate) fn session_cookie_response(
    st: &AppState,
    headers: &HeaderMap,
    tenant_id: &str,
    raw_token: &str,
    include_token: bool,
) -> Response {
    let secure = is_https_request(st, headers);
    let mut payload = json!({ "ok": true, "tenant_id": tenant_id });
    if include_token {
        payload["token"] = json!(raw_token);
    }
    (
        StatusCode::OK,
        [
            (header::SET_COOKIE, session_cookie_header(raw_token, secure)),
            (header::CACHE_CONTROL, "no-store".to_string()),
        ],
        Json(payload),
    )
        .into_response()
}

async fn auth_local_login(
    State(st): State<AppState>,
    extensions: Extensions,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if st.cfg.mode != crate::config::Mode::Local {
        return err_json(StatusCode::FORBIDDEN, "Local login disabled in hub mode");
    }
    let token = body["token"].as_str().unwrap_or("").trim();
    if !token.is_empty() {
        if !auth::ct_eq(token.as_bytes(), st.local_bootstrap_token.as_bytes()) {
            return err_json(StatusCode::UNAUTHORIZED, "Invalid local token");
        }
    } else if !is_loopback_host(&headers)
        || extensions
            .get::<ConnectInfo<SocketAddr>>()
            .is_some_and(|ConnectInfo(addr)| !addr.ip().is_loopback())
    {
        return err_json(StatusCode::FORBIDDEN, "Local sign-in requires localhost or a valid bootstrap token");
    }
    issue_session_response(&st, &headers, db::DEFAULT_TENANT, true)
}

async fn auth_magic_exchange(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let token = body["token"].as_str().unwrap_or("");
    let now = db::now_ms();
    let Some(tenant_id) = auth::verify_magic_token(&st.cfg.auth_secret, token, now) else {
        return err_json(StatusCode::UNAUTHORIZED, "Invalid or expired sign-in link");
    };
    let Ok(conn) = st.db.lock() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    if !is_tenant_active(&conn, &tenant_id) {
        return err_json(StatusCode::FORBIDDEN, "Tenant is suspended or inactive");
    }
    match db::burn_kv_once(&conn, &tenant_id, "magic_burn", token, now + auth::MAGIC_LINK_TTL_MS, now) {
        Ok(true) => {}
        Ok(false) => return err_json(StatusCode::UNAUTHORIZED, "Sign-in link already used"),
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
    drop(conn);
    issue_session_response(&st, &headers, &tenant_id, false)
}

async fn auth_invite_redeem(State(st): State<AppState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    let code = body["code"].as_str().unwrap_or("").trim();
    if code.is_empty() { return err_json(StatusCode::BAD_REQUEST, "code is required"); }
    let needs_managed = st.cfg.mode == crate::config::Mode::Hub || st.db.lock().ok().is_some_and(|c| {
        c.query_row("SELECT t.status FROM invites i JOIN tenants t ON t.id=i.tenant_id WHERE i.code_hash=?1", [auth::sha256_hex(code)], |r| r.get::<_, String>(0))
            .ok().is_some_and(|s| s == "provisioning")
    });
    let tenant_id = if needs_managed {
        let redeemer = body["redeemer_id"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("owner");
        match hub::provision_redeem_for_auth(&st, code, redeemer).await { Ok(tid) => tid, Err(resp) => return resp }
    } else {
        match st.db.lock() {
            Ok(conn) => match auth::redeem_invite(&conn, code) {
                Ok(Some(t)) => t,
                Ok(None) => return err_json(StatusCode::UNAUTHORIZED, "Invalid or expired invite"),
                Err(e) => return err_json(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            },
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    };
    issue_session_response(&st, &headers, &tenant_id, false)
}

async fn auth_me(State(st): State<AppState>, headers: HeaderMap) -> Response {
    match extract_session(&st, &headers) {
        Ok(sess) => Json(json!({
            "authenticated": true, "tenant_id": sess.tenant_id, "role": sess.role, "mode": st.cfg.mode,
        })).into_response(),
        Err(_) => Json(json!({ "authenticated": false, "mode": st.cfg.mode })).into_response(),
    }
}

pub(crate) fn record_inbound(
    conn: &rusqlite::Connection,
    msg: &crate::channels::InboundMessage,
) -> Result<db::IntakeOutcome, StatusCode> {
    record_inbound_event(conn, msg, None)
}

pub(crate) fn record_inbound_with_thread(
    conn: &rusqlite::Connection,
    msg: &crate::channels::InboundMessage,
    thread_binding: Option<(&str, &str)>,
) -> Result<db::IntakeOutcome, StatusCode> {
    db::record_inbound_intake(conn, &db::InboundIntake::from_message(msg, None, thread_binding))
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

pub(crate) fn record_inbound_event(
    conn: &rusqlite::Connection, msg: &crate::channels::InboundMessage, event_id: Option<&str>,
) -> Result<db::IntakeOutcome, StatusCode> {
    db::record_inbound_intake(conn, &db::InboundIntake::from_message(msg, event_id, None))
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

pub(crate) fn spawn_durable_inbound(
    st: &AppState,
    req_row: db::InboundRequestRow,
    msg: crate::channels::InboundMessage,
    reply_on_err: bool,
) {
    let (db, cfg, queues, events, tid) = (
        st.db.clone(), st.cfg.clone(), st.queues.clone(), st.events.clone(), msg.tenant_id.clone(),
    );
    tokio::spawn(async move {
        let _ = events.send(DeskEvent::simple(tid.clone(), "inbound"));
        if let Err(e) = router::handle_durable_inbound(db.clone(), cfg.clone(), queues, req_row, msg.clone()).await {
            eprintln!("{} hook error: {e}", msg.channel_id);
            if reply_on_err {
                enqueue_inbound_error(&db, &cfg, &msg, &e);
            }
        }
        let _ = events.send(DeskEvent::simple(tid, "update"));
    });
}

async fn admit_webhook_reaction(st: &AppState, label: &'static str, rx: crate::channels::InboundReaction) -> StatusCode {
    match router::admit_inbound_reaction_durable(&st.db, &st.cfg, rx, None) {
        Ok(router::ReactionIntake::DurableApproval(b)) => {
            spawn_durable_inbound(st, b.0, b.1, true);
            StatusCode::OK
        }
        Ok(router::ReactionIntake::Handled(tid) | router::ReactionIntake::NeedsConfirm(tid)) => {
            st.notify(&tid, "update");
            StatusCode::OK
        }
        Ok(router::ReactionIntake::Ignored) => StatusCode::OK,
        Ok(router::ReactionIntake::DurableRemember(req_row)) => {
            let (db, cfg, queues) = (st.db.clone(), st.cfg.clone(), st.queues.clone());
            tokio::spawn(async move {
                if let Err(e) = router::execute_remember_reaction(db, cfg, queues, *req_row).await {
                    eprintln!("{label} webhook remember reaction deferred: {e}");
                }
            });
            StatusCode::OK
        }
        Err(code) => code,
    }
}

fn persist_webhook_event(
    st: &AppState,
    mut msg: crate::channels::InboundMessage,
    provider_account: &str,
    event_id: Option<&str>,
) -> Result<(), StatusCode> {
    if msg.provider_account.is_empty() {
        msg.provider_account = provider_account.to_string();
    }
    let intake = {
        let conn = st.db.lock().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let tx = conn.unchecked_transaction().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        // Resolve authoritative tenant BEFORE durable intake — fail closed on cross-tenant impersonation.
        let mut active_link_id: Option<String> = None;
        if msg.channel_id != "desk" {
            if let Some(link) = db::find_active_verified_link(
                &tx, &msg.channel_id, &msg.provider_account, &msg.peer_id, db::now_ms(),
            )
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
            {
                if msg.tenant_id != db::DEFAULT_TENANT && link.tenant_id != msg.tenant_id {
                    return Err(StatusCode::FORBIDDEN);
                }
                msg.tenant_id = link.tenant_id;
                active_link_id = Some(link.id);
            }
        }
        if !is_tenant_active(&tx, &msg.tenant_id) {
            return Err(StatusCode::FORBIDDEN);
        }
        let mut outcome = record_inbound_event(&tx, &msg, event_id)?;
        if let db::IntakeOutcome::Created(ref mut req_row) = outcome {
            router::finalize_inbound_intake_tx(&tx, req_row, &msg, active_link_id.as_deref())
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        }
        tx.commit().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        outcome
    };
    if let db::IntakeOutcome::Created(req_row) = intake {
        spawn_durable_inbound(st, req_row, msg, true);
    }
    Ok(())
}

fn persist_webhook_inbound(
    st: &AppState,
    msg: crate::channels::InboundMessage,
    provider_account: &str,
) -> Result<(), StatusCode> {
    persist_webhook_event(st, msg, provider_account, None)
}

fn query_tenant(q: &HashMap<String, String>) -> &str {
    q.get("tenant").map(String::as_str).unwrap_or(db::DEFAULT_TENANT)
}

fn check_webhook_secret(
    configured: Option<&str>,
    provided: Option<&str>,
) -> Result<(), StatusCode> {
    match configured.map(str::trim).filter(|s| !s.is_empty()) {
        Some(secret) if auth::verify_telegram_secret(secret, provided) => Ok(()),
        _ => Err(StatusCode::UNAUTHORIZED),
    }
}

async fn hook_telegram(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(payload): Json<Value>,
) -> StatusCode {
    let tenant_id = query_tenant(&q);
    let tg_cfg = st
        .db
        .lock()
        .map(|c| db::resolve_telegram_config(&c, tenant_id, &st.cfg.telegram).0)
        .unwrap_or_else(|_| st.cfg.telegram.clone());
    if let Err(code) = check_webhook_secret(
        tg_cfg.webhook_secret.as_deref(),
        hdr(&headers, "x-telegram-bot-api-secret-token"),
    ) {
        return code;
    }
    if let Some(callback) = payload.get("callback_query") {
        // Sender metadata must come from Telegram even on the local webhook.
        if tg_cfg.webhook_secret.as_deref().is_none_or(|s| s.trim().is_empty()) { return StatusCode::UNAUTHORIZED; }
        telegram::handle_callback(&st.db, &st.cfg, &st.queues, &st.http, &tg_cfg, Some(tenant_id), callback).await;
    } else if payload.get("message_reaction").is_some() {
        if tg_cfg.webhook_secret.as_deref().is_none_or(|s| s.trim().is_empty()) { return StatusCode::UNAUTHORIZED; }
        if let Some(mut rx) = telegram::parse_reaction(&payload, tenant_id, &tg_cfg.allowed_chat_ids) {
            rx.provider_account = tg_cfg.bot_token.as_deref().and_then(|t| t.split(':').next()).unwrap_or("bot").to_string();
            return admit_webhook_reaction(&st, "Telegram", rx).await;
        }
    } else if let Some(msg) = telegram::parse_update(&payload, tenant_id, &tg_cfg.allowed_chat_ids) {
        let event = payload["update_id"].as_i64().map(|uid| format!("upd:{uid}"));
        let account = tg_cfg.bot_token.as_deref().and_then(|t| t.split(':').next()).unwrap_or("bot");
        if let Err(code) = persist_webhook_event(&st, msg, account, event.as_deref()) {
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
    let tenant_id = query_tenant(&q);
    let (linq_cfg, tenant_own_token) = st
        .db
        .lock()
        .map(|c| (db::resolve_linq_config(&c, tenant_id, &st.cfg.linq).0, db::tenant_has_own_linq_token(&c, tenant_id)))
        .unwrap_or_else(|_| (st.cfg.linq.clone(), false));
    let Some(secret) = linq_cfg.webhook_secret.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return StatusCode::UNAUTHORIZED;
    };
    let sig = hdr(&headers, "x-webhook-signature").unwrap_or("");
    let ts = hdr(&headers, "x-webhook-timestamp").unwrap_or("");
    if !auth::verify_linq_signature(secret, ts, &body, sig) {
        return StatusCode::UNAUTHORIZED;
    }
    let Ok(payload) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    let bound_account = if tenant_own_token {
        Some(format!("own:{tenant_id}"))
    } else {
        linq_cfg.from_number.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
    };
    match linq::parse_webhook(&payload, tenant_id, &linq_cfg.allowed_senders) {
        linq::LinqWebhookOutcome::Ignored => {}
        linq::LinqWebhookOutcome::PendingSender { sender, chat_id, preview } => {
            if let Ok(conn) = st.db.lock() {
                let _ = db::record_pending_linq_sender(&conn, tenant_id, &sender, chat_id.as_deref(), &preview);
            }
            st.notify(tenant_id, "update");
        }
        linq::LinqWebhookOutcome::Reaction(mut rx) => {
            if let Some(acc) = bound_account.as_deref() {
                rx.provider_account = acc.to_string();
            } else if tenant_id != db::DEFAULT_TENANT {
                return StatusCode::FORBIDDEN;
            }
            return admit_webhook_reaction(&st, "Linq", rx).await;
        }
        linq::LinqWebhookOutcome::Accepted(mut msg) => {
            let ext_for_tapback = msg.external_msg_id.clone();
            if let Some(acc) = bound_account.as_deref() {
                msg.provider_account = acc.to_string();
            } else if tenant_id != db::DEFAULT_TENANT {
                return StatusCode::FORBIDDEN;
            }
            if let Err(code) = persist_webhook_inbound(&st, msg, bound_account.as_deref().unwrap_or("")) {
                return code;
            }
            if linq_cfg.api_token.is_some() {
                if let Some(ext_id) = ext_for_tapback {
                    let (http, cfg_clone) = (st.http.clone(), linq_cfg.clone());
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
    form_urlencoded::parse(bytes).into_owned().collect()
}

fn req_path_and_query(uri: &Uri) -> &str {
    uri.path_and_query().map(|pq| pq.as_str()).unwrap_or(uri.path())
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
    let sig = hdr(headers, "x-twilio-signature").unwrap_or("");
    let mut pairs: Vec<(String, String)> = form.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    let public_url = st
        .db
        .lock()
        .ok()
        .and_then(|conn| db::get_tenant(&conn, tenant_id).ok().flatten())
        .map(|t| desk::carrier_public_url(st, &t))
        .unwrap_or_else(|| st.cfg.public_url.trim_end_matches('/').to_string());
    auth::verify_twilio_signature(token, &format!("{public_url}{}", req_path_and_query(uri)), &pairs, sig)
}

pub(crate) fn err_json(code: StatusCode, msg: impl Into<String>) -> Response {
    (code, Json(json!({ "ok": false, "error": msg.into() }))).into_response()
}

fn xml_ok(body: impl Into<String>) -> Response {
    (StatusCode::OK, [(header::CONTENT_TYPE, "application/xml")], body.into()).into_response()
}

fn verified_twilio_form<'a>(
    st: &AppState,
    headers: &HeaderMap,
    uri: &Uri,
    q: &'a HashMap<String, String>,
    body: &[u8],
) -> Result<(HashMap<String, String>, &'a str), Response> {
    let form = parse_form_urlencoded(body);
    let tenant_id = query_tenant(q);
    if !verify_twilio_req(st, tenant_id, headers, uri, &form) {
        return Err(StatusCode::UNAUTHORIZED.into_response());
    }
    Ok((form, tenant_id))
}

fn load_tenant_or_404(st: &AppState, tenant_id: &str) -> Result<db::Tenant, Response> {
    st.db
        .lock()
        .ok()
        .and_then(|conn| db::get_tenant(&conn, tenant_id).ok().flatten())
        .ok_or_else(|| StatusCode::NOT_FOUND.into_response())
}

fn twilio_seq(form: &HashMap<String, String>) -> &str {
    form.get("SequenceNumber")
        .or_else(|| form.get("CallDuration"))
        .map(String::as_str)
        .unwrap_or("0")
}

fn hook_twilio_messaging(
    st: &AppState,
    headers: &HeaderMap,
    uri: &Uri,
    q: &HashMap<String, String>,
    body: &[u8],
    whatsapp: bool,
) -> Response {
    let (form, tenant_id) = try_res!(verified_twilio_form(st, headers, uri, q, body));
    if let Some(msg) = twilio::parse_inbound_form(&form, tenant_id, whatsapp) {
        let account = st.cfg.twilio.account_sid.as_deref().unwrap_or("");
        if let Err(code) = persist_webhook_inbound(st, msg, account) {
            return code.into_response();
        }
    }
    xml_ok("<Response></Response>")
}

async fn hook_twilio_sms(State(st): State<AppState>, headers: HeaderMap, uri: Uri, Query(q): Query<HashMap<String, String>>, body: Bytes) -> Response {
    hook_twilio_messaging(&st, &headers, &uri, &q, &body, false)
}
async fn hook_twilio_whatsapp(State(st): State<AppState>, headers: HeaderMap, uri: Uri, Query(q): Query<HashMap<String, String>>, body: Bytes) -> Response {
    hook_twilio_messaging(&st, &headers, &uri, &q, &body, true)
}
async fn hook_twilio_voice(State(st): State<AppState>, headers: HeaderMap, uri: Uri, Query(q): Query<HashMap<String, String>>, body: Bytes) -> Response {
    let (form, tenant_id) = try_res!(verified_twilio_form(&st, &headers, &uri, &q, &body));
    let gather_action = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/hooks/twilio/voice");
    let twiml = if let Some(mut msg) = twilio::parse_inbound_form(&form, tenant_id, false) {
        msg.channel_id = "twilio_voice".into();
        let call_sid = form.get("CallSid").map(String::as_str).unwrap_or("call");
        let turn_digest = auth::sha256_hex(&format!("{}:{}:{}:{}", call_sid, twilio_seq(&form), form.get("Digits").map(String::as_str).unwrap_or(""), msg.text));
        msg.external_msg_id = Some(format!("voice:{call_sid}:{}", &turn_digest[..16]));
        match persist_webhook_inbound(&st, msg, "") {
            Ok(()) => twilio::voice_twiml("I received your request. Check Owner Desk for updates.", Some(gather_action)),
            Err(_) => twilio::voice_twiml("Sorry, I ran into an issue. Please try again.", None),
        }
    } else { twilio::voice_twiml("Hi, this is Yori. How can I help?", Some(gather_action)) };
    xml_ok(twiml)
}

async fn hook_twilio_delegated_voice(
    State(st): State<AppState>,
    Path(call_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let (form, tenant_id) = try_res!(verified_twilio_form(&st, &headers, &uri, &q, &body));
    let tenant = try_res!(load_tenant_or_404(&st, tenant_id));
    let kageha = KagehaClient::for_tenant(&st.cfg, &tenant);
    let call = match kageha
        .proxy_raw(reqwest::Method::GET, &format!("voice/calls/{call_id}"), None, Vec::new(), None)
        .await
    {
        Ok((200..=299, _, _, bytes)) => serde_json::from_slice::<Value>(&bytes).ok().and_then(|v| v.get("call").cloned()),
        _ => None,
    };
    let Some(call) = call else {
        return xml_ok(twilio::voice_twiml_hangup(Some("This call session is no longer active. Goodbye.")));
    };
    let call_sid = form.get("CallSid").map(String::as_str).unwrap_or("call");
    let gather_action = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/hooks/twilio/voice");
    // Owner takeover / silence MUST be respected fail-closed.
    if call["yori_silenced"].as_bool() == Some(true) || call["speaking_authority"].as_str() != Some("assistant") {
        return xml_ok(twilio::voice_twiml_silent());
    }
    let call_status = call["call_status"].as_str().unwrap_or("dialing");
    if matches!(call_status, "disconnected" | "terminated") {
        return xml_ok(twilio::voice_twiml_hangup(Some("Thank you, goodbye.")));
    }
    if call_status == "on_hold_for_owner" {
        return xml_ok(twilio::voice_twiml_hold("One moment please, I am checking with the owner.", gather_action));
    }
    if call["call_connected_at"].is_null() {
        let _ = desk::post_voice_event(
            &kageha, &call_id, &json!({ "event_id": format!("tw-conn:{call_sid}"), "kind": "connected", "carrier_leg_id": call_sid }),
        ).await;
    }
    let speech = form.get("SpeechResult").or_else(|| form.get("Digits")).map(|s| s.trim()).unwrap_or("");
    let candidate_utterance = if speech.is_empty() {
        let disclosure = call["assistant_disclosure"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("Hi, I am Yori, an AI assistant calling on behalf of my owner.");
        let purpose = call["purpose"].as_str().unwrap_or("");
        if purpose.is_empty() { disclosure.to_string() } else { format!("{disclosure} I am calling regarding {purpose}.") }
    } else {
        let digest = auth::sha256_hex(&format!("{call_sid}:{}:{speech}", twilio_seq(&form)));
        let _ = desk::post_voice_event(
            &kageha,
            &call_id,
            &json!({ "event_id": format!("tw-turn:{call_sid}:{}", &digest[..16]), "kind": "turn", "transcript": speech }),
        ).await;
        match call["agreement_status"].as_str() {
            Some("approved") => "Thank you. The owner has approved those terms. Please share the confirmation number when ready.",
            Some("declined") => "Thank you for checking. The owner declined those terms, so we will not proceed today.",
            _ => "Thank you for the update. Please go ahead with any details or confirmation.",
        }.to_string()
    };
    // Every assistant utterance MUST clear Kageha's scoped disclosure & speaking-authority gate.
    let payload = json!({ "text": candidate_utterance });
    let speak = desk::kageha_proxy_json(&kageha, reqwest::Method::POST, &format!("voice/calls/{call_id}/speak"), &payload).await;
    let twiml = match speak {
        Ok((200..=299, _, _)) => twilio::voice_twiml(&candidate_utterance, Some(gather_action)),
        Ok((409, _, _)) => twilio::voice_twiml_silent(),
        _ => twilio::voice_twiml_hold("One moment please while I confirm the details with the owner.", gather_action),
    };
    st.notify(tenant_id, "update");
    xml_ok(twiml)
}

async fn hook_twilio_voice_status(
    State(st): State<AppState>,
    Path(call_id): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let (form, tenant_id) = try_res!(verified_twilio_form(&st, &headers, &uri, &q, &body));
    let tenant = try_res!(load_tenant_or_404(&st, tenant_id));
    let call_sid = form.get("CallSid").map(String::as_str).unwrap_or("call");
    let raw_status = form.get("CallStatus").or_else(|| form.get("DialCallStatus")).map(|s| s.to_ascii_lowercase()).unwrap_or_default();
    let seq = form.get("SequenceNumber").map(String::as_str).unwrap_or("0");
    let mapped_kind = match raw_status.as_str() {
        "in-progress" | "answered" => Some("connected"),
        "failed" | "busy" | "no-answer" => Some("audio_dropped"),
        "completed" | "canceled" => Some("terminated"),
        _ => None,
    };
    if let Some(kind) = mapped_kind {
        let kageha = KagehaClient::for_tenant(&st.cfg, &tenant);
        let ev_res = desk::post_voice_event(
            &kageha,
            &call_id,
            &json!({
                "event_id": format!("tw-status:{call_sid}:{raw_status}:{seq}"),
                "kind": kind,
                "carrier_leg_id": call_sid,
                "twilio_status": raw_status,
            }),
        ).await;
        if matches!(kind, "audio_dropped" | "terminated") && matches!(ev_res, Ok((200..=299, _, _))) {
            enqueue_voice_owner_notice(&st, &tenant, &format!("voice-summary:{}:{call_id}", tenant.id),
                &format!("Voice call update ({call_id}): call ended ({raw_status}). Check Owner Desk for transcript, agreement status, and any follow-up receipt."));
        }
        st.notify(tenant_id, "update");
    }
    xml_ok("<Response></Response>")
}

fn enqueue_voice_owner_notice(st: &AppState, tenant: &db::Tenant, dedupe_key: &str, body: &str) {
    let now = db::now_ms();
    let Ok(conn) = st.db.lock() else { return; };
    let Ok(dest) = crate::proactive::resolve_proactive_destination(&conn, tenant, None, now) else { return; };
    let _ = crate::proactive::enqueue_for_dest(&conn, &st.cfg, tenant, &dest, now, crate::proactive::ProactiveItem {
        media: &[],
        thread_id_override: None, category: crate::outbound_gate::MessageCategory::Event,
        dedupe_key, body, source_due_at: now,
        meta: crate::outbound_gate::DeliveryMeta {
            result_ref: Some(dedupe_key), notification_created_at: Some(now), ..Default::default()
        },
    });
}

async fn hook_twilio_voice_owner_leg(
    State(st): State<AppState>, Path(call_id): Path<String>, headers: HeaderMap, uri: Uri, Query(q): Query<HashMap<String, String>>, body: Bytes,
) -> Response {
    let (form, tenant_id) = try_res!(verified_twilio_form(&st, &headers, &uri, &q, &body));
    let tenant = try_res!(load_tenant_or_404(&st, tenant_id));
    let (attempt_id, phase) = (q.get("attempt").map(String::as_str).unwrap_or(""), q.get("phase").map(String::as_str).unwrap_or("number"));
    let parent_sid = if phase == "dial" { form.get("CallSid").or_else(|| form.get("ParentCallSid")) } else { form.get("ParentCallSid") }.map(String::as_str).unwrap_or("");
    let child_sid = form.get("DialCallSid").or_else(|| (phase != "dial").then(|| form.get("CallSid")).flatten()).map(String::as_str).unwrap_or("");
    let raw_status = form.get("DialCallStatus").or_else(|| form.get("CallStatus")).map(|s| s.to_ascii_lowercase()).unwrap_or_default();
    let (is_ans, is_fail) = (matches!(raw_status.as_str(), "answered" | "in-progress"), matches!(raw_status.as_str(), "busy" | "no-answer" | "failed" | "canceled"));
    let attempt = match voice_ws::validate_bridge_callback(attempt_id, &tenant.id, &call_id, parent_sid, child_sid, is_ans || is_fail) {
        Ok(a) => a, Err((code, msg)) => return err_json(code, msg),
    };
    if is_ans || is_fail {
        let kageha = KagehaClient::for_tenant(&st.cfg, &tenant);
        let ev_id = format!("owner-leg:{attempt_id}:{child_sid}:{raw_status}:{}", twilio_seq(&form));
        let ev = if is_ans { json!({"event_id": ev_id, "kind": "owner_leg_answered", "child_call_sid": child_sid, "owner_phone": attempt.owner_phone}) }
                 else { json!({"event_id": ev_id, "kind": "owner_leg_failed", "child_call_sid": child_sid, "reason": raw_status}) };
        let _ = desk::post_voice_event(&kageha, &call_id, &ev).await;
        let payload = if is_ans { json!({"owner_leg_verified": true, "child_call_sid": child_sid}) } else { json!({"owner_leg_verified": false, "reason": raw_status}) };
        let take_res = desk::kageha_proxy_json(&kageha, reqwest::Method::POST, &format!("voice/calls/{call_id}/takeover"), &payload).await;
        if is_fail && matches!(take_res, Ok((200..=299, _, _))) {
            enqueue_voice_owner_notice(&st, &tenant, &format!("voice-takeover-fallback:{}:{call_id}:{attempt_id}", tenant.id),
                &format!("Live call takeover to {} did not connect ({raw_status}). Any pending decision was preserved; review next steps in Owner Desk.", attempt.owner_phone));
        }
        st.notify(tenant_id, "update");
    }
    xml_ok("<Response></Response>")
}

async fn hook_whatsapp_qr(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(payload): Json<Value>,
) -> StatusCode {
    let tenant_id = query_tenant(&q);
    let wa_cfg = st
        .db
        .lock()
        .map(|c| db::resolve_whatsapp_qr_config(&c, tenant_id, &st.cfg.whatsapp_qr).0)
        .unwrap_or_else(|_| st.cfg.whatsapp_qr.clone());
    if let Err(code) = check_webhook_secret(wa_cfg.shared_secret.as_deref(), hdr(&headers, "x-yori-sidecar-secret")) {
        return code;
    }
    if let Some(mut msg) = whatsapp_qr::parse_webhook(&payload, tenant_id) {
        match whatsapp_qr::admit_inbound_whatsapp(&st.db, &st.cfg, &mut msg, None) {
            Ok(db::IntakeOutcome::Created(req_row)) => spawn_durable_inbound(&st, req_row, msg, true),
            Ok(db::IntakeOutcome::Duplicate(_)) => {}
            Err(code) => return code,
        }
    }
    StatusCode::OK
}

/// Shared email webhook delivery-ID header extractor.
pub(crate) fn extract_email_delivery_id(headers: &HeaderMap) -> Option<&str> {
    ["svix-id", "webhook-id", "x-agentmail-event-id", "x-resend-delivery-id", "x-webhook-id"]
        .into_iter()
        .find_map(|h| hdr(headers, h))
}

async fn hook_email(
    State(st): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
    Json(payload): Json<Value>,
) -> StatusCode {
    let tenant_id = query_tenant(&q);
    let email_cfg = st.db.lock().map(|c| db::resolve_email_config(&c, tenant_id)).unwrap_or_default();
    let provided = hdr(&headers, "x-yori-email-secret").or_else(|| bearer_token(&headers));
    if let Err(code) = check_webhook_secret(email_cfg.webhook_secret.as_deref(), provided) {
        return code;
    }
    let http_delivery_id = extract_email_delivery_id(&headers);
    let env = email::parse_email_envelope(&payload, &email_cfg.agent_email);
    if !email_cfg.agent_email.is_empty() && env.from_addr == email_cfg.agent_email {
        return StatusCode::OK;
    }
    // Resolve tenant account namespace and enforce cross-tenant 403 BEFORE both success and unusable-email paths.
    let mut eff_acct = if env.to_addr.is_empty() { email_cfg.agent_email.clone() } else { env.to_addr.clone() };
    if tenant_id != db::DEFAULT_TENANT {
        let Ok(conn) = st.db.lock() else { return StatusCode::SERVICE_UNAVAILABLE; };
        if !eff_acct.is_empty()
            && db::get_tenant_by_email(&conn, &eff_acct).ok().flatten().is_some_and(|t| t.id != tenant_id)
        {
            return StatusCode::FORBIDDEN;
        }
        let assigned = db::get_tenant(&conn, tenant_id).ok().flatten()
            .and_then(|t| t.assigned_email).map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty());
        if assigned.as_deref() != Some(eff_acct.trim().to_ascii_lowercase().as_str()) {
            eff_acct = format!("own:{tenant_id}");
        }
    }
    // Classify incomplete metadata-only summaries BEFORE subject fallback so subjects never execute as prompts
    // and unpolled/uninitialized tenants receive a durable non-executing failure record.
    if email::is_incomplete_email_summary(&env) {
        if email::can_poller_hydrate_email(&st.db, tenant_id, &email_cfg, &env) {
            return StatusCode::OK;
        }
        if !env.from_addr.is_empty() {
            if let Err(code) = email::record_unusable_webhook_email(&st.db, &st.cfg, &payload, &env, tenant_id, &eff_acct, http_delivery_id) {
                return code;
            }
        }
        return StatusCode::OK;
    }
    if let Some(mut msg) = email::parse_webhook_from_envelope(&payload, &env, tenant_id) {
        msg.provider_account = eff_acct;
        let ident = email::canonical_email_identity(&env, Some(&msg.provider_account), http_delivery_id);
        match email::admit_inbound_email_with_identity(&st.db, &st.cfg, &mut msg, &ident, tenant_id == db::DEFAULT_TENANT) {
            Ok(db::IntakeOutcome::Created(req_row)) => spawn_durable_inbound(&st, req_row, msg, true),
            Ok(db::IntakeOutcome::Duplicate(_)) => {}
            Err(code) => return code,
        }
    } else if !env.from_addr.is_empty() {
        // Record a tenant-scoped durable non-executing disposition; return 503 if storage fails.
        if let Err(code) = email::record_unusable_webhook_email(&st.db, &st.cfg, &payload, &env, tenant_id, &eff_acct, http_delivery_id) {
            return code;
        }
    }
    StatusCode::OK
}

pub const MAX_PREVIEW_BYTES: usize = 256 * 1024;

fn is_safe_inline_media(base_mime: &str) -> bool {
    if base_mime == "image/svg+xml" || base_mime.contains("svg") {
        return false;
    }
    base_mime.starts_with("image/")
        || base_mime.starts_with("audio/")
        || base_mime.starts_with("video/")
}

fn is_safe_inline_document(base_mime: &str) -> bool {
    matches!(
        base_mime,
        "application/pdf" | "text/csv" | "text/plain" | "text/markdown" | "application/json"
    )
}

fn content_disposition_for_mode(filename: &str, base_mime: &str, inline_requested: bool) -> String {
    let is_inline = is_safe_inline_media(base_mime)
        || base_mime == "application/pdf"
        || (inline_requested && is_safe_inline_document(base_mime));
    format!(
        "{}; filename=\"{}\"",
        if is_inline { "inline" } else { "attachment" },
        filename.replace(['"', '\r', '\n'], "")
    )
}

pub(crate) fn serve_blob_response_with_options(
    filename: &str,
    mime_type: String,
    mut bytes: Vec<u8>,
    cache_control: Option<&str>,
    inline_requested: bool,
    preview_capped: bool,
) -> Response {
    let base = crate::turn_runner::sanitize_mime_type(&mime_type);
    let is_media = is_safe_inline_media(&base);
    let is_pdf = base == "application/pdf";
    let disposition = content_disposition_for_mode(filename, &base, inline_requested);
    let mut truncated = false;
    if preview_capped
        && matches!(base.as_str(), "text/csv" | "text/plain" | "text/markdown" | "application/json")
        && bytes.len() > MAX_PREVIEW_BYTES
    {
        bytes.truncate(MAX_PREVIEW_BYTES);
        truncated = true;
    }
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, &base)
        .header(header::CONTENT_DISPOSITION, disposition)
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    if is_pdf {
        builder = builder.header(header::CONTENT_SECURITY_POLICY, "default-src 'none'; object-src 'self'");
    } else if !is_media {
        builder = builder.header(header::CONTENT_SECURITY_POLICY, "default-src 'none'; sandbox");
    }
    if truncated {
        builder = builder.header("x-yori-preview-truncated", "true");
    }
    if let Some(cc) = cache_control {
        builder = builder.header(header::CACHE_CONTROL, cc);
    }
    builder
        .body(axum::body::Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub(crate) fn serve_blob_response(
    filename: &str,
    mime_type: String,
    bytes: Vec<u8>,
    cache_control: Option<&str>,
) -> Response {
    serve_blob_response_with_options(filename, mime_type, bytes, cache_control, false, false)
}

async fn serve_signed_media(
    State(st): State<AppState>,
    Path((token, sig, _filename)): Path<(String, String, String)>,
) -> Response {
    if !auth::verify_media_token(&st.cfg.auth_secret, &token, &sig) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let row: Option<(String, String, String, i64, String)> = {
        let Ok(conn) = st.db.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        conn.prepare_cached(
            "SELECT m.filename, m.mime_type, m.path, m.expires_at, t.status
             FROM media_blobs m
             JOIN tenants t ON t.id = m.tenant_id
             WHERE m.token=?1",
        )
        .ok()
        .and_then(|mut s| s.query_row([&token], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))).ok())
    };
    let Some((filename, mime_type, path, expires_at, tenant_status)) = row else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if tenant_status != "active" {
        return StatusCode::FORBIDDEN.into_response();
    }
    if expires_at > 0 && db::now_ms() > expires_at {
        return StatusCode::GONE.into_response();
    }
    let Ok(bytes) = tokio::fs::read(&path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    serve_blob_response(&filename, mime_type, bytes, Some("private, max-age=3600"))
}

async fn serve_desk_index() -> Response {
    if let Some((mime, bytes)) = embedded_asset("index.html") {
        return desk_asset_response("index.html", mime, bytes);
    }
    Html(
        "<!doctype html><html><body style='font-family:system-ui;padding:2rem'>\
         <h1>Yori</h1><p>Owner Desk assets not bundled yet. Run <code>npm --prefix web run build</code> and rebuild Yori.</p>\
         </body></html>",
    )
    .into_response()
}

pub(crate) fn desk_asset_response(clean: &str, mime: &'static str, bytes: &'static [u8]) -> Response {
    let effective_mime = if clean == "manifest.webmanifest" {
        "application/manifest+json; charset=utf-8"
    } else {
        mime
    };
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, effective_mime);
    if clean == "sw.js" {
        builder = builder
            .header(header::CACHE_CONTROL, "no-cache")
            .header("Service-Worker-Allowed", "/desk/");
    } else if clean == "index.html" {
        builder = builder.header(header::CACHE_CONTROL, "no-cache");
    } else if clean.starts_with("assets/") {
        builder = builder.header(header::CACHE_CONTROL, "public, max-age=31536000, immutable");
    }
    builder
        .body(axum::body::Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn serve_desk_asset(Path(path): Path<String>) -> Response {
    let clean = path.trim_start_matches('/');
    if let Some((mime, bytes)) = embedded_asset(clean) {
        return desk_asset_response(clean, mime, bytes);
    }
    if clean == "sw.js" || clean == "manifest.webmanifest" || clean.starts_with("assets/") {
        return StatusCode::NOT_FOUND.into_response();
    }
    serve_desk_index().await
}

async fn serve_root_asset(Path(path): Path<String>) -> Response {
    let key = format!("assets/{}", path.trim_start_matches('/'));
    if let Some((mime, bytes)) = embedded_asset(&key) {
        return desk_asset_response(&key, mime, bytes);
    }
    StatusCode::NOT_FOUND.into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Mode;
    use crate::integration_tests::{mem_tenant, seed_tenant_row, spawn_router, TestHttp, TestRequest};

    fn test_state(mode: Mode) -> AppState {
        let (db, _) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut cfg = Config::from_env();
        cfg.mode = mode;
        cfg.telegram.webhook_secret = None;
        cfg.telegram.bot_token = None;
        cfg.telegram.allowed_chat_ids.clear();
        cfg.whatsapp_qr.shared_secret = None;
        cfg.linq.webhook_secret = None;
        cfg.linq.allowed_senders.clear();
        crate::integration_tests::test_state(db, Arc::new(cfg), Default::default(), "test-bootstrap", 16)
    }

    async fn spawn_test_server(state: AppState) -> SocketAddr {
        spawn_router(build_router(state)).await
    }

    fn fake_push_keys() -> (String, String) {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        use ring::{agreement::{EphemeralPrivateKey, ECDH_P256}, rand::{SecureRandom, SystemRandom}};
        let rng = SystemRandom::new();
        let ua_pub = EphemeralPrivateKey::generate(&ECDH_P256, &rng).unwrap().compute_public_key().unwrap();
        let mut auth_bytes = [0u8; 16];
        rng.fill(&mut auth_bytes).unwrap();
        (URL_SAFE_NO_PAD.encode(ua_pub.as_ref()), URL_SAFE_NO_PAD.encode(auth_bytes))
    }

    #[tokio::test]
    async fn desk_proxy_limits_work_and_eval_routes_and_protects_mutations() {
        let upstream = spawn_router(Router::new().fallback(|| async { StatusCode::OK })).await;
        let state = test_state(Mode::Local);
        db::ensure_default_tenant(&state.db.lock().unwrap(), &format!("http://{upstream}"), "", "UTC", 22, 8).unwrap();
        let http = TestHttp::bearer(spawn_test_server(state).await, "test-bootstrap");
        for path in ["work-inbox", "continuity/memory", "eval/summary", "eval/insights", "activity?limit=10"] {
            assert_eq!(http.get(&format!("/api/desk/kageha/{path}")).status().await, 200, "{path}");
        }
        for path in ["continuity/consolidate", "mcp/demo/oauth/complete", "integrations/google-calendar/calendar-write"] {
            assert_eq!(http.post(&format!("/api/desk/kageha/{path}")).status().await, 200, "{path}");
        }
        for path in ["sessions", "allowance", "allowance/consent", "voice/calls", "eval/other", "activity"] {
            assert_eq!(http.post(&format!("/api/desk/kageha/{path}")).status().await, 403, "{path}");
        }
    }

    #[test]
    fn parse_form_urlencoded_preserves_hashes_plus_percent_and_unicode() {
        let form = parse_form_urlencoded(b"From=%2B15551234567&Body=Meet+at+%235+with+caf%C3%A9+#tag&Extra=a%3Db%26c");
        assert_eq!(form.get("From").map(String::as_str), Some("+15551234567"));
        assert_eq!(form.get("Body").map(String::as_str), Some("Meet at #5 with café #tag"));
        assert_eq!(form.get("Extra").map(String::as_str), Some("a=b&c"));
    }

    #[tokio::test]
    async fn webhooks_reject_missing_secret_in_both_hub_and_local_modes() {
        let paths = ["/hooks/telegram", "/hooks/whatsapp-qr", "/hooks/email"];
        let hub = TestHttp::new(spawn_test_server(test_state(Mode::Hub)).await);
        let local = TestHttp::new(spawn_test_server(test_state(Mode::Local)).await);
        for path in paths {
            assert_eq!(hub.post(path).json(&json!({})).status().await, StatusCode::UNAUTHORIZED, "{path} in hub mode");
            assert_eq!(local.post(path).json(&json!({})).status().await, StatusCode::UNAUTHORIZED, "{path} in local mode without secret");
        }

        // Configured secrets succeed in Mode::Local when valid headers are supplied.
        let mut authed = test_state(Mode::Local);
        Arc::make_mut(&mut authed.cfg).telegram.webhook_secret = Some("local-tg-sec".into());
        Arc::make_mut(&mut authed.cfg).whatsapp_qr.shared_secret = Some("local-wa-sec".into());
        db::upsert_channel_config(&authed.db.lock().unwrap(), "default", "email", &json!({"webhook_secret": "local-em-sec"})).unwrap();
        let authed = TestHttp::new(spawn_test_server(authed).await);
        for (path, hdr, val) in [
            ("/hooks/telegram", "x-telegram-bot-api-secret-token", "local-tg-sec"),
            ("/hooks/whatsapp-qr", "x-yori-sidecar-secret", "local-wa-sec"),
            ("/hooks/email", "x-yori-email-secret", "local-em-sec"),
        ] {
            assert_eq!(authed.post(path).header(hdr, val).json(&json!({})).status().await, StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn webhooks_and_tokens_reject_missing_or_inactive_tenant() {
        let mut state = test_state(Mode::Hub);
        Arc::make_mut(&mut state.cfg).whatsapp_qr.shared_secret = Some("wa-sec".into());
        let secret = state.cfg.auth_secret.clone();
        let tmp = tempfile::tempdir().unwrap();
        let blob_path = tmp.path().join("hello.txt");
        std::fs::write(&blob_path, b"secret-blob").unwrap();
        {
            let conn = state.db.lock().unwrap();
            seed_tenant_row(&conn, "ten_susp", "susp", "http://127.0.0.1:8787", "", 22, 8, None, 1);
            conn.execute("UPDATE tenants SET status='suspended' WHERE id='ten_susp'", []).unwrap();
            db::upsert_channel_config(&conn, "ten_susp", "telegram", &json!({"bot_token": "123:susp-bot", "webhook_secret": "tg-sec"})).unwrap();
            db::upsert_channel_config(&conn, "ten_susp", "email", &json!({"webhook_secret": "em-sec", "agent_email": "yori@susp.test"})).unwrap();
            conn.execute(
                "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at) VALUES ('tok_susp', 'ten_susp', 'hello.txt', 'text/plain', ?1, 11, ?2)",
                rusqlite::params![blob_path.to_string_lossy().to_string(), db::now_ms() + 60_000],
            ).unwrap();
        }
        let http = TestHttp::new(spawn_test_server(state).await);

        assert_eq!(http.post("/hooks/telegram?tenant=no_such_tenant").json(&json!({"message": {"message_id": 1, "chat": {"id": 42}, "text": "hi"}})).status().await, StatusCode::UNAUTHORIZED);
        assert_eq!(http.post("/hooks/telegram?tenant=ten_susp").header("x-telegram-bot-api-secret-token", "tg-sec").json(&json!({"message": {"message_id": 1, "chat": {"id": 42}, "text": "hi"}})).status().await, StatusCode::FORBIDDEN);
        assert_eq!(http.post("/hooks/whatsapp-qr?tenant=ten_susp").header("x-yori-sidecar-secret", "wa-sec").json(&json!({"id": "w1", "from": "15551234567@s.whatsapp.net", "text": "hi"})).status().await, StatusCode::FORBIDDEN);
        assert_eq!(http.post("/hooks/email?tenant=ten_susp").header("x-yori-email-secret", "em-sec").json(&json!({"from": "alice@example.com", "to": "yori@susp.test", "text": "hi"})).status().await, StatusCode::FORBIDDEN);

        let magic = auth::sign_magic_token(&secret, "ten_susp", db::now_ms());
        assert_eq!(http.post("/api/auth/magic").json(&json!({ "token": magic })).status().await, StatusCode::FORBIDDEN);

        let ok_magic = auth::sign_magic_token(&secret, "default", db::now_ms());
        assert_eq!(http.post("/api/auth/magic").json(&json!({ "token": ok_magic })).status().await, StatusCode::OK);
        assert_eq!(http.post("/api/auth/magic").json(&json!({ "token": ok_magic })).status().await, StatusCode::UNAUTHORIZED);

        let sig = auth::sign_media_token(&secret, "tok_susp");
        assert_eq!(http.get(&format!("/api/media/tok_susp/{sig}/hello.txt")).status().await, StatusCode::FORBIDDEN);
    }

    #[test]
    fn loopback_origin_url_rejects_userinfo_spoof() {
        assert!(is_loopback_origin_url("http://127.0.0.1:4141"));
        assert!(is_loopback_origin_url("http://localhost:4141/desk/"));
        assert!(is_loopback_origin_url("http://[::1]:4141"));
        assert!(!is_loopback_origin_url("https://localhost:443@evil.com"));
        assert!(!is_loopback_origin_url("http://127.0.0.1@evil.com/desk/"));
        assert!(!is_loopback_origin_url("https://evil.com"));
    }

    #[tokio::test]
    async fn public_mcp_oauth_callback_forwards_safe_params_without_leaking_credentials() {
        use std::sync::Mutex;
        let seen_query: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let seen_c = seen_query.clone();
        let upstream = spawn_router(Router::new().route(
            "/api/mcp/oauth/callback",
            get(move |uri: Uri| {
                let seen = seen_c.clone();
                async move {
                    *seen.lock().unwrap() = uri.query().map(str::to_string);
                    (StatusCode::OK, [(header::CONTENT_TYPE, "text/html; charset=utf-8")], "<h1>Connected</h1>")
                }
            }),
        ))
        .await;
        let state = test_state(Mode::Local);
        db::ensure_default_tenant(&state.db.lock().unwrap(), &format!("http://{upstream}"), "secret-kageha-tok", "UTC", 22, 8).unwrap();
        let addr = spawn_test_server(state).await;
        let client = reqwest::Client::new();

        let res = client
            .get(format!("http://{addr}/api/mcp/oauth/callback?state=st_1&code=cd_2&iss=https%3A%2F%2Fauth.example&extra=drop_me"))
            .response()
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers().get(header::CONTENT_TYPE).unwrap(), "text/html; charset=utf-8");
        let body = res.text().await.unwrap();
        assert!(body.contains("Connected"));
        let forwarded = seen_query.lock().unwrap().clone().unwrap();
        assert!(forwarded.contains("state=st_1"));
        assert!(forwarded.contains("code=cd_2"));
        assert!(forwarded.contains("iss=https%3A%2F%2Fauth.example"));
        assert!(!forwarded.contains("extra"));
    }

    #[tokio::test]
    async fn pwa_headers_and_authenticated_share_target_and_single_use_draft() {
        // 1. Service worker, index, manifest & hashed lazy-chunk asset headers
        let sw_resp = desk_asset_response("sw.js", "application/javascript; charset=utf-8", b"// sw");
        assert_eq!(sw_resp.headers().get(header::CACHE_CONTROL).unwrap(), "no-cache");
        assert_eq!(sw_resp.headers().get("service-worker-allowed").unwrap(), "/desk/");
        let idx_resp = desk_asset_response("index.html", "text/html; charset=utf-8", b"<!doctype html>");
        assert_eq!(idx_resp.headers().get(header::CACHE_CONTROL).unwrap(), "no-cache");
        let chunk_resp = desk_asset_response("assets/SettingsView-abc123.js", "application/javascript; charset=utf-8", b"export {}");
        assert_eq!(chunk_resp.headers().get(header::CONTENT_TYPE).unwrap(), "application/javascript; charset=utf-8");
        assert_eq!(chunk_resp.headers().get(header::CACHE_CONTROL).unwrap(), "public, max-age=31536000, immutable");
        let manifest_resp = desk_asset_response("manifest.webmanifest", "application/json; charset=utf-8", b"{}");
        assert_eq!(
            manifest_resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/manifest+json; charset=utf-8"
        );

        // 2. Share target auth + staging + single-use draft
        let tmp = tempfile::tempdir().unwrap();
        let (db, _) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut cfg = Config::from_env();
        (cfg.mode, cfg.data_dir) = (Mode::Local, tmp.path().to_path_buf());
        let addr = spawn_test_server(crate::integration_tests::test_state(db.clone(), Arc::new(cfg), Default::default(), "share-tok", 16)).await;
        let unauth = TestHttp::no_redirect(addr);
        let mut authed = TestHttp::no_redirect(addr);
        authed.bearer = Some("share-tok".into());

        // Unauthenticated POST -> 303 to /desk/ with zero staged blobs or kv drafts
        let unauth_form = reqwest::multipart::Form::new().text("title", "Secret")
            .part("files", reqwest::multipart::Part::bytes(b"hello".to_vec()).file_name("a.txt"));
        let unauth_res = unauth.post("/api/desk/share-target").multipart(unauth_form).response().await;
        assert_eq!((unauth_res.status(), unauth_res.headers().get(header::LOCATION).unwrap().to_str().unwrap()), (StatusCode::SEE_OTHER, "/desk/"));
        {
            let conn = db.lock().unwrap();
            assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM media_blobs", [], |r| r.get(0)).unwrap(), 0);
            assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM kv_state WHERE ns='share_draft'", [], |r| r.get(0)).unwrap(), 0);
        }

        // Authenticated POST -> stages sanitized file + 303 redirect to /desk/#desk?share_draft={id}
        let auth_form = reqwest::multipart::Form::new().text("title", "Quarterly Report").text("text", "Take a look").text("url", "https://example.com/q4")
            .part("files", reqwest::multipart::Part::bytes(b"%PDF-1.4\nhello".to_vec()).file_name("report.pdf").mime_str("application/pdf").unwrap());
        let auth_res = authed.post("/api/desk/share-target").multipart(auth_form).response().await;
        assert_eq!(auth_res.status(), StatusCode::SEE_OTHER);
        let loc = auth_res.headers().get(header::LOCATION).unwrap().to_str().unwrap().to_string();
        let draft_id = loc.strip_prefix("/desk/#desk?share_draft=").expect("redirect must target /desk/#desk?share_draft=<id>");
        assert!(!draft_id.is_empty());
        assert_eq!(db.lock().unwrap().query_row::<i64, _, _>("SELECT COUNT(*) FROM inbound_requests", [], |r| r.get(0)).unwrap(), 0);

        let draft_json = authed.get(&format!("/api/desk/share-draft/{draft_id}")).json_ok().await;
        assert_eq!(draft_json["text"], "Quarterly Report\nTake a look\nhttps://example.com/q4");
        assert_eq!((draft_json["files"].as_array().unwrap().len(), draft_json["files"][0]["filename"].as_str(), draft_json["files"][0]["mime_type"].as_str()),
            (1, Some("report.pdf"), Some("application/pdf")));
        assert_eq!(authed.get(&format!("/api/desk/share-draft/{draft_id}")).status().await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn desk_push_subscribe_test_and_delete_api_uses_outbound_gate() {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

        let state = test_state(Mode::Local);
        state.db.lock().unwrap().execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
        let db = state.db.clone();
        let http = TestHttp::bearer(spawn_test_server(state).await, "test-bootstrap");

        let key_res = http.get("/api/desk/push/vapid-key").json_ok().await;
        assert_eq!((URL_SAFE_NO_PAD.decode(key_res["public_key"].as_str().unwrap()).unwrap().len(), key_res["subscriptions"].as_array().unwrap().len()), (65, 0));

        let (p256dh, auth_b64) = fake_push_keys();
        assert_eq!(http.post("/api/desk/push/subscribe").json(&json!({"endpoint": "https://169.254.169.254/latest/meta-data/", "keys": { "p256dh": p256dh, "auth": auth_b64 }})).status().await, StatusCode::BAD_REQUEST);

        let sub_json = http.post("/api/desk/push/subscribe").json(&json!({"endpoint": "http://127.0.0.1:41999/push/sub1", "keys": { "p256dh": p256dh, "auth": auth_b64 }, "label": "MacBook Safari"})).json_ok().await;
        assert_eq!(sub_json["ok"], true);
        let sub_id = sub_json["id"].as_str().unwrap().to_string();

        let test_json = http.post("/api/desk/push/test").json(&json!({ "id": sub_id })).json_ok().await;
        assert_eq!((&test_json["ok"], &test_json["delivery_state"]), (&json!(true), &json!("queued")));
        let ch: String = db.lock().unwrap().query_row("SELECT channel_id FROM outbox WHERE id=?1", [test_json["outbox_id"].as_str().unwrap()], |r| r.get(0)).unwrap();
        assert_eq!(ch, "web_push");

        assert_eq!(http.delete(&format!("/api/desk/push/subscribe/{sub_id}")).status().await, StatusCode::OK);
        assert_eq!(http.get("/api/desk/push/vapid-key").json_ok().await["subscriptions"].as_array().unwrap().len(), 0);
        assert!(crate::channels::web_push::load_subscription(&db.lock().unwrap(), "default", &sub_id).unwrap().is_none());
    }

    #[tokio::test]
    async fn targeted_push_test_validates_subscription_id_and_falls_back_when_omitted() {
        let state = test_state(Mode::Local);
        state.db.lock().unwrap().execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
        let db = state.db.clone();
        let http = TestHttp::bearer(spawn_test_server(state).await, "test-bootstrap");
        let (p256dh, auth_b64) = fake_push_keys();

        let sub1_id = http.post("/api/desk/push/subscribe").json(&json!({"endpoint": "http://127.0.0.1:41991/push/device-a", "keys": { "p256dh": p256dh, "auth": auth_b64 }, "label": "Device A"})).json_ok().await["id"].as_str().unwrap().to_string();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let sub2_id = http.post("/api/desk/push/subscribe").json(&json!({"endpoint": "http://127.0.0.1:41992/push/device-b", "keys": { "p256dh": p256dh, "auth": auth_b64 }, "label": "Device B"})).json_ok().await["id"].as_str().unwrap().to_string();
        assert_ne!(sub1_id, sub2_id);

        assert_eq!(http.post("/api/desk/push/test").json(&json!({ "subscription_id": "nonexistent_sub" })).status().await, StatusCode::NOT_FOUND);

        let t_json = http.post("/api/desk/push/test").json(&json!({ "subscription_id": sub1_id })).json_response().await;
        assert_eq!(t_json["subscription_id"], sub1_id);
        assert_eq!(db.lock().unwrap().query_row::<String, _, _>("SELECT peer_id FROM outbox WHERE id=?1", [t_json["outbox_id"].as_str().unwrap()], |r| r.get(0)).unwrap(), sub1_id);

        let l_json = http.post("/api/desk/push/test").body("").json_response().await;
        assert_eq!(l_json["subscription_id"], sub2_id);
        assert_eq!(db.lock().unwrap().query_row::<String, _, _>("SELECT peer_id FROM outbox WHERE id=?1", [l_json["outbox_id"].as_str().unwrap()], |r| r.get(0)).unwrap(), sub2_id);
    }

    #[tokio::test]
    async fn share_target_cleans_up_on_multipart_error_and_share_draft_is_atomic() {
        let tmp = tempfile::tempdir().unwrap();
        let (db, _) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut cfg = Config::from_env();
        (cfg.mode, cfg.data_dir) = (Mode::Local, tmp.path().to_path_buf());
        let mut http = TestHttp::no_redirect(spawn_test_server(crate::integration_tests::test_state(db.clone(), Arc::new(cfg), Default::default(), "share-tok", 16)).await);
        http.bearer = Some("share-tok".into());

        // 1. Truncated multipart upload after staging 1 valid file must return 400 and clean up staged file + DB row
        let boundary = "----yoriTruncatedBoundary";
        let truncated_body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"ok.txt\"\r\nContent-Type: text/plain\r\n\r\nhello world\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"cut.txt\"\r\nContent-Type: text/plain\r\n\r\npartial-without-closing-boundary"
        );
        assert_eq!(http.post("/api/desk/share-target").header(header::CONTENT_TYPE, format!("multipart/form-data; boundary={boundary}")).body(truncated_body).status().await, StatusCode::BAD_REQUEST);
        {
            let conn = db.lock().unwrap();
            assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM media_blobs", [], |r| r.get(0)).unwrap(), 0);
            assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM kv_state WHERE ns='share_draft'", [], |r| r.get(0)).unwrap(), 0);
        }
        assert_eq!(std::fs::read_dir(tmp.path().join("media")).map(|rd| rd.flatten().count()).unwrap_or(0), 0);

        // 2. Concurrent GET /api/desk/share-draft/{id} is atomic: exactly one 200 and one 404
        let created = http.post("/api/desk/share-target").multipart(reqwest::multipart::Form::new().text("text", "Atomic single-use draft")).response().await;
        assert_eq!(created.status(), StatusCode::SEE_OTHER);
        let draft_id = created.headers().get(header::LOCATION).unwrap().to_str().unwrap().strip_prefix("/desk/#desk?share_draft=").unwrap().to_string();
        let path = format!("/api/desk/share-draft/{draft_id}");
        let (r1, r2) = tokio::join!(http.get(&path).status(), http.get(&path).status());
        let mut statuses = vec![r1, r2];
        statuses.sort_by_key(|s| s.as_u16());
        assert_eq!(statuses, vec![StatusCode::OK, StatusCode::NOT_FOUND]);
    }

    #[tokio::test]
    async fn hub_proxy_kageha_injects_tenant_mcp_oauth_callback_url() {
        use std::sync::Mutex;
        let seen_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_c = seen_bodies.clone();
        let upstream = spawn_router(Router::new().route("/api/mcp/linear/authorize", post(move |Json(body): Json<Value>| {
            let seen = seen_c.clone();
            async move { seen.lock().unwrap().push(body.clone()); Json(json!({ "ok": true, "received": body })) }
        }))).await;

        let mut cfg = Config::from_env();
        (cfg.mode, cfg.public_url) = (Mode::Hub, "https://hub.yori.example/".into());
        let db = db::open_memory().unwrap();
        let raw_sess = {
            let conn = db.lock().unwrap();
            seed_tenant_row(&conn, "t_acme", "acme-team", &format!("http://{upstream}"), "k-tok", 22, 8, None, 1);
            auth::create_session(&conn, "t_acme", "owner").unwrap()
        };
        let http = TestHttp::bearer(spawn_test_server(crate::integration_tests::test_state(db, Arc::new(cfg), Default::default(), "unused", 16)).await, &raw_sess);
        assert_eq!(http.post("/api/desk/kageha/mcp/linear/authorize").json(&json!({})).json_response().await["received"]["callback_url"], "https://hub.yori.example/t/acme-team/api/mcp/oauth/callback");
        assert_eq!(http.post("/api/desk/kageha/mcp/linear/authorize").json(&json!({ "callback_url": "https://custom.example/cb" })).json_response().await["received"]["callback_url"], "https://custom.example/cb");
    }

    #[tokio::test]
    async fn sse_stream_validates_auth_sessions_and_exits_on_shutdown() {
        let (db, _) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let raw_sess = auth::create_session(&db.lock().unwrap(), "default", "owner").unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let mut st = crate::integration_tests::test_state(db, Arc::new(Config::from_env()), Default::default(), "boot", 16);
        st.shutdown = shutdown_rx;
        let addr = spawn_test_server(st).await;

        let mut resp = reqwest::Client::new()
            .get(format!("http://{addr}/api/desk/stream"))
            .header(header::COOKIE, format!("yori_session={raw_sess}"))
            .send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let first = tokio::time::timeout(std::time::Duration::from_secs(2), resp.chunk()).await.unwrap().unwrap().unwrap();
        assert!(String::from_utf8_lossy(&first).contains("event: ready"), "expected initial SSE ready event");
        // Trigger graceful shutdown -> SSE stream must close immediately!
        let _ = shutdown_tx.send(true);
        let closed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Ok(Some(_)) = resp.chunk().await {}
        }).await;
        assert!(closed.is_ok(), "SSE stream must terminate promptly on shutdown signal");
    }
}
