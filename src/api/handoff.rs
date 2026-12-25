use crate::api::AppState;
use crate::kageha::KagehaClient;
use crate::{auth, db};
use axum::extract::ws::{Message as AxumWsMsg, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message as UpstreamWsMsg};

type RelayRegistry = HashMap<String, Vec<(String, oneshot::Sender<()>)>>;

static ACTIVE_RELAYS: LazyLock<Mutex<RelayRegistry>> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn register_relay(tenant_id: &str, token_hash: &str) -> oneshot::Receiver<()> {
    let (tx, rx) = oneshot::channel();
    if let Ok(mut map) = ACTIVE_RELAYS.lock() {
        map.entry(token_hash.to_string()).or_default().push((tenant_id.to_string(), tx));
    }
    rx
}

// relay_ws closes both sockets when its oneshot completes, including sender drop.
fn revoke_relays(token_hash: &str) {
    if let Ok(mut map) = ACTIVE_RELAYS.lock() { map.remove(token_hash); }
}

pub fn revoke_tenant_relays(tenant_id: &str) {
    if let Ok(mut map) = ACTIVE_RELAYS.lock() {
        map.retain(|_, entries| {
            entries.retain(|(tid, _)| tid != tenant_id);
            !entries.is_empty()
        });
    }
}

struct HandoffCtx {
    tenant: db::Tenant,
    session_id: String,
    thread_id: String,
    kageha: KagehaClient,
    token_hash: String,
    exp_ms: i64,
}

pub(crate) fn is_loopback_url(url: &str) -> bool {
    reqwest::Url::parse(url.trim()).is_ok_and(|u| {
        let host = u.host_str().unwrap_or_default().trim_end_matches('.');
        host == "localhost" || host.ends_with(".localhost")
            || host.trim_matches(['[', ']']).parse::<std::net::IpAddr>().is_ok_and(|ip| ip.to_canonical().is_loopback())
    })
}

pub(crate) fn format_handoff_cta(public_url: &str, allow_localhost: bool, secret: &str, tenant_id: &str, session_id: &str, thread_id: &str) -> String {
    if !allow_localhost && is_loopback_url(public_url) {
        return "Live browser handoff is ready, but no public HTTPS URL/tunnel is configured yet — open Owner Desk or enable a tunnel.".into();
    }
    format!("Open live browser: {}", auth::handoff_url(public_url, secret, tenant_id, session_id, thread_id))
}

/// Probes live Kageha browser state across candidate owner sessions and returns a verified remote handoff reply.
pub async fn prepare_handoff_reply(
    cfg: &crate::config::Config,
    tenant: &db::Tenant,
    kageha: &KagehaClient,
    threads: &[db::ThreadRow],
    preferred_thread_id: Option<&str>,
    allow_localhost: bool,
) -> String {
    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    if !allow_localhost && is_loopback_url(&public_url) {
        return "I couldn't create a remote browser link because no public HTTPS URL/tunnel is configured yet. Start a tunnel in Owner Desk -> Channels, then ask again.".into();
    }
    let mut candidates: Vec<&db::ThreadRow> = preferred_thread_id
        .and_then(|p| threads.iter().find(|t| t.id == p && !t.kageha_session_id.is_empty()))
        .into_iter()
        .collect();
    for t in threads.iter().filter(|t| !t.kageha_session_id.is_empty()) {
        if candidates.len() >= 4 { break; }
        if !candidates.iter().any(|c| c.kageha_session_id == t.kageha_session_id) { candidates.push(t); }
    }
    if candidates.is_empty() { return "No active browser session yet — start a browser task first.".into(); }
    let probes = candidates.into_iter().map(|t| async move {
        let state = kageha.browser_state(&t.kageha_session_id).await.ok()?;
        state.is_viewable().then_some((t, state))
    });
    // join_all retains input order for equal-priority candidates.
    let chosen = futures_util::future::join_all(probes).await.into_iter().flatten()
        .min_by_key(|(t, state)| (!state.has_manual_handoff, preferred_thread_id != Some(t.id.as_str())));
    let Some((target, state)) = chosen else {
        return "No live browser is connected right now — ask me to open the page first, or open Owner Desk.".into();
    };
    let link = auth::handoff_url(&public_url, &cfg.auth_secret, &tenant.id, &target.kageha_session_id, &target.id);
    let mut lines = vec![format!("Open live browser (15m one-time link):\n{link}")];
    if let Some(reason) = state.handoff_reason.as_deref().filter(|s| !s.trim().is_empty()) {
        lines.push(format!("Reason: {reason}"));
    }
    if !state.tabs.is_empty() {
        lines.push(format!("Open tabs: {}", state.tabs.iter().take(4).cloned().collect::<Vec<_>>().join(" · ")));
    }
    lines.push("Tap \"Done — Hand Back\" when finished.".into());
    lines.join("\n\n")
}

fn err_resp(code: StatusCode, msg: impl Into<String>) -> Response {
    (code, Json(json!({ "ok": false, "error": msg.into() }))).into_response()
}

fn resolve(st: &AppState, token: &str) -> Result<HandoffCtx, Response> {
    let Some((tenant_id, session_id, thread_id, exp_ms)) = auth::verify_handoff_token_with_exp(&st.cfg.auth_secret, token) else {
        return Err((StatusCode::NOT_FOUND, "Expired or invalid browser handoff link.").into_response());
    };
    load(st, token, tenant_id, session_id, thread_id, exp_ms)
}

fn load(st: &AppState, token: &str, tenant_id: String, session_id: String, thread_id: String, exp_ms: i64) -> Result<HandoffCtx, Response> {
    let token_hash = auth::sha256_hex(token);
    let conn = st.db.lock().map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Database unavailable.").into_response())?;
    if db::is_handoff_burned(&conn, &token_hash).map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Could not verify handoff state.").into_response())? {
        return Err((StatusCode::GONE, "This handoff link was already completed.").into_response());
    }
    let tenant = db::get_tenant(&conn, &tenant_id)
        .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Could not load workspace.").into_response())?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Tenant not found.").into_response())?;
    if tenant.status != "active" {
        revoke_relays(&token_hash);
        return Err((StatusCode::FORBIDDEN, "Workspace is not active.").into_response());
    }
    let kageha = KagehaClient::for_tenant(&st.cfg, &tenant);
    Ok(HandoffCtx { tenant, session_id, thread_id, kageha, token_hash, exp_ms })
}

fn claim(st: &AppState, ctx: &HandoffCtx) -> Result<(), Response> {
    let conn = st.db.lock().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    match db::claim_handoff_completion(&conn, &ctx.tenant.id, &ctx.token_hash) {
        Ok(true) => Ok(()),
        Ok(false) => Err((StatusCode::CONFLICT, "Handoff completion is already in progress or completed.").into_response()),
        Err(_) => Err(err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Could not persist handoff completion state.")),
    }
}

fn canonical_secret_handoff_heading(challenge: &Value) -> &'static str {
    let raw = ["integration", "integration_id", "provider", "service"]
        .iter()
        .find_map(|k| challenge.get(*k).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
        .unwrap_or("");
    match raw.to_ascii_lowercase().as_str() {
        "gmail" => "Gmail Credential Handoff",
        "google-calendar" | "google_calendar" | "calendar" => "Google Calendar Credential Handoff",
        "google-drive" | "google_drive" | "drive" => "Google Drive Credential Handoff",
        "github" => "GitHub Credential Handoff",
        "openai" => "OpenAI Credential Handoff",
        "anthropic" => "Anthropic Credential Handoff",
        "gemini" | "google-gemini" | "google_gemini" => "Google Gemini Credential Handoff",
        "shopify" => "Shopify Credential Handoff",
        "meta" | "facebook" => "Meta Credential Handoff",
        "instagram" => "Instagram Credential Handoff",
        "linkedin" => "LinkedIn Credential Handoff",
        "x" | "twitter" => "X Credential Handoff",
        "linq" => "Linq Credential Handoff",
        "telegram" => "Telegram Credential Handoff",
        "twilio" => "Twilio Credential Handoff",
        "whatsapp" | "whatsapp_qr" => "WhatsApp Credential Handoff",
        "email" | "agentmail" | "resend" => "Email Credential Handoff",
        "mcp" => "MCP Server Credential Handoff",
        _ => "Secure Credential Handoff",
    }
}

pub async fn secret(
    State(st): State<AppState>, Path(token): Path<String>, method: axum::http::Method,
    headers: axum::http::HeaderMap, body: axum::body::Bytes,
) -> Response {
    let Some((tenant, session, thread, id, exp)) = auth::verify_secret_handoff_token(&st.cfg.auth_secret, &token)
        else { return StatusCode::NOT_FOUND.into_response() };
    let ctx = try_res!(load(&st, &token, tenant, session, thread, exp));
    let safe = [
        ("cache-control", "no-store"), ("referrer-policy", "no-referrer"),
        ("content-security-policy", "default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"),
    ];
    let tainted = if ctx.thread_id.is_empty() {
        false
    } else {
        match st.db.lock() {
            Ok(conn) => crate::turn_runner::thread_taint(&conn, &ctx.tenant.id, &ctx.thread_id, None).is_some(),
            Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, safe, "Database unavailable.").into_response(),
        }
    };
    if tainted {
        return (
            StatusCode::FORBIDDEN,
            safe,
            "Secure credential handoff is blocked on threads with untrusted or forwarded content. Start a fresh private topic to connect credentials.",
        )
            .into_response();
    }
    if method != axum::http::Method::POST {
        let Some(meta) = ctx.kageha.secret_handoff(&id, None).await else { return StatusCode::BAD_GATEWAY.into_response() };
        let challenge = meta.get("challenge").unwrap_or(&meta);
        if !challenge.is_object() || meta["ok"] == false || !meta["error"].is_null() {
            return StatusCode::BAD_GATEWAY.into_response();
        }
        if challenge["consumed"] == true || matches!(challenge["status"].as_str(), Some("consumed" | "expired"))
            || challenge["session_id"].as_str().is_some_and(|s| s != ctx.session_id)
            || challenge["challenge_id"].as_str().or_else(|| challenge["id"].as_str()).is_some_and(|s| s != id) {
            return StatusCode::GONE.into_response();
        }
        let heading = canonical_secret_handoff_heading(challenge);
        let field = |key: &str| {
            challenge[key]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(crate::channels::twilio::xml_escape)
        };
        let mut ctx_parts = Vec::new();
        if let Some(l) = field("label") { ctx_parts.push(l); }
        if let Some(p) = field("purpose") { ctx_parts.push(p); }
        let context_note = if ctx_parts.is_empty() {
            String::new()
        } else {
            format!("<p>Requested context (verify before submitting): {}</p>", ctx_parts.join(" — "))
        };
        let page = format!(r#"<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Yori secure handoff</title><h1>{heading}</h1>
<p>Only submit a credential you explicitly asked Yori to connect.</p>{context_note}
<form method="post" autocomplete="off"><label>Secret <input required type="password" name="secret" autocomplete="off"></label>
<button>Submit to Kageha</button></form>"#);
        return (safe, Html(page)).into_response();
    }
    let content = super::hdr(&headers, header::CONTENT_TYPE).and_then(|v| v.split(';').next()).unwrap_or_default();
    let payload = match content {
        "application/json" => body.to_vec(),
        "application/x-www-form-urlencoded" => {
            let form = super::parse_form_urlencoded(&body);
            if form.get("secret").is_none_or(String::is_empty) { return StatusCode::BAD_REQUEST.into_response(); }
            serde_json::to_vec(&form).unwrap_or_default()
        }
        _ => return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response(),
    };
    try_res!(claim(&st, &ctx));
    let receipt = ctx.kageha.secret_handoff(&id, Some(payload)).await;
    if !receipt.is_some_and(|v| v["consumed"] == true && v["ok"] != false && v["error"].is_null()
        && v["session_id"].as_str().is_none_or(|s| s == ctx.session_id)
        && v["challenge_id"].as_str().is_none_or(|s| s == id)) {
        if let Ok(conn) = st.db.lock() { let _ = db::unburn_handoff_token(&conn, &ctx.token_hash); }
        return (StatusCode::BAD_GATEWAY, safe, "Consumption could not be confirmed.").into_response();
    }
    (safe, complete(&st, ctx, Some(&id), true)).into_response()
}

fn raw_resp(status: u16, ct: Option<String>, bytes: Vec<u8>) -> Response {
    let mut r = (StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), bytes).into_response();
    if let Some(v) = ct.and_then(|s| HeaderValue::from_str(&s).ok()) {
        r.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    r
}

pub async fn page(State(st): State<AppState>, Path(token): Path<String>) -> Response {
    if let Err(r) = resolve(&st, &token) {
        return r;
    }
    Html(HANDOFF_HTML.replace("__TOKEN__", &token)).into_response()
}

pub async fn state(State(st): State<AppState>, Path(token): Path<String>) -> Response {
    let ctx = try_res!(resolve(&st, &token));
    match ctx.kageha.proxy_raw(reqwest::Method::GET, &format!("sessions/{}/browser", ctx.session_id), None, Vec::new(), None).await {
        Ok((s, ct, _, b)) => raw_resp(s, ct, b),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"error": e}))).into_response(),
    }
}

pub async fn frame(
    State(st): State<AppState>,
    Path(token): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let ctx = try_res!(resolve(&st, &token));
    let qs = q.get("binding").map(|b| format!("binding={b}"));
    match ctx.kageha.proxy_raw(reqwest::Method::GET, &format!("sessions/{}/browser/frame", ctx.session_id), qs.as_deref(), Vec::new(), None).await {
        Ok((s, ct, _, b)) => raw_resp(s, ct, b),
        Err(e) => (StatusCode::BAD_GATEWAY, e).into_response(),
    }
}

pub async fn op(
    State(st): State<AppState>,
    Path((token, op)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    if !matches!(op.as_str(), "lease" | "action" | "layout" | "connect") {
        return (StatusCode::BAD_REQUEST, Json(json!({"error": "Unsupported browser op"}))).into_response();
    }
    let ctx = try_res!(resolve(&st, &token));
    let payload = serde_json::to_vec(&body).unwrap_or_default();
    match ctx.kageha.proxy_raw(reqwest::Method::POST, &format!("sessions/{}/browser/{op}", ctx.session_id), None, payload, Some("application/json")).await {
        Ok((s, ct, _, b)) => raw_resp(s, ct, b),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"error": e}))).into_response(),
    }
}

pub async fn done(State(st): State<AppState>, Path(token): Path<String>, Json(body): Json<Value>) -> Response {
    let ctx = try_res!(resolve(&st, &token));
    try_res!(claim(&st, &ctx));
    let mut lease_body = json!({"action": "return"});
    for k in ["bindingId", "controlGeneration", "handoffId"] {
        if !body[k].is_null() { lease_body[k] = body[k].clone(); }
    }
    let lease_res = ctx.kageha.proxy_raw(
        reqwest::Method::POST, &format!("sessions/{}/browser/lease", ctx.session_id),
        None, serde_json::to_vec(&lease_body).unwrap_or_default(), Some("application/json"),
    ).await;
    match lease_res {
        Ok((s, _, _, ref bytes)) if (200..300).contains(&s)
            && !serde_json::from_slice::<Value>(bytes).is_ok_and(|v| v["ok"] == false) => {}
        other => {
            if let Ok(conn) = st.db.lock() { let _ = db::unburn_handoff_token(&conn, &ctx.token_hash); }
            let msg = match other {
                Ok((s, _, _, b)) => format!("Kageha rejected browser handback (HTTP {s}): {}", String::from_utf8_lossy(&b).trim()),
                Err(e) => format!("Could not return browser control to Kageha: {e}"),
            };
            return err_resp(StatusCode::BAD_GATEWAY, msg);
        }
    }

    revoke_relays(&ctx.token_hash);
    let handoff_id = body["handoffId"].as_str().filter(|s| !s.is_empty());
    complete(&st, ctx, handoff_id, false)
}

fn complete(st: &AppState, ctx: HandoffCtx, handoff_id: Option<&str>, secret: bool) -> Response {
    let Ok(conn) = st.db.lock() else {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Handoff completed but database unavailable.");
    };
    if db::complete_handoff_burn(&conn, &ctx.token_hash).is_err() {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Handoff completed, but failed to persist final state.");
    }
    match resume_handoff(&conn, &ctx, &st.cfg, handoff_id, secret) {
        Ok(Some((thread, rid, legacy))) => super::desk::spawn_resume(st.clone(), ctx.tenant, thread, rid, legacy),
        Ok(None) => {}
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("Handoff completed but continuation failed: {e}")),
    }
    Json(if secret { json!({"ok": true, "consumed": true}) } else { json!({"ok": true}) }).into_response()
}

fn resume_handoff(
    conn: &rusqlite::Connection, ctx: &HandoffCtx, cfg: &crate::config::Config, handoff_id: Option<&str>, secret: bool,
) -> rusqlite::Result<Option<(db::ThreadRow, Option<String>, bool)>> {
    let tx = conn.unchecked_transaction()?;
    let tenant = &ctx.tenant.id;
    let thread = if ctx.thread_id.is_empty() {
        db::list_threads_for_tenant(&tx, tenant, 30)?.into_iter().find(|t| t.kageha_session_id == ctx.session_id)
    } else {
        db::get_thread(&tx, &ctx.thread_id)?
    };
    let Some(t) = thread.filter(|t| t.tenant_id == *tenant && t.kageha_session_id == ctx.session_id) else {
        return Ok(None);
    };
    let (rid, legacy) = match t.state.as_str() {
        _ if secret => {
            if t.waiting_for.as_deref().and_then(|w| w.strip_prefix("secret_handoff:")) != handoff_id
                && !db::thread_has_inbound_requests(&tx, tenant, &t.id)? { return Ok(None); }
            db::resume_decision(&tx, &t, "secret_handoff", handoff_id, "resolved", None)?
        }
        "waiting" if t.waiting_for.as_deref().is_some_and(|w| w.starts_with("browser_handoff")) =>
            db::resume_decision(&tx, &t, "browser_handoff", handoff_id, "resolved", None)?,
        "active" | "idle" => {
            // Bind before commit so even restart recovery cannot choose a different topic.
            let key = format!("handoff-done-{}", ctx.token_hash);
            let intake = db::record_inbound_request(
                &tx, tenant, "desk", "", "owner", Some(&key),
                "Browser control returned. Inspect the current tab and continue.", &[], None, db::now_ms(),
            )?;
            let db::IntakeOutcome::Created(req) = intake else { return Ok(None) };
            let payload = KagehaClient::build_chat_payload(
                &ctx.session_id, &req.client_request_id, &req.raw_text, &cfg.channel_models, None, &[], None,
            );
            tx.execute(
                "UPDATE inbound_requests SET thread_id=?1, kageha_session_id=?2, payload_json=?3, last_event_seq=?4 WHERE id=?5",
                rusqlite::params![t.id, ctx.session_id, payload.to_string(), t.last_event_seq, req.id],
            )?;
            (Some(req.id), false)
        }
        _ => return Ok(None),
    };
    tx.commit()?;
    Ok(Some((t, rid, legacy)))
}

pub async fn live_ws(State(st): State<AppState>, Path(tok): Path<String>, ws: WebSocketUpgrade) -> Response {
    ws_proxy(st, &tok, ws, "live-ws")
}

pub async fn input_ws(State(st): State<AppState>, Path(tok): Path<String>, ws: WebSocketUpgrade) -> Response {
    ws_proxy(st, &tok, ws, "ws")
}

fn ws_proxy(st: AppState, token: &str, ws: WebSocketUpgrade, suffix: &str) -> Response {
    let ctx = try_res!(resolve(&st, token));
    let url = ctx.kageha.ws_url(&format!("sessions/{}/browser/{suffix}", ctx.session_id));
    let auth = ctx.kageha.token().to_string();
    let cancel_rx = register_relay(&ctx.tenant.id, &ctx.token_hash);
    let ttl = std::time::Duration::from_millis((ctx.exp_ms - db::now_ms()).max(0) as u64);
    ws.on_upgrade(move |cli| relay_ws(cli, url, auth, cancel_rx, ttl))
}

fn to_up(m: AxumWsMsg) -> Option<UpstreamWsMsg> {
    Some(match m { AxumWsMsg::Text(t) => UpstreamWsMsg::Text(t.as_str().into()), AxumWsMsg::Binary(b) => UpstreamWsMsg::Binary(b), AxumWsMsg::Ping(b) => UpstreamWsMsg::Ping(b), AxumWsMsg::Pong(b) => UpstreamWsMsg::Pong(b), AxumWsMsg::Close(_) => return None })
}
fn to_cli(m: UpstreamWsMsg) -> Option<AxumWsMsg> {
    Some(match m { UpstreamWsMsg::Text(t) => AxumWsMsg::Text(t.as_str().into()), UpstreamWsMsg::Binary(b) => AxumWsMsg::Binary(b), UpstreamWsMsg::Ping(b) => AxumWsMsg::Ping(b), UpstreamWsMsg::Pong(b) => AxumWsMsg::Pong(b), UpstreamWsMsg::Frame(_) | UpstreamWsMsg::Close(_) => return None })
}

async fn relay_ws(mut cli: WebSocket, upstream_url: String, auth_token: String, mut cancel_rx: oneshot::Receiver<()>, ttl: std::time::Duration) {
    let Ok(mut req) = upstream_url.into_client_request() else { let _ = cli.close().await; return; };
    if !auth_token.is_empty() {
        if let Ok(v) = HeaderValue::from_str(&format!("Bearer {auth_token}")) { req.headers_mut().insert(header::AUTHORIZATION, v); }
    }
    let Ok((up, _)) = tokio_tungstenite::connect_async(req).await else { let _ = cli.close().await; return; };
    let (mut c_tx, mut c_rx) = cli.split();
    let (mut u_tx, mut u_rx) = up.split();
    let expiry = tokio::time::sleep(ttl);
    tokio::pin!(expiry);
    loop {
        tokio::select! {
            _ = &mut expiry => { let _ = u_tx.close().await; let _ = c_tx.close().await; break; }
            _ = &mut cancel_rx => { let _ = u_tx.close().await; let _ = c_tx.close().await; break; }
            m = c_rx.next() => match m.transpose() {
                Ok(Some(msg)) => match to_up(msg) {
                    Some(u) => if u_tx.send(u).await.is_err() { break; },
                    None => { let _ = u_tx.close().await; break; }
                },
                _ => { let _ = u_tx.close().await; break; }
            },
            m = u_rx.next() => match m.transpose() {
                Ok(Some(UpstreamWsMsg::Frame(_))) => {}
                Ok(Some(msg)) => match to_cli(msg) {
                    Some(c) => if c_tx.send(c).await.is_err() { break; },
                    None => { let _ = c_tx.close().await; break; }
                },
                _ => { let _ = c_tx.close().await; break; }
            },
        }
    }
}

const HANDOFF_HTML: &str = r#"<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1"><title>Yori Live Browser Handoff</title><style>*{box-sizing:border-box}html,body{height:100%;height:100dvh;margin:0;overflow:hidden;background:#0f1115;color:#eef1f6;font-family:-apple-system,system-ui,sans-serif;overscroll-behavior:none}body{display:flex;flex-direction:column;padding:6px;gap:6px}.bar{display:flex;gap:6px;width:100%;flex-wrap:wrap;align-items:center;flex:none}select,input{padding:7px 10px;border-radius:8px;border:1px solid #353d52;background:#181c24;color:#fff;font-size:14px}#tabs{max-width:260px}#txt{flex:1;min-width:120px}#err{display:none;color:#f87171;font-size:13px;font-weight:600}button{padding:7px 11px;border:0;border-radius:8px;background:#3b82f6;color:#fff;font-weight:600;cursor:pointer;font-size:14px}button.done{background:#10b981}button.sec{background:#2b3245}button.on{background:#f59e0b;color:#111}#stage{flex:1;min-height:0;width:100%;display:flex;align-items:center;justify-content:center;overflow:hidden;position:relative}#empty{color:#9aa4b5;font-size:14px;text-align:center;padding:20px;max-width:420px}#view{display:none;border:1px solid #2a3040;border-radius:8px;cursor:default;background:#000;touch-action:none;user-select:none;-webkit-user-select:none;outline:none}.dot{position:fixed;width:18px;height:18px;margin:-9px 0 0 -9px;border:2px solid #38bdf8;border-radius:50%;pointer-events:none;animation:p .35s ease-out forwards}@keyframes p{to{transform:scale(2.2);opacity:0}}</style></head><body><div class="bar"><select id="tabs" title="Switch tab"></select><input id="txt" type="text" placeholder="Type text (or click page)" autocomplete="off"><button onclick="sendText()">Send</button><button class="sec" onclick="sendKey('Enter')">↵</button><button class="sec" onclick="sendKey('Backspace')">⌫</button><button class="sec on" id="fitBtn" onclick="toggleFit()" title="Fit browser viewport to this window">Fit</button><button class="sec" id="dragBtn" onclick="toggleDrag()" title="Toggle touch drag for slider CAPTCHAs">Drag</button><button class="sec" onclick="toggleFs()" title="Fullscreen">⛶</button><span id="err"></span><button class="done" onclick="finish()">Done — Hand Back</button></div><div id="stage"><div id="empty">Connecting to live browser…</div><canvas id="view" tabindex="0" aria-label="Live browser view"></canvas></div><script>
const base='/handoff/__TOKEN__',ctx=view.getContext('2d'),clamp=(v,a,b)=>Math.min(b,Math.max(a,v));
const wsUrl=p=>(location.protocol==='https:'?'wss:':'ws:')+'//'+location.host+base+p;
const post=(p,b)=>fetch(base+p,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)});
const showErr=m=>{err.textContent=m||'';err.style.display=m?'inline':'none';};
const mods=e=>(e.altKey?1:0)|(e.ctrlKey?2:0)|(e.metaKey?4:0)|(e.shiftKey?8:0);
const btn=b=>b===2?'right':b===1?'middle':'left';
const combo=e=>[e.metaKey&&'Meta',e.ctrlKey&&'Control',e.altKey&&'Alt',e.shiftKey&&'Shift',e.key===' '?'Space':e.key].filter(Boolean).join('+');
let bindingId=null,gen=null,handoffId=null,hasTabs=false,alive=true,fitMode=true,drag=false,vpW=1280,vpH=800,hasLive=false;
let liveWs=null,inWs=null,inSeq=0,pendingFrame=null,decoding=false,snapBusy=false,snapTm=null,resizeTm=null,lastLayout='';
let press=null,lastClk=null,touch=null,pendingMove=null,moveRaf=null,moveInFlight=null,moveTimer=null;
let wdx=0,wdy=0,wpt=null,wmods=0,wheelRaf=null,wheelInFlight=null,wheelTimer=null,httpQ=Promise.resolve();
function fitCanvas(){if(!alive||!hasLive)return;const sw=stage.clientWidth,sh=stage.clientHeight;if(!sw||!sh||!vpW||!vpH)return;const s=Math.min(sw/vpW,sh/vpH);view.style.width=Math.max(1,Math.floor(vpW*s))+'px';view.style.height=Math.max(1,Math.floor(vpH*s))+'px';}
function setVp(w,h){const nw=+w,nh=+h;if(nw>0&&nh>0&&(nw!==vpW||nh!==vpH)){vpW=nw;vpH=nh;fitCanvas();}}
function renderTabs(list){
  hasTabs=Array.isArray(list)&&list.length>0;if(!hasTabs){hasLive=false;view.style.display='none';empty.style.display='block';empty.textContent='No open browser tabs in this session yet (if Yori restarted, ask it to reopen the page).';}
  if(document.activeElement===tabs||!Array.isArray(list))return;tabs.innerHTML='';for(const t of list){const o=document.createElement('option');o.value=t.tabHandle;o.textContent=(t.title||t.url||'Tab').slice(0,52);if(t.active)o.selected=true;tabs.appendChild(o);}
}
function applyState(d){if(!d||typeof d!=='object')return;if(d.bindingId)bindingId=d.bindingId;if(d.controlGeneration!=null)gen=d.controlGeneration;if(d.viewport)setVp(d.viewport.width,d.viewport.height);if(Array.isArray(d.tabs))renderTabs(d.tabs);const mh=d.manualHandoff,mt=mh?.tabHandle&&(d.tabs||[]).find(t=>t.tabHandle===mh.tabHandle);if(mt&&mh?.id)handoffId=mh.id;}
async function syncState(take){
  try{
    const r=await fetch(base+'/state');if(!r.ok){showErr('Browser unavailable ('+r.status+')');return false;}
    const d=await r.json();if(!d.connected&&take){const cr=await post('/op/connect',{bindingId:d.bindingId||''});if(cr.ok)Object.assign(d,await cr.json());}
    const mh=d.manualHandoff,mt=mh?.tabHandle&&(d.tabs||[]).find(t=>t.tabHandle===mh.tabHandle);if(take&&mt&&!mt.active){const sr=await post('/op/action',{action:'tab_select',tabHandle:mh.tabHandle});if(sr.ok)Object.assign(d,await sr.json());}
    applyState(d);
    if(take&&gen==null&&bindingId&&hasTabs){let lr=await post('/op/lease',{action:'take',bindingId,...(handoffId?{handoffId}:{})});if(!lr.ok&&handoffId){handoffId=null;lr=await post('/op/lease',{action:'take',bindingId});}if(lr.ok){applyState(await lr.json());showErr('');}else showErr((await lr.json().catch(()=>({}))).error||'Could not take control');}
    if(take&&fitMode&&bindingId&&hasTabs)scheduleResize(10);return true;
  }catch{showErr('Connection lost');return false;}
}
async function drainFrames(){
  if(decoding||!pendingFrame||!alive)return;decoding=true;
  while(pendingFrame&&alive){const buf=pendingFrame;pendingFrame=null;try{const bmp=await createImageBitmap(new Blob([buf],{type:'image/jpeg'}));if(!alive){bmp.close();break;}if(view.width!==bmp.width||view.height!==bmp.height){view.width=bmp.width;view.height=bmp.height;}ctx.drawImage(bmp,0,0);bmp.close();hasLive=true;showErr('');view.style.display='block';empty.style.display='none';fitCanvas();}catch{}}
  decoding=false;
}
async function fetchSnap(){if(!alive||snapBusy||hasLive)return;snapBusy=true;try{if(!bindingId||!hasTabs)await syncState(true);if(bindingId&&hasTabs&&!hasLive){const r=await fetch(base+'/frame?binding='+encodeURIComponent(bindingId));if(r.ok&&!hasLive){pendingFrame=await r.arrayBuffer();void drainFrames();}else if(r.status===409)await syncState(true);}}catch{}snapBusy=false;if(alive&&!hasLive)snapTm=setTimeout(fetchSnap,500);}
function connectWs(path,onOpen,onMsg){let b=400,t=null,cur=null;const go=()=>{if(!alive)return;const ws=new WebSocket(wsUrl(path));cur=ws;ws.binaryType='arraybuffer';ws.onopen=()=>{if(!alive){ws.close();return;}b=400;onOpen(ws);};ws.onmessage=ev=>{if(alive)onMsg(ev,ws);};ws.onclose=()=>{if(alive){t=setTimeout(go,b);b=Math.min(2000,Math.round(b*1.5));}};};go();return()=>{clearTimeout(t);try{cur?.close();}catch{}};}
const stopLive=connectWs('/live-ws',ws=>{liveWs=ws;showErr('');},ev=>{if(ev.data instanceof ArrayBuffer){pendingFrame=ev.data;void drainFrames();return;}if(typeof ev.data!=='string')return;let e;try{e=JSON.parse(ev.data);}catch{return;}if(e.kind==='state'&&e.state){applyState(e.state);if(fitMode)scheduleResize(30);}else if(e.kind==='meta'){if(e.bindingId)bindingId=e.bindingId;if(e.width>0&&e.height>0)setVp(e.width,e.height);if(e.cssCursor)view.style.cursor=e.cssCursor;}});
const stopIn=connectWs('/ws',ws=>{inWs=ws;if(fitMode)scheduleResize(20);},ev=>{if(typeof ev.data!=='string')return;let a;try{a=JSON.parse(ev.data);}catch{return;}if(a.id!=null){if(a.id===moveInFlight){moveInFlight=null;clearTimeout(moveTimer);moveTimer=null;if(pendingMove)scheduleMove();}if(a.id===wheelInFlight){wheelInFlight=null;clearTimeout(wheelTimer);wheelTimer=null;if(wdx||wdy)scheduleWheel();}}if(a.bindingId)bindingId=a.bindingId;if(a.controlGeneration!=null)gen=a.controlGeneration;if(a.cssCursor)view.style.cursor=a.cssCursor;if(a.ok===false&&a.error){if(/changed|expired|Take control/i.test(a.error))void syncState(true);else showErr(a.error);}});
function sendWs(action,payload){if(!bindingId)return null;if(inWs&&inWs.readyState===1){const id=++inSeq;inWs.send(JSON.stringify({id,action,bindingId,controlGeneration:gen,autoTake:true,...payload}));return id;}httpQ=httpQ.then(async()=>{if(!bindingId||gen==null)await syncState(true);if(!bindingId||gen==null)return;const r=await post('/op/action',{action,...payload,bindingId,controlGeneration:gen,fast:true});if(!r.ok)await syncState(true);}).catch(()=>{});return null;}
// Map clicks to Chrome CSS viewport (vpW x vpH), never Retina backing pixels.
const pt=e=>{const r=view.getBoundingClientRect();return r.width&&r.height?{x:clamp(Math.floor(((e.clientX-r.left)/r.width)*vpW),0,Math.max(0,Math.floor(vpW)-1)),y:clamp(Math.floor(((e.clientY-r.top)/r.height)*vpH),0,Math.max(0,Math.floor(vpH)-1))}:null;};
const ring=(x,y)=>{const d=document.createElement('div');d.className='dot';d.style.left=x+'px';d.style.top=y+'px';document.body.appendChild(d);setTimeout(()=>d.remove(),360);};
const sendLayout=b=>inWs&&inWs.readyState===1?inWs.send(JSON.stringify({id:++inSeq,...b})):void post('/op/layout',b).catch(()=>{});
function scheduleResize(delay=120){
  if(!alive||!fitMode||!stage.clientWidth||!stage.clientHeight)return;
  clearTimeout(resizeTm);resizeTm=setTimeout(()=>{resizeTm=null;if(!fitMode||!alive)return;const w=clamp(Math.round(stage.clientWidth),320,1920),h=clamp(Math.round(stage.clientHeight),320,1200),dpr=clamp(window.devicePixelRatio||1,1,2),mob=w<640,k=`${w}x${h}x${dpr}x${mob}`;if(k!==lastLayout){lastLayout=k;sendLayout({action:'resize',width:w,height:h,dpr,mobile:mob});}},delay);
}
const ro=typeof ResizeObserver!=='undefined'?new ResizeObserver(()=>{fitCanvas();scheduleResize(120);}):null;if(ro)ro.observe(stage);else window.addEventListener('resize',()=>{fitCanvas();scheduleResize(120);});
function toggleFit(){fitMode=!fitMode;fitBtn.classList.toggle('on',fitMode);fitBtn.textContent=fitMode?'Fit':'1280';lastLayout='';if(fitMode)scheduleResize(10);else sendLayout({action:'layout',mode:'native'});fitCanvas();}
function toggleFs(){document.fullscreenElement?document.exitFullscreen():document.documentElement.requestFullscreen?.();}
function toggleDrag(){drag=!drag;dragBtn.classList.toggle('on',drag);}
function sendText(){if(!txt.value)return;const t=txt.value;txt.value='';sendWs('type',{text:t});}
function sendKey(key){sendWs('press',{key});}
tabs.onchange=async()=>{const r=await post('/op/action',{action:'tab_select',tabHandle:tabs.value});if(r.ok)applyState(await r.json());tabs.blur();await syncState(true);};
const flushMove=dispatch=>{if(moveRaf!=null){cancelAnimationFrame(moveRaf);moveRaf=null;}const m=pendingMove;pendingMove=null;return dispatch&&m?sendWs('move',m):null;};
function scheduleMove(){if(moveRaf==null)moveRaf=requestAnimationFrame(()=>{moveRaf=null;if(!pendingMove||(moveInFlight!=null&&pendingMove.buttons===0))return;const id=flushMove(true);if(id!=null){clearTimeout(moveTimer);moveInFlight=id;moveTimer=setTimeout(()=>{if(moveInFlight===id){moveInFlight=null;if(pendingMove)scheduleMove();}},250);}});}
function scheduleWheel(){if(wheelRaf==null)wheelRaf=requestAnimationFrame(()=>{wheelRaf=null;if((!wdx&&!wdy)||!wpt||wheelInFlight!=null)return;const id=sendWs('wheel',{x:wpt.x,y:wpt.y,deltaX:Math.round(wdx),deltaY:Math.round(wdy),modifiers:wmods});wdx=0;wdy=0;if(id!=null){wheelInFlight=id;clearTimeout(wheelTimer);wheelTimer=setTimeout(()=>{if(wheelInFlight===id){wheelInFlight=null;if(wdx||wdy)scheduleWheel();}},250);}});}
view.addEventListener('contextmenu',e=>e.preventDefault());
view.addEventListener('pointerdown',e=>{e.preventDefault();view.focus();flushMove(false);const p=pt(e);if(!p)return;ring(e.clientX,e.clientY);try{view.setPointerCapture(e.pointerId);}catch{}if(e.pointerType==='touch'&&!drag){touch={cx:e.clientX,cy:e.clientY,lx:e.clientX,ly:e.clientY,moved:false,p};return;}const now=Date.now(),multi=lastClk&&lastClk.b===e.button&&now-lastClk.t<=500&&Math.hypot(p.x-lastClk.x,p.y-lastClk.y)<=10,cnt=e.detail>1?clamp(e.detail,1,3):multi?clamp(lastClk.c+1,1,3):1;lastClk={x:p.x,y:p.y,b:e.button,t:now,c:cnt};press={b:e.button,c:cnt,p,moved:false};sendWs('mousedown',{x:p.x,y:p.y,button:btn(e.button),clickCount:cnt,modifiers:mods(e)});});
view.addEventListener('pointermove',e=>{const p=pt(e);if(!p)return;if(touch){if(Math.hypot(e.clientX-touch.cx,e.clientY-touch.cy)>=10){touch.moved=true;wdx+=(touch.lx-e.clientX)*2;wdy+=(touch.ly-e.clientY)*2;touch.lx=e.clientX;touch.ly=e.clientY;wpt=touch.p;wmods=0;scheduleWheel();}return;}if(press){if(e.buttons===0){const pr=press;press=null;flushMove(false);sendWs('mouseup',{x:p.x,y:p.y,button:btn(pr.b),clickCount:pr.c,modifiers:mods(e)});return;}if(p.x!==press.p.x||p.y!==press.p.y)press.moved=true;}pendingMove={x:p.x,y:p.y,buttons:e.buttons,modifiers:mods(e)};scheduleMove();});
const endPtr=e=>{if(touch){const c=touch;touch=null;if(!c.moved)sendWs('click',{x:c.p.x,y:c.p.y,button:'left',clickCount:1,modifiers:0});return;}if(!press)return;const pr=press;press=null;flushMove(pr.moved);const p=pt(e)||pr.p;sendWs('mouseup',{x:p.x,y:p.y,button:btn(pr.b),clickCount:pr.c,modifiers:mods(e)});try{if(view.hasPointerCapture(e.pointerId))view.releasePointerCapture(e.pointerId);}catch{}};
view.addEventListener('pointerup',endPtr);view.addEventListener('pointercancel',endPtr);view.addEventListener('lostpointercapture',endPtr);
view.addEventListener('wheel',e=>{e.preventDefault();const p=pt(e);if(!p)return;wdx+=e.deltaX;wdy+=e.deltaY;wpt=p;wmods=mods(e);scheduleWheel();},{passive:false});
view.addEventListener('keydown',e=>{if(e.isComposing||['Meta','Control','Shift','Alt'].includes(e.key))return;if((e.metaKey||e.ctrlKey)&&!e.altKey&&e.key.toLowerCase()==='v')return;if(!e.metaKey&&!e.ctrlKey&&!e.altKey&&e.key.length===1){e.preventDefault();sendWs('type',{text:e.key});return;}if(e.metaKey||e.ctrlKey||e.altKey||['Enter','Backspace','Tab','Escape','ArrowUp','ArrowDown','ArrowLeft','ArrowRight','PageUp','PageDown','Delete','Home','End'].includes(e.key)){e.preventDefault();sendWs('press',{key:combo(e)});}});
document.addEventListener('paste',e=>{if(document.activeElement===txt)return;const t=e.clipboardData?.getData('text');if(t){e.preventDefault();sendWs('type',{text:t});}});
txt.addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();sendText();}});
async function finish(){await httpQ;const r=await post('/done',{bindingId,controlGeneration:gen,handoffId});if(!r.ok){const j=await r.json().catch(()=>({}));showErr(j.error||'Could not hand control back to Yori — please try again.');return;}alive=false;ro?.disconnect();clearTimeout(snapTm);clearTimeout(resizeTm);stopLive();stopIn();document.body.innerHTML='<h2 style="margin:40px auto;color:#6ee7b7">Handed back to Yori. You can close this tab.</h2>';}
syncState(true).then(()=>{if(!hasLive)snapTm=setTimeout(fetchSnap,150);});
setInterval(()=>{if(alive&&gen!=null)post('/op/lease',{action:'renew',controlGeneration:gen}).catch(()=>{});},20000);
setInterval(()=>{if(alive&&(!liveWs||liveWs.readyState!==1))syncState(false);},5000);
</script></body></html>"#;

#[cfg(test)]
mod tests {
    use super::HANDOFF_HTML;
    use crate::{api, auth, config::Config, db, kageha::KagehaClient, integration_tests::{spawn_router, test_state}};
    use std::sync::Arc;
    use tokio_tungstenite::tungstenite::Error as WsErr;

    #[test]
    fn kageha_ws_url_converts_scheme_and_trims_slashes() {
        assert_eq!(KagehaClient::new("http://127.0.0.1:49979/", "tok").ws_url("sessions/s1/browser/live-ws"), "ws://127.0.0.1:49979/api/sessions/s1/browser/live-ws");
        let https = KagehaClient::new("https://kageha.example", "tok");
        assert_eq!(https.ws_url("/sessions/s1/browser/ws"), "wss://kageha.example/api/sessions/s1/browser/ws");
        assert_eq!(https.token(), "tok");
    }

    #[test]
    fn handoff_html_uses_canvas_websockets_and_css_viewport_coords() {
        for needle in ["<canvas id=\"view\"", "height:100dvh", "'/live-ws'", "'/ws'", "*vpW", "*vpH"] {
            assert!(HANDOFF_HTML.contains(needle), "missing {needle}");
        }
        assert!(!HANDOFF_HTML.contains("naturalWidth") && !HANDOFF_HTML.contains("naturalHeight"));
    }

    #[tokio::test]
    async fn invalid_and_burned_tokens_rejected_on_ws_routes() {
        let (db, cfg) = (db::open_memory().unwrap(), Arc::new(Config::from_env()));
        db::ensure_default_tenant(&db.lock().unwrap(), "http://127.0.0.1:1", "", "America/Toronto", 22, 8).unwrap();
        let valid = auth::sign_handoff_token(&cfg.auth_secret, db::DEFAULT_TENANT, "s1", "t1", 60_000);
        let used = auth::sign_handoff_token(&cfg.auth_secret, db::DEFAULT_TENANT, "s1", "t2", 60_000);
        assert!(db::claim_handoff_completion(&db.lock().unwrap(), db::DEFAULT_TENANT, &auth::sha256_hex(&used)).unwrap());
        db::complete_handoff_burn(&db.lock().unwrap(), &auth::sha256_hex(&used)).unwrap();
        let state = test_state(db, cfg, Default::default(), "test", 8);
        let addr = spawn_router(api::build_router(state)).await;
        for (url, expected) in [(format!("ws://{addr}/handoff/bogus/live-ws"), 404), (format!("ws://{addr}/handoff/{used}/ws"), 410)] {
            match tokio_tungstenite::connect_async(url).await.unwrap_err() {
                WsErr::Http(r) => assert_eq!(r.status().as_u16(), expected),
                e => panic!("expected HTTP {expected}, got {e:?}"),
            }
        }
        assert!(reqwest::get(format!("http://{addr}/handoff/{valid}")).await.unwrap().text().await.unwrap().contains("<canvas id=\"view\""));
    }

    #[tokio::test]
    async fn p0_handoff_done_requires_kageha_lease_ok_persists_burn_and_blocks_suspended() {
        use axum::{http::StatusCode, routing::post, Json, Router};
        use std::sync::atomic::{AtomicBool, Ordering};

        let lease_ok = Arc::new(AtomicBool::new(false));
        let ok_c = lease_ok.clone();
        let mock_kag = Router::new().route(
            "/api/sessions/{sid}/browser/lease",
            post(move || {
                let flag = ok_c.clone();
                async move {
                    if flag.load(Ordering::SeqCst) {
                        (StatusCode::OK, Json(serde_json::json!({"ok": true})))
                    } else {
                        (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": "lease busy"})))
                    }
                }
            }),
        );
        let kaddr = spawn_router(mock_kag).await;

        let (db, cfg) = (db::open_memory().unwrap(), Arc::new(Config::from_env()));
        db::ensure_default_tenant(&db.lock().unwrap(), &format!("http://{kaddr}"), "tok", "UTC", 22, 8).unwrap();
        let target = db::create_thread(&db.lock().unwrap(), "default", "desk", "owner", "s1", "Browser").unwrap();
        let token = auth::sign_handoff_token(&cfg.auth_secret, db::DEFAULT_TENANT, "s1", &target.id, 60_000);
        let other = db::create_thread(&db.lock().unwrap(), "default", "desk", "owner", "s2", "Other").unwrap();
        db::touch_thread_owner(&db.lock().unwrap(), "default", &other.id, db::now_ms() + 5000).unwrap();
        let state = test_state(db.clone(), cfg.clone(), Default::default(), "test", 8);
        let yaddr = spawn_router(api::build_router(state)).await;
        let cli = reqwest::Client::new();
        // 1. Failing upstream lease return must return 502 and NOT burn the token.
        let r1 = cli.post(format!("http://{yaddr}/handoff/{token}/done")).json(&serde_json::json!({})).send().await.unwrap();
        assert_eq!(r1.status(), 502);
        assert!(!db::is_handoff_burned(&db.lock().unwrap(), &auth::sha256_hex(&token)).unwrap());

        // 2. Retry succeeds once Kageha accepts lease return, and persists burn in SQLite -> subsequent call returns 410.
        lease_ok.store(true, Ordering::SeqCst);
        let r2 = cli.post(format!("http://{yaddr}/handoff/{token}/done")).json(&serde_json::json!({})).send().await.unwrap();
        assert_eq!(r2.status(), 200);
        let bound: (String, String, String) = db.lock().unwrap().query_row(
            "SELECT thread_id, kageha_session_id, payload_json FROM inbound_requests WHERE provider_event_id LIKE 'handoff-done-%'",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!((bound.0, bound.1), (target.id, "s1".into()));
        assert_eq!(serde_json::from_str::<serde_json::Value>(&bound.2).unwrap()["session_id"], "s1");
        assert!(db::is_handoff_burned(&db.lock().unwrap(), &auth::sha256_hex(&token)).unwrap());
        let r3 = cli.post(format!("http://{yaddr}/handoff/{token}/done")).json(&serde_json::json!({})).send().await.unwrap();
        assert_eq!(r3.status(), 410);

        // 3. Suspended tenant is rejected with 403 on fresh valid handoff tokens.
        let tok2 = auth::sign_handoff_token(&cfg.auth_secret, db::DEFAULT_TENANT, "s1", "t2", 60_000);
        db.lock().unwrap().execute("UPDATE tenants SET status='suspended' WHERE id='default'", []).unwrap();
        let r4 = cli.get(format!("http://{yaddr}/handoff/{tok2}")).send().await.unwrap();
        assert_eq!(r4.status(), 403);
    }

    #[tokio::test]
    async fn prepare_handoff_reply_verifies_live_browser_and_blocks_loopback_external() {
        use axum::{extract::Path as AxPath, routing::get, Json as AxJson, Router};
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mock = Router::new().route(
            "/api/sessions/{sid}/browser",
            get(|axum::extract::State(pair): axum::extract::State<Arc<tokio::sync::Barrier>>, AxPath(sid): AxPath<String>| async move {
                if sid.starts_with("pair") {
                    let concurrent = tokio::time::timeout(std::time::Duration::from_secs(2), pair.wait()).await.is_ok();
                    if !concurrent { return AxJson(serde_json::json!({"connected":false})); }
                    return AxJson(serde_json::json!({"connected":true, "tabs":[{"title":sid}]}));
                }
                if sid == "sess_live" {
                    AxJson(serde_json::json!({
                        "connected": true,
                        "tabs": [{"title": "Basis Application", "url": "https://jobs.ashbyhq.com/basis"}],
                        "manualHandoff": {"id": "hf-1", "reason": "Solve hCaptcha"}
                    }))
                } else {
                    AxJson(serde_json::json!({"connected": false, "tabs": []}))
                }
            }),
        ).with_state(barrier);
        let kaddr = spawn_router(mock).await;

        let db = db::open_memory().unwrap();
        let (tenant, t_idle, t_live) = {
            let conn = db.lock().unwrap();
            let t = db::ensure_default_tenant(&conn, &format!("http://{kaddr}"), "tok", "UTC", 22, 8).unwrap();
            let t1 = db::create_thread(&conn, &t.id, "telegram", "p1", "sess_none", "Instagram video").unwrap();
            let t2 = db::create_thread(&conn, &t.id, "telegram", "p1", "sess_live", "Job applications").unwrap();
            (t, t1, t2)
        };
        let mut cfg = Config::from_env();
        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);

        // 1. Loopback public_url is refused on external channels, allowed on Desk.
        cfg.public_url = "http://127.0.0.1:4142".into();
        let ext = super::prepare_handoff_reply(&cfg, &tenant, &kageha, &[t_idle.clone(), t_live.clone()], None, false).await;
        assert!(ext.contains("no public HTTPS URL") && !ext.contains("127.0.0.1"));
        let desk = super::prepare_handoff_reply(&cfg, &tenant, &kageha, &[t_idle.clone(), t_live.clone()], None, true).await;
        assert!(desk.contains("http://127.0.0.1:4142/handoff/") && desk.contains("Basis Application"));

        // 2. Public HTTPS picks the live manualHandoff session over a more recent browserless thread.
        cfg.public_url = "https://yori.example.com".into();
        let ok = super::prepare_handoff_reply(&cfg, &tenant, &kageha, &[t_idle.clone(), t_live.clone()], None, false).await;
        assert!(ok.contains("https://yori.example.com/handoff/") && ok.contains("Solve hCaptcha") && ok.contains("Basis Application"));

        let mut pair = [t_idle.clone(), t_live.clone()];
        pair[0].kageha_session_id = "pair-first".into();
        pair[1].kageha_session_id = "pair-preferred".into();
        let preferred = super::prepare_handoff_reply(&cfg, &tenant, &kageha, &pair, Some(&pair[1].id), false).await;
        assert!(preferred.contains("pair-preferred"));

        // 3. Disconnected browser reports honestly instead of signing a dead link.
        let none = super::prepare_handoff_reply(&cfg, &tenant, &kageha, &[t_idle], None, false).await;
        assert!(none.contains("No live browser is connected") && !none.contains("/handoff/"));
    }
}
