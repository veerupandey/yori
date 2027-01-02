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

fn valid_http_url(raw: &str) -> Option<reqwest::Url> {
    let u = reqwest::Url::parse(raw.trim()).ok()?;
    if !matches!(u.scheme(), "http" | "https")
        || u.host_str().is_none_or(str::is_empty)
        || !u.username().is_empty()
        || u.password().is_some()
        || u.fragment().is_some()
    {
        return None;
    }
    Some(u)
}

fn normalized_origin(u: &reqwest::Url) -> Option<(String, String, u16)> {
    let scheme = u.scheme().to_ascii_lowercase();
    let host = u.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    let port = u.port_or_known_default()?;
    Some((scheme, host, port))
}

pub(crate) fn oauth_callback_ok(
    mode: crate::config::Mode,
    public_url: &str,
    tenant_id: &str,
    root_provider: &str,
    redirect_uri: &str,
) -> bool {
    let (Some(pu), Some(ru)) = (valid_http_url(public_url), valid_http_url(redirect_uri)) else {
        return false;
    };
    if ru.query().is_some() || normalized_origin(&pu) != normalized_origin(&ru) {
        return false;
    }
    let base = crate::api::desk::tenant_integration_base(mode, public_url, tenant_id);
    let Some(base_url) = valid_http_url(&base) else { return false; };
    let base_path = base_url.path().trim_end_matches('/');
    let expected_primary = format!("{base_path}/{root_provider}/callback");
    let expected_google_shared = matches!(root_provider, "google-calendar" | "google-drive")
        .then(|| format!("{base_path}/gmail/callback"));
    ru.path() == expected_primary || expected_google_shared.as_deref() == Some(ru.path())
}

pub(crate) fn oauth_reconnect_reachable(
    channel_id: &str,
    mode: crate::config::Mode,
    public_url: &str,
    tenant_id: &str,
    root_provider: &str,
    redirect_uri: &str,
) -> bool {
    if !oauth_callback_ok(mode, public_url, tenant_id, root_provider, redirect_uri) {
        return false;
    }
    if channel_id == "desk" {
        return true;
    }
    let (Some(pu), Some(ru)) = (valid_http_url(public_url), valid_http_url(redirect_uri)) else {
        return false;
    };
    pu.scheme() == "https" && !is_loopback_url(public_url) && ru.scheme() == "https" && !is_loopback_url(redirect_uri)
}

pub(crate) fn valid_oauth_authorize_url(
    root_provider: &str,
    mode: crate::config::Mode,
    public_url: &str,
    tenant_id: &str,
    raw_loc: &str,
) -> bool {
    let Some(u) = valid_http_url(raw_loc) else { return false; };
    if u.scheme() != "https" || u.port().is_some() {
        return false;
    }
    let host = u.host_str().unwrap_or_default().trim_end_matches('.').to_ascii_lowercase();
    let cb = u.query_pairs().find(|(k, _)| k == "redirect_uri").map(|(_, v)| v.into_owned());
    match root_provider {
        "gmail" | "google-calendar" | "google-drive" => {
            host == "accounts.google.com"
                && matches!(u.path(), "/o/oauth2/v2/auth" | "/o/oauth2/auth")
                && cb.as_deref().is_some_and(|r| oauth_callback_ok(mode, public_url, tenant_id, root_provider, r))
        }
        "github" => {
            host == "github.com"
                && u.path() == "/login/oauth/authorize"
                && cb.as_deref().is_none_or(|r| oauth_callback_ok(mode, public_url, tenant_id, root_provider, r))
        }
        _ => false,
    }
}

pub(crate) struct OAuthReconnectRender<'a> {
    pub label: &'a str,
    pub channel_id: &'a str,
    pub mode: crate::config::Mode,
    pub public_url: &'a str,
    pub secret: &'a str,
    pub tenant_id: &'a str,
    pub provider_base: &'a str,
    pub cred_rev: Option<i64>,
    pub enable_send: bool,
    pub redirect_uri: &'a str,
    pub now: i64,
}

pub(crate) fn format_oauth_reconnect_body(ctx: &OAuthReconnectRender<'_>) -> String {
    if matches!(ctx.channel_id, "web_push" | "desk") {
        return format!("{} needs to be reconnected. Open Yori Desk → Connections.", ctx.label);
    }
    let root = auth::oauth_root_provider(ctx.provider_base);
    if let Some(cred_rev) = ctx.cred_rev.filter(|&v| v >= 0) {
        if oauth_reconnect_reachable(ctx.channel_id, ctx.mode, ctx.public_url, ctx.tenant_id, root, ctx.redirect_uri) {
            let spec = auth::OAuthReconnectSpec {
                tenant_id: ctx.tenant_id,
                provider_base: ctx.provider_base,
                expected_cred_rev: cred_rev,
                enable_send: ctx.enable_send,
            };
            if let Some(url) = auth::oauth_reconnect_url(ctx.public_url, ctx.secret, &spec, ctx.now) {
                return format!(
                    "{} needs to be reconnected.\nReconnect (15m link): {url}\nIf this link expires, open Yori Desk → Connections.",
                    ctx.label
                );
            }
        }
    }
    format!(
        "{} needs to be reconnected. I can't provide a reconnect link that works from this channel. Open Yori Desk → Connections on the computer running Yori to reconnect.",
        ctx.label
    )
}

fn signed_oauth_connect_token_len(after: &str) -> Option<usize> {
    let b = after.as_bytes();
    let dot = b.iter().position(|&c| c == b'.')?;
    if dot == 0 || !b[..dot].iter().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')) {
        return None;
    }
    let sig_end = dot + 1 + 64;
    if b.len() < sig_end || !b[dot + 1..sig_end].iter().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    // Require non-alphanumeric boundary after the 64-hex signature so trailing `.`, `,`, `)` etc. preserve cleanly.
    if b.get(sig_end).is_some_and(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')) {
        return None;
    }
    Some(sig_end)
}

/// Replaces any embedded signed `/connect/<token>` capability URL with a redacted placeholder
/// regardless of scheme casing, mixed schemes, or trailing punctuation, while leaving ordinary
/// URLs containing `/connect/` (e.g. documentation links) untouched.
pub(crate) fn redact_oauth_connect_links(text: &str) -> String {
    if !text.contains("/connect/") {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(pos) = rest.find("/connect/") {
        let before = &rest[..pos];
        let after = &rest[pos + "/connect/".len()..];
        if let Some(tok_len) = signed_oauth_connect_token_len(after) {
            let ws_cut = before
                .rfind(|c: char| c.is_whitespace() || matches!(c, '(' | '[' | '<' | '"' | '\''))
                .map_or(0, |i| i + before[i..].chars().next().map_or(1, char::len_utf8));
            let seg = &before[ws_cut..];
            let seg_lower = seg.to_ascii_lowercase();
            let scheme_off = seg_lower
                .rfind("https://")
                .into_iter()
                .chain(seg_lower.rfind("http://"))
                .max();
            let cut = match scheme_off {
                Some(off) => ws_cut + off,
                None => ws_cut + seg.rfind(':').map_or(0, |i| i + 1),
            };
            if scheme_off.is_some() || before[cut..].is_empty() {
                out.push_str(&before[..cut]);
                out.push_str("[reconnect link redacted]");
                rest = &after[tok_len..];
                continue;
            }
        }
        out.push_str(&rest[..pos + "/connect/".len()]);
        rest = after;
    }
    out.push_str(rest);
    out
}

fn oauth_display_label(provider_base: &str) -> &'static str {
    match auth::oauth_root_provider(provider_base) {
        "gmail" => "Gmail",
        "google-calendar" => "Google Calendar",
        "google-drive" => "Google Drive",
        "github" => "GitHub",
        _ => "Integration",
    }
}

fn origin_allowed_for_post(headers: &axum::http::HeaderMap, public_url: &str) -> bool {
    if super::hdr(headers, "sec-fetch-site").is_some_and(|v| v.eq_ignore_ascii_case("cross-site")) {
        return false;
    }
    let Some(origin_raw) = super::hdr(headers, header::ORIGIN) else {
        return true;
    };
    let Some(req_origin) = valid_http_url(origin_raw).and_then(|u| normalized_origin(&u)) else {
        return false;
    };
    if valid_http_url(public_url).and_then(|u| normalized_origin(&u)).as_ref() == Some(&req_origin) {
        return true;
    }
    if let Some(host) = super::hdr(headers, header::HOST) {
        let host_url = format!("{}://{host}", req_origin.0);
        if valid_http_url(&host_url).and_then(|u| normalized_origin(&u)).as_ref() == Some(&req_origin) {
            return true;
        }
    }
    false
}

pub(crate) fn select_oauth_account_json<'a>(status: &'a Value, provider_base: &str) -> Option<&'a Value> {
    if let Some(acct_id) = provider_base.strip_prefix("gmail/accounts/") {
        status["accounts"].as_array()?.iter().find(|a| a["id"].as_str() == Some(acct_id))
    } else {
        Some(status)
    }
}

fn oauth_connect_headers(root_provider: Option<&str>) -> [(&'static str, &'static str); 4] {
    let csp = match root_provider {
        Some("gmail" | "google-calendar" | "google-drive") => {
            "default-src 'none'; form-action 'self' https://accounts.google.com; frame-ancestors 'none'; base-uri 'none'"
        }
        Some("github") => {
            "default-src 'none'; form-action 'self' https://github.com; frame-ancestors 'none'; base-uri 'none'"
        }
        _ => "default-src 'none'; form-action 'none'; frame-ancestors 'none'; base-uri 'none'",
    };
    [
        ("cache-control", "no-store"),
        ("referrer-policy", "same-origin"),
        ("x-content-type-options", "nosniff"),
        ("content-security-policy", csp),
    ]
}

/// Two-phase, unfurler-safe OAuth reconnect endpoint:
/// `GET`/`HEAD` render a stateless confirmation page with zero side effects;
/// `POST` revalidates live Kageha status, atomically burns the token nonce, and returns a validated `303`.
pub async fn oauth_connect(
    State(st): State<AppState>,
    Path(token): Path<String>,
    method: axum::http::Method,
    headers: axum::http::HeaderMap,
) -> Response {
    let default_safe = oauth_connect_headers(None);
    let now = db::now_ms();
    let Some(tok) = auth::verify_oauth_reconnect_token(&st.cfg.auth_secret, &token, now) else {
        return (StatusCode::NOT_FOUND, default_safe, "Expired or invalid reconnect link. Open Yori Desk → Connections to reconnect.").into_response();
    };
    let root = auth::oauth_root_provider(&tok.provider_base);
    let safe = oauth_connect_headers(Some(root));
    let (tenant, burned) = {
        let Ok(conn) = st.db.lock() else {
            return (StatusCode::INTERNAL_SERVER_ERROR, safe, "Database unavailable.").into_response();
        };
        let t = match db::get_tenant(&conn, &tok.tenant_id) {
            Ok(Some(t)) => t,
            Ok(None) => {
                return (StatusCode::NOT_FOUND, default_safe, "Expired or invalid reconnect link. Open Yori Desk → Connections to reconnect.").into_response();
            }
            Err(e) => {
                eprintln!("[yori] oauth_connect tenant lookup failed: {e}");
                return (StatusCode::INTERNAL_SERVER_ERROR, safe, "Database unavailable.").into_response();
            }
        };
        if t.status != "active" {
            return (StatusCode::FORBIDDEN, safe, "Workspace is not active.").into_response();
        }
        let Ok(burned) = db::is_kv_burned(&conn, &t.id, "oauth_connect_burn", &tok.nonce, now) else {
            return (StatusCode::INTERNAL_SERVER_ERROR, safe, "Database unavailable.").into_response();
        };
        (t, burned)
    };
    if burned {
        return (StatusCode::GONE, safe, "This reconnect link has already been used.").into_response();
    }
    let label = oauth_display_label(&tok.provider_base);
    if method != axum::http::Method::POST {
        let page = format!(
            r#"<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Reconnect {label}</title><h1>Reconnect {label}</h1>
<p>Continue to re-authorize your existing {label} connection in Yori.</p>
<form method="post"><button type="submit">Continue to reconnect</button></form>"#
        );
        return (safe, Html(page)).into_response();
    }
    let public_url = db::effective_public_url(&tenant, &st.cfg.public_url);
    if !origin_allowed_for_post(&headers, &public_url) {
        return (StatusCode::FORBIDDEN, safe, "Cross-origin reconnect request rejected.").into_response();
    }
    let kageha = KagehaClient::for_tenant(&st.cfg, &tenant);
    let Ok(status) = kageha.integration_status(root).await else {
        return (StatusCode::BAD_GATEWAY, safe, "Could not verify integration status right now.").into_response();
    };
    let Some(acct) = select_oauth_account_json(&status, &tok.provider_base) else {
        return (StatusCode::CONFLICT, safe, "That integration account is no longer configured.").into_response();
    };
    let configured = acct["configured"].as_bool().or_else(|| status["configured"].as_bool()) == Some(true);
    let needs_reconnect = acct["needs_reconnect"].as_bool() == Some(true)
        || acct["authorization_error"].as_str().is_some_and(|s| !s.trim().is_empty());
    let cur_rev = acct["credential_revision"].as_i64().filter(|&v| v >= 0);
    let cur_send = acct["send_enabled"].as_bool().unwrap_or(false);
    let redirect_uri = acct["redirect_uri"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| status["redirect_uri"].as_str())
        .unwrap_or_default();
    if !configured || !needs_reconnect || cur_rev != Some(tok.expected_cred_rev) {
        return (StatusCode::CONFLICT, safe, "This integration was already reconnected or changed.").into_response();
    }
    if (root == "gmail" && tok.enable_send != cur_send) || (root != "gmail" && tok.enable_send) {
        return (StatusCode::CONFLICT, safe, "Integration permissions changed; open Yori Desk to reconnect.").into_response();
    }
    if !oauth_callback_ok(st.cfg.mode, &public_url, &tenant.id, root, redirect_uri) {
        return (StatusCode::CONFLICT, safe, "OAuth callback URL does not match Yori's configured public URL.").into_response();
    }
    let claimed = {
        let Ok(conn) = st.db.lock() else {
            return (StatusCode::INTERNAL_SERVER_ERROR, safe, "Database unavailable.").into_response();
        };
        let Ok(claimed) = db::burn_kv_once(&conn, &tenant.id, "oauth_connect_burn", &tok.nonce, tok.exp, now) else {
            return (StatusCode::INTERNAL_SERVER_ERROR, safe, "Database unavailable.").into_response();
        };
        claimed
    };
    if !claimed {
        return (StatusCode::GONE, safe, "This reconnect link has already been used.").into_response();
    }
    let unburn = || {
        if let Ok(conn) = st.db.lock() {
            if let Err(e) = db::unburn_kv_once(&conn, &tenant.id, "oauth_connect_burn", &tok.nonce) {
                eprintln!("[yori] oauth_connect unburn failed for tenant {}: {e}", tenant.id);
            }
        } else {
            eprintln!("[yori] oauth_connect unburn could not acquire db lock for tenant {}", tenant.id);
        }
    };
    let body = if root == "gmail" {
        serde_json::to_vec(&json!({ "enable_send": tok.enable_send })).unwrap_or_default()
    } else {
        b"{}".to_vec()
    };
    let connect_res = kageha
        .proxy_raw(reqwest::Method::POST, &format!("integrations/{}/connect", tok.provider_base), None, body, Some("application/json"))
        .await;
    let Ok((c_status, _, _, c_bytes)) = connect_res else {
        return (StatusCode::BAD_GATEWAY, safe, "Could not confirm OAuth start; request a fresh link if needed.").into_response();
    };
    if !(200..300).contains(&c_status) {
        unburn();
        let msg = if c_status >= 500 {
            "Integration service temporarily unavailable; try again."
        } else {
            "Could not start OAuth reconnect."
        };
        return (StatusCode::BAD_GATEWAY, safe, msg).into_response();
    }
    let c_json: Value = serde_json::from_slice(&c_bytes).unwrap_or(Value::Null);
    let dest = if let Some(attempt) = c_json["sign_in_attempt"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
        if !attempt.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')) {
            return (StatusCode::BAD_GATEWAY, safe, "Invalid OAuth sign-in attempt.").into_response();
        }
        let Ok((s_status, _, loc, _)) = kageha
            .proxy_raw(
                reqwest::Method::GET,
                &format!("integrations/{}/sign-in", tok.provider_base),
                Some(&format!("attempt={attempt}")),
                Vec::new(),
                None,
            )
            .await
        else {
            return (StatusCode::BAD_GATEWAY, safe, "Could not confirm OAuth redirect.").into_response();
        };
        if s_status >= 500 {
            return (StatusCode::BAD_GATEWAY, safe, "Integration service temporarily unavailable; try again.").into_response();
        }
        let Some(url) = loc.filter(|_| (300..400).contains(&s_status)) else {
            return (StatusCode::BAD_GATEWAY, safe, "Missing OAuth redirect.").into_response();
        };
        url
    } else if let Some(url) = c_json["authorization_url"].as_str().map(str::to_string) {
        url
    } else {
        return (StatusCode::BAD_GATEWAY, safe, "Missing OAuth authorization URL.").into_response();
    };
    if !valid_oauth_authorize_url(root, st.cfg.mode, &public_url, &tenant.id, &dest) {
        return (StatusCode::BAD_GATEWAY, safe, "Refused untrusted OAuth redirect target.").into_response();
    }
    let Ok(loc_hdr) = HeaderValue::from_str(&dest) else {
        return (StatusCode::BAD_GATEWAY, safe, "Invalid redirect header.").into_response();
    };
    let mut resp = (StatusCode::SEE_OTHER, safe, "").into_response();
    resp.headers_mut().insert(header::LOCATION, loc_hdr);
    resp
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
            Ok(conn) => !matches!(crate::turn_runner::thread_taint(&conn, &ctx.tenant.id, &ctx.thread_id, None), Ok(None)),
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
    if let Some(v) = ct.and_then(|s| HeaderValue::from_str(&s).ok()) { r.headers_mut().insert(header::CONTENT_TYPE, v); }
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    r
}

async fn proxy_session_browser(
    kageha: &KagehaClient,
    session_id: &str,
    suffix: &str,
    qs: Option<&str>,
    post_body: Option<Vec<u8>>,
    json_err: bool,
) -> Response {
    let path = if suffix.is_empty() {
        format!("sessions/{session_id}/browser")
    } else {
        format!("sessions/{session_id}/browser/{suffix}")
    };
    let (method, body, ct) = match post_body {
        Some(b) => (reqwest::Method::POST, b, Some("application/json")),
        None => (reqwest::Method::GET, Vec::new(), None),
    };
    match kageha.proxy_raw(method, &path, qs, body, ct).await {
        Ok((s, ct, _, b)) => raw_resp(s, ct, b),
        Err(e) if json_err => (StatusCode::BAD_GATEWAY, Json(json!({"error": e}))).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, e).into_response(),
    }
}

async fn proxy_handoff(st: &AppState, token: &str, suffix: &str, qs: Option<&str>, post_body: Option<Vec<u8>>, json_err: bool) -> Response {
    let ctx = try_res!(resolve(st, token));
    proxy_session_browser(&ctx.kageha, &ctx.session_id, suffix, qs, post_body, json_err).await
}

pub async fn page(State(st): State<AppState>, Path(token): Path<String>) -> Response {
    try_res!(resolve(&st, &token));
    Html(HANDOFF_HTML.replace("__TOKEN__", &token)).into_response()
}

pub async fn state(State(st): State<AppState>, Path(token): Path<String>) -> Response {
    proxy_handoff(&st, &token, "", None, None, true).await
}

pub async fn frame(State(st): State<AppState>, Path(token): Path<String>, Query(q): Query<HashMap<String, String>>) -> Response {
    let qs = q.get("binding").map(|b| format!("binding={b}"));
    proxy_handoff(&st, &token, "frame", qs.as_deref(), None, false).await
}

pub async fn op(State(st): State<AppState>, Path((token, op)): Path<(String, String)>, Json(body): Json<Value>) -> Response {
    if !matches!(op.as_str(), "lease" | "action" | "layout" | "connect") {
        return (StatusCode::BAD_REQUEST, Json(json!({"error": "Unsupported browser op"}))).into_response();
    }
    proxy_handoff(&st, &token, &op, None, Some(serde_json::to_vec(&body).unwrap_or_default()), true).await
}

/// Shared strict lease-return validator: rejects non-2xx, invalid/empty JSON, `ok: false`,
/// or non-null `error` so Yori never claims browser control was returned without a positive receipt.
pub(crate) async fn return_browser_lease_strict(
    kageha: &KagehaClient,
    session_id: &str,
    lease_body: &Value,
) -> Result<(), String> {
    let payload = serde_json::to_vec(lease_body).unwrap_or_default();
    match kageha
        .proxy_raw(
            reqwest::Method::POST,
            &format!("sessions/{session_id}/browser/lease"),
            None,
            payload,
            Some("application/json"),
        )
        .await
    {
        Ok((s, _, _, bytes)) if (200..300).contains(&s) => {
            let parsed = serde_json::from_slice::<Value>(&bytes).map_err(|_| {
                format!("Kageha returned non-JSON browser handback response (HTTP {s})")
            })?;
            let Some(obj) = parsed.as_object() else {
                return Err(format!("Kageha returned non-object browser handback response (HTTP {s})"));
            };
            let status_lower = obj
                .get("status")
                .and_then(Value::as_str)
                .map(|v| v.trim().to_ascii_lowercase());
            let negative_status = status_lower.as_deref().is_some_and(|st| {
                matches!(st, "failed" | "error" | "rejected" | "denied" | "invalid" | "expired" | "timeout")
            });
            if obj.is_empty()
                || obj.get("ok") == Some(&Value::Bool(false))
                || obj.get("returned") == Some(&Value::Bool(false))
                || obj.get("released") == Some(&Value::Bool(false))
                || obj.get("connected") == Some(&Value::Bool(false))
                || negative_status
                || obj.get("error").is_some_and(|e| !e.is_null())
            {
                let err = obj.get("error").and_then(Value::as_str).unwrap_or("unconfirmed browser lease handback");
                return Err(format!("Kageha rejected browser handback (HTTP {s}): {err}"));
            }
            let positive_status = status_lower.as_deref().is_some_and(|st| {
                matches!(st, "ok" | "returned" | "released" | "resumed" | "completed" | "idle" | "active" | "agent")
            });
            let confirmed = obj.get("ok") == Some(&Value::Bool(true))
                || obj.get("returned") == Some(&Value::Bool(true))
                || obj.get("released") == Some(&Value::Bool(true))
                || obj.get("bindingId").and_then(Value::as_str).is_some_and(|v| !v.trim().is_empty())
                || obj.get("controlGeneration").is_some_and(|v| v.is_number() || v.as_str().is_some_and(|t| !t.trim().is_empty()))
                || positive_status;
            if !confirmed {
                return Err(format!("Kageha returned unconfirmed browser handback receipt (HTTP {s})"));
            }
            Ok(())
        }
        Ok((s, _, _, bytes)) => Err(format!(
            "Kageha rejected browser handback (HTTP {s}): {}",
            String::from_utf8_lossy(&bytes).trim()
        )),
        Err(e) => Err(format!("Could not return browser control to Kageha: {e}")),
    }
}

pub async fn done(State(st): State<AppState>, Path(token): Path<String>, Json(body): Json<Value>) -> Response {
    let ctx = try_res!(resolve(&st, &token));
    try_res!(claim(&st, &ctx));
    let mut lease_body = json!({"action": "return"});
    for k in ["bindingId", "controlGeneration", "handoffId"] {
        if !body[k].is_null() { lease_body[k] = body[k].clone(); }
    }
    if let Err(msg) = return_browser_lease_strict(&ctx.kageha, &ctx.session_id, &lease_body).await {
        if let Ok(conn) = st.db.lock() { let _ = db::unburn_handoff_token(&conn, &ctx.token_hash); }
        return err_resp(StatusCode::BAD_GATEWAY, msg);
    }
    revoke_relays(&ctx.token_hash);
    let handoff_id = body["handoffId"].as_str().filter(|s| !s.is_empty());
    complete(&st, ctx, handoff_id, false)
}

/// Returns browser control to Kageha for a thread waiting on `browser_handoff`, resolves the
/// authoritative pending decision ID, revokes active relays, requires an actual waiter wake,
/// and spawns continuation. Shared by Desk Resume and chat `resume`.
pub(crate) async fn return_browser_handoff_for_thread(
    db: &db::Db,
    cfg: &std::sync::Arc<crate::config::Config>,
    queues: &std::sync::Arc<crate::router::ChannelQueues>,
    tenant: db::Tenant,
    thread: db::ThreadRow,
    handoff_id: Option<&str>,
) -> Result<(), (StatusCode, String)> {
    let kageha = KagehaClient::for_tenant(cfg, &tenant);
    let resolved_hid = {
        let conn = db.lock().map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Database unavailable".into()))?;
        let fresh = db::get_thread(&conn, &thread.id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            .filter(|t| t.tenant_id == tenant.id)
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Topic not found.".into()))?;
        if fresh.state != "waiting" || !fresh.waiting_for.as_deref().is_some_and(|w| w.starts_with("browser_handoff")) {
            return Err((StatusCode::CONFLICT, "That browser handoff is no longer active on this topic.".into()));
        }
        let live_hid = conn.query_row(
            "SELECT decision_id FROM pending_decisions
             WHERE tenant_id=?1 AND thread_id=?2 AND kind='browser_handoff' AND status='pending'
             ORDER BY updated_at DESC LIMIT 1",
            rusqlite::params![tenant.id, thread.id],
            |r| r.get::<_, String>(0),
        ).ok().filter(|s| !s.trim().is_empty()).or_else(|| {
            fresh.waiting_for.as_deref().and_then(|w| w.strip_prefix("browser_handoff:")).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
        });
        if let Some(req_hid) = handoff_id.map(str::trim).filter(|s| !s.is_empty()) {
            if live_hid.as_deref().is_some_and(|live| live != req_hid) {
                return Err((StatusCode::CONFLICT, "That browser handoff is no longer current on this topic.".into()));
            }
            Some(req_hid.to_string())
        } else {
            live_hid
        }
    };
    let mut lease_body = json!({"action": "return"});
    if let Some(ref id) = resolved_hid {
        lease_body["handoffId"] = json!(id);
    }
    return_browser_lease_strict(&kageha, &thread.kageha_session_id, &lease_body)
        .await
        .map_err(|msg| (StatusCode::BAD_GATEWAY, msg))?;
    revoke_tenant_relays(&tenant.id);
    let (rid, legacy) = {
        let conn = db.lock().map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Database unavailable".into()))?;
        let tx = conn.unchecked_transaction().map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let res = db::resume_decision_excluding(&tx, &thread, "browser_handoff", resolved_hid.as_deref(), "resolved", None, None, None)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        if res.0.is_none() && !res.1 {
            return Err((StatusCode::CONFLICT, "No active browser handoff waiter was found for this topic.".into()));
        }
        tx.commit().map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        res
    };
    let (db_c, cfg_c, queues_c) = (db.clone(), cfg.clone(), queues.clone());
    tokio::spawn(async move {
        if let Some(id) = rid {
            let _ = crate::turn_runner::reconcile_request_by_id_with_queues(&db_c, &cfg_c, &queues_c, &id).await;
        } else if legacy && thread.state == "waiting" {
            let kageha = KagehaClient::for_tenant(&cfg_c, &tenant);
            let ctx = crate::turn_runner::TurnCtx {
                db: &db_c, cfg: &cfg_c, tenant: &tenant, kageha: &kageha, thread: &thread, queues: Some(&queues_c),
            };
            let _ = crate::turn_runner::poll_until_settled(&ctx, None, thread.last_turn_id.as_deref(), thread.last_event_seq).await;
        }
        queues_c.notify(&tenant.id, "update");
    });
    Ok(())
}

fn complete(st: &AppState, ctx: HandoffCtx, handoff_id: Option<&str>, secret: bool) -> Response {
    let Ok(conn) = st.db.lock() else {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Handoff completed but database unavailable.");
    };
    if !secret {
        let resumed = match resume_handoff(&conn, &ctx, &st.cfg, handoff_id, false) {
            Ok(Some((thread, rid, legacy))) if rid.is_some() || legacy => Some((thread, rid, legacy)),
            Ok(_) => {
                let _ = db::unburn_handoff_token(&conn, &ctx.token_hash);
                return err_resp(
                    StatusCode::CONFLICT,
                    "No active browser handoff waiter or continuation target was found for this topic.",
                );
            }
            Err(e) => {
                let _ = db::unburn_handoff_token(&conn, &ctx.token_hash);
                return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("Handoff completed but continuation failed: {e}"));
            }
        };
        if db::complete_handoff_burn(&conn, &ctx.token_hash).is_err() {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Handoff completed, but failed to persist final state.");
        }
        if let Some((thread, rid, legacy)) = resumed {
            super::desk::spawn_resume(st.clone(), ctx.tenant, thread, rid, legacy);
        }
        return Json(json!({"ok": true})).into_response();
    }
    if db::complete_handoff_burn(&conn, &ctx.token_hash).is_err() {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Handoff completed, but failed to persist final state.");
    }
    match resume_handoff(&conn, &ctx, &st.cfg, handoff_id, true) {
        Ok(Some((thread, rid, legacy))) if rid.is_some() || legacy => super::desk::spawn_resume(st.clone(), ctx.tenant, thread, rid, legacy),
        Ok(_) => {}
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("Handoff completed but continuation failed: {e}")),
    }
    Json(json!({"ok": true, "consumed": true})).into_response()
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
            db::resume_decision_excluding(&tx, &t, "secret_handoff", handoff_id, "resolved", None, None, None)?
        }
        "waiting" if t.waiting_for.as_deref().is_some_and(|w| w.starts_with("browser_handoff")) =>
            db::resume_decision_excluding(&tx, &t, "browser_handoff", handoff_id, "resolved", None, None, None)?,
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum RelayMode {
    Unfiltered,
    ReadOnly,
    ControlFiltered,
}

/// Sound O(n) zero-allocation fast path: in RFC 8259 JSON, `"resize"`, `"layout"`, and `"autoTake"`
/// cannot occur unless their exact ASCII bytes appear or a backslash (`\uXXXX`) escape is present.
fn filter_control_text(raw: &str) -> Option<std::borrow::Cow<'_, str>> {
    if !raw.contains('\\') && !raw.contains("resize") && !raw.contains("layout") && !raw.contains("autoTake") {
        return Some(std::borrow::Cow::Borrowed(raw));
    }
    let Ok(mut val) = serde_json::from_str::<Value>(raw) else { return Some(std::borrow::Cow::Borrowed(raw)); };
    let Some(obj) = val.as_object_mut() else { return Some(std::borrow::Cow::Borrowed(raw)); };
    if matches!(obj.get("action").and_then(Value::as_str), Some("resize" | "layout")) {
        return None;
    }
    if obj.get("autoTake").is_some() {
        obj.insert("autoTake".into(), Value::Bool(false));
    }
    serde_json::to_string(&val).ok().map(std::borrow::Cow::Owned)
}

fn ws_proxy(st: AppState, token: &str, ws: WebSocketUpgrade, suffix: &str) -> Response {
    let ctx = try_res!(resolve(&st, token));
    let url = ctx.kageha.ws_url(&format!("sessions/{}/browser/{suffix}", ctx.session_id));
    let auth = ctx.kageha.token().to_string();
    let cancel_rx = register_relay(&ctx.tenant.id, &ctx.token_hash);
    let ttl = std::time::Duration::from_millis((ctx.exp_ms - db::now_ms()).max(0) as u64);
    ws.on_upgrade(move |cli| relay_ws_mode(cli, url, auth, cancel_rx, ttl, RelayMode::Unfiltered))
}

const DESK_BROWSER_RELAY_TTL: std::time::Duration = std::time::Duration::from_secs(30 * 60);
fn desk_ctrl_key(tenant_id: &str, thread_id: &str) -> String { format!("desk-ctrl:{tenant_id}:{thread_id}") }

fn resolve_desk_browser(
    st: &AppState, headers: &axum::http::HeaderMap, thread_id: &str, require_origin: bool,
) -> Result<(db::Tenant, db::ThreadRow, KagehaClient), Response> {
    let sess = super::extract_session(st, headers).map_err(IntoResponse::into_response)?;
    let (tenant, thread) = {
        let conn = st.db.lock().map_err(|_| err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Database unavailable"))?;
        let tenant = db::get_tenant(&conn, &sess.tenant_id)
            .map_err(|_| err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Database error"))?
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, "Tenant not found"))?;
        let thread = db::get_thread(&conn, thread_id)
            .map_err(|_| err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Database error"))?
            .filter(|t| t.tenant_id == tenant.id)
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, "Topic not found"))?;
        (tenant, thread)
    };
    if require_origin && !origin_allowed_for_post(headers, &db::effective_public_url(&tenant, &st.cfg.public_url)) {
        return Err(err_resp(StatusCode::FORBIDDEN, "Cross-origin browser request rejected."));
    }
    if thread.kageha_session_id.trim().is_empty() {
        return Err(err_resp(StatusCode::CONFLICT, "This topic does not have an active browser session yet."));
    }
    let kageha = KagehaClient::for_tenant(&st.cfg, &tenant);
    Ok((tenant, thread, kageha))
}

pub async fn desk_browser_state(State(st): State<AppState>, headers: axum::http::HeaderMap, Path(thread_id): Path<String>) -> Response {
    let (_, thread, kageha) = try_res!(resolve_desk_browser(&st, &headers, &thread_id, false));
    proxy_session_browser(&kageha, &thread.kageha_session_id, "", None, None, true).await
}

pub async fn desk_browser_frame(
    State(st): State<AppState>, headers: axum::http::HeaderMap, Path(thread_id): Path<String>, Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (_, thread, kageha) = try_res!(resolve_desk_browser(&st, &headers, &thread_id, false));
    let qs = q.get("binding").map(|s| s.trim()).filter(|s| !s.is_empty()).map(|b| {
        let enc: String = form_urlencoded::byte_serialize(b.as_bytes()).collect();
        format!("binding={enc}")
    });
    proxy_session_browser(&kageha, &thread.kageha_session_id, "frame", qs.as_deref(), None, false).await
}

fn desk_browser_ws(
    st: AppState, headers: axum::http::HeaderMap, thread_id: String, ws: WebSocketUpgrade,
    suffix: &str, key_prefix: &str, mode: RelayMode,
) -> Response {
    let (tenant, thread, kageha) = try_res!(resolve_desk_browser(&st, &headers, &thread_id, true));
    let url = kageha.ws_url(&format!("sessions/{}/browser/{suffix}", thread.kageha_session_id));
    let auth = kageha.token().to_string();
    let cancel_rx = register_relay(&tenant.id, &format!("{key_prefix}:{}:{}", tenant.id, thread.id));
    ws.on_upgrade(move |cli| relay_ws_mode(cli, url, auth, cancel_rx, DESK_BROWSER_RELAY_TTL, mode))
}

pub async fn desk_browser_live_ws(State(st): State<AppState>, headers: axum::http::HeaderMap, Path(id): Path<String>, ws: WebSocketUpgrade) -> Response {
    desk_browser_ws(st, headers, id, ws, "live-ws", "desk-watch", RelayMode::ReadOnly)
}

pub async fn desk_browser_input_ws(State(st): State<AppState>, headers: axum::http::HeaderMap, Path(id): Path<String>, ws: WebSocketUpgrade) -> Response {
    desk_browser_ws(st, headers, id, ws, "ws", "desk-ctrl", RelayMode::ControlFiltered)
}

pub async fn desk_browser_take(
    State(st): State<AppState>, headers: axum::http::HeaderMap, Path(thread_id): Path<String>, body: Option<Json<Value>>,
) -> Response {
    let (_, thread, kageha) = try_res!(resolve_desk_browser(&st, &headers, &thread_id, true));
    let req = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));
    if req["connect"].as_bool() == Some(true) {
        let cb = serde_json::to_vec(&json!({ "bindingId": req["bindingId"].as_str().unwrap_or("") })).unwrap_or_default();
        let _ = kageha.proxy_raw(reqwest::Method::POST, &format!("sessions/{}/browser/connect", thread.kageha_session_id), None, cb, Some("application/json")).await;
    }
    let mut lease_body = json!({ "action": "take" });
    for k in ["bindingId", "handoffId"] {
        if let Some(s) = req[k].as_str().map(str::trim).filter(|s| !s.is_empty()) { lease_body[k] = json!(s); }
    }
    proxy_session_browser(&kageha, &thread.kageha_session_id, "lease", None, serde_json::to_vec(&lease_body).ok(), true).await
}

pub async fn desk_browser_renew(
    State(st): State<AppState>, headers: axum::http::HeaderMap, Path(thread_id): Path<String>, Json(req): Json<Value>,
) -> Response {
    let (_, thread, kageha) = try_res!(resolve_desk_browser(&st, &headers, &thread_id, true));
    if req["controlGeneration"].is_null() { return err_resp(StatusCode::BAD_REQUEST, "Missing controlGeneration."); }
    let body = serde_json::to_vec(&json!({ "action": "renew", "controlGeneration": req["controlGeneration"] })).ok();
    proxy_session_browser(&kageha, &thread.kageha_session_id, "lease", None, body, true).await
}

pub async fn desk_browser_action(
    State(st): State<AppState>, headers: axum::http::HeaderMap, Path(thread_id): Path<String>, Json(mut req): Json<Value>,
) -> Response {
    let (_, thread, kageha) = try_res!(resolve_desk_browser(&st, &headers, &thread_id, true));
    let Some(obj) = req.as_object_mut() else { return err_resp(StatusCode::BAD_REQUEST, "Browser action payload must be a JSON object."); };
    if !matches!(obj.get("action").and_then(Value::as_str).unwrap_or(""), "click" | "mousedown" | "mouseup" | "move" | "wheel" | "type" | "press" | "tab_select") {
        return err_resp(StatusCode::BAD_REQUEST, "Unsupported browser action.");
    }
    if obj.get("controlGeneration").is_none_or(Value::is_null) {
        return err_resp(StatusCode::BAD_REQUEST, "Take control first (missing controlGeneration).");
    }
    // Never allow implicit auto-take on Desk browser actions.
    obj.insert("autoTake".into(), Value::Bool(false));
    proxy_session_browser(&kageha, &thread.kageha_session_id, "action", None, serde_json::to_vec(&req).ok(), true).await
}

pub async fn desk_browser_return(
    State(st): State<AppState>, headers: axum::http::HeaderMap, Path(thread_id): Path<String>, body: Option<Json<Value>>,
) -> Response {
    let (tenant, thread, kageha) = try_res!(resolve_desk_browser(&st, &headers, &thread_id, true));
    let req = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));
    revoke_relays(&desk_ctrl_key(&tenant.id, &thread.id));
    let handoff_id = req["handoffId"].as_str().map(str::trim).filter(|s| !s.is_empty());
    if thread.state == "waiting" && thread.waiting_for.as_deref().is_some_and(|w| w.starts_with("browser_handoff")) {
        return match return_browser_handoff_for_thread(&st.db, &st.cfg, &st.queues, tenant, thread, handoff_id).await {
            Ok(()) => Json(json!({"ok": true, "returned": true, "resumed": true})).into_response(),
            Err((code, msg)) => err_resp(code, msg),
        };
    }
    let mut lease_body = json!({ "action": "return" });
    for k in ["bindingId", "controlGeneration", "handoffId"] {
        if !req[k].is_null() { lease_body[k] = req[k].clone(); }
    }
    match return_browser_lease_strict(&kageha, &thread.kageha_session_id, &lease_body).await {
        Ok(()) => Json(json!({"ok": true, "returned": true, "resumed": false})).into_response(),
        Err(msg) => err_resp(StatusCode::BAD_GATEWAY, msg),
    }
}

fn to_up(m: AxumWsMsg) -> Option<UpstreamWsMsg> {
    Some(match m { AxumWsMsg::Text(t) => UpstreamWsMsg::Text(t.as_str().into()), AxumWsMsg::Binary(b) => UpstreamWsMsg::Binary(b), AxumWsMsg::Ping(b) => UpstreamWsMsg::Ping(b), AxumWsMsg::Pong(b) => UpstreamWsMsg::Pong(b), AxumWsMsg::Close(_) => return None })
}
fn to_cli(m: UpstreamWsMsg) -> Option<AxumWsMsg> {
    Some(match m { UpstreamWsMsg::Text(t) => AxumWsMsg::Text(t.as_str().into()), UpstreamWsMsg::Binary(b) => AxumWsMsg::Binary(b), UpstreamWsMsg::Ping(b) => AxumWsMsg::Ping(b), UpstreamWsMsg::Pong(b) => AxumWsMsg::Pong(b), UpstreamWsMsg::Frame(_) | UpstreamWsMsg::Close(_) => return None })
}

async fn relay_ws_mode(mut cli: WebSocket, upstream_url: String, auth_token: String, mut cancel_rx: oneshot::Receiver<()>, ttl: std::time::Duration, mode: RelayMode) {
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
                Ok(Some(msg)) => {
                    let forward = match (mode, msg) {
                        (RelayMode::ReadOnly, AxumWsMsg::Text(_) | AxumWsMsg::Binary(_)) => continue,
                        (RelayMode::ControlFiltered, AxumWsMsg::Text(t)) => match filter_control_text(t.as_str()) {
                            Some(cleaned) => Some(UpstreamWsMsg::Text(cleaned.into_owned().into())),
                            None => continue,
                        },
                        (_, other) => to_up(other),
                    };
                    match forward {
                        Some(u) => if u_tx.send(u).await.is_err() { break; },
                        None => { let _ = u_tx.close().await; break; }
                    }
                }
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
    use crate::{api, auth, config::Config, db, kageha::KagehaClient, integration_tests::{mem_tenant, spawn_router, test_state, TestHttp, TestRequest}};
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

        let (db, _) = mem_tenant(&format!("http://{kaddr}"), "UTC", 22, 8);
        let cfg = Arc::new(Config::from_env());
        let target = db::create_thread(&db.lock().unwrap(), "default", "desk", "owner", "s1", "Browser").unwrap();
        let token = auth::sign_handoff_token(&cfg.auth_secret, db::DEFAULT_TENANT, "s1", &target.id, 60_000);
        let other = db::create_thread(&db.lock().unwrap(), "default", "desk", "owner", "s2", "Other").unwrap();
        db::touch_thread_owner(&db.lock().unwrap(), "default", &other.id, db::now_ms() + 5000).unwrap();
        let http = TestHttp::new(spawn_router(api::build_router(test_state(db.clone(), cfg.clone(), Default::default(), "test", 8))).await);
        // 1. Failing upstream lease return must return 502 and NOT burn the token.
        assert_eq!(http.post(&format!("/handoff/{token}/done")).json(&serde_json::json!({})).status().await, 502);
        assert!(!db::is_handoff_burned(&db.lock().unwrap(), &auth::sha256_hex(&token)).unwrap());

        // 2. Retry succeeds once Kageha accepts lease return, and persists burn in SQLite -> subsequent call returns 410.
        lease_ok.store(true, Ordering::SeqCst);
        assert_eq!(http.post(&format!("/handoff/{token}/done")).json(&serde_json::json!({})).status().await, 200);
        let bound: (String, String, String) = db.lock().unwrap().query_row(
            "SELECT thread_id, kageha_session_id, payload_json FROM inbound_requests WHERE provider_event_id LIKE 'handoff-done-%'",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!((bound.0, bound.1), (target.id, "s1".into()));
        assert_eq!(serde_json::from_str::<serde_json::Value>(&bound.2).unwrap()["session_id"], "s1");
        assert!(db::is_handoff_burned(&db.lock().unwrap(), &auth::sha256_hex(&token)).unwrap());
        assert_eq!(http.post(&format!("/handoff/{token}/done")).json(&serde_json::json!({})).status().await, 410);

        // 3. Suspended tenant is rejected with 403 on fresh valid handoff tokens.
        let tok2 = auth::sign_handoff_token(&cfg.auth_secret, db::DEFAULT_TENANT, "s1", "t2", 60_000);
        db.lock().unwrap().execute("UPDATE tenants SET status='suspended' WHERE id='default'", []).unwrap();
        assert_eq!(http.get(&format!("/handoff/{tok2}")).status().await, 403);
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

    #[tokio::test]
    async fn handoff_rejects_ambiguous_lease_receipts_and_missing_waiter() {
        use axum::{http::StatusCode, routing::post, Router};
        use std::sync::atomic::{AtomicU8, Ordering};
        let mode = Arc::new(AtomicU8::new(0));
        let m = mode.clone();
        let mock = Router::new().route("/api/sessions/{sid}/browser/lease", post(move || {
            let m = m.clone();
            async move {
                match m.load(Ordering::SeqCst) {
                    0 => (StatusCode::OK, "{}".to_string()),
                    1 => (StatusCode::OK, "not-json".to_string()),
                    2 => (StatusCode::OK, r#"{"error":"lease busy"}"#.to_string()),
                    3 => (StatusCode::OK, r#"{"status":"failed"}"#.to_string()),
                    4 => (StatusCode::OK, r#"{"connected":false}"#.to_string()),
                    5 => (StatusCode::OK, r#"{"returned":false}"#.to_string()),
                    6 => (StatusCode::OK, r#"{"ok":true,"connected":false}"#.to_string()),
                    7 => (StatusCode::OK, r#"{"bindingId":"b1","connected":false}"#.to_string()),
                    _ => (StatusCode::OK, r#"{"ok":true,"returned":true}"#.to_string()),
                }
            }
        }));
        let kaddr = spawn_router(mock).await;
        let (db, tenant) = mem_tenant(&format!("http://{kaddr}"), "UTC", 22, 8);
        let cfg = Arc::new(Config::from_env());
        let thr = db::create_thread(&db.lock().unwrap(), "default", "desk", "owner", "s_strict", "Browser").unwrap();
        let st = test_state(db.clone(), cfg.clone(), Default::default(), "test", 8);
        let call_return = |hid: Option<&'static str>| super::return_browser_handoff_for_thread(&st.db, &st.cfg, &st.queues, tenant.clone(), thr.clone(), hid);
        // Active (non-waiting) thread returns 409 Conflict before calling Kageha; stale handoff_id also returns 409.
        assert_eq!(call_return(Some("stale_hid")).await.unwrap_err().0, StatusCode::CONFLICT);
        db::update_thread_state(&db.lock().unwrap(), &thr.id, "waiting", Some("browser_handoff:hid_live"), Some("t_bh")).unwrap();
        assert_eq!(call_return(Some("hid_old")).await.unwrap_err().0, StatusCode::CONFLICT);
        for bad in 0u8..=7 {
            mode.store(bad, Ordering::SeqCst);
            let err = call_return(Some("hid_live")).await.unwrap_err();
            assert_eq!(err.0, StatusCode::BAD_GATEWAY, "ambiguous/negative lease response mode {bad} must fail with 502");
        }
        // Valid positive lease receipt with NO active handoff wait returns 409 Conflict!
        db::update_thread_state(&db.lock().unwrap(), &thr.id, "active", None, None).unwrap();
        mode.store(8, Ordering::SeqCst);
        let err = call_return(None).await.unwrap_err();
        assert_eq!(err.0, StatusCode::CONFLICT, "missing waiter must return 409 Conflict instead of false success");

        // Token-based `done` on a non-resumable (`working`) thread must return 409 Conflict and NOT burn the token!
        use axum::extract::{Path, State};
        use axum::Json;
        use rusqlite::OptionalExtension;
        use serde_json::json;
        db::update_thread_state(&db.lock().unwrap(), &thr.id, "working", None, None).unwrap();
        let tok = crate::auth::sign_handoff_token(&cfg.auth_secret, "default", "s_strict", &thr.id, db::now_ms() + 60_000);
        let resp = super::done(State(st.clone()), Path(tok.clone()), Json(json!({}))).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "token-based done without waiter/continuation must return 409");
        let tok_hash = crate::auth::sha256_hex(&tok);
        let burned: Option<String> = db.lock().unwrap()
            .query_row("SELECT val_text FROM kv_state WHERE ns='handoff_burn' AND k=?1", [&tok_hash], |r| r.get(0))
            .optional().unwrap();
        assert_ne!(burned.as_deref(), Some("burned"), "unresumed token done must not stay burned");
    }

    #[tokio::test]
    async fn oauth_reconnect_capability_unfurl_atomic_non_escalation_and_reachability() {
        use axum::{extract::{Path, Path as AxumPath, State}, http::{HeaderMap, HeaderValue, Method, StatusCode}, routing::{get, post}, Json, Router};
        use std::sync::{atomic::{AtomicBool, AtomicUsize, Ordering}, Arc, Mutex};
        use serde_json::{json, Value};
        use super::{format_oauth_reconnect_body, oauth_connect, oauth_reconnect_reachable, valid_oauth_authorize_url};
        use crate::auth;
        use crate::config::Mode;

        // 1) Capability integrity
        let now = db::now_ms();
        let secret = "test-oauth-secret-50";
        let tok = auth::sign_oauth_reconnect_token(secret, "default", "gmail", 7, false, 900_000, now).unwrap();
        let parsed = auth::verify_oauth_reconnect_token(secret, &tok, now + 1_000).unwrap();
        assert_eq!((parsed.tenant_id.as_str(), parsed.provider_base.as_str(), parsed.expected_cred_rev, parsed.enable_send), ("default", "gmail", 7, false));
        assert!(auth::verify_oauth_reconnect_token("wrong-secret", &tok, now).is_none());
        assert!(auth::verify_oauth_reconnect_token(secret, &tok, now + 900_001).is_none());
        assert!(auth::verify_oauth_reconnect_token(secret, &format!("{tok}x"), now).is_none());
        let other_dom = auth::sign_handoff_token(secret, "default", "s1", "t1", 900_000);
        assert!(auth::verify_oauth_reconnect_token(secret, &other_dom, now).is_none());
        assert!(auth::sign_oauth_reconnect_token(secret, "default", "gmail/accounts/..", 1, false, 900_000, now).is_none());
        assert!(auth::sign_oauth_reconnect_token(secret, "default", "gmail/accounts/a?b=1", 1, false, 900_000, now).is_none());
        assert!(auth::sign_oauth_reconnect_token(secret, "default", "google-calendar", 1, true, 900_000, now).is_none());
        assert!(auth::sign_oauth_reconnect_token(secret, "", "gmail", 1, false, 900_000, now).is_none());

        // 5) Redirect & reachability predicate
        let https_pub = "https://yori.example.com";
        let https_cb = "https://yori.example.com/api/integrations/gmail/callback";
        let lb_pub = "http://127.0.0.1:4142";
        let lb_cb = "http://127.0.0.1:4142/api/integrations/gmail/callback";
        assert!(oauth_reconnect_reachable("telegram", Mode::Local, https_pub, "default", "gmail", https_cb));
        assert!(oauth_reconnect_reachable("telegram", Mode::Local, https_pub, "default", "google-calendar", https_cb), "shared Google callback allowed");
        assert!(!oauth_reconnect_reachable("telegram", Mode::Local, lb_pub, "default", "gmail", lb_cb), "loopback refused externally");
        assert!(!oauth_reconnect_reachable("telegram", Mode::Local, https_pub, "default", "gmail", lb_cb), "mismatched loopback callback refused");
        assert!(oauth_reconnect_reachable("desk", Mode::Local, lb_pub, "default", "gmail", lb_cb), "local Desk allows loopback");
        assert!(!oauth_reconnect_reachable("telegram", Mode::Hub, https_pub, "ten_a", "gmail", https_cb), "wrong tenant callback refused");
        assert!(oauth_reconnect_reachable("telegram", Mode::Hub, https_pub, "ten_a", "gmail", "https://yori.example.com/t/ten_a/api/integrations/gmail/callback"));
        assert!(valid_oauth_authorize_url("gmail", Mode::Local, https_pub, "default", "https://accounts.google.com/o/oauth2/v2/auth?redirect_uri=https%3A%2F%2Fyori.example.com%2Fapi%2Fintegrations%2Fgmail%2Fcallback&state=abc"));
        assert!(!valid_oauth_authorize_url("gmail", Mode::Local, https_pub, "default", "https://accounts.google.com.evil.com/o/oauth2/v2/auth?redirect_uri=https%3A%2F%2Fyori.example.com%2Fapi%2Fintegrations%2Fgmail%2Fcallback"));
        assert!(!valid_oauth_authorize_url("gmail", Mode::Local, https_pub, "default", "https://user:pass@accounts.google.com/o/oauth2/v2/auth?redirect_uri=https%3A%2F%2Fyori.example.com%2Fapi%2Fintegrations%2Fgmail%2Fcallback"));
        assert!(!valid_oauth_authorize_url("gmail", Mode::Local, https_pub, "default", "http://accounts.google.com/o/oauth2/v2/auth?redirect_uri=https%3A%2F%2Fyori.example.com%2Fapi%2Fintegrations%2Fgmail%2Fcallback"));
        assert!(!valid_oauth_authorize_url("gmail", Mode::Local, https_pub, "default", "https://accounts.google.com/o/oauth2/v2/auth?redirect_uri=https%3A%2F%2Fevil.example%2Fcb"));
        let fallback = format_oauth_reconnect_body(&super::OAuthReconnectRender {
            label: "Gmail", channel_id: "telegram", mode: Mode::Local, public_url: lb_pub,
            secret, tenant_id: "default", provider_base: "gmail", cred_rev: Some(7),
            enable_send: false, redirect_uri: lb_cb, now,
        });
        assert!(fallback.contains("can't provide a reconnect link") && !fallback.contains("127.0.0.1"));
        let missing_rev = format_oauth_reconnect_body(&super::OAuthReconnectRender {
            label: "Gmail", channel_id: "telegram", mode: Mode::Local, public_url: https_pub,
            secret, tenant_id: "default", provider_base: "gmail", cred_rev: None,
            enable_send: false, redirect_uri: https_cb, now,
        });
        assert!(missing_rev.contains("Yori Desk → Connections") && !missing_rev.contains("/connect/"));

        // 2, 3, 4) Unfurl safety, atomic single-use CAS, 5xx unburn retry, CSRF, non-escalation, rev/connected freshness
        let connect_hits = Arc::new(AtomicUsize::new(0));
        let connect_500 = Arc::new(AtomicBool::new(false));
        let send_flag = Arc::new(Mutex::new(false));
        let cur_rev = Arc::new(Mutex::new(7i64));
        let is_connected = Arc::new(AtomicBool::new(false));
        let auth_dest = Arc::new(Mutex::new(
            "https://accounts.google.com/o/oauth2/v2/auth?redirect_uri=https%3A%2F%2Fyori.example.com%2Fapi%2Fintegrations%2Fgmail%2Fcallback".to_string(),
        ));
        let recorded_connect_bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
        let (ch, c5, sf, cr, ic, ad, rcb) = (connect_hits.clone(), connect_500.clone(), send_flag.clone(), cur_rev.clone(), is_connected.clone(), auth_dest.clone(), recorded_connect_bodies.clone());
        let addr = crate::integration_tests::spawn_router(
            Router::new()
                .route("/api/integrations/{prov}", get(move |AxumPath(_): AxumPath<String>| {
                    let (sf, cr, ic) = (sf.clone(), cr.clone(), ic.clone());
                    async move {
                        let c = ic.load(Ordering::SeqCst);
                        Json(json!({
                            "configured": true,
                            "connected": c,
                            "needs_reconnect": !c,
                            "credential_revision": *cr.lock().unwrap(),
                            "send_enabled": *sf.lock().unwrap(),
                            "redirect_uri": https_cb,
                        }))
                    }
                }))
                .route("/api/integrations/{prov}/connect", post(move |Json(b): Json<Value>| {
                    let (ch, c5, rcb) = (ch.clone(), c5.clone(), rcb.clone());
                    async move {
                        ch.fetch_add(1, Ordering::SeqCst);
                        rcb.lock().unwrap().push(b);
                        if c5.load(Ordering::SeqCst) {
                            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "tmp"})));
                        }
                        (StatusCode::OK, Json(json!({"sign_in_attempt": "att_50"})))
                    }
                }))
                .route("/api/integrations/{prov}/sign-in", get(move || {
                    let ad = ad.clone();
                    async move {
                        let d = ad.lock().unwrap().clone();
                        (StatusCode::SEE_OTHER, [(axum::http::header::LOCATION, d)], "")
                    }
                })),
        ).await;
        let base = format!("http://{addr}");
        let (db, _) = crate::integration_tests::mem_tenant(&base, "UTC", 22, 8);
        let mut cfg = crate::config::Config::from_env();
        cfg.auth_secret = secret.into();
        cfg.public_url = https_pub.into();
        let st = test_state(db.clone(), Arc::new(cfg.clone()), Default::default(), "test", 8);

        // 2) Repeated GET/HEAD never burn or call /connect, and emit strict same-origin headers + provider CSP.
        for m in [Method::GET, Method::HEAD, Method::GET] {
            let resp = oauth_connect(State(st.clone()), Path(tok.clone()), m, HeaderMap::new()).await;
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(resp.headers().get("cache-control").and_then(|v| v.to_str().ok()), Some("no-store"));
            assert_eq!(resp.headers().get("referrer-policy").and_then(|v| v.to_str().ok()), Some("same-origin"));
            let csp = resp.headers().get("content-security-policy").and_then(|v| v.to_str().ok()).unwrap();
            assert!(csp.contains("form-action 'self' https://accounts.google.com"), "unexpected CSP: {csp}");
        }
        assert_eq!(connect_hits.load(Ordering::SeqCst), 0);

        // 3a) CSRF headers rejected with 403 (including Origin: null!).
        let mut null_origin = HeaderMap::new();
        null_origin.insert("origin", HeaderValue::from_static("null"));
        assert_eq!(oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, null_origin).await.status(), StatusCode::FORBIDDEN);
        let mut bad_origin = HeaderMap::new();
        bad_origin.insert("origin", HeaderValue::from_static("https://evil.example"));
        assert_eq!(oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, bad_origin).await.status(), StatusCode::FORBIDDEN);
        let mut cross_site = HeaderMap::new();
        cross_site.insert("sec-fetch-site", HeaderValue::from_static("cross-site"));
        assert_eq!(oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, cross_site).await.status(), StatusCode::FORBIDDEN);

        // 4) Escalated enable_send token rejected 409; changed revision or recovered status rejected 409.
        let esc_tok = auth::sign_oauth_reconnect_token(secret, "default", "gmail", 7, true, 900_000, now).unwrap();
        assert_eq!(oauth_connect(State(st.clone()), Path(esc_tok), Method::POST, HeaderMap::new()).await.status(), StatusCode::CONFLICT);
        *cur_rev.lock().unwrap() = 8;
        assert_eq!(oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, HeaderMap::new()).await.status(), StatusCode::CONFLICT);
        *cur_rev.lock().unwrap() = 7;
        is_connected.store(true, Ordering::SeqCst);
        assert_eq!(oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, HeaderMap::new()).await.status(), StatusCode::CONFLICT);
        is_connected.store(false, Ordering::SeqCst);
        assert_eq!(connect_hits.load(Ordering::SeqCst), 0);

        // 3b) Definitive Kageha 5xx unburns token so retry succeeds with real same-origin headers,
        // then concurrent replay AND whitespace-padded replay yield 410 (burned by nonce)!
        connect_500.store(true, Ordering::SeqCst);
        let mut same_origin = HeaderMap::new();
        same_origin.insert("origin", HeaderValue::from_static("https://yori.example.com"));
        same_origin.insert("sec-fetch-site", HeaderValue::from_static("same-origin"));
        assert_eq!(oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, same_origin.clone()).await.status(), StatusCode::BAD_GATEWAY);
        connect_500.store(false, Ordering::SeqCst);
        let (r1, r2) = tokio::join!(
            oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, same_origin.clone()),
            oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, same_origin.clone()),
        );
        let statuses = [r1.status(), r2.status()];
        assert!(statuses.contains(&StatusCode::SEE_OTHER) && statuses.contains(&StatusCode::GONE), "got {statuses:?}");
        assert_eq!(recorded_connect_bodies.lock().unwrap().last().unwrap()["enable_send"], false, "read-only Gmail must stay read-only");
        assert_eq!(oauth_connect(State(st.clone()), Path(tok.clone()), Method::POST, same_origin.clone()).await.status(), StatusCode::GONE);
        assert_eq!(oauth_connect(State(st.clone()), Path(format!("{tok} ")), Method::POST, same_origin).await.status(), StatusCode::GONE, "whitespace replay must hit nonce burn");

        // 3c) Invalid token 404 directs owner to Desk Connections & locks down form-action.
        let inv = oauth_connect(State(st.clone()), Path("bad-tok".into()), Method::GET, HeaderMap::new()).await;
        assert_eq!(inv.status(), StatusCode::NOT_FOUND);
        assert!(inv.headers().get("content-security-policy").unwrap().to_str().unwrap().contains("form-action 'none'"));

        // 3d) Definite Kageha 4xx unburns token so a later retry succeeds; connected && needs_reconnect is accepted.
        let tok4 = auth::sign_oauth_reconnect_token(secret, "default", "gmail", 7, false, 900_000, now).unwrap();
        let addr4 = crate::integration_tests::spawn_router(
            Router::new()
                .route("/api/integrations/{prov}", get(move || async move {
                    Json(json!({
                        "configured": true, "connected": true, "needs_reconnect": true,
                        "credential_revision": 7, "send_enabled": false, "redirect_uri": https_cb,
                    }))
                }))
                .route("/api/integrations/{prov}/connect", post(move || async move {
                    (StatusCode::BAD_REQUEST, Json(json!({"error": "try again"})))
                })),
        ).await;
        let (db4, _) = crate::integration_tests::mem_tenant(&format!("http://{addr4}"), "UTC", 22, 8);
        let st4 = test_state(db4.clone(), Arc::new(cfg.clone()), Default::default(), "test", 8);
        assert_eq!(oauth_connect(State(st4.clone()), Path(tok4.clone()), Method::POST, HeaderMap::new()).await.status(), StatusCode::BAD_GATEWAY);
        let burned4 = db::is_kv_burned(&db4.lock().unwrap(), "default", "oauth_connect_burn", &auth::verify_oauth_reconnect_token(secret, &tok4, now).unwrap().nonce, now).unwrap();
        assert!(!burned4, "definite Kageha 4xx must unburn token nonce");

        // 3e) Web Push and Desk render clean link-free bodies, and redact_oauth_connect_links matches ONLY signed tokens.
        for ch in ["web_push", "desk"] {
            let body = format_oauth_reconnect_body(&super::OAuthReconnectRender {
                label: "Gmail", channel_id: ch, mode: Mode::Local, public_url: https_pub,
                secret, tenant_id: "default", provider_base: "gmail", cred_rev: Some(7),
                enable_send: false, redirect_uri: https_cb, now,
            });
            assert_eq!(body, "Gmail needs to be reconnected. Open Yori Desk → Connections.");
        }
        let real_tok = auth::sign_oauth_reconnect_token(secret, "default", "gmail", 7, false, 900_000, now).unwrap();
        let redacted = super::redact_oauth_connect_links(&format!(
            "Alert\nReconnect:HTTPS://yori.example.com/connect/{real_tok}.\nSee https://docs.stripe.com/connect/accounts, then http://yori.example.com/connect/{real_tok},\nDone"
        ));
        assert!(redacted.contains("Reconnect:[reconnect link redacted]."), "uppercase scheme + trailing period must redact & keep period: {redacted}");
        assert!(redacted.contains("then [reconnect link redacted],"), "mixed scheme + trailing comma must redact & keep comma: {redacted}");
        assert!(!redacted.contains(&real_tok), "live signed token must be stripped everywhere: {redacted}");
        assert!(redacted.contains("https://docs.stripe.com/connect/accounts"), "ordinary docs URL must be preserved: {redacted}");

        // 3f) Real HTTP 8 KB body limit enforced on POST /connect/{token} (returns 413).
        let app_lim = crate::api::build_router(st.clone());
        let addr_lim = crate::integration_tests::spawn_router(app_lim).await;
        let res_413 = reqwest::Client::new()
            .post(format!("http://{addr_lim}/connect/{tok4}"))
            .body(vec![b'a'; 9 * 1024])
            .send()
            .await
            .unwrap();
        assert_eq!(res_413.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn desk_browser_watch_live_isolation_origin_guard_and_strict_return() {
        use axum::{extract::ws::WebSocketUpgrade, response::IntoResponse, routing::{get, post}, Json, Router};
        use futures_util::{SinkExt, StreamExt};
        use serde_json::{json, Value};
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message as TMsg};

        let watcher_saw_client_input = Arc::new(AtomicBool::new(false));
        let w_flag = watcher_saw_client_input.clone();
        let ctrl_seen_auto_take = Arc::new(AtomicBool::new(false));
        let ctrl_seen_resize = Arc::new(AtomicBool::new(false));
        let (ct_flag, cr_flag) = (ctrl_seen_auto_take.clone(), ctrl_seen_resize.clone());
        let return_ok = Arc::new(AtomicBool::new(false));
        let ret_flag = return_ok.clone();
        let action_hits = Arc::new(AtomicUsize::new(0));
        let act_hits = action_hits.clone();

        let mock_kageha = Router::new()
            .route("/api/sessions/sess_desk/browser", get(|| async {
                Json(json!({"connected": true, "bindingId": "b1", "tabs": [{"tabHandle": "t1", "title": "Example", "active": true}], "viewport": {"width": 1280, "height": 800}}))
            }))
            .route("/api/sessions/sess_desk/browser/lease", post(move |Json(body): Json<Value>| {
                let ret_flag = ret_flag.clone();
                async move {
                    match body["action"].as_str() {
                        Some("take") => Json(json!({"ok": true, "bindingId": "b1", "controlGeneration": 4})).into_response(),
                        Some("renew") => Json(json!({"ok": true, "controlGeneration": body["controlGeneration"]})).into_response(),
                        Some("return") if ret_flag.load(Ordering::SeqCst) => Json(json!({"ok": true, "returned": true, "controlGeneration": 5})).into_response(),
                        Some("return") => Json(json!({"ok": false, "error": "still busy"})).into_response(),
                        _ => axum::http::StatusCode::BAD_REQUEST.into_response(),
                    }
                }
            }))
            .route("/api/sessions/sess_desk/browser/action", post(move || {
                let act_hits = act_hits.clone();
                async move {
                    act_hits.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"ok": true}))
                }
            }))
            .route("/api/sessions/sess_desk/browser/live-ws", get(move |ws: WebSocketUpgrade| {
                let w_flag = w_flag.clone();
                async move {
                    ws.on_upgrade(move |mut sock| async move {
                        let _ = sock.send(axum::extract::ws::Message::Binary(vec![0xff, 0xd8, 0xff, 0xd9].into())).await;
                        while let Some(Ok(m)) = sock.next().await {
                            if matches!(m, axum::extract::ws::Message::Text(_) | axum::extract::ws::Message::Binary(_)) {
                                w_flag.store(true, Ordering::SeqCst);
                            }
                        }
                    })
                }
            }))
            .route("/api/sessions/sess_desk/browser/ws", get(move |ws: WebSocketUpgrade| {
                let (ct_flag, cr_flag) = (ct_flag.clone(), cr_flag.clone());
                async move {
                    ws.on_upgrade(move |mut sock| async move {
                        while let Some(Ok(axum::extract::ws::Message::Text(t))) = sock.next().await {
                            if let Ok(v) = serde_json::from_str::<Value>(t.as_str()) {
                                if v["autoTake"] == true { ct_flag.store(true, Ordering::SeqCst); }
                                if matches!(v["action"].as_str(), Some("resize" | "layout")) { cr_flag.store(true, Ordering::SeqCst); }
                                let _ = sock.send(axum::extract::ws::Message::Text(t)).await;
                            }
                        }
                    })
                }
            }));
        let k_addr = spawn_router(mock_kageha).await;
        let (db, _tenant) = mem_tenant(&format!("http://{k_addr}"), "UTC", 22, 8);
        let cfg = Config::from_env();
        let (thr_id, other_thr_id) = {
            let conn = db.lock().unwrap();
            let t = db::create_thread(&conn, "default", "desk", "owner", "sess_desk", "Watch me").unwrap();
            conn.execute("INSERT OR IGNORE INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, autonomy, created_at) VALUES ('other','other','http://127.0.0.1:1','x','UTC',0,0,'auto_review',1)", []).unwrap();
            let ot = db::create_thread(&conn, "other", "desk", "owner", "sess_other", "Other").unwrap();
            (t.id, ot.id)
        };
        let st = test_state(db.clone(), Arc::new(cfg), Default::default(), "desk-watch-boot", 8);
        let addr = spawn_router(api::build_router(st)).await;
        let unauth = TestHttp::new(addr);
        let owner = TestHttp::bearer(addr, "desk-watch-boot");

        assert_eq!(unauth.get(&format!("/api/desk/threads/{thr_id}/browser/state")).status().await, 401);
        assert_eq!(owner.get(&format!("/api/desk/threads/{other_thr_id}/browser/state")).status().await, 404);
        assert_eq!(
            owner.post(&format!("/api/desk/threads/{thr_id}/browser/take")).header("origin", "https://evil.example").json(&json!({})).status().await,
            403
        );
        assert_eq!(
            owner.post(&format!("/api/desk/threads/{thr_id}/browser/action")).json(&json!({"action": "click", "x": 1, "y": 1})).status().await,
            400
        );
        assert_eq!(
            owner.post(&format!("/api/desk/threads/{thr_id}/browser/action")).json(&json!({"action": "resize", "controlGeneration": 4})).status().await,
            400
        );
        assert_eq!(action_hits.load(Ordering::SeqCst), 0);

        // Read-only live-ws receives JPEG binary frame while dropping injected client Text/Binary frames.
        let mut live_req = format!("ws://{addr}/api/desk/threads/{thr_id}/browser/live-ws").into_client_request().unwrap();
        live_req.headers_mut().insert("Authorization", "Bearer desk-watch-boot".parse().unwrap());
        let (mut lws, _) = tokio_tungstenite::connect_async(live_req).await.unwrap();
        let frame = lws.next().await.unwrap().unwrap();
        assert!(matches!(frame, TMsg::Binary(b) if b.as_ref() == [0xff, 0xd8, 0xff, 0xd9]));
        lws.send(TMsg::Text(r#"{"action":"click","x":1,"y":1}"#.into())).await.unwrap();
        lws.send(TMsg::Text(r#"{"action":"resize","width":300,"height":300}"#.into())).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        let _ = lws.close(None).await;
        assert!(!watcher_saw_client_input.load(Ordering::SeqCst), "read-only live-ws MUST drop client input/layout frames");

        // Cross-origin WS upgrade rejected with 403.
        let mut bad_ws = format!("ws://{addr}/api/desk/threads/{thr_id}/browser/live-ws").into_client_request().unwrap();
        bad_ws.headers_mut().insert("Authorization", "Bearer desk-watch-boot".parse().unwrap());
        bad_ws.headers_mut().insert("Origin", "https://evil.example".parse().unwrap());
        assert!(matches!(tokio_tungstenite::connect_async(bad_ws).await, Err(WsErr::Http(r)) if r.status() == 403));

        // Control WS drops resize/layout (including unicode escapes) and rewrites autoTake=true -> false.
        let mut ctrl_req = format!("ws://{addr}/api/desk/threads/{thr_id}/browser/ws").into_client_request().unwrap();
        ctrl_req.headers_mut().insert("Authorization", "Bearer desk-watch-boot".parse().unwrap());
        let (mut cws, _) = tokio_tungstenite::connect_async(ctrl_req).await.unwrap();
        cws.send(TMsg::Text(r#"{"action":"resize","width":300,"height":300}"#.into())).await.unwrap();
        cws.send(TMsg::Text(r#"{"action":"\u0072esize","width":300,"height":300}"#.into())).await.unwrap();
        cws.send(TMsg::Text(r#"{"action":"click","auto\u0054ake":true,"controlGeneration":4,"x":5,"y":6}"#.into())).await.unwrap();
        let echo = match cws.next().await.unwrap().unwrap() { TMsg::Text(t) => t.to_string(), other => panic!("expected text, got {other:?}") };
        let echo_v: Value = serde_json::from_str(&echo).unwrap();
        assert_eq!((echo_v["action"].as_str(), echo_v["autoTake"].as_bool()), (Some("click"), Some(false)));
        assert!(matches!(super::filter_control_text(r#"{"action":"move","x":1,"y":2}"#), Some(std::borrow::Cow::Borrowed(_))), "clean fast path must borrow without allocating");
        assert!(!ctrl_seen_auto_take.load(Ordering::SeqCst));
        assert!(!ctrl_seen_resize.load(Ordering::SeqCst));
        let _ = cws.close(None).await;

        // take -> renew -> strict return (negative returns 502, positive returns 200).
        let take_r: Value = owner.post(&format!("/api/desk/threads/{thr_id}/browser/take")).json(&json!({"bindingId": "b1"})).json_response().await;
        assert_eq!(take_r["controlGeneration"], 4);
        assert_eq!(owner.post(&format!("/api/desk/threads/{thr_id}/browser/renew")).json(&json!({"controlGeneration": 4})).status().await, 200);
        assert_eq!(owner.post(&format!("/api/desk/threads/{thr_id}/browser/return")).json(&json!({"controlGeneration": 4})).status().await, 502);
        return_ok.store(true, Ordering::SeqCst);
        let ret_r: Value = owner.post(&format!("/api/desk/threads/{thr_id}/browser/return")).json(&json!({"controlGeneration": 4})).json_response().await;
        assert_eq!((ret_r["ok"].as_bool(), ret_r["returned"].as_bool()), (Some(true), Some(true)));
    }
}
