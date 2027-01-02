pub mod email;
pub mod linq;
pub mod mac_messages;
pub mod telegram;
pub mod twilio;
pub mod web_push;
pub mod whatsapp_qr;

use crate::config::Config;
use crate::db::{Db, OutboxRow};
use crate::outbound_gate;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

pub const MAX_RETRY_AFTER_MS: u64 = 900_000;
pub const MAX_CIRCUITS: usize = 1024;

#[derive(Debug)]
pub(crate) enum BoundedReadError {
    TooLarge,
    Transport(String),
}

/// Shared streaming HTTP body reader with a strict memory cap (never buffers unbounded `resp.bytes()`).
pub(crate) async fn read_bounded_body(mut resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>, BoundedReadError> {
    if resp.content_length().is_some_and(|n| n > max_bytes as u64) {
        return Err(BoundedReadError::TooLarge);
    }
    let mut buf = Vec::with_capacity(resp.content_length().unwrap_or(0).min(65_536) as usize);
    while let Some(chunk) = resp.chunk().await.map_err(|e| BoundedReadError::Transport(e.without_url().to_string()))? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(BoundedReadError::TooLarge);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// Normalizes inbound attachment filename + MIME metadata on `obj` and persists `bytes`
/// into durable tenant-scoped `media_blobs` with `policy::MEDIA_TTL_MS`.
pub(crate) fn normalize_inbound_media_meta(
    obj: &mut serde_json::Map<String, Value>,
    fallback_name: &str,
) -> (String, String) {
    let raw_name = obj.get("name").and_then(Value::as_str)
        .or_else(|| obj.get("filename").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_name);
    let clean: String = raw_name
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' '))
        .take(120)
        .collect();
    let filename = match clean.trim() {
        "" => fallback_name.to_string(),
        s => s.to_string(),
    };
    let reported_mime = obj.get("mime_type").and_then(Value::as_str)
        .or_else(|| obj.get("content_type").and_then(Value::as_str))
        .unwrap_or("application/octet-stream");
    let mime_type = crate::turn_runner::sanitize_mime_type(
        &crate::turn_runner::infer_mime_for_filename(&filename, reported_mime),
    );
    obj.insert("name".into(), serde_json::json!(filename));
    obj.insert("mime_type".into(), serde_json::json!(mime_type));
    (filename, mime_type)
}

pub(crate) fn persist_inbound_media_bytes(
    db: &Db,
    media_dir: &std::path::Path,
    dir_ready: &mut bool,
    tenant_id: &str,
    obj: &mut serde_json::Map<String, Value>,
    (filename, mime_type): (&str, &str),
    bytes: &[u8],
) -> Result<String, String> {
    if !*dir_ready {
        if let Err(e) = std::fs::create_dir_all(media_dir) {
            return Err(format!("{filename}: failed to create media directory ({e})"));
        }
        *dir_ready = true;
    }
    match crate::db::persist_media_blob(
        db, media_dir, tenant_id, filename, mime_type, bytes, crate::config::policy::MEDIA_TTL_MS, false,
    ) {
        Ok(staged) => {
            obj.insert("token".into(), serde_json::json!(staged.token));
            obj.insert("size_bytes".into(), serde_json::json!(staged.size_bytes));
            obj.insert("desk_url".into(), serde_json::json!(format!("/api/desk/files/{}", staged.token)));
            Ok(staged.token)
        }
        Err(e) => Err(format!("{filename}: failed to stage attachment ({e})")),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboundMessage {
    pub tenant_id: String,
    pub channel_id: String,
    pub peer_id: String,
    pub text: String,
    pub external_msg_id: Option<String>,
    pub reply_to_external_id: Option<String>,
    pub media: Vec<Value>,
    pub received_at: i64,
    #[serde(default)]
    pub provider_account: String,
    #[serde(default)]
    pub sender_id: Option<String>,
    #[serde(default = "default_private_kind")]
    pub conversation_kind: String,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
}

impl InboundMessage {
    pub(crate) fn new(tenant_id: &str, channel_id: &str, peer_id: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.to_string(), channel_id: channel_id.into(), peer_id: peer_id.into(), text: text.into(),
            external_msg_id: None, reply_to_external_id: None, media: Vec::new(), received_at: crate::db::now_ms(),
            provider_account: String::new(), sender_id: None, conversation_kind: default_private_kind(), reasoning_effort: None,
        }
    }
    pub(crate) fn with_ids(mut self, external_msg_id: Option<String>, reply_to_external_id: Option<String>, sender_id: Option<String>) -> Self {
        self.external_msg_id = external_msg_id; self.reply_to_external_id = reply_to_external_id; self.sender_id = sender_id; self
    }
    pub(crate) fn with_context(mut self, provider_account: impl Into<String>, media: Vec<Value>, is_group: bool) -> Self {
        self.provider_account = provider_account.into(); self.media = media;
        if is_group { self.conversation_kind = "group".into(); }
        self
    }
    pub(crate) fn mark_forwarded(mut self, forwarded: bool) -> Self {
        if forwarded && self.conversation_kind == "private" {
            self.conversation_kind = "owner_forwarded".into();
            tag_media_provenance(&mut self.media, "owner_forwarded");
        }
        self
    }
}

pub(crate) fn is_untrusted_kind(kind: &str) -> bool { matches!(kind, "owner_forwarded" | "unverified") }
pub(crate) fn tag_media_provenance(media: &mut [Value], kind: &str) {
    for item in media { if let Some(obj) = item.as_object_mut() { obj.insert("provenance".into(), serde_json::json!(kind)); } }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReactionAction { Approve, Deny, Remember }
impl ReactionAction {
    pub fn as_str(self) -> &'static str { match self { Self::Approve => "approve", Self::Deny => "deny", Self::Remember => "remember" } }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundReaction {
    pub tenant_id: String, pub channel_id: String, pub provider_account: String, pub peer_id: String,
    pub sender_id: Option<String>, pub target_external_msg_id: String, pub emoji: String, pub is_group: bool, pub received_at: i64,
}

/// Strictly classifies supported reaction emojis / tapback names into semantic micro-actions.
pub fn classify_reaction(raw: &str) -> Option<ReactionAction> {
    let trimmed = raw.trim();
    if trimmed.is_empty() { return None; }
    match trimmed.to_ascii_lowercase().as_str() {
        "like" | "thumbs_up" | "+1" => return Some(ReactionAction::Approve),
        "dislike" | "thumbs_down" | "-1" => return Some(ReactionAction::Deny),
        "love" | "heart" | "pin" | "pushpin" => return Some(ReactionAction::Remember),
        _ => {}
    }
    let base: String = trimmed.chars().filter(|&c| !matches!(c, '\u{1F3FB}'..='\u{1F3FF}' | '\u{FE0F}')).collect();
    match base.as_str() { "👍" => Some(ReactionAction::Approve), "👎" => Some(ReactionAction::Deny), "❤" | "📌" => Some(ReactionAction::Remember), _ => None }
}

/// Transport health observation independent of per-row replay safety (`DispatchOutcome`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportObservation {
    Neutral,
    Reachable,
    Failure,
    RateLimited { retry_after_ms: Option<u64> },
}

impl TransportObservation {
    /// Monotonically combines observations across multi-part sends so rate-limit hints and
    /// transport failures are never erased by an earlier reachable/neutral step.
    pub(crate) fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::RateLimited { retry_after_ms: a }, Self::RateLimited { retry_after_ms: b }) => {
                Self::RateLimited { retry_after_ms: a.max(b) }
            }
            (r @ Self::RateLimited { .. }, _) | (_, r @ Self::RateLimited { .. }) => r,
            (Self::Failure, _) | (_, Self::Failure) => Self::Failure,
            (Self::Reachable, _) | (_, Self::Reachable) => Self::Reachable,
            (Self::Neutral, Self::Neutral) => Self::Neutral,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ChannelSendError {
    Retryable { message: String, retry_after_ms: Option<u64>, status: Option<u16>, transport: TransportObservation },
    Uncertain { message: String, status: Option<u16>, transport: TransportObservation },
    Permanent { message: String, status: Option<u16>, transport: TransportObservation },
}

impl ChannelSendError {
    pub fn retryable(message: impl Into<String>) -> Self {
        Self::Retryable { message: message.into(), retry_after_ms: None, status: None, transport: TransportObservation::Failure }
    }
    pub fn retryable_local(message: impl Into<String>) -> Self {
        Self::Retryable { message: message.into(), retry_after_ms: None, status: None, transport: TransportObservation::Neutral }
    }
    pub fn retryable_after(message: impl Into<String>, status: Option<u16>, retry_after_ms: Option<u64>) -> Self {
        let clamped = retry_after_ms.map(|ms| ms.min(MAX_RETRY_AFTER_MS));
        Self::Retryable {
            message: message.into(),
            retry_after_ms: clamped,
            status,
            transport: TransportObservation::RateLimited { retry_after_ms: clamped },
        }
    }
    pub fn uncertain(message: impl Into<String>) -> Self {
        Self::Uncertain { message: message.into(), status: None, transport: TransportObservation::Failure }
    }
    pub fn uncertain_transport(message: impl Into<String>, status: Option<u16>, transport: TransportObservation) -> Self {
        Self::Uncertain { message: message.into(), status, transport }
    }
    pub fn permanent_local(message: impl Into<String>) -> Self {
        Self::Permanent { message: message.into(), status: None, transport: TransportObservation::Neutral }
    }
    pub fn permanent_remote(message: impl Into<String>, status: Option<u16>) -> Self {
        Self::Permanent { message: message.into(), status, transport: TransportObservation::Reachable }
    }
    pub fn into_message(self) -> String {
        match self { Self::Retryable { message, .. } | Self::Uncertain { message, .. } | Self::Permanent { message, .. } => message }
    }
    pub(crate) fn as_str(&self) -> &str {
        match self { Self::Retryable { message, .. } | Self::Uncertain { message, .. } | Self::Permanent { message, .. } => message }
    }
    pub fn status(&self) -> Option<u16> {
        match self { Self::Retryable { status, .. } | Self::Uncertain { status, .. } | Self::Permanent { status, .. } => *status }
    }
    pub fn transport(&self) -> TransportObservation {
        match self {
            Self::Retryable { transport, .. } | Self::Uncertain { transport, .. } | Self::Permanent { transport, .. } => *transport,
        }
    }
}

/// Parses an RFC 9110 §10.2.3 `Retry-After` header value (decimal delta-seconds OR HTTP-date:
/// IMF-fixdate, RFC 850, asctime) relative to `now_sys`, clamped to `[0, MAX_RETRY_AFTER_MS]`.
pub fn parse_retry_after_ms(raw: &str, now_sys: SystemTime) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() { return None; }
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let ms = match trimmed.parse::<u64>() {
            Ok(secs) => secs.saturating_mul(1_000),
            Err(_) => MAX_RETRY_AFTER_MS, // huge decimal overflow saturates to policy cap
        };
        return Some(ms.min(MAX_RETRY_AFTER_MS));
    }
    let target = httpdate::parse_http_date(trimmed).ok()?;
    let ms = target
        .duration_since(now_sys)
        .map(|d| d.as_millis().min(MAX_RETRY_AFTER_MS as u128) as u64)
        .unwrap_or(0);
    Some(ms)
}

pub(crate) fn extract_retry_after_header(headers: &reqwest::header::HeaderMap, now_sys: SystemTime) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| parse_retry_after_ms(s, now_sys))
}

fn default_private_kind() -> String { "private".into() }
pub(crate) fn pick_str<'a>(vals: &[&'a Value]) -> Option<&'a str> { vals.iter().find_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty())) }
pub(crate) fn media_str<'a>(item: &'a Value, key: &str) -> Option<&'a str> { item[key].as_str().filter(|s| !s.trim().is_empty()) }
pub(crate) fn media_url(item: &Value, allow_http: bool) -> Option<&str> { media_str(item, "url").filter(|u| u.starts_with("https://") || (allow_http && u.starts_with("http://"))) }
pub(crate) fn media_name<'a>(item: &'a Value, fallback: &'a str) -> &'a str { media_str(item, "name").unwrap_or(fallback) }
pub(crate) fn media_mime<'a>(item: &'a Value, fallback: &'a str) -> &'a str { media_str(item, "mime_type").unwrap_or(fallback) }

pub(crate) fn check_media_size(item: &mut Value, size: Option<i64>, max_bytes: i64, label: &str) -> bool {
    if size.is_some_and(|sz| sz > max_bytes) {
        item["download_error"] = serde_json::json!(format!("{label} exceeds the {} MB upload limit", max_bytes / (1024 * 1024)));
        return false;
    }
    true
}

pub(crate) async fn read_media_bytes(path: &str, err_prefix: &str) -> Result<Vec<u8>, String> {
    tokio::fs::read(path).await.map_err(|e| format!("{err_prefix} '{path}': {e}"))
}

pub(crate) fn poller_http_client(timeout_secs: u64, label: &str) -> reqwest::Client {
    reqwest::Client::builder().timeout(Duration::from_secs(timeout_secs)).build().expect(label)
}

pub(crate) fn shared_http_client() -> Option<&'static reqwest::Client> {
    static CLIENT: std::sync::OnceLock<Option<reqwest::Client>> = std::sync::OnceLock::new();
    CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .build()
                .map_err(|e| eprintln!("[yori] failed to initialize shared HTTP client: {e}"))
                .ok()
        })
        .as_ref()
}

/// Dedicated outbound HTTP client with redirects and implicit protocol retries disabled so
/// `err.is_connect()` strictly proves no HTTP request reached the remote endpoint.
pub(crate) fn outbound_http_client(timeout_secs: u64, label: &str) -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .expect(label)
}

pub(crate) async fn read_capped_text(mut resp: reqwest::Response, max_bytes: usize) -> String {
    let mut buf = Vec::with_capacity(max_bytes.min(4096));
    while let Ok(Some(chunk)) = resp.chunk().await {
        let take = chunk.len().min(max_bytes.saturating_sub(buf.len()));
        if take == 0 { break; }
        buf.extend_from_slice(&chunk[..take]);
        if buf.len() >= max_bytes { break; }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

/// Reads up to `max_bytes` from an HTTP response body, propagating mid-stream I/O errors so
/// truncated responses can never masquerade as clean bodies or safe retries.
pub(crate) async fn read_capped_text_checked(mut resp: reqwest::Response, max_bytes: usize) -> Result<String, String> {
    let mut buf = Vec::with_capacity(max_bytes.min(4096));
    while buf.len() < max_bytes {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let take = chunk.len().min(max_bytes.saturating_sub(buf.len()));
                buf.extend_from_slice(&chunk[..take]);
            }
            Ok(None) => break,
            Err(e) => return Err(format!("response body read error: {e}")),
        }
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

pub(crate) async fn send_json_checked(
    req: reqwest::RequestBuilder,
    err_label: &str,
    status_label: &str,
) -> Result<Value, ChannelSendError> {
    send_json_checked_with_body_hint(req, err_label, status_label, |_| None).await
}

pub(crate) fn rate_or_fail_obs(status: u16, retry_after_ms: Option<u64>) -> TransportObservation {
    if status == 429 || retry_after_ms.is_some() {
        TransportObservation::RateLimited { retry_after_ms }
    } else {
        TransportObservation::Failure
    }
}

pub(crate) async fn read_body_or_uncertain(
    res: reqwest::Response, max_bytes: usize, label: &str, status: u16, hdr_ra: Option<u64>,
) -> Result<String, ChannelSendError> {
    read_capped_text_checked(res, max_bytes).await.map_err(|e| {
        ChannelSendError::uncertain_transport(format!("{label} HTTP {status}: {e}"), Some(status), rate_or_fail_obs(status, hdr_ra))
    })
}

pub(crate) async fn send_json_checked_with_body_hint(
    req: reqwest::RequestBuilder,
    err_label: &str,
    status_label: &str,
    body_retry_after: impl FnOnce(&str) -> Option<u64>,
) -> Result<Value, ChannelSendError> {
    let res = req.send().await.map_err(|e| classify_reqwest_error(err_label, e))?;
    let status = res.status().as_u16();
    let hdr_ra = extract_retry_after_header(res.headers(), SystemTime::now());
    if !(200..300).contains(&status) {
        let txt = read_body_or_uncertain(res, 8192, status_label, status, hdr_ra).await?;
        let eff_ra = hdr_ra.max(body_retry_after(&txt)).map(|ms| ms.min(MAX_RETRY_AFTER_MS));
        return Err(classify_http_status_with_retry_after(status_label, status, &txt, eff_ra));
    }
    let body = read_body_or_uncertain(res, 65_536, status_label, status, None).await?;
    serde_json::from_str::<Value>(&body).map_err(|e| {
        ChannelSendError::uncertain_transport(
            format!("{status_label} HTTP {status}: invalid JSON response ({e})"),
            Some(status),
            TransportObservation::Failure,
        )
    })
}

pub(crate) fn get_cursor(db: &Db, channel: &str, account: &str) -> Result<Option<i64>, String> {
    let conn = db.lock().map_err(|_| "database lock poisoned".to_string())?;
    crate::db::get_channel_cursor(&conn, crate::db::DEFAULT_TENANT, channel, account).map_err(|e| e.to_string())
}

pub(crate) fn save_cursor(db: &Db, channel: &str, account: &str, cursor: i64) -> bool {
    db.lock().ok().is_some_and(|c| crate::db::set_channel_cursor(&c, crate::db::DEFAULT_TENANT, channel, account, cursor).is_ok())
}

pub(crate) const STAGING_LEASE_TTL_MS: i64 = 30_000;

fn cleanup_staged_tokens(db: &Db, tenant_id: &str, tokens: &[String]) {
    if tokens.is_empty() { return; }
    let paths: Vec<(String, String)> = match db.lock() {
        Ok(conn) => tokens.iter().filter_map(|tok| {
            conn.query_row(
                "SELECT path FROM media_blobs WHERE tenant_id=?1 AND token=?2",
                rusqlite::params![tenant_id, tok], |r| r.get::<_, String>(0),
            ).ok().map(|p| (tok.clone(), p))
        }).collect(),
        Err(_) => return,
    };
    let mut deleted = Vec::with_capacity(paths.len());
    for (tok, p) in paths {
        if std::fs::remove_file(&p).is_ok() || !std::path::Path::new(&p).exists() {
            deleted.push((tok, tenant_id.to_string()));
        }
    }
    if !deleted.is_empty() {
        if let Ok(conn) = db.lock() {
            crate::db::finalize_deleted_media_blobs(&conn, &deleted);
        }
    }
}

fn stage_inbound_begin(
    tx: &rusqlite::Connection, msg: &InboundMessage, event_id: Option<&str>,
    active_link_id: Option<&str>, stage_owner: &str, now: i64,
) -> Result<crate::db::IntakeOutcome, axum::http::StatusCode> {
    let intake_req = crate::db::InboundIntake::from_message(msg, event_id, None);
    let mut row = match crate::db::record_inbound_staging_intake(tx, &intake_req, stage_owner, STAGING_LEASE_TTL_MS, now)
        .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?
    {
        crate::db::StagingIntakeOutcome::Duplicate(existing) => return Ok(crate::db::IntakeOutcome::Duplicate(existing)),
        crate::db::StagingIntakeOutcome::StagingInProgress => return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE),
        crate::db::StagingIntakeOutcome::ClaimedStaging(r) => r,
    };
    crate::router::pin_intake_identity_tx(tx, &mut row, msg, active_link_id).map_err(|e| match e {
        crate::router::PinIntakeError::LinkChanged => axum::http::StatusCode::FORBIDDEN,
        crate::router::PinIntakeError::Storage(_) => axum::http::StatusCode::SERVICE_UNAVAILABLE,
    })?;
    Ok(crate::db::IntakeOutcome::Created(row))
}

fn stage_inbound_abort(
    db: &Db, tenant_id: &str, req_id: &str, lease_gen: i64, stage_owner: &str, staged_tokens: &[String],
) {
    cleanup_staged_tokens(db, tenant_id, staged_tokens);
    if let Ok(conn) = db.lock() {
        let _ = conn.execute(
            "UPDATE inbound_requests SET lease_owner=NULL, lease_expires_at=0, updated_at=?1
             WHERE id=?2 AND tenant_id=?3 AND admission_state='staging' AND lease_owner=?4 AND lease_generation=?5",
            rusqlite::params![crate::db::now_ms(), req_id, tenant_id, stage_owner, lease_gen],
        );
    }
}

fn stage_inbound_commit(
    db: &Db, tenant_id: &str, mut row: crate::db::InboundRequestRow, stage_owner: &str,
    media_json: &str, staged_tokens: &[String],
) -> Result<crate::db::InboundRequestRow, axum::http::StatusCode> {
    let commit_now = crate::db::now_ms();
    let res = db.lock().map_err(|_| ()).and_then(|conn| {
        let tx = conn.unchecked_transaction().map_err(|_| ())?;
        let updated = tx.execute(
            "UPDATE inbound_requests
             SET admission_state='received', media_json=?1, lease_owner=NULL, lease_expires_at=0, next_check_at=?2, updated_at=?2
             WHERE id=?3 AND tenant_id=?4 AND admission_state='staging' AND lease_owner=?5 AND lease_generation=?6",
            rusqlite::params![media_json, commit_now, row.id, tenant_id, stage_owner, row.lease_generation],
        ).map_err(|_| ())?;
        if updated != 1 { return Err(()); }
        crate::router::promote_to_inline_tx(&tx, &mut row).map_err(|_| ())?;
        tx.commit().map_err(|_| ())?;
        Ok(row)
    });
    match res {
        Ok(claimed) => Ok(claimed),
        Err(()) => {
            cleanup_staged_tokens(db, tenant_id, staged_tokens);
            Err(axum::http::StatusCode::SERVICE_UNAVAILABLE)
        }
    }
}

/// Unified fenced staging lifecycle shared by Email and WhatsApp QR inbound intake.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_staged_inbound<P, F>(
    db: &Db,
    msg: &mut InboundMessage,
    event_id: Option<&str>,
    stage_owner: &str,
    resolve_link: bool,
    tag_untrusted_media: bool,
    prepare_staging: P,
    stage_fn: F,
) -> Result<crate::db::IntakeOutcome, axum::http::StatusCode>
where
    P: FnOnce(bool, &mut Vec<Value>) -> Option<Vec<Value>>,
    F: FnOnce(&str, &mut Vec<Value>) -> Result<Vec<String>, (Vec<String>, String)>,
{
    run_staged_inbound_with_event_id(
        db, msg, stage_owner, resolve_link, tag_untrusted_media,
        |_, _, _| Ok(event_id.map(str::to_string)),
        prepare_staging, stage_fn,
    )
}

/// Variant of `run_staged_inbound` that computes/correlates `event_id` atomically INSIDE the
/// same SQLite write transaction as durable intake.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_staged_inbound_with_event_id<E, P, F>(
    db: &Db,
    msg: &mut InboundMessage,
    stage_owner: &str,
    resolve_link: bool,
    tag_untrusted_media: bool,
    resolve_event_id: E,
    prepare_staging: P,
    stage_fn: F,
) -> Result<crate::db::IntakeOutcome, axum::http::StatusCode>
where
    E: FnOnce(&rusqlite::Transaction<'_>, &InboundMessage, i64) -> Result<Option<String>, axum::http::StatusCode>,
    P: FnOnce(bool, &mut Vec<Value>) -> Option<Vec<Value>>,
    F: FnOnce(&str, &mut Vec<Value>) -> Result<Vec<String>, (Vec<String>, String)>,
{
    let mut raw_media = std::mem::take(&mut msg.media);
    let now = crate::db::now_ms();
    let stage_row = {
        let conn = db.lock().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
        let tx = conn.unchecked_transaction().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
        let mut verified = false;
        let mut active_link_id = None;
        if let Some(link) = crate::db::find_active_verified_link(&tx, &msg.channel_id, &msg.provider_account, &msg.peer_id, now)
            .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?
        {
            if resolve_link {
                msg.tenant_id = link.tenant_id;
            } else if link.tenant_id != msg.tenant_id {
                return Err(axum::http::StatusCode::FORBIDDEN);
            }
            verified = true;
            active_link_id = Some(link.id);
        }
        match crate::db::get_tenant(&tx, &msg.tenant_id) {
            Ok(Some(t)) if t.status == "active" => {}
            Ok(_) => return Err(axum::http::StatusCode::FORBIDDEN),
            Err(_) => return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE),
        }
        let resolved_eid = resolve_event_id(&tx, msg, now)?;
        let event_id = resolved_eid.as_deref();
        let Some(stub_media) = prepare_staging(verified, &mut raw_media) else {
            msg.media = raw_media;
            let mut out = crate::api::record_inbound_event(&tx, msg, event_id)?;
            if let crate::db::IntakeOutcome::Created(ref mut row) = out {
                crate::router::finalize_inbound_intake_tx(&tx, row, msg, active_link_id.as_deref())
                    .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
            }
            tx.commit().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
            return Ok(out);
        };
        msg.media = stub_media;
        let staged = stage_inbound_begin(&tx, msg, event_id, active_link_id.as_deref(), stage_owner, now)?;
        msg.media.clear();
        match staged {
            crate::db::IntakeOutcome::Duplicate(existing) => {
                tx.commit().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
                return Ok(crate::db::IntakeOutcome::Duplicate(existing));
            }
            crate::db::IntakeOutcome::Created(row) => {
                tx.commit().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
                row
            }
        }
    };
    let staged_tokens = match stage_fn(&msg.tenant_id, &mut raw_media) {
        Ok(toks) => toks,
        Err((partial, _)) => {
            stage_inbound_abort(db, &msg.tenant_id, &stage_row.id, stage_row.lease_generation, stage_owner, &partial);
            return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE);
        }
    };
    if tag_untrusted_media && is_untrusted_kind(&msg.conversation_kind) {
        tag_media_provenance(&mut raw_media, &msg.conversation_kind);
    }
    let media_json = serde_json::to_string(&raw_media).unwrap_or_else(|_| "[]".into());
    let req_row = stage_inbound_commit(db, &msg.tenant_id, stage_row, stage_owner, &media_json, &staged_tokens)?;
    msg.media = raw_media;
    Ok(crate::db::IntakeOutcome::Created(req_row))
}

pub(crate) fn intake_poller_msg(
    db: &Db, msg: &mut InboundMessage, resolve_link: bool, event_id: Option<&str>,
    cursor: Option<(&str, &str, &mut i64, i64)>, label: &str,
) -> Option<Option<crate::db::InboundRequestRow>> {
    let next_cursor = cursor.as_ref().map(|(ch, acct, cur, next)| (*ch, *acct, (**cur).max(*next)));
    let outcome = db.lock().ok().and_then(|conn| {
        let tx = conn.unchecked_transaction().ok()?;
        let link = crate::db::find_active_verified_link(&tx, &msg.channel_id, &msg.provider_account, &msg.peer_id, crate::db::now_ms()).ok()?;
        let active_link_id = link.map(|l| {
            if resolve_link { msg.tenant_id = l.tenant_id; }
            l.id
        });
        let mut out = crate::api::record_inbound_event(&tx, msg, event_id).ok()?;
        if let crate::db::IntakeOutcome::Created(ref mut row) = out {
            crate::router::finalize_inbound_intake_tx(&tx, row, msg, active_link_id.as_deref()).ok()?;
        }
        if let Some((ch, acct, next)) = next_cursor {
            crate::db::set_channel_cursor(&tx, crate::db::DEFAULT_TENANT, ch, acct, next).ok()?;
        }
        tx.commit().ok()?;
        Some(out)
    });
    let Some(outcome) = outcome else { eprintln!("{label} durable intake failed; halting cursor advance"); return None; };
    if let (Some((_, _, cur, _)), Some((_, _, next))) = (cursor, next_cursor) {
        *cur = next;
    }
    Some(match outcome { crate::db::IntakeOutcome::Created(row) => Some(row), _ => None })
}

pub(crate) fn spawn_poller_inbound(db: &Db, cfg: &Arc<Config>, queues: &Arc<crate::router::ChannelQueues>, req_row: crate::db::InboundRequestRow, msg: InboundMessage, label: &'static str) {
    let (db_c, cfg_c, q_c) = (db.clone(), cfg.clone(), queues.clone());
    tokio::spawn(async move {
        if let Err(e) = crate::router::handle_durable_inbound(db_c.clone(), cfg_c.clone(), q_c, req_row, msg.clone()).await {
            eprintln!("{label} inbound error: {e}");
            crate::api::enqueue_inbound_error(&db_c, &cfg_c, &msg, &e);
        }
    });
}

pub fn classify_reqwest_error(prefix: &str, err: reqwest::Error) -> ChannelSendError {
    let is_connect = err.is_connect();
    let msg = format!("{prefix}: {}", err.without_url());
    if is_connect {
        ChannelSendError::retryable(msg)
    } else {
        ChannelSendError::uncertain(msg)
    }
}

#[cfg(test)]
pub fn classify_http_status(prefix: &str, status: u16, body: &str) -> ChannelSendError {
    classify_http_status_with_retry_after(prefix, status, body, None)
}

pub fn classify_http_status_with_retry_after(
    prefix: &str,
    status: u16,
    body: &str,
    retry_after_ms: Option<u64>,
) -> ChannelSendError {
    let msg = format!("{prefix} HTTP {status}: {body}");
    let clamped = retry_after_ms.map(|ms| ms.min(MAX_RETRY_AFTER_MS));
    match status {
        429 => ChannelSendError::retryable_after(msg, Some(status), clamped),
        400..500 => ChannelSendError::permanent_remote(msg, Some(status)),
        _ => {
            // 5xx (including 503 with Retry-After) NEVER authorizes row replay; a Retry-After hint
            // informs the transport circuit breaker without duplicating a possibly-accepted send.
            let obs = if clamped.is_some() {
                TransportObservation::RateLimited { retry_after_ms: clamped }
            } else {
                TransportObservation::Failure
            };
            ChannelSendError::uncertain_transport(msg, Some(status), obs)
        }
    }
}

// ── Generation-Fenced 3-State RAII Transport Circuit Breaker ──

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CircuitKey {
    pub tenant_id: String,
    pub channel_id: String,
    pub provider_account: String,
}

impl CircuitKey {
    pub fn for_row(row: &OutboxRow) -> Self {
        Self {
            tenant_id: row.tenant_id.clone(),
            channel_id: row.channel_id.clone(),
            provider_account: row.provider_account.clone(),
        }
    }
}

#[derive(Debug, Clone)]
enum CircuitState {
    Closed { streak: u32, touched_at: Instant },
    Open { until: Instant, streak: u32 },
    HalfOpen { probe_gen: Option<u64>, streak: u32, opened_at: Instant },
}

#[derive(Debug, Clone)]
struct CircuitEntry {
    generation: u64,
    state: CircuitState,
}

struct BreakerInner {
    entries: HashMap<CircuitKey, CircuitEntry>,
    next_gen: u64,
    overflow_count: u64,
}

/// Bounded per-dispatcher transport circuit breaker keyed by `(tenant_id, channel_id, provider_account)`.
/// Uses monotonic generations to fence stale concurrent completions and RAII permits for single-probe
/// `HalfOpen` recovery so dropped/panicked tasks can never deadlock a channel.
pub struct ChannelCircuitBreaker {
    inner: Mutex<BreakerInner>,
}

pub struct CircuitPermit {
    breaker: Arc<ChannelCircuitBreaker>,
    key: CircuitKey,
    generation: u64,
    is_probe: bool,
    tracked: bool,
    completed: bool,
}

fn breaker_cooldown_ms(streak: u32, jitter_unit: f64) -> u64 {
    let exp = streak.saturating_sub(3).min(5);
    let upper = (10_000u64 << exp).min(300_000);
    let half = upper / 2;
    half + ((upper - half) as f64 * jitter_unit.clamp(0.0, 1.0)).round() as u64
}

fn runtime_jitter_unit(seed: u64) -> f64 {
    let mut x = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    ((x >> 11) as f64) / ((1u64 << 53) as f64)
}

impl ChannelCircuitBreaker {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(BreakerInner { entries: HashMap::new(), next_gen: 1, overflow_count: 0 }),
        })
    }

    #[cfg(test)]
    pub(crate) fn overflow_count(&self) -> u64 {
        self.inner.lock().map(|g| g.overflow_count).unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn entry_count(&self) -> usize {
        self.inner.lock().map(|g| g.entries.len()).unwrap_or(0)
    }

    /// Returns a JSON array of `[[tenant_id, channel_id, provider_account], ...]` for all circuits
    /// that must currently be skipped pre-claim (`Open { until > now }` or active `HalfOpen` probe),
    /// or `None` when zero circuits are blocked.
    pub fn blocked_keys_json(&self, now: Instant) -> Option<String> {
        let guard = self.inner.lock().ok()?;
        let blocked: Vec<[&str; 3]> = guard
            .entries
            .iter()
            .filter_map(|(k, e)| match e.state {
                CircuitState::Open { until, .. } if now < until => {
                    Some([k.tenant_id.as_str(), k.channel_id.as_str(), k.provider_account.as_str()])
                }
                CircuitState::HalfOpen { probe_gen: Some(_), .. } => {
                    Some([k.tenant_id.as_str(), k.channel_id.as_str(), k.provider_account.as_str()])
                }
                _ => None,
            })
            .collect();
        if blocked.is_empty() { None } else { serde_json::to_string(&blocked).ok() }
    }

    /// Atomically checks eligibility for `key` and returns a generation-fenced permit.
    /// Expired `Open` circuits admit exactly one `HalfOpen` probe; healthy absent keys take 0 map slots.
    pub fn try_admit(self: &Arc<Self>, key: CircuitKey, now: Instant) -> Option<CircuitPermit> {
        if key.channel_id == "desk" {
            return Some(CircuitPermit {
                breaker: Arc::clone(self),
                key,
                generation: 0,
                is_probe: false,
                tracked: false,
                completed: false,
            });
        }
        let mut guard = self.inner.lock().ok()?;
        let (generation, is_probe) = match guard.entries.get(&key).map(|e| (e.generation, e.state.clone())) {
            None => (0, false),
            Some((g, CircuitState::Closed { .. })) => (g, false),
            Some((_, CircuitState::Open { until, .. })) if now < until => return None,
            Some((_, CircuitState::HalfOpen { probe_gen: Some(_), .. })) => return None,
            Some((_, CircuitState::Open { streak, .. })) => {
                let g = guard.alloc_gen();
                guard.entries.insert(
                    key.clone(),
                    CircuitEntry { generation: g, state: CircuitState::HalfOpen { probe_gen: Some(g), streak, opened_at: now } },
                );
                (g, true)
            }
            Some((_, CircuitState::HalfOpen { probe_gen: None, streak, opened_at })) => {
                let g = guard.alloc_gen();
                guard.entries.insert(
                    key.clone(),
                    CircuitEntry { generation: g, state: CircuitState::HalfOpen { probe_gen: Some(g), streak, opened_at } },
                );
                (g, true)
            }
        };
        Some(CircuitPermit {
            breaker: Arc::clone(self),
            key,
            generation,
            is_probe,
            tracked: true,
            completed: false,
        })
    }

    fn record_observation(&self, key: &CircuitKey, permit_gen: u64, is_probe: bool, obs: TransportObservation, now: Instant, jitter_unit: f64) {
        let Ok(mut guard) = self.inner.lock() else { return };
        match obs {
            TransportObservation::Neutral => {
                if is_probe {
                    guard.release_probe_locked(key, permit_gen);
                }
            }
            TransportObservation::Reachable => {
                if let Some(entry) = guard.entries.get(key) {
                    // Only a matching generation may close or reset a circuit; stale concurrent
                    // successes from before an Open/HalfOpen transition are ignored.
                    if entry.generation == permit_gen {
                        guard.entries.remove(key);
                    }
                }
            }
            TransportObservation::RateLimited { .. } | TransportObservation::Failure => {
                let retry_cd = match obs {
                    TransportObservation::RateLimited { retry_after_ms: Some(ra) } if ra > 0 => {
                        Some(Duration::from_millis(ra.clamp(1_000, MAX_RETRY_AFTER_MS)))
                    }
                    _ => None,
                };
                let existing = guard.entries.get(key).cloned();
                if existing.is_none() && !guard.ensure_capacity(now) {
                    return;
                }
                let next_state = match (existing.as_ref().map(|e| &e.state), retry_cd) {
                    (Some(st), Some(cd)) => {
                        let (prev_streak, prev_until) = match *st {
                            CircuitState::Open { until, streak } => (streak, Some(until)),
                            CircuitState::Closed { streak, .. } | CircuitState::HalfOpen { streak, .. } => (streak, None),
                        };
                        let until = prev_until.map_or(now + cd, |u| u.max(now + cd));
                        Some(CircuitState::Open { until, streak: prev_streak.saturating_add(1) })
                    }
                    (None, Some(cd)) => Some(CircuitState::Open { until: now + cd, streak: 1 }),
                    (Some(&CircuitState::Closed { streak, .. }), None) => {
                        let s = streak.saturating_add(1);
                        Some(if s >= 3 {
                            CircuitState::Open { until: now + Duration::from_millis(breaker_cooldown_ms(s, jitter_unit)), streak: s }
                        } else {
                            CircuitState::Closed { streak: s, touched_at: now }
                        })
                    }
                    (Some(&CircuitState::Open { until, streak }), None) => {
                        let s = streak.saturating_add(1);
                        let cd = Duration::from_millis(breaker_cooldown_ms(s, jitter_unit));
                        Some(CircuitState::Open { until: until.max(now + cd), streak: s })
                    }
                    (Some(&CircuitState::HalfOpen { streak, .. }), None)
                        if existing.as_ref().is_some_and(|e| e.generation == permit_gen) || !is_probe =>
                    {
                        let s = streak.saturating_add(1).max(3);
                        Some(CircuitState::Open { until: now + Duration::from_millis(breaker_cooldown_ms(s, jitter_unit)), streak: s })
                    }
                    (Some(CircuitState::HalfOpen { .. }), None) => None,
                    (None, None) => Some(CircuitState::Closed { streak: 1, touched_at: now }),
                };
                if let Some(state) = next_state {
                    let g = guard.alloc_gen();
                    guard.entries.insert(key.clone(), CircuitEntry { generation: g, state });
                }
            }
        }
    }
}

impl BreakerInner {
    fn alloc_gen(&mut self) -> u64 {
        let g = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1).max(1);
        g
    }

    fn release_probe_locked(&mut self, key: &CircuitKey, permit_gen: u64) {
        if let Some(entry) = self.entries.get_mut(key) {
            if entry.generation == permit_gen {
                if let CircuitState::HalfOpen { probe_gen, .. } = &mut entry.state {
                    if *probe_gen == Some(permit_gen) {
                        *probe_gen = None;
                    }
                }
            }
        }
    }

    /// Ensures room for one new key without evicting protected unexpired `Open` or `HalfOpen` entries.
    fn ensure_capacity(&mut self, now: Instant) -> bool {
        if self.entries.len() < MAX_CIRCUITS {
            return true;
        }
        // Preferential eviction order: 1) idle Closed(0), 2) oldest Closed, 3) oldest expired Open.
        let victim = self
            .entries
            .iter()
            .filter_map(|(k, e)| match e.state {
                CircuitState::Closed { streak: 0, touched_at } => Some((0u8, touched_at, k.clone())),
                CircuitState::Closed { touched_at, .. } => Some((1u8, touched_at, k.clone())),
                CircuitState::Open { until, .. } if until <= now => Some((2u8, until, k.clone())),
                _ => None,
            })
            .min_by_key(|(rank, ts, _)| (*rank, *ts))
            .map(|(_, _, k)| k);
        if let Some(v) = victim {
            self.entries.remove(&v);
            true
        } else {
            self.overflow_count = self.overflow_count.saturating_add(1);
            false
        }
    }
}

impl CircuitPermit {
    pub fn finish(self, obs: TransportObservation, now: Instant) {
        let seed = (crate::db::now_ms() as u64) ^ self.generation.rotate_left(17);
        self.finish_with_jitter(obs, now, runtime_jitter_unit(seed));
    }

    pub fn finish_with_jitter(mut self, obs: TransportObservation, now: Instant, jitter_unit: f64) {
        self.completed = true;
        if self.tracked {
            self.breaker.record_observation(&self.key, self.generation, self.is_probe, obs, now, jitter_unit);
        }
    }
}

impl Drop for CircuitPermit {
    fn drop(&mut self) {
        if !self.completed && self.tracked && self.is_probe {
            if let Ok(mut guard) = self.breaker.inner.lock() {
                guard.release_probe_locked(&self.key, self.generation);
            }
        }
    }
}

pub enum DispatchOutcome { Accepted(Option<String>), Held(&'static str), Unconfirmed(String), Retryable(String), Permanent(String) }

fn result_to_observed(res: Result<Option<String>, ChannelSendError>) -> (DispatchOutcome, TransportObservation, Option<u64>) {
    match res {
        Ok(r) => (DispatchOutcome::Accepted(r), TransportObservation::Reachable, None),
        Err(ChannelSendError::Retryable { message, retry_after_ms, transport, .. }) => {
            (DispatchOutcome::Retryable(message), transport, retry_after_ms)
        }
        Err(ChannelSendError::Uncertain { message, transport, .. }) => {
            (DispatchOutcome::Unconfirmed(message), transport, None)
        }
        Err(ChannelSendError::Permanent { message, transport, .. }) => {
            (DispatchOutcome::Permanent(message), transport, None)
        }
    }
}

pub fn spawn_outbox_dispatcher(db: Db, cfg: Arc<Config>, events: Option<tokio::sync::broadcast::Sender<crate::api::DeskEvent>>) {
    tokio::spawn(async move {
        let http = outbound_http_client(45, "outbox http client");
        let breaker = ChannelCircuitBreaker::new();
        let local_mac_send = cfg.mac_messages_local || std::env::var("YORI_MAC_LOCAL_SEND").is_ok_and(|v| matches!(v.as_str(), "1" | "true"));
        if let Ok(conn) = db.lock() { let now = crate::db::now_ms(); let _ = outbound_gate::reconcile_orphaned_sending(&conn, now, now); }
        const MAX_SENDS: usize = 8;
        let mut sends = tokio::task::JoinSet::new();
        loop {
            if sends.len() < MAX_SENDS {
                for (row, permit) in outbound_gate::claim_validated_with_breaker(
                    &db, &cfg, MAX_SENDS - sends.len(), cfg.proactive_cap_per_hour, local_mac_send, None, Some(&breaker),
                ).await.unwrap_or_default() {
                    let (http, db, cfg, events) = (http.clone(), db.clone(), cfg.clone(), events.clone());
                    sends.spawn(async move {
                        let _ = dispatch_claimed_row_with_permit(&http, &db, &cfg, &row, permit).await;
                        if let Some(tx) = events { let _ = tx.send(crate::api::DeskEvent::simple(row.tenant_id, "update")); }
                    });
                }
            }
            tokio::select! {
                _ = sends.join_next(), if !sends.is_empty() => {}
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
    });
}

pub async fn dispatch_claimed_row(http: &reqwest::Client, db: &Db, cfg: &Config, row: &OutboxRow) -> DispatchOutcome {
    dispatch_claimed_row_with_permit(http, db, cfg, row, None).await
}

pub async fn dispatch_claimed_row_with_permit(
    http: &reqwest::Client,
    db: &Db,
    cfg: &Config,
    row: &OutboxRow,
    permit: Option<CircuitPermit>,
) -> DispatchOutcome {
    let (outcome, obs, retry_after_ms) = dispatch_one_observed(http, db, cfg, row).await;
    if let Some(p) = permit {
        // Record genuine transport observation regardless of local SQLite persistence outcome.
        p.finish(obs, Instant::now());
    }
    let Ok(conn) = db.lock() else { return DispatchOutcome::Unconfirmed("Database unavailable".into()) };
    let saved = match &outcome {
        DispatchOutcome::Accepted(receipt) => outbound_gate::mark_accepted(&conn, row, receipt.as_deref()),
        DispatchOutcome::Held(reason) => outbound_gate::hold_outbox_row_fenced(&conn, row, reason),
        DispatchOutcome::Unconfirmed(reason) => outbound_gate::mark_unconfirmed(&conn, row, reason).map(|()| true),
        DispatchOutcome::Retryable(reason) => outbound_gate::mark_retry_or_fail_fenced_after(&conn, row, row.attempts, reason, retry_after_ms),
        DispatchOutcome::Permanent(reason) => outbound_gate::mark_retry_or_fail_fenced_after(&conn, row, crate::config::policy::MAX_SEND_ATTEMPTS, reason, None),
    };
    match saved {
        Ok(true) => outcome,
        Ok(false) => DispatchOutcome::Unconfirmed("Stale delivery fence; outcome not persisted".into()),
        Err(e) => DispatchOutcome::Unconfirmed(format!("Could not persist delivery outcome: {e}")),
    }
}

fn db_or<T>(db: &Db, f: impl FnOnce(&rusqlite::Connection) -> T, fallback: impl FnOnce() -> T) -> T {
    db.lock().map(|c| f(&c)).unwrap_or_else(|_| fallback())
}

async fn dispatch_one_observed(
    http: &reqwest::Client,
    db: &Db,
    cfg: &Config,
    row: &OutboxRow,
) -> (DispatchOutcome, TransportObservation, Option<u64>) {
    // Revalidate exact destination link immediately before each external send (fail-closed).
    if !matches!(row.channel_id.as_str(), "desk" | "twilio_voice") && row.category != "verify_reply" {
        let Ok(conn) = db.lock() else {
            return (DispatchOutcome::Retryable("db_unavailable_during_auth_check".into()), TransportObservation::Neutral, None);
        };
        match outbound_gate::is_destination_authorized(&conn, row, crate::db::now_ms()) {
            Ok(true) => {}
            Ok(false) => return (DispatchOutcome::Held("link_revoked_or_expired"), TransportObservation::Neutral, None),
            Err(_) => return (DispatchOutcome::Retryable("link_verification_query_failed".into()), TransportObservation::Neutral, None),
        }
    }
    let media: Vec<Value> = serde_json::from_str(&row.media_json).unwrap_or_default();
    match row.channel_id.as_str() {
        "telegram" => {
            let c = db_or(db, |c| crate::db::resolve_telegram_config(c, &row.tenant_id, &cfg.telegram).0, || cfg.telegram.clone());
            if row.tenant_id != crate::db::DEFAULT_TENANT && !row.provider_account.is_empty() {
                let resolved_acc = c.bot_token.as_deref().and_then(|t| t.split(':').next()).unwrap_or("bot");
                if row.provider_account != resolved_acc {
                    return (DispatchOutcome::Held("telegram_bot_account_mismatch"), TransportObservation::Neutral, None);
                }
            }
            let markup = telegram::approval_markup(&cfg.auth_secret, row);
            result_to_observed(telegram::send(http, &c, &row.peer_id, &row.body, &media, markup).await)
        }
        "linq" => {
            let (c, tenant_own_token) = db_or(
                db,
                |c| (crate::db::resolve_linq_config(c, &row.tenant_id, &cfg.linq).0, crate::db::tenant_has_own_linq_token(c, &row.tenant_id)),
                || (cfg.linq.clone(), false),
            );
            if row.tenant_id != crate::db::DEFAULT_TENANT && !row.provider_account.is_empty() {
                let own_tag = format!("own:{}", row.tenant_id);
                let ok = if tenant_own_token {
                    row.provider_account == own_tag
                } else {
                    c.from_number.as_deref().map(str::trim).is_some_and(|n| !n.is_empty() && row.provider_account == n)
                };
                if !ok {
                    return (DispatchOutcome::Held("linq_account_mismatch"), TransportObservation::Neutral, None);
                }
            }
            result_to_observed(linq::send(http, &c, &row.peer_id, &row.body, &media).await)
        }
        "twilio_sms" => result_to_observed(twilio::send(http, &cfg.twilio, false, &row.peer_id, &row.body, &media).await),
        "twilio_whatsapp" => result_to_observed(twilio::send(http, &cfg.twilio, true, &row.peer_id, &row.body, &media).await),
        "twilio_voice" => (reroute_voice_outbox(db, cfg, row), TransportObservation::Neutral, None),
        "whatsapp_qr" => {
            let c = db_or(db, |c| crate::db::resolve_whatsapp_qr_config(c, &row.tenant_id, &cfg.whatsapp_qr).0, || cfg.whatsapp_qr.clone());
            result_to_observed(whatsapp_qr::send(http, &c, &row.peer_id, &row.body, &media).await)
        }
        "email" => {
            let (ecfg, subj, reply_to) = {
                let Ok(conn) = db.lock() else {
                    return (DispatchOutcome::Retryable("Database unavailable".into()), TransportObservation::Neutral, None);
                };
                let Ok(thread) = row.thread_id.as_deref().map(|t| crate::db::get_thread(&conn, t)).transpose() else {
                    return (DispatchOutcome::Retryable("Email topic lookup failed".into()), TransportObservation::Neutral, None);
                };
                let Ok(reply_to) = crate::db::email_reply_id(&conn, row) else {
                    return (DispatchOutcome::Retryable("Email threading lookup failed".into()), TransportObservation::Neutral, None);
                };
                let subject = thread.flatten().map_or_else(|| "Yori".into(), |t| t.title);
                (crate::db::resolve_email_config(&conn, &row.tenant_id), subject, reply_to)
            };
            result_to_observed(email::send(http, &ecfg, &row.peer_id, &subj, reply_to.as_deref(), &row.body, &media).await)
        }
        "mac_imessage" => match mac_messages::send_local_applescript(&row.peer_id, &row.body, &media).await {
            Ok(()) => (DispatchOutcome::Accepted(None), TransportObservation::Reachable, None),
            Err(e) if e.message.contains("-1743") || e.message.contains("Automation") => {
                (DispatchOutcome::Permanent(e.message), TransportObservation::Neutral, None)
            }
            Err(e) => (DispatchOutcome::Unconfirmed(e.message), TransportObservation::Failure, None),
        },
        "web_push" => result_to_observed(web_push::dispatch_outbox_row(db, cfg, row).await),
        "desk" => (DispatchOutcome::Accepted(None), TransportObservation::Neutral, None),
        other => (DispatchOutcome::Permanent(format!("Unsupported channel adapter: {other}")), TransportObservation::Neutral, None),
    }
}

fn reroute_voice_outbox(db: &Db, cfg: &Config, row: &OutboxRow) -> DispatchOutcome {
    const HOLD: &str = "voice_outbox_requires_verified_messaging_or_carrier_receipt";
    let now = crate::db::now_ms();
    let Ok(conn) = db.lock() else { return DispatchOutcome::Held(HOLD); };
    let Ok(Some(tenant)) = crate::db::get_tenant(&conn, &row.tenant_id) else { return DispatchOutcome::Held(HOLD); };
    let Ok(dest) = crate::proactive::resolve_proactive_destination(&conn, &tenant, None, now)
        else { return DispatchOutcome::Held(HOLD) };
    if !matches!(&dest, crate::proactive::ProactiveDest::Verified { channel_id, .. } if channel_id != "twilio_voice") {
        return DispatchOutcome::Held(HOLD);
    }
    let Ok(category) = outbound_gate::MessageCategory::from_db(&row.category) else { return DispatchOutcome::Held(HOLD) };
    let media: Vec<Value> = serde_json::from_str(&row.media_json).unwrap_or_default();
    let item = crate::proactive::ProactiveItem {
        thread_id_override: row.thread_id.as_deref(),
        category,
        dedupe_key: &format!("voice-fallback:{}:{}", tenant.id, row.id),
        body: &row.body,
        media: &media,
        source_due_at: row.source_due_at.unwrap_or(row.created_at),
        meta: outbound_gate::DeliveryMeta {
            result_ref: Some(row.result_ref.as_deref().unwrap_or(&row.id)), notification_created_at: row.notification_created_at,
            responsibility_id: row.responsibility_id.as_deref(), responsibility_revision: row.responsibility_revision,
            expires_at: row.expires_at, ..Default::default()
        },
    };
    if let Err(e) = crate::proactive::enqueue_for_dest(&conn, cfg, &tenant, &dest, now, item) {
        return DispatchOutcome::Retryable(e.to_string());
    }
    DispatchOutcome::Held("rerouted_to_verified_messaging_destination")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integration_tests::spawn_router;
    use axum::{http::StatusCode, routing::post, Json, Router};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn retry_after_parser_and_circuit_breaker_invariants() {
        let base_sys = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        assert_eq!(parse_retry_after_ms("45", base_sys), Some(45_000));
        assert_eq!(parse_retry_after_ms("0", base_sys), Some(0));
        assert_eq!(parse_retry_after_ms("99999999999999999999999999", base_sys), Some(MAX_RETRY_AFTER_MS));
        assert_eq!(parse_retry_after_ms("", base_sys), None);
        assert_eq!(parse_retry_after_ms("-5", base_sys), None);
        assert_eq!(parse_retry_after_ms("bogus", base_sys), None);
        let fut_http = httpdate::fmt_http_date(base_sys + Duration::from_secs(75));
        assert_eq!(parse_retry_after_ms(&fut_http, base_sys), Some(75_000));
        let past_http = httpdate::fmt_http_date(base_sys - Duration::from_secs(10));
        assert_eq!(parse_retry_after_ms(&past_http, base_sys), Some(0));

        // 503 with Retry-After -> Uncertain (never replay!) + RateLimited transport observation.
        let err503 = classify_http_status_with_retry_after("Linq", 503, "down", Some(30_000));
        assert!(matches!(err503, ChannelSendError::Uncertain { transport: TransportObservation::RateLimited { retry_after_ms: Some(30_000) }, .. }));

        // 8 concurrent completions: late Reachable from stale generation MUST NOT close newer Open cooldown;
        // overlapping RateLimited only extends max(existing, observed).
        let b = ChannelCircuitBreaker::new();
        let t0 = Instant::now();
        let k_tg = CircuitKey { tenant_id: "t1".into(), channel_id: "telegram".into(), provider_account: "bot1".into() };
        let k_t2 = CircuitKey { tenant_id: "t2".into(), channel_id: "telegram".into(), provider_account: "bot1".into() };
        let mut permits: Vec<_> = (0..8).map(|_| b.try_admit(k_tg.clone(), t0).unwrap()).collect();
        permits.remove(0).finish_with_jitter(TransportObservation::RateLimited { retry_after_ms: Some(120_000) }, t0, 0.5);
        assert!(b.try_admit(k_tg.clone(), t0 + Duration::from_secs(2)).is_none(), "circuit must be Open");
        // Overlapping shorter 429 must NOT shorten 120s deadline; stale Reachable must NOT close it!
        permits.remove(0).finish_with_jitter(TransportObservation::RateLimited { retry_after_ms: Some(10_000) }, t0 + Duration::from_secs(1), 0.5);
        for p in permits {
            p.finish_with_jitter(TransportObservation::Reachable, t0 + Duration::from_secs(2), 0.5);
        }
        assert!(b.try_admit(k_tg.clone(), t0 + Duration::from_secs(60)).is_none(), "stale Reachable/shorter 429 must not prematurely reopen");
        // Identical account on tenant t2 stays completely unaffected!
        assert!(b.try_admit(k_t2, t0 + Duration::from_secs(2)).is_some(), "tenant isolation violated");

        // HalfOpen single-probe + Drop/Neutral recovery without extending Open.
        let t_exp = t0 + Duration::from_secs(121);
        let probe1 = b.try_admit(k_tg.clone(), t_exp).expect("expired Open admits 1 probe");
        assert!(b.try_admit(k_tg.clone(), t_exp).is_none(), "concurrent second probe must be rejected");
        drop(probe1); // simulates panic / rollback / cancelled task
        let probe2 = b.try_admit(k_tg.clone(), t_exp).expect("dropped probe must immediately free HalfOpen slot");
        probe2.finish_with_jitter(TransportObservation::Neutral, t_exp, 0.5); // e.g. Held local auth
        let probe3 = b.try_admit(k_tg.clone(), t_exp).expect("Neutral probe must release without re-opening");
        probe3.finish_with_jitter(TransportObservation::Reachable, t_exp, 0.5);
        assert!(b.blocked_keys_json(t_exp).is_none(), "successful probe must close circuit");

        // 1,024 protected entries -> bounded memory + defined overflow without evicting protected circuits.
        let b_cap = ChannelCircuitBreaker::new();
        for i in 0..MAX_CIRCUITS {
            let k = CircuitKey { tenant_id: format!("t_{i}"), channel_id: "telegram".into(), provider_account: "b".into() };
            let p = b_cap.try_admit(k, t0).unwrap();
            p.finish_with_jitter(TransportObservation::RateLimited { retry_after_ms: Some(60_000) }, t0, 0.5);
        }
        assert_eq!(b_cap.entry_count(), MAX_CIRCUITS);
        let k_extra = CircuitKey { tenant_id: "overflow".into(), channel_id: "telegram".into(), provider_account: "b".into() };
        let p_extra = b_cap.try_admit(k_extra, t0).unwrap();
        p_extra.finish_with_jitter(TransportObservation::RateLimited { retry_after_ms: Some(60_000) }, t0, 0.5);
        assert_eq!(b_cap.entry_count(), MAX_CIRCUITS);
        assert_eq!(b_cap.overflow_count(), 1);
    }

    #[tokio::test]
    async fn http_delivery_honesty_truncated_200_max_retry_after_and_monotonic_fallbacks() {
        let http = outbound_http_client(10, "outbox-retry-test");
        let linq_calls = Arc::new(AtomicUsize::new(0));
        let lc = linq_calls.clone();
        let tg_calls = Arc::new(AtomicUsize::new(0));
        let tc = tg_calls.clone();

        let app = Router::new()
            // 1. HTTP 200 with truncated/invalid JSON -> MUST be Uncertain, NEVER Accepted(None).
            .route("/trunc/emails", post(|| async { (StatusCode::OK, r#"{"id":"re_12"#) }))
            // 2. Telegram 429 with both Retry-After header (20s) and JSON parameters.retry_after (45s) -> max wins (45_000).
            .route("/tg429/sendMessage", post(|| async {
                ([("retry-after", "20")], (StatusCode::TOO_MANY_REQUESTS, Json(json!({"ok": false, "parameters": {"retry_after": 45}}))))
            }))
            // 3. Telegram text succeeds, trailing photo hits 429 (Retry-After: 35) -> Uncertain row + RateLimited(35s) observation!
            .route("/tgpart/sendMessage", post(|| async { Json(json!({"ok": true, "result": {"message_id": 10}})) }))
            .route("/tgpart/sendPhoto", post(move || {
                let tc = tc.clone();
                async move {
                    tc.fetch_add(1, Ordering::SeqCst);
                    ([("retry-after", "35")], (StatusCode::TOO_MANY_REQUESTS, Json(json!({"ok": false, "parameters": {"retry_after": 12}}))))
                }
            }))
            // 4. Linq bundle 400 -> media A returns 502 (Uncertain) -> MUST stop immediately (no retryable downgrade!).
            .route("/linq/chats/chat_1/messages", post(move || {
                let lc = lc.clone();
                async move {
                    match lc.fetch_add(1, Ordering::SeqCst) {
                        0 => (StatusCode::BAD_REQUEST, Json(json!({"error": "media rejected"}))),
                        1 => (StatusCode::BAD_GATEWAY, Json(json!({"error": "upstream timeout"}))),
                        _ => (StatusCode::TOO_MANY_REQUESTS, Json(json!({"error": "rate limited"}))),
                    }
                }
            }))
            // 5. WhatsApp partial 429 -> Uncertain (never retry!) + RateLimited observation.
            .route("/wa/send", post(|| async {
                ([("retry-after", "25")], (StatusCode::TOO_MANY_REQUESTS, Json(json!({"partial": true, "error": "media rate limited"}))))
            }));
        let addr = spawn_router(app).await;

        let ecfg = email::EmailConfig { enabled: true, provider: "resend".into(), api_key: Some("k".into()), api_base: Some(format!("http://{addr}/trunc")), agent_email: "a@yori.test".into(), ..Default::default() };
        assert!(matches!(email::send(&http, &ecfg, "u@test", "S", None, "Hi", &[]).await, Err(ChannelSendError::Uncertain { .. })));

        let err_tg = send_json_checked_with_body_hint(
            http.post(format!("http://{addr}/tg429/sendMessage")).json(&json!({})),
            "Telegram sendMessage", "Telegram sendMessage",
            |b| serde_json::from_str::<Value>(b).ok()?.get("parameters")?.get("retry_after")?.as_u64().map(|s| s.saturating_mul(1_000).min(MAX_RETRY_AFTER_MS)),
        ).await.unwrap_err();
        assert!(matches!(err_tg, ChannelSendError::Retryable { retry_after_ms: Some(45_000), .. }), "got {err_tg:?}");

        let tg_part = telegram::send_to_base_for_test(&http, &format!("http://{addr}/tgpart"), "42", "Hi", &[json!({"url": "https://cdn.example/a.png", "mime_type": "image/png"})]).await;
        assert!(matches!(tg_part, Err(ChannelSendError::Uncertain { transport: TransportObservation::RateLimited { retry_after_ms: Some(35_000) }, .. })), "got {tg_part:?}");
        assert_eq!(tg_calls.load(Ordering::SeqCst), 1);

        let lcfg = crate::config::LinqConfig { api_base: format!("http://{addr}/linq"), api_token: Some("tok".into()), webhook_secret: None, from_number: None, allowed_senders: vec![] };
        let lmedia = vec![json!({"name": "a.png", "url": format!("http://{addr}/a.png")}), json!({"name": "b.png", "url": format!("http://{addr}/b.png")})];
        let lres = linq::send(&http, &lcfg, "chat_1", "", &lmedia).await;
        assert!(matches!(lres, Err(ChannelSendError::Uncertain { .. })), "Linq uncertain part must never downgrade: {lres:?}");
        assert_eq!(linq_calls.load(Ordering::SeqCst), 2, "must stop fallback immediately on Uncertain without calling part B");

        let wcfg = crate::config::WhatsappQrConfig { enabled: true, sidecar_url: format!("http://{addr}/wa"), shared_secret: None };
        let wres = whatsapp_qr::send(&http, &wcfg, "1555@s.whatsapp.net", "hi", &[]).await;
        assert!(matches!(wres, Err(ChannelSendError::Uncertain { transport: TransportObservation::RateLimited { retry_after_ms: Some(25_000) }, .. })), "got {wres:?}");
    }
}
