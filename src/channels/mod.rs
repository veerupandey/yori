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
use std::sync::Arc;
use std::time::Duration;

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
    pub(crate) fn new(
        tenant_id: &str,
        channel_id: &str,
        peer_id: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.to_string(),
            channel_id: channel_id.into(),
            peer_id: peer_id.into(),
            text: text.into(),
            external_msg_id: None,
            reply_to_external_id: None,
            media: Vec::new(),
            received_at: crate::db::now_ms(),
            provider_account: String::new(),
            sender_id: None,
            conversation_kind: default_private_kind(),
            reasoning_effort: None,
        }
    }

    pub(crate) fn with_ids(
        mut self,
        external_msg_id: Option<String>,
        reply_to_external_id: Option<String>,
        sender_id: Option<String>,
    ) -> Self {
        self.external_msg_id = external_msg_id;
        self.reply_to_external_id = reply_to_external_id;
        self.sender_id = sender_id;
        self
    }

    pub(crate) fn with_context(
        mut self,
        provider_account: impl Into<String>,
        media: Vec<Value>,
        is_group: bool,
    ) -> Self {
        self.provider_account = provider_account.into();
        self.media = media;
        if is_group {
            self.conversation_kind = "group".into();
        }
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

pub(crate) fn is_untrusted_kind(kind: &str) -> bool {
    matches!(kind, "owner_forwarded" | "unverified")
}

pub(crate) fn tag_media_provenance(media: &mut [Value], kind: &str) {
    for item in media {
        if let Some(obj) = item.as_object_mut() {
            obj.insert("provenance".into(), serde_json::json!(kind));
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReactionAction {
    Approve,
    Deny,
    Remember,
}

impl ReactionAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Approve => "approve",
            Self::Deny => "deny",
            Self::Remember => "remember",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundReaction {
    pub tenant_id: String,
    pub channel_id: String,
    pub provider_account: String,
    pub peer_id: String,
    pub sender_id: Option<String>,
    pub target_external_msg_id: String,
    pub emoji: String,
    pub is_group: bool,
    pub received_at: i64,
}

/// Strictly classifies supported reaction emojis / tapback names into semantic micro-actions.
pub fn classify_reaction(raw: &str) -> Option<ReactionAction> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "like" | "thumbs_up" | "+1" => return Some(ReactionAction::Approve),
        "dislike" | "thumbs_down" | "-1" => return Some(ReactionAction::Deny),
        "love" | "heart" | "pin" | "pushpin" => return Some(ReactionAction::Remember),
        _ => {}
    }
    // Strip skin-tone modifiers (U+1F3FB..=U+1F3FF) and variation selector U+FE0F.
    let base: String = trimmed
        .chars()
        .filter(|&c| !matches!(c, '\u{1F3FB}'..='\u{1F3FF}' | '\u{FE0F}'))
        .collect();
    match base.as_str() {
        "👍" => Some(ReactionAction::Approve),
        "👎" => Some(ReactionAction::Deny),
        "❤" | "📌" => Some(ReactionAction::Remember),
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub enum ChannelSendError {
    /// Proven non-acceptance before send or explicit rate-limit (429): safe to retry with backoff.
    Retryable(String),
    /// Request may already have been accepted (e.g., timeout after send, 5xx gateway error):
    /// mark `unconfirmed` and NEVER blindly send a duplicate.
    Uncertain(String),
    /// Proven permanent rejection (config missing, 4xx bad request/auth): fail without retrying.
    Permanent(String),
}

impl ChannelSendError {
    pub fn into_message(self) -> String {
        match self {
            Self::Retryable(m) | Self::Uncertain(m) | Self::Permanent(m) => m,
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::Retryable(m) | Self::Uncertain(m) | Self::Permanent(m) => m,
        }
    }
}

fn default_private_kind() -> String {
    "private".into()
}

pub(crate) fn pick_str<'a>(vals: &[&'a Value]) -> Option<&'a str> {
    vals.iter().find_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
}

pub(crate) fn media_str<'a>(item: &'a Value, key: &str) -> Option<&'a str> {
    item[key].as_str().filter(|s| !s.trim().is_empty())
}

pub(crate) fn media_url(item: &Value, allow_http: bool) -> Option<&str> {
    media_str(item, "url").filter(|u| u.starts_with("https://") || (allow_http && u.starts_with("http://")))
}

pub(crate) fn media_name<'a>(item: &'a Value, fallback: &'a str) -> &'a str {
    media_str(item, "name").unwrap_or(fallback)
}

pub(crate) fn media_mime<'a>(item: &'a Value, fallback: &'a str) -> &'a str {
    media_str(item, "mime_type").unwrap_or(fallback)
}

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

pub(crate) async fn send_json_checked(
    req: reqwest::RequestBuilder,
    err_label: &str,
    status_label: &str,
) -> Result<Value, ChannelSendError> {
    let res = req.send().await.map_err(|e| classify_reqwest_error(err_label, e))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let txt = read_capped_text(res, 8192).await;
        return Err(classify_http_status(status_label, code, &txt));
    }
    Ok(res.json::<Value>().await.unwrap_or(Value::Null))
}

pub(crate) fn get_cursor(db: &Db, channel: &str, account: &str) -> Option<i64> {
    db.lock().ok().and_then(|c| crate::db::get_channel_cursor(&c, crate::db::DEFAULT_TENANT, channel, account).ok().flatten())
}

pub(crate) fn save_cursor(db: &Db, channel: &str, account: &str, cursor: i64) -> bool {
    db.lock().ok().is_some_and(|c| crate::db::set_channel_cursor(&c, crate::db::DEFAULT_TENANT, channel, account, cursor).is_ok())
}

pub(crate) fn intake_poller_msg(
    db: &Db,
    msg: &mut InboundMessage,
    resolve_link: bool,
    event_id: Option<&str>,
    cursor: Option<(&str, &str, &mut i64, i64)>,
    label: &str,
) -> Option<Option<crate::db::InboundRequestRow>> {
    let outcome = db.lock().ok().and_then(|conn| {
        if resolve_link {
            if let Ok(Some(link)) = crate::db::find_active_verified_link(
                &conn, &msg.channel_id, &msg.provider_account, &msg.peer_id, crate::db::now_ms(),
            ) {
                msg.tenant_id = link.tenant_id;
            }
        }
        crate::api::record_inbound_event(&conn, msg, event_id).ok()
    });
    let Some(outcome) = outcome else {
        eprintln!("{label} durable intake failed; halting cursor advance");
        return None;
    };
    if let Some((ch, acct, cur, next)) = cursor {
        let next = (*cur).max(next);
        if !save_cursor(db, ch, acct, next) {
            return None;
        }
        *cur = next;
    }
    Some(match outcome {
        crate::db::IntakeOutcome::Created(row) => Some(row),
        _ => None,
    })
}

pub(crate) fn spawn_poller_inbound(
    db: &Db,
    cfg: &Arc<Config>,
    queues: &Arc<crate::router::ChannelQueues>,
    req_row: crate::db::InboundRequestRow,
    msg: InboundMessage,
    label: &'static str,
) {
    let (db_c, cfg_c, q_c) = (db.clone(), cfg.clone(), queues.clone());
    tokio::spawn(async move {
        if let Err(e) = crate::router::handle_durable_inbound(db_c.clone(), cfg_c.clone(), q_c, req_row, msg.clone()).await {
            eprintln!("{label} inbound error: {e}");
            crate::api::enqueue_inbound_error(&db_c, &cfg_c, &msg, &e);
        }
    });
}

pub fn classify_reqwest_error(prefix: &str, err: reqwest::Error) -> ChannelSendError {
    let msg = format!("{prefix}: {err}");
    if err.is_connect() { ChannelSendError::Retryable(msg) } else { ChannelSendError::Uncertain(msg) }
}

pub fn classify_http_status(prefix: &str, status: u16, body: &str) -> ChannelSendError {
    let msg = format!("{prefix} HTTP {status}: {body}");
    match status {
        429 => ChannelSendError::Retryable(msg),
        400..500 => ChannelSendError::Permanent(msg),
        _ => ChannelSendError::Uncertain(msg),
    }
}

pub enum DispatchOutcome {
    Accepted(Option<String>),
    Held(&'static str),
    Unconfirmed(String),
    Retryable(String),
    Permanent(String),
}

impl From<Result<Option<String>, ChannelSendError>> for DispatchOutcome {
    fn from(res: Result<Option<String>, ChannelSendError>) -> Self {
        match res {
            Ok(receipt) => Self::Accepted(receipt),
            Err(ChannelSendError::Retryable(e)) => Self::Retryable(e),
            Err(ChannelSendError::Uncertain(e)) => Self::Unconfirmed(e),
            Err(ChannelSendError::Permanent(e)) => Self::Permanent(e),
        }
    }
}

/// Background worker that claims due outbox rows and dispatches them through the appropriate channel adapter.
/// Note: `mac_imessage` rows are left queued for `yori mac-bridge` (or sent directly on macOS if `YORI_MAC_LOCAL_SEND=1`).
pub fn spawn_outbox_dispatcher(
    db: Db,
    cfg: Arc<Config>,
    events: Option<tokio::sync::broadcast::Sender<crate::api::DeskEvent>>,
) {
    tokio::spawn(async move {
        let http = poller_http_client(45, "outbox http client");
        let local_mac_send = cfg.mac_messages_local
            || std::env::var("YORI_MAC_LOCAL_SEND").is_ok_and(|v| matches!(v.as_str(), "1" | "true"));
        if let Ok(conn) = db.lock() {
            let now = crate::db::now_ms();
            let _ = outbound_gate::reconcile_orphaned_sending(&conn, now, now);
        }
        const MAX_SENDS: usize = 8;
        let mut sends = tokio::task::JoinSet::new();
        loop {
            if sends.len() < MAX_SENDS {
                let batch = outbound_gate::claim_validated(
                    &db, MAX_SENDS - sends.len(), cfg.proactive_cap_per_hour, local_mac_send, None,
                ).await.unwrap_or_default();
                for row in batch {
                    let (http, db, cfg, events) = (http.clone(), db.clone(), cfg.clone(), events.clone());
                    sends.spawn(async move {
                        let _ = dispatch_claimed_row(&http, &db, &cfg, &row).await;
                        if let Some(tx) = events {
                            let _ = tx.send(crate::api::DeskEvent::simple(row.tenant_id, "update"));
                        }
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
    let outcome = dispatch_one(http, db, cfg, row).await;
    let Ok(conn) = db.lock() else { return DispatchOutcome::Unconfirmed("Database unavailable".into()) };
    let saved = match &outcome {
        DispatchOutcome::Accepted(receipt) => outbound_gate::mark_accepted(&conn, row, receipt.as_deref()).map(|_| ()),
        DispatchOutcome::Held(reason) => outbound_gate::hold_outbox_row_fenced(&conn, row, reason).map(|_| ()),
        DispatchOutcome::Unconfirmed(reason) => outbound_gate::mark_unconfirmed(&conn, row, reason),
        DispatchOutcome::Retryable(reason) => outbound_gate::mark_retry_or_fail_fenced(&conn, row, row.attempts, reason).map(|_| ()),
        DispatchOutcome::Permanent(reason) => outbound_gate::mark_retry_or_fail_fenced(&conn, row, 5, reason).map(|_| ()),
    };
    match saved {
        Ok(()) => outcome,
        Err(e) => DispatchOutcome::Unconfirmed(format!("Could not persist delivery outcome: {e}")),
    }
}

fn db_or<T>(db: &Db, f: impl FnOnce(&rusqlite::Connection) -> T, fallback: impl FnOnce() -> T) -> T {
    db.lock().map(|c| f(&c)).unwrap_or_else(|_| fallback())
}

async fn dispatch_one(http: &reqwest::Client, db: &Db, cfg: &Config, row: &OutboxRow) -> DispatchOutcome {
    // Revalidate exact destination link immediately before each external send (fail-closed).
    if !matches!(row.channel_id.as_str(), "desk" | "twilio_voice") && row.category != "verify_reply" {
        let Ok(conn) = db.lock() else { return DispatchOutcome::Retryable("db_unavailable_during_auth_check".into()); };
        match outbound_gate::is_destination_authorized(&conn, row, crate::db::now_ms()) {
            Ok(true) => {}
            Ok(false) => return DispatchOutcome::Held("link_revoked_or_expired"),
            Err(_) => return DispatchOutcome::Retryable("link_verification_query_failed".into()),
        }
    }
    let media: Vec<Value> = serde_json::from_str(&row.media_json).unwrap_or_default();
    match row.channel_id.as_str() {
        "telegram" => {
            let c = db_or(db, |c| crate::db::resolve_telegram_config(c, &row.tenant_id, &cfg.telegram).0, || cfg.telegram.clone());
            if row.tenant_id != crate::db::DEFAULT_TENANT && !row.provider_account.is_empty() {
                let resolved_acc = c.bot_token.as_deref().and_then(|t| t.split(':').next()).unwrap_or("bot");
                if row.provider_account != resolved_acc {
                    return DispatchOutcome::Held("telegram_bot_account_mismatch");
                }
            }
            let markup = telegram::approval_markup(&cfg.auth_secret, row);
            telegram::send(http, &c, &row.peer_id, &row.body, &media, markup).await.into()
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
                    return DispatchOutcome::Held("linq_account_mismatch");
                }
            }
            linq::send(http, &c, &row.peer_id, &row.body, &media).await.into()
        }
        "twilio_sms" => twilio::send(http, &cfg.twilio, false, &row.peer_id, &row.body, &media).await.into(),
        "twilio_whatsapp" => twilio::send(http, &cfg.twilio, true, &row.peer_id, &row.body, &media).await.into(),
        "twilio_voice" => reroute_voice_outbox(db, cfg, row),
        "whatsapp_qr" => {
            let c = db_or(db, |c| crate::db::resolve_whatsapp_qr_config(c, &row.tenant_id, &cfg.whatsapp_qr).0, || cfg.whatsapp_qr.clone());
            whatsapp_qr::send(http, &c, &row.peer_id, &row.body, &media).await.into()
        }
        "email" => {
            let (ecfg, subj, reply_to) = {
                let Ok(conn) = db.lock() else { return DispatchOutcome::Retryable("Database unavailable".into()) };
                let Ok(thread) = row.thread_id.as_deref().map(|t| crate::db::get_thread(&conn, t)).transpose() else {
                    return DispatchOutcome::Retryable("Email topic lookup failed".into());
                };
                let Ok(reply_to) = crate::db::email_reply_id(&conn, row) else {
                    return DispatchOutcome::Retryable("Email threading lookup failed".into());
                };
                let subject = thread.flatten().map_or_else(|| "Yori".into(), |t| t.title);
                (crate::db::resolve_email_config(&conn, &row.tenant_id), subject, reply_to)
            };
            email::send(http, &ecfg, &row.peer_id, &subj, reply_to.as_deref(), &row.body, &media).await.into()
        }
        "mac_imessage" => match mac_messages::send_local_applescript(&row.peer_id, &row.body, &media).await {
            Ok(()) => DispatchOutcome::Accepted(None),
            Err(e) if e.contains("-1743") || e.contains("Automation") => DispatchOutcome::Permanent(e),
            Err(e) => DispatchOutcome::Unconfirmed(e),
        },
        "web_push" => web_push::dispatch_outbox_row(db, cfg, row).await.into(),
        "desk" => DispatchOutcome::Accepted(None),
        other => DispatchOutcome::Permanent(format!("Unsupported channel adapter: {other}")),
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
