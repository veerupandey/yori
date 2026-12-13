pub mod email;
pub mod linq;
pub mod mac_messages;
pub mod telegram;
pub mod twilio;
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
}

fn default_private_kind() -> String {
    "private".into()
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

pub(crate) fn pick_str<'a>(vals: &[&'a Value]) -> Option<&'a str> {
    vals.iter()
        .find_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
}

pub(crate) async fn send_json_checked(
    req: reqwest::RequestBuilder,
    err_label: &str,
    status_label: &str,
) -> Result<Value, ChannelSendError> {
    let res = req.send().await.map_err(|e| classify_reqwest_error(err_label, e))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let txt = res.text().await.unwrap_or_default();
        return Err(classify_http_status(status_label, code, &txt));
    }
    Ok(res.json::<Value>().await.unwrap_or(Value::Null))
}

pub(crate) fn get_cursor(db: &Db, channel: &str, account: &str) -> Option<i64> {
    db.lock().ok().and_then(|conn| {
        crate::db::get_channel_cursor(&conn, crate::db::DEFAULT_TENANT, channel, account)
            .ok()
            .flatten()
    })
}

pub(crate) fn save_cursor(db: &Db, channel: &str, account: &str, cursor: i64) -> bool {
    db.lock().ok().is_some_and(|conn| {
        crate::db::set_channel_cursor(&conn, crate::db::DEFAULT_TENANT, channel, account, cursor)
            .is_ok()
    })
}

pub(crate) fn persist_poller_inbound(
    db: &Db,
    msg: &mut InboundMessage,
    resolve_link: bool,
) -> Option<rusqlite::Result<crate::db::IntakeOutcome>> {
    let conn = db.lock().ok()?;
    if resolve_link {
        if let Ok(Some(link)) = crate::db::find_active_verified_link(
            &conn,
            &msg.channel_id,
            &msg.provider_account,
            &msg.peer_id,
            crate::db::now_ms(),
        ) {
            msg.tenant_id = link.tenant_id;
        }
    }
    Some(crate::db::record_inbound_request_with_meta(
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
    ))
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
        if let Err(e) = crate::router::handle_durable_inbound(db_c, cfg_c, q_c, req_row, msg).await {
            eprintln!("{label} inbound error: {e}");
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
pub fn spawn_outbox_dispatcher(db: Db, cfg: Arc<Config>) {
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(45))
            .build()
            .expect("outbox http client");
        let local_mac_send = cfg.mac_messages_local
            || std::env::var("YORI_MAC_LOCAL_SEND").is_ok_and(|v| matches!(v.as_str(), "1" | "true"));

        // On startup, any outbox row left in `sending` belonged to a crashed process:
        // re-queue local desk rows and mark external channel sends `unconfirmed` instead of blindly duplicating.
        if let Ok(conn) = db.lock() {
            let now = crate::db::now_ms();
            let _ = outbound_gate::reconcile_orphaned_sending(&conn, now, now);
        }

        loop {
            let batch = db
                .lock()
                .map(|conn| {
                    outbound_gate::claim_due_outbox_with_cap(&conn, None, None, 20, cfg.proactive_cap_per_hour)
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|row| {
                            if row.channel_id == "mac_imessage" && !local_mac_send {
                                let _ = conn.execute(
                                    "UPDATE outbox SET delivery_state='queued', status='queued', attempts=MAX(0, attempts-1) WHERE id=?1",
                                    [&row.id],
                                );
                                let _ = conn.execute(
                                    "DELETE FROM delivery_attempts WHERE outbox_id=?1 AND outcome='sending'",
                                    [&row.id],
                                );
                                false
                            } else {
                                true
                            }
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();

            for row in batch {
                dispatch_claimed_row(&http, &db, &cfg, &row).await;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
}

pub async fn dispatch_claimed_row(
    http: &reqwest::Client,
    db: &Db,
    cfg: &Config,
    row: &OutboxRow,
) -> DispatchOutcome {
    let outcome = dispatch_one(http, db, cfg, row).await;
    if let Ok(conn) = db.lock() {
        match &outcome {
            DispatchOutcome::Accepted(ext_id) => {
                let _ = outbound_gate::mark_accepted(&conn, row, ext_id.as_deref());
                if let (Some(eid), Some(tid)) = (ext_id.as_deref(), row.thread_id.as_deref()) {
                    let _ = conn.execute(
                        "UPDATE messages SET external_msg_id=?1
                         WHERE id=(
                             SELECT id FROM messages
                             WHERE tenant_id=?2 AND thread_id=?3 AND channel_id=?4
                               AND direction='out' AND external_msg_id IS NULL
                             ORDER BY created_at DESC LIMIT 1
                         )",
                        rusqlite::params![eid, row.tenant_id, tid, row.channel_id],
                    );
                }
            }
            DispatchOutcome::Held(reason) => {
                let _ = outbound_gate::hold_outbox_row(&conn, &row.id, reason);
            }
            DispatchOutcome::Unconfirmed(reason) => {
                eprintln!("Outbox dispatch unconfirmed ({} / {}): {}", row.channel_id, row.id, reason);
                let _ = outbound_gate::mark_unconfirmed(&conn, row, reason);
            }
            DispatchOutcome::Retryable(err) => {
                eprintln!("Outbox dispatch retryable failure ({} / {}): {}", row.channel_id, row.id, err);
                let _ = outbound_gate::mark_retry_or_fail(&conn, &row.id, row.attempts, err);
            }
            DispatchOutcome::Permanent(err) => {
                eprintln!("Outbox dispatch permanent failure ({} / {}): {}", row.channel_id, row.id, err);
                let _ = outbound_gate::mark_retry_or_fail(&conn, &row.id, 5, err);
            }
        }
    }
    outcome
}

async fn dispatch_one(
    http: &reqwest::Client,
    db: &Db,
    cfg: &Config,
    row: &OutboxRow,
) -> DispatchOutcome {
    // Revalidate exact destination link immediately before each external send (fail-closed)
    // so revoking a link after outbox claim stops every subsequent delivery.
    if !matches!(row.channel_id.as_str(), "desk" | "twilio_voice") && row.category != "verify_reply" {
        let Ok(conn) = db.lock() else {
            return DispatchOutcome::Retryable("db_unavailable_during_auth_check".into());
        };
        match outbound_gate::is_destination_authorized(&conn, row, crate::db::now_ms()) {
            Ok(true) => {}
            Ok(false) => return DispatchOutcome::Held("link_revoked_or_expired"),
            Err(_) => return DispatchOutcome::Retryable("link_verification_query_failed".into()),
        }
    }
    let media: Vec<Value> = serde_json::from_str(&row.media_json).unwrap_or_default();
    match row.channel_id.as_str() {
        "telegram" => {
            let tg_cfg = db
                .lock()
                .map(|c| crate::db::resolve_telegram_config(&c, &row.tenant_id, &cfg.telegram).0)
                .unwrap_or_else(|_| cfg.telegram.clone());
            telegram::send(http, &tg_cfg, &row.peer_id, &row.body, &media).await.into()
        }
        "linq" => {
            let linq_cfg = db
                .lock()
                .map(|c| crate::db::resolve_linq_config(&c, &row.tenant_id, &cfg.linq).0)
                .unwrap_or_else(|_| cfg.linq.clone());
            linq::send(http, &linq_cfg, &row.peer_id, &row.body, &media).await.into()
        }
        "twilio_sms" => twilio::send(http, &cfg.twilio, false, &row.peer_id, &row.body, &media).await.into(),
        "twilio_whatsapp" => twilio::send(http, &cfg.twilio, true, &row.peer_id, &row.body, &media).await.into(),
        // Delayed voice outbox rows NEVER report success without a carrier receipt:
        // route delayed replies cleanly to the owner's verified messaging destination through the gate!
        "twilio_voice" => reroute_voice_outbox(db, cfg, row),
        "whatsapp_qr" => {
            let wa_cfg = db
                .lock()
                .map(|c| crate::db::resolve_whatsapp_qr_config(&c, &row.tenant_id, &cfg.whatsapp_qr).0)
                .unwrap_or_else(|_| cfg.whatsapp_qr.clone());
            whatsapp_qr::send(http, &wa_cfg, &row.peer_id, &row.body, &media).await.into()
        }
        "email" => {
            let (email_cfg, subject, reply_to) = db
                .lock()
                .map(|conn| {
                    let ecfg = crate::db::resolve_email_config(&conn, &row.tenant_id);
                    let subj = row
                        .thread_id
                        .as_deref()
                        .and_then(|tid| crate::db::get_thread(&conn, tid).ok().flatten())
                        .map_or_else(|| "Yori".into(), |t| t.title);
                    let last_in: Option<String> = row.thread_id.as_deref().and_then(|tid| {
                        conn.query_row(
                            "SELECT external_msg_id FROM messages
                             WHERE tenant_id=?1 AND thread_id=?2 AND direction='in' AND external_msg_id IS NOT NULL
                             ORDER BY created_at DESC LIMIT 1",
                            rusqlite::params![row.tenant_id, tid],
                            |r| r.get(0),
                        )
                        .ok()
                    });
                    (ecfg, subj, last_in)
                })
                .unwrap_or_else(|_| (email::EmailConfig::default(), "Yori".into(), None));
            email::send(http, &email_cfg, &row.peer_id, &subject, reply_to.as_deref(), &row.body, &media)
                .await
                .into()
        }
        "mac_imessage" => match mac_messages::send_local_applescript(&row.peer_id, &row.body, &media).await {
            Ok(()) => DispatchOutcome::Accepted(None),
            Err(e) => DispatchOutcome::Unconfirmed(e),
        },
        "desk" => {
            // Record proactive alerts (reminders, events, digests) into `messages` so Owner Desk displays them.
            if matches!(row.category.as_str(), "reminder" | "event" | "digest") {
                if let Ok(conn) = db.lock() {
                    let tid = row
                        .thread_id
                        .as_deref()
                        .map(str::to_string)
                        .or_else(|| crate::db::ensure_desk_system_thread(&conn, &row.tenant_id).ok())
                        .unwrap_or_default();
                    if !tid.is_empty() {
                        let _ = crate::db::record_message(
                            &conn, &row.tenant_id, &tid, "desk", None, "out", &row.body, &media, None,
                        );
                    }
                }
            }
            DispatchOutcome::Accepted(None)
        }
        other => DispatchOutcome::Permanent(format!("Unsupported channel adapter: {other}")),
    }
}

fn reroute_voice_outbox(db: &Db, cfg: &Config, row: &OutboxRow) -> DispatchOutcome {
    let now = crate::db::now_ms();
    let Ok(conn) = db.lock() else {
        return DispatchOutcome::Held("voice_outbox_requires_verified_messaging_or_carrier_receipt");
    };
    let Ok(Some(tenant)) = crate::db::get_tenant(&conn, &row.tenant_id) else {
        return DispatchOutcome::Held("voice_outbox_requires_verified_messaging_or_carrier_receipt");
    };
    let Ok(crate::proactive::ProactiveDest::Verified {
        channel_id,
        peer_id,
        link_id,
        provider_account,
        ..
    }) = crate::proactive::resolve_proactive_destination(&conn, &tenant, None, now) else {
        return DispatchOutcome::Held("voice_outbox_requires_verified_messaging_or_carrier_receipt");
    };
    if channel_id == "twilio_voice" {
        return DispatchOutcome::Held("voice_outbox_requires_verified_messaging_or_carrier_receipt");
    }
    let fallback_key = format!("voice-fallback:{}:{}", tenant.id, row.id);
    let _ = outbound_gate::enqueue_gated_with_meta(
        &conn,
        &outbound_gate::OutboundRequest {
            tenant: &tenant,
            channel_id: &channel_id,
            peer_id: &peer_id,
            thread_id: row.thread_id.as_deref(),
            category: outbound_gate::MessageCategory::Reply,
            dedupe_key: Some(&fallback_key),
            body: &row.body,
            media: &[],
            source_due_at: row.source_due_at,
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        },
        &outbound_gate::DeliveryMeta {
            result_ref: Some(&row.id),
            part_index: 0,
            notification_created_at: row.notification_created_at,
            destination_link_id: link_id.as_deref(),
            provider_account: &provider_account,
        },
        now,
    );
    DispatchOutcome::Held("rerouted_to_verified_messaging_destination")
}
