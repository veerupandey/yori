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
            || std::env::var("YORI_MAC_LOCAL_SEND")
                .map(|v| matches!(v.as_str(), "1" | "true"))
                .unwrap_or(false);

        loop {
            let batch = {
                if let Ok(conn) = db.lock() {
                    let rows =
                        outbound_gate::claim_due_outbox(&conn, None, None, 20).unwrap_or_default();
                    let mut active = Vec::new();
                    for row in rows {
                        if row.channel_id == "mac_imessage" && !local_mac_send {
                            let _ = conn.execute(
                                "UPDATE outbox SET status='queued', attempts=MAX(0, attempts-1) WHERE id=?1",
                                [&row.id],
                            );
                        } else {
                            active.push(row);
                        }
                    }
                    active
                } else {
                    Vec::new()
                }
            };

            for row in batch {
                let res = dispatch_one(&http, &db, &cfg, &row).await;
                if let Ok(conn) = db.lock() {
                    match res {
                        Ok(ext_id) => {
                            let _ = outbound_gate::mark_sent(&conn, &row);
                            if let (Some(eid), Some(tid)) = (ext_id, row.thread_id.as_deref()) {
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
                        Err(err) => {
                            eprintln!(
                                "Outbox dispatch failed ({} / {}): {}",
                                row.channel_id, row.id, err
                            );
                            let _ = outbound_gate::mark_retry_or_fail(
                                &conn,
                                &row.id,
                                row.attempts,
                                &err,
                            );
                        }
                    }
                }
            }

            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
}

async fn dispatch_one(
    http: &reqwest::Client,
    db: &Db,
    cfg: &Config,
    row: &OutboxRow,
) -> Result<Option<String>, String> {
    let media: Vec<Value> = serde_json::from_str(&row.media_json).unwrap_or_default();
    match row.channel_id.as_str() {
        "telegram" => telegram::send(http, &cfg.telegram, &row.peer_id, &row.body, &media)
            .await
            .map(|()| None),
        "linq" => {
            let linq_cfg = db
                .lock()
                .map(|conn| crate::db::resolve_linq_config(&conn, &row.tenant_id, &cfg.linq).0)
                .unwrap_or_else(|_| cfg.linq.clone());
            linq::send(http, &linq_cfg, &row.peer_id, &row.body, &media).await
        }
        "twilio_sms" => twilio::send(http, &cfg.twilio, false, &row.peer_id, &row.body, &media)
            .await
            .map(|()| None),
        "twilio_whatsapp" => twilio::send(http, &cfg.twilio, true, &row.peer_id, &row.body, &media)
            .await
            .map(|()| None),
        "twilio_voice" => Ok(None), // Voice replies are spoken directly in the TwiML HTTP response
        "whatsapp_qr" => whatsapp_qr::send(http, &cfg.whatsapp_qr, &row.peer_id, &row.body, &media)
            .await
            .map(|()| None),
        "mac_imessage" => mac_messages::send_local_applescript(&row.peer_id, &row.body, &media)
            .await
            .map(|()| None),
        "desk" => {
            // Record proactive alerts (reminders, events, digests) into `messages` so Owner Desk displays them.
            if matches!(row.category.as_str(), "reminder" | "event" | "digest") {
                if let Ok(conn) = db.lock() {
                    let tid = match row.thread_id.as_deref() {
                        Some(id) => id.to_string(),
                        None => crate::db::ensure_desk_system_thread(&conn, &row.tenant_id)
                            .unwrap_or_default(),
                    };
                    if !tid.is_empty() {
                        let _ = crate::db::record_message(
                            &conn,
                            &row.tenant_id,
                            &tid,
                            "desk",
                            None,
                            "out",
                            &row.body,
                            &media,
                            None,
                        );
                    }
                }
            }
            Ok(None)
        }
        other => Err(format!("Unsupported channel adapter: {other}")),
    }
}
