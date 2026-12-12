use crate::channels::InboundMessage;
use crate::config::Config;
use crate::db::{now_ms, Db, DEFAULT_TENANT};
use crate::router::{self, ChannelQueues};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;

/// In-process macOS Messages.app watcher for single-owner local mode (`YORI_MAC_MESSAGES=1`).
/// Zero second terminal and zero bridge token needed on the local Mac.
pub fn spawn_local_watcher(db: Db, cfg: Arc<Config>, queues: Arc<ChannelQueues>) {
    if !cfg!(target_os = "macos") || !cfg.mac_messages_local {
        return;
    }
    tokio::spawn(async move {
        let Ok(home) = std::env::var("HOME") else {
            return;
        };
        let chat_db_path = PathBuf::from(home).join("Library/Messages/chat.db");
        let saved_rowid = db
            .lock()
            .ok()
            .and_then(|conn| {
                crate::db::get_channel_cursor(&conn, DEFAULT_TENANT, "mac_imessage", "local")
                    .ok()
                    .flatten()
            });
        let mut last_rowid = match saved_rowid {
            Some(id) if id > 0 => id,
            _ => match read_max_rowid(&chat_db_path) {
                Ok(id) => {
                    if let Ok(conn) = db.lock() {
                        let _ = crate::db::set_channel_cursor(
                            &conn,
                            DEFAULT_TENANT,
                            "mac_imessage",
                            "local",
                            id,
                        );
                    }
                    id
                }
                Err(e) => {
                    eprintln!(
                        "Mac Messages local watcher inactive (grant Full Disk Access to read chat.db): {e}"
                    );
                    return;
                }
            },
        };
        eprintln!("Mac Messages local watcher active (starting at Messages ROWID {last_rowid})");
        loop {
            if let Ok(rows) = read_new_messages(&chat_db_path, last_rowid) {
                for row in rows {
                    let next_rowid = last_rowid.max(row.rowid);
                    if let Some(ref allowed) = cfg.mac_allowed_handle {
                        if row.handle != *allowed {
                            if let Ok(conn) = db.lock() {
                                let _ = crate::db::set_channel_cursor(
                                    &conn,
                                    DEFAULT_TENANT,
                                    "mac_imessage",
                                    "local",
                                    next_rowid,
                                );
                            }
                            last_rowid = next_rowid;
                            continue;
                        }
                    }
                    if row.text.trim().is_empty() {
                        if let Ok(conn) = db.lock() {
                            let _ = crate::db::set_channel_cursor(
                                &conn,
                                DEFAULT_TENANT,
                                "mac_imessage",
                                "local",
                                next_rowid,
                            );
                        }
                        last_rowid = next_rowid;
                        continue;
                    }
                    let conv_kind = if row.is_group || row.handle.contains(";+;") {
                        "group".to_string()
                    } else {
                        "private".to_string()
                    };
                    let msg = InboundMessage {
                        tenant_id: DEFAULT_TENANT.into(),
                        channel_id: "mac_imessage".into(),
                        sender_id: Some(row.handle.clone()),
                        peer_id: row.handle,
                        text: row.text,
                        external_msg_id: Some(row.guid),
                        reply_to_external_id: row.reply_guid,
                        media: vec![],
                        received_at: now_ms(),
                        provider_account: "local".into(),
                        conversation_kind: conv_kind,
                    };
                    // Durably persist intake BEFORE advancing ROWID cursor; halt on error so
                    // contiguous updates are never skipped.
                    let intake = match db.lock() {
                        Ok(conn) => crate::db::record_inbound_request_with_meta(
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
                        ),
                        Err(_) => break,
                    };
                    let Ok(outcome) = intake else {
                        eprintln!("Mac Messages durable intake failed; halting cursor advance");
                        break;
                    };
                    if let Ok(conn) = db.lock() {
                        if crate::db::set_channel_cursor(
                            &conn,
                            DEFAULT_TENANT,
                            "mac_imessage",
                            "local",
                            next_rowid,
                        )
                        .is_err()
                        {
                            break;
                        }
                    }
                    last_rowid = next_rowid;
                    if let crate::db::IntakeOutcome::Created(req_row) = outcome {
                        let db_c = db.clone();
                        let cfg_c = cfg.clone();
                        let q_c = queues.clone();
                        tokio::spawn(async move {
                            if let Err(e) =
                                router::handle_durable_inbound(db_c, cfg_c, q_c, req_row, msg).await
                            {
                                eprintln!("Mac Messages inbound error: {e}");
                            }
                        });
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

/// Sends a text message (and optional local file attachments) via macOS Messages.app AppleScript.
pub async fn send_local_applescript(
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<(), String> {
    if !cfg!(target_os = "macos") {
        return Err("AppleScript Messages sending is only available on macOS".into());
    }

    if !body.trim().is_empty() {
        let script = r#"on run argv
            set targetHandle to item 1 of argv
            set msgText to item 2 of argv
            tell application "Messages"
                set targetService to 1st account whose service type = iMessage
                set targetBuddy to participant targetHandle of targetService
                send msgText to targetBuddy
            end tell
        end run"#;
        let out = Command::new("osascript")
            .arg("-e")
            .arg(script)
            .arg("--")
            .arg(peer_id)
            .arg(body)
            .output()
            .await
            .map_err(|e| format!("osascript failed: {e}"))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            return Err(format!("Messages.app send failed: {stderr}"));
        }
    }

    for item in media {
        if let Some(path) = item["local_path"].as_str() {
            let script = r#"on run argv
                set targetHandle to item 1 of argv
                set filePath to POSIX file (item 2 of argv)
                tell application "Messages"
                    set targetService to 1st account whose service type = iMessage
                    set targetBuddy to participant targetHandle of targetService
                    send filePath to targetBuddy
                end tell
            end run"#;
            let out = Command::new("osascript")
                .arg("-e")
                .arg(script)
                .arg("--")
                .arg(peer_id)
                .arg(path)
                .output()
                .await
                .map_err(|e| format!("osascript media failed: {e}"))?;
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                return Err(format!("Messages.app media send failed: {stderr}"));
            }
        }
    }
    Ok(())
}

/// Runs the local Mac Messages.app relay daemon (`yori mac-bridge`).
/// Polls `~/Library/Messages/chat.db` (read-only) for new inbound messages and pushes them to Yori,
/// and pulls queued `mac_imessage` outbox items from Yori to send via Messages.app.
pub async fn run_mac_bridge(
    hub_url: String,
    bridge_token: String,
    allowed_handle: Option<String>,
) -> Result<(), String> {
    if !cfg!(target_os = "macos") {
        return Err("yori mac-bridge can only run on macOS".into());
    }
    let home = std::env::var("HOME").map_err(|_| "HOME not set".to_string())?;
    let chat_db_path = PathBuf::from(home).join("Library/Messages/chat.db");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(45))
        .build()
        .map_err(|e| e.to_string())?;
    let hub = hub_url.trim_end_matches('/').to_string();

    // Start cursor at current max ROWID so we never replay historical messages on startup
    let mut last_rowid = read_max_rowid(&chat_db_path)
        .map_err(|e| format!("Could not read Messages chat.db (grant Full Disk Access): {e}"))?;
    eprintln!("yori mac-bridge connected to {hub} (starting at Messages ROWID {last_rowid})");

    loop {
        // 1. Poll Messages.app chat.db for new inbound messages
        if let Ok(rows) = read_new_messages(&chat_db_path, last_rowid) {
            for row in rows {
                last_rowid = last_rowid.max(row.rowid);
                if let Some(ref allowed) = allowed_handle {
                    if row.handle != *allowed {
                        continue;
                    }
                }
                if row.text.trim().is_empty() {
                    continue;
                }
                let payload = json!({
                    "peer_id": row.handle,
                    "text": row.text,
                    "external_msg_id": row.guid,
                    "reply_to_external_id": row.reply_guid,
                    "media": [],
                });
                let _ = http
                    .post(format!("{hub}/api/hub/bridge/inbound"))
                    .bearer_auth(&bridge_token)
                    .json(&payload)
                    .send()
                    .await;
            }
        }

        // 2. Pull due outbound messages from Yori and send via AppleScript
        if let Ok(resp) = http
            .get(format!("{hub}/api/hub/bridge/outbox"))
            .bearer_auth(&bridge_token)
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(v) = resp.json::<Value>().await {
                    if let Some(items) = v["items"].as_array() {
                        for item in items {
                            let id = item["id"].as_str().unwrap_or("");
                            let peer = item["peer_id"].as_str().unwrap_or("");
                            let body = item["body"].as_str().unwrap_or("");
                            let media: Vec<Value> =
                                item["media"].as_array().cloned().unwrap_or_default();
                            if id.is_empty() || peer.is_empty() {
                                continue;
                            }
                            let send_res = send_local_applescript(peer, body, &media).await;
                            let ack = match send_res {
                                Ok(()) => json!({ "id": id, "ok": true }),
                                Err(err) => json!({ "id": id, "ok": false, "error": err }),
                            };
                            let _ = http
                                .post(format!("{hub}/api/hub/bridge/ack"))
                                .bearer_auth(&bridge_token)
                                .json(&ack)
                                .send()
                                .await;
                        }
                    }
                }
            }
        }

        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn read_max_rowid(path: &PathBuf) -> rusqlite::Result<i64> {
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let _ = conn.busy_timeout(Duration::from_secs(3));
    conn.query_row("SELECT COALESCE(MAX(ROWID), 0) FROM message", [], |r| {
        r.get(0)
    })
}

struct MacChatRow {
    rowid: i64,
    guid: String,
    handle: String,
    text: String,
    reply_guid: Option<String>,
    is_group: bool,
}

fn read_new_messages(path: &PathBuf, after_rowid: i64) -> rusqlite::Result<Vec<MacChatRow>> {
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let _ = conn.busy_timeout(Duration::from_secs(3));
    let mut stmt = conn.prepare(
        "SELECT m.ROWID, m.guid, h.id, COALESCE(m.text, ''), m.thread_originator_guid,
                COALESCE(c.style, 45), COALESCE(c.guid, '')
         FROM message m
         JOIN handle h ON m.handle_id = h.ROWID
         LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID
         LEFT JOIN chat c ON c.ROWID = cmj.chat_id
         WHERE m.ROWID > ?1 AND m.is_from_me = 0
         ORDER BY m.ROWID ASC
         LIMIT 50",
    )?;
    let rows = stmt.query_map([after_rowid], |r| {
        let style: i64 = r.get(5).unwrap_or(45);
        let chat_guid: String = r.get(6).unwrap_or_default();
        Ok(MacChatRow {
            rowid: r.get(0)?,
            guid: r.get(1)?,
            handle: r.get(2)?,
            text: r.get(3)?,
            reply_guid: r.get(4)?,
            is_group: style == 43 || chat_guid.contains(";+;"),
        })
    })?;
    rows.collect()
}
