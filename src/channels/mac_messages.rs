use crate::channels::{
    get_cursor, persist_poller_inbound, save_cursor, spawn_poller_inbound, InboundMessage,
};
use crate::config::Config;
use crate::db::{now_ms, Db, IntakeOutcome, DEFAULT_TENANT};
use crate::router::ChannelQueues;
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
        let Ok(home) = std::env::var("HOME") else { return };
        let chat_db_path = PathBuf::from(home).join("Library/Messages/chat.db");
        let mut last_rowid = match get_cursor(&db, "mac_imessage", "local").filter(|&id| id > 0) {
            Some(id) => id,
            None => match read_max_rowid(&chat_db_path) {
                Ok(id) => {
                    save_cursor(&db, "mac_imessage", "local", id);
                    id
                }
                Err(e) => {
                    eprintln!("Mac Messages local watcher inactive (grant Full Disk Access to read chat.db): {e}");
                    return;
                }
            },
        };
        eprintln!("Mac Messages local watcher active (starting at Messages ROWID {last_rowid})");
        loop {
            if let Ok(rows) = read_new_messages(&chat_db_path, last_rowid) {
                for row in rows {
                    let next_rowid = last_rowid.max(row.rowid);
                    if cfg.mac_allowed_handle.as_deref().is_some_and(|a| row.handle != a)
                        || row.text.trim().is_empty()
                    {
                        save_cursor(&db, "mac_imessage", "local", next_rowid);
                        last_rowid = next_rowid;
                        continue;
                    }
                    let conv_kind = if row.is_group || row.handle.contains(";+;") { "group" } else { "private" };
                    let mut msg = InboundMessage {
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
                        conversation_kind: conv_kind.into(),
                    };
                    // Durably persist intake BEFORE advancing ROWID cursor; halt on error so
                    // contiguous updates are never skipped.
                    let Some(Ok(outcome)) = persist_poller_inbound(&db, &mut msg, false) else {
                        eprintln!("Mac Messages durable intake failed; halting cursor advance");
                        break;
                    };
                    if !save_cursor(&db, "mac_imessage", "local", next_rowid) {
                        break;
                    }
                    last_rowid = next_rowid;
                    if let IntakeOutcome::Created(req_row) = outcome {
                        spawn_poller_inbound(&db, &cfg, &queues, req_row, msg, "Mac Messages");
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

async fn send_imessage_item(peer_id: &str, payload: &str, expr: &str, label: &str) -> Result<(), String> {
    let script = format!(
        "on run argv\n    tell application \"Messages\"\n        set targetService to 1st account whose service type = iMessage\n        send {expr} to (participant (item 1 of argv) of targetService)\n    end tell\nend run"
    );
    let out = Command::new("osascript")
        .args(["-e", &script, "--", peer_id, payload])
        .output()
        .await
        .map_err(|e| format!("osascript {label} failed: {e}"))?;
    if !out.status.success() {
        return Err(format!("Messages.app {label} failed: {}", String::from_utf8_lossy(&out.stderr)));
    }
    Ok(())
}

/// Sends a text message (and optional local file attachments) via macOS Messages.app AppleScript.
pub async fn send_local_applescript(peer_id: &str, body: &str, media: &[Value]) -> Result<(), String> {
    if !cfg!(target_os = "macos") {
        return Err("AppleScript Messages sending is only available on macOS".into());
    }
    if !body.trim().is_empty() {
        send_imessage_item(peer_id, body, "(item 2 of argv)", "send").await?;
    }
    for path in media.iter().filter_map(|item| item["local_path"].as_str()) {
        send_imessage_item(peer_id, path, "(POSIX file (item 2 of argv))", "media send").await?;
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
        // 1. Poll Messages.app chat.db for new inbound messages; advance ROWID cursor ONLY after
        // Hub acknowledges durable receipt so transient network errors never drop messages.
        for row in read_new_messages(&chat_db_path, last_rowid).unwrap_or_default() {
            let next_rowid = last_rowid.max(row.rowid);
            if allowed_handle.as_deref().is_some_and(|a| row.handle != a) || row.text.trim().is_empty() {
                last_rowid = next_rowid;
                continue;
            }
            let sent_ok = match http
                .post(format!("{hub}/api/hub/bridge/inbound"))
                .bearer_auth(&bridge_token)
                .json(&json!({
                    "peer_id": row.handle,
                    "text": row.text,
                    "external_msg_id": row.guid,
                    "reply_to_external_id": row.reply_guid,
                    "is_group": row.is_group,
                    "media": [],
                }))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => true,
                Ok(resp) => {
                    eprintln!("yori mac-bridge inbound rejected (HTTP {}); holding ROWID cursor at {last_rowid}", resp.status());
                    false
                }
                Err(err) => {
                    eprintln!("yori mac-bridge inbound failed ({err}); holding ROWID cursor at {last_rowid}");
                    false
                }
            };
            if !sent_ok {
                break;
            }
            last_rowid = next_rowid;
        }

        // 2. Pull due outbound messages from Yori and send via AppleScript
        if let Ok(resp) = http.get(format!("{hub}/api/hub/bridge/outbox")).bearer_auth(&bridge_token).send().await {
            if resp.status().is_success() {
                if let Ok(v) = resp.json::<Value>().await {
                    for item in v["items"].as_array().into_iter().flatten() {
                        let id = item["id"].as_str().unwrap_or("");
                        let peer = item["peer_id"].as_str().unwrap_or("");
                        if id.is_empty() || peer.is_empty() {
                            continue;
                        }
                        let body = item["body"].as_str().unwrap_or("");
                        let media = item["media"].as_array().cloned().unwrap_or_default();
                        let ack = match send_local_applescript(peer, body, &media).await {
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

        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn open_chat_db_readonly(path: &std::path::Path) -> rusqlite::Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let _ = conn.busy_timeout(Duration::from_secs(3));
    Ok(conn)
}

fn read_max_rowid(path: &std::path::Path) -> rusqlite::Result<i64> {
    open_chat_db_readonly(path)?.query_row("SELECT COALESCE(MAX(ROWID), 0) FROM message", [], |r| r.get(0))
}

struct MacChatRow {
    rowid: i64,
    guid: String,
    handle: String,
    text: String,
    reply_guid: Option<String>,
    is_group: bool,
}

fn read_new_messages(path: &std::path::Path, after_rowid: i64) -> rusqlite::Result<Vec<MacChatRow>> {
    let conn = open_chat_db_readonly(path)?;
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
