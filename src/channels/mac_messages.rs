use crate::channels::{
    get_cursor, intake_poller_msg, media_str, save_cursor, spawn_poller_inbound, InboundMessage,
};
use crate::config::Config;
use crate::db::{Db, DEFAULT_TENANT};
use crate::router::ChannelQueues;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;

pub fn probe_chat_db_access() -> Result<(), String> {
    if !cfg!(target_os = "macos") {
        return Err("macOS only".into());
    }
    let home = std::env::var("HOME").map_err(|_| "HOME not set".to_string())?;
    let path = PathBuf::from(home).join("Library/Messages/chat.db");
    read_max_rowid(&path).map(|_| ()).map_err(|e| {
        format!("Full Disk Access required to read ~/Library/Messages/chat.db ({e})")
    })
}

fn set_mac_rt(runtime: &std::sync::Mutex<crate::api::RuntimeDiagnostics>, state: &str, err: Option<String>) {
    if let Ok(mut rt) = runtime.lock() {
        rt.mac_messages_state = state.into();
        rt.mac_messages_error = err;
    }
}

/// In-process macOS Messages.app watcher for single-owner local mode (`YORI_MAC_MESSAGES=1`).
/// Retries with backoff when Full Disk Access is missing so granting FDA recovers automatically.
pub fn spawn_local_watcher(
    db: Db,
    cfg: Arc<Config>,
    queues: Arc<ChannelQueues>,
    runtime: Arc<std::sync::Mutex<crate::api::RuntimeDiagnostics>>,
) {
    if !cfg!(target_os = "macos") || !cfg.mac_messages_local { return; }
    tokio::spawn(async move {
        let Ok(home) = std::env::var("HOME") else { return };
        let chat_db_path = PathBuf::from(home).join("Library/Messages/chat.db");
        let mut last_rowid = get_cursor(&db, "mac_imessage", "local").filter(|&id| id > 0);
        let mut logged_denied = false;
        let mut logged_active = false;
        loop {
            let cur = match last_rowid {
                Some(id) => id,
                None => match read_max_rowid(&chat_db_path) {
                    Ok(id) => {
                        save_cursor(&db, "mac_imessage", "local", id);
                        last_rowid = Some(id);
                        id
                    }
                    Err(e) => {
                        let msg = format!("Grant Full Disk Access in macOS System Settings -> Privacy & Security to read ~/Library/Messages/chat.db ({e})");
                        set_mac_rt(&runtime, "permission_denied", Some(msg.clone()));
                        if !logged_denied {
                            eprintln!("Mac Messages local watcher waiting for Full Disk Access: {msg}");
                            logged_denied = true;
                        }
                        tokio::time::sleep(Duration::from_secs(12)).await;
                        continue;
                    }
                },
            };
            match read_new_messages(&chat_db_path, cur) {
                Ok(rows) => {
                    set_mac_rt(&runtime, "active", None);
                    logged_denied = false;
                    if !logged_active {
                        eprintln!("Mac Messages local watcher active (starting at Messages ROWID {cur})");
                        logged_active = true;
                    }
                    let mut cursor = cur;
                    for row in rows {
                        if cfg.mac_allowed_handle.as_deref().is_some_and(|a| row.handle != a) || row.text.trim().is_empty() {
                            cursor = cursor.max(row.rowid);
                            save_cursor(&db, "mac_imessage", "local", cursor);
                            continue;
                        }
                        let is_group = row.is_group || row.handle.contains(";+;");
                        let mut msg = InboundMessage::new(DEFAULT_TENANT, "mac_imessage", row.handle.clone(), row.text)
                            .with_ids(Some(row.guid), row.reply_guid, Some(row.handle))
                            .with_context("local", vec![], is_group);
                        let Some(created) = intake_poller_msg(
                            &db, &mut msg, false, None, Some(("mac_imessage", "local", &mut cursor, row.rowid)), "Mac Messages",
                        ) else { break };
                        if let Some(req_row) = created {
                            spawn_poller_inbound(&db, &cfg, &queues, req_row, msg, "Mac Messages");
                        }
                    }
                    last_rowid = Some(cursor);
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                Err(e) => {
                    let msg = format!("Cannot read ~/Library/Messages/chat.db — grant Full Disk Access to the terminal or yori binary ({e})");
                    set_mac_rt(&runtime, "permission_denied", Some(msg.clone()));
                    if !logged_denied {
                        eprintln!("Mac Messages local watcher paused: {msg}");
                        logged_denied = true;
                    }
                    tokio::time::sleep(Duration::from_secs(12)).await;
                }
            }
        }
    });
}

async fn send_imessage_item(peer_id: &str, payload: &str, expr: &str, label: &str) -> Result<(), String> {
    let script = format!(
        "on run argv\n    tell application \"Messages\"\n        set targetService to 1st account whose service type = iMessage\n        send {expr} to (participant (item 1 of argv) of targetService)\n    end tell\nend run"
    );
    let out = Command::new("osascript").args(["-e", &script, "--", peer_id, payload]).output().await
        .map_err(|e| format!("osascript {label} failed: {e}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if stderr.contains("-1743") || stderr.to_ascii_lowercase().contains("not authorized") {
            return Err(format!("Messages.app Automation permission denied (-1743). Enable Automation -> Messages in macOS System Settings -> Privacy & Security. ({stderr})"));
        }
        return Err(format!("Messages.app {label} failed: {stderr}"));
    }
    Ok(())
}

/// Sends a text message (and optional local file attachments) via macOS Messages.app AppleScript.
pub async fn send_local_applescript(peer_id: &str, body: &str, media: &[Value]) -> Result<(), String> {
    if !cfg!(target_os = "macos") { return Err("AppleScript Messages sending is only available on macOS".into()); }
    if !body.trim().is_empty() {
        send_imessage_item(peer_id, body, "(item 2 of argv)", "send").await?;
    }
    for path in media.iter().filter_map(|item| media_str(item, "local_path")) {
        send_imessage_item(peer_id, path, "(POSIX file (item 2 of argv))", "media send").await?;
    }
    Ok(())
}

/// Runs the local Mac Messages.app relay daemon (`yori mac-bridge`).
pub async fn run_mac_bridge(hub_url: String, bridge_token: String, allowed_handle: Option<String>) -> Result<(), String> {
    if !cfg!(target_os = "macos") { return Err("yori mac-bridge can only run on macOS".into()); }
    let chat_db_path = PathBuf::from(std::env::var("HOME").map_err(|_| "HOME not set".to_string())?).join("Library/Messages/chat.db");
    let http = reqwest::Client::builder().timeout(Duration::from_secs(45)).build().map_err(|e| e.to_string())?;
    let hub = hub_url.trim_end_matches('/').to_string();
    let mut last_rowid = read_max_rowid(&chat_db_path).map_err(|e| format!("Could not read Messages chat.db (grant Full Disk Access): {e}"))?;
    eprintln!("yori mac-bridge connected to {hub} (starting at Messages ROWID {last_rowid})");

    loop {
        for row in read_new_messages(&chat_db_path, last_rowid).unwrap_or_default() {
            if allowed_handle.as_deref().is_some_and(|a| row.handle != a) || row.text.trim().is_empty() {
                last_rowid = last_rowid.max(row.rowid);
                continue;
            }
            let payload = json!({
                "peer_id": row.handle, "text": row.text, "external_msg_id": row.guid,
                "reply_to_external_id": row.reply_guid, "is_group": row.is_group, "media": [],
            });
            match http.post(format!("{hub}/api/hub/bridge/inbound")).bearer_auth(&bridge_token).json(&payload).send().await {
                Ok(r) if r.status().is_success() => last_rowid = last_rowid.max(row.rowid),
                Ok(r) => { eprintln!("yori mac-bridge inbound rejected (HTTP {}); holding ROWID cursor at {last_rowid}", r.status()); break; }
                Err(e) => { eprintln!("yori mac-bridge inbound failed ({e}); holding ROWID cursor at {last_rowid}"); break; }
            }
        }
        if let Ok(resp) = http.get(format!("{hub}/api/hub/bridge/outbox")).bearer_auth(&bridge_token).send().await {
            if resp.status().is_success() {
                if let Ok(v) = resp.json::<Value>().await {
                    for item in v["items"].as_array().into_iter().flatten() {
                        let (id, peer) = (item["id"].as_str().unwrap_or(""), item["peer_id"].as_str().unwrap_or(""));
                        if id.is_empty() || peer.is_empty() { continue; }
                        let media = item["media"].as_array().cloned().unwrap_or_default();
                        let ack = match send_local_applescript(peer, item["body"].as_str().unwrap_or(""), &media).await {
                            Ok(()) => json!({ "id": id, "ok": true }),
                            Err(err) => json!({ "id": id, "ok": false, "error": err }),
                        };
                        let _ = http.post(format!("{hub}/api/hub/bridge/ack")).bearer_auth(&bridge_token).json(&ack).send().await;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn open_chat_db_readonly(path: &std::path::Path) -> rusqlite::Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open_with_flags(
        path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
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
        "SELECT m.ROWID, m.guid, h.id, COALESCE(m.text, ''), m.thread_originator_guid, COALESCE(c.style, 45), COALESCE(c.guid, '')
         FROM message m JOIN handle h ON m.handle_id = h.ROWID
         LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID LEFT JOIN chat c ON c.ROWID = cmj.chat_id
         WHERE m.ROWID > ?1 AND m.is_from_me = 0 ORDER BY m.ROWID ASC LIMIT 50",
    )?;
    let rows = stmt.query_map([after_rowid], |r| {
        let (style, chat_guid): (i64, String) = (r.get(5).unwrap_or(45), r.get(6).unwrap_or_default());
        Ok(MacChatRow {
            rowid: r.get(0)?, guid: r.get(1)?, handle: r.get(2)?, text: r.get(3)?,
            reply_guid: r.get(4)?, is_group: style == 43 || chat_guid.contains(";+;"),
        })
    })?;
    rows.collect()
}
