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
        let mut last_rowid: Option<i64> = None;
        let mut logged_denied = false;
        let mut logged_active = false;
        loop {
            let cur = match last_rowid {
                Some(id) => id,
                None => match get_cursor(&db, "mac_imessage", "local") {
                    Ok(Some(id)) => {
                        last_rowid = Some(id);
                        id
                    }
                    Err(e) => {
                        eprintln!("Mac Messages cursor lookup failed (will retry without skipping): {e}");
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                    Ok(None) => match read_max_rowid(&chat_db_path) {
                        Ok(id) => {
                            if !save_cursor(&db, "mac_imessage", "local", id) {
                                eprintln!("Mac Messages failed to persist initial cursor {id}; retrying");
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                continue;
                            }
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
                            let next = cursor.max(row.rowid);
                            if !save_cursor(&db, "mac_imessage", "local", next) { break; }
                            cursor = next;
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

#[derive(Debug, Clone)]
pub struct MacSendError {
    pub message: String,
    /// True ONLY when zero physical AppleScript delivery operation was attempted.
    pub retryable: bool,
}

/// Sends a text message (and optional local file attachments) via macOS Messages.app AppleScript.
pub async fn send_local_applescript(peer_id: &str, body: &str, media: &[Value]) -> Result<(), MacSendError> {
    if !cfg!(target_os = "macos") {
        return Err(MacSendError { message: "AppleScript Messages sending is only available on macOS".into(), retryable: false });
    }
    let mut sent_any = false;
    if !body.trim().is_empty() {
        send_imessage_item(peer_id, body, "(item 2 of argv)", "send").await.map_err(|message| MacSendError { message, retryable: false })?;
        sent_any = true;
    }
    for path in media.iter().filter_map(|item| media_str(item, "local_path")) {
        send_imessage_item(peer_id, path, "(POSIX file (item 2 of argv))", "media send").await.map_err(|message| MacSendError { message, retryable: false })?;
        sent_any = true;
    }
    if !sent_any && !media.is_empty() {
        return Err(MacSendError {
            message: "macOS Messages cannot send attachments without a local file path".into(),
            retryable: false,
        });
    }
    Ok(())
}

/// Materializes remote Hub-staged attachments onto the Mac Bridge machine before invoking AppleScript
/// so remote VPS Hubs can deliver files through local Messages.app without sharing a filesystem.
pub(crate) async fn materialize_bridge_media(
    http: &reqwest::Client,
    hub_base: &str,
    media: &[Value],
) -> Result<(Vec<Value>, Vec<PathBuf>), MacSendError> {
    if media.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut out = Vec::with_capacity(media.len());
    let mut temps: Vec<PathBuf> = Vec::new();
    let cleanup = |paths: &[PathBuf]| {
        for p in paths {
            let _ = std::fs::remove_file(p);
        }
    };
    let dir = std::env::temp_dir().join("yori-bridge-media");
    let mut dir_ready = false;
    for item in media {
        let mut cloned = item.clone();
        if media_str(&cloned, "local_path").is_some_and(|p| std::path::Path::new(p).is_file()) {
            out.push(cloned);
            continue;
        }
        let name = cloned["name"]
            .as_str()
            .or_else(|| cloned["filename"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("attachment.bin");
        let clean_name: String = name
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
            .take(80)
            .collect();
        let safe_name = if clean_name.is_empty() { "attachment.bin" } else { &clean_name };
        let raw_url = cloned["url"].as_str().map(str::trim).filter(|s| !s.is_empty());
        let resolved_url = match raw_url {
            Some(u) if u.starts_with("https://") || u.starts_with("http://") => u.to_string(),
            Some(u) if u.starts_with('/') => format!("{}{u}", hub_base.trim_end_matches('/')),
            _ => {
                cleanup(&temps);
                return Err(MacSendError {
                    message: format!("Attachment {safe_name} is not available locally on Mac Bridge and has no download URL"),
                    retryable: false,
                });
            }
        };
        let resp = match http.get(&resolved_url).send().await {
            Ok(r) if r.status().is_success() => r,
            Ok(r) => {
                cleanup(&temps);
                return Err(MacSendError {
                    message: format!("Failed to fetch attachment {safe_name} from Hub (HTTP {})", r.status().as_u16()),
                    retryable: r.status().is_server_error() || r.status().as_u16() == 429,
                });
            }
            Err(e) => {
                cleanup(&temps);
                return Err(MacSendError {
                    message: format!("Failed to fetch attachment {safe_name} from Hub: {e}"),
                    retryable: true,
                });
            }
        };
        let bytes = match crate::channels::read_bounded_body(resp, crate::config::policy::MAX_FILE_BYTES).await {
            Ok(b) => b,
            Err(crate::channels::BoundedReadError::TooLarge) => {
                cleanup(&temps);
                return Err(MacSendError {
                    message: format!("Attachment {safe_name} exceeds the {} MB limit", crate::config::policy::MAX_FILE_BYTES / (1024 * 1024)),
                    retryable: false,
                });
            }
            Err(crate::channels::BoundedReadError::Transport(e)) => {
                cleanup(&temps);
                return Err(MacSendError {
                    message: format!("Interrupted downloading attachment {safe_name}: {e}"),
                    retryable: true,
                });
            }
        };
        if bytes.is_empty() {
            cleanup(&temps);
            return Err(MacSendError {
                message: format!("Downloaded attachment {safe_name} was empty"),
                retryable: false,
            });
        }
        if !dir_ready {
            let _ = std::fs::create_dir_all(&dir);
            dir_ready = true;
        }
        let tmp_path = dir.join(format!("{}-{safe_name}", uuid::Uuid::new_v4().simple()));
        if let Err(e) = std::fs::write(&tmp_path, &bytes) {
            cleanup(&temps);
            return Err(MacSendError {
                message: format!("Failed to write local bridge attachment {safe_name}: {e}"),
                retryable: true,
            });
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600));
        }
        if let Some(obj) = cloned.as_object_mut() {
            obj.insert("local_path".into(), json!(tmp_path.to_string_lossy()));
        }
        temps.push(tmp_path);
        out.push(cloned);
    }
    Ok((out, temps))
}

fn bridge_cursor_path(hub_url: &str, allowed_handle: Option<&str>) -> Option<PathBuf> {
    let home = std::env::var("HOME").ok()?;
    let key = format!("{}|{}", hub_url.trim().trim_end_matches('/'), allowed_handle.unwrap_or("").trim());
    let hash = &crate::auth::sha256_hex(&key)[..12];
    Some(PathBuf::from(home).join(".yori").join(format!("mac-bridge-cursor-{hash}.txt")))
}

fn load_bridge_cursor(path: &std::path::Path) -> Result<Option<i64>, String> {
    match std::fs::read_to_string(path) {
        Ok(raw) => {
            let id = raw.trim().parse::<i64>().map_err(|e| format!("invalid bridge cursor '{}': {e}", path.display()))?;
            if id < 0 { return Err(format!("negative bridge cursor {id} in '{}'", path.display())); }
            Ok(Some(id))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("failed to read bridge cursor '{}': {e}", path.display())),
    }
}

fn save_bridge_cursor(path: &std::path::Path, rowid: i64) -> Result<(), String> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create bridge cursor dir failed: {e}"))?;
    }
    let tmp = path.with_extension("txt.tmp");
    let mut f = std::fs::File::create(&tmp).map_err(|e| format!("write bridge cursor failed: {e}"))?;
    f.write_all(format!("{rowid}\n").as_bytes()).map_err(|e| format!("write bridge cursor failed: {e}"))?;
    f.sync_all().map_err(|e| format!("sync bridge cursor failed: {e}"))?;
    drop(f);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("chmod bridge cursor failed: {e}"))?;
    }
    std::fs::rename(&tmp, path).map_err(|e| format!("commit bridge cursor failed: {e}"))?;
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        std::fs::File::open(parent)
            .and_then(|d| d.sync_all())
            .map_err(|e| format!("sync bridge cursor dir failed: {e}"))?;
    }
    Ok(())
}

fn resolve_initial_bridge_cursor(cursor_path: Option<&std::path::Path>, max_rowid: i64) -> Result<i64, String> {
    let persisted = match cursor_path {
        Some(p) => load_bridge_cursor(p)?,
        None => None,
    };
    let chosen = match persisted {
        Some(saved) if saved <= max_rowid => saved,
        _ => max_rowid,
    };
    if let Some(p) = cursor_path {
        save_bridge_cursor(p, chosen)?;
    }
    Ok(chosen)
}

/// Runs the local Mac Messages.app relay daemon (`yori mac-bridge`).
pub async fn run_mac_bridge(hub_url: String, bridge_token: String, allowed_handle: Option<String>) -> Result<(), String> {
    if !cfg!(target_os = "macos") { return Err("yori mac-bridge can only run on macOS".into()); }
    let chat_db_path = PathBuf::from(std::env::var("HOME").map_err(|_| "HOME not set".to_string())?).join("Library/Messages/chat.db");
    let http = reqwest::Client::builder().timeout(Duration::from_secs(45)).build().map_err(|e| e.to_string())?;
    let hub = hub_url.trim_end_matches('/').to_string();
    let cursor_path = bridge_cursor_path(&hub, allowed_handle.as_deref());
    // Sample baseline ROWID ONCE before retries so retrying a failed cursor save never skips intervening messages.
    let initial_max_rowid = read_max_rowid(&chat_db_path).map_err(|e| format!("Could not read Messages chat.db (grant Full Disk Access): {e}"))?;
    let mut last_rowid = loop {
        match resolve_initial_bridge_cursor(cursor_path.as_deref(), initial_max_rowid) {
            Ok(id) => break id,
            Err(e) => {
                eprintln!("yori mac-bridge cursor init failed (retrying; delete corrupt cursor file to reset): {e}");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    };
    if let Ok(entries) = std::fs::read_dir(std::env::temp_dir().join("yori-bridge-media")) {
        let cutoff = std::time::SystemTime::now().checked_sub(Duration::from_secs(300));
        for entry in entries.flatten() {
            if let Some(c) = cutoff {
                if entry.metadata().ok().and_then(|m| m.modified().ok()).is_some_and(|t| t < c) {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }
    eprintln!("yori mac-bridge connected to {hub} (starting at Messages ROWID {last_rowid})");

    loop {
        for row in read_new_messages(&chat_db_path, last_rowid).unwrap_or_default() {
            if allowed_handle.as_deref().is_some_and(|a| row.handle != a) || row.text.trim().is_empty() {
                let next = last_rowid.max(row.rowid);
                if let Some(ref p) = cursor_path {
                    if let Err(e) = save_bridge_cursor(p, next) { eprintln!("yori mac-bridge cursor save failed: {e}"); break; }
                }
                last_rowid = next;
                continue;
            }
            let payload = json!({
                "peer_id": row.handle, "text": row.text, "external_msg_id": row.guid,
                "reply_to_external_id": row.reply_guid, "is_group": row.is_group, "media": [],
            });
            match http.post(format!("{hub}/api/hub/bridge/inbound")).bearer_auth(&bridge_token).json(&payload).send().await {
                Ok(r) if r.status().is_success() => {
                    let accepted = r.json::<Value>().await.ok().and_then(|v| v["accepted"].as_bool()) == Some(true);
                    if !accepted {
                        eprintln!("yori mac-bridge inbound lacked accepted=true receipt; holding ROWID cursor at {last_rowid}");
                        break;
                    }
                    let next = last_rowid.max(row.rowid);
                    if let Some(ref p) = cursor_path {
                        if let Err(e) = save_bridge_cursor(p, next) { eprintln!("yori mac-bridge cursor save failed: {e}"); break; }
                    }
                    last_rowid = next;
                }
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
                        let fence = item["fence"].as_i64();
                        let send_res = match materialize_bridge_media(&http, &hub, &media).await {
                            Ok((resolved_media, temp_files)) => {
                                let res = send_local_applescript(peer, item["body"].as_str().unwrap_or(""), &resolved_media).await;
                                if !temp_files.is_empty() {
                                    // Messages.app copies POSIX file attachments asynchronously after osascript returns;
                                    // retain temp files for a short grace window on success and delete immediately on error.
                                    if res.is_ok() {
                                        tokio::spawn(async move {
                                            tokio::time::sleep(Duration::from_secs(60)).await;
                                            for p in temp_files { let _ = std::fs::remove_file(p); }
                                        });
                                    } else {
                                        for p in temp_files { let _ = std::fs::remove_file(p); }
                                    }
                                }
                                res
                            }
                            Err(err) => Err(err),
                        };
                        let ack = match send_res {
                            Ok(()) => json!({ "id": id, "ok": true, "fence": fence, "receipt": format!("mac-bridge:{id}") }),
                            Err(err) => json!({ "id": id, "ok": false, "error": err.message, "retryable": err.retryable, "fence": fence }),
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

/// Decodes the UTF-8 message text stored in Apple's `NSAttributedString` `streamtyped`
/// (`attributedBody`) column used by macOS Ventura+ Messages.app when `message.text` is NULL.
pub(crate) fn decode_attributed_body(blob: &[u8]) -> Option<String> {
    const MARKER: &[u8] = b"NSString";
    let mut search_from = 0usize;
    while let Some(rel) = blob[search_from..].windows(MARKER.len()).position(|w| w == MARKER) {
        let after_marker = search_from + rel + MARKER.len();
        let scan_end = (after_marker + 16).min(blob.len());
        if let Some(plus_rel) = blob[after_marker..scan_end].iter().position(|&b| b == b'+') {
            let len_pos = after_marker + plus_rel + 1;
            if let Some(decoded) = decode_typedstream_utf8(blob, len_pos) {
                let cleaned = decoded.replace('\u{FFFC}', "");
                let trimmed = cleaned.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
        search_from = after_marker;
    }
    None
}

fn decode_typedstream_utf8(blob: &[u8], pos: usize) -> Option<&str> {
    let first = *blob.get(pos)?;
    let (len, start): (usize, usize) = match first {
        0x00..=0x7f => (first as usize, pos + 1),
        0x81 => {
            let bytes: [u8; 2] = blob.get(pos + 1..pos + 3)?.try_into().ok()?;
            (u16::from_le_bytes(bytes) as usize, pos + 3)
        }
        0x82 => {
            let bytes: [u8; 4] = blob.get(pos + 1..pos + 5)?.try_into().ok()?;
            (u32::from_le_bytes(bytes) as usize, pos + 5)
        }
        0x83 => {
            let bytes: [u8; 8] = blob.get(pos + 1..pos + 9)?.try_into().ok()?;
            (usize::try_from(u64::from_le_bytes(bytes)).ok()?, pos + 9)
        }
        _ => return None,
    };
    let end = start.checked_add(len)?;
    let slice = blob.get(start..end)?;
    std::str::from_utf8(slice).ok()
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
    let has_attachments: bool = conn
        .query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='message_attachment_join')", [], |r| r.get(0))
        .unwrap_or(false);
    let att_expr = if has_attachments {
        "(SELECT GROUP_CONCAT(COALESCE(NULLIF(a.transfer_name, ''), a.filename, 'attachment'), '\n')
          FROM message_attachment_join maj JOIN attachment a ON a.ROWID = maj.attachment_id
          WHERE maj.message_id = m.ROWID)"
    } else {
        "NULL"
    };
    let sql = format!(
        "SELECT m.ROWID, m.guid, h.id, COALESCE(m.text, ''), m.attributedBody, m.thread_originator_guid,
                COALESCE(c.style, 45), COALESCE(c.guid, ''), {att_expr}
         FROM message m JOIN handle h ON m.handle_id = h.ROWID
         LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID LEFT JOIN chat c ON c.ROWID = cmj.chat_id
         WHERE m.ROWID > ?1 AND m.is_from_me = 0 ORDER BY m.ROWID ASC LIMIT 50"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([after_rowid], |r| {
        let raw_text: String = r.get(3)?;
        let attr_blob: Option<Vec<u8>> = r.get(4).ok().flatten();
        let mut text = if !raw_text.trim().is_empty() {
            raw_text
        } else {
            attr_blob.as_deref().and_then(decode_attributed_body).unwrap_or_default()
        };
        if let Ok(Some(att_raw)) = r.get::<_, Option<String>>(8) {
            let names: Vec<String> = att_raw
                .lines()
                .filter_map(|raw| {
                    let base = std::path::Path::new(raw.trim()).file_name().and_then(|s| s.to_str()).unwrap_or(raw.trim()).trim();
                    (!base.is_empty()).then(|| base.chars().take(64).collect::<String>())
                })
                .take(4)
                .collect();
            if !names.is_empty() {
                let note = format!("[Note: Sender attached {} via Mac Messages, which cannot be read directly on this bridge.]", names.join(", "));
                if text.trim().is_empty() { text = note; } else { text = format!("{text}\n\n{note}"); }
            }
        }
        let (style, chat_guid): (i64, String) = (r.get(6).unwrap_or(45), r.get(7).unwrap_or_default());
        Ok(MacChatRow {
            rowid: r.get(0)?, guid: r.get(1)?, handle: r.get(2)?, text,
            reply_guid: r.get(5)?, is_group: style == 43 || chat_guid.contains(";+;"),
        })
    })?;
    rows.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fake_streamtyped(text: &str) -> Vec<u8> {
        let bytes = text.as_bytes();
        let mut out = b"\x04\x0bstreamtyped\x81\xe8\x03\x84\x01@\x84\x84\x84\x12NSAttributedString\x00\x84\x84\x08NSObject\x00\x85\x92\x84\x84\x84\x08NSString\x01\x94\x84\x01+".to_vec();
        if bytes.len() < 0x80 {
            out.push(bytes.len() as u8);
        } else if bytes.len() <= u16::MAX as usize {
            out.push(0x81);
            out.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
        } else {
            out.push(0x82);
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        }
        out.extend_from_slice(bytes);
        out.extend_from_slice(b"\x86\x84\x02iI\x01");
        out
    }

    #[test]
    fn decode_attributed_body_handles_short_medium_utf8_and_malformed() {
        assert_eq!(decode_attributed_body(&fake_streamtyped("Call Alex at 3pm")).as_deref(), Some("Call Alex at 3pm"));
        let medium = format!("✈️ Flight update — {}", "check itinerary ".repeat(12));
        assert!(medium.len() >= 128);
        assert_eq!(decode_attributed_body(&fake_streamtyped(&medium)).as_deref(), Some(medium.trim()));
        assert_eq!(decode_attributed_body(&fake_streamtyped("\u{FFFC}See photo")).as_deref(), Some("See photo"));
        assert!(decode_attributed_body(b"not a typedstream").is_none());
        // Truncated length header must fail safely without panic.
        assert!(decode_attributed_body(b"NSString\x01\x94\x84\x01+\x81\xff\x00short").is_none());
    }

    #[test]
    fn read_new_messages_decodes_attributed_body_when_text_is_null() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("chat.db");
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE handle (ROWID INTEGER PRIMARY KEY, id TEXT);
             CREATE TABLE chat (ROWID INTEGER PRIMARY KEY, style INTEGER, guid TEXT);
             CREATE TABLE message (ROWID INTEGER PRIMARY KEY, guid TEXT, handle_id INTEGER, text TEXT, attributedBody BLOB, thread_originator_guid TEXT, is_from_me INTEGER);
             CREATE TABLE chat_message_join (chat_id INTEGER, message_id INTEGER);
             INSERT INTO handle VALUES (1, '+15551234567');
             INSERT INTO chat VALUES (1, 45, 'iMessage;-;+15551234567');",
        ).unwrap();
        conn.execute(
            "INSERT INTO message VALUES (10, 'g1', 1, NULL, ?1, NULL, 0)",
            rusqlite::params![fake_streamtyped("Decoded from attributedBody")],
        ).unwrap();
        conn.execute(
            "INSERT INTO message VALUES (11, 'g2', 1, 'Plain text wins', ?1, NULL, 0)",
            rusqlite::params![fake_streamtyped("Ignored fallback")],
        ).unwrap();
        conn.execute("INSERT INTO chat_message_join VALUES (1, 10), (1, 11)", []).unwrap();
        drop(conn);

        let rows = read_new_messages(&db_path, 0).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].text, "Decoded from attributedBody");
        assert_eq!(rows[1].text, "Plain text wins");
    }

    #[test]
    fn bridge_cursor_persists_resumes_offline_and_resets_on_db_recreation() {
        let dir = tempfile::tempdir().unwrap();
        let cursor = dir.path().join("mac-bridge-cursor.txt");
        assert_eq!(resolve_initial_bridge_cursor(Some(&cursor), 500).unwrap(), 500);
        assert_eq!(load_bridge_cursor(&cursor).unwrap(), Some(500));
        // Offline messages arrived (max_rowid advanced to 512): resume from persisted 500!
        assert_eq!(resolve_initial_bridge_cursor(Some(&cursor), 512).unwrap(), 500);
        save_bridge_cursor(&cursor, 0).unwrap();
        assert_eq!(load_bridge_cursor(&cursor).unwrap(), Some(0), "valid zero cursor must be preserved");
        assert_eq!(resolve_initial_bridge_cursor(Some(&cursor), 512).unwrap(), 0);
        save_bridge_cursor(&cursor, 512).unwrap();
        assert_eq!(load_bridge_cursor(&cursor).unwrap(), Some(512));
        // If chat.db was recreated with lower ROWIDs (max_rowid = 10), reset cleanly to 10.
        assert_eq!(resolve_initial_bridge_cursor(Some(&cursor), 10).unwrap(), 10);
        // Corrupt/unreadable cursor MUST return Err instead of skipping offline backlog.
        std::fs::write(&cursor, "corrupt\n").unwrap();
        assert!(resolve_initial_bridge_cursor(Some(&cursor), 600).is_err());
    }

    #[tokio::test]
    async fn bridge_materializes_remote_hub_attachment() {
        use axum::{routing::get, Router};
        let app = Router::new().route("/api/media/tok1/sig1/report.pdf", get(|| async { b"%PDF-1.4 remote".as_slice() }));
        let addr = crate::integration_tests::spawn_router(app).await;
        let hub = format!("http://{addr}");
        let http = reqwest::Client::new();
        let media = vec![json!({
            "local_path": "/nonexistent-vps-path/report.pdf",
            "url": format!("{hub}/api/media/tok1/sig1/report.pdf"),
            "name": "report.pdf",
            "mime_type": "application/pdf"
        })];
        let (resolved, temps) = materialize_bridge_media(&http, &hub, &media).await.unwrap();
        assert_eq!(temps.len(), 1);
        let lp = resolved[0]["local_path"].as_str().unwrap();
        assert_eq!(std::fs::read(lp).unwrap(), b"%PDF-1.4 remote");
        for p in temps {
            let _ = std::fs::remove_file(p);
        }
    }
}
