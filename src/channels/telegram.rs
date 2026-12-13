use crate::channels::{
    get_cursor, persist_poller_inbound, save_cursor, send_json_checked, ChannelSendError,
    InboundMessage,
};
use crate::config::{Config, TelegramConfig};
use crate::db::{now_ms, Db, IntakeOutcome, DEFAULT_TENANT};
use crate::router::ChannelQueues;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

fn tg_api_base() -> String {
    std::env::var("YORI_TELEGRAM_API_BASE")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "https://api.telegram.org".into())
}

fn tg_url(token: &str, method: &str) -> String {
    format!("{}/bot{token}/{method}", tg_api_base())
}

pub fn parse_update(update: &Value, tenant_id: &str, allowed: &[String]) -> Option<InboundMessage> {
    let msg = update.get("message").or_else(|| update.get("edited_message"))?;
    let id_str = |v: &Value| v.as_i64().map(|n| n.to_string()).or_else(|| v.as_str().map(str::to_string));
    let chat_id = id_str(&msg["chat"]["id"])?;
    if !allowed.is_empty() && !allowed.iter().any(|id| id == &chat_id) {
        return None;
    }

    let text = msg["text"]
        .as_str()
        .or_else(|| msg["caption"].as_str())
        .unwrap_or("")
        .trim()
        .to_string();

    let mut media = Vec::new();
    if let Some(fid) = msg["photo"].as_array().and_then(|p| p.last()).and_then(|b| b["file_id"].as_str()) {
        media.push(json!({"kind": "image", "telegram_file_id": fid}));
    }
    for (field, kind, def_name, def_mime) in [
        ("document", "file", "attachment", "application/octet-stream"),
        ("voice", "audio", "voice-note.ogg", "audio/ogg"),
        ("audio", "audio", "audio.mp3", "audio/mpeg"),
        ("video", "video", "video.mp4", "video/mp4"),
        ("video_note", "video", "video-note.mp4", "video/mp4"),
    ] {
        if let Some(obj) = msg.get(field).filter(|v| v.is_object()) {
            if let Some(fid) = obj["file_id"].as_str() {
                let mime = obj["mime_type"].as_str().unwrap_or(def_mime);
                let fallback = if field == "audio" && mime.contains("ogg") { "audio.ogg" } else if field == "audio" && (mime.contains("mp4") || mime.contains("m4a")) { "audio.m4a" } else { def_name };
                media.push(json!({
                    "kind": kind, "telegram_file_id": fid, "mime_type": mime,
                    "name": obj["file_name"].as_str().filter(|s| !s.is_empty()).unwrap_or(fallback),
                    "duration_secs": obj["duration"].as_i64(), "file_size": obj["file_size"].as_i64(),
                }));
            }
        }
    }
    if text.is_empty() && media.is_empty() {
        return None;
    }

    let chat_type = msg["chat"]["type"].as_str().unwrap_or("");
    let is_group = matches!(chat_type, "group" | "supergroup" | "channel")
        || (chat_type.is_empty() && chat_id.starts_with('-'));

    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "telegram".into(),
        peer_id: chat_id,
        text,
        external_msg_id: msg["message_id"].as_i64().map(|n| n.to_string()),
        reply_to_external_id: msg["reply_to_message"]["message_id"].as_i64().map(|n| n.to_string()),
        media,
        received_at: now_ms(),
        provider_account: String::new(),
        sender_id: id_str(&msg["from"]["id"]),
        conversation_kind: if is_group { "group" } else { "private" }.into(),
    })
}

pub async fn get_me(http: &reqwest::Client, token: &str) -> Result<(i64, Option<String>), String> {
    let res = http.get(tg_url(token, "getMe")).send().await.map_err(|e| format!("Telegram getMe failed: {e}"))?;
    let status = res.status();
    let val: Value = res.json().await.unwrap_or(Value::Null);
    if !status.is_success() || val["ok"].as_bool() != Some(true) {
        let desc = val["description"].as_str().unwrap_or("Invalid Telegram bot token");
        return Err(format!("Telegram getMe HTTP {}: {desc}", status.as_u16()));
    }
    let id = val["result"]["id"].as_i64().unwrap_or(0);
    let username = val["result"]["username"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok((id, username))
}

pub async fn delete_webhook(http: &reqwest::Client, token: &str) {
    let _ = http.post(tg_url(token, "deleteWebhook")).json(&json!({ "drop_pending_updates": false })).send().await;
}

pub async fn send_typing(http: &reqwest::Client, token: &str, chat_id: &str) {
    let _ = http.post(tg_url(token, "sendChatAction")).json(&json!({ "chat_id": chat_id, "action": "typing" })).send().await;
}

pub async fn resolve_media_urls(http: &reqwest::Client, token: &str, media: &mut [Value]) {
    const MAX_TG_BYTES: i64 = 16 * 1024 * 1024;
    for item in media.iter_mut() {
        let Some(fid) = item["telegram_file_id"].as_str().filter(|s| !s.is_empty()).map(str::to_string) else { continue };
        if item["url"].as_str().is_some_and(|u| !u.is_empty()) { continue; }
        let label = item["name"].as_str().filter(|s| !s.is_empty()).unwrap_or("Telegram attachment").to_string();
        if item["file_size"].as_i64().is_some_and(|sz| sz > MAX_TG_BYTES) {
            item["download_error"] = json!(format!("{label} exceeds the 16 MB upload limit"));
            continue;
        }
        let v = match http.get(tg_url(token, &format!("getFile?file_id={fid}"))).send().await {
            Ok(r) => match r.json::<Value>().await {
                Ok(v) => v,
                Err(e) => { item["download_error"] = json!(format!("{label}: invalid Telegram getFile response ({e})")); continue; }
            },
            Err(e) => { item["download_error"] = json!(format!("{label}: Telegram getFile failed ({e})")); continue; }
        };
        if v["ok"].as_bool() != Some(true) {
            item["download_error"] = json!(format!("{label}: {}", v["description"].as_str().unwrap_or("Telegram rejected getFile")));
        } else if v["result"]["file_size"].as_i64().is_some_and(|sz| sz > MAX_TG_BYTES) {
            item["download_error"] = json!(format!("{label} exceeds the 16 MB upload limit"));
        } else if let Some(fp) = v["result"]["file_path"].as_str().filter(|s| !s.is_empty()) {
            item["url"] = json!(format!("https://api.telegram.org/file/bot{token}/{fp}"));
            if item["name"].as_str().is_none_or(str::is_empty) {
                if let Some(name) = fp.rsplit('/').next().filter(|s| !s.is_empty()) { item["name"] = json!(name); }
            }
        } else {
            item["download_error"] = json!(format!("{label}: Telegram returned no file_path"));
        }
    }
}

async fn post_tg_req(req: reqwest::RequestBuilder, method: &str) -> Result<Option<String>, ChannelSendError> {
    let label = format!("Telegram {method}");
    let v = send_json_checked(req, &label, &label).await?;
    Ok(v["result"]["message_id"].as_i64().map(|m| m.to_string()))
}

async fn post_telegram_file(
    http: &reqwest::Client,
    base: &str,
    chat_id: &str,
    (method, field): (&str, &str),
    item: &Value,
) -> Result<Option<String>, ChannelSendError> {
    let local_path = item["local_path"].as_str().unwrap_or("");
    let filename = item["name"].as_str().filter(|s| !s.is_empty()).unwrap_or("file");
    let mime = item["mime_type"].as_str().unwrap_or("");
    let bytes = tokio::fs::read(local_path)
        .await
        .map_err(|e| ChannelSendError::Permanent(format!("Telegram read {filename}: {e}")))?;
    let part = (!mime.is_empty())
        .then(|| reqwest::multipart::Part::bytes(bytes.clone()).file_name(filename.to_string()).mime_str(mime).ok())
        .flatten()
        .unwrap_or_else(|| reqwest::multipart::Part::bytes(bytes).file_name(filename.to_string()));
    let form = reqwest::multipart::Form::new()
        .text("chat_id", chat_id.to_string())
        .part(field.to_string(), part);
    post_tg_req(http.post(format!("{base}/{method}")).multipart(form), method).await
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &TelegramConfig,
    chat_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    let token = cfg
        .bot_token
        .as_deref()
        .ok_or_else(|| ChannelSendError::Permanent("TELEGRAM_BOT_TOKEN is not configured".into()))?;
    send_to_base(http, &format!("{}/bot{token}", tg_api_base()), chat_id, body, media).await
}

async fn send_to_base(
    http: &reqwest::Client,
    base: &str,
    chat_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    let mut receipt = None;
    let mut any_sent = false;

    if !body.trim().is_empty() {
        let req = http
            .post(format!("{base}/sendMessage"))
            .json(&json!({ "chat_id": chat_id, "text": body, "disable_web_page_preview": true }));
        receipt = post_tg_req(req, "sendMessage").await?;
        any_sent = true;
    }

    for item in media {
        let mime = item["mime_type"].as_str().unwrap_or("");
        let (method, field) = if mime.starts_with("image/") {
            ("sendPhoto", "photo")
        } else if mime.starts_with("video/") {
            ("sendVideo", "video")
        } else {
            ("sendDocument", "document")
        };
        let res = if item["local_path"].as_str().is_some_and(|s| !s.is_empty()) {
            post_telegram_file(http, base, chat_id, (method, field), item).await
        } else if let Some(url) = item["url"].as_str().filter(|u| u.starts_with("https://")) {
            let req = http.post(format!("{base}/{method}")).json(&json!({ "chat_id": chat_id, field: url }));
            post_tg_req(req, method).await
        } else {
            continue;
        };
        match res {
            Ok(mid) => {
                any_sent = true;
                receipt = receipt.or(mid);
            }
            Err(err) if any_sent => {
                // Text or an earlier media part already succeeded: mark Uncertain so outbox
                // never blindly retries and duplicates text.
                return Err(ChannelSendError::Uncertain(format!(
                    "Telegram partial delivery (prior part already sent; trailing media failed: {})",
                    err.into_message()
                )));
            }
            Err(err) => return Err(err),
        }
    }
    Ok(receipt)
}

pub fn spawn_poller(db: Db, cfg: Arc<Config>, queues: Arc<ChannelQueues>) {
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(35))
            .build()
            .expect("telegram poller http");
        let mut active_account = String::new();
        let mut offset: i64 = 0;

        loop {
            let tg_cfg = db
                .lock()
                .ok()
                .map(|conn| crate::db::resolve_telegram_config(&conn, DEFAULT_TENANT, &cfg.telegram).0)
                .unwrap_or_else(|| cfg.telegram.clone());
            let poll_enabled = tg_cfg.poll;
            let Some(token) = tg_cfg.bot_token.filter(|s| poll_enabled && !s.is_empty()) else {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            };
            let account_key = token.split(':').next().unwrap_or("bot").to_string();
            if account_key != active_account {
                active_account = account_key.clone();
                offset = get_cursor(&db, "telegram", &account_key).unwrap_or(0);
            }

            let url = tg_url(&token, &format!("getUpdates?timeout=25&offset={offset}"));
            let resp = match http.get(&url).send().await {
                Ok(r) if r.status().is_success() => r,
                _ => {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    continue;
                }
            };
            let Ok(v) = resp.json::<Value>().await else { continue };
            for upd in v["result"].as_array().into_iter().flatten() {
                let uid = upd["update_id"].as_i64();
                let Some(mut msg) = parse_update(upd, DEFAULT_TENANT, &tg_cfg.allowed_chat_ids) else {
                    if let Some(u) = uid {
                        offset = offset.max(u + 1);
                        save_cursor(&db, "telegram", &account_key, offset);
                    }
                    continue;
                };
                let orig_msg_id = msg.external_msg_id.clone();
                if let Some(u) = uid {
                    msg.external_msg_id = Some(format!("upd:{u}"));
                }
                if !msg.media.is_empty() {
                    resolve_media_urls(&http, &token, &mut msg.media).await;
                }
                msg.provider_account = account_key.clone();
                let Some(Ok(outcome)) = persist_poller_inbound(&db, &mut msg, true) else {
                    eprintln!("Telegram durable intake failed; halting cursor advance");
                    break;
                };
                if let Some(mid) = orig_msg_id {
                    msg.external_msg_id = Some(mid);
                }
                if let Some(u) = uid {
                    let next_offset = offset.max(u + 1);
                    if !save_cursor(&db, "telegram", &account_key, next_offset) {
                        break;
                    }
                    offset = next_offset;
                }
                if let IntakeOutcome::Created(req_row) = outcome {
                    let (http_c, tok_c, peer_c) = (http.clone(), token.clone(), msg.peer_id.clone());
                    let stop_typing = Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let stop_c = stop_typing.clone();
                    tokio::spawn(async move {
                        while !stop_c.load(std::sync::atomic::Ordering::Relaxed) {
                            send_typing(&http_c, &tok_c, &peer_c).await;
                            tokio::time::sleep(Duration::from_secs(4)).await;
                        }
                    });
                    let (db_c, cfg_c, q_c) = (db.clone(), cfg.clone(), queues.clone());
                    tokio::spawn(async move {
                        let _ = crate::router::handle_durable_inbound(db_c, cfg_c, q_c, req_row, msg).await;
                        stop_typing.store(true, std::sync::atomic::Ordering::Relaxed);
                    });
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_update_respects_allowed_chat_ids_and_extracts_media() {
        let update = json!({
            "update_id": 9001,
            "message": {
                "message_id": 42,
                "from": { "id": 777 },
                "chat": { "id": 123456, "type": "private" },
                "caption": "Here is the receipt",
                "photo": [
                    { "file_id": "thumb_1" },
                    { "file_id": "full_2" }
                ],
                "document": {
                    "file_id": "doc_3",
                    "file_name": "invoice.pdf",
                    "mime_type": "application/pdf"
                }
            }
        });

        assert!(parse_update(&update, "default", &["999999".into()]).is_none());

        let msg = parse_update(&update, "default", &["123456".into()]).unwrap();
        assert_eq!(msg.peer_id, "123456");
        assert_eq!(msg.sender_id.as_deref(), Some("777"));
        assert_eq!(msg.external_msg_id.as_deref(), Some("42"));
        assert_eq!(msg.conversation_kind, "private");
        assert_eq!(msg.text, "Here is the receipt");
        assert_eq!(msg.media.len(), 2);
        assert_eq!(msg.media[0]["telegram_file_id"], "full_2");
        assert_eq!(msg.media[1]["telegram_file_id"], "doc_3");
        assert_eq!(msg.media[1]["name"], "invoice.pdf");
    }

    #[tokio::test]
    async fn parse_update_rich_media_and_oversized_guard() {
        let msg = parse_update(&json!({
            "update_id": 9002,
            "message": { "message_id": 43, "from": { "id": 777 }, "chat": { "id": 123456, "type": "private" },
                "voice": { "file_id": "voice_fid_1", "mime_type": "audio/ogg", "duration": 14, "file_size": 24576 } }
        }), "default", &[]).unwrap();
        assert!(msg.text.is_empty() && msg.media[0]["kind"] == "audio" && msg.media[0]["name"] == "voice-note.ogg");

        let msg2 = parse_update(&json!({
            "update_id": 9003,
            "message": { "message_id": 44, "from": { "id": 777 }, "chat": { "id": 123456, "type": "private" },
                "audio": { "file_id": "aud_1", "mime_type": "audio/mp4", "file_name": "memo.m4a" },
                "video_note": { "file_id": "vn_1", "duration": 9 } }
        }), "default", &[]).unwrap();
        assert_eq!((msg2.media.len(), msg2.media[0]["name"].as_str(), msg2.media[1]["kind"].as_str()), (2, Some("memo.m4a"), Some("video")));

        let mut big = vec![json!({"kind": "audio", "telegram_file_id": "too_big_1", "name": "long.ogg", "file_size": 20 * 1024 * 1024})];
        resolve_media_urls(&reqwest::Client::new(), "fake-tok", &mut big).await;
        assert!(big[0]["url"].is_null() && big[0]["download_error"].as_str().is_some_and(|e| e.contains("16 MB")));
    }

    #[tokio::test]
    async fn send_returns_uncertain_partial_failure_after_text_succeeds() {
        use axum::routing::post;
        let app = axum::Router::new()
            .route(
                "/sendMessage",
                post(|| async { axum::Json(json!({ "ok": true, "result": { "message_id": 101 } })) }),
            )
            .route(
                "/sendDocument",
                post(|| async {
                    (
                        axum::http::StatusCode::TOO_MANY_REQUESTS,
                        axum::Json(json!({ "ok": false, "description": "rate limited" })),
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tmp = tempfile::tempdir().unwrap();
        let file_path = tmp.path().join("report.pdf");
        std::fs::write(&file_path, b"%PDF-1.4").unwrap();

        let http = reqwest::Client::new();
        let base = format!("http://{addr}");
        let media = vec![json!({
            "local_path": file_path.to_string_lossy().to_string(),
            "name": "report.pdf",
            "mime_type": "application/pdf",
        })];
        let res = send_to_base(&http, &base, "123456", "Report attached", &media).await;
        match res {
            Err(crate::channels::ChannelSendError::Uncertain(msg)) => {
                assert!(msg.contains("partial delivery"), "unexpected message: {msg}");
            }
            other => panic!("expected Uncertain partial-delivery error, got {other:?}"),
        }
    }
}
