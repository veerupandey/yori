use crate::channels::{
    check_media_size, get_cursor, intake_poller_msg, media_mime, media_name, media_str, media_url,
    poller_http_client, read_media_bytes, save_cursor, send_json_checked, ChannelSendError,
    InboundMessage,
};
use crate::config::{Config, TelegramConfig};
use crate::db::{Db, DEFAULT_TENANT};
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
    let text = msg["text"].as_str().or_else(|| msg["caption"].as_str()).unwrap_or("").trim().to_string();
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
        if let Some(fid) = msg.get(field).filter(|v| v.is_object()).and_then(|o| o["file_id"].as_str()) {
            let obj = &msg[field];
            let mime = obj["mime_type"].as_str().unwrap_or(def_mime);
            let fallback = if field == "audio" && mime.contains("ogg") { "audio.ogg" } else if field == "audio" && (mime.contains("mp4") || mime.contains("m4a")) { "audio.m4a" } else { def_name };
            media.push(json!({
                "kind": kind, "telegram_file_id": fid, "mime_type": mime,
                "name": obj["file_name"].as_str().filter(|s| !s.is_empty()).unwrap_or(fallback),
                "duration_secs": obj["duration"].as_i64(), "file_size": obj["file_size"].as_i64(),
            }));
        }
    }
    if text.is_empty() && media.is_empty() {
        return None;
    }
    let chat_type = msg["chat"]["type"].as_str().unwrap_or("");
    let is_group = matches!(chat_type, "group" | "supergroup" | "channel") || (chat_type.is_empty() && chat_id.starts_with('-'));
    Some(
        InboundMessage::new(tenant_id, "telegram", chat_id, text)
            .with_ids(
                msg["message_id"].as_i64().map(|n| n.to_string()),
                msg["reply_to_message"]["message_id"].as_i64().map(|n| n.to_string()),
                id_str(&msg["from"]["id"]),
            )
            .with_context("", media, is_group),
    )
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
    let username = val["result"]["username"].as_str().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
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
        let Some(fid) = media_str(item, "telegram_file_id").map(str::to_string) else { continue };
        if media_str(item, "url").is_some() { continue; }
        let label = media_name(item, "Telegram attachment").to_string();
        if !check_media_size(item, item["file_size"].as_i64(), MAX_TG_BYTES, &label) { continue; }
        let v = match http.get(tg_url(token, &format!("getFile?file_id={fid}"))).send().await {
            Ok(r) => match r.json::<Value>().await {
                Ok(v) => v,
                Err(e) => { item["download_error"] = json!(format!("{label}: invalid Telegram getFile response ({e})")); continue; }
            },
            Err(e) => { item["download_error"] = json!(format!("{label}: Telegram getFile failed ({e})")); continue; }
        };
        if v["ok"].as_bool() != Some(true) {
            item["download_error"] = json!(format!("{label}: {}", v["description"].as_str().unwrap_or("Telegram rejected getFile")));
        } else if check_media_size(item, v["result"]["file_size"].as_i64(), MAX_TG_BYTES, &label) {
            if let Some(fp) = v["result"]["file_path"].as_str().filter(|s| !s.is_empty()) {
                item["url"] = json!(format!("https://api.telegram.org/file/bot{token}/{fp}"));
                if media_str(item, "name").is_none() {
                    if let Some(name) = fp.rsplit('/').next().filter(|s| !s.is_empty()) { item["name"] = json!(name); }
                }
            } else {
                item["download_error"] = json!(format!("{label}: Telegram returned no file_path"));
            }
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
    let local_path = media_str(item, "local_path").unwrap_or("");
    let filename = media_name(item, "file");
    let mime = media_mime(item, "");
    let bytes = read_media_bytes(local_path, &format!("Telegram read {filename}"))
        .await
        .map_err(ChannelSendError::Permanent)?;
    let part = (!mime.is_empty())
        .then(|| reqwest::multipart::Part::bytes(bytes.clone()).file_name(filename.to_string()).mime_str(mime).ok())
        .flatten()
        .unwrap_or_else(|| reqwest::multipart::Part::bytes(bytes).file_name(filename.to_string()));
    let form = reqwest::multipart::Form::new().text("chat_id", chat_id.to_string()).part(field.to_string(), part);
    post_tg_req(http.post(format!("{base}/{method}")).multipart(form), method).await
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &TelegramConfig,
    chat_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    let token = cfg.bot_token.as_deref().ok_or_else(|| ChannelSendError::Permanent("TELEGRAM_BOT_TOKEN is not configured".into()))?;
    send_to_base(http, &format!("{}/bot{token}", tg_api_base()), chat_id, body, media).await
}

async fn send_to_base(
    http: &reqwest::Client,
    base: &str,
    chat_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    let (mut receipt, mut any_sent) = (None, false);
    if !body.trim().is_empty() {
        let req = http.post(format!("{base}/sendMessage")).json(&json!({ "chat_id": chat_id, "text": body, "disable_web_page_preview": true }));
        receipt = post_tg_req(req, "sendMessage").await?;
        any_sent = true;
    }
    for item in media {
        let mime = media_mime(item, "");
        let (method, field) = if mime.starts_with("image/") {
            ("sendPhoto", "photo")
        } else if mime.starts_with("video/") {
            ("sendVideo", "video")
        } else {
            ("sendDocument", "document")
        };
        let res = if media_str(item, "local_path").is_some() {
            post_telegram_file(http, base, chat_id, (method, field), item).await
        } else if let Some(url) = media_url(item, false) {
            post_tg_req(http.post(format!("{base}/{method}")).json(&json!({ "chat_id": chat_id, field: url })), method).await
        } else {
            continue;
        };
        match res {
            Ok(mid) => { any_sent = true; receipt = receipt.or(mid); }
            Err(err) if any_sent => {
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
        let http = poller_http_client(35, "telegram poller http");
        let (mut active_account, mut offset) = (String::new(), 0_i64);
        loop {
            let tg_cfg = db.lock().ok().map(|c| crate::db::resolve_telegram_config(&c, DEFAULT_TENANT, &cfg.telegram).0).unwrap_or_else(|| cfg.telegram.clone());
            let Some(token) = tg_cfg.bot_token.filter(|s| tg_cfg.poll && !s.is_empty()) else {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            };
            let account_key = token.split(':').next().unwrap_or("bot").to_string();
            if account_key != active_account {
                active_account = account_key.clone();
                offset = get_cursor(&db, "telegram", &account_key).unwrap_or(0);
            }
            let Ok(resp) = http.get(tg_url(&token, &format!("getUpdates?timeout=25&offset={offset}"))).send().await else {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            };
            if !resp.status().is_success() {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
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
                if let Some(u) = uid { msg.external_msg_id = Some(format!("upd:{u}")); }
                msg.provider_account = account_key.clone();
                let Some(created) = intake_poller_msg(&db, &mut msg, true, uid.map(|u| ("telegram", account_key.as_str(), &mut offset, u + 1)), "Telegram") else {
                    break;
                };
                if let Some(mid) = orig_msg_id { msg.external_msg_id = Some(mid); }
                if let Some(req_row) = created {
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
