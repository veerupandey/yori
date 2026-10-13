use crate::channels::InboundMessage;
use crate::config::{Config, TelegramConfig};
use crate::db::{now_ms, Db, DEFAULT_TENANT};
use crate::router::{self, ChannelQueues};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

pub fn parse_update(update: &Value, tenant_id: &str, allowed: &[String]) -> Option<InboundMessage> {
    let msg = update
        .get("message")
        .or_else(|| update.get("edited_message"))?;
    let chat_id = msg["chat"]["id"]
        .as_i64()
        .map(|n| n.to_string())
        .or_else(|| msg["chat"]["id"].as_str().map(str::to_string))?;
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
    if let Some(photos) = msg["photo"].as_array() {
        if let Some(best) = photos.last() {
            if let Some(fid) = best["file_id"].as_str() {
                media.push(json!({"kind": "image", "telegram_file_id": fid}));
            }
        }
    }
    if let Some(doc) = msg.get("document").filter(|v| v.is_object()) {
        if let Some(fid) = doc["file_id"].as_str() {
            media.push(json!({
                "kind": "file",
                "telegram_file_id": fid,
                "name": doc["file_name"].as_str().unwrap_or("attachment"),
                "mime_type": doc["mime_type"].as_str().unwrap_or("application/octet-stream"),
            }));
        }
    }
    if text.is_empty() && media.is_empty() {
        return None;
    }

    let external_msg_id = msg["message_id"].as_i64().map(|n| n.to_string());
    let reply_to_external_id = msg["reply_to_message"]["message_id"]
        .as_i64()
        .map(|n| n.to_string());

    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "telegram".into(),
        peer_id: chat_id,
        text,
        external_msg_id,
        reply_to_external_id,
        media,
        received_at: now_ms(),
    })
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &TelegramConfig,
    chat_id: &str,
    body: &str,
    media: &[Value],
) -> Result<(), String> {
    let token = cfg
        .bot_token
        .as_deref()
        .ok_or_else(|| "TELEGRAM_BOT_TOKEN is not configured".to_string())?;
    let base = format!("https://api.telegram.org/bot{token}");

    if !body.trim().is_empty() {
        let res = http
            .post(format!("{base}/sendMessage"))
            .json(&json!({
                "chat_id": chat_id,
                "text": body,
                "disable_web_page_preview": true
            }))
            .send()
            .await
            .map_err(|e| format!("Telegram sendMessage failed: {e}"))?;
        if !res.status().is_success() {
            let txt = res.text().await.unwrap_or_default();
            return Err(format!("Telegram sendMessage error: {txt}"));
        }
    }

    for item in media {
        if let Some(url) = item["url"].as_str() {
            let mime = item["mime_type"].as_str().unwrap_or("");
            let method = if mime.starts_with("image/") {
                ("sendPhoto", "photo")
            } else if mime.starts_with("video/") {
                ("sendVideo", "video")
            } else {
                ("sendDocument", "document")
            };
            let _ = http
                .post(format!("{base}/{}", method.0))
                .json(&json!({ "chat_id": chat_id, method.1: url }))
                .send()
                .await;
        }
    }
    Ok(())
}

pub fn spawn_poller(db: Db, cfg: Arc<Config>, queues: Arc<ChannelQueues>) {
    if !cfg.telegram.poll || cfg.telegram.bot_token.is_none() {
        return;
    }
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(35))
            .build()
            .expect("telegram poller http");
        let token = cfg.telegram.bot_token.clone().unwrap();
        let mut offset: i64 = 0;

        loop {
            let url = format!(
                "https://api.telegram.org/bot{token}/getUpdates?timeout=25&offset={offset}"
            );
            match http.get(&url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(v) = resp.json::<Value>().await {
                        if let Some(arr) = v["result"].as_array() {
                            for upd in arr {
                                if let Some(uid) = upd["update_id"].as_i64() {
                                    offset = offset.max(uid + 1);
                                }
                                if let Some(msg) = parse_update(
                                    upd,
                                    DEFAULT_TENANT,
                                    &cfg.telegram.allowed_chat_ids,
                                ) {
                                    let db_c = db.clone();
                                    let cfg_c = cfg.clone();
                                    let q_c = queues.clone();
                                    tokio::spawn(async move {
                                        if let Err(e) =
                                            router::handle_inbound(db_c, cfg_c, q_c, msg).await
                                        {
                                            eprintln!("Telegram inbound error: {e}");
                                        }
                                    });
                                }
                            }
                        }
                    }
                }
                _ => {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    });
}
