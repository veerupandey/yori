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
    let sender_id = msg["from"]["id"]
        .as_i64()
        .map(|n| n.to_string())
        .or_else(|| msg["from"]["id"].as_str().map(str::to_string));
    let chat_type = msg["chat"]["type"].as_str().unwrap_or("");
    let conversation_kind = if matches!(chat_type, "group" | "supergroup" | "channel")
        || (chat_type.is_empty() && chat_id.starts_with('-'))
    {
        "group".to_string()
    } else {
        "private".to_string()
    };

    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "telegram".into(),
        peer_id: chat_id,
        text,
        external_msg_id,
        reply_to_external_id,
        media,
        received_at: now_ms(),
        provider_account: String::new(),
        sender_id,
        conversation_kind,
    })
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &TelegramConfig,
    chat_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, crate::channels::ChannelSendError> {
    let token = cfg.bot_token.as_deref().ok_or_else(|| {
        crate::channels::ChannelSendError::Permanent(
            "TELEGRAM_BOT_TOKEN is not configured".to_string(),
        )
    })?;
    let base = format!("https://api.telegram.org/bot{token}");
    let mut receipt: Option<String> = None;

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
            .map_err(|e| crate::channels::classify_reqwest_error("Telegram sendMessage", e))?;
        if !res.status().is_success() {
            let code = res.status().as_u16();
            let txt = res.text().await.unwrap_or_default();
            return Err(crate::channels::classify_http_status(
                "Telegram sendMessage",
                code,
                &txt,
            ));
        }
        if let Ok(v) = res.json::<Value>().await {
            if let Some(mid) = v["result"]["message_id"].as_i64() {
                receipt = Some(mid.to_string());
            }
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
            let res = http
                .post(format!("{base}/{}", method.0))
                .json(&json!({ "chat_id": chat_id, method.1: url }))
                .send()
                .await
                .map_err(|e| {
                    crate::channels::classify_reqwest_error(&format!("Telegram {}", method.0), e)
                })?;
            if !res.status().is_success() {
                let code = res.status().as_u16();
                let txt = res.text().await.unwrap_or_default();
                return Err(crate::channels::classify_http_status(
                    &format!("Telegram {}", method.0),
                    code,
                    &txt,
                ));
            }
            if receipt.is_none() {
                if let Ok(v) = res.json::<Value>().await {
                    if let Some(mid) = v["result"]["message_id"].as_i64() {
                        receipt = Some(mid.to_string());
                    }
                }
            }
        }
    }
    Ok(receipt)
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
        let account_key = token.split(':').next().unwrap_or("bot").to_string();
        let mut offset: i64 = db
            .lock()
            .ok()
            .and_then(|conn| {
                crate::db::get_channel_cursor(&conn, DEFAULT_TENANT, "telegram", &account_key)
                    .ok()
                    .flatten()
            })
            .unwrap_or(0);

        loop {
            let url = format!(
                "https://api.telegram.org/bot{token}/getUpdates?timeout=25&offset={offset}"
            );
            match http.get(&url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(v) = resp.json::<Value>().await {
                        if let Some(arr) = v["result"].as_array() {
                            for upd in arr {
                                let uid = upd["update_id"].as_i64();
                                if let Some(mut msg) = parse_update(
                                    upd,
                                    DEFAULT_TENANT,
                                    &cfg.telegram.allowed_chat_ids,
                                ) {
                                    // Prefer Telegram's globally monotonic update_id when present so
                                    // deduplication is resilient across chats and retries.
                                    if let Some(u) = uid {
                                        msg.external_msg_id = Some(format!("upd:{u}"));
                                    }
                                    // Persist durable intake BEFORE advancing poll offset; stop advancing
                                    // on the first persistence failure so updates are never skipped.
                                    let mut msg = msg;
                                    msg.provider_account = account_key.clone();
                                    let intake = match db.lock() {
                                        Ok(conn) => {
                                            if let Ok(Some(link)) = crate::db::find_active_verified_link(
                                                &conn,
                                                &msg.channel_id,
                                                &account_key,
                                                &msg.peer_id,
                                                now_ms(),
                                            ) {
                                                msg.tenant_id = link.tenant_id;
                                            }
                                            crate::db::record_inbound_request_with_meta(
                                                &conn,
                                                &msg.tenant_id,
                                                &msg.channel_id,
                                                &account_key,
                                                &msg.peer_id,
                                                msg.sender_id.as_deref().unwrap_or(""),
                                                &msg.conversation_kind,
                                                msg.external_msg_id.as_deref(),
                                                &msg.text,
                                                &msg.media,
                                                msg.reply_to_external_id.as_deref(),
                                                msg.received_at,
                                            )
                                        }
                                        Err(_) => break,
                                    };
                                    let Ok(outcome) = intake else {
                                        eprintln!("Telegram durable intake failed; halting cursor advance");
                                        break;
                                    };
                                    if let Some(u) = uid {
                                        let next_offset = offset.max(u + 1);
                                        if let Ok(conn) = db.lock() {
                                            if crate::db::set_channel_cursor(
                                                &conn,
                                                DEFAULT_TENANT,
                                                "telegram",
                                                &account_key,
                                                next_offset,
                                            )
                                            .is_err()
                                            {
                                                break;
                                            }
                                        }
                                        offset = next_offset;
                                    }
                                    if let crate::db::IntakeOutcome::Created(req_row) = outcome {
                                        let db_c = db.clone();
                                        let cfg_c = cfg.clone();
                                        let q_c = queues.clone();
                                        tokio::spawn(async move {
                                            if let Err(e) = router::handle_durable_inbound(
                                                db_c, cfg_c, q_c, req_row, msg,
                                            )
                                            .await
                                            {
                                                eprintln!("Telegram inbound error: {e}");
                                            }
                                        });
                                    }
                                } else if let Some(u) = uid {
                                    let next_offset = offset.max(u + 1);
                                    if let Ok(conn) = db.lock() {
                                        let _ = crate::db::set_channel_cursor(
                                            &conn,
                                            DEFAULT_TENANT,
                                            "telegram",
                                            &account_key,
                                            next_offset,
                                        );
                                    }
                                    offset = next_offset;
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
