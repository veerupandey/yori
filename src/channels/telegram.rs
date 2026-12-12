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

pub async fn get_me(http: &reqwest::Client, token: &str) -> Result<(i64, Option<String>), String> {
    let res = http
        .get(format!("https://api.telegram.org/bot{token}/getMe"))
        .send()
        .await
        .map_err(|e| format!("Telegram getMe failed: {e}"))?;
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
    let _ = http
        .post(format!("https://api.telegram.org/bot{token}/deleteWebhook"))
        .json(&json!({ "drop_pending_updates": false }))
        .send()
        .await;
}

pub async fn send_typing(http: &reqwest::Client, token: &str, chat_id: &str) {
    let _ = http
        .post(format!("https://api.telegram.org/bot{token}/sendChatAction"))
        .json(&json!({ "chat_id": chat_id, "action": "typing" }))
        .send()
        .await;
}

pub async fn resolve_media_urls(http: &reqwest::Client, token: &str, media: &mut [Value]) {
    for item in media.iter_mut() {
        let Some(fid) = item["telegram_file_id"].as_str().filter(|s| !s.is_empty()).map(str::to_string) else {
            continue;
        };
        if item["url"].as_str().is_some_and(|u| !u.is_empty()) {
            continue;
        }
        let Ok(res) = http
            .get(format!("https://api.telegram.org/bot{token}/getFile?file_id={fid}"))
            .send()
            .await
        else {
            continue;
        };
        if let Ok(v) = res.json::<Value>().await {
            if let Some(fp) = v["result"]["file_path"].as_str().filter(|s| !s.is_empty()) {
                item["url"] = json!(format!("https://api.telegram.org/file/bot{token}/{fp}"));
                if item["name"].as_str().is_none_or(str::is_empty) {
                    if let Some(name) = fp.rsplit('/').next().filter(|s| !s.is_empty()) {
                        item["name"] = json!(name);
                    }
                }
            }
        }
    }
}

async fn post_telegram(
    http: &reqwest::Client,
    base: &str,
    method: &str,
    payload: &Value,
) -> Result<Option<String>, crate::channels::ChannelSendError> {
    let label = format!("Telegram {method}");
    let res = http
        .post(format!("{base}/{method}"))
        .json(payload)
        .send()
        .await
        .map_err(|e| crate::channels::classify_reqwest_error(&label, e))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let txt = res.text().await.unwrap_or_default();
        return Err(crate::channels::classify_http_status(&label, code, &txt));
    }
    Ok(res
        .json::<Value>()
        .await
        .ok()
        .and_then(|v| v["result"]["message_id"].as_i64())
        .map(|mid| mid.to_string()))
}

async fn post_telegram_file(
    http: &reqwest::Client,
    base: &str,
    chat_id: &str,
    method_field: (&str, &str),
    item: &Value,
) -> Result<Option<String>, crate::channels::ChannelSendError> {
    let (method, field) = method_field;
    let local_path = item["local_path"].as_str().unwrap_or("");
    let filename = item["name"].as_str().filter(|s| !s.is_empty()).unwrap_or("file");
    let mime = item["mime_type"].as_str().unwrap_or("");
    let bytes = tokio::fs::read(local_path).await.map_err(|e| {
        crate::channels::ChannelSendError::Permanent(format!("Telegram read {filename}: {e}"))
    })?;
    let part = if !mime.is_empty() {
        reqwest::multipart::Part::bytes(bytes.clone())
            .file_name(filename.to_string())
            .mime_str(mime)
            .unwrap_or_else(|_| reqwest::multipart::Part::bytes(bytes).file_name(filename.to_string()))
    } else {
        reqwest::multipart::Part::bytes(bytes).file_name(filename.to_string())
    };
    let form = reqwest::multipart::Form::new()
        .text("chat_id", chat_id.to_string())
        .part(field.to_string(), part);
    let label = format!("Telegram {method}");
    let res = http
        .post(format!("{base}/{method}"))
        .multipart(form)
        .send()
        .await
        .map_err(|e| crate::channels::classify_reqwest_error(&label, e))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let txt = res.text().await.unwrap_or_default();
        return Err(crate::channels::classify_http_status(&label, code, &txt));
    }
    Ok(res
        .json::<Value>()
        .await
        .ok()
        .and_then(|v| v["result"]["message_id"].as_i64())
        .map(|mid| mid.to_string()))
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &TelegramConfig,
    chat_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, crate::channels::ChannelSendError> {
    let token = cfg.bot_token.as_deref().ok_or_else(|| {
        crate::channels::ChannelSendError::Permanent("TELEGRAM_BOT_TOKEN is not configured".to_string())
    })?;
    let base = format!("https://api.telegram.org/bot{token}");
    let mut receipt: Option<String> = None;

    if !body.trim().is_empty() {
        receipt = post_telegram(
            http,
            &base,
            "sendMessage",
            &json!({ "chat_id": chat_id, "text": body, "disable_web_page_preview": true }),
        )
        .await?;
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
        let mid = if item["local_path"].as_str().is_some_and(|s| !s.is_empty()) {
            post_telegram_file(http, &base, chat_id, (method, field), item).await?
        } else if let Some(url) = item["url"].as_str().filter(|u| u.starts_with("https://")) {
            post_telegram(http, &base, method, &json!({ "chat_id": chat_id, field: url })).await?
        } else {
            continue;
        };
        if receipt.is_none() {
            receipt = mid;
        }
    }
    Ok(receipt)
}

fn save_tg_cursor(db: &Db, account_key: &str, next_offset: i64) -> bool {
    db.lock()
        .ok()
        .is_some_and(|conn| crate::db::set_channel_cursor(&conn, DEFAULT_TENANT, "telegram", account_key, next_offset).is_ok())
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
            let Some(token) = tg_cfg.bot_token.clone().filter(|s| !s.is_empty()) else {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            };
            if !tg_cfg.poll {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
            let account_key = token.split(':').next().unwrap_or("bot").to_string();
            if account_key != active_account {
                active_account = account_key.clone();
                offset = db
                    .lock()
                    .ok()
                    .and_then(|conn| {
                        crate::db::get_channel_cursor(&conn, DEFAULT_TENANT, "telegram", &account_key)
                            .ok()
                            .flatten()
                    })
                    .unwrap_or(0);
            }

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
                                    &tg_cfg.allowed_chat_ids,
                                ) {
                                    if let Some(u) = uid {
                                        msg.external_msg_id = Some(format!("upd:{u}"));
                                    }
                                    if !msg.media.is_empty() {
                                        resolve_media_urls(&http, &token, &mut msg.media).await;
                                    }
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
                                        if !save_tg_cursor(&db, &account_key, next_offset) {
                                            break;
                                        }
                                        offset = next_offset;
                                    }
                                    if let crate::db::IntakeOutcome::Created(req_row) = outcome {
                                        let (db_c, cfg_c, q_c) = (db.clone(), cfg.clone(), queues.clone());
                                        let (http_c, tok_c, peer_c) = (http.clone(), token.clone(), msg.peer_id.clone());
                                        tokio::spawn(async move {
                                            send_typing(&http_c, &tok_c, &peer_c).await;
                                        });
                                        tokio::spawn(async move {
                                            if let Err(e) = router::handle_durable_inbound(db_c, cfg_c, q_c, req_row, msg).await {
                                                eprintln!("Telegram inbound error: {e}");
                                            }
                                        });
                                    }
                                } else if let Some(u) = uid {
                                    let next_offset = offset.max(u + 1);
                                    save_tg_cursor(&db, &account_key, next_offset);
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
