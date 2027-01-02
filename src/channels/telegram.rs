use crate::channels::{
    check_media_size, classify_reaction, get_cursor, intake_poller_msg, media_mime, media_name,
    media_str, media_url, poller_http_client, read_media_bytes, save_cursor,
    send_json_checked_with_body_hint, spawn_poller_inbound, ChannelSendError, InboundMessage,
    InboundReaction, MAX_RETRY_AFTER_MS,
};
use crate::config::{Config, TelegramConfig};
use crate::db::{self, Db, OutboxRow, DEFAULT_TENANT};
use crate::router::ChannelQueues;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

fn tg_base(api_base: &str, token: &str) -> String { format!("{}/bot{token}", api_base.trim().trim_end_matches('/')) }
fn tg_url(api_base: &str, token: &str, method: &str) -> String { format!("{}/{method}", tg_base(api_base, token)) }
fn tg_id_str(v: &Value) -> Option<String> { v.as_i64().map(|n| n.to_string()).or_else(|| v.as_str().map(str::to_string)) }
fn chat_allowed(allowed: &[String], chat_id: &str) -> bool { allowed.is_empty() || allowed.iter().any(|id| id == chat_id) }
fn reaction_emojis(val: &Value) -> impl Iterator<Item = &str> {
    val.as_array().into_iter().flatten().filter(|r| r["type"].as_str() == Some("emoji")).filter_map(|r| r["emoji"].as_str())
}

pub fn parse_update(update: &Value, tenant_id: &str, allowed: &[String]) -> Option<InboundMessage> {
    let msg = update.get("message").or_else(|| update.get("edited_message"))?;
    let chat_id = tg_id_str(&msg["chat"]["id"])?;
    if !chat_allowed(allowed, &chat_id) {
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
    let is_forwarded = ["forward_origin", "forward_from", "forward_from_chat", "forward_sender_name", "forward_date", "external_reply"]
        .iter()
        .any(|k| !msg[*k].is_null());
    Some(
        InboundMessage::new(tenant_id, "telegram", chat_id, text)
            .with_ids(
                msg["message_id"].as_i64().map(|n| n.to_string()),
                msg["reply_to_message"]["message_id"].as_i64().map(|n| n.to_string()),
                tg_id_str(&msg["from"]["id"]),
            )
            .with_context("", media, is_group)
            .mark_forwarded(is_forwarded),
    )
}

pub fn parse_reaction(update: &Value, tenant_id: &str, allowed: &[String]) -> Option<InboundReaction> {
    let rx = update.get("message_reaction")?;
    if rx["chat"]["type"].as_str() != Some("private") || rx["user"]["is_bot"].as_bool() == Some(true) {
        return None;
    }
    let chat_id = tg_id_str(&rx["chat"]["id"])?;
    let user_id = tg_id_str(&rx["user"]["id"])?;
    if user_id != chat_id || !chat_allowed(allowed, &chat_id) {
        return None;
    }
    let msg_id = rx["message_id"].as_i64().filter(|&n| n > 0)?.to_string();
    let added_emoji = reaction_emojis(&rx["new_reaction"])
        .find(|e| classify_reaction(e).is_some() && !reaction_emojis(&rx["old_reaction"]).any(|old| old == *e))?;
    Some(InboundReaction {
        tenant_id: tenant_id.to_string(),
        channel_id: "telegram".into(),
        provider_account: String::new(),
        peer_id: chat_id,
        sender_id: Some(user_id),
        target_external_msg_id: msg_id,
        emoji: added_emoji.to_string(),
        is_group: false,
        received_at: crate::db::now_ms(),
    })
}

pub async fn get_me(http: &reqwest::Client, api_base: &str, token: &str) -> Result<(i64, Option<String>), String> {
    let res = http.get(tg_url(api_base, token, "getMe")).send().await.map_err(|e| format!("Telegram getMe failed: {}", e.without_url()))?;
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

pub async fn delete_webhook(http: &reqwest::Client, api_base: &str, token: &str) {
    let _ = http.post(tg_url(api_base, token, "deleteWebhook")).json(&json!({ "drop_pending_updates": false })).send().await;
}

pub async fn send_typing(http: &reqwest::Client, api_base: &str, token: &str, chat_id: &str) {
    let _ = http.post(tg_url(api_base, token, "sendChatAction"))
        .timeout(std::time::Duration::from_secs(3))
        .json(&json!({ "chat_id": chat_id, "action": "typing" })).send().await;
}

pub async fn resolve_media_urls(http: &reqwest::Client, api_base: &str, token: &str, media: &mut [Value]) {
    let max_tg_bytes = crate::config::policy::MAX_FILE_BYTES as i64;
    let base_trimmed = api_base.trim().trim_end_matches('/');
    for item in media.iter_mut() {
        let Some(fid) = media_str(item, "telegram_file_id").map(str::to_string) else { continue };
        if media_str(item, "url").is_some() { continue; }
        let label = media_name(item, "Telegram attachment").to_string();
        if !check_media_size(item, item["file_size"].as_i64(), max_tg_bytes, &label) { continue; }
        let v = match http.get(tg_url(base_trimmed, token, &format!("getFile?file_id={fid}")))
            .timeout(std::time::Duration::from_secs(60)).send().await {
            Ok(r) => match r.json::<Value>().await {
                Ok(v) => v,
                Err(e) => { item["download_error"] = json!(format!("{label}: invalid Telegram getFile response ({})", e.without_url())); continue; }
            },
            Err(e) => { item["download_error"] = json!(format!("{label}: Telegram getFile failed ({})", e.without_url())); continue; }
        };
        if v["ok"].as_bool() != Some(true) {
            item["download_error"] = json!(format!("{label}: {}", v["description"].as_str().unwrap_or("Telegram rejected getFile")));
        } else if check_media_size(item, v["result"]["file_size"].as_i64(), max_tg_bytes, &label) {
            if let Some(fp) = v["result"]["file_path"].as_str().filter(|s| !s.is_empty()) {
                item["url"] = json!(format!("{base_trimmed}/file/bot{token}/{fp}"));
                if media_str(item, "name").is_none() {
                    if let Some(name) = fp.rsplit('/').next().filter(|s| !s.is_empty()) { item["name"] = json!(name); }
                }
            } else {
                item["download_error"] = json!(format!("{label}: Telegram returned no file_path"));
            }
        }
    }
}

fn telegram_body_retry_after_ms(body: &str) -> Option<u64> {
    let v: Value = serde_json::from_str(body).ok()?;
    let secs = v.get("parameters")?.get("retry_after")?.as_u64()?;
    Some(secs.saturating_mul(1_000).min(MAX_RETRY_AFTER_MS))
}

async fn post_tg_req(req: reqwest::RequestBuilder, method: &str) -> Result<Option<String>, ChannelSendError> {
    let label = format!("Telegram {method}");
    let v = send_json_checked_with_body_hint(req, &label, &label, telegram_body_retry_after_ms).await?;
    if v["ok"] != true {
        return Err(ChannelSendError::uncertain(format!("{label} did not confirm delivery")));
    }
    let Some(mid) = v["result"]["message_id"].as_i64().map(|m| m.to_string()) else {
        return Err(ChannelSendError::uncertain(format!("{label} succeeded without a message_id receipt")));
    };
    Ok(Some(mid))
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
        .map_err(ChannelSendError::permanent_local)?;
    let part = reqwest::multipart::Part::bytes(bytes).file_name(filename.to_string());
    let part = if !mime.is_empty() && reqwest::multipart::Part::bytes(&[][..]).mime_str(mime).is_ok() {
        part.mime_str(mime).expect("validated mime")
    } else {
        part
    };
    let form = reqwest::multipart::Form::new().text("chat_id", chat_id.to_string()).part(field.to_string(), part);
    post_tg_req(http.post(format!("{base}/{method}")).multipart(form), method).await
}

// Telegram assigns message_id after send. Sign the unique outbox identity and
// verify its recorded receipt before treating a tap as a quoted owner control.
fn callback_data(secret: &str, row: &OutboxRow, action: &str) -> Option<String> {
    let (id, rev) = crate::outbound_gate::approval_ref(row)?;
    let rev = rev?;
    let binding = json!([action, row.id, row.tenant_id, row.provider_account, row.peer_id, row.destination_link_id, id, rev]);
    let mac = crate::auth::hmac_sha256_hex(secret, &[b"tg-approval:", binding.to_string().as_bytes()]);
    Some(format!("{action}:{}", &mac[..32]))
}

pub(crate) fn approval_markup(secret: &str, row: &OutboxRow) -> Option<Value> {
    let approve = callback_data(secret, row, "a")?;
    let deny = callback_data(secret, row, "d")?;
    Some(json!({"inline_keyboard":[[
        {"text":"Approve", "callback_data":approve}, {"text":"Deny", "callback_data":deny}
    ]]}))
}

fn callback_target(
    db: &Db, secret: &str, tg: &TelegramConfig, tenant: Option<&str>, q: &Value,
) -> Option<(OutboxRow, bool)> {
    let chat = &q["message"]["chat"];
    let peer = chat["id"].as_i64().filter(|id| *id > 0)?.to_string();
    if chat["type"] != "private" || q["from"]["id"] != chat["id"] || q["from"]["is_bot"] == true
        || !chat_allowed(&tg.allowed_chat_ids, &peer) { return None; }
    let receipt = q["message"]["message_id"].as_i64().filter(|id| *id > 0)?.to_string();
    let account = tg.bot_token.as_deref()?.split(':').next().filter(|s| !s.is_empty())?;
    let data = q["data"].as_str()?;
    let (action, _) = data.split_once(':')?;
    if !matches!(action, "a" | "d") { return None; }
    let conn = db.lock().ok()?;
    let link = db::find_active_verified_link(&conn, "telegram", account, &peer, db::now_ms()).ok()??;
    if link.owner_id != "owner" || tenant.is_some_and(|t| t != link.tenant_id)
        || (!link.sender_id.is_empty() && link.sender_id != peer) {
        return None;
    }
    let row = conn.query_row(&format!(
        "SELECT {} FROM outbox WHERE tenant_id=?1 AND channel_id='telegram' AND provider_account=?2
         AND peer_id=?3 AND provider_receipt=?4 AND destination_link_id=?5 AND delivery_state IN ('accepted','delivered')",
        db::OUTBOX_SELECT_COLS), rusqlite::params![link.tenant_id, account, peer, receipt, link.id], db::map_outbox).ok()?;
    let expected = callback_data(secret, &row, action)?;
    crate::auth::ct_eq(expected.as_bytes(), data.as_bytes()).then_some((row, action == "a"))
}

async fn callback_response(
    db: &Db, cfg: &Arc<Config>, queues: &Arc<ChannelQueues>, tg: &TelegramConfig, tenant: Option<&str>, q: &Value,
) -> (&'static str, bool) {
    match callback_target(db, &cfg.auth_secret, tg, tenant, q) {
        None => ("Invalid or unavailable approval.", false),
        Some((row, approve)) => match crate::router::handle_inline_approval(db, cfg, queues, &row, approve).await {
            Ok(true) => (if approve { "Approval recorded." } else { "Denial recorded." }, true),
            Ok(false) => ("This approval is no longer available.", true),
            Err(_) => ("Decision unconfirmed. Check Owner Desk.", false),
        },
    }
}

pub(crate) async fn handle_callback(
    db: &Db, cfg: &Arc<Config>, queues: &Arc<ChannelQueues>, http: &reqwest::Client,
    tg: &TelegramConfig, tenant: Option<&str>, q: &Value,
) {
    let (Some(token), Some(id)) = (tg.bot_token.as_deref(), media_str(q, "id")) else { return };
    let (text, clear) = callback_response(db, cfg, queues, tg, tenant, q).await;
    send_feedback(http, &tg_base(tg.effective_api_base(), token), q, id, text, clear).await;
}

async fn send_feedback(http: &reqwest::Client, base: &str, q: &Value, id: &str, text: &str, clear: bool) {
    let _ = http.post(format!("{base}/answerCallbackQuery"))
        .json(&json!({"callback_query_id":id, "text":text})).send().await;
    if clear {
        let _ = http.post(format!("{base}/editMessageReplyMarkup")).json(&json!({
            "chat_id":q["message"]["chat"]["id"], "message_id":q["message"]["message_id"],
            "reply_markup":{"inline_keyboard":[]}
        })).send().await;
    }
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &TelegramConfig,
    chat_id: &str,
    body: &str,
    media: &[Value],
    markup: Option<Value>,
) -> Result<Option<String>, ChannelSendError> {
    let token = cfg.bot_token.as_deref().ok_or_else(|| ChannelSendError::permanent_local("TELEGRAM_BOT_TOKEN is not configured"))?;
    let base = format!("{}/bot{token}", cfg.effective_api_base());
    send_to_base(http, &base, chat_id, body, media, markup).await
}

fn should_fallback_send_voice_to_audio(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    if !(err_msg.contains("HTTP 400") || lower.contains("voice_messages_forbidden")) {
        return false;
    }
    [
        "voice_messages_forbidden",
        "voice messages",
        "ogg",
        "opus",
        "wrong file identifier",
        "wrong type of the web page content",
        "codec",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

#[cfg(test)]
pub(crate) async fn send_to_base_for_test(
    http: &reqwest::Client,
    base: &str,
    chat_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    send_to_base(http, base, chat_id, body, media, None).await
}

async fn send_to_base(
    http: &reqwest::Client,
    base: &str,
    chat_id: &str,
    body: &str,
    media: &[Value],
    markup: Option<Value>,
) -> Result<Option<String>, ChannelSendError> {
    let has_markup = markup.is_some();
    let (mut receipts, mut any_sent) = (Vec::<String>::new(), false);
    if !body.trim().is_empty() {
        let mut payload = json!({"chat_id":chat_id, "text":body, "disable_web_page_preview":true});
        let needs_receipt = has_markup;
        if let Some(keyboard) = markup { payload["reply_markup"] = keyboard; }
        let req = http.post(format!("{base}/sendMessage")).json(&payload);
        let msg_receipt = post_tg_req(req, "sendMessage").await?;
        if needs_receipt && msg_receipt.is_none() {
            return Err(ChannelSendError::uncertain("Missing Telegram approval message ID"));
        }
        if let Some(mid) = msg_receipt {
            receipts.push(mid);
        }
        any_sent = true;
    }
    for item in media {
        let raw_mime = media_mime(item, "");
        let base_mime = raw_mime.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
        let lower_name = media_name(item, "").to_ascii_lowercase();
        let is_voice_ogg_opus = base_mime == "audio/ogg"
            || base_mime == "audio/opus"
            || (base_mime.starts_with("audio/") && (lower_name.ends_with(".ogg") || lower_name.ends_with(".opus")));
        let (method, field) = if base_mime.starts_with("image/") {
            ("sendPhoto", "photo")
        } else if base_mime.starts_with("video/") {
            ("sendVideo", "video")
        } else if is_voice_ogg_opus {
            ("sendVoice", "voice")
        } else if base_mime.starts_with("audio/") {
            ("sendAudio", "audio")
        } else {
            ("sendDocument", "document")
        };
        let send_media_method = |m: &'static str, f: &'static str| async move {
            if media_str(item, "local_path").is_some() {
                Some(post_telegram_file(http, base, chat_id, (m, f), item).await)
            } else if let Some(url) = media_url(item, false) {
                Some(post_tg_req(http.post(format!("{base}/{m}")).json(&json!({ "chat_id": chat_id, f: url })), m).await)
            } else {
                None
            }
        };
        let Some(mut res) = send_media_method(method, field).await else {
            continue;
        };
        if method == "sendVoice" {
            if let Err(ChannelSendError::Permanent { message: ref msg, .. }) = res {
                if should_fallback_send_voice_to_audio(msg) {
                    if let Some(fallback_res) = send_media_method("sendAudio", "audio").await {
                        res = fallback_res;
                    }
                }
            }
        }
        match res {
            Ok(Some(id)) => {
                any_sent = true;
                receipts.push(id);
            }
            Ok(None) => {
                return Err(ChannelSendError::uncertain(
                    "Telegram accepted media upload without returning a message ID receipt",
                ));
            }
            Err(err) if any_sent => {
                let status = err.status();
                let obs = err.transport();
                return Err(ChannelSendError::uncertain_transport(
                    format!("Telegram partial delivery (prior part already sent; trailing media failed: {})", err.into_message()),
                    status,
                    obs,
                ));
            }
            Err(err) => return Err(err),
        }
    }
    if !any_sent && (!body.trim().is_empty() || !media.is_empty()) {
        return Err(ChannelSendError::permanent_local(
            "Telegram delivery had no sendable text or media attachment",
        ));
    }
    let combined = match receipts.len() {
        0 => None,
        1 => Some(receipts.remove(0)),
        _ => Some(receipts.join(",")),
    };
    Ok(combined)
}

pub fn spawn_poller(db: Db, cfg: Arc<Config>, queues: Arc<ChannelQueues>) {
    tokio::spawn(async move {
        let http = poller_http_client(35, "telegram poller http");
        let (mut active_account, mut offset) = (String::new(), 0_i64);
        loop {
            let tg_cfg = db.lock().ok().map(|c| crate::db::resolve_telegram_config(&c, DEFAULT_TENANT, &cfg.telegram).0).unwrap_or_else(|| cfg.telegram.clone());
            let Some(token) = tg_cfg.bot_token.as_deref().filter(|s| tg_cfg.poll && !s.is_empty()) else {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            };
            let account_key = token.split(':').next().unwrap_or("bot").to_string();
            if account_key != active_account {
                match get_cursor(&db, "telegram", &account_key) {
                    Ok(saved) => {
                        active_account = account_key.clone();
                        offset = saved.unwrap_or(0);
                    }
                    Err(e) => {
                        eprintln!("Telegram cursor lookup failed (will retry): {e}");
                        tokio::time::sleep(Duration::from_secs(3)).await;
                        continue;
                    }
                }
            }
            let cursor = offset.to_string();
            let updates = http.get(tg_url(tg_cfg.effective_api_base(), token, "getUpdates")).query(&[
                ("timeout", "25"), ("offset", cursor.as_str()),
                ("allowed_updates", r#"["message","edited_message","callback_query","message_reaction"]"#),
            ]);
            let Ok(resp) = updates.send().await.and_then(reqwest::Response::error_for_status) else {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            };
            let Ok(v) = resp.json::<Value>().await else {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            };
            let updates_arr = v["result"].as_array().cloned().unwrap_or_default();
            if updates_arr.is_empty() && v["ok"].as_bool() != Some(true) {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
            for upd in &updates_arr {
                let uid = upd["update_id"].as_i64();
                let parsed = if let Some(q) = upd.get("callback_query") {
                    handle_callback(&db, &cfg, &queues, &http, &tg_cfg, None, q).await;
                    None
                } else if let Some(mut rx) = parse_reaction(upd, DEFAULT_TENANT, &tg_cfg.allowed_chat_ids) {
                    rx.provider_account = account_key.clone();
                    let next_off = uid.map(|u| offset.max(u + 1));
                    let cur_arg = next_off.map(|n| ("telegram", account_key.as_str(), n));
                    match crate::router::admit_inbound_reaction_durable(&db, &cfg, rx, cur_arg) {
                        Ok(crate::router::ReactionIntake::DurableApproval(b)) => {
                            if let Some(n) = next_off { offset = n; }
                            spawn_poller_inbound(&db, &cfg, &queues, b.0, b.1, "Telegram reaction");
                            continue;
                        }
                        Ok(crate::router::ReactionIntake::Handled(_) | crate::router::ReactionIntake::NeedsConfirm(_) | crate::router::ReactionIntake::Ignored) => {
                            if let Some(n) = next_off { offset = n; }
                            continue;
                        }
                        Ok(crate::router::ReactionIntake::DurableRemember(req_row)) => {
                            if let Some(n) = next_off { offset = n; }
                            let (db_c, cfg_c, q_c) = (db.clone(), cfg.clone(), queues.clone());
                            tokio::spawn(async move {
                                if let Err(e) = crate::router::execute_remember_reaction(db_c, cfg_c, q_c, *req_row).await {
                                    eprintln!("Telegram remember reaction deferred: {e}");
                                }
                            });
                            continue;
                        }
                        Err(code) => {
                            eprintln!("Telegram reaction intake failed ({code}); backing off");
                            tokio::time::sleep(Duration::from_secs(3)).await;
                            break;
                        }
                    }
                } else {
                    parse_update(upd, DEFAULT_TENANT, &tg_cfg.allowed_chat_ids)
                };
                let Some(mut msg) = parsed else {
                    if let Some(u) = uid {
                        let next = offset.max(u + 1);
                        if !save_cursor(&db, "telegram", &account_key, next) { break; }
                        offset = next;
                    }
                    continue;
                };
                let event = uid.map(|u| format!("upd:{u}"));
                msg.provider_account = account_key.clone();
                let Some(created) = intake_poller_msg(&db, &mut msg, true, event.as_deref(), uid.map(|u| ("telegram", account_key.as_str(), &mut offset, u + 1)), "Telegram") else {
                    break;
                };
                if let Some(req_row) = created {
                    spawn_poller_inbound(&db, &cfg, &queues, req_row, msg, "Telegram");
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
        resolve_media_urls(&reqwest::Client::new(), crate::config::policy::DEFAULT_TELEGRAM_API_BASE, "fake-tok", &mut big).await;
        assert!(big[0]["url"].is_null() && big[0]["download_error"].as_str().is_some_and(|e| e.contains("16 MB")));
    }

    #[tokio::test]
    async fn approval_buttons_require_the_verified_sender_and_exact_live_receipt() {
        use crate::outbound_gate::{self as gate, DeliveryMeta, MessageCategory};
        use axum::{routing::post, Json, Router};
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let addr = crate::integration_tests::spawn_router(Router::new().route("/{*path}", post(
            move |axum::extract::Path(path): axum::extract::Path<String>, Json(body): Json<Value>| {
                let is_approval = path == "api/approvals";
                sent.send((path, body.clone())).unwrap();
                async move {
                    if is_approval {
                        Json(json!({
                            "ok": true,
                            "approval_id": body["approval_id"],
                            "approved": body["approved"],
                            "scope": body["scope"]
                        }))
                    } else {
                        Json(json!({"ok": true, "result": {"message_id": 101}}))
                    }
                }
            }))).await;
        let base = format!("http://{addr}");
        let db = db::open_memory().unwrap();
        let cfg = Arc::new(Config::from_env());
        let tg = TelegramConfig { bot_token: Some("7:test".into()), ..Default::default() };
        let queues = Arc::new(ChannelQueues::default());
        let long_id = "a:".repeat(80);
        let (tenant, thread) = {
            let conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, &base, "", "UTC", 0, 0).unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "42", "s", "Choices").unwrap();
            conn.execute("INSERT INTO verified_channel_links(id,channel_id,provider_account,peer_id,sender_id,verified_at,updated_at)
                          VALUES ('tg','telegram','7','42','42',1,1)", []).unwrap();
            (tenant, t)
        };
        let enqueue = |id: &str, body: &str, rev: i64| {
            let conn = db.lock().unwrap();
            db::upsert_pending_decision(&conn, "default", None, &thread.id, "s", None, "approval", id, body, None, Some(rev), None).unwrap();
            let mid = db::record_message(&conn, "default", &thread.id, "telegram", None, "out", body, &[], None).unwrap();
            let meta = DeliveryMeta { destination_link_id: Some("tg"), provider_account: "7", message_id: Some(&mid), ..Default::default() };
            gate::enqueue_parts(&conn, &cfg, &tenant, ("telegram", "42", Some(&thread.id)), meta,
                MessageCategory::Approval, &[(Some(gate::approval_dedupe_key("default", id, Some(rev))), body, &[])]).unwrap();
            gate::claim_batch(&conn, None, None, 1, 3, Some(false)).unwrap().pop().unwrap()
        };
        let first = enqueue(&long_id, "Send?", 1);
        let mut ordinary = first.clone();
        ordinary.category = "reply".into();
        assert!(approval_markup(&cfg.auth_secret, &ordinary).is_none());
        ordinary.category = "approval".into();
        ordinary.dedupe_key = Some("approval:default:pending".into());
        assert!(approval_markup(&cfg.auth_secret, &ordinary).is_none());
        let markup = approval_markup(&cfg.auth_secret, &first);
        let http = reqwest::Client::new();
        let receipt = send_to_base(&http, &base, "42", &first.body, &[], markup).await.unwrap();
        assert_eq!(receipt.as_deref(), Some("101"));
        gate::mark_accepted(&db.lock().unwrap(), &first, receipt.as_deref()).unwrap();
        let second = enqueue("new", "Send?", 1);
        gate::mark_accepted(&db.lock().unwrap(), &second, Some("102")).unwrap();
        let (path, payload) = received.try_recv().unwrap();
        assert_eq!(path, "sendMessage");
        let buttons = &payload["reply_markup"]["inline_keyboard"][0];
        for (i, label) in ["Approve", "Deny"].iter().enumerate() {
            assert_eq!(buttons[i]["text"], *label);
            assert!(buttons[i]["callback_data"].as_str().unwrap().len() <= 64);
        }
        let tap = |sender, kind: &str, mid| json!({"id":"tap", "from":{"id":sender}, "data":buttons[0]["callback_data"],
            "message":{"chat":{"type":kind,"id":42}, "message_id":mid}});
        for q in [tap(1, "private", 101), tap(42, "group", 101), tap(42, "private", 102)] {
            assert!(!callback_response(&db, &cfg, &queues, &tg, None, &q).await.1);
        }
        let mut forged = tap(42, "private", 101);
        forged["data"] = json!(forged["data"].as_str().unwrap().replacen("a:", "d:", 1));
        assert!(callback_target(&db, &cfg.auth_secret, &tg, None, &forged).is_none());
        let mut q = tap(42, "private", 101);
        assert!(callback_target(&db, &cfg.auth_secret, &tg, Some("other"), &q).is_none());
        db.lock().unwrap().execute("UPDATE verified_channel_links SET status='revoked'", []).unwrap();
        assert!(callback_target(&db, &cfg.auth_secret, &tg, None, &q).is_none());
        db.lock().unwrap().execute("UPDATE verified_channel_links SET status='active'", []).unwrap();
        let run = || callback_response(&db, &cfg, &queues, &tg, Some("default"), &q);
        let (one, replay) = tokio::join!(run(), run());
        assert!(one.1 && replay.1 && one.0 != replay.0);
        assert!([one.0, replay.0].contains(&"Approval recorded."));
        assert_eq!(received.try_recv().unwrap(), ("api/approvals".into(),
            json!({"approval_id":long_id,"approved":true,"expected_revision":1,"scope":"once","session_id":"s"})));
        send_feedback(&http, &base, &q, "tap", one.0, one.1).await;
        assert_eq!(received.try_recv().unwrap(), ("answerCallbackQuery".into(), json!({"callback_query_id":"tap","text":one.0})));
        assert_eq!(received.try_recv().unwrap(), ("editMessageReplyMarkup".into(),
            json!({"chat_id":42,"message_id":101,"reply_markup":{"inline_keyboard":[]}})));
        q["message"]["message_id"] = json!(102);
        q["data"] = approval_markup(&cfg.auth_secret, &second).unwrap()["inline_keyboard"][0][1]["callback_data"].clone();
        db.lock().unwrap().execute("UPDATE pending_decisions SET expires_at=1 WHERE decision_id='new'", []).unwrap();
        assert_eq!(callback_response(&db, &cfg, &queues, &tg, None, &q).await.0, "This approval is no longer available.");
        assert!(received.try_recv().is_err());

        // Revision TOCTOU: moving an approval from rev 1 to rev 2 enqueues a distinct `approval_r:` key
        // and invalidates the rev 1 button HMAC/lookup so it can NEVER silently approve rev 2!
        let r1_row = enqueue("rev_aid", "Wire $10", 1);
        gate::mark_accepted(&db.lock().unwrap(), &r1_row, Some("201")).unwrap();
        let r2_row = enqueue("rev_aid", "Wire $1000", 2);
        gate::mark_accepted(&db.lock().unwrap(), &r2_row, Some("202")).unwrap();
        let r1_btn = approval_markup(&cfg.auth_secret, &r1_row).unwrap()["inline_keyboard"][0][0]["callback_data"].clone();
        let r2_btn = approval_markup(&cfg.auth_secret, &r2_row).unwrap()["inline_keyboard"][0][0]["callback_data"].clone();
        assert_ne!(r1_btn, r2_btn);
        let stale_tap = json!({"id":"stale","from":{"id":42},"data":r1_btn,"message":{"chat":{"type":"private","id":42},"message_id":201}});
        let (stale_txt, stale_clear) = callback_response(&db, &cfg, &queues, &tg, Some("default"), &stale_tap).await;
        assert_eq!(stale_txt, "This approval is no longer available.");
        assert!(stale_clear);
        assert!(received.try_recv().is_err(), "stale rev-1 button must NEVER submit approval for rev-2");

        // Legacy un-revisioned outbox key never produces inline buttons
        let mut legacy = r1_row.clone();
        legacy.dedupe_key = Some("approval:default:rev_aid".into());
        assert!(approval_markup(&cfg.auth_secret, &legacy).is_none());
    }

    #[tokio::test]
    async fn send_returns_uncertain_partial_failure_after_text_succeeds() {
        use axum::routing::post;
        let app = axum::Router::new()
            .route("/sendMessage", post(|| async { axum::Json(json!({ "ok": true, "result": { "message_id": 101 } })) }))
            .route("/sendDocument", post(|| async { (axum::http::StatusCode::TOO_MANY_REQUESTS, axum::Json(json!({ "ok": false, "description": "rate limited" }))) }));
        let base = format!("http://{}", crate::integration_tests::spawn_router(app).await);
        let tmp = tempfile::tempdir().unwrap();
        let file_path = tmp.path().join("report.pdf");
        std::fs::write(&file_path, b"%PDF-1.4").unwrap();
        let media = vec![json!({"local_path": file_path.to_string_lossy().to_string(), "name": "report.pdf", "mime_type": "application/pdf"})];
        match send_to_base(&reqwest::Client::new(), &base, "123456", "Report attached", &media, None).await {
            Err(ChannelSendError::Uncertain { message: msg, .. }) => assert!(msg.contains("partial delivery"), "unexpected message: {msg}"),
            other => panic!("expected Uncertain partial-delivery error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn outbound_audio_uses_send_voice_with_400_fallback_and_send_audio_for_other_audio() {
        use axum::{extract::Multipart, http::StatusCode, routing::post};
        use std::sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex};

        let calls = Arc::new(Mutex::new(Vec::<(String, Vec<String>)>::new()));
        let (calls_v, calls_a, fail_voice) = (calls.clone(), calls.clone(), Arc::new(AtomicBool::new(false)));
        let fail_v = fail_voice.clone();
        let extract_fields = |mut mp: Multipart| async move {
            let mut names = Vec::new();
            while let Ok(Some(f)) = mp.next_field().await {
                if let Some(n) = f.name() { names.push(n.to_string()); }
                let _ = f.bytes().await;
            }
            names
        };
        let app = axum::Router::new()
            .route("/sendVoice", post(move |mp: Multipart| {
                let (calls, fail) = (calls_v.clone(), fail_v.clone());
                async move {
                    let fields = extract_fields(mp).await;
                    calls.lock().unwrap().push(("sendVoice".into(), fields));
                    if fail.load(Ordering::SeqCst) {
                        return (StatusCode::BAD_REQUEST, axum::Json(json!({ "ok": false, "description": "Bad Request: VOICE_MESSAGES_FORBIDDEN" })));
                    }
                    (StatusCode::OK, axum::Json(json!({ "ok": true, "result": { "message_id": 501 } })))
                }
            }))
            .route("/sendAudio", post(move |mp: Multipart| {
                let calls = calls_a.clone();
                async move {
                    let fields = extract_fields(mp).await;
                    calls.lock().unwrap().push(("sendAudio".into(), fields));
                    (StatusCode::OK, axum::Json(json!({ "ok": true, "result": { "message_id": 502 } })))
                }
            }));
        let base = format!("http://{}", crate::integration_tests::spawn_router(app).await);
        let http = reqwest::Client::new();
        let tmp = tempfile::tempdir().unwrap();
        let (ogg_path, mp3_path) = (tmp.path().join("note.ogg"), tmp.path().join("track.mp3"));
        std::fs::write(&ogg_path, b"OggS-fake-opus").unwrap();
        std::fs::write(&mp3_path, b"ID3-fake-mp3").unwrap();
        let ogg_media = vec![json!({"local_path": ogg_path.to_string_lossy().to_string(), "name": "note.ogg", "mime_type": "audio/ogg; codecs=opus"})];
        let mp3_media = vec![json!({"local_path": mp3_path.to_string_lossy().to_string(), "name": "track.mp3", "mime_type": "audio/mpeg"})];

        assert_eq!(send_to_base(&http, &base, "42", "", &ogg_media, None).await.unwrap().as_deref(), Some("501"));
        fail_voice.store(true, Ordering::SeqCst);
        assert_eq!(send_to_base(&http, &base, "42", "", &ogg_media, None).await.unwrap().as_deref(), Some("502"));
        assert_eq!(send_to_base(&http, &base, "42", "", &mp3_media, None).await.unwrap().as_deref(), Some("502"));

        let recorded = calls.lock().unwrap().clone();
        assert_eq!(recorded.len(), 4);
        assert_eq!((recorded[0].0.as_str(), recorded[1].0.as_str(), recorded[2].0.as_str(), recorded[3].0.as_str()), ("sendVoice", "sendVoice", "sendAudio", "sendAudio"));
        assert!(recorded[0].1.contains(&"voice".to_string()) && recorded[2].1.contains(&"audio".to_string()) && recorded[3].1.contains(&"audio".to_string()));
    }

    #[tokio::test]
    async fn send_voice_does_not_fallback_on_unrelated_400_and_combines_multipart_receipts() {
        use axum::{http::StatusCode, routing::post};
        use std::sync::{Arc, Mutex};

        for (msg, want) in [
            ("Telegram sendVoice HTTP 400: Bad Request: VOICE_MESSAGES_FORBIDDEN", true),
            ("Telegram sendVoice HTTP 400: Bad Request: wrong file identifier/HTTP URL specified", true),
            ("Telegram sendVoice HTTP 400: Bad Request: wrong type of the web page content", true),
            ("Telegram sendVoice HTTP 400: unsupported opus codec", true),
            ("Telegram sendVoice HTTP 400: Bad Request: failed to get HTTP URL content", false),
            ("Telegram sendVoice HTTP 400: Bad Request: unsupported parse_mode", false),
            ("Telegram sendVoice HTTP 400: Bad Request: chat not found", false),
            ("Telegram read voice.ogg '/tmp/voice.ogg': No such file or directory", false),
        ] {
            assert_eq!(should_fallback_send_voice_to_audio(msg), want, "{msg}");
        }

        let calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let (c1, c2, c3) = (calls.clone(), calls.clone(), calls.clone());
        let app = axum::Router::new()
            .route("/sendMessage", post(move || { let c = c1.clone(); async move { c.lock().unwrap().push("sendMessage".into()); (StatusCode::OK, axum::Json(json!({ "ok": true, "result": { "message_id": 701 } }))) } }))
            .route("/sendVoice", post(move || { let c = c2.clone(); async move { c.lock().unwrap().push("sendVoice".into()); (StatusCode::BAD_REQUEST, axum::Json(json!({ "ok": false, "description": "Bad Request: chat not found" }))) } }))
            .route("/sendAudio", post(move || { let c = c3.clone(); async move { c.lock().unwrap().push("sendAudio".into()); (StatusCode::OK, axum::Json(json!({ "ok": true, "result": { "message_id": 702 } }))) } }));
        let base = format!("http://{}", crate::integration_tests::spawn_router(app).await);
        let http = reqwest::Client::new();
        let tmp = tempfile::tempdir().unwrap();
        let (ogg_path, mp3_path) = (tmp.path().join("voice.ogg"), tmp.path().join("clip.mp3"));
        std::fs::write(&ogg_path, b"OggS-fake").unwrap();
        std::fs::write(&mp3_path, b"ID3-fake").unwrap();

        let ogg_media = vec![json!({"local_path": ogg_path.to_string_lossy().to_string(), "name": "voice.ogg", "mime_type": "audio/ogg"})];
        assert!(matches!(send_to_base(&http, &base, "42", "", &ogg_media, None).await, Err(ChannelSendError::Permanent { message: ref m, .. }) if m.contains("chat not found")));
        assert_eq!(*calls.lock().unwrap(), vec!["sendVoice".to_string()]);

        calls.lock().unwrap().clear();
        let mp3_media = vec![json!({"local_path": mp3_path.to_string_lossy().to_string(), "name": "clip.mp3", "mime_type": "audio/mpeg"})];
        assert_eq!(send_to_base(&http, &base, "42", "Listen to this", &mp3_media, None).await.unwrap().as_deref(), Some("701,702"));
    }
}
