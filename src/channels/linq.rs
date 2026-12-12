use crate::channels::InboundMessage;
use crate::config::LinqConfig;
use crate::db::now_ms;
use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub enum LinqWebhookOutcome {
    Ignored,
    PendingSender {
        sender: String,
        chat_id: Option<String>,
        preview: String,
    },
    Accepted(InboundMessage),
}

pub fn parse_webhook(
    payload: &Value,
    tenant_id: &str,
    allowed_senders: &[String],
) -> LinqWebhookOutcome {
    // Only accept inbound messages; ignore sent echoes, delivery/read receipts, reactions, and typing events.
    if let Some(ev) = payload["event_type"]
        .as_str()
        .or_else(|| payload["type"].as_str())
    {
        if !ev.eq_ignore_ascii_case("message.received") {
            return LinqWebhookOutcome::Ignored;
        }
    }

    let data = payload.get("data").unwrap_or(payload);
    if data["direction"]
        .as_str()
        .is_some_and(|d| d.eq_ignore_ascii_case("outbound"))
        || data["from_me"].as_bool() == Some(true)
        || data["is_from_me"].as_bool() == Some(true)
    {
        return LinqWebhookOutcome::Ignored;
    }

    let chat_id = data["chat_id"]
        .as_str()
        .or_else(|| data["chat"]["id"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let sender_handle = data["from"]
        .as_str()
        .or_else(|| data["sender_handle"]["handle"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Some(peer_id) = chat_id.or(sender_handle).map(str::to_string) else {
        return LinqWebhookOutcome::Ignored;
    };
    let sender_identity = sender_handle.unwrap_or(&peer_id).to_string();

    let mut text = data["text"]
        .as_str()
        .or_else(|| data["body"].as_str())
        .unwrap_or("")
        .trim()
        .to_string();

    let mut media = Vec::new();
    if let Some(parts) = data["parts"].as_array() {
        for part in parts {
            match part["type"].as_str() {
                Some("text") => {
                    if let Some(v) = part["value"].as_str() {
                        if !text.is_empty() {
                            text.push('\n');
                        }
                        text.push_str(v.trim());
                    }
                }
                Some("media") | Some("attachment") => {
                    if let Some(url) = part["url"].as_str().or_else(|| part["value"].as_str()) {
                        media.push(json!({
                            "url": url,
                            "mime_type": part["mime_type"].as_str().unwrap_or("application/octet-stream"),
                            "name": part["filename"].as_str().unwrap_or("attachment"),
                        }));
                    }
                }
                _ => {}
            }
        }
    }

    if text.is_empty() && media.is_empty() {
        return LinqWebhookOutcome::Ignored;
    }

    let is_allowed = allowed_senders.iter().any(|allowed| {
        let a = allowed.trim();
        a == "*"
            || a.eq_ignore_ascii_case(&sender_identity)
            || a.eq_ignore_ascii_case(&peer_id)
            || chat_id.is_some_and(|c| a.eq_ignore_ascii_case(c))
    });
    if !is_allowed {
        let preview = if text.is_empty() {
            format!("[{} attachment(s)]", media.len())
        } else {
            text.chars().take(120).collect()
        };
        return LinqWebhookOutcome::PendingSender {
            sender: sender_identity,
            chat_id: chat_id.map(str::to_string),
            preview,
        };
    }

    let external_msg_id = data["id"]
        .as_str()
        .or_else(|| data["message_id"].as_str())
        .map(str::to_string);
    let reply_to_external_id = data["reply_to"]["message_id"]
        .as_str()
        .or_else(|| data["reply_to_id"].as_str())
        .map(str::to_string);
    let is_group = data["chat"]["is_group"].as_bool() == Some(true)
        || data["is_group"].as_bool() == Some(true)
        || data["chat"]["type"]
            .as_str()
            .is_some_and(|t| t.eq_ignore_ascii_case("group"))
        || data["chat"]["handles"]
            .as_array()
            .is_some_and(|h| h.len() > 2);
    let provider_account = data["to"]
        .as_str()
        .or_else(|| data["phone_number"].as_str())
        .or_else(|| data["recipient_handle"]["handle"].as_str())
        .unwrap_or("")
        .trim()
        .to_string();

    LinqWebhookOutcome::Accepted(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "linq".into(),
        peer_id,
        text,
        external_msg_id,
        reply_to_external_id,
        media,
        received_at: now_ms(),
        provider_account,
        sender_id: Some(sender_identity),
        conversation_kind: if is_group {
            "group".into()
        } else {
            "private".into()
        },
    })
}

pub fn is_linq_chat_id(peer_id: &str) -> bool {
    let p = peer_id.trim();
    if p.starts_with("chat_") {
        return true;
    }
    if p.is_empty() || p.contains('@') || p.starts_with('+') {
        return false;
    }
    // Formatted phone numbers like "555-123-4567" or "(555) 123-4567" contain only digits/separators.
    let has_alpha = p.chars().any(|c| c.is_ascii_alphabetic());
    has_alpha && p.contains('-')
}

fn normalize_phone_or_handle(peer_id: &str) -> String {
    let p = peer_id.trim();
    if p.contains('@') {
        return p.to_string();
    }
    // Strip visual phone formatting (-, spaces, parens) while preserving leading '+' and digits.
    let cleaned: String = p
        .chars()
        .enumerate()
        .filter(|&(idx, c)| c.is_ascii_digit() || (idx == 0 && c == '+'))
        .map(|(_, c)| c)
        .collect();
    if cleaned.len() >= 7 {
        cleaned
    } else {
        p.to_string()
    }
}

async fn post_linq_parts(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    token: &str,
    peer_id: &str,
    parts: &[Value],
) -> Result<Option<String>, (Option<u16>, crate::channels::ChannelSendError)> {
    let use_existing_chat = is_linq_chat_id(peer_id);
    let endpoint = if use_existing_chat {
        format!("{}/chats/{}/messages", cfg.api_base, peer_id.trim())
    } else {
        format!("{}/chats", cfg.api_base)
    };

    let payload = if use_existing_chat {
        json!({ "message": { "parts": parts } })
    } else {
        let mut p = json!({
            "to": [normalize_phone_or_handle(peer_id)],
            "message": { "parts": parts }
        });
        if let Some(from) = cfg.from_number.as_deref() {
            p["from"] = json!(from);
        }
        p
    };

    // Retry ONLY proven pre-acceptance failures (TCP connect error or HTTP 429 rate limit).
    // Never blindly retry 5xx or mid-flight network timeouts where Linq may already have accepted the send.
    for attempt in 1..=2 {
        let res = http
            .post(&endpoint)
            .bearer_auth(token)
            .json(&payload)
            .send()
            .await;
        match res {
            Ok(r) if r.status().is_success() => {
                let resp_json: Value = r.json().await.unwrap_or(Value::Null);
                let msg_id = resp_json["message"]["id"]
                    .as_str()
                    .or_else(|| resp_json["data"]["id"].as_str())
                    .or_else(|| resp_json["id"].as_str())
                    .map(str::to_string);
                return Ok(msg_id);
            }
            Ok(r) => {
                let status = r.status().as_u16();
                let txt = r.text().await.unwrap_or_default();
                if status == 429 && attempt < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    continue;
                }
                return Err((
                    Some(status),
                    crate::channels::classify_http_status("Linq", status, &txt),
                ));
            }
            Err(e) => {
                let classified = crate::channels::classify_reqwest_error("Linq network error", e);
                if matches!(classified, crate::channels::ChannelSendError::Retryable(_))
                    && attempt < 2
                {
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                    continue;
                }
                return Err((None, classified));
            }
        }
    }
    Err((
        None,
        crate::channels::ChannelSendError::Retryable("Linq request did not complete".into()),
    ))
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, crate::channels::ChannelSendError> {
    let token = cfg.api_token.as_deref().ok_or_else(|| {
        crate::channels::ChannelSendError::Permanent("LINQ_API_TOKEN is not configured".to_string())
    })?;

    let mut parts = Vec::new();
    let trimmed_body = body.trim();
    if !trimmed_body.is_empty() {
        parts.push(json!({ "type": "text", "value": body }));
    }
    let allow_local_media = cfg.api_base.starts_with("http://127.0.0.1")
        || cfg.api_base.starts_with("http://localhost");
    let mut media_items: Vec<(String, String)> = Vec::new();
    for item in media {
        if let Some(url) = item["url"].as_str() {
            if url.starts_with("https://") || (allow_local_media && url.starts_with("http://")) {
                let name = item["name"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("attachment")
                    .to_string();
                media_items.push((name, url.to_string()));
                parts.push(json!({ "type": "media", "url": url }));
            }
        }
    }
    if parts.is_empty() {
        return Ok(None);
    }

    match post_linq_parts(http, cfg, token, peer_id, &parts).await {
        Ok(msg_id) => Ok(msg_id),
        Err((Some(code), _err))
            if (400..500).contains(&code) && code != 429 && !media_items.is_empty() =>
        {
            eprintln!(
                "Linq rejected media bundle (HTTP {code}); falling back to honest per-item/text delivery"
            );
            if media_items.len() == 1 {
                let failed_name = &media_items[0].0;
                let fallback_text = if trimmed_body.is_empty() {
                    format!(
                        "I couldn't attach {failed_name} directly in iMessage right now — it's saved in Owner Desk -> Files."
                    )
                } else {
                    format!(
                        "{body}\n\n(Couldn't attach {failed_name} directly in iMessage right now — it's saved in Owner Desk -> Files.)"
                    )
                };
                return post_linq_parts(
                    http,
                    cfg,
                    token,
                    peer_id,
                    &[json!({ "type": "text", "value": fallback_text })],
                )
                .await
                .map_err(|(_, e)| e);
            }

            // Multiple media items: send text first so the reply is never lost, then try each file individually.
            let mut primary_id = None;
            if !trimmed_body.is_empty() {
                primary_id = post_linq_parts(
                    http,
                    cfg,
                    token,
                    peer_id,
                    &[json!({ "type": "text", "value": body })],
                )
                .await
                .map_err(|(_, e)| e)?;
            }
            let mut failed_names = Vec::new();
            for (name, url) in &media_items {
                match post_linq_parts(
                    http,
                    cfg,
                    token,
                    peer_id,
                    &[json!({ "type": "media", "url": url })],
                )
                .await
                {
                    Ok(id) => {
                        if primary_id.is_none() {
                            primary_id = id;
                        }
                    }
                    Err((_, item_err)) => {
                        eprintln!(
                            "Linq rejected individual media {name}: {}",
                            item_err.into_message()
                        );
                        failed_names.push(name.clone());
                    }
                }
            }
            if !failed_names.is_empty() {
                let note = format!(
                    "Couldn't attach {} directly in iMessage — saved in Owner Desk -> Files.",
                    failed_names.join(", ")
                );
                let _ = post_linq_parts(
                    http,
                    cfg,
                    token,
                    peer_id,
                    &[json!({ "type": "text", "value": note })],
                )
                .await;
            }
            Ok(primary_id)
        }
        Err((_, err)) => Err(err),
    }
}

pub async fn send_tapback(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    message_id: &str,
    reaction: &str,
) -> Result<(), String> {
    let token = cfg
        .api_token
        .as_deref()
        .ok_or_else(|| "LINQ_API_TOKEN is not configured".to_string())?;
    let res = http
        .post(format!("{}/messages/{message_id}/reactions", cfg.api_base))
        .bearer_auth(token)
        .json(&json!({ "operation": "add", "type": reaction }))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !res.status().is_success() {
        return Err(format!("Linq tapback HTTP {}", res.status()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguishes_linq_chat_ids_from_formatted_phone_numbers() {
        assert!(is_linq_chat_id("chat_abc123"));
        assert!(is_linq_chat_id("550e8400-e29b-41d4-a716-446655440000"));
        assert!(!is_linq_chat_id("+1-555-999-8888"));
        assert!(!is_linq_chat_id("+15559998888"));
        assert!(!is_linq_chat_id("555-999-8888"));
        assert!(!is_linq_chat_id("(555) 999-8888"));
        assert!(!is_linq_chat_id("owner@icloud.com"));
        assert_eq!(normalize_phone_or_handle("+1-555-999-8888"), "+15559998888");
        assert_eq!(
            normalize_phone_or_handle("owner@icloud.com"),
            "owner@icloud.com"
        );
    }

    #[test]
    fn parses_nested_chat_id_fallback() {
        let payload = json!({
            "event_type": "message.received",
            "data": {
                "id": "m_nested",
                "chat": { "id": "chat_nested_1" },
                "from": "+15559998888",
                "text": "hello"
            }
        });
        match parse_webhook(&payload, "default", &["+15559998888".into()]) {
            LinqWebhookOutcome::Accepted(msg) => {
                assert_eq!(msg.peer_id, "chat_nested_1");
                assert_eq!(msg.text, "hello");
            }
            other => panic!("expected Accepted, got {other:?}"),
        }
    }
}
