use crate::channels::{classify_http_status, classify_reqwest_error, pick_str, ChannelSendError, InboundMessage};
use crate::config::LinqConfig;
use crate::db::now_ms;
use serde_json::{json, Value};
use std::time::Duration;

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
    if let Some(ev) = payload["event_type"].as_str().or_else(|| payload["type"].as_str()) {
        if !ev.eq_ignore_ascii_case("message.received") {
            return LinqWebhookOutcome::Ignored;
        }
    }

    let data = payload.get("data").unwrap_or(payload);
    if data["direction"].as_str().is_some_and(|d| d.eq_ignore_ascii_case("outbound"))
        || data["from_me"].as_bool() == Some(true)
        || data["is_from_me"].as_bool() == Some(true)
    {
        return LinqWebhookOutcome::Ignored;
    }

    let chat_id = pick_str(&[&data["chat_id"], &data["chat"]["id"]]);
    let sender_handle = pick_str(&[&data["from"], &data["sender_handle"]["handle"]]);
    let Some(peer_id) = chat_id.or(sender_handle).map(str::to_string) else {
        return LinqWebhookOutcome::Ignored;
    };
    let sender_identity = sender_handle.unwrap_or(&peer_id).to_string();

    let mut text = pick_str(&[&data["text"], &data["body"]]).unwrap_or("").to_string();
    let mut media = Vec::new();
    for part in data["parts"].as_array().into_iter().flatten() {
        match part["type"].as_str() {
            Some("text") => {
                if let Some(v) = part["value"].as_str() {
                    if !text.is_empty() {
                        text.push('\n');
                    }
                    text.push_str(v.trim());
                }
            }
            Some("media" | "attachment") => {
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

    let is_group = data["chat"]["is_group"].as_bool() == Some(true)
        || data["is_group"].as_bool() == Some(true)
        || data["chat"]["type"].as_str().is_some_and(|t| t.eq_ignore_ascii_case("group"))
        || data["chat"]["handles"].as_array().is_some_and(|h| h.len() > 2);

    LinqWebhookOutcome::Accepted(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "linq".into(),
        peer_id,
        text,
        external_msg_id: pick_str(&[&data["id"], &data["message_id"]]).map(str::to_string),
        reply_to_external_id: pick_str(&[&data["reply_to"]["message_id"], &data["reply_to_id"]]).map(str::to_string),
        media,
        received_at: now_ms(),
        provider_account: pick_str(&[&data["to"], &data["phone_number"], &data["recipient_handle"]["handle"]])
            .unwrap_or("")
            .to_string(),
        sender_id: Some(sender_identity),
        conversation_kind: if is_group { "group" } else { "private" }.into(),
    })
}

pub fn is_linq_chat_id(peer_id: &str) -> bool {
    let p = peer_id.trim();
    p.starts_with("chat_")
        || (!p.is_empty() && !p.contains('@') && !p.starts_with('+') && p.contains('-') && p.chars().any(|c| c.is_ascii_alphabetic()))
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
    if cleaned.len() >= 7 { cleaned } else { p.to_string() }
}

async fn post_linq_parts(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    token: &str,
    peer_id: &str,
    parts: &[Value],
) -> Result<Option<String>, (Option<u16>, ChannelSendError)> {
    let use_existing_chat = is_linq_chat_id(peer_id);
    let endpoint = if use_existing_chat {
        format!("{}/chats/{}/messages", cfg.api_base, peer_id.trim())
    } else {
        format!("{}/chats", cfg.api_base)
    };
    let mut payload = if use_existing_chat {
        json!({ "message": { "parts": parts } })
    } else {
        json!({ "to": [normalize_phone_or_handle(peer_id)], "message": { "parts": parts } })
    };
    if !use_existing_chat {
        if let Some(from) = cfg.from_number.as_deref() {
            payload["from"] = json!(from);
        }
    }

    // Retry ONLY proven pre-acceptance failures (TCP connect error or HTTP 429 rate limit).
    // Never blindly retry 5xx or mid-flight network timeouts where Linq may already have accepted the send.
    let mut attempt = 0;
    loop {
        attempt += 1;
        match http.post(&endpoint).bearer_auth(token).json(&payload).send().await {
            Ok(r) if r.status().is_success() => {
                let v: Value = r.json().await.unwrap_or(Value::Null);
                return Ok(pick_str(&[&v["message"]["id"], &v["data"]["id"], &v["id"]]).map(str::to_string));
            }
            Ok(r) => {
                let (status, txt) = (r.status().as_u16(), r.text().await.unwrap_or_default());
                if status == 429 && attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
                return Err((Some(status), classify_http_status("Linq", status, &txt)));
            }
            Err(e) => {
                let err = classify_reqwest_error("Linq network error", e);
                if matches!(err, ChannelSendError::Retryable(_)) && attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    continue;
                }
                return Err((None, err));
            }
        }
    }
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    let token = cfg
        .api_token
        .as_deref()
        .ok_or_else(|| ChannelSendError::Permanent("LINQ_API_TOKEN is not configured".into()))?;

    let mut parts = Vec::new();
    let trimmed_body = body.trim();
    if !trimmed_body.is_empty() {
        parts.push(json!({ "type": "text", "value": body }));
    }
    let allow_local = cfg.api_base.starts_with("http://127.0.0.1") || cfg.api_base.starts_with("http://localhost");
    let mut media_items = Vec::new();
    for item in media {
        if let Some(url) = item["url"].as_str().filter(|u| u.starts_with("https://") || (allow_local && u.starts_with("http://"))) {
            let name = item["name"].as_str().filter(|s| !s.trim().is_empty()).unwrap_or("attachment").to_string();
            media_items.push((name, url.to_string()));
            parts.push(json!({ "type": "media", "url": url }));
        }
    }
    if parts.is_empty() {
        return Ok(None);
    }

    match post_linq_parts(http, cfg, token, peer_id, &parts).await {
        Ok(msg_id) => Ok(msg_id),
        Err((Some(code), _)) if (400..500).contains(&code) && code != 429 && !media_items.is_empty() => {
            eprintln!("Linq rejected media bundle (HTTP {code}); falling back to honest per-item/text delivery");
            let text_part = |s: &str| [json!({ "type": "text", "value": s })];
            if media_items.len() == 1 {
                let name = &media_items[0].0;
                let fallback = if trimmed_body.is_empty() {
                    format!("I couldn't attach {name} directly in iMessage right now — it's saved in Owner Desk -> Files.")
                } else {
                    format!("{body}\n\n(Couldn't attach {name} directly in iMessage right now — it's saved in Owner Desk -> Files.)")
                };
                return post_linq_parts(http, cfg, token, peer_id, &text_part(&fallback))
                    .await
                    .map_err(|(_, e)| e);
            }

            // Multiple media items: send text first so the reply is never lost, then try each file individually.
            let mut primary_id = if !trimmed_body.is_empty() {
                post_linq_parts(http, cfg, token, peer_id, &text_part(body)).await.map_err(|(_, e)| e)?
            } else {
                None
            };
            let mut any_sent = !trimmed_body.is_empty();
            let mut failed_names = Vec::new();
            let mut last_err = None;
            for (name, url) in &media_items {
                match post_linq_parts(http, cfg, token, peer_id, &[json!({ "type": "media", "url": url })]).await {
                    Ok(id) => {
                        any_sent = true;
                        primary_id = primary_id.or(id);
                    }
                    Err((_, item_err)) => {
                        eprintln!("Linq rejected individual media {name}: {}", item_err.as_str());
                        failed_names.push(name.clone());
                        last_err = Some(item_err);
                    }
                }
            }
            if !failed_names.is_empty() {
                let note = format!(
                    "Couldn't attach {} directly in iMessage — saved in Owner Desk -> Files.",
                    failed_names.join(", ")
                );
                match post_linq_parts(http, cfg, token, peer_id, &text_part(&note)).await {
                    Ok(id) => {
                        any_sent = true;
                        primary_id = primary_id.or(id);
                    }
                    Err((_, note_err)) if !any_sent => return Err(note_err),
                    Err(_) => {}
                }
            }
            if !any_sent {
                return Err(last_err.unwrap_or_else(|| ChannelSendError::Permanent("Linq failed to deliver any message parts".into())));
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
    let token = cfg.api_token.as_deref().ok_or_else(|| "LINQ_API_TOKEN is not configured".to_string())?;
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

    #[tokio::test]
    async fn send_with_empty_body_and_failing_media_returns_err() {
        let app = axum::Router::new().fallback(|| async {
            (
                axum::http::StatusCode::BAD_REQUEST,
                axum::Json(json!({ "error": "rejected" })),
            )
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let cfg = LinqConfig {
            api_base: format!("http://{addr}"),
            api_token: Some("tok".into()),
            webhook_secret: None,
            from_number: None,
            allowed_senders: vec![],
        };
        let http = reqwest::Client::new();
        let media = vec![
            json!({ "name": "a.png", "url": format!("http://{addr}/a.png") }),
            json!({ "name": "b.png", "url": format!("http://{addr}/b.png") }),
        ];
        let res = send(&http, &cfg, "chat_123", "", &media).await;
        assert!(
            matches!(res, Err(crate::channels::ChannelSendError::Permanent(_))),
            "expected Permanent error when body is empty and all media + fallback fail, got {res:?}"
        );
    }
}
