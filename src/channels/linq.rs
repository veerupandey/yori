use crate::channels::{
    classify_http_status, classify_reaction, classify_reqwest_error, media_mime, media_name,
    media_url, pick_str, ChannelSendError, InboundMessage, InboundReaction,
};
use crate::config::LinqConfig;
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
    Reaction(InboundReaction),
}

struct LinqEnvelope<'a> {
    chat_id: Option<&'a str>,
    peer_id: String,
    sender_identity: String,
    provider_account: &'a str,
    is_group: bool,
}

fn extract_envelope<'a>(data: &'a Value) -> Option<LinqEnvelope<'a>> {
    if data["direction"].as_str().is_some_and(|d| d.eq_ignore_ascii_case("outbound"))
        || data["from_me"].as_bool() == Some(true)
        || data["is_from_me"].as_bool() == Some(true)
    {
        return None;
    }
    let chat_id = pick_str(&[&data["chat_id"], &data["chat"]["id"]]);
    let sender_handle = pick_str(&[&data["from"], &data["sender_handle"]["handle"]]);
    let peer_id = chat_id.or(sender_handle)?.to_string();
    let sender_identity = sender_handle.unwrap_or(&peer_id).to_string();
    let is_group = data["chat"]["is_group"].as_bool() == Some(true)
        || data["is_group"].as_bool() == Some(true)
        || data["chat"]["type"].as_str().is_some_and(|t| t.eq_ignore_ascii_case("group"))
        || data["chat"]["handles"].as_array().is_some_and(|h| h.len() > 2);
    let provider_account = pick_str(&[&data["to"], &data["phone_number"], &data["recipient_handle"]["handle"]]).unwrap_or("");
    Some(LinqEnvelope { chat_id, peer_id, sender_identity, provider_account, is_group })
}

fn sender_allowed(allowed_senders: &[String], identities: &[&str]) -> bool {
    allowed_senders.iter().map(|s| s.trim()).any(|a| {
        a == "*" || identities.iter().any(|id| a.eq_ignore_ascii_case(id))
    })
}

fn parse_linq_reaction(data: &Value, tenant_id: &str, allowed_senders: &[String]) -> LinqWebhookOutcome {
    if data["operation"].as_str().is_some_and(|o| o.eq_ignore_ascii_case("remove")) {
        return LinqWebhookOutcome::Ignored;
    }
    let Some(env) = extract_envelope(data) else { return LinqWebhookOutcome::Ignored; };
    if !sender_allowed(allowed_senders, &[&env.sender_identity]) {
        return LinqWebhookOutcome::Ignored;
    }
    let Some(target_msg_id) = pick_str(&[
        &data["target_message_id"], &data["reaction"]["message_id"],
        &data["reply_to"]["message_id"], &data["message_id"],
    ]) else { return LinqWebhookOutcome::Ignored; };
    let Some(raw_emoji) = [
        &data["emoji"], &data["reaction"]["emoji"], &data["reaction"]["type"], &data["tapback"], &data["type"],
    ]
    .into_iter()
    .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
    .find(|cand| classify_reaction(cand).is_some())
    else { return LinqWebhookOutcome::Ignored; };
    LinqWebhookOutcome::Reaction(InboundReaction {
        tenant_id: tenant_id.to_string(),
        channel_id: "linq".into(),
        provider_account: env.provider_account.to_string(),
        peer_id: env.peer_id,
        sender_id: Some(env.sender_identity),
        target_external_msg_id: target_msg_id.to_string(),
        emoji: raw_emoji.to_string(),
        is_group: env.is_group,
        received_at: crate::db::now_ms(),
    })
}

pub fn parse_webhook(payload: &Value, tenant_id: &str, allowed_senders: &[String]) -> LinqWebhookOutcome {
    let data = payload.get("data").unwrap_or(payload);
    if let Some(ev) = payload["event_type"].as_str().or_else(|| payload["type"].as_str()) {
        if ["reaction.added", "message.reaction", "tapback.added"].iter().any(|k| ev.eq_ignore_ascii_case(k)) {
            return parse_linq_reaction(data, tenant_id, allowed_senders);
        }
        if !ev.eq_ignore_ascii_case("message.received") {
            return LinqWebhookOutcome::Ignored;
        }
    }
    let Some(env) = extract_envelope(data) else { return LinqWebhookOutcome::Ignored; };

    let mut text = pick_str(&[&data["text"], &data["body"]]).unwrap_or("").to_string();
    let mut media = Vec::new();
    for part in data["parts"].as_array().into_iter().flatten() {
        match part["type"].as_str() {
            Some("text") => if let Some(v) = part["value"].as_str() {
                if !text.is_empty() { text.push('\n'); }
                text.push_str(v.trim());
            },
            Some("media" | "attachment") => if let Some(url) = part["url"].as_str().or_else(|| part["value"].as_str()) {
                media.push(json!({
                    "url": url,
                    "mime_type": media_mime(part, "application/octet-stream"),
                    "name": part["filename"].as_str().unwrap_or("attachment"),
                }));
            },
            _ => {}
        }
    }
    if text.is_empty() && media.is_empty() {
        return LinqWebhookOutcome::Ignored;
    }

    if !sender_allowed(allowed_senders, &[&env.sender_identity, &env.peer_id]) {
        let preview = if text.is_empty() { format!("[{} attachment(s)]", media.len()) } else { text.chars().take(120).collect() };
        return LinqWebhookOutcome::PendingSender {
            sender: env.sender_identity,
            chat_id: env.chat_id.map(str::to_string),
            preview,
        };
    }

    let is_forwarded = data["is_forwarded"].as_bool() == Some(true);
    LinqWebhookOutcome::Accepted(
        InboundMessage::new(tenant_id, "linq", env.peer_id, text)
            .with_ids(
                pick_str(&[&data["id"], &data["message_id"]]).map(str::to_string),
                pick_str(&[&data["reply_to"]["message_id"], &data["reply_to_id"]]).map(str::to_string),
                Some(env.sender_identity),
            )
            .with_context(env.provider_account, media, env.is_group)
            .mark_forwarded(is_forwarded),
    )
}

pub fn is_linq_chat_id(peer_id: &str) -> bool {
    let p = peer_id.trim();
    p.starts_with("chat_")
        || (!p.is_empty() && !p.contains('@') && !p.starts_with('+') && p.contains('-') && p.chars().any(|c| c.is_ascii_alphabetic()))
}

fn normalize_phone_or_handle(peer_id: &str) -> String {
    let p = peer_id.trim();
    if p.contains('@') { return p.to_string(); }
    let cleaned: String = p.chars().enumerate().filter(|&(i, c)| c.is_ascii_digit() || (i == 0 && c == '+')).map(|(_, c)| c).collect();
    if cleaned.len() >= 7 { cleaned } else { p.to_string() }
}

async fn post_linq_parts(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    token: &str,
    peer_id: &str,
    parts: &[Value],
) -> Result<Option<String>, (Option<u16>, ChannelSendError)> {
    let existing = is_linq_chat_id(peer_id);
    let endpoint = if existing { format!("{}/chats/{}/messages", cfg.api_base, peer_id.trim()) } else { format!("{}/chats", cfg.api_base) };
    let mut payload = if existing {
        json!({ "message": { "parts": parts } })
    } else {
        json!({ "to": [normalize_phone_or_handle(peer_id)], "message": { "parts": parts } })
    };
    if !existing {
        if let Some(from) = cfg.from_number.as_deref() { payload["from"] = json!(from); }
    }

    // Retry ONLY proven pre-acceptance failures (TCP connect error or HTTP 429).
    for attempt in 1..=2 {
        match http.post(&endpoint).bearer_auth(token).json(&payload).send().await {
            Ok(r) if r.status().is_success() => {
                let v: Value = r.json().await.unwrap_or(Value::Null);
                return Ok(pick_str(&[&v["message"]["id"], &v["data"]["id"], &v["id"]]).map(str::to_string));
            }
            Ok(r) => {
                let (status, txt) = (r.status().as_u16(), r.text().await.unwrap_or_default());
                if status == 429 && attempt == 1 {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
                return Err((Some(status), classify_http_status("Linq", status, &txt)));
            }
            Err(e) => {
                let err = classify_reqwest_error("Linq network error", e);
                if matches!(err, ChannelSendError::Retryable(_)) && attempt == 1 {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    continue;
                }
                return Err((None, err));
            }
        }
    }
    unreachable!()
}

async fn post_linq_text(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    token: &str,
    peer_id: &str,
    text: &str,
) -> Result<Option<String>, ChannelSendError> {
    post_linq_parts(http, cfg, token, peer_id, &[json!({ "type": "text", "value": text })])
        .await
        .map_err(|(_, e)| e)
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    let token = cfg.api_token.as_deref().ok_or_else(|| ChannelSendError::Permanent("LINQ_API_TOKEN is not configured".into()))?;
    let trimmed_body = body.trim();
    let mut parts: Vec<Value> = (!trimmed_body.is_empty()).then(|| json!({ "type": "text", "value": body })).into_iter().collect();
    let allow_local = cfg.api_base.starts_with("http://127.0.0.1") || cfg.api_base.starts_with("http://localhost");
    let media_items: Vec<(String, String)> = media
        .iter()
        .filter_map(|item| {
            let url = media_url(item, allow_local)?;
            parts.push(json!({ "type": "media", "url": url }));
            Some((media_name(item, "attachment").to_string(), url.to_string()))
        })
        .collect();
    if parts.is_empty() {
        return Ok(None);
    }

    match post_linq_parts(http, cfg, token, peer_id, &parts).await {
        Ok(msg_id) => Ok(msg_id),
        Err((Some(code), _)) if (400..500).contains(&code) && code != 429 && !media_items.is_empty() => {
            eprintln!("Linq rejected media bundle (HTTP {code}); falling back to honest per-item/text delivery");
            if media_items.len() == 1 {
                let name = &media_items[0].0;
                let fallback = if trimmed_body.is_empty() {
                    format!("I couldn't attach {name} directly in iMessage right now — it's saved in Owner Desk -> Files.")
                } else {
                    format!("{body}\n\n(Couldn't attach {name} directly in iMessage right now — it's saved in Owner Desk -> Files.)")
                };
                return post_linq_text(http, cfg, token, peer_id, &fallback).await;
            }
            let mut primary_id = if !trimmed_body.is_empty() { post_linq_text(http, cfg, token, peer_id, body).await? } else { None };
            let mut any_sent = !trimmed_body.is_empty();
            let (mut failed_names, mut last_err) = (Vec::new(), None);
            for (name, url) in &media_items {
                match post_linq_parts(http, cfg, token, peer_id, &[json!({ "type": "media", "url": url })]).await {
                    Ok(id) => { any_sent = true; primary_id = primary_id.or(id); }
                    Err((_, err)) => {
                        eprintln!("Linq rejected individual media {name}: {}", err.as_str());
                        failed_names.push(name.clone());
                        last_err = Some(err);
                    }
                }
            }
            if !failed_names.is_empty() {
                let note = format!("Couldn't attach {} directly in iMessage — saved in Owner Desk -> Files.", failed_names.join(", "));
                match post_linq_text(http, cfg, token, peer_id, &note).await {
                    Ok(id) => { any_sent = true; primary_id = primary_id.or(id); }
                    Err(e) if !any_sent => return Err(e),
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

pub async fn send_tapback(http: &reqwest::Client, cfg: &LinqConfig, message_id: &str, reaction: &str) -> Result<(), String> {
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
