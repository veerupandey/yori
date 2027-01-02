use crate::channels::{
    classify_reaction, media_mime, media_name, media_url, pick_str, send_json_checked,
    ChannelSendError, InboundMessage, InboundReaction, TransportObservation,
};
use crate::config::LinqConfig;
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
    let sender_handle = pick_str(&[&data["from"], &data["from_handle"]["handle"], &data["sender_handle"]["handle"]]);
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
        &data["custom_emoji"], &data["reaction"]["custom_emoji"],
        &data["emoji"], &data["reaction"]["emoji"],
        &data["reaction_type"], &data["reaction"]["reaction_type"],
        &data["reaction"]["type"], &data["tapback"], &data["type"],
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
) -> Result<Option<String>, ChannelSendError> {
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
    let v = send_json_checked(http.post(&endpoint).bearer_auth(token).json(&payload), "Linq network error", "Linq").await?;
    if v["ok"].as_bool() == Some(false) || !v["error"].is_null() {
        return Err(ChannelSendError::uncertain("Linq returned an error in 2xx response"));
    }
    let Some(mid) = pick_str(&[&v["message"]["id"], &v["data"]["id"], &v["id"]]).map(str::to_string) else {
        return Err(ChannelSendError::uncertain("Linq send succeeded without a message id receipt"));
    };
    Ok(Some(mid))
}

async fn post_linq_text(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    token: &str,
    peer_id: &str,
    text: &str,
) -> Result<Option<String>, ChannelSendError> {
    post_linq_parts(http, cfg, token, peer_id, &[json!({ "type": "text", "value": text })]).await
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    let token = cfg.api_token.as_deref().ok_or_else(|| ChannelSendError::permanent_local("LINQ_API_TOKEN is not configured"))?;
    let trimmed_body = body.trim();
    let mut parts: Vec<Value> = (!trimmed_body.is_empty()).then(|| json!({ "type": "text", "value": body })).into_iter().collect();
    let allow_local = cfg.api_base.starts_with("http://127.0.0.1") || cfg.api_base.starts_with("http://localhost");
    let media_items: Vec<(String, String, bool)> = media
        .iter()
        .filter_map(|item| {
            let url = media_url(item, allow_local)?;
            let has_blob = item["token"].as_str().is_some_and(|s| !s.trim().is_empty());
            parts.push(json!({ "type": "media", "url": url }));
            Some((media_name(item, "attachment").to_string(), url.to_string(), has_blob))
        })
        .collect();
    if parts.is_empty() {
        return Err(ChannelSendError::permanent_local("Linq message has no text or deliverable media"));
    }

    match post_linq_parts(http, cfg, token, peer_id, &parts).await {
        Ok(msg_id) => Ok(msg_id),
        // Fallback ONLY on explicit media-rejection 4xx statuses (never 401/403/404/429/5xx).
        Err(err) if matches!(err.status(), Some(400 | 413 | 415 | 422)) && !media_items.is_empty() => {
            eprintln!("Linq rejected media bundle (HTTP {:?}); falling back to honest per-item/text delivery", err.status());
            if media_items.len() == 1 {
                let (name, url, has_blob) = &media_items[0];
                let detail = if *has_blob {
                    format!("couldn't attach {name} directly in iMessage right now — it's saved in Owner Desk -> Files.")
                } else {
                    format!("couldn't attach {name} directly in iMessage right now — view it here: {url}")
                };
                let fallback = if trimmed_body.is_empty() {
                    format!("I {detail}")
                } else {
                    format!("{body}\n\n(Note: {detail})")
                };
                return post_linq_text(http, cfg, token, peer_id, &fallback).await;
            }
            // Monotonic physical-send evidence lattice: once any operation is accepted or uncertain,
            // aggregate failure MUST stay Uncertain (never downgrading to Retryable or false Accepted).
            let mut primary_id = if !trimmed_body.is_empty() { post_linq_text(http, cfg, token, peer_id, body).await? } else { None };
            let mut any_sent = !trimmed_body.is_empty();
            let mut had_uncertain = false;
            let mut obs = TransportObservation::Reachable;
            let (mut failed_blobs, mut failed_urls, mut last_err): (Vec<String>, Vec<String>, Option<ChannelSendError>) =
                (Vec::new(), Vec::new(), None);
            for (name, url, has_blob) in &media_items {
                match post_linq_parts(http, cfg, token, peer_id, &[json!({ "type": "media", "url": url })]).await {
                    Ok(id) => { any_sent = true; primary_id = primary_id.or(id); }
                    Err(e) => {
                        obs = obs.combine(e.transport());
                        let stop = matches!(e, ChannelSendError::Uncertain { .. } | ChannelSendError::Retryable { .. });
                        if matches!(e, ChannelSendError::Uncertain { .. }) { had_uncertain = true; }
                        eprintln!("Linq rejected individual media {name}: {}", e.as_str());
                        if *has_blob {
                            failed_blobs.push(name.clone());
                        } else {
                            failed_urls.push(format!("{name}: {url}"));
                        }
                        last_err = Some(e);
                        if stop { break; }
                    }
                }
            }
            if had_uncertain {
                let detail = last_err.map(ChannelSendError::into_message).unwrap_or_else(|| "Linq fallback encountered uncertain delivery".into());
                return Err(ChannelSendError::uncertain_transport(format!("Linq partial/uncertain media fallback: {detail}"), None, obs));
            }
            if matches!(last_err, Some(ChannelSendError::Retryable { .. })) {
                return if any_sent {
                    let detail = last_err.map(ChannelSendError::into_message).unwrap_or_default();
                    Err(ChannelSendError::uncertain_transport(format!("Linq partial delivery interrupted by rate limit: {detail}"), None, obs))
                } else {
                    Err(last_err.unwrap())
                };
            }
            if !failed_blobs.is_empty() || !failed_urls.is_empty() {
                let mut note_parts = Vec::new();
                if !failed_blobs.is_empty() {
                    note_parts.push(format!(
                        "Couldn't attach {} directly in iMessage — saved in Owner Desk -> Files.",
                        failed_blobs.join(", ")
                    ));
                }
                if !failed_urls.is_empty() {
                    note_parts.push(format!(
                        "Couldn't attach directly in iMessage — view link(s): {}",
                        failed_urls.join(", ")
                    ));
                }
                let note = note_parts.join("\n");
                match post_linq_text(http, cfg, token, peer_id, &note).await {
                    Ok(id) => { any_sent = true; primary_id = primary_id.or(id); }
                    Err(e) => {
                        obs = obs.combine(e.transport());
                        if any_sent || matches!(e, ChannelSendError::Uncertain { .. }) {
                            let status = e.status();
                            return Err(ChannelSendError::uncertain_transport(
                                format!("Linq partial delivery (fallback notice failed: {})", e.into_message()),
                                status,
                                obs,
                            ));
                        }
                        return Err(e);
                    }
                }
            }
            if !any_sent {
                return Err(last_err.unwrap_or_else(|| ChannelSendError::permanent_remote("Linq failed to deliver any message parts", None)));
            }
            Ok(primary_id)
        }
        Err(err) => Err(err),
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
            matches!(res, Err(crate::channels::ChannelSendError::Permanent { .. })),
            "expected Permanent error when body is empty and all media + fallback fail, got {res:?}"
        );
    }

    #[tokio::test]
    async fn linq_415_fallback_preserves_external_url_without_claiming_desk_storage() {
        use std::sync::{Arc, Mutex};
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let cap_c = captured.clone();
        let app = axum::Router::new().fallback(move |axum::Json(body): axum::Json<Value>| {
            let cap = cap_c.clone();
            async move {
                let parts = body["message"]["parts"].as_array().cloned().unwrap_or_default();
                if parts.iter().any(|p| p["type"] == "media") {
                    return (axum::http::StatusCode::UNSUPPORTED_MEDIA_TYPE, axum::Json(json!({ "error": "415" })));
                }
                if let Some(txt) = parts.first().and_then(|p| p["value"].as_str()) {
                    cap.lock().unwrap().push(txt.to_string());
                }
                (axum::http::StatusCode::OK, axum::Json(json!({ "id": "linq_fb_1" })))
            }
        });
        let addr = crate::integration_tests::spawn_router(app).await;
        let cfg = LinqConfig {
            api_base: format!("http://{addr}"),
            api_token: Some("tok".into()),
            webhook_secret: None,
            from_number: None,
            allowed_senders: vec![],
        };
        let http = reqwest::Client::new();
        let ext_media = vec![json!({ "name": "deck.pdf", "url": "https://cdn.example.com/deck.pdf" })];
        let rcpt = send(&http, &cfg, "chat_123", "Here is the deck", &ext_media).await.unwrap();
        assert_eq!(rcpt.as_deref(), Some("linq_fb_1"));
        let sent_txt = captured.lock().unwrap().join("\n");
        assert!(sent_txt.contains("https://cdn.example.com/deck.pdf"), "external URL must be preserved in fallback: {sent_txt}");
        assert!(!sent_txt.contains("Owner Desk -> Files"), "non-blob URL must NOT claim Desk Files storage: {sent_txt}");
    }

    #[test]
    fn linq_documented_reaction_schema_parses_custom_emoji_and_from_handle() {
        let custom = json!({
            "event_type": "reaction.added",
            "data": {
                "chat_id": "chat_99",
                "message_id": "msg_77",
                "reaction_type": "custom",
                "custom_emoji": "❤️",
                "from_handle": { "handle": "+15551112222" }
            }
        });
        match parse_webhook(&custom, "default", &["+15551112222".into()]) {
            LinqWebhookOutcome::Reaction(rx) => {
                assert_eq!((rx.peer_id.as_str(), rx.target_external_msg_id.as_str(), rx.emoji.as_str(), rx.sender_id.as_deref()), ("chat_99", "msg_77", "❤️", Some("+15551112222")));
            }
            other => panic!("expected Reaction, got {other:?}"),
        }
        let like = json!({
            "event_type": "reaction.added",
            "data": { "chat_id": "chat_99", "message_id": "msg_78", "reaction_type": "like", "from_handle": { "handle": "+15551112222" } }
        });
        assert!(matches!(parse_webhook(&like, "default", &["+15551112222".into()]), LinqWebhookOutcome::Reaction(rx) if rx.emoji == "like"));
    }
}
