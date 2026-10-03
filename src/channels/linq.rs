use crate::channels::InboundMessage;
use crate::config::LinqConfig;
use crate::db::now_ms;
use serde_json::{json, Value};

pub fn parse_webhook(payload: &Value, tenant_id: &str) -> Option<InboundMessage> {
    let data = payload.get("data").unwrap_or(payload);
    let peer_id = data["chat_id"]
        .as_str()
        .or_else(|| data["from"].as_str())
        .or_else(|| data["sender_handle"]["handle"].as_str())?
        .to_string();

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
        return None;
    }

    let external_msg_id = data["id"]
        .as_str()
        .or_else(|| data["message_id"].as_str())
        .map(str::to_string);
    let reply_to_external_id = data["reply_to"]["message_id"]
        .as_str()
        .or_else(|| data["reply_to_id"].as_str())
        .map(str::to_string);

    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "linq".into(),
        peer_id,
        text,
        external_msg_id,
        reply_to_external_id,
        media,
        received_at: now_ms(),
    })
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &LinqConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<(), String> {
    let token = cfg
        .api_token
        .as_deref()
        .ok_or_else(|| "LINQ_API_TOKEN is not configured".to_string())?;

    let mut parts = Vec::new();
    if !body.trim().is_empty() {
        parts.push(json!({ "type": "text", "value": body }));
    }
    for item in media {
        if let Some(url) = item["url"].as_str() {
            parts.push(json!({ "type": "media", "url": url }));
        }
    }
    if parts.is_empty() {
        return Ok(());
    }

    let endpoint = if peer_id.starts_with("chat_") || peer_id.contains('-') {
        format!("{}/chats/{peer_id}/messages", cfg.api_base)
    } else {
        format!("{}/chats", cfg.api_base)
    };

    let payload = if endpoint.ends_with("/messages") {
        json!({ "message": { "parts": parts } })
    } else {
        let mut p = json!({
            "to": [peer_id],
            "message": { "parts": parts }
        });
        if let Some(from) = cfg.from_number.as_deref() {
            p["from"] = json!(from);
        }
        p
    };

    // Retry up to 3 attempts on transient network / 5xx errors
    let mut last_err = String::new();
    for attempt in 1..=3 {
        let res = http
            .post(&endpoint)
            .bearer_auth(token)
            .json(&payload)
            .send()
            .await;
        match res {
            Ok(r) if r.status().is_success() => return Ok(()),
            Ok(r) => {
                let status = r.status();
                let txt = r.text().await.unwrap_or_default();
                last_err = format!("Linq HTTP {status}: {txt}");
                if !status.is_server_error() && status.as_u16() != 429 {
                    return Err(last_err);
                }
            }
            Err(e) => {
                last_err = format!("Linq network error: {e}");
            }
        }
        if attempt < 3 {
            tokio::time::sleep(std::time::Duration::from_millis(400 * attempt)).await;
        }
    }
    Err(last_err)
}

#[allow(dead_code)]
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
