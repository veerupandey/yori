use crate::channels::InboundMessage;
use crate::config::WhatsappQrConfig;
use crate::db::now_ms;
use serde_json::{json, Value};

pub fn parse_webhook(payload: &Value, tenant_id: &str) -> Option<InboundMessage> {
    let peer_id = payload["peer_id"]
        .as_str()
        .or_else(|| payload["from"].as_str())?
        .trim()
        .to_string();
    if peer_id.is_empty() {
        return None;
    }
    let text = payload["text"].as_str().unwrap_or("").trim().to_string();
    let media = payload["media"].as_array().cloned().unwrap_or_default();
    if text.is_empty() && media.is_empty() {
        return None;
    }
    let is_group = payload["is_group"].as_bool() == Some(true) || peer_id.ends_with("@g.us");
    let sender_id = payload["sender"]
        .as_str()
        .or_else(|| payload["from"].as_str())
        .map(str::to_string)
        .or_else(|| Some(peer_id.clone()));
    let provider_account = payload["account"]
        .as_str()
        .unwrap_or("")
        .trim()
        .to_string();
    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "whatsapp_qr".into(),
        peer_id,
        text,
        external_msg_id: payload["id"].as_str().map(str::to_string),
        reply_to_external_id: payload["reply_to_id"].as_str().map(str::to_string),
        media,
        received_at: now_ms(),
        provider_account,
        sender_id,
        conversation_kind: if is_group {
            "group".into()
        } else {
            "private".into()
        },
    })
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &WhatsappQrConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, crate::channels::ChannelSendError> {
    if !cfg.enabled {
        return Err(crate::channels::ChannelSendError::Permanent(
            "WhatsApp QR sidecar is disabled".into(),
        ));
    }
    let mut req = http.post(format!("{}/send", cfg.sidecar_url)).json(&json!({
        "to": peer_id,
        "text": body,
        "media": media,
    }));
    if let Some(secret) = cfg.shared_secret.as_deref() {
        req = req.header("x-yori-sidecar-secret", secret);
    }
    let res = req
        .send()
        .await
        .map_err(|e| crate::channels::classify_reqwest_error("WhatsApp QR sidecar", e))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let txt = res.text().await.unwrap_or_default();
        return Err(crate::channels::classify_http_status(
            "WhatsApp QR",
            code,
            &txt,
        ));
    }
    let receipt = res
        .json::<Value>()
        .await
        .ok()
        .and_then(|v| v["id"].as_str().or_else(|| v["message_id"].as_str()).map(str::to_string));
    Ok(receipt)
}

pub async fn status(http: &reqwest::Client, cfg: &WhatsappQrConfig) -> Value {
    if !cfg.enabled {
        return json!({ "enabled": false, "connected": false });
    }
    let mut req = http.get(format!("{}/status", cfg.sidecar_url));
    if let Some(secret) = cfg.shared_secret.as_deref() {
        req = req.header("x-yori-sidecar-secret", secret);
    }
    match req.send().await {
        Ok(r) if r.status().is_success() => r
            .json::<Value>()
            .await
            .unwrap_or_else(|_| json!({ "enabled": true, "connected": false })),
        _ => json!({ "enabled": true, "connected": false, "error": "sidecar offline" }),
    }
}
