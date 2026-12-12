use crate::channels::InboundMessage;
use crate::config::TwilioConfig;
use crate::db::now_ms;
use serde_json::{json, Value};
use std::collections::HashMap;

pub fn parse_inbound_form(
    form: &HashMap<String, String>,
    tenant_id: &str,
    whatsapp: bool,
) -> Option<InboundMessage> {
    let from = form.get("From")?.trim();
    if from.is_empty() {
        return None;
    }
    let peer_id = from.strip_prefix("whatsapp:").unwrap_or(from).to_string();
    let text = form
        .get("Body")
        .or_else(|| form.get("SpeechResult"))
        .map(|s| s.trim().to_string())
        .unwrap_or_default();

    let num_media: usize = form
        .get("NumMedia")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut media = Vec::new();
    for i in 0..num_media.min(10) {
        if let Some(url) = form.get(&format!("MediaUrl{i}")) {
            let mime = form
                .get(&format!("MediaContentType{i}"))
                .map(String::as_str)
                .unwrap_or("application/octet-stream");
            media.push(json!({ "url": url, "mime_type": mime }));
        }
    }

    if text.is_empty() && media.is_empty() {
        return None;
    }

    let provider_account = form
        .get("To")
        .map(|s| s.strip_prefix("whatsapp:").unwrap_or(s).to_string())
        .unwrap_or_default();
    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: if whatsapp {
            "twilio_whatsapp".into()
        } else {
            "twilio_sms".into()
        },
        sender_id: Some(peer_id.clone()),
        peer_id,
        text,
        external_msg_id: form
            .get("MessageSid")
            .or_else(|| form.get("CallSid"))
            .cloned(),
        reply_to_external_id: None,
        media,
        received_at: now_ms(),
        provider_account,
        conversation_kind: "private".into(),
    })
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &TwilioConfig,
    whatsapp: bool,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, crate::channels::ChannelSendError> {
    let sid = cfg.account_sid.as_deref().ok_or_else(|| {
        crate::channels::ChannelSendError::Permanent(
            "TWILIO_ACCOUNT_SID is not configured".to_string(),
        )
    })?;
    let auth = cfg.auth_token.as_deref().ok_or_else(|| {
        crate::channels::ChannelSendError::Permanent(
            "TWILIO_AUTH_TOKEN is not configured".to_string(),
        )
    })?;
    let from = if whatsapp {
        cfg.whatsapp_from.as_deref().ok_or_else(|| {
            crate::channels::ChannelSendError::Permanent(
                "TWILIO_WHATSAPP_FROM is not configured".to_string(),
            )
        })?
    } else {
        cfg.sms_from.as_deref().ok_or_else(|| {
            crate::channels::ChannelSendError::Permanent(
                "TWILIO_SMS_FROM is not configured".to_string(),
            )
        })?
    };

    let to = if whatsapp && !peer_id.starts_with("whatsapp:") {
        format!("whatsapp:{peer_id}")
    } else {
        peer_id.to_string()
    };
    let from_fmt = if whatsapp && !from.starts_with("whatsapp:") {
        format!("whatsapp:{from}")
    } else {
        from.to_string()
    };

    let mut form: Vec<(&str, String)> =
        vec![("To", to), ("From", from_fmt), ("Body", body.to_string())];
    for item in media.iter().take(5) {
        if let Some(url) = item["url"].as_str() {
            form.push(("MediaUrl", url.to_string()));
        }
    }

    let url = format!("https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json");
    let res = http
        .post(url)
        .basic_auth(sid, Some(auth))
        .form(&form)
        .send()
        .await
        .map_err(|e| crate::channels::classify_reqwest_error("Twilio send", e))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let txt = res.text().await.unwrap_or_default();
        return Err(crate::channels::classify_http_status("Twilio", code, &txt));
    }
    let receipt = res
        .json::<Value>()
        .await
        .ok()
        .and_then(|v| v["sid"].as_str().map(str::to_string));
    Ok(receipt)
}

pub fn voice_twiml(spoken: &str, gather_action: Option<&str>) -> String {
    let escaped = spoken
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    match gather_action {
        Some(action) => format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Gather input=\"speech\" action=\"{action}\" method=\"POST\" timeout=\"4\"><Say>{escaped}</Say></Gather></Response>"
        ),
        None => format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Say>{escaped}</Say></Response>"
        ),
    }
}
