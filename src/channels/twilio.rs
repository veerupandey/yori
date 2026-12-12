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

    let url = format!(
        "{}/2010-04-01/Accounts/{sid}/Messages.json",
        cfg.effective_api_base()
    );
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

/// Initiates an outbound Twilio Voice call and returns the carrier `CallSid` receipt.
pub async fn place_call(
    http: &reqwest::Client,
    cfg: &TwilioConfig,
    to: &str,
    twiml_url: &str,
    status_callback_url: &str,
) -> Result<String, String> {
    let sid = cfg
        .account_sid
        .as_deref()
        .ok_or_else(|| "TWILIO_ACCOUNT_SID is not configured".to_string())?;
    let auth = cfg
        .auth_token
        .as_deref()
        .ok_or_else(|| "TWILIO_AUTH_TOKEN is not configured".to_string())?;
    let from = cfg
        .effective_voice_from()
        .ok_or_else(|| "TWILIO_VOICE_FROM (or TWILIO_SMS_FROM) is not configured".to_string())?;
    let url = format!(
        "{}/2010-04-01/Accounts/{sid}/Calls.json",
        cfg.effective_api_base()
    );
    let form = [
        ("To", to),
        ("From", from),
        ("Url", twiml_url),
        ("Method", "POST"),
        ("StatusCallback", status_callback_url),
        ("StatusCallbackMethod", "POST"),
        ("StatusCallbackEvent", "initiated"),
        ("StatusCallbackEvent", "ringing"),
        ("StatusCallbackEvent", "answered"),
        ("StatusCallbackEvent", "completed"),
    ];
    let res = http
        .post(url)
        .basic_auth(sid, Some(auth))
        .form(&form)
        .send()
        .await
        .map_err(|e| format!("Twilio Calls API failed: {e}"))?;
    let status = res.status();
    let body = res.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("Twilio Calls API HTTP {}: {body}", status.as_u16()));
    }
    let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    parsed["sid"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| "Twilio Calls API returned no CallSid receipt".to_string())
}

/// Live-updates an active Twilio call with new TwiML (e.g. private hold, verified owner bridge, or hangup).
pub async fn update_call_twiml(
    http: &reqwest::Client,
    cfg: &TwilioConfig,
    call_sid: &str,
    twiml: &str,
) -> Result<(), String> {
    let sid = cfg
        .account_sid
        .as_deref()
        .ok_or_else(|| "TWILIO_ACCOUNT_SID is not configured".to_string())?;
    let auth = cfg
        .auth_token
        .as_deref()
        .ok_or_else(|| "TWILIO_AUTH_TOKEN is not configured".to_string())?;
    let url = format!(
        "{}/2010-04-01/Accounts/{sid}/Calls/{call_sid}.json",
        cfg.effective_api_base()
    );
    let res = http
        .post(url)
        .basic_auth(sid, Some(auth))
        .form(&[("Twiml", twiml)])
        .send()
        .await
        .map_err(|e| format!("Twilio call update failed: {e}"))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let body = res.text().await.unwrap_or_default();
        return Err(format!("Twilio call update HTTP {code}: {body}"));
    }
    Ok(())
}

/// Terminates an active Twilio call at the carrier immediately.
pub async fn terminate_call(
    http: &reqwest::Client,
    cfg: &TwilioConfig,
    call_sid: &str,
) -> Result<(), String> {
    let sid = cfg
        .account_sid
        .as_deref()
        .ok_or_else(|| "TWILIO_ACCOUNT_SID is not configured".to_string())?;
    let auth = cfg
        .auth_token
        .as_deref()
        .ok_or_else(|| "TWILIO_AUTH_TOKEN is not configured".to_string())?;
    let url = format!(
        "{}/2010-04-01/Accounts/{sid}/Calls/{call_sid}.json",
        cfg.effective_api_base()
    );
    let res = http
        .post(url)
        .basic_auth(sid, Some(auth))
        .form(&[("Status", "completed")])
        .send()
        .await
        .map_err(|e| format!("Twilio call terminate failed: {e}"))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let body = res.text().await.unwrap_or_default();
        return Err(format!("Twilio call terminate HTTP {code}: {body}"));
    }
    Ok(())
}

fn xml_escape(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

pub fn voice_twiml(spoken: &str, gather_action: Option<&str>) -> String {
    let escaped = xml_escape(spoken);
    match gather_action {
        Some(action) => format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Gather input=\"speech dtmf\" bargeIn=\"true\" speechTimeout=\"auto\" action=\"{}\" method=\"POST\" timeout=\"5\"><Say>{escaped}</Say></Gather></Response>",
            xml_escape(action)
        ),
        None => format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Say>{escaped}</Say></Response>"
        ),
    }
}

pub fn voice_twiml_hold(spoken: &str, poll_url: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Say>{}</Say><Pause length=\"6\"/><Redirect method=\"POST\">{}</Redirect></Response>",
        xml_escape(spoken),
        xml_escape(poll_url)
    )
}

pub fn voice_twiml_bridge(owner_phone: &str, action_url: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Dial action=\"{}\" method=\"POST\">{}</Dial></Response>",
        xml_escape(action_url),
        xml_escape(owner_phone)
    )
}

pub fn voice_twiml_silent() -> String {
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Pause length=\"60\"/></Response>".into()
}

pub fn voice_twiml_hangup(spoken: Option<&str>) -> String {
    match spoken.filter(|s| !s.trim().is_empty()) {
        Some(text) => format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Say>{}</Say><Hangup/></Response>",
            xml_escape(text)
        ),
        None => "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response><Hangup/></Response>".into(),
    }
}
