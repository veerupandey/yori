use crate::channels::{send_json_checked, ChannelSendError, InboundMessage};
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

    let num_media: usize = form.get("NumMedia").and_then(|v| v.parse().ok()).unwrap_or(0);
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
        channel_id: if whatsapp { "twilio_whatsapp" } else { "twilio_sms" }.into(),
        sender_id: Some(peer_id.clone()),
        peer_id,
        text,
        external_msg_id: form.get("MessageSid").or_else(|| form.get("CallSid")).cloned(),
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
) -> Result<Option<String>, ChannelSendError> {
    let (sid, auth) = twilio_creds(cfg).map_err(ChannelSendError::Permanent)?;
    let from = if whatsapp {
        cfg.whatsapp_from.as_deref().ok_or("TWILIO_WHATSAPP_FROM is not configured")
    } else {
        cfg.sms_from.as_deref().ok_or("TWILIO_SMS_FROM is not configured")
    }
    .map_err(|m| ChannelSendError::Permanent(m.into()))?;

    let fmt_addr = |addr: &str| {
        if whatsapp && !addr.starts_with("whatsapp:") {
            format!("whatsapp:{addr}")
        } else {
            addr.to_string()
        }
    };
    let mut form: Vec<(&str, String)> =
        vec![("To", fmt_addr(peer_id)), ("From", fmt_addr(from)), ("Body", body.to_string())];
    for item in media.iter().take(5) {
        if let Some(url) = item["url"].as_str() {
            form.push(("MediaUrl", url.to_string()));
        }
    }

    let url = format!("{}/2010-04-01/Accounts/{sid}/Messages.json", cfg.effective_api_base());
    let val = send_json_checked(
        http.post(url).basic_auth(sid, Some(auth)).form(&form),
        "Twilio send",
        "Twilio",
    )
    .await?;
    Ok(val["sid"].as_str().map(str::to_string))
}

fn twilio_creds(cfg: &TwilioConfig) -> Result<(&str, &str), String> {
    let sid = cfg.account_sid.as_deref().ok_or_else(|| "TWILIO_ACCOUNT_SID is not configured".to_string())?;
    let auth = cfg.auth_token.as_deref().ok_or_else(|| "TWILIO_AUTH_TOKEN is not configured".to_string())?;
    Ok((sid, auth))
}

async fn post_twilio_form(
    http: &reqwest::Client,
    cfg: &TwilioConfig,
    endpoint_suffix: &str,
    form: &[(&str, &str)],
    op: &str,
) -> Result<String, String> {
    let (sid, auth) = twilio_creds(cfg)?;
    let url = format!("{}/2010-04-01/Accounts/{sid}/{endpoint_suffix}", cfg.effective_api_base());
    let res = http
        .post(url)
        .basic_auth(sid, Some(auth))
        .form(form)
        .send()
        .await
        .map_err(|e| format!("{op} failed: {e}"))?;
    let status = res.status();
    let body = res.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("{op} HTTP {}: {body}", status.as_u16()));
    }
    Ok(body)
}

/// Initiates an outbound Twilio Voice call and returns the carrier `CallSid` receipt.
pub async fn place_call(
    http: &reqwest::Client,
    cfg: &TwilioConfig,
    to: &str,
    twiml_url: &str,
    status_callback_url: &str,
) -> Result<String, String> {
    let from = cfg
        .effective_voice_from()
        .ok_or_else(|| "TWILIO_VOICE_FROM (or TWILIO_SMS_FROM) is not configured".to_string())?;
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
    let body = post_twilio_form(http, cfg, "Calls.json", &form, "Twilio Calls API").await?;
    let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    parsed["sid"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| "Twilio Calls API returned no CallSid receipt".to_string())
}

/// Live-updates an active Twilio call with new TwiML (e.g. private hold, verified owner bridge, or hangup).
pub async fn update_call_twiml(http: &reqwest::Client, cfg: &TwilioConfig, call_sid: &str, twiml: &str) -> Result<(), String> {
    post_twilio_form(http, cfg, &format!("Calls/{call_sid}.json"), &[("Twiml", twiml)], "Twilio call update")
        .await
        .map(|_| ())
}

/// Terminates an active Twilio call at the carrier immediately.
pub async fn terminate_call(http: &reqwest::Client, cfg: &TwilioConfig, call_sid: &str) -> Result<(), String> {
    post_twilio_form(http, cfg, &format!("Calls/{call_sid}.json"), &[("Status", "completed")], "Twilio call terminate")
        .await
        .map(|_| ())
}

fn xml_escape(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn twiml_wrap(inner: &str) -> String {
    format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Response>{inner}</Response>")
}

pub fn voice_twiml(spoken: &str, gather_action: Option<&str>) -> String {
    let escaped = xml_escape(spoken);
    match gather_action {
        Some(action) => twiml_wrap(&format!(
            "<Gather input=\"speech dtmf\" bargeIn=\"true\" speechTimeout=\"auto\" action=\"{}\" method=\"POST\" timeout=\"5\"><Say>{escaped}</Say></Gather>",
            xml_escape(action)
        )),
        None => twiml_wrap(&format!("<Say>{escaped}</Say>")),
    }
}

pub fn voice_twiml_hold(spoken: &str, poll_url: &str) -> String {
    twiml_wrap(&format!(
        "<Say>{}</Say><Pause length=\"6\"/><Redirect method=\"POST\">{}</Redirect>",
        xml_escape(spoken),
        xml_escape(poll_url)
    ))
}

pub fn voice_twiml_bridge(owner_phone: &str, dial_action_url: &str, owner_leg_status_url: &str) -> String {
    twiml_wrap(&format!(
        "<Dial action=\"{}\" method=\"POST\" timeout=\"25\"><Number statusCallback=\"{}\" statusCallbackMethod=\"POST\" statusCallbackEvent=\"initiated ringing answered completed\">{}</Number></Dial>",
        xml_escape(dial_action_url),
        xml_escape(owner_leg_status_url),
        xml_escape(owner_phone),
    ))
}

pub fn voice_twiml_stream(ws_url: &str, token: &str, tenant_id: &str, call_id: &str, greeting: Option<&str>) -> String {
    let say = greeting
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|g| format!("<Say>{}</Say>", xml_escape(g)))
        .unwrap_or_default();
    twiml_wrap(&format!(
        "{say}<Connect><Stream url=\"{}\"><Parameter name=\"token\" value=\"{}\"/><Parameter name=\"tenant\" value=\"{}\"/><Parameter name=\"call_id\" value=\"{}\"/></Stream></Connect>",
        xml_escape(ws_url),
        xml_escape(token),
        xml_escape(tenant_id),
        xml_escape(call_id),
    ))
}

pub fn voice_twiml_silent() -> String {
    twiml_wrap("<Pause length=\"60\"/>")
}

pub fn voice_twiml_hangup(spoken: Option<&str>) -> String {
    match spoken.filter(|s| !s.trim().is_empty()) {
        Some(text) => twiml_wrap(&format!("<Say>{}</Say><Hangup/>", xml_escape(text))),
        None => twiml_wrap("<Hangup/>"),
    }
}
