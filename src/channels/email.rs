use crate::channels::{ChannelSendError, InboundMessage};
use crate::config::Config;
use crate::db::{now_ms, Db, DEFAULT_TENANT};
use crate::router::{self, ChannelQueues};
use base64::Engine as _;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct EmailConfig {
    pub enabled: bool,
    pub provider: String, // "agentmail" | "resend"
    pub agent_email: String,
    pub api_key: Option<String>,
    pub inbox_id: Option<String>,
    pub webhook_secret: Option<String>,
    pub api_base: Option<String>,
    pub poll: bool,
}

impl Default for EmailConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            provider: "agentmail".into(),
            agent_email: String::new(),
            api_key: None,
            inbox_id: None,
            webhook_secret: None,
            api_base: None,
            poll: true,
        }
    }
}

impl EmailConfig {
    pub fn effective_api_base(&self) -> &str {
        if let Some(ref b) = self.api_base {
            return b.as_str();
        }
        if self.provider == "resend" {
            "https://api.resend.com"
        } else {
            "https://api.agentmail.to"
        }
    }

    pub fn effective_inbox_id(&self) -> Option<&str> {
        self.inbox_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| (!self.agent_email.is_empty()).then_some(self.agent_email.as_str()))
    }
}

pub fn extract_email_addr(raw: &str) -> String {
    let trimmed = raw.trim();
    if let (Some(lt), Some(gt)) = (trimmed.find('<'), trimmed.rfind('>')) {
        if lt < gt {
            return trimmed[lt + 1..gt].trim().to_ascii_lowercase();
        }
    }
    trimmed.to_ascii_lowercase()
}

pub fn parse_webhook(
    payload: &Value,
    tenant_id: &str,
    fallback_to: &str,
) -> Option<InboundMessage> {
    let data = payload.get("data").filter(|v| v.is_object()).unwrap_or(payload);
    let raw_from = data["from"]
        .as_str()
        .or_else(|| data["sender"].as_str())
        .or_else(|| data["from"]["address"].as_str())?;
    let from_addr = extract_email_addr(raw_from);
    if from_addr.is_empty() || !from_addr.contains('@') {
        return None;
    }

    let raw_to = data["to"]
        .as_str()
        .or_else(|| data["to"].as_array().and_then(|a| a.first()).and_then(|v| v.as_str()))
        .unwrap_or(fallback_to);
    let to_addr = extract_email_addr(raw_to);

    let subject = data["subject"].as_str().unwrap_or("").trim();
    let body = data["text"]
        .as_str()
        .or_else(|| data["body"].as_str())
        .or_else(|| data["plain"].as_str())
        .unwrap_or("")
        .trim();

    // Allow `verify <code>` directly in subject OR body so linking works effortlessly via email.
    let text = if crate::router::parse_control(subject).is_some() {
        subject.to_string()
    } else if body.lines().next().is_some_and(|l| crate::router::parse_control(l).is_some()) {
        body.lines().next().unwrap_or("").trim().to_string()
    } else if !subject.is_empty() && !body.is_empty() {
        format!("Subject: {subject}\n\n{body}")
    } else if !body.is_empty() {
        body.to_string()
    } else if !subject.is_empty() {
        subject.to_string()
    } else {
        return None;
    };

    let msg_id = data["message_id"]
        .as_str()
        .or_else(|| data["id"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let in_reply_to = data["in_reply_to"]
        .as_str()
        .or_else(|| data["reply_to_id"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "email".into(),
        peer_id: from_addr.clone(),
        text,
        external_msg_id: msg_id,
        reply_to_external_id: in_reply_to,
        media: data["attachments"].as_array().cloned().unwrap_or_default(),
        received_at: now_ms(),
        provider_account: to_addr,
        sender_id: Some(from_addr),
        conversation_kind: "private".into(),
    })
}

async fn encode_attachments(media: &[Value]) -> Vec<Value> {
    let mut out = Vec::new();
    for item in media.iter().take(6) {
        let Some(path) = item["local_path"].as_str().filter(|s| !s.is_empty()) else {
            continue;
        };
        let Ok(bytes) = tokio::fs::read(path).await else {
            continue;
        };
        let filename = item["name"].as_str().filter(|s| !s.is_empty()).unwrap_or("attachment");
        let mime = item["mime_type"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("application/octet-stream");
        out.push(json!({
            "filename": filename,
            "content_type": mime,
            "content": base64::engine::general_purpose::STANDARD.encode(bytes),
        }));
    }
    out
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &EmailConfig,
    peer_email: &str,
    subject: &str,
    reply_to_msg_id: Option<&str>,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    if !cfg.enabled {
        return Err(ChannelSendError::Permanent("Email channel is disabled".into()));
    }
    let api_key = cfg
        .api_key
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ChannelSendError::Permanent("Email provider API key is not configured".into()))?;
    let attachments = encode_attachments(media).await;
    let subj = if subject.trim().is_empty() {
        "Yori".to_string()
    } else if subject.to_ascii_lowercase().starts_with("re:") {
        subject.trim().to_string()
    } else {
        format!("Re: {}", subject.trim())
    };
    let base = cfg.effective_api_base();

    let (endpoint, payload, label) = if cfg.provider == "resend" {
        if cfg.agent_email.is_empty() {
            return Err(ChannelSendError::Permanent("Agent email address is not configured".into()));
        }
        let mut p = json!({
            "from": cfg.agent_email,
            "to": [peer_email],
            "subject": subj,
            "text": body,
        });
        if let Some(mid) = reply_to_msg_id.filter(|s| !s.is_empty()) {
            p["headers"] = json!({ "In-Reply-To": mid, "References": mid });
        }
        if !attachments.is_empty() {
            p["attachments"] = Value::Array(attachments);
        }
        (format!("{base}/emails"), p, "Resend email")
    } else {
        let inbox = cfg
            .effective_inbox_id()
            .ok_or_else(|| ChannelSendError::Permanent("AgentMail inbox_id is not configured".into()))?;
        let mut p = json!({
            "to": [peer_email],
            "subject": subj,
            "text": body,
        });
        if !attachments.is_empty() {
            p["attachments"] = Value::Array(attachments);
        }
        let ep = match reply_to_msg_id.filter(|s| !s.is_empty()) {
            Some(mid) => format!("{base}/v0/inboxes/{inbox}/messages/{mid}/reply"),
            None => format!("{base}/v0/inboxes/{inbox}/messages/send"),
        };
        (ep, p, "AgentMail")
    };

    let res = http
        .post(&endpoint)
        .bearer_auth(api_key)
        .json(&payload)
        .send()
        .await
        .map_err(|e| crate::channels::classify_reqwest_error(label, e))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let txt = res.text().await.unwrap_or_default();
        return Err(crate::channels::classify_http_status(label, code, &txt));
    }
    let val = res.json::<Value>().await.unwrap_or(Value::Null);
    let receipt = val["message_id"]
        .as_str()
        .or_else(|| val["id"].as_str())
        .map(str::to_string);
    Ok(receipt)
}

pub fn spawn_poller(db: Db, cfg: Arc<Config>, queues: Arc<ChannelQueues>) {
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .expect("email poller http");

        loop {
            let email_cfg = db
                .lock()
                .ok()
                .map(|conn| crate::db::resolve_email_config(&conn, DEFAULT_TENANT))
                .unwrap_or_default();
            let can_poll = email_cfg.enabled
                && email_cfg.poll
                && email_cfg.provider == "agentmail"
                && email_cfg.api_key.as_deref().is_some_and(|s| !s.is_empty())
                && email_cfg.effective_inbox_id().is_some();

            if !can_poll {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            let api_key = email_cfg.api_key.as_deref().unwrap_or("");
            let inbox = email_cfg.effective_inbox_id().unwrap_or("");
            let url = format!("{}/v0/inboxes/{inbox}/messages?limit=20", email_cfg.effective_api_base());
            if let Ok(resp) = http.get(&url).bearer_auth(api_key).send().await {
                if resp.status().is_success() {
                    if let Ok(v) = resp.json::<Value>().await {
                        let items = v["messages"]
                            .as_array()
                            .or_else(|| v.as_array())
                            .cloned()
                            .unwrap_or_default();
                        for item in items.into_iter().rev() {
                            let Some(mut msg) = parse_webhook(&item, DEFAULT_TENANT, &email_cfg.agent_email) else {
                                continue;
                            };
                            // Ignore outbound messages sent by the agent itself (anti-loop).
                            if !email_cfg.agent_email.is_empty() && msg.peer_id == email_cfg.agent_email {
                                continue;
                            }
                            let intake = match db.lock() {
                                Ok(conn) => {
                                    if let Ok(Some(link)) = crate::db::find_active_verified_link(
                                        &conn,
                                        "email",
                                        &msg.provider_account,
                                        &msg.peer_id,
                                        now_ms(),
                                    ) {
                                        msg.tenant_id = link.tenant_id;
                                    }
                                    crate::db::record_inbound_request_with_meta(
                                        &conn,
                                        &msg.tenant_id,
                                        &msg.channel_id,
                                        &msg.provider_account,
                                        &msg.peer_id,
                                        msg.sender_id.as_deref().unwrap_or(""),
                                        &msg.conversation_kind,
                                        msg.external_msg_id.as_deref(),
                                        &msg.text,
                                        &msg.media,
                                        msg.reply_to_external_id.as_deref(),
                                        msg.received_at,
                                    )
                                }
                                Err(_) => break,
                            };
                            if let Ok(crate::db::IntakeOutcome::Created(req_row)) = intake {
                                let (db_c, cfg_c, q_c) = (db.clone(), cfg.clone(), queues.clone());
                                tokio::spawn(async move {
                                    if let Err(e) = router::handle_durable_inbound(db_c, cfg_c, q_c, req_row, msg).await {
                                        eprintln!("Email poller inbound error: {e}");
                                    }
                                });
                            }
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(6)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_inbound_email_verify_and_task_payloads() {
        let verify = json!({
            "from": "Rakesh Pandey <rakesh@example.com>",
            "to": "yori@example.com",
            "subject": "verify ABCD-1234",
            "text": "linking email",
            "message_id": "<msg-1@example.com>"
        });
        let msg = parse_webhook(&verify, "default", "yori@example.com").unwrap();
        assert_eq!(msg.channel_id, "email");
        assert_eq!(msg.peer_id, "rakesh@example.com");
        assert_eq!(msg.provider_account, "yori@example.com");
        assert_eq!(msg.text, "verify ABCD-1234");

        let task = json!({
            "from": "rakesh@example.com",
            "to": ["yori@example.com"],
            "subject": "Weekly digest",
            "text": "Schedule a weekly summary every Monday at 9am."
        });
        let msg2 = parse_webhook(&task, "default", "yori@example.com").unwrap();
        assert!(msg2.text.contains("Subject: Weekly digest"));
        assert!(msg2.text.contains("Schedule a weekly summary"));
    }
}
