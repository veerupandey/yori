use crate::channels::{
    persist_poller_inbound, pick_str, send_json_checked, spawn_poller_inbound, ChannelSendError,
    InboundMessage,
};
use crate::config::Config;
use crate::db::{now_ms, Db, IntakeOutcome, DEFAULT_TENANT};
use crate::router::ChannelQueues;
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
        self.api_base.as_deref().unwrap_or(if self.provider == "resend" {
            "https://api.resend.com"
        } else {
            "https://api.agentmail.to"
        })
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

pub fn parse_webhook(payload: &Value, tenant_id: &str, fallback_to: &str) -> Option<InboundMessage> {
    let data = payload.get("data").filter(|v| v.is_object()).unwrap_or(payload);
    let raw_from = pick_str(&[&data["from"], &data["sender"], &data["from"]["address"], &data["from"]["email"]])?;
    let from_addr = extract_email_addr(raw_from);
    if from_addr.is_empty() || !from_addr.contains('@') {
        return None;
    }

    let raw_to = data["to"]
        .as_str()
        .or_else(|| {
            data["to"].as_array().and_then(|a| a.first()).and_then(|v| {
                v.as_str().or_else(|| v["address"].as_str()).or_else(|| v["email"].as_str())
            })
        })
        .unwrap_or(fallback_to);

    let subject = data["subject"].as_str().unwrap_or("").trim();
    let body = pick_str(&[&data["text"], &data["body"], &data["plain"]]).unwrap_or("");

    // Reject failed SPF/DKIM/DMARC verdicts and downgrade forwarded/mismatched-Reply-To mail to `group`.
    let auth_failed = ["spf", "dkim", "dmarc"].into_iter().any(|k| {
        data[k].as_str().or_else(|| data["auth"][k].as_str()).or_else(|| data["headers"][k].as_str())
            .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "fail" | "softfail" | "permerror" | "temperror"))
    }) || data["headers"]["authentication-results"].as_str().or_else(|| data["authentication_results"].as_str())
        .is_some_and(|s| { let l = s.to_ascii_lowercase(); l.contains("dkim=fail") || l.contains("dmarc=fail") || l.contains("spf=fail") });
    if auth_failed {
        return None;
    }
    let lower_subj = subject.to_ascii_lowercase();
    let untrusted = lower_subj.starts_with("fwd:") || lower_subj.starts_with("fw:") || data["headers"]["x-forwarded-for"].is_string()
        || pick_str(&[&data["reply_to"], &data["headers"]["reply-to"]]).map(extract_email_addr).filter(|r| r.contains('@')).is_some_and(|r| r != from_addr);
    let conversation_kind = if untrusted { "group" } else { "private" };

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

    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "email".into(),
        peer_id: from_addr.clone(),
        text,
        external_msg_id: pick_str(&[&data["message_id"], &data["id"]]).map(str::to_string),
        reply_to_external_id: pick_str(&[&data["in_reply_to"], &data["reply_to_id"]]).map(str::to_string),
        media: data["attachments"].as_array().cloned().unwrap_or_default(),
        received_at: now_ms(),
        provider_account: extract_email_addr(raw_to),
        sender_id: Some(from_addr),
        conversation_kind: conversation_kind.into(),
    })
}

async fn encode_attachments(media: &[Value]) -> Result<Vec<Value>, String> {
    let mut out = Vec::new();
    for item in media.iter().take(6) {
        let Some(path) = item["local_path"].as_str().filter(|s| !s.is_empty()) else {
            continue;
        };
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|e| format!("Failed to read attachment '{path}': {e}"))?;
        let filename = item["name"].as_str().filter(|s| !s.is_empty()).unwrap_or("attachment");
        let mime = item["mime_type"].as_str().filter(|s| !s.is_empty()).unwrap_or("application/octet-stream");
        out.push(json!({
            "filename": filename,
            "content_type": mime,
            "content": base64::engine::general_purpose::STANDARD.encode(bytes),
        }));
    }
    Ok(out)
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
    let attachments = encode_attachments(media).await.map_err(ChannelSendError::Permanent)?;
    let trimmed_subj = subject.trim();
    let subj = if trimmed_subj.is_empty() {
        "Yori".to_string()
    } else if trimmed_subj.to_ascii_lowercase().starts_with("re:") {
        trimmed_subj.to_string()
    } else {
        format!("Re: {trimmed_subj}")
    };
    let base = cfg.effective_api_base();
    let mut payload = json!({ "to": [peer_email], "subject": subj, "text": body });
    if !attachments.is_empty() {
        payload["attachments"] = Value::Array(attachments);
    }
    let reply_id = reply_to_msg_id.filter(|s| !s.is_empty());

    let (endpoint, label) = if cfg.provider == "resend" {
        if cfg.agent_email.is_empty() {
            return Err(ChannelSendError::Permanent("Agent email address is not configured".into()));
        }
        payload["from"] = json!(cfg.agent_email);
        if let Some(mid) = reply_id {
            payload["headers"] = json!({ "In-Reply-To": mid, "References": mid });
        }
        (format!("{base}/emails"), "Resend email")
    } else {
        let inbox = cfg
            .effective_inbox_id()
            .ok_or_else(|| ChannelSendError::Permanent("AgentMail inbox_id is not configured".into()))?;
        let ep = match reply_id {
            Some(mid) => format!("{base}/v0/inboxes/{inbox}/messages/{mid}/reply"),
            None => format!("{base}/v0/inboxes/{inbox}/messages/send"),
        };
        (ep, "AgentMail")
    };

    let val = send_json_checked(http.post(&endpoint).bearer_auth(api_key).json(&payload), label, label).await?;
    Ok(pick_str(&[&val["message_id"], &val["id"]]).map(str::to_string))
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
            let api_key = email_cfg.api_key.as_deref().filter(|s| !s.is_empty());
            let inbox = email_cfg.effective_inbox_id();
            if !email_cfg.enabled || !email_cfg.poll || email_cfg.provider != "agentmail" || api_key.is_none() || inbox.is_none() {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            let url = format!("{}/v0/inboxes/{}/messages?limit=20", email_cfg.effective_api_base(), inbox.unwrap_or(""));
            if let Ok(resp) = http.get(&url).bearer_auth(api_key.unwrap_or("")).send().await {
                if resp.status().is_success() {
                    if let Ok(v) = resp.json::<Value>().await {
                        let items = v["messages"].as_array().or_else(|| v.as_array()).cloned().unwrap_or_default();
                        for item in items.into_iter().rev() {
                            let Some(mut msg) = parse_webhook(&item, DEFAULT_TENANT, &email_cfg.agent_email) else {
                                continue;
                            };
                            // Ignore outbound messages sent by the agent itself (anti-loop).
                            if !email_cfg.agent_email.is_empty() && msg.peer_id == email_cfg.agent_email {
                                continue;
                            }
                            match persist_poller_inbound(&db, &mut msg, true) {
                                None => break,
                                Some(Ok(IntakeOutcome::Created(req_row))) => {
                                    spawn_poller_inbound(&db, &cfg, &queues, req_row, msg, "Email poller");
                                }
                                Some(_) => {}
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

    #[test]
    fn parse_webhook_handles_object_array_to_and_name_addr() {
        let payload = json!({
            "from": { "address": "Alice Smith <Alice@Example.com>" },
            "to": [{ "email": "Yori Assistant <Yori@Agent.test>" }],
            "subject": "Hello",
            "text": "Body text"
        });
        let msg = parse_webhook(&payload, "default", "").unwrap();
        assert_eq!(msg.peer_id, "alice@example.com");
        assert_eq!(msg.provider_account, "yori@agent.test");

        let payload2 = json!({
            "from": "Bob <bob@example.com>",
            "to": [{ "address": "Support <support@yori.test>" }],
            "text": "Ping"
        });
        let msg2 = parse_webhook(&payload2, "default", "").unwrap();
        assert_eq!(msg2.peer_id, "bob@example.com");
        assert_eq!(msg2.provider_account, "support@yori.test");
    }

    #[test]
    fn parse_webhook_rejects_failed_auth_and_marks_forwarded_untrusted() {
        assert!(parse_webhook(&json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "approve", "dkim": "fail"}), "default", "").is_none());
        assert!(parse_webhook(&json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "approve", "headers": {"authentication-results": "mx; spf=pass; dmarc=fail"}}), "default", "").is_none());
        assert_eq!(parse_webhook(&json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "Fwd: Invoice", "text": "See below", "dkim": "pass"}), "default", "").unwrap().conversation_kind, "group");
        assert_eq!(parse_webhook(&json!({"from": "owner@example.com", "reply_to": "attacker@evil.test", "to": "yori@example.com", "subject": "Hi", "text": "Wire"}), "default", "").unwrap().conversation_kind, "group");
    }

    #[tokio::test]
    async fn encode_attachments_errors_on_missing_local_path() {
        let missing = vec![json!({
            "local_path": "/nonexistent/yori-test-missing-file-12345.pdf",
            "name": "missing.pdf",
            "mime_type": "application/pdf",
        })];
        let err = encode_attachments(&missing).await.unwrap_err();
        assert!(err.contains("Failed to read attachment"), "unexpected err: {err}");

        let tmp = tempfile::tempdir().unwrap();
        let ok_path = tmp.path().join("note.txt");
        std::fs::write(&ok_path, b"hello").unwrap();
        let ok = encode_attachments(&[json!({
            "local_path": ok_path.to_string_lossy().to_string(),
            "name": "note.txt",
            "mime_type": "text/plain",
        })])
        .await
        .unwrap();
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0]["filename"], "note.txt");
        assert_eq!(ok[0]["content"], "aGVsbG8=");
    }
}
