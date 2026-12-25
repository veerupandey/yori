use crate::channels::{
    is_untrusted_kind, media_mime, media_name, media_str, pick_str, poller_http_client,
    read_media_bytes, send_json_checked, spawn_poller_inbound, tag_media_provenance,
    ChannelSendError, InboundMessage,
};
use crate::config::Config;
use crate::db::{Db, DEFAULT_TENANT};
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
            enabled: false, provider: "agentmail".into(), agent_email: String::new(),
            api_key: None, inbox_id: None, webhook_secret: None, api_base: None, poll: true,
        }
    }
}

impl EmailConfig {
    pub fn effective_api_base(&self) -> &str {
        self.api_base.as_deref().unwrap_or(if self.provider == "resend" { "https://api.resend.com" } else { "https://api.agentmail.to" })
    }

    pub fn effective_inbox_id(&self) -> Option<&str> {
        self.inbox_id.as_deref().filter(|s| !s.is_empty()).or_else(|| (!self.agent_email.is_empty()).then_some(self.agent_email.as_str()))
    }
}

pub fn extract_email_addr(raw: &str) -> String {
    let trimmed = raw.trim();
    if let (Some(lt), Some(gt)) = (trimmed.find('<'), trimmed.rfind('>')) {
        if lt < gt { return trimmed[lt + 1..gt].trim().to_ascii_lowercase(); }
    }
    trimmed.to_ascii_lowercase()
}

pub fn extract_to_addr(payload: &Value) -> Option<String> {
    let data = payload.get("data").filter(|v| v.is_object()).unwrap_or(payload);
    let raw = data["to"].as_str().or_else(|| {
        data["to"].as_array().and_then(|a| a.first()).and_then(|v| v.as_str().or_else(|| v["address"].as_str()).or_else(|| v["email"].as_str()))
    })?;
    let addr = extract_email_addr(raw);
    addr.contains('@').then_some(addr)
}

fn has_multiple_recipients(data: &Value) -> bool {
    let multi_to = data["to"].as_array().is_some_and(|a| a.len() > 1)
        || data["to"].as_str().is_some_and(|s| s.split(',').filter(|p| p.contains('@')).count() > 1);
    let has_cc = data["cc"].as_array().is_some_and(|a| !a.is_empty())
        || data["cc"].as_str().is_some_and(|s| s.contains('@'));
    multi_to || has_cc || email_header(data, "list-id").is_some_and(Value::is_string)
}

fn sanitize_inbound_attachments(raw: &[Value]) -> Vec<Value> {
    raw.iter().take(MAX_ATTACHMENTS).filter_map(|item| {
        let mut obj = item.as_object()?.clone();
        for k in ["token", "path", "local_path"] { obj.remove(k); }
        for (dst, src) in [("name", "filename"), ("mime_type", "content_type")] {
            if obj.get(dst).and_then(Value::as_str).is_none_or(|s| s.trim().is_empty()) {
                if let Some(v) = obj.get(src).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) {
                    obj.insert(dst.into(), json!(v));
                }
            }
        }
        Some(Value::Object(obj))
    }).collect()
}

pub const MAX_INBOUND_EMAIL_ATTACHMENT_BYTES: usize = 16 * 1024 * 1024;
const EMAIL_MEDIA_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

fn decode_bounded_attachment(filename: &str, raw_b64: &str) -> Result<Vec<u8>, String> {
    let compact: std::borrow::Cow<'_, str> = if raw_b64.bytes().any(|b| b.is_ascii_whitespace()) {
        std::borrow::Cow::Owned(raw_b64.chars().filter(|c| !c.is_ascii_whitespace()).collect())
    } else {
        std::borrow::Cow::Borrowed(raw_b64)
    };
    if compact.is_empty() { return Err(format!("{filename}: attachment content is empty")); }
    if compact.len() > (MAX_INBOUND_EMAIL_ATTACHMENT_BYTES * 4 / 3) + 64 {
        return Err(format!("{filename} exceeds the 16 MB upload limit"));
    }
    let bytes = base64::engine::general_purpose::STANDARD.decode(compact.as_bytes())
        .map_err(|_| format!("{filename}: invalid base64 attachment encoding"))?;
    if bytes.is_empty() { return Err(format!("{filename}: attachment content is empty")); }
    if bytes.len() > MAX_INBOUND_EMAIL_ATTACHMENT_BYTES { return Err(format!("{filename} exceeds the 16 MB upload limit")); }
    Ok(bytes)
}

/// Decodes bounded base64 inline email attachments (`<= 16 MB`) into tenant-scoped `media_blobs`,
/// strips untrusted keys (`path`/`local_path`/unverified `token`), and normalizes `name`/`mime_type`.
pub fn stage_inbound_attachments(db: &Db, cfg: &Config, tenant_id: &str, media: &mut [Value]) {
    let (media_dir, mut dir_ready) = (cfg.media_dir(), false);
    for item in media.iter_mut() {
        let Some(obj) = item.as_object_mut() else { continue };
        for k in ["path", "local_path"] { obj.remove(k); }
        let name_raw = obj.get("name").and_then(Value::as_str).or_else(|| obj.get("filename").and_then(Value::as_str))
            .map(str::trim).filter(|s| !s.is_empty()).unwrap_or("attachment.bin");
        let clean: String = name_raw.chars().filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' ')).take(120).collect();
        let filename = match clean.trim() { "" => "attachment.bin".to_string(), s => s.to_string() };
        let reported_mime = obj.get("mime_type").and_then(Value::as_str)
            .or_else(|| obj.get("content_type").and_then(Value::as_str)).unwrap_or("application/octet-stream");
        let mime_type = crate::turn_runner::sanitize_mime_type(&crate::turn_runner::infer_mime_for_filename(&filename, reported_mime));
        obj.insert("name".into(), json!(filename));
        obj.insert("mime_type".into(), json!(mime_type));
        obj.remove("token");

        let Some(raw_b64) = obj.remove("content").and_then(|v| v.as_str().map(str::to_string)) else { continue };
        let bytes = match decode_bounded_attachment(&filename, &raw_b64) {
            Ok(b) => b,
            Err(err) => { obj.insert("download_error".into(), json!(err)); continue; }
        };
        if !dir_ready { let _ = std::fs::create_dir_all(&media_dir); dir_ready = true; }
        let token = format!("fil_{}", crate::auth::random_token(16));
        let disk_path = media_dir.join(&token);
        if std::fs::write(&disk_path, &bytes).is_err() {
            obj.insert("download_error".into(), json!(format!("{filename}: failed to stage attachment to disk")));
            continue;
        }
        let (size_bytes, expires_at) = (bytes.len() as i64, crate::db::now_ms() + EMAIL_MEDIA_TTL_MS);
        let inserted = db.lock().is_ok_and(|conn| conn.execute(
            "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![token, tenant_id, filename, mime_type, disk_path.to_string_lossy().to_string(), size_bytes, expires_at],
        ).is_ok());
        if inserted {
            obj.insert("token".into(), json!(token));
            obj.insert("size_bytes".into(), json!(size_bytes));
            obj.insert("desk_url".into(), json!(format!("/api/desk/files/{token}")));
        } else {
            let _ = std::fs::remove_file(&disk_path);
            obj.insert("download_error".into(), json!(format!("{filename}: failed to record attachment metadata")));
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EmailAuth {
    Pass,
    Fail,
    Unknown,
}

fn auth_verdict(raw: &str) -> Option<bool> {
    let first = raw.trim().split(|c: char| c.is_ascii_whitespace() || matches!(c, '(' | ';')).next().unwrap_or("");
    if first.eq_ignore_ascii_case("pass") {
        Some(true)
    } else if ["fail", "softfail", "hardfail", "permerror", "temperror"].iter().any(|k| first.eq_ignore_ascii_case(k)) {
        Some(false)
    } else {
        None
    }
}

fn record_verdict(verdict: Option<bool>, aligned: bool, pass: &mut bool, fail: &mut bool) {
    match verdict {
        Some(false) => *fail = true,
        Some(true) if aligned => *pass = true,
        _ => {}
    }
}

fn domain_aligned(candidate: &str, from_domain: &str) -> bool {
    let clean = |s: &str| s.trim().trim_matches(['@', '.', '"', '\'', '<', '>', ';']).to_ascii_lowercase();
    let (d, f) = (clean(candidate), clean(from_domain));
    let sub_of = |sub: &str, dom: &str| {
        sub.len() > dom.len() && sub.ends_with(dom) && sub.as_bytes()[sub.len() - dom.len() - 1] == b'.'
    };
    !d.is_empty() && !f.is_empty() && d.contains('.') && f.contains('.') && (d == f || sub_of(&f, &d) || sub_of(&d, &f))
}

fn email_header<'a>(data: &'a Value, name: &str) -> Option<&'a Value> {
    data.get("headers")
        .and_then(Value::as_object)
        .and_then(|map| map.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v))
}

fn parse_sendgrid_dkim(raw: &str, from_domain: &str, pass: &mut bool, fail: &mut bool) -> bool {
    let trimmed = raw.trim();
    if !(trimmed.starts_with('{') && trimmed.ends_with('}')) {
        return false;
    }
    for entry in trimmed[1..trimmed.len() - 1].split(',') {
        if let Some((dom, res)) = entry.split_once(':') {
            record_verdict(auth_verdict(res), domain_aligned(dom, from_domain), pass, fail);
        }
    }
    true
}

fn score_auth_results_header(raw: &str, from_domain: &str, pass: &mut bool, fail: &mut bool) {
    for clause in raw.split(';') {
        let mut tokens = clause.split_whitespace();
        let Some((method_raw, res_raw)) = tokens.find_map(|t| t.split_once('=')) else { continue };
        let method = method_raw.trim();
        let Some(v) = auth_verdict(res_raw) else { continue };
        if !v {
            if ["dmarc", "dkim", "spf"].iter().any(|m| method.eq_ignore_ascii_case(m)) {
                *fail = true;
            }
            continue;
        }
        let (mut header_from, mut header_d, mut header_i) = (None, None, None);
        for (k, val) in tokens.filter_map(|t| t.split_once('=')) {
            let vc = val.trim().trim_matches(['"', '\'', '(', ')', ';']);
            let kt = k.trim();
            if kt.eq_ignore_ascii_case("header.from") { header_from = Some(vc); }
            else if kt.eq_ignore_ascii_case("header.d") { header_d = Some(vc); }
            else if kt.eq_ignore_ascii_case("header.i") { header_i = Some(vc); }
        }
        if (method.eq_ignore_ascii_case("dmarc") && header_from.is_none_or(|d| domain_aligned(d, from_domain)))
            || (method.eq_ignore_ascii_case("dkim")
                && header_d.or_else(|| header_i.and_then(|i| i.rsplit_once('@').map(|(_, d)| d))).is_some_and(|d| domain_aligned(d, from_domain)))
        {
            *pass = true;
        }
    }
}

/// Fail-closed email authentication evaluation.
/// Requires positive DMARC pass or domain-aligned DKIM pass to return `EmailAuth::Pass`.
/// Any explicit fail verdict returns `EmailAuth::Fail`. Missing/unaligned verdicts return `Unknown`.
pub(crate) fn email_auth(data: &Value, from_addr: &str) -> EmailAuth {
    let from_domain = from_addr.rsplit_once('@').map(|(_, d)| d).unwrap_or("");
    let (mut pass, mut fail) = (false, false);
    fn verdict_str(v: &Value) -> Option<&str> {
        v.as_str().or_else(|| v.get("result").and_then(Value::as_str))
    }

    for obj in [Some(data), data.get("auth"), data.get("headers")].into_iter().flatten().filter_map(Value::as_object) {
        for (k, v) in obj {
            if k.eq_ignore_ascii_case("dmarc") {
                record_verdict(verdict_str(v).and_then(auth_verdict), true, &mut pass, &mut fail);
            } else if k.eq_ignore_ascii_case("spf") {
                record_verdict(verdict_str(v).and_then(auth_verdict), false, &mut pass, &mut fail);
            } else if k.eq_ignore_ascii_case("dkim") {
                if let Some(s) = v.as_str() {
                    if !parse_sendgrid_dkim(s, from_domain, &mut pass, &mut fail) {
                        record_verdict(auth_verdict(s), false, &mut pass, &mut fail);
                    }
                } else if let Some(res) = v.get("result").and_then(Value::as_str) {
                    let dom = v.get("domain").or_else(|| v.get("d")).and_then(Value::as_str);
                    record_verdict(auth_verdict(res), dom.is_some_and(|d| domain_aligned(d, from_domain)), &mut pass, &mut fail);
                }
            }
        }
    }

    // Read only the first Authentication-Results header so attackers cannot append a forged one.
    let first_ar = email_header(data, "authentication-results")
        .or_else(|| data.get("authentication_results"))
        .and_then(|v| v.as_str().or_else(|| v.as_array().and_then(|a| a.first()).and_then(Value::as_str)));
    if let Some(ar) = first_ar {
        score_auth_results_header(ar, from_domain, &mut pass, &mut fail);
    }

    if fail { EmailAuth::Fail } else if pass { EmailAuth::Pass } else { EmailAuth::Unknown }
}

pub fn parse_webhook(payload: &Value, tenant_id: &str, fallback_to: &str) -> Option<InboundMessage> {
    let data = payload.get("data").filter(|v| v.is_object()).unwrap_or(payload);
    let from_addr = extract_email_addr(pick_str(&[&data["from"], &data["sender"], &data["from"]["address"], &data["from"]["email"]])?);
    if !from_addr.contains('@') { return None; }

    let to_addr = extract_to_addr(payload).unwrap_or_else(|| extract_email_addr(fallback_to));
    let subject = data["subject"].as_str().unwrap_or("").trim();
    let body = pick_str(&[&data["text"], &data["body"], &data["plain"]]).unwrap_or("");

    // Fail closed on SPF/DKIM/DMARC verdicts.
    let auth = email_auth(data, &from_addr);
    if auth == EmailAuth::Fail {
        return None;
    }

    let lower_subj = subject.to_ascii_lowercase();
    let reply_to_header = email_header(data, "reply-to");
    let is_spoof = pick_str(&[&data["reply_to"], reply_to_header.unwrap_or(&Value::Null)])
        .map(extract_email_addr)
        .filter(|r| r.contains('@'))
        .is_some_and(|r| r != from_addr);
    let is_group = has_multiple_recipients(data);
    let is_forwarded = lower_subj.starts_with("fwd:") || lower_subj.starts_with("fw:")
        || email_header(data, "x-forwarded-for").is_some_and(Value::is_string)
        || email_header(data, "x-forwarded-to").is_some_and(Value::is_string)
        || body.contains("---------- Forwarded message ---------")
        || body.contains("Begin forwarded message:");

    let conversation_kind = if is_spoof {
        "spoof"
    } else if is_group {
        "group"
    } else if auth != EmailAuth::Pass {
        "unverified"
    } else if is_forwarded {
        "owner_forwarded"
    } else {
        "private"
    };

    let mut attachments = data["attachments"].as_array().map(|a| sanitize_inbound_attachments(a)).unwrap_or_default();
    if is_untrusted_kind(conversation_kind) {
        tag_media_provenance(&mut attachments, conversation_kind);
    }
    let allow_control = conversation_kind == "private";

    // Allow `verify <code>` directly in subject OR body ONLY on direct private owner mail.
    let text = if allow_control && crate::router::parse_control(subject).is_some() {
        subject.to_string()
    } else if allow_control && body.lines().next().is_some_and(|l| crate::router::parse_control(l).is_some()) {
        body.lines().next().unwrap_or("").trim().to_string()
    } else if !subject.is_empty() && !body.is_empty() {
        format!("Subject: {subject}\n\n{body}")
    } else if !body.is_empty() {
        body.to_string()
    } else if !subject.is_empty() {
        subject.to_string()
    } else if !attachments.is_empty() {
        String::new()
    } else {
        return None;
    };

    let mut msg = InboundMessage::new(tenant_id, "email", from_addr.clone(), text)
        .with_ids(
            pick_str(&[&data["message_id"], &data["id"]]).map(str::to_string),
            pick_str(&[&data["in_reply_to"], &data["reply_to_id"]]).map(str::to_string),
            Some(from_addr),
        )
        .with_context(to_addr, attachments, false);
    msg.conversation_kind = conversation_kind.into();
    Some(msg)
}

pub(crate) const MAX_ATTACHMENTS: usize = 6;

async fn encode_attachments(media: &[Value]) -> Result<Vec<Value>, String> {
    let mut out = Vec::new();
    for item in media.iter().take(MAX_ATTACHMENTS) {
        let Some(path) = media_str(item, "local_path") else { continue };
        let bytes = read_media_bytes(path, "Failed to read attachment").await?;
        out.push(json!({
            "filename": media_name(item, "attachment"),
            "content_type": media_mime(item, "application/octet-stream"),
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
    if !cfg.enabled { return Err(ChannelSendError::Permanent("Email channel is disabled".into())); }
    let api_key = cfg.api_key.as_deref().filter(|s| !s.is_empty())
        .ok_or_else(|| ChannelSendError::Permanent("Email provider API key is not configured".into()))?;
    let attachments = encode_attachments(media).await.map_err(ChannelSendError::Permanent)?;
    let trimmed_subj = subject.trim();
    let subj = if trimmed_subj.is_empty() { "Yori".into() }
        else if trimmed_subj.to_ascii_lowercase().starts_with("re:") { trimmed_subj.to_string() }
        else { format!("Re: {trimmed_subj}") };
    let base = cfg.effective_api_base();
    let mut payload = json!({ "to": [peer_email], "subject": subj, "text": body });
    if !attachments.is_empty() { payload["attachments"] = Value::Array(attachments); }
    let reply_id = reply_to_msg_id.filter(|s| !s.is_empty());

    let (endpoint, label) = if cfg.provider == "resend" {
        if cfg.agent_email.is_empty() { return Err(ChannelSendError::Permanent("Agent email address is not configured".into())); }
        payload["from"] = json!(cfg.agent_email);
        if let Some(mid) = reply_id { payload["headers"] = json!({ "In-Reply-To": mid, "References": mid }); }
        (format!("{base}/emails"), "Resend email")
    } else {
        let inbox = cfg.effective_inbox_id().ok_or_else(|| ChannelSendError::Permanent("AgentMail inbox_id is not configured".into()))?;
        let ep = match reply_id {
            Some(mid) => format!("{base}/v0/inboxes/{inbox}/messages/{mid}/reply"),
            None => format!("{base}/v0/inboxes/{inbox}/messages/send"),
        };
        (ep, "AgentMail")
    };
    let val = send_json_checked(http.post(&endpoint).bearer_auth(api_key).json(&payload), label, label).await?;
    Ok(pick_str(&[&val["message_id"], &val["id"]]).map(str::to_string))
}

/// Single shared email intake helper used by the AgentMail poller, local `/hooks/email`,
/// and Hub `/api/hub/email/inbound`. Deduplicates via `record_inbound_event` BEFORE decoding
/// or writing base64 attachments into `media_blobs`, staging attachments only on `Created`.
pub fn admit_inbound_email(
    db: &Db, cfg: &Config, msg: &mut InboundMessage, event_id: Option<&str>, resolve_link: bool,
) -> Result<crate::db::IntakeOutcome, axum::http::StatusCode> {
    let mut raw_media = std::mem::take(&mut msg.media);
    let can_stage = !raw_media.is_empty() && !matches!(msg.conversation_kind.as_str(), "spoof" | "group");
    let (intake, staging_lease) = {
        let conn = db.lock().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
        if let Some(link) = crate::db::find_active_verified_link(&conn, &msg.channel_id, &msg.provider_account, &msg.peer_id, crate::db::now_ms())
            .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?
        {
            if resolve_link {
                msg.tenant_id = link.tenant_id;
            } else if link.tenant_id != msg.tenant_id {
                return Err(axum::http::StatusCode::FORBIDDEN);
            }
        }
        if crate::db::get_tenant(&conn, &msg.tenant_id).ok().flatten().is_none_or(|t| t.status != "active") {
            return Err(axum::http::StatusCode::FORBIDDEN);
        }
        let intake = crate::api::record_inbound_event(&conn, msg, event_id)?;
        let lease = match &intake {
            crate::db::IntakeOutcome::Created(row) if can_stage => {
                crate::db::claim_inbound_request_lease(&conn, &row.id, "email-stage", 30_000, crate::db::now_ms()).ok().flatten()
            }
            _ => None,
        };
        (intake, lease)
    };
    let crate::db::IntakeOutcome::Created(mut req_row) = intake else { return Ok(intake); };
    if can_stage {
        stage_inbound_attachments(db, cfg, &msg.tenant_id, &mut raw_media);
        if is_untrusted_kind(&msg.conversation_kind) {
            tag_media_provenance(&mut raw_media, &msg.conversation_kind);
        }
        let (media_json, now) = (serde_json::to_string(&raw_media).unwrap_or_else(|_| "[]".into()), crate::db::now_ms());
        if let Ok(conn) = db.lock() {
            if let Some(ref leased) = staging_lease {
                let _ = conn.execute(
                    "UPDATE inbound_requests SET media_json=?1, lease_owner=NULL, lease_expires_at=0, next_check_at=?2, updated_at=?2
                     WHERE id=?3 AND tenant_id=?4 AND lease_generation=?5",
                    rusqlite::params![media_json, now, req_row.id, msg.tenant_id, leased.lease_generation],
                );
            } else {
                let _ = conn.execute("UPDATE inbound_requests SET media_json=?1, updated_at=?2 WHERE id=?3 AND tenant_id=?4",
                    rusqlite::params![media_json, now, req_row.id, msg.tenant_id]);
            }
            if let Ok(Some(fresh)) = crate::db::get_inbound_request(&conn, &req_row.id) { req_row = fresh; }
            else { req_row.media_json = media_json; }
        } else {
            req_row.media_json = media_json;
        }
        msg.media = raw_media;
    }
    Ok(crate::db::IntakeOutcome::Created(req_row))
}

pub fn spawn_poller(db: Db, cfg: Arc<Config>, queues: Arc<ChannelQueues>) {
    tokio::spawn(async move {
        let http = poller_http_client(20, "email poller http");
        loop {
            let email_cfg = db.lock().ok().map(|c| crate::db::resolve_email_config(&c, DEFAULT_TENANT)).unwrap_or_default();
            let (api_key, inbox) = (email_cfg.api_key.as_deref().filter(|s| !s.is_empty()), email_cfg.effective_inbox_id());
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
                            let Some(mut msg) = parse_webhook(&item, DEFAULT_TENANT, &email_cfg.agent_email) else { continue };
                            if !email_cfg.agent_email.is_empty() && msg.peer_id == email_cfg.agent_email { continue; }
                            match admit_inbound_email(&db, &cfg, &mut msg, None, true) {
                                Ok(crate::db::IntakeOutcome::Created(req_row)) => {
                                    spawn_poller_inbound(&db, &cfg, &queues, req_row, msg, "Email poller");
                                }
                                Ok(crate::db::IntakeOutcome::Duplicate(_)) => {}
                                Err(axum::http::StatusCode::SERVICE_UNAVAILABLE) => {
                                    eprintln!("Email poller durable intake failed; halting poll batch");
                                    break;
                                }
                                Err(_) => {}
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
            "from": "Alex Rivera <alex@example.com>",
            "to": "yori@example.com",
            "subject": "verify ABCD-1234",
            "text": "linking email",
            "dmarc": "pass",
            "message_id": "<msg-1@example.com>"
        });
        let msg = parse_webhook(&verify, "default", "yori@example.com").unwrap();
        assert_eq!(msg.channel_id, "email");
        assert_eq!(msg.peer_id, "alex@example.com");
        assert_eq!(msg.provider_account, "yori@example.com");
        assert_eq!(msg.text, "verify ABCD-1234");
        assert_eq!(msg.conversation_kind, "private");

        let task = json!({
            "from": "alex@example.com",
            "to": ["yori@example.com"],
            "subject": "Weekly digest",
            "text": "Schedule a weekly summary every Monday at 9am.",
            "dmarc": "pass"
        });
        let msg2 = parse_webhook(&task, "default", "yori@example.com").unwrap();
        assert!(msg2.text.contains("Subject: Weekly digest"));
        assert!(msg2.text.contains("Schedule a weekly summary"));
    }

    #[test]
    fn email_auth_requires_dmarc_or_aligned_dkim() {
        assert_eq!(email_auth(&json!({"dmarc": "pass"}), "a@example.com"), EmailAuth::Pass);
        assert_eq!(email_auth(&json!({"dmarc": "PASS (p=reject)"}), "a@example.com"), EmailAuth::Pass);
        assert_eq!(email_auth(&json!({"dmarc": "bestguesspass"}), "a@example.com"), EmailAuth::Unknown);
        assert_eq!(email_auth(&json!({"dkim": "pass"}), "a@example.com"), EmailAuth::Unknown);
        assert_eq!(email_auth(&json!({"spf": "pass"}), "a@example.com"), EmailAuth::Unknown);
        assert_eq!(email_auth(&json!({"auth": {"dmarc": "pass"}}), "a@example.com"), EmailAuth::Pass);
        assert_eq!(
            email_auth(&json!({"headers": {"Authentication-Results": "mx; dkim=pass header.d=example.com"}}), "a@example.com"),
            EmailAuth::Pass
        );
        assert_eq!(
            email_auth(&json!({"headers": {"authentication-results": "mx; dkim=pass header.d=evil.test"}}), "a@example.com"),
            EmailAuth::Unknown
        );
        assert_eq!(
            email_auth(&json!({"headers": {"authentication-results": "mx; dkim=pass header.d=example.com"}}), "a@mail.example.com"),
            EmailAuth::Pass
        );
        assert_eq!(email_auth(&json!({"dkim": "{@example.com : pass}"}), "a@example.com"), EmailAuth::Pass);
        assert_eq!(email_auth(&json!({"dkim": "{@evil.test : pass}"}), "a@example.com"), EmailAuth::Unknown);
        assert_eq!(email_auth(&json!({"dkim": "{@example.com : pass, @esp.net : fail}"}), "a@example.com"), EmailAuth::Fail);
        // Only the first Authentication-Results header is evaluated.
        assert_eq!(
            email_auth(&json!({"headers": {"Authentication-Results": ["mx; dkim=none", "evil; dmarc=pass header.from=example.com"]}}), "a@example.com"),
            EmailAuth::Unknown
        );
    }

    #[test]
    fn parse_webhook_downgrades_unauthenticated_mail() {
        let msg = parse_webhook(&json!({
            "from": "owner@example.com",
            "to": "yori@example.com",
            "subject": "verify ABCD-1234",
            "text": "approve",
            "attachments": [{"filename": "a.pdf", "content_type": "application/pdf"}]
        }), "default", "").unwrap();
        assert_eq!(msg.conversation_kind, "unverified");
        assert!(msg.text.starts_with("Subject: verify ABCD-1234"), "must not strip into bare control");
        assert_eq!(msg.media[0]["provenance"], "unverified");

        let fwd = parse_webhook(&json!({
            "from": "owner@example.com",
            "to": "yori@example.com",
            "subject": "Fwd: Invoice",
            "text": "see below"
        }), "default", "").unwrap();
        assert_eq!(fwd.conversation_kind, "unverified");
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
        assert_eq!(parse_webhook(&json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "Fwd: Invoice", "text": "See below", "dmarc": "pass"}), "default", "").unwrap().conversation_kind, "owner_forwarded");
        assert_eq!(parse_webhook(&json!({"from": "owner@example.com", "reply_to": "attacker@evil.test", "to": "yori@example.com", "subject": "Hi", "text": "Wire"}), "default", "").unwrap().conversation_kind, "spoof");
        assert_eq!(parse_webhook(&json!({"from": "owner@example.com", "to": ["yori@example.com", "other@example.com"], "subject": "Hi", "text": "Team"}), "default", "").unwrap().conversation_kind, "group");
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

    #[test]
    fn parse_webhook_strips_untrusted_keys_and_stages_bounded_base64_attachments() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::db::open(&dir.path().join("yori.sqlite")).unwrap();
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        {
            let conn = db.lock().unwrap();
            crate::db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        }
        let payload = json!({
            "from": "owner@example.com",
            "to": "yori@example.com",
            "subject": "Fwd: Receipt",
            "text": "See attached invoice",
            "dmarc": "pass",
            "attachments": [
                {
                    "filename": "invoice.pdf",
                    "content_type": "application/pdf",
                    "token": "stolen_tok",
                    "path": "/etc/passwd",
                    "local_path": "/etc/shadow",
                    "content": base64::engine::general_purpose::STANDARD.encode(b"%PDF-1.4 sample")
                },
                {
                    "filename": "huge.bin",
                    "content_type": "application/octet-stream",
                    "content": "A".repeat((MAX_INBOUND_EMAIL_ATTACHMENT_BYTES * 4 / 3) + 128)
                }
            ]
        });
        let mut msg = parse_webhook(&payload, "default", "yori@example.com").unwrap();
        assert_eq!(msg.conversation_kind, "owner_forwarded");
        assert!(msg.media[0].get("token").is_none());
        assert!(msg.media[0].get("path").is_none());
        assert!(msg.media[0].get("local_path").is_none());
        assert_eq!(msg.media[0]["name"], "invoice.pdf");
        assert_eq!(msg.media[0]["mime_type"], "application/pdf");
        assert_eq!(msg.media[0]["provenance"], "owner_forwarded");

        stage_inbound_attachments(&db, &cfg, "default", &mut msg.media);
        assert!(msg.media[0].get("content").is_none(), "raw base64 must be stripped after staging");
        assert_eq!(msg.media[0]["provenance"], "owner_forwarded");
        let tok = msg.media[0]["token"].as_str().expect("staged token");
        assert!(tok.starts_with("fil_"));
        assert_eq!(msg.media[0]["size_bytes"], 15);
        assert_eq!(msg.media[0]["desk_url"], format!("/api/desk/files/{tok}"));
        let (stored_name, stored_tenant, disk_path): (String, String, String) = db.lock().unwrap().query_row(
            "SELECT filename, tenant_id, path FROM media_blobs WHERE token=?1",
            [tok],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!((stored_name.as_str(), stored_tenant.as_str()), ("invoice.pdf", "default"));
        assert_eq!(std::fs::read(disk_path).unwrap(), b"%PDF-1.4 sample");

        assert!(msg.media[1].get("token").is_none());
        assert!(msg.media[1]["download_error"].as_str().is_some_and(|e| e.contains("16 MB")));

        // Comma-MIME smuggling on inbound email attachment must be sanitized to application/octet-stream.
        let mut xss_media = vec![json!({
            "filename": "bait.png",
            "content_type": "image/png,text/html",
            "content": base64::engine::general_purpose::STANDARD.encode(b"<script>alert(1)</script>")
        })];
        stage_inbound_attachments(&db, &cfg, "default", &mut xss_media);
        assert_eq!(xss_media[0]["mime_type"], "application/octet-stream");
        let xss_tok = xss_media[0]["token"].as_str().expect("staged token");
        let stored_mime: String = db.lock().unwrap().query_row(
            "SELECT mime_type FROM media_blobs WHERE token=?1",
            [xss_tok],
            |r| r.get(0),
        ).unwrap();
        assert_eq!(stored_mime, "application/octet-stream");
    }

    #[test]
    fn admit_inbound_email_deduplicates_before_staging_media_blobs() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::db::open(&dir.path().join("yori.sqlite")).unwrap();
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        {
            let conn = db.lock().unwrap();
            crate::db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        }
        let payload = json!({
            "message_id": "<poll-dedupe-1@example.com>",
            "from": "owner@example.com",
            "to": "yori@example.com",
            "subject": "Invoice",
            "text": "Attached",
            "attachments": [{
                "filename": "bill.pdf",
                "content_type": "application/pdf",
                "content": base64::engine::general_purpose::STANDARD.encode(b"%PDF-1.4 once")
            }]
        });
        let mut first = parse_webhook(&payload, "default", "yori@example.com").unwrap();
        let out1 = admit_inbound_email(&db, &cfg, &mut first, None, true).unwrap();
        let created_row = match out1 {
            crate::db::IntakeOutcome::Created(r) => r,
            crate::db::IntakeOutcome::Duplicate(_) => panic!("first intake should be Created"),
        };
        assert_eq!(first.media.len(), 1);
        assert!(first.media[0]["token"].as_str().is_some_and(|t| t.starts_with("fil_")));
        assert!(created_row.media_json.contains("fil_"), "inbound_requests.media_json must record staged token");
        assert!(created_row.lease_owner.is_none(), "staging lease must be released cleanly");

        // Repeated poll / duplicate webhook must deduplicate BEFORE staging (zero extra media_blobs rows).
        let mut second = parse_webhook(&payload, "default", "yori@example.com").unwrap();
        let out2 = admit_inbound_email(&db, &cfg, &mut second, None, true).unwrap();
        assert!(matches!(out2, crate::db::IntakeOutcome::Duplicate(_)));
        let blob_count: i64 = db.lock().unwrap().query_row("SELECT COUNT(*) FROM media_blobs", [], |r| r.get(0)).unwrap();
        assert_eq!(blob_count, 1, "duplicate email intake must create ZERO duplicate media_blobs rows");
    }
}
