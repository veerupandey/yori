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
        // Normalize inline `data`/`base64` attachment representations into canonical `content`.
        if obj.get("content").and_then(Value::as_str).is_none_or(|s| s.trim().is_empty()) {
            for alt in ["data", "base64"] {
                if let Some(v) = obj.remove(alt).and_then(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)) {
                    obj.insert("content".into(), json!(v));
                    break;
                }
            }
        } else {
            obj.remove("data");
            obj.remove("base64");
        }
        Some(Value::Object(obj))
    }).collect()
}

pub const MAX_INBOUND_EMAIL_ATTACHMENT_BYTES: usize = crate::config::policy::MAX_FILE_BYTES;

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
/// recording `download_error` for malformed/oversized input while returning `Err((staged_tokens, msg))`
/// on transient filesystem or DB failures so callers can retry without losing attachments.
pub fn stage_inbound_attachments(
    db: &Db, cfg: &Config, tenant_id: &str, media: &mut [Value],
) -> Result<Vec<String>, (Vec<String>, String)> {
    let (media_dir, mut dir_ready) = (cfg.media_dir(), false);
    let mut staged_tokens = Vec::new();
    for item in media.iter_mut() {
        let Some(obj) = item.as_object_mut() else { continue };
        for k in ["path", "local_path", "token"] { obj.remove(k); }
        let (filename, mime_type) = crate::channels::normalize_inbound_media_meta(obj, "attachment.bin");
        let Some(raw_b64) = obj.remove("content").and_then(|v| v.as_str().map(str::to_string)) else { continue };
        let bytes = match decode_bounded_attachment(&filename, &raw_b64) {
            Ok(b) => b,
            Err(err) => { obj.insert("download_error".into(), json!(err)); continue; }
        };
        match crate::channels::persist_inbound_media_bytes(db, &media_dir, &mut dir_ready, tenant_id, obj, (&filename, &mime_type), &bytes) {
            Ok(tok) => staged_tokens.push(tok),
            Err(err) => return Err((staged_tokens, err)),
        }
    }
    Ok(staged_tokens)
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
        if (method.eq_ignore_ascii_case("dmarc") && header_from.is_some_and(|d| domain_aligned(d, from_domain)))
            || (method.eq_ignore_ascii_case("dkim")
                && header_d.or_else(|| header_i.and_then(|i| i.rsplit_once('@').map(|(_, d)| d))).is_some_and(|d| domain_aligned(d, from_domain)))
        {
            *pass = true;
        }
    }
}

/// Fail-closed email authentication evaluation.
/// Requires positive DMARC pass or domain-aligned DKIM pass from provider-structured verdicts
/// (`dmarc`, `dkim`, `auth`, or provider `authentication_results`) to return `EmailAuth::Pass`.
/// Raw MIME `headers.authentication-results` can ONLY trigger fail-closed `Fail` (never `Pass`).
pub(crate) fn email_auth(data: &Value, from_addr: &str) -> EmailAuth {
    let from_domain = from_addr.rsplit_once('@').map(|(_, d)| d).unwrap_or("");
    let (mut pass, mut fail) = (false, false);
    fn verdict_str(v: &Value) -> Option<&str> {
        v.as_str().or_else(|| v.get("result").and_then(Value::as_str))
    }

    // Never trust sender-writable raw `headers` keys like `{"DMARC": "pass"}`; only trust provider top-level/auth verdicts.
    for obj in [Some(data), data.get("auth")].into_iter().flatten().filter_map(Value::as_object) {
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

    // Provider-structured `authentication_results` may be an object (AgentMail schema) or a header string/array.
    if let Some(ar_val) = data.get("authentication_results") {
        if let Some(obj) = ar_val.as_object() {
            if let Some(dmarc_v) = obj.get("dmarc").and_then(verdict_str) {
                let aligned = obj.get("dmarc_domain").and_then(Value::as_str).is_none_or(|d| domain_aligned(d, from_domain));
                record_verdict(auth_verdict(dmarc_v), aligned, &mut pass, &mut fail);
            }
            if let Some(dkim_v) = obj.get("dkim").and_then(verdict_str) {
                let aligned = obj.get("dkim_domain").and_then(Value::as_str).is_some_and(|d| domain_aligned(d, from_domain));
                record_verdict(auth_verdict(dkim_v), aligned, &mut pass, &mut fail);
            }
            if let Some(spf_v) = obj.get("spf").and_then(verdict_str) {
                record_verdict(auth_verdict(spf_v), false, &mut pass, &mut fail);
            }
        } else if let Some(ar) = ar_val.as_str().or_else(|| ar_val.as_array().and_then(|a| a.first()).and_then(Value::as_str)) {
            score_auth_results_header(ar, from_domain, &mut pass, &mut fail);
        }
    }
    // Raw MIME `headers.authentication-results` is fail-closed only: explicit fail rejects, never grants Pass.
    if let Some(raw_ar) = email_header(data, "authentication-results")
        .and_then(|v| v.as_str().or_else(|| v.as_array().and_then(|a| a.first()).and_then(Value::as_str)))
    {
        let mut ignored_pass = false;
        score_auth_results_header(raw_ar, from_domain, &mut ignored_pass, &mut fail);
    }

    if fail { EmailAuth::Fail } else if pass { EmailAuth::Pass } else { EmailAuth::Unknown }
}

/// Safely converts HTML email bodies to readable plain text so HTML-only messages never lose
/// their body or fall back to executing their subject line as a control command.
fn strip_html_to_text(html: &str) -> String {
    let mut cleaned = String::with_capacity(html.len());
    let lower = html.to_ascii_lowercase();
    let bytes = html.as_bytes();
    let (mut i, len) = (0usize, bytes.len());
    while i < len {
        if bytes[i] == b'<' {
            let rest_lo = &lower[i..];
            if let Some(tag) = ["<script", "<style"].iter().find(|t| rest_lo.starts_with(*t)) {
                let end_tag = if *tag == "<script" { "</script>" } else { "</style>" };
                if let Some(pos) = rest_lo.find(end_tag) {
                    i += pos + end_tag.len();
                    continue;
                }
                break;
            }
            if ["<br", "</p", "</div", "</li", "</tr", "</h1", "</h2", "</h3", "</h4", "</h5", "</h6"]
                .iter()
                .any(|t| rest_lo.starts_with(t))
            {
                cleaned.push('\n');
            }
            if let Some(gt) = html[i..].find('>') {
                i += gt + 1;
                continue;
            }
            break;
        }
        let ch = html[i..].chars().next().unwrap();
        cleaned.push(ch);
        i += ch.len_utf8();
    }
    let decoded = cleaned
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'");
    let mut lines = Vec::new();
    let mut prev_blank = false;
    for raw_line in decoded.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            if !prev_blank && !lines.is_empty() {
                lines.push("");
                prev_blank = true;
            }
        } else {
            lines.push(trimmed);
            prev_blank = false;
        }
    }
    lines.join("\n").trim().to_string()
}

/// Returns true when HTML contains non-text / embedded / linked / CSS visual content (images,
/// tables, links, forms, embeds, CSS `background-image`/`url(`, inline CID references, or unclosed
/// malformed tags) that cannot be safely ignored as an empty layout wrapper.
fn html_has_non_text_content(html: &str) -> bool {
    let lower = html.to_ascii_lowercase();
    if lower.contains("cid:")
        || lower.contains("background-image")
        || lower.contains("url(")
        || lower.contains("data:image/")
        || lower.contains("background=")
    {
        return true;
    }
    let bytes = lower.as_bytes();
    let (mut i, len) = (0usize, bytes.len());
    while i < len {
        if bytes[i] == b'<' {
            let Some(rel_gt) = lower[i..].find('>') else {
                return true; // Fail closed on malformed/truncated HTML.
            };
            let tag_inner = lower[i + 1..i + rel_gt].trim();
            i += rel_gt + 1;
            if tag_inner.is_empty()
                || tag_inner.starts_with('/')
                || tag_inner.starts_with('!')
                || tag_inner.starts_with('?')
            {
                continue;
            }
            let name_end = tag_inner
                .find(|c: char| !c.is_ascii_alphanumeric())
                .unwrap_or(tag_inner.len());
            let tag_name = &tag_inner[..name_end];
            if matches!(
                tag_name,
                "img" | "svg" | "iframe" | "object" | "embed" | "video" | "audio" | "source"
                    | "picture" | "canvas" | "table" | "form" | "input" | "button" | "textarea"
                    | "select" | "math" | "applet" | "frame" | "frameset" | "area" | "map"
            ) {
                return true;
            }
            if tag_name == "a" && tag_inner[name_end..].contains("href") {
                return true;
            }
            continue;
        }
        i += 1;
    }
    false
}

pub(crate) struct EmailEnvelope {
    pub from_addr: String,
    pub to_addr: String,
    pub subject: String,
    pub html_raw: String,
    pub html_stripped: String,
    pub has_unreadable_html: bool,
    pub consumable_body: String,
    pub has_explicit_plain_field: bool,
    pub reply_to_id: Option<String>,
    pub provider_msg_id: Option<String>,
    pub delivery_event_id: Option<String>,
    pub ts_ms: Option<i64>,
    pub attachments: Vec<Value>,
}

/// Single shared email-envelope extractor fed into hydration, canonical fingerprinting,
/// webhook parsing, and failure recording so each stage parses an envelope once.
pub(crate) fn parse_email_envelope(payload: &Value, fallback_to: &str) -> EmailEnvelope {
    let data = payload.get("data").filter(|v| v.is_object()).unwrap_or(payload);
    let from_addr = pick_str(&[&data["from"], &data["sender"], &data["from"]["address"], &data["from"]["email"]])
        .map(extract_email_addr)
        .unwrap_or_default();
    let to_addr = extract_to_addr(payload).unwrap_or_else(|| extract_email_addr(fallback_to));
    let subject = data["subject"].as_str().unwrap_or("").trim().to_string();
    let has_explicit_plain_field = ["text", "body", "plain"].iter().any(|k| data.get(*k).is_some_and(Value::is_string));
    let plain_body = pick_str(&[&data["text"], &data["body"], &data["plain"]]).unwrap_or("").to_string();
    let html_raw = data["html"].as_str().unwrap_or("").trim().to_string();
    let html_stripped = if !html_raw.is_empty() { strip_html_to_text(&html_raw) } else { String::new() };
    let has_unreadable_html = !html_raw.is_empty() && html_stripped.trim().is_empty() && html_has_non_text_content(&html_raw);
    let consumable_body = if !plain_body.is_empty() {
        plain_body
    } else {
        html_stripped.clone()
    };
    let reply_to_id = pick_str(&[&data["in_reply_to"], &data["reply_to_id"]]).map(str::to_string);
    let provider_msg_id = pick_str(&[&data["message_id"], &data["id"], &payload["message_id"]])
        .or_else(|| email_header(data, "message-id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
        .map(str::to_string);
    let delivery_event_id = pick_str(&[
        &payload["event_id"], &payload["delivery_id"], &payload["webhook_id"], &payload["id"],
        &data["event_id"], &data["email_id"],
    ])
    .or_else(|| email_header(data, "x-resend-id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
    .or_else(|| email_header(data, "x-agentmail-message-id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
    .map(str::to_string);
    let ts_ms = email_item_timestamp_ms(data).or_else(|| email_item_timestamp_ms(payload));
    let attachments = data["attachments"].as_array().map(|a| sanitize_inbound_attachments(a)).unwrap_or_default();
    EmailEnvelope {
        from_addr, to_addr, subject, html_raw, html_stripped, has_unreadable_html, consumable_body,
        has_explicit_plain_field, reply_to_id, provider_msg_id, delivery_event_id, ts_ms, attachments,
    }
}

#[cfg(test)]
pub fn parse_webhook(payload: &Value, tenant_id: &str, fallback_to: &str) -> Option<InboundMessage> {
    let env = parse_email_envelope(payload, fallback_to);
    parse_webhook_from_envelope(payload, &env, tenant_id)
}

pub(crate) fn parse_webhook_from_envelope(payload: &Value, env: &EmailEnvelope, tenant_id: &str) -> Option<InboundMessage> {
    let data = payload.get("data").filter(|v| v.is_object()).unwrap_or(payload);
    if !env.from_addr.contains('@') { return None; }
    let from_addr = env.from_addr.clone();
    let to_addr = env.to_addr.clone();
    let subject = env.subject.as_str();
    let body = env.consumable_body.as_str();
    let has_html_content = !env.html_raw.is_empty() && (!env.html_stripped.trim().is_empty() || env.has_unreadable_html);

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

    let mut attachments = env.attachments.clone();
    if is_untrusted_kind(conversation_kind) {
        tag_media_provenance(&mut attachments, conversation_kind);
    }
    let allow_control = conversation_kind == "private";

    // Allow `verify <code>` in subject on pure plain-text or bodyless private mail (NEVER when substantive/unreadable HTML
    // or attachments exist); allow subject-only controls when body is empty and HTML is absent or an empty wrapper.
    let is_verify_cmd = |s: &str| matches!(crate::router::parse_control(s), Some(crate::router::ControlCommand::VerifyLink(_)));
    let first_line = body.lines().next().unwrap_or("").trim();
    let rest_is_quote_or_sig = {
        let tail_lines: Vec<&str> = body.lines().skip(1).map(str::trim).collect();
        let mut ok = true;
        for (idx, l) in tail_lines.iter().enumerate() {
            if l.is_empty() || l.starts_with('>') {
                continue;
            }
            let lower = l.to_ascii_lowercase();
            let wrapped_on_wrote = l.starts_with("On ")
                && (l.ends_with("wrote:")
                    || tail_lines.get(idx + 1).is_some_and(|n| n.ends_with("wrote:"))
                    || (tail_lines.get(idx + 1).is_some_and(|n| !n.is_empty())
                        && tail_lines.get(idx + 2).is_some_and(|n| n.ends_with("wrote:"))));
            let is_divider = (l.starts_with("---") && lower.contains("original message"))
                || (l.len() >= 10 && l.bytes().all(|b| b == b'_'));
            if *l == "--"
                || l.starts_with("-- ")
                || l.starts_with("Sent from ")
                || l.starts_with("From:")
                || wrapped_on_wrote
                || is_divider
            {
                break;
            }
            ok = false;
            break;
        }
        ok
    };
    let reply_or_empty_subj = subject.is_empty() || subject.to_ascii_lowercase().starts_with("re:");
    let allow_subject_control = allow_control && body.trim().is_empty() && !env.has_unreadable_html && attachments.is_empty();
    let allow_plain_verify_subject = allow_control && !has_html_content && attachments.is_empty() && is_verify_cmd(subject);
    let text = if allow_plain_verify_subject
        || (allow_subject_control && crate::router::parse_control(subject).is_some())
    {
        subject.to_string()
    } else if allow_control && (is_verify_cmd(first_line) || (reply_or_empty_subj && rest_is_quote_or_sig && crate::router::parse_control(first_line).is_some())) {
        first_line.to_string()
    } else if !subject.is_empty() && !body.is_empty() {
        format!("Subject: {subject}\n\n{body}")
    } else if !body.is_empty() {
        body.to_string()
    } else if !attachments.is_empty() {
        if !subject.is_empty() { format!("Subject: {subject}") } else { String::new() }
    } else if !subject.is_empty() && !env.has_unreadable_html {
        subject.to_string()
    } else {
        return None;
    };

    let mut msg = InboundMessage::new(tenant_id, "email", from_addr.clone(), text)
        .with_ids(env.provider_msg_id.clone(), env.reply_to_id.clone(), Some(from_addr))
        .with_context(to_addr, attachments, false);
    if let Some(ts) = env.ts_ms {
        // Clamp future email Date headers so forged dates never poison `threads.last_owner_at`.
        msg.received_at = ts.min(crate::db::now_ms());
    }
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
    if !cfg.enabled { return Err(ChannelSendError::permanent_local("Email channel is disabled")); }
    let api_key = cfg.api_key.as_deref().filter(|s| !s.is_empty())
        .ok_or_else(|| ChannelSendError::permanent_local("Email provider API key is not configured"))?;
    let attachments = encode_attachments(media).await.map_err(ChannelSendError::permanent_local)?;
    let trimmed_subj = subject.trim();
    let subj = if trimmed_subj.is_empty() { "Yori".into() }
        else if trimmed_subj.to_ascii_lowercase().starts_with("re:") { trimmed_subj.to_string() }
        else { format!("Re: {trimmed_subj}") };
    let base = cfg.effective_api_base();
    let mut payload = json!({ "to": [peer_email], "subject": subj, "text": body });
    if !attachments.is_empty() { payload["attachments"] = Value::Array(attachments); }
    let reply_id = reply_to_msg_id.filter(|s| !s.is_empty());

    let (endpoint, label) = if cfg.provider == "resend" {
        if cfg.agent_email.is_empty() { return Err(ChannelSendError::permanent_local("Agent email address is not configured")); }
        payload["from"] = json!(cfg.agent_email);
        if let Some(mid) = reply_id { payload["headers"] = json!({ "In-Reply-To": mid, "References": mid }); }
        (format!("{base}/emails"), "Resend email")
    } else {
        let inbox = cfg.effective_inbox_id().ok_or_else(|| ChannelSendError::permanent_local("AgentMail inbox_id is not configured"))?;
        let ep = match reply_id {
            Some(mid) => agentmail_url(base, &["v0", "inboxes", inbox, "messages", mid, "reply"])
                .map_err(ChannelSendError::permanent_local)?.to_string(),
            None => agentmail_url(base, &["v0", "inboxes", inbox, "messages", "send"])
                .map_err(ChannelSendError::permanent_local)?.to_string(),
        };
        (ep, "AgentMail")
    };
    let val = send_json_checked(http.post(&endpoint).bearer_auth(api_key).json(&payload), label, label).await?;
    if val["ok"].as_bool() == Some(false) || !val["error"].is_null() {
        return Err(ChannelSendError::uncertain(format!("{label} returned an error in 2xx response")));
    }
    let Some(mid) = pick_str(&[&val["message_id"], &val["id"]]).map(str::to_string) else {
        return Err(ChannelSendError::uncertain(format!("{label} succeeded without a message_id receipt")));
    };
    Ok(Some(mid))
}

fn sorted_attachment_fps(media: &[Value]) -> Vec<String> {
    let mut att_fps: Vec<String> = media.iter().map(|m| {
        let aid = pick_str(&[&m["attachment_id"], &m["id"]]).unwrap_or("");
        let name = pick_str(&[&m["name"], &m["filename"]]).unwrap_or("");
        let mime = pick_str(&[&m["mime_type"], &m["content_type"]]).unwrap_or("");
        let size = m["size"].as_u64().or_else(|| m["size_bytes"].as_u64()).unwrap_or(0);
        let content_hash = pick_str(&[&m["content"], &m["data"], &m["base64"]])
            .map(|c| crate::auth::sha256_hex(c)[..16].to_string())
            .unwrap_or_default();
        format!("{aid}|{name}|{mime}|{size}|{content_hash}")
    }).collect();
    att_fps.sort();
    att_fps
}

/// Canonical fallback fingerprint for timestamped ID-less emails shared across webhook and poller intake.
fn canonical_email_fallback_id(
    acct: &str, peer: &str, ts_ms: i64, reply_to: Option<&str>, subject: &str, body: &str, media: &[Value],
) -> String {
    let fp = json!({
        "acct": acct.trim().to_ascii_lowercase(),
        "peer": peer.trim().to_ascii_lowercase(),
        "ts": ts_ms,
        "reply": reply_to.unwrap_or(""),
        "subj": subject,
        "body": body,
        "atts": sorted_attachment_fps(media),
    }).to_string();
    format!("email-fp:{}", &crate::auth::sha256_hex(&fp)[..32])
}

/// Pure content fingerprint for completely undated, ID-less emails (NO wall-clock minute bucket).
fn canonical_email_undated_fp(
    acct: &str, peer: &str, reply_to: Option<&str>, subject: &str, body: &str, media: &[Value],
) -> String {
    let fp = json!({
        "acct": acct.trim().to_ascii_lowercase(),
        "peer": peer.trim().to_ascii_lowercase(),
        "reply": reply_to.unwrap_or(""),
        "subj": subject,
        "body": body,
        "atts": sorted_attachment_fps(media),
    }).to_string();
    format!("email-undated:{}", &crate::auth::sha256_hex(&fp)[..32])
}

/// Structured email event identity distinguishing deterministic provider/timestamped IDs from
/// undated ID-less content fingerprints requiring bounded sliding-window correlation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EmailEventIdentity {
    Stable(String),
    UndatedFp(String),
}

impl EmailEventIdentity {
    pub(crate) fn as_str(&self) -> &str {
        match self { Self::Stable(s) | Self::UndatedFp(s) => s }
    }
}

/// Derives canonical email identity directly from an already-parsed envelope (single parse per stage).
/// Prefers provider message ID -> dated envelope fingerprint (shared across webhook & poller)
/// -> provider delivery/webhook event ID (for undated webhooks) -> undated content fingerprint.
pub(crate) fn canonical_email_identity(
    env: &EmailEnvelope, acct_override: Option<&str>, http_delivery_id: Option<&str>,
) -> EmailEventIdentity {
    if let Some(ref id) = env.provider_msg_id {
        return EmailEventIdentity::Stable(id.clone());
    }
    let acct = acct_override.filter(|s| !s.trim().is_empty()).unwrap_or(&env.to_addr);
    if let Some(ts) = env.ts_ms {
        return EmailEventIdentity::Stable(canonical_email_fallback_id(
            acct, &env.from_addr, ts, env.reply_to_id.as_deref(),
            &env.subject, &env.consumable_body, &env.attachments,
        ));
    }
    if let Some(did) = http_delivery_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or(env.delivery_event_id.as_deref())
    {
        return EmailEventIdentity::Stable(format!("email-ev:{did}"));
    }
    EmailEventIdentity::UndatedFp(canonical_email_undated_fp(
        acct, &env.from_addr, env.reply_to_id.as_deref(),
        &env.subject, &env.consumable_body, &env.attachments,
    ))
}

/// Legacy `poll-hash:` identity (exact raw `from` string + `preview` fallback) for upgrade dedup.
fn legacy_email_poll_hash_v1(inbox_id: &str, item: &Value, ts_ms: Option<i64>) -> String {
    let from = pick_str(&[&item["from"], &item["sender"], &item["from"]["address"], &item["from"]["email"]]).unwrap_or("");
    let subj = pick_str(&[&item["subject"]]).unwrap_or("");
    let text = pick_str(&[&item["text"], &item["body"], &item["plain"], &item["preview"]]).unwrap_or("");
    let att_cnt = item["attachments"].as_array().map_or(0, Vec::len);
    let raw = format!("{inbox_id}|{from}|{}|{subj}|{text}|{att_cnt}", ts_ms.unwrap_or(0));
    format!("poll-hash:{}", &crate::auth::sha256_hex(&raw)[..32])
}

/// Legacy `email-fp:` identity (exact combined text, NO timestamp) for bounded overlap dedup.
fn legacy_email_fp_v2(acct: &str, peer: &str, reply_to: Option<&str>, text: &str, media: &[Value]) -> String {
    let fp = json!({
        "acct": acct.trim().to_ascii_lowercase(),
        "peer": peer.trim().to_ascii_lowercase(),
        "reply": reply_to.unwrap_or(""),
        "text": text,
        "atts": sorted_attachment_fps(media),
    }).to_string();
    format!("email-fp:{}", &crate::auth::sha256_hex(&fp)[..32])
}

fn has_valid_inline_attachment(att: &Value) -> bool {
    pick_str(&[&att["content"], &att["data"], &att["base64"]])
        .is_some_and(|s| decode_bounded_attachment("attachment", s).is_ok())
}

fn has_fetchable_attachment_descriptor(att: &Value) -> bool {
    pick_str(&[&att["attachment_id"], &att["id"]]).is_some()
}

/// True when an inbound email payload is an incomplete metadata-only provider summary
/// carrying a message ID without explicit plain body, HTML, or usable attachment content.
pub(crate) fn is_incomplete_email_summary(env: &EmailEnvelope) -> bool {
    let has_usable_att = env.attachments.iter().any(has_valid_inline_attachment);
    (env.provider_msg_id.is_some() || env.delivery_event_id.is_some())
        && !env.has_explicit_plain_field
        && env.html_raw.is_empty()
        && !has_usable_att
}

const OVERLAP_MS: i64 = 5 * 60 * 1000;

/// True only when the background AgentMail poller is actively initialized AND covers `env.ts_ms`.
pub(crate) fn can_poller_hydrate_email(db: &Db, tenant_id: &str, cfg: &EmailConfig, env: &EmailEnvelope) -> bool {
    let Some(inbox_id) = cfg.effective_inbox_id() else { return false };
    let polled_addr = cfg.agent_email.trim();
    let to_addr = env.to_addr.trim();
    let inbox_matches = to_addr.is_empty()
        || (!polled_addr.is_empty() && to_addr.eq_ignore_ascii_case(polled_addr))
        || (polled_addr.is_empty() && inbox_id.contains('@') && to_addr.eq_ignore_ascii_case(inbox_id));
    let basic_ok = tenant_id == DEFAULT_TENANT
        && cfg.enabled
        && cfg.poll
        && cfg.provider != "resend"
        && inbox_matches
        && cfg.api_key.as_deref().is_some_and(|s| !s.trim().is_empty());
    if !basic_ok { return false; }
    use rusqlite::OptionalExtension;
    let Ok(conn) = db.lock() else { return false };
    let Ok(Some(cur)) = crate::db::get_channel_cursor(&conn, DEFAULT_TENANT, "email", inbox_id) else { return false };
    let Ok(Some(act)) = conn.query_row(
        "SELECT val_int FROM kv_state WHERE tenant_id=?1 AND ns='email_activation' AND k=?2",
        rusqlite::params![DEFAULT_TENANT, inbox_id], |r| r.get::<_, i64>(0),
    ).optional() else { return false };
    let scan_cutoff = cur.saturating_sub(OVERLAP_MS).max(act);
    env.ts_ms.is_none_or(|ts| ts >= scan_cutoff)
}

/// Legacy poller `email_poll_identity` calculation (raw `Subject: {s}\n\n{plain}` before control parsing).
fn legacy_email_fp_v2_from_raw(item: &Value, env: &EmailEnvelope) -> String {
    let data = item.get("data").filter(|v| v.is_object()).unwrap_or(item);
    let subj = env.subject.as_str();
    let body = pick_str(&[&data["text"], &data["body"], &data["plain"]]).unwrap_or("");
    let text = if !subj.is_empty() && !body.is_empty() {
        format!("Subject: {subj}\n\n{body}")
    } else if !body.is_empty() {
        body.to_string()
    } else {
        subj.to_string()
    };
    legacy_email_fp_v2(&env.to_addr, &env.from_addr, env.reply_to_id.as_deref(), &text, &env.attachments)
}

const UNDATED_RETRY_WINDOW_MS: i64 = 10 * 60 * 1000;

/// Transaction-scoped bounded sliding-window durable event ID resolver for undated ID-less mail.
/// Runs inside the SAME write transaction as intake, strictly scoped to `tenant_id`.
fn resolve_undated_retry_event_id_tx(
    tx: &rusqlite::Connection, tenant_id: &str, provider_account: &str, peer_id: &str, undated_fp: &str, now: i64,
) -> Result<String, axum::http::StatusCode> {
    use rusqlite::OptionalExtension;
    let like_pat = format!("{undated_fp}:%");
    let existing: Option<String> = tx.query_row(
        "SELECT provider_event_id FROM inbound_requests
         WHERE tenant_id=?1 AND channel_id='email' AND provider_account=?2 AND peer_id=?3
           AND (provider_event_id=?4 OR provider_event_id LIKE ?5)
           AND created_at >= ?6
         ORDER BY created_at DESC LIMIT 1",
        rusqlite::params![tenant_id, provider_account, peer_id, undated_fp, like_pat, now.saturating_sub(UNDATED_RETRY_WINDOW_MS)],
        |r| r.get(0),
    ).optional().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(existing.unwrap_or_else(|| format!("{undated_fp}:{now}")))
}

/// Records an explicit non-executing disposition when an undated, ID-less email carries ANY state-changing
/// or target-sensitive control command without reliable replay identity.
fn reject_ambiguous_undated_control(
    db: &Db, cfg: &Config, msg: &InboundMessage, undated_fp: &str, resolve_link: bool, now: i64,
) -> Result<crate::db::IntakeOutcome, axum::http::StatusCode> {
    let notice = "That email had no Message-ID, delivery ID, or date header, so I did not execute the control command — please resend or decide in Owner Desk.";
    let conn = db.lock().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
    let tx = conn.unchecked_transaction().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
    let mut owned = msg.clone();
    let link = match crate::db::find_active_verified_link(&tx, "email", &msg.provider_account, &msg.peer_id, now)
        .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?
    {
        Some(l) if resolve_link => { owned.tenant_id = l.tenant_id.clone(); Some(l) }
        Some(l) if l.tenant_id == msg.tenant_id => Some(l),
        Some(_) => return Err(axum::http::StatusCode::FORBIDDEN),
        None => None,
    };
    let tenant = match crate::db::get_tenant(&tx, &owned.tenant_id) {
        Ok(Some(t)) if t.status == "active" => t,
        Ok(_) => return Err(axum::http::StatusCode::FORBIDDEN),
        Err(_) => return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE),
    };
    let event_id = resolve_undated_retry_event_id_tx(&tx, &owned.tenant_id, &owned.provider_account, &owned.peer_id, undated_fp, now)?;
    let outcome = crate::db::record_inbound_intake(&tx, &crate::db::InboundIntake::from_message(&owned, Some(&event_id), None))
        .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
    let row = match outcome {
        crate::db::IntakeOutcome::Created(mut r) => {
            tx.execute(
                "UPDATE inbound_requests SET admission_state='rejected', result_status='ambiguous_undated_control',
                 result_summary=?1, error_detail='undated_idless_control', lease_owner=NULL, lease_expires_at=0, updated_at=?2
                 WHERE id=?3 AND tenant_id=?4",
                rusqlite::params![notice, now, r.id, r.tenant_id],
            ).map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
            r.admission_state = "rejected".into();
            r.result_status = Some("ambiguous_undated_control".into());
            r.result_summary = Some(notice.into());
            if let Some(ref l) = link {
                let meta = crate::outbound_gate::DeliveryMeta {
                    destination_link_id: Some(&l.id), provider_account: &owned.provider_account, ..Default::default()
                };
                let dedupe = format!("email-undated-ctrl:{}:{event_id}", r.tenant_id);
                let req = crate::outbound_gate::OutboundRequest {
                    tenant: &tenant, channel_id: "email", peer_id: &owned.peer_id, thread_id: None,
                    category: crate::outbound_gate::MessageCategory::Reply, dedupe_key: Some(&dedupe),
                    body: notice, media: &[], source_due_at: None, proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                };
                crate::outbound_gate::enqueue_gated_with_meta(&tx, &req, &meta, now)
                    .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
            }
            r
        }
        crate::db::IntakeOutcome::Duplicate(r) => r,
    };
    tx.commit().map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(crate::db::IntakeOutcome::Duplicate(row))
}

/// Single shared email intake helper used by the AgentMail poller, local `/hooks/email`,
/// and Hub `/api/hub/email/inbound`.
pub(crate) fn admit_inbound_email_with_identity(
    db: &Db, cfg: &Config, msg: &mut InboundMessage, identity: &EmailEventIdentity, resolve_link: bool,
) -> Result<crate::db::IntakeOutcome, axum::http::StatusCode> {
    if let EmailEventIdentity::UndatedFp(fp) = identity {
        let is_state_changing_ctrl = msg.conversation_kind == "private"
            && matches!(
                crate::router::parse_control(&msg.text),
                Some(
                    crate::router::ControlCommand::Approve(_)
                        | crate::router::ControlCommand::Deny(_)
                        | crate::router::ControlCommand::Stop
                        | crate::router::ControlCommand::Pause
                        | crate::router::ControlCommand::Resume
                        | crate::router::ControlCommand::CancelReminder(_)
                        | crate::router::ControlCommand::Undo
                        | crate::router::ControlCommand::Handoff
                )
            );
        if is_state_changing_ctrl {
            return reject_ambiguous_undated_control(db, cfg, msg, fp, resolve_link, crate::db::now_ms());
        }
    }
    let can_stage = !msg.media.is_empty() && !matches!(msg.conversation_kind.as_str(), "spoof" | "group");
    crate::channels::run_staged_inbound_with_event_id(
        db, msg, "email-stage", resolve_link, true,
        |tx, m, now| match identity {
            EmailEventIdentity::Stable(s) => Ok(Some(s.clone())),
            EmailEventIdentity::UndatedFp(fp) => {
                resolve_undated_retry_event_id_tx(tx, &m.tenant_id, &m.provider_account, &m.peer_id, fp, now).map(Some)
            }
        },
        |_verified, raw_media| {
            if !can_stage {
                raw_media.clear();
                return None;
            }
            Some(raw_media.iter().map(|m| {
                let mut o = serde_json::Map::new();
                for k in ["name", "filename", "mime_type", "content_type"] {
                    if let Some(v) = m.get(k) { o.insert(k.into(), v.clone()); }
                }
                Value::Object(o)
            }).collect())
        },
        |tid, media| stage_inbound_attachments(db, cfg, tid, media),
    )
}

/// Records an explicit durable non-executing failure disposition when an authenticated owner webhook
/// email cannot be parsed into usable content (e.g. image-only HTML with no text), strictly scoped
/// to the authenticated `(tenant_id, eff_acct)` and returning 503 on storage errors.
/// Callers decide whether to defer incomplete summaries to the poller before invoking this helper.
pub(crate) fn record_unusable_webhook_email(
    db: &Db, cfg: &Config, payload: &Value, env: &EmailEnvelope,
    tenant_id: &str, eff_acct: &str, http_delivery_id: Option<&str>,
) -> Result<(), axum::http::StatusCode> {
    let data = payload.get("data").filter(|v| v.is_object()).unwrap_or(payload);
    if !env.from_addr.contains('@') || email_auth(data, &env.from_addr) == EmailAuth::Fail {
        return Ok(());
    }
    let now = crate::db::now_ms();
    let ident = canonical_email_identity(env, Some(eff_acct), http_delivery_id);
    let pinned_tenant = (tenant_id != DEFAULT_TENANT).then_some(tenant_id);
    record_failed_email_hydration_env(
        db, cfg, ("webhook", &ident), env, pinned_tenant, Some(eff_acct),
        "unusable email content (no readable text)", now,
    ).map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)
}

fn email_item_timestamp_ms(item: &Value) -> Option<i64> {
    for k in ["timestamp", "created_at", "received_at", "date"] {
        if let Some(n) = item[k].as_i64() {
            return Some(if n < 10_000_000_000 { n.saturating_mul(1_000) } else { n });
        }
        if let Some(s) = item[k].as_str().map(str::trim).filter(|s| !s.is_empty()) {
            if let Ok(ts) = s.parse::<jiff::Timestamp>() { return Some(ts.as_millisecond()); }
            if let Ok(dt) = jiff::fmt::rfc2822::parse(s) { return Some(dt.timestamp().as_millisecond()); }
        }
    }
    None
}

fn agentmail_url(api_base: &str, segments: &[&str]) -> Result<reqwest::Url, String> {
    let mut url = reqwest::Url::parse(api_base).map_err(|e| format!("invalid AgentMail api_base: {e}"))?;
    {
        let mut segs = url.path_segments_mut().map_err(|_| "AgentMail api_base cannot be a base URL".to_string())?;
        segs.pop_if_empty();
        for s in segments { segs.push(s); }
    }
    Ok(url)
}


fn parse_backfill_val(raw: &str) -> Option<(String, u32)> {
    let t = raw.trim();
    if t.is_empty() { return None; }
    if t.starts_with('{') {
        if let Ok(v) = serde_json::from_str::<Value>(t) {
            let tok = v["token"].as_str().map(str::trim).filter(|s| !s.is_empty())?;
            let steps = v["steps"].as_u64().unwrap_or(0).min(u32::MAX as u64) as u32;
            return Some((tok.to_string(), steps));
        }
    }
    Some((t.to_string(), 0))
}

fn email_backfill_state(db: &Db, inbox_id: &str) -> Result<Option<(String, i64, u32)>, String> {
    let conn = db.lock().map_err(|_| "database lock poisoned".to_string())?;
    use rusqlite::OptionalExtension;
    let raw: Option<(String, i64)> = conn.query_row(
        "SELECT val_text, val_int FROM kv_state WHERE tenant_id=?1 AND ns='email_backfill' AND k=?2",
        rusqlite::params![DEFAULT_TENANT, inbox_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional().map_err(|e| e.to_string())?;
    Ok(raw.and_then(|(s, hw)| parse_backfill_val(&s).map(|(tok, steps)| (tok, hw, steps))))
}

fn save_email_backfill(db: &Db, inbox_id: &str, state: Option<(&str, i64, u32)>, advance_cursor: Option<i64>) -> Result<(), String> {
    let conn = db.lock().map_err(|_| "database lock poisoned".to_string())?;
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    match state {
        Some((tok, hw, steps)) => {
            let val = json!({ "token": tok, "steps": steps }).to_string();
            tx.execute(
                "INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, updated_at) VALUES (?1, 'email_backfill', ?2, ?3, ?4, ?5)
                 ON CONFLICT(tenant_id, ns, k) DO UPDATE SET val_text=excluded.val_text, val_int=excluded.val_int, updated_at=excluded.updated_at",
                rusqlite::params![DEFAULT_TENANT, inbox_id, val, hw, crate::db::now_ms()],
            ).map_err(|e| e.to_string())?;
        }
        None => {
            tx.execute(
                "DELETE FROM kv_state WHERE tenant_id=?1 AND ns='email_backfill' AND k=?2",
                rusqlite::params![DEFAULT_TENANT, inbox_id],
            ).map_err(|e| e.to_string())?;
        }
    }
    if let Some(cur) = advance_cursor {
        crate::db::set_channel_cursor(&tx, DEFAULT_TENANT, "email", inbox_id, cur).map_err(|e| e.to_string())?;
    }
    tx.commit().map_err(|e| e.to_string())
}

#[derive(Debug)]
enum HydrateEmailError { Transient(String), InboxOutage(String), Gone }

const MAX_EMAIL_JSON_BYTES: usize = 4 * 1024 * 1024;

async fn read_bounded_json(resp: reqwest::Response, max_bytes: usize) -> Result<Value, String> {
    let bytes = crate::channels::read_bounded_body(resp, max_bytes).await.map_err(|e| match e {
        crate::channels::BoundedReadError::TooLarge => "response exceeded size limit".to_string(),
        crate::channels::BoundedReadError::Transport(m) => m,
    })?;
    serde_json::from_slice(&bytes).map_err(|_| "malformed JSON response".to_string())
}

/// Atomically reads or initializes `(durable_cursor, activation_boundary)` for an inbox BEFORE any HTTP call.
/// Also backfills `email_activation = durable_cursor` for upgraded installs so overlap never replays pre-upgrade mail.
fn load_or_init_email_cursors(db: &Db, inbox_id: &str, pre_http_now: i64) -> Result<(i64, i64, bool), String> {
    use rusqlite::OptionalExtension;
    let conn = db.lock().map_err(|_| "database lock poisoned".to_string())?;
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    let insert_activation = |ts: i64| -> Result<(), String> {
        tx.execute(
            "INSERT OR IGNORE INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at)
             VALUES (?1, 'email_activation', ?2, '', ?3, 0, ?4)",
            rusqlite::params![DEFAULT_TENANT, inbox_id, ts, pre_http_now],
        ).map(|_| ()).map_err(|e| e.to_string())
    };
    let cur = crate::db::get_channel_cursor(&tx, DEFAULT_TENANT, "email", inbox_id).map_err(|e| e.to_string())?;
    let act: Option<i64> = tx.query_row(
        "SELECT val_int FROM kv_state WHERE tenant_id=?1 AND ns='email_activation' AND k=?2",
        rusqlite::params![DEFAULT_TENANT, inbox_id], |r| r.get(0),
    ).optional().map_err(|e| e.to_string())?;
    if let Some(c) = cur {
        let a = match act {
            Some(existing) => existing,
            None => { insert_activation(c)?; c }
        };
        tx.commit().map_err(|e| e.to_string())?;
        return Ok((c, a, false));
    }
    let init_ts = act.unwrap_or(pre_http_now);
    insert_activation(init_ts)?;
    crate::db::set_channel_cursor(&tx, DEFAULT_TENANT, "email", inbox_id, init_ts).map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok((init_ts, init_ts, true))
}

fn email_hydrate_fail_key(inbox_id: &str, poll_id: &str) -> String { format!("{inbox_id}:{poll_id}") }

fn get_email_hydrate_failures(db: &Db, inbox_id: &str, poll_id: &str) -> Result<u8, String> {
    use rusqlite::OptionalExtension;
    let conn = db.lock().map_err(|_| "database lock poisoned".to_string())?;
    let val = conn.query_row::<i64, _, _>(
        "SELECT val_int FROM kv_state WHERE tenant_id=?1 AND ns='email_hydrate_fail' AND k=?2",
        rusqlite::params![DEFAULT_TENANT, email_hydrate_fail_key(inbox_id, poll_id)], |r| r.get(0),
    ).optional().map_err(|e| e.to_string())?.unwrap_or(0);
    Ok(val.clamp(0, 255) as u8)
}

fn bump_email_hydrate_failure(db: &Db, inbox_id: &str, poll_id: &str, reason: &str, now: i64) -> Result<u8, String> {
    let conn = db.lock().map_err(|_| "database lock poisoned".to_string())?;
    let key = email_hydrate_fail_key(inbox_id, poll_id);
    conn.execute(
        "DELETE FROM kv_state WHERE tenant_id=?1 AND ns='email_hydrate_fail' AND expires_at>0 AND expires_at<=?2",
        rusqlite::params![DEFAULT_TENANT, now],
    ).map_err(|e| e.to_string())?;
    let val: i64 = conn.query_row(
        "INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at)
         VALUES (?1, 'email_hydrate_fail', ?2, ?3, 1, ?4, ?5)
         ON CONFLICT(tenant_id, ns, k) DO UPDATE SET val_int=kv_state.val_int+1, val_text=excluded.val_text, updated_at=excluded.updated_at
         RETURNING val_int",
        rusqlite::params![DEFAULT_TENANT, key, reason, now + 7 * 86_400_000, now], |r| r.get(0),
    ).map_err(|e| e.to_string())?;
    Ok(val.clamp(1, 255) as u8)
}

fn clear_email_hydrate_failure_on_conn(conn: &rusqlite::Connection, inbox_id: &str, poll_id: &str) {
    let _ = conn.execute(
        "DELETE FROM kv_state WHERE tenant_id=?1 AND ns='email_hydrate_fail' AND k=?2",
        rusqlite::params![DEFAULT_TENANT, email_hydrate_fail_key(inbox_id, poll_id)],
    );
}

fn clear_email_hydrate_failure(db: &Db, inbox_id: &str, poll_id: &str) {
    if let Ok(conn) = db.lock() { clear_email_hydrate_failure_on_conn(&conn, inbox_id, poll_id); }
}

/// Returns true if any candidate `event_id` (canonical OR legacy `poll-hash:`), OR any bounded-interval
/// legacy `email-fp:` migration candidate, already has a non-staging durable record scoped strictly to
/// `(tenant_id, provider_account, peer_id)`.
fn email_event_already_settled(
    db: &Db, tenant_id: &str, provider_account: &str, peer_id: &str, exact_ids: &[&str], legacy_fp_window: Option<(&[&str], i64, i64)>,
) -> bool {
    let Ok(conn) = db.lock() else { return false };
    let exact_hit = conn.prepare_cached(
        "SELECT EXISTS(
            SELECT 1 FROM inbound_requests
            WHERE tenant_id=?1 AND channel_id='email' AND provider_account=?2 AND peer_id=?3
              AND admission_state!='staging'
              AND (provider_event_id=?4 OR provider_message_id=?4)
         )",
    ).ok().is_some_and(|mut stmt| {
        exact_ids.iter().filter(|id| !id.trim().is_empty()).any(|eid| {
            stmt.query_row(rusqlite::params![tenant_id, provider_account, peer_id, eid], |r| r.get::<_, bool>(0)).unwrap_or(false)
        })
    });
    if exact_hit { return true; }
    if let Some((fp_ids, win_start, win_end)) = legacy_fp_window {
        return conn.prepare_cached(
            "SELECT EXISTS(
                SELECT 1 FROM inbound_requests
                WHERE tenant_id=?1 AND channel_id='email' AND provider_account=?2 AND peer_id=?3
                  AND admission_state!='staging'
                  AND provider_event_id=?4
                  AND created_at >= ?5 AND created_at <= ?6
             )",
        ).ok().is_some_and(|mut stmt| {
            fp_ids.iter().filter(|id| !id.trim().is_empty()).any(|eid| {
                stmt.query_row(rusqlite::params![tenant_id, provider_account, peer_id, eid, win_start, win_end], |r| r.get::<_, bool>(0)).unwrap_or(false)
            })
        });
    }
    false
}

fn resolve_poller_tenant(db: &Db, to_addr: &str, sender_addr: &str, now: i64) -> (String, bool) {
    if sender_addr.is_empty() {
        return (DEFAULT_TENANT.to_string(), false);
    }
    match db.lock().ok().and_then(|c| crate::db::find_active_verified_link(&c, "email", to_addr, sender_addr, now).ok().flatten()) {
        Some(link) => (link.tenant_id, true),
        None => (DEFAULT_TENANT.to_string(), false),
    }
}

/// Records an explicit terminal failure disposition from an already-parsed `EmailEnvelope`,
/// strictly respecting `pinned_tenant` (never crossing tenant boundaries on shared Hubs),
/// NEVER executing a subject-only summary, and reclaiming ONLY expired/abandoned staging duplicates.
#[allow(clippy::too_many_arguments)]
fn record_failed_email_hydration_env(
    db: &Db, cfg: &Config, (inbox_id, identity): (&str, &EmailEventIdentity),
    env: &EmailEnvelope, pinned_tenant: Option<&str>, acct_override: Option<&str>, reason: &str, now: i64,
) -> Result<(), String> {
    let sender_addr = env.from_addr.as_str();
    let to_addr = acct_override.filter(|s| !s.is_empty()).unwrap_or(env.to_addr.as_str());
    let notice = format!(
        "An incoming email could not be fetched from your mail provider ({reason}) — nothing was executed; please check your inbox directly."
    );
    let conn = db.lock().map_err(|_| "database lock poisoned".to_string())?;
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    let link = if sender_addr.is_empty() {
        None
    } else {
        crate::db::find_active_verified_link(&tx, "email", to_addr, sender_addr, now)
            .map_err(|e| e.to_string())?
            .filter(|l| pinned_tenant.is_none_or(|pt| l.tenant_id == pt))
    };
    let tenant_id = pinned_tenant
        .or_else(|| link.as_ref().map(|l| l.tenant_id.as_str()))
        .unwrap_or(DEFAULT_TENANT);
    let poll_id = match identity {
        EmailEventIdentity::Stable(s) => s.clone(),
        EmailEventIdentity::UndatedFp(fp) => resolve_undated_retry_event_id_tx(&tx, tenant_id, to_addr, sender_addr, fp, now)
            .map_err(|_| "undated correlation failed".to_string())?,
    };
    let synth = InboundMessage::new(tenant_id, "email", if sender_addr.is_empty() { "unknown" } else { sender_addr }, "")
        .with_ids(env.provider_msg_id.clone(), None, (!sender_addr.is_empty()).then(|| sender_addr.to_string()))
        .with_context(to_addr, vec![], false);
    let outcome = crate::db::record_inbound_intake(&tx, &crate::db::InboundIntake::from_message(&synth, Some(&poll_id), None))
        .map_err(|e| e.to_string())?;
    let target_row = match outcome {
        crate::db::IntakeOutcome::Created(row) => Some((row, false)),
        crate::db::IntakeOutcome::Duplicate(row) if row.admission_state == "staging" => Some((row, true)),
        crate::db::IntakeOutcome::Duplicate(_) => None,
    };
    if let Some((row, is_dup_staging)) = target_row {
        let changed = if is_dup_staging {
            // Only reclaim an abandoned/expired staging row; defer if a webhook holds an active lease.
            tx.execute(
                "UPDATE inbound_requests SET admission_state='finished', result_status='failed',
                 result_summary=?1, error_detail=?2, lease_owner=NULL, lease_expires_at=0,
                 lease_generation=lease_generation+1, updated_at=?3
                 WHERE id=?4 AND tenant_id=?5 AND admission_state='staging'
                   AND lease_generation=?6 AND (lease_owner IS NULL OR lease_expires_at<=?3)",
                rusqlite::params![notice, reason, now, row.id, row.tenant_id, row.lease_generation],
            ).map_err(|e| e.to_string())?
        } else {
            tx.execute(
                "UPDATE inbound_requests SET admission_state='finished', result_status='failed',
                 result_summary=?1, error_detail=?2, lease_owner=NULL, lease_expires_at=0, updated_at=?3
                 WHERE id=?4 AND tenant_id=?5",
                rusqlite::params![notice, reason, now, row.id, row.tenant_id],
            ).map_err(|e| e.to_string())?
        };
        if is_dup_staging && changed == 0 {
            return Err("active email staging lease in progress".into());
        }
        if changed > 0 {
            if let (Some(lnk), Some(tenant)) = (
                link.as_ref(),
                crate::db::get_tenant(&tx, &row.tenant_id).map_err(|e| e.to_string())?.filter(|t| t.status == "active"),
            ) {
                let meta = crate::outbound_gate::DeliveryMeta {
                    destination_link_id: Some(&lnk.id), provider_account: to_addr, ..Default::default()
                };
                let dedupe = format!("email-fetch-err:{}:{poll_id}", row.tenant_id);
                let req = crate::outbound_gate::OutboundRequest {
                    tenant: &tenant, channel_id: "email", peer_id: sender_addr, thread_id: None,
                    category: crate::outbound_gate::MessageCategory::Reply, dedupe_key: Some(&dedupe),
                    body: &notice, media: &[], source_due_at: None, proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                };
                crate::outbound_gate::enqueue_gated_with_meta(&tx, &req, &meta, now).map_err(|e| e.to_string())?;
            }
        }
    }
    clear_email_hydrate_failure_on_conn(&tx, inbox_id, identity.as_str());
    tx.commit().map_err(|e| e.to_string())
}

fn has_consumable_email_content_env(env: &EmailEnvelope, allow_explicit_empty_plain: bool, allow_unhydrated_att: bool) -> bool {
    let has_att = env.attachments.iter().any(|a| {
        has_valid_inline_attachment(a) || (allow_unhydrated_att && has_fetchable_attachment_descriptor(a))
    });
    if !env.consumable_body.trim().is_empty() || has_att {
        return true;
    }
    // Confirmed intentionally bodyless email: explicit empty text/plain or empty HTML wrapper (e.g. Gmail `<div dir="ltr"><br></div>`),
    // no unreadable non-text/CSS-image HTML hiding content, and non-empty subject.
    allow_explicit_empty_plain
        && (env.has_explicit_plain_field || !env.html_raw.is_empty())
        && !env.has_unreadable_html
        && !env.subject.is_empty()
}

/// Fetches the authoritative full AgentMail message (body + `authentication_results` + attachment index).
/// NEVER substitutes an incomplete list summary so neither message bodies nor DMARC/DKIM verdicts are lost.
async fn fetch_agentmail_full_message(
    http: &reqwest::Client, api_base: &str, api_key: &str, inbox_id: &str, summary: &Value,
) -> Result<Value, HydrateEmailError> {
    let sum_env = parse_email_envelope(summary, "");
    let has_auth = summary.get("authentication_results").is_some()
        || summary.get("dmarc").is_some()
        || summary.get("dkim").is_some()
        || summary.get("spf").is_some();
    let Some(id) = pick_str(&[&summary["message_id"], &summary["id"]]) else {
        // When no message_id exists, hydration is impossible: apply the SAME empty-wrapper completeness
        // rule as hydrated messages so authenticated subject-only mail with an empty HTML wrapper works.
        return if has_consumable_email_content_env(&sum_env, true, false) && has_auth {
            Ok(summary.clone())
        } else {
            Err(HydrateEmailError::Transient("missing message_id and complete body/auth".into()))
        };
    };
    let has_consumable = has_consumable_email_content_env(&sum_env, false, false);
    let needs_att = summary["attachments"].as_array().is_some_and(|a| {
        a.iter().any(|att| !has_valid_inline_attachment(att))
    });
    if has_consumable && has_auth && !needs_att {
        return Ok(summary.clone());
    }
    let url = agentmail_url(api_base, &["v0", "inboxes", inbox_id, "messages", id])
        .map_err(HydrateEmailError::Transient)?;
    let resp = http.get(url).bearer_auth(api_key).send().await
        .map_err(|e| HydrateEmailError::Transient(format!("transport error: {}", e.without_url())))?;
    let st = resp.status().as_u16();
    if matches!(st, 401 | 403 | 429) {
        return Err(HydrateEmailError::InboxOutage(format!("HTTP {st}")));
    }
    if matches!(st, 404 | 410) {
        return Err(HydrateEmailError::Gone);
    }
    if !(200..300).contains(&st) {
        return Err(HydrateEmailError::Transient(format!("HTTP {st}")));
    }
    let parsed = read_bounded_json(resp, MAX_EMAIL_JSON_BYTES).await.map_err(HydrateEmailError::Transient)?;
    let parsed_env = parse_email_envelope(&parsed, "");
    let valid_obj = parsed.is_object()
        && pick_str(&[&parsed["message_id"], &parsed["id"]]).is_some_and(|got| got == id)
        && !parsed_env.from_addr.is_empty()
        && has_consumable_email_content_env(&parsed_env, true, true);
    if !valid_obj {
        return Err(HydrateEmailError::Transient("incomplete full-message envelope".into()));
    }
    Ok(parsed)
}

enum AttMetaFetch {
    Ok(Value),
    Degrade(String),
}

async fn fetch_attachment_metadata(
    http: &reqwest::Client, api_base: &str, api_key: &str, inbox_id: &str, msg_id: &str, att_id: &str, exhausted: bool,
) -> Result<AttMetaFetch, HydrateEmailError> {
    let Ok(url) = agentmail_url(api_base, &["v0", "inboxes", inbox_id, "messages", msg_id, "attachments", att_id]) else {
        return Ok(AttMetaFetch::Degrade("Invalid attachment URL".into()));
    };
    let resp = match http.get(url).bearer_auth(api_key).send().await {
        Ok(r) => r,
        Err(_) if exhausted => return Ok(AttMetaFetch::Degrade("Attachment download timed out".into())),
        Err(e) => return Err(HydrateEmailError::Transient(format!("attachment metadata error: {}", e.without_url()))),
    };
    let st = resp.status().as_u16();
    // Rate limits (429) are inbox-wide outages; per-attachment 401/403 retry per-item and degrade on exhaustion
    // so one forbidden attachment never head-of-line blocks newer mail forever.
    if st == 429 {
        return Err(HydrateEmailError::InboxOutage("attachment metadata HTTP 429".into()));
    }
    if matches!(st, 400 | 404 | 410) {
        return Ok(AttMetaFetch::Degrade(format!("Attachment unavailable (HTTP {st})")));
    }
    if !(200..300).contains(&st) {
        if exhausted {
            return Ok(AttMetaFetch::Degrade(format!("Attachment failed (HTTP {st})")));
        }
        return Err(HydrateEmailError::Transient(format!("attachment metadata HTTP {st}")));
    }
    match read_bounded_json(resp, 256 * 1024).await {
        Ok(jv) => Ok(AttMetaFetch::Ok(jv)),
        Err(_) => Ok(AttMetaFetch::Degrade("Unsupported attachment metadata response".into())),
    }
}

/// Downloads attachment bytes from AgentMail's documented `download_url` metadata envelope AFTER
/// email auth & verified-link checks pass, capped at `MAX_ATTACHMENTS` and streamed with a strict memory cap.
/// Refreshes expired signed download URLs once on 401/403 and preserves `InboxOutage` on 429.
async fn hydrate_agentmail_attachments(
    http: &reqwest::Client, api_base: &str, api_key: &str, inbox_id: &str, msg_id: &str,
    full: &mut Value, exhausted: bool,
) -> Result<(), HydrateEmailError> {
    let Some(atts) = full.get_mut("attachments").and_then(Value::as_array_mut) else { return Ok(()); };
    let allow_loopback = crate::api::handoff::is_loopback_url(api_base);
    for att in atts.iter_mut().take(MAX_ATTACHMENTS) {
        if has_valid_inline_attachment(att) { continue; }
        let Some(att_id) = pick_str(&[&att["attachment_id"], &att["id"]]).map(str::to_string) else { continue };
        let Some(obj) = att.as_object_mut() else { continue };
        // Allow up to 2 attempts so an expired signed `download_url` (HTTP 401/403) refreshes metadata once in-place.
        for attempt in 0..2u8 {
            let jv = match fetch_attachment_metadata(http, api_base, api_key, inbox_id, msg_id, &att_id, exhausted).await? {
                AttMetaFetch::Ok(v) => v,
                AttMetaFetch::Degrade(msg) => { obj.insert("download_error".into(), json!(msg)); break; }
            };
            if jv["size"].as_u64().is_some_and(|sz| sz as usize > MAX_INBOUND_EMAIL_ATTACHMENT_BYTES) {
                obj.insert("download_error".into(), json!(format!("Attachment exceeds the {} MB upload limit", MAX_INBOUND_EMAIL_ATTACHMENT_BYTES / (1024 * 1024))));
                break;
            }
            if let Some(b64) = pick_str(&[&jv["content"], &jv["data"], &jv["base64"]]) {
                obj.insert("content".into(), json!(b64));
                break;
            }
            let Some(dl_url) = pick_str(&[&jv["download_url"]]) else {
                obj.insert("download_error".into(), json!("Unsupported attachment metadata response"));
                break;
            };
            let dl_resp = if allow_loopback && crate::api::handoff::is_loopback_url(dl_url) {
                http.get(dl_url).send().await.map_err(|e| HydrateEmailError::Transient(e.without_url().to_string()))
            } else {
                match crate::channels::web_push::validate_endpoint_typed(dl_url).await {
                    Ok((validated, addrs)) => match crate::channels::web_push::build_pinned_push_client(&validated, &addrs) {
                        Ok(client) => client.get(validated).send().await.map_err(|e| HydrateEmailError::Transient(e.without_url().to_string())),
                        Err(_) => { obj.insert("download_error".into(), json!("Blocked unsafe attachment download URL")); break; }
                    },
                    Err(crate::channels::web_push::EndpointValidationError::Retryable(m)) if !exhausted => {
                        return Err(HydrateEmailError::Transient(m));
                    }
                    Err(_) => { obj.insert("download_error".into(), json!("Blocked unsafe attachment download URL")); break; }
                }
            };
            let dl_resp = match dl_resp {
                Ok(r) if r.status().is_success() => r,
                Ok(r) if r.status().as_u16() == 429 => {
                    return Err(HydrateEmailError::InboxOutage("attachment download HTTP 429".into()));
                }
                Ok(r) if matches!(r.status().as_u16(), 401 | 403) => {
                    if attempt == 0 {
                        continue; // Refresh metadata once in case the signed download URL expired.
                    }
                    if exhausted {
                        obj.insert("download_error".into(), json!(format!("Attachment download unauthorized (HTTP {})", r.status().as_u16())));
                        break;
                    }
                    return Err(HydrateEmailError::Transient(format!("attachment download HTTP {}", r.status().as_u16())));
                }
                Ok(r) if matches!(r.status().as_u16(), 400 | 404 | 410) => {
                    obj.insert("download_error".into(), json!(format!("Attachment download rejected (HTTP {})", r.status().as_u16())));
                    break;
                }
                _ if exhausted => { obj.insert("download_error".into(), json!("Attachment download failed after retries")); break; }
                Err(e) => return Err(e),
                Ok(r) => return Err(HydrateEmailError::Transient(format!("attachment download HTTP {}", r.status().as_u16()))),
            };
            match crate::channels::read_bounded_body(dl_resp, MAX_INBOUND_EMAIL_ATTACHMENT_BYTES).await {
                Ok(bytes) => { obj.insert("content".into(), json!(base64::engine::general_purpose::STANDARD.encode(&bytes))); }
                Err(crate::channels::BoundedReadError::TooLarge) => {
                    obj.insert("download_error".into(), json!(format!("Attachment exceeds the {} MB upload limit", MAX_INBOUND_EMAIL_ATTACHMENT_BYTES / (1024 * 1024))));
                }
                Err(crate::channels::BoundedReadError::Transport(_)) if exhausted => {
                    obj.insert("download_error".into(), json!("Attachment stream failed after retries"));
                }
                Err(crate::channels::BoundedReadError::Transport(e)) => return Err(HydrateEmailError::Transient(e)),
            }
            break;
        }
    }
    Ok(())
}

async fn hydrate_agentmail_message(
    http: &reqwest::Client, api_base: &str, api_key: &str, inbox_id: &str, summary: &Value,
    allow_attachments: bool, exhausted: bool,
) -> Result<Value, HydrateEmailError> {
    let mut full = fetch_agentmail_full_message(http, api_base, api_key, inbox_id, summary).await?;
    let sender = pick_str(&[&full["from"], &full["sender"], &full["from"]["address"], &full["from"]["email"]])
        .map(extract_email_addr).unwrap_or_default();
    if allow_attachments && email_auth(&full, &sender) != EmailAuth::Fail {
        if let Some(id) = pick_str(&[&full["message_id"], &full["id"], &summary["message_id"], &summary["id"]]).map(str::to_string) {
            hydrate_agentmail_attachments(http, api_base, api_key, inbox_id, &id, &mut full, exhausted).await?;
        }
    }
    Ok(full)
}

/// Action returned by `handle_email_hydrate_err`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HydrateErrAction { Break, ContinueSettled, ContinueRetry }

/// Shared poller hydration error handler for both message fetch and attachment download stages.
#[allow(clippy::too_many_arguments)]
fn handle_email_hydrate_err(
    db: &Db, cfg: &Config, inbox_id: &str, poll_id: &str, ident: &EmailEventIdentity, env: &EmailEnvelope,
    seen_ids: &mut std::collections::VecDeque<String>, seen_key: String,
    err: HydrateEmailError, max_retries: u8, now: i64,
) -> HydrateErrAction {
    let mark = |seen: &mut std::collections::VecDeque<String>, id: String| {
        if !seen.iter().any(|s| s == &id) {
            if seen.len() >= 512 { seen.pop_front(); }
            seen.push_back(id);
        }
    };
    match err {
        HydrateEmailError::InboxOutage(reason) => {
            eprintln!("Email poller inbox-level outage ({reason}); pausing tick without burning item retries");
            HydrateErrAction::Break
        }
        HydrateEmailError::Gone => {
            if record_failed_email_hydration_env(db, cfg, (inbox_id, ident), env, None, None, "message unavailable (404/410)", now).is_ok() {
                clear_email_hydrate_failure(db, inbox_id, poll_id);
                mark(seen_ids, seen_key);
                HydrateErrAction::ContinueSettled
            } else {
                HydrateErrAction::ContinueRetry
            }
        }
        HydrateEmailError::Transient(reason) => {
            if let Ok(fails) = bump_email_hydrate_failure(db, inbox_id, poll_id, &reason, now) {
                if fails >= max_retries
                    && record_failed_email_hydration_env(db, cfg, (inbox_id, ident), env, None, None, &reason, now).is_ok()
                {
                    clear_email_hydrate_failure(db, inbox_id, poll_id);
                    mark(seen_ids, seen_key);
                    return HydrateErrAction::ContinueSettled;
                }
            }
            HydrateErrAction::ContinueRetry
        }
    }
}

pub fn spawn_poller(db: Db, cfg: Arc<Config>, queues: Arc<ChannelQueues>) {
    tokio::spawn(async move {
        const MAX_POLL_PAGES: usize = 10;
        const MAX_ITEM_RETRIES: u8 = 5;
        let http = poller_http_client(20, "email poller http");
        let mut seen_ids: std::collections::VecDeque<String> = std::collections::VecDeque::new();
        let mut backfill_seen_tokens: std::collections::VecDeque<String> = std::collections::VecDeque::new();
        let mut last_inbox_key: Option<(String, String)> = None;
        let mut pending_init_ts: Option<i64> = None;
        let mark_seen = |seen: &mut std::collections::VecDeque<String>, id: String| {
            if !seen.iter().any(|s| s == &id) {
                if seen.len() >= 512 { seen.pop_front(); }
                seen.push_back(id);
            }
        };
        let mark_bf_tok = |seen: &mut std::collections::VecDeque<String>, tok: &str| -> bool {
            if seen.iter().any(|s| s == tok) { return false; }
            if seen.len() >= 1024 { seen.pop_front(); }
            seen.push_back(tok.to_string());
            true
        };
        loop {
            let email_cfg = db.lock().ok().map(|c| crate::db::resolve_email_config(&c, DEFAULT_TENANT)).unwrap_or_default();
            let (api_key, inbox) = (email_cfg.api_key.as_deref().filter(|s| !s.is_empty()), email_cfg.effective_inbox_id());
            if !email_cfg.enabled || !email_cfg.poll || email_cfg.provider != "agentmail" || api_key.is_none() || inbox.is_none() {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
            let (api_base, api_key, inbox_id) = (email_cfg.effective_api_base(), api_key.unwrap_or(""), inbox.unwrap_or(""));
            let cur_inbox_key = (inbox_id.to_string(), email_cfg.agent_email.trim().to_ascii_lowercase());
            if last_inbox_key.as_ref() != Some(&cur_inbox_key) {
                seen_ids.clear();
                backfill_seen_tokens.clear();
                pending_init_ts = None;
                last_inbox_key = Some(cur_inbox_key);
            }
            let poll_start_now = crate::db::now_ms();
            let pre_http_ts = *pending_init_ts.get_or_insert(poll_start_now);
            let (durable_cursor, activation_boundary, freshly_initialized) = match load_or_init_email_cursors(&db, inbox_id, pre_http_ts) {
                Ok(v) => { pending_init_ts = None; v }
                Err(e) => {
                    eprintln!("Email poller cursor init failed (will retry): {e}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            if freshly_initialized {
                tokio::time::sleep(Duration::from_secs(6)).await;
                continue;
            }
            let backfill = match email_backfill_state(&db, inbox_id) {
                Ok(b) => b,
                Err(e) => { eprintln!("Email poller backfill lookup failed: {e}"); tokio::time::sleep(Duration::from_secs(5)).await; continue; }
            };
            let scan_cutoff = durable_cursor.saturating_sub(OVERLAP_MS).max(activation_boundary);
            let mut batch = Vec::new();
            let mut page_failed = false;
            let mut next_cont_tok = None::<String>;
            let mut batch_high_water = backfill.as_ref().map_or(durable_cursor, |(_, hw, _)| *hw);
            let prev_backfill_steps = backfill.as_ref().map_or(0, |(_, _, s)| *s);
            let mut clear_bad_backfill = false;
            let mut cycle_detected = false;
            let mut seen_tokens = std::collections::HashSet::new();
            // Always poll head page 0 first so new inbound messages are never starved during a large backfill.
            let fetch_page = |tok: Option<&str>| {
                let url = agentmail_url(api_base, &["v0", "inboxes", inbox_id, "messages"]);
                url.map(|u| {
                    let mut req = http.get(u).bearer_auth(api_key).query(&[("limit", "20")]);
                    if let Some(t) = tok { req = req.query(&[("page_token", t)]); }
                    req
                })
            };
            let mut head_covered = false;
            let mut head_next_tok = None::<String>;
            match fetch_page(None) {
                Ok(req) => match req.send().await {
                    Ok(resp) if (200..300).contains(&resp.status().as_u16()) => {
                        match read_bounded_json(resp, MAX_EMAIL_JSON_BYTES).await {
                            Ok(v) => match v["messages"].as_array().or_else(|| v.as_array()).cloned() {
                                Some(items) => {
                                    // Keep backfill's saved high-water mark frozen while a continuation is active
                                    // so >20 intervening head arrivals are never skipped.
                                    if backfill.is_none() {
                                        if let Some(ts) = items.iter().filter_map(email_item_timestamp_ms).map(|t| t.min(poll_start_now)).max() {
                                            batch_high_water = batch_high_water.max(ts);
                                        }
                                    }
                                    head_covered = !items.is_empty() && items.iter().all(|it| email_item_timestamp_ms(it).is_some_and(|ts| ts < scan_cutoff));
                                    batch.extend(items);
                                    head_next_tok = pick_str(&[&v["next_page_token"], &v["nextPageToken"], &v["page_token"]]).map(str::to_string);
                                }
                                None => { page_failed = true; }
                            },
                            Err(_) => { page_failed = true; }
                        }
                    }
                    _ => { page_failed = true; }
                },
                Err(_) => { page_failed = true; }
            }
            let mut page_token = backfill.as_ref().map(|(t, _, _)| t.clone()).or_else(|| (!head_covered).then_some(head_next_tok).flatten());
            if backfill.is_none() { backfill_seen_tokens.clear(); }
            let mut tick_seen_tokens: Vec<String> = Vec::new();
            if let Some(ref tok) = page_token {
                seen_tokens.insert(tok.clone());
                if backfill.is_some() { tick_seen_tokens.push(tok.clone()); }
            }
            let cont_budget = MAX_POLL_PAGES.saturating_sub(1);
            for page_idx in 0..cont_budget {
                let Some(ref cur_tok) = page_token else { break; };
                let Ok(req) = fetch_page(Some(cur_tok)) else { page_failed = true; break; };
                let Ok(resp) = req.send().await else { page_failed = true; break; };
                let st = resp.status().as_u16();
                if !(200..300).contains(&st) {
                    if backfill.is_some() && page_idx == 0 && matches!(st, 400 | 404 | 410 | 422) { clear_bad_backfill = true; }
                    page_failed = true;
                    break;
                }
                let Ok(v) = read_bounded_json(resp, MAX_EMAIL_JSON_BYTES).await else { page_failed = true; break; };
                let Some(items) = v["messages"].as_array().or_else(|| v.as_array()).cloned() else { page_failed = true; break; };
                let page_covered = !items.is_empty() && items.iter().all(|it| email_item_timestamp_ms(it).is_some_and(|ts| ts < scan_cutoff));
                batch.extend(items);
                let next_tok = pick_str(&[&v["next_page_token"], &v["nextPageToken"], &v["page_token"]]).map(str::to_string);
                if page_covered || next_tok.is_none() { break; }
                // On cyclic/stalled pagination tokens (within OR across committed ticks), process the valid batch we fetched,
                // then clear the bad backfill without advancing `durable_cursor`.
                if let Some(ref nt) = next_tok {
                    if !seen_tokens.insert(nt.clone()) || backfill_seen_tokens.iter().any(|s| s == nt) {
                        cycle_detected = true;
                        page_failed = true;
                        break;
                    }
                    if backfill.is_some() { tick_seen_tokens.push(nt.clone()); }
                }
                if page_idx + 1 == cont_budget { next_cont_tok = next_tok; break; }
                page_token = next_tok;
            }
            if clear_bad_backfill {
                backfill_seen_tokens.clear();
                let _ = save_email_backfill(&db, inbox_id, None, None);
                tokio::time::sleep(Duration::from_secs(6)).await;
                continue;
            }
            let (mut had_retryable, mut max_admitted_ts) = (false, durable_cursor);
            for item in batch.into_iter().rev() {
                let env_sum = parse_email_envelope(&item, &email_cfg.agent_email);
                let item_ts = env_sum.ts_ms;
                if item_ts.is_some_and(|ts| ts < scan_cutoff) { continue; }
                let poll_ident = canonical_email_identity(&env_sum, None, None);
                let poll_id = poll_ident.as_str().to_string();
                let legacy_poll_id = env_sum.provider_msg_id.is_none()
                    .then(|| legacy_email_poll_hash_v1(inbox_id, &item, item_ts));
                let legacy_sum_v2 = env_sum.provider_msg_id.is_none()
                    .then(|| legacy_email_fp_v2_from_raw(&item, &env_sum));
                let settled_ids: Vec<&str> = std::iter::once(poll_id.as_str())
                    .chain(legacy_poll_id.as_deref())
                    .collect();
                let sum_v2_arr = legacy_sum_v2.as_deref().map(|s| [s]);
                let sum_v2_win = sum_v2_arr.as_ref().zip(item_ts)
                    .map(|(arr, ts)| (arr.as_slice(), ts.saturating_sub(OVERLAP_MS), ts.saturating_add(OVERLAP_MS)));
                let sender_addr = env_sum.from_addr.as_str();
                let to_addr = env_sum.to_addr.as_str();
                let (dest_tenant, _) = resolve_poller_tenant(&db, to_addr, sender_addr, poll_start_now);
                let seen_key = format!("{dest_tenant}:{poll_id}");
                if seen_ids.iter().any(|s| s == &seen_key)
                    || email_event_already_settled(&db, &dest_tenant, to_addr, sender_addr, &settled_ids, sum_v2_win)
                {
                    mark_seen(&mut seen_ids, seen_key);
                    continue;
                }
                if !email_cfg.agent_email.is_empty() && sender_addr == email_cfg.agent_email {
                    mark_seen(&mut seen_ids, seen_key);
                    continue;
                }
                let Ok(prior_fails) = get_email_hydrate_failures(&db, inbox_id, &poll_id) else {
                    had_retryable = true;
                    continue;
                };
                // On the final retry (`prior_fails + 1 >= MAX_ITEM_RETRIES`), allow attachment-level exhaustion
                // fallback (`download_error`) so one bad attachment never discards the owner's email body.
                let final_attempt = prior_fails.saturating_add(1) >= MAX_ITEM_RETRIES;
                // Always fetch full message WITHOUT downloading attachments from the untrusted summary sender.
                let mut full_item = match hydrate_agentmail_message(&http, api_base, api_key, inbox_id, &item, false, final_attempt).await {
                    Ok(v) => v,
                    Err(e) => match handle_email_hydrate_err(&db, &cfg, inbox_id, &poll_id, &poll_ident, &env_sum, &mut seen_ids, seen_key, e, MAX_ITEM_RETRIES, poll_start_now) {
                        HydrateErrAction::Break => { had_retryable = true; break; }
                        HydrateErrAction::ContinueRetry => { had_retryable = true; continue; }
                        HydrateErrAction::ContinueSettled => continue,
                    },
                };
                let mut full_env = parse_email_envelope(&full_item, &email_cfg.agent_email);
                let full_ts = full_env.ts_ms.or(item_ts).map(|t| t.min(poll_start_now));
                // Enforce activation boundary, self-send, and settled checks BEFORE downloading attachments.
                if let Some(ts) = full_ts {
                    if ts < activation_boundary {
                        clear_email_hydrate_failure(&db, inbox_id, &poll_id);
                        mark_seen(&mut seen_ids, seen_key);
                        continue;
                    }
                } else if activation_boundary > 0 {
                    if record_failed_email_hydration_env(&db, &cfg, (inbox_id, &poll_ident), &full_env, None, None, "missing message timestamp", poll_start_now).is_ok() {
                        mark_seen(&mut seen_ids, seen_key);
                    } else {
                        had_retryable = true;
                    }
                    continue;
                }
                let (full_tenant, full_allow_att) = resolve_poller_tenant(&db, &full_env.to_addr, &full_env.from_addr, poll_start_now);
                if !email_cfg.agent_email.is_empty() && full_env.from_addr == email_cfg.agent_email {
                    clear_email_hydrate_failure(&db, inbox_id, &poll_id);
                    mark_seen(&mut seen_ids, seen_key);
                    continue;
                }
                let pre_ident = canonical_email_identity(&full_env, None, None);
                let pre_eid = pre_ident.as_str().to_string();
                let pre_legacy_v1 = full_env.provider_msg_id.is_none()
                    .then(|| legacy_email_poll_hash_v1(inbox_id, &full_item, full_ts));
                let pre_raw_v2 = full_env.provider_msg_id.is_none()
                    .then(|| legacy_email_fp_v2_from_raw(&full_item, &full_env));
                let pre_settled: Vec<&str> = [Some(poll_id.as_str()), Some(pre_eid.as_str()), pre_legacy_v1.as_deref()]
                    .into_iter().flatten().collect();
                let pre_raw_v2s: Vec<&str> = [legacy_sum_v2.as_deref(), pre_raw_v2.as_deref()].into_iter().flatten().collect();
                let pre_raw_v2_win = full_ts.filter(|_| !pre_raw_v2s.is_empty())
                    .map(|ts| (pre_raw_v2s.as_slice(), ts.saturating_sub(OVERLAP_MS), ts.saturating_add(OVERLAP_MS)));
                if email_event_already_settled(&db, &full_tenant, &full_env.to_addr, &full_env.from_addr, &pre_settled, pre_raw_v2_win) {
                    clear_email_hydrate_failure(&db, inbox_id, &poll_id);
                    mark_seen(&mut seen_ids, seen_key);
                    continue;
                }
                // Download attachments strictly from the authoritative hydrated sender/auth check.
                if full_allow_att && email_auth(&full_item, &full_env.from_addr) != EmailAuth::Fail {
                    if let Some(id) = pick_str(&[&full_item["message_id"], &full_item["id"], &item["message_id"], &item["id"]]).map(str::to_string) {
                        match hydrate_agentmail_attachments(&http, api_base, api_key, inbox_id, &id, &mut full_item, final_attempt).await {
                            Ok(()) => full_env = parse_email_envelope(&full_item, &email_cfg.agent_email),
                            Err(e) => match handle_email_hydrate_err(&db, &cfg, inbox_id, &poll_id, &pre_ident, &full_env, &mut seen_ids, seen_key, e, MAX_ITEM_RETRIES, poll_start_now) {
                                HydrateErrAction::Break => { had_retryable = true; break; }
                                HydrateErrAction::ContinueRetry => { had_retryable = true; continue; }
                                HydrateErrAction::ContinueSettled => continue,
                            },
                        }
                    }
                }
                // Recompute canonical identity & settlement fingerprints AFTER attachment hydration
                // because `sorted_attachment_fps` hashes attachment `content` bytes.
                let full_ident = canonical_email_identity(&full_env, None, None);
                let full_eid = full_ident.as_str().to_string();
                let full_legacy_v1 = full_env.provider_msg_id.is_none()
                    .then(|| legacy_email_poll_hash_v1(inbox_id, &full_item, full_ts));
                let full_raw_v2 = full_env.provider_msg_id.is_none()
                    .then(|| legacy_email_fp_v2_from_raw(&full_item, &full_env));
                let full_settled: Vec<&str> = [Some(poll_id.as_str()), Some(full_eid.as_str()), full_legacy_v1.as_deref()]
                    .into_iter().flatten().collect();
                let raw_v2s: Vec<&str> = [legacy_sum_v2.as_deref(), full_raw_v2.as_deref()].into_iter().flatten().collect();
                let raw_v2_win = full_ts.filter(|_| !raw_v2s.is_empty())
                    .map(|ts| (raw_v2s.as_slice(), ts.saturating_sub(OVERLAP_MS), ts.saturating_add(OVERLAP_MS)));
                let Some(mut msg) = has_consumable_email_content_env(&full_env, true, false)
                    .then(|| parse_webhook_from_envelope(&full_item, &full_env, &full_tenant))
                    .flatten()
                else {
                    let fail_reason = full_env.attachments.iter()
                        .find_map(|a| a.get("download_error").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()))
                        .unwrap_or("unusable email content");
                    if email_event_already_settled(&db, &full_tenant, &full_env.to_addr, &full_env.from_addr, &full_settled, raw_v2_win)
                        || email_auth(&full_item, &full_env.from_addr) == EmailAuth::Fail
                        || record_failed_email_hydration_env(&db, &cfg, (inbox_id, &full_ident), &full_env, None, None, fail_reason, poll_start_now).is_ok()
                    {
                        clear_email_hydrate_failure(&db, inbox_id, &poll_id);
                        mark_seen(&mut seen_ids, seen_key);
                    } else {
                        had_retryable = true;
                    }
                    continue;
                };
                // Check ALL legacy representations (raw summary, raw full message, and parsed control text) within overlap.
                let full_parsed_v2 = full_env.provider_msg_id.is_none()
                    .then(|| legacy_email_fp_v2(&full_env.to_addr, &full_env.from_addr, full_env.reply_to_id.as_deref(), &msg.text, &msg.media));
                let legacy_v2s: Vec<&str> = [legacy_sum_v2.as_deref(), full_raw_v2.as_deref(), full_parsed_v2.as_deref()]
                    .into_iter().flatten().collect();
                let legacy_v2_window = full_ts.filter(|_| !legacy_v2s.is_empty())
                    .map(|ts| (legacy_v2s.as_slice(), ts.saturating_sub(OVERLAP_MS), ts.saturating_add(OVERLAP_MS)));
                if email_event_already_settled(&db, &full_tenant, &full_env.to_addr, &full_env.from_addr, &full_settled, legacy_v2_window) {
                    clear_email_hydrate_failure(&db, inbox_id, &poll_id);
                    mark_seen(&mut seen_ids, seen_key);
                    continue;
                }
                if let Some(ts) = full_ts { msg.received_at = ts; }
                if !email_cfg.agent_email.is_empty() && msg.peer_id == email_cfg.agent_email {
                    clear_email_hydrate_failure(&db, inbox_id, &poll_id);
                    mark_seen(&mut seen_ids, seen_key);
                    continue;
                }
                match admit_inbound_email_with_identity(&db, &cfg, &mut msg, &full_ident, true) {
                    Ok(outcome) => {
                        clear_email_hydrate_failure(&db, inbox_id, &poll_id);
                        mark_seen(&mut seen_ids, seen_key);
                        if let Some(ts) = full_ts { max_admitted_ts = max_admitted_ts.max(ts); }
                        if let crate::db::IntakeOutcome::Created(req_row) = outcome {
                            spawn_poller_inbound(&db, &cfg, &queues, req_row, msg, "Email poller");
                        }
                    }
                    Err(axum::http::StatusCode::SERVICE_UNAVAILABLE) => {
                        had_retryable = true;
                        eprintln!("Email poller transient intake error for {poll_id}; will retry without blocking remaining messages");
                    }
                    Err(_) => {
                        clear_email_hydrate_failure(&db, inbox_id, &poll_id);
                        mark_seen(&mut seen_ids, seen_key);
                    }
                }
            }
            if cycle_detected {
                backfill_seen_tokens.clear();
                let _ = save_email_backfill(&db, inbox_id, None, None);
            } else if !page_failed && !had_retryable {
                // While a backfill is active, preserve its original high-water mark so newly arrived head mail
                // never advances `durable_cursor` past an unscanned gap.
                let target_hw = if backfill.is_some() {
                    batch_high_water.min(poll_start_now)
                } else {
                    batch_high_water.max(max_admitted_ts).min(poll_start_now)
                };
                let next_steps = prev_backfill_steps.saturating_add(1);
                match next_cont_tok.as_deref() {
                    // Commit this tick's tokens to `backfill_seen_tokens` ONLY after `save_email_backfill` succeeds.
                    Some(tok) => {
                        if save_email_backfill(&db, inbox_id, Some((tok, target_hw, next_steps)), None).is_ok() {
                            for t in &tick_seen_tokens {
                                let _ = mark_bf_tok(&mut backfill_seen_tokens, t);
                            }
                        }
                    }
                    None => {
                        backfill_seen_tokens.clear();
                        let advance = (target_hw > durable_cursor).then_some(target_hw);
                        if backfill.is_some() || advance.is_some() {
                            let _ = save_email_backfill(&db, inbox_id, None, advance);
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

    fn email_disk_env() -> (tempfile::TempDir, crate::db::Db, Config) {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::db::open(&dir.path().join("yori.sqlite")).unwrap();
        crate::db::ensure_default_tenant(&db.lock().unwrap(), "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        (dir, db, cfg)
    }

    #[test]
    fn parses_inbound_email_verify_and_task_payloads() {
        let msg = parse_webhook(&json!({"from": "Alex Rivera <alex@example.com>", "to": "yori@example.com", "subject": "verify ABCD-1234", "text": "linking email", "dmarc": "pass", "message_id": "<msg-1@example.com>"}), "default", "yori@example.com").unwrap();
        assert_eq!((msg.channel_id.as_str(), msg.peer_id.as_str(), msg.provider_account.as_str(), msg.text.as_str(), msg.conversation_kind.as_str()),
            ("email", "alex@example.com", "yori@example.com", "verify ABCD-1234", "private"));

        let msg2 = parse_webhook(&json!({"from": "alex@example.com", "to": ["yori@example.com"], "subject": "Weekly digest", "text": "Schedule a weekly summary every Monday at 9am.", "dmarc": "pass"}), "default", "yori@example.com").unwrap();
        assert!(msg2.text.contains("Subject: Weekly digest") && msg2.text.contains("Schedule a weekly summary"));
    }

    #[test]
    fn email_auth_requires_dmarc_or_aligned_dkim() {
        for (payload, from, want) in [
            (json!({"dmarc": "pass"}), "a@example.com", EmailAuth::Pass),
            (json!({"dmarc": "PASS (p=reject)"}), "a@example.com", EmailAuth::Pass),
            (json!({"dmarc": "bestguesspass"}), "a@example.com", EmailAuth::Unknown),
            (json!({"dkim": "pass"}), "a@example.com", EmailAuth::Unknown),
            (json!({"spf": "pass"}), "a@example.com", EmailAuth::Unknown),
            (json!({"auth": {"dmarc": "pass"}}), "a@example.com", EmailAuth::Pass),
            // Raw RFC822 headers.Authentication-Results cannot grant Pass (untrusted header), only fail closed.
            (json!({"headers": {"Authentication-Results": "mx; dkim=pass header.d=example.com"}}), "a@example.com", EmailAuth::Unknown),
            (json!({"headers": {"authentication-results": "mx; dkim=pass header.d=evil.test"}}), "a@example.com", EmailAuth::Unknown),
            (json!({"headers": {"authentication-results": "mx; dmarc=fail header.from=example.com"}}), "a@example.com", EmailAuth::Fail),
            // Provider-structured authentication_results grants Pass ONLY with aligned domain.
            (json!({"authentication_results": "mx; dkim=pass header.d=example.com"}), "a@example.com", EmailAuth::Pass),
            (json!({"authentication_results": "mx; dkim=pass header.d=example.com"}), "a@mail.example.com", EmailAuth::Pass),
            (json!({"authentication_results": "mx; dmarc=pass header.from=evil.test"}), "a@example.com", EmailAuth::Unknown),
            (json!({"authentication_results": "mx; dmarc=pass header.from=example.com"}), "a@mail.example.com", EmailAuth::Pass),
            (json!({"dkim": "{@example.com : pass}"}), "a@example.com", EmailAuth::Pass),
            (json!({"dkim": "{@evil.test : pass}"}), "a@example.com", EmailAuth::Unknown),
            (json!({"dkim": "{@example.com : pass, @esp.net : fail}"}), "a@example.com", EmailAuth::Fail),
            (json!({"headers": {"Authentication-Results": ["mx; dkim=none", "evil; dmarc=pass header.from=example.com"]}}), "a@example.com", EmailAuth::Unknown),
        ] {
            assert_eq!(email_auth(&payload, from), want, "{payload}");
        }
        // Authenticated `Re:` email reply with quoted history parses cleanly into a bare control command!
        let re_msg = parse_webhook(&json!({
            "from": "owner@example.com", "to": "yori@example.com",
            "subject": "Re: Approval needed",
            "text": "approve\n\nOn Tue, Dec 31, 2026 Yori wrote:\n> Approve sending invoice?",
            "authentication_results": "mx; dmarc=pass header.from=example.com"
        }), "default", "yori@example.com").unwrap();
        assert_eq!((re_msg.conversation_kind.as_str(), re_msg.text.as_str()), ("private", "approve"));
    }

    #[test]
    fn parse_webhook_downgrades_unauthenticated_mail() {
        let msg = parse_webhook(&json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "verify ABCD-1234", "text": "approve", "attachments": [{"filename": "a.pdf", "content_type": "application/pdf"}]}), "default", "").unwrap();
        assert_eq!((msg.conversation_kind.as_str(), msg.media[0]["provenance"].as_str()), ("unverified", Some("unverified")));
        assert!(msg.text.starts_with("Subject: verify ABCD-1234"));
        let fwd = parse_webhook(&json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "Fwd: Invoice", "text": "see below"}), "default", "").unwrap();
        assert_eq!(fwd.conversation_kind, "unverified");
    }

    #[test]
    fn parse_webhook_handles_object_array_to_and_name_addr() {
        let msg = parse_webhook(&json!({"from": {"address": "Alice Smith <Alice@Example.com>"}, "to": [{"email": "Yori Assistant <Yori@Agent.test>"}], "subject": "Hello", "text": "Body text"}), "default", "").unwrap();
        assert_eq!((msg.peer_id.as_str(), msg.provider_account.as_str()), ("alice@example.com", "yori@agent.test"));
        let msg2 = parse_webhook(&json!({"from": "Bob <bob@example.com>", "to": [{"address": "Support <support@yori.test>"}], "text": "Ping"}), "default", "").unwrap();
        assert_eq!((msg2.peer_id.as_str(), msg2.provider_account.as_str()), ("bob@example.com", "support@yori.test"));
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
        let err = encode_attachments(&[json!({"local_path": "/nonexistent/yori-test-missing-file-12345.pdf", "name": "missing.pdf", "mime_type": "application/pdf"})]).await.unwrap_err();
        assert!(err.contains("Failed to read attachment"), "unexpected err: {err}");
        let tmp = tempfile::tempdir().unwrap();
        let ok_path = tmp.path().join("note.txt");
        std::fs::write(&ok_path, b"hello").unwrap();
        let ok = encode_attachments(&[json!({"local_path": ok_path.to_string_lossy().to_string(), "name": "note.txt", "mime_type": "text/plain"})]).await.unwrap();
        assert_eq!((ok.len(), ok[0]["filename"].as_str(), ok[0]["content"].as_str()), (1, Some("note.txt"), Some("aGVsbG8=")));
    }

    #[test]
    fn parse_webhook_strips_untrusted_keys_and_stages_bounded_base64_attachments() {
        let (_dir, db, cfg) = email_disk_env();
        let payload = json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "Fwd: Receipt", "text": "See attached invoice", "dmarc": "pass",
            "attachments": [
                {"filename": "invoice.pdf", "content_type": "application/pdf", "token": "stolen_tok", "path": "/etc/passwd", "local_path": "/etc/shadow", "content": base64::engine::general_purpose::STANDARD.encode(b"%PDF-1.4 sample")},
                {"filename": "huge.bin", "content_type": "application/octet-stream", "content": "A".repeat((MAX_INBOUND_EMAIL_ATTACHMENT_BYTES * 4 / 3) + 128)}
            ]
        });
        let mut msg = parse_webhook(&payload, "default", "yori@example.com").unwrap();
        assert!(msg.conversation_kind == "owner_forwarded" && msg.media[0].get("token").is_none() && msg.media[0].get("path").is_none() && msg.media[0].get("local_path").is_none());
        assert_eq!((&msg.media[0]["name"], &msg.media[0]["mime_type"], &msg.media[0]["provenance"]), (&json!("invoice.pdf"), &json!("application/pdf"), &json!("owner_forwarded")));

        stage_inbound_attachments(&db, &cfg, "default", &mut msg.media).unwrap();
        assert!(msg.media[0].get("content").is_none() && msg.media[0]["provenance"] == "owner_forwarded");
        let tok = msg.media[0]["token"].as_str().expect("staged token");
        assert!(tok.starts_with("fil_") && msg.media[0]["size_bytes"] == 15 && msg.media[0]["desk_url"] == format!("/api/desk/files/{tok}"));
        let (stored_name, stored_tenant, disk_path): (String, String, String) = db.lock().unwrap().query_row("SELECT filename, tenant_id, path FROM media_blobs WHERE token=?1", [tok], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        assert_eq!((stored_name.as_str(), stored_tenant.as_str(), std::fs::read(disk_path).unwrap().as_slice()), ("invoice.pdf", "default", b"%PDF-1.4 sample".as_slice()));
        assert!(msg.media[1].get("token").is_none() && msg.media[1]["download_error"].as_str().is_some_and(|e| e.contains("16 MB")));

        let mut xss_media = vec![json!({"filename": "bait.png", "content_type": "image/png,text/html", "content": base64::engine::general_purpose::STANDARD.encode(b"<script>alert(1)</script>")})];
        stage_inbound_attachments(&db, &cfg, "default", &mut xss_media).unwrap();
        assert_eq!(xss_media[0]["mime_type"], "application/octet-stream");
        let xss_tok = xss_media[0]["token"].as_str().expect("staged token");
        assert_eq!(db.lock().unwrap().query_row::<String, _, _>("SELECT mime_type FROM media_blobs WHERE token=?1", [xss_tok], |r| r.get(0)).unwrap(), "application/octet-stream");
    }

    #[test]
    fn admit_inbound_email_deduplicates_before_staging_media_blobs() {
        let (_dir, db, cfg) = email_disk_env();
        let payload = json!({
            "message_id": "<poll-dedupe-1@example.com>", "from": "owner@example.com", "to": "yori@example.com", "subject": "Invoice", "text": "Attached",
            "attachments": [{"filename": "bill.pdf", "content_type": "application/pdf", "content": base64::engine::general_purpose::STANDARD.encode(b"%PDF-1.4 once")}]
        });
        let env_first = parse_email_envelope(&payload, "yori@example.com");
        let id_first = canonical_email_identity(&env_first, None, None);
        let mut first = parse_webhook_from_envelope(&payload, &env_first, "default").unwrap();
        let crate::db::IntakeOutcome::Created(created_row) = admit_inbound_email_with_identity(&db, &cfg, &mut first, &id_first, true).unwrap() else { panic!("first intake should be Created") };
        assert!(first.media.len() == 1 && first.media[0]["token"].as_str().is_some_and(|t| t.starts_with("fil_")));
        assert!(created_row.media_json.contains("fil_") && created_row.lease_owner.as_deref() == Some("inline"));

        let mut second = parse_webhook_from_envelope(&payload, &env_first, "default").unwrap();
        assert!(matches!(admit_inbound_email_with_identity(&db, &cfg, &mut second, &id_first, true).unwrap(), crate::db::IntakeOutcome::Duplicate(_)));
        // Retry without provider message_id or date uses sliding-window durable correlation (no minute-boundary split).
        let no_id_payload = json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "No ID", "text": "Retry me",
            "attachments": [{"filename": "r.pdf", "content_type": "application/pdf", "content": base64::engine::general_purpose::STANDARD.encode(b"%PDF-1.4 retry")}]
        });
        let env_noid = parse_email_envelope(&no_id_payload, "yori@example.com");
        let id_noid = canonical_email_identity(&env_noid, None, None);
        assert!(matches!(id_noid, EmailEventIdentity::UndatedFp(_)));
        let mut r1 = parse_webhook_from_envelope(&no_id_payload, &env_noid, "default").unwrap();
        assert!(r1.external_msg_id.is_none());
        let crate::db::IntakeOutcome::Created(row_noid) = admit_inbound_email_with_identity(&db, &cfg, &mut r1, &id_noid, true).unwrap() else { panic!() };
        let mut r2 = parse_webhook_from_envelope(&no_id_payload, &env_noid, "default").unwrap();
        let crate::db::IntakeOutcome::Duplicate(dup_noid) = admit_inbound_email_with_identity(&db, &cfg, &mut r2, &id_noid, true).unwrap() else { panic!("retry without message_id must dedupe") };
        assert_eq!(row_noid.id, dup_noid.id);
        assert_eq!(db.lock().unwrap().query_row::<i64, _, _>("SELECT COUNT(*) FROM media_blobs", [], |r| r.get(0)).unwrap(), 2);
        // AgentMail timestamp parsing handles epoch seconds/ms, RFC3339, and RFC2822.
        assert_eq!(email_item_timestamp_ms(&json!({"timestamp": 1_700_000_000})), Some(1_700_000_000_000));
        assert_eq!(email_item_timestamp_ms(&json!({"created_at": "2026-01-01T00:00:00Z"})), Some(1_767_225_600_000));
        assert!(email_item_timestamp_ms(&json!({"date": "Thu, 01 Jan 2026 00:00:00 +0000"})).is_some());
        // Durable backfill continuation token persists across ticks (including step count + legacy plain-string compat).
        save_email_backfill(&db, "inbox_1", Some(("tok_p11", 1_700_000_200_000, 3)), None).unwrap();
        assert_eq!(email_backfill_state(&db, "inbox_1").unwrap(), Some(("tok_p11".into(), 1_700_000_200_000, 3)));
        assert_eq!(parse_backfill_val("legacy_tok_plain"), Some(("legacy_tok_plain".into(), 0)));
        save_email_backfill(&db, "inbox_1", None, Some(1_700_000_200_000)).unwrap();
        assert_eq!(email_backfill_state(&db, "inbox_1").unwrap(), None);
        assert_eq!(crate::channels::get_cursor(&db, "email", "inbox_1").unwrap(), Some(1_700_000_200_000));
    }

    #[test]
    fn email_ignores_forged_headers_dmarc_and_preserves_body_with_command_like_subject() {
        // C-P1-1: Sender-forged raw headers.DMARC must NOT upgrade authentication to Pass
        assert_eq!(email_auth(&json!({"headers": {"DMARC": "pass"}}), "owner@example.com"), EmailAuth::Unknown);
        assert_eq!(email_auth(&json!({"dmarc": "pass"}), "owner@example.com"), EmailAuth::Pass);

        // C-P1-2: Subject "Search for flights" + body MUST preserve the body instead of dropping it
        let with_body = parse_webhook(&json!({
            "from": "owner@example.com", "to": "yori@example.com", "dmarc": "pass",
            "subject": "Search for flights", "text": "SFO to NYC next Tuesday, budget $600"
        }), "default", "").unwrap();
        assert!(with_body.text.contains("SFO to NYC") && with_body.text.contains("Search for flights"), "got: {}", with_body.text);

        // VerifyLink in subject still extracts cleanly even with a signature body
        let verify_subj = parse_webhook(&json!({
            "from": "owner@example.com", "to": "yori@example.com", "dmarc": "pass",
            "subject": "verify ABCD-1234", "text": "-- \nSent from my iPhone"
        }), "default", "").unwrap();
        assert_eq!(verify_subj.text, "verify ABCD-1234");

        // Gmail wrapped "On ... \nwrote:" (2 & 3 lines), Original Message, and Outlook dividers
        for (body, expected) in [
            ("approve\n\nOn Tue, Jan 1, 2026 at 10:00 AM Yori <yori@example.com>\nwrote:\n> Confirm send?", "approve"),
            ("deny\n\nOn Tue, Jan 1, 2026\nYori <yori@example.com>\nwrote:\n> Confirm send?", "deny"),
            ("stop\n\n-----Original Message-----\nFrom: Yori\n> Running task", "stop"),
            ("approve\n\n____________________________\nFrom: Yori\n> Confirm send?", "approve"),
        ] {
            let parsed = parse_webhook(&json!({
                "from": "owner@example.com", "to": "yori@example.com", "dmarc": "pass",
                "subject": "Re: Action approval needed", "text": body
            }), "default", "").unwrap();
            assert_eq!(parsed.text, expected, "failed for email reply body: {body:?}");
        }
        // URL encoding, AgentMail structured auth object, inline base64 normalization
        let encoded = agentmail_url("https://api.agentmail.to/v0", &["inboxes", "inb@x.com", "messages", "<org/repo?a=1#frag@host>"]).unwrap();
        assert!(encoded.as_str().ends_with("/messages/%3Corg%2Frepo%3Fa=1%23frag@host%3E"), "got: {encoded}");
        assert_eq!(
            email_auth(&json!({"authentication_results": {"dmarc": "pass", "dmarc_domain": "example.com"}}), "owner@example.com"),
            EmailAuth::Pass
        );
        assert_eq!(
            email_auth(&json!({"authentication_results": {"dmarc": "fail"}}), "owner@example.com"),
            EmailAuth::Fail
        );
        let inline_b64 = parse_webhook(&json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "Doc", "text": "Hi",
            "attachments": [{"filename": "a.txt", "content_type": "text/plain", "base64": base64::engine::general_purpose::STANDARD.encode(b"hello")}]
        }), "default", "").unwrap();
        assert_eq!(inline_b64.media[0]["content"], base64::engine::general_purpose::STANDARD.encode(b"hello"));
    }

    #[tokio::test]
    async fn email_hydration_uses_signed_download_url_and_rejects_metadata_as_file() {
        use axum::{routing::get, Json, Router};
        let dl_base = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let dl_b = dl_base.clone();
        let app = Router::new()
            .route("/v0/inboxes/inb1/messages/{mid}", get(|| async {
                Json(json!({
                    "message_id": "<org/1?x#y@host>", "from": "owner@example.com", "to": "yori@example.com", "text": "See files",
                    "attachments": [
                        {"attachment_id": "att/1?a#b", "filename": "invoice.pdf", "content_type": "application/pdf"},
                        {"attachment_id": "att_bad", "filename": "mystery.pdf", "content_type": "application/pdf"}
                    ]
                }))
            }))
            .route("/v0/inboxes/inb1/messages/{mid}/attachments/{aid}", get(move |axum::extract::Path((_m, aid)): axum::extract::Path<(String, String)>| {
                let b = dl_b.clone();
                async move {
                    if aid == "att_bad" {
                        Json(json!({"attachment_id": "att_bad", "filename": "mystery.pdf"}))
                    } else {
                        let base = b.lock().unwrap().clone();
                        Json(json!({"attachment_id": aid, "size": 11, "download_url": format!("{base}/signed/invoice.pdf")}))
                    }
                }
            }))
            .route("/signed/invoice.pdf", get(|| async { b"%PDF-1.4 ok".as_slice() }));
        let addr = crate::integration_tests::spawn_router(app).await;
        let base = format!("http://{addr}");
        *dl_base.lock().unwrap() = base.clone();
        let http = reqwest::Client::new();
        let summary = json!({"message_id": "<org/1?x#y@host>", "from": "owner@example.com"});
        let full = hydrate_agentmail_message(&http, &base, "k", "inb1", &summary, true, false).await.unwrap();
        let atts = full["attachments"].as_array().unwrap();
        assert_eq!(atts[0]["content"], base64::engine::general_purpose::STANDARD.encode(b"%PDF-1.4 ok"));
        assert!(atts[1].get("content").is_none() && atts[1]["download_error"].as_str().is_some(), "unrecognized attachment JSON must set download_error, never store JSON as PDF");

        // 
        let (_dir, db, cfg) = email_disk_env();
        let t0 = 1_750_000_000_000i64;
        let (cur1, act1, fresh1) = load_or_init_email_cursors(&db, "inb_hist", t0).unwrap();
        assert_eq!((cur1, act1, fresh1), (t0, t0, true));
        // Second call preserves activation boundary so 5-minute overlap NEVER crosses before activation time!
        let (cur2, act2, fresh2) = load_or_init_email_cursors(&db, "inb_hist", t0 + 60_000).unwrap();
        assert_eq!((cur2, act2, fresh2), (t0, t0, false));
        assert_eq!(cur2.saturating_sub(300_000).max(act2), t0);
        // ID-less email gets canonical `email-fp:` identity shared across webhook & poller; distinct attachments never collide.
        let idless = json!({"from": "owner@example.com", "subject": "Ping", "text": "Check status", "timestamp": t0 + 1000});
        let env_idless = parse_email_envelope(&idless, "yori@example.com");
        let pid1 = canonical_email_identity(&env_idless, None, None);
        let pid2 = canonical_email_identity(&env_idless, None, None);
        assert!(pid1.as_str().starts_with("email-fp:") && pid1 == pid2);
        let mut m1 = parse_webhook_from_envelope(&idless, &env_idless, "default").unwrap();
        let mut m2 = parse_webhook_from_envelope(&idless, &env_idless, "default").unwrap();
        assert!(matches!(admit_inbound_email_with_identity(&db, &cfg, &mut m1, &pid1, true).unwrap(), crate::db::IntakeOutcome::Created(_)));
        assert!(matches!(admit_inbound_email_with_identity(&db, &cfg, &mut m2, &pid2, true).unwrap(), crate::db::IntakeOutcome::Duplicate(_)));
        // Webhook path derives the EXACT same canonical `email-fp:` identity directly from the raw envelope!
        let mut m3 = parse_webhook_from_envelope(&idless, &env_idless, "default").unwrap();
        let wh_eid = canonical_email_identity(&env_idless, Some("yori@example.com"), None);
        assert_eq!(wh_eid, pid1);
        assert!(matches!(admit_inbound_email_with_identity(&db, &cfg, &mut m3, &wh_eid, false).unwrap(), crate::db::IntakeOutcome::Duplicate(_)), "webhook & poller must deduplicate ID-less mail identically");
        let idless_a = json!({"from": "owner@example.com", "subject": "Doc", "text": "Attached", "timestamp": t0 + 1000, "attachments": [{"attachment_id": "att_1", "filename": "a.pdf", "size": 10}]});
        let idless_b = json!({"from": "owner@example.com", "subject": "Doc", "text": "Attached", "timestamp": t0 + 1000, "attachments": [{"attachment_id": "att_2", "filename": "b.pdf", "size": 10}]});
        assert_ne!(
            canonical_email_identity(&parse_email_envelope(&idless_a, "yori@example.com"), None, None),
            canonical_email_identity(&parse_email_envelope(&idless_b, "yori@example.com"), None, None),
            "distinct attachments must never collide"
        );
        // Full-message 404/5xx NEVER substitutes list summary; records explicit failed disposition without executing subject!
        let fail_addr = crate::integration_tests::spawn_router(
            Router::new().route("/v0/inboxes/inb_f/messages/{mid}", get(|| async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }))
        ).await;
        let summary_only = json!({"message_id": "<fail-1@host>", "from": "owner@example.com", "subject": "Wire money"});
        assert!(fetch_agentmail_full_message(&http, &format!("http://{fail_addr}"), "k", "inb_f", &summary_only).await.is_err());
        let env_fail1 = parse_email_envelope(&summary_only, "");
        record_failed_email_hydration_env(&db, &cfg, ("inb_f", &EmailEventIdentity::Stable("<fail-1@host>".into())), &env_fail1, None, Some(""), "HTTP 500", t0 + 2000).unwrap();
        let failed_row = crate::db::find_inbound_by_event(&db.lock().unwrap(), "default", "email", "", "owner@example.com", "<fail-1@host>").unwrap().unwrap();
        assert_eq!((failed_row.admission_state.as_str(), failed_row.result_status.as_deref()), ("finished", Some("failed")));
        assert!(failed_row.result_summary.as_deref().unwrap_or("").contains("nothing was executed"));
        // Spoofed mail failing DMARC must NOT download attachments.
        let att_hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ah = att_hits.clone();
        let spoof_addr = crate::integration_tests::spawn_router(
            Router::new()
                .route("/v0/inboxes/inb_sp/messages/{mid}", get(|| async {
                    Json(json!({"message_id": "<sp@host>", "from": "owner@example.com", "text": "spoof", "authentication_results": {"dmarc": "fail"}, "attachments": [{"attachment_id": "a1", "filename": "x.pdf"}]}))
                }))
                .route("/v0/inboxes/inb_sp/messages/{mid}/attachments/{aid}", get(move || {
                    let ah = ah.clone();
                    async move { ah.fetch_add(1, std::sync::atomic::Ordering::SeqCst); axum::http::StatusCode::OK }
                }))
        ).await;
        let _ = hydrate_agentmail_message(&http, &format!("http://{spoof_addr}"), "k", "inb_sp", &json!({"message_id": "<sp@host>", "from": "owner@example.com"}), true, false).await.unwrap();
        assert_eq!(att_hits.load(std::sync::atomic::Ordering::SeqCst), 0, "DMARC-failed mail must never download attachments");

        // 
        // (1) Upgraded install with existing durable cursor backfills `email_activation = durable_cursor` (never 0).
        crate::db::set_channel_cursor(&db.lock().unwrap(), DEFAULT_TENANT, "email", "inb_upg24", t0 + 5_000).unwrap();
        let (upg_cur, upg_act, upg_fresh) = load_or_init_email_cursors(&db, "inb_upg24", t0 + 90_000).unwrap();
        assert_eq!((upg_cur, upg_act, upg_fresh), (t0 + 5_000, t0 + 5_000, false));
        // (2) ID-less summary without body fails; incomplete 2xx full message without body fails; 429 returns InboxOutage;
        //     and exhausted attachment 5xx still returns email body with `download_error`.
        assert!(fetch_agentmail_full_message(&http, &base, "k", "inb1", &json!({"from": "owner@example.com", "subject": "Only subject"})).await.is_err());
        let p24_addr = crate::integration_tests::spawn_router(
            Router::new()
                .route("/v0/inboxes/inb_24/messages/m_incomp", get(|| async {
                    Json(json!({"message_id": "m_incomp", "from": "owner@example.com", "subject": "Subject only"}))
                }))
                .route("/v0/inboxes/inb_24/messages/m_429", get(|| async { axum::http::StatusCode::TOO_MANY_REQUESTS }))
                .route("/v0/inboxes/inb_24/messages/m_att5", get(|| async {
                    Json(json!({"message_id": "m_att5", "from": "owner@example.com", "text": "Important body", "attachments": [{"attachment_id": "a5", "filename": "f.pdf"}]}))
                }))
                .route("/v0/inboxes/inb_24/messages/m_att5/attachments/a5", get(|| async { axum::http::StatusCode::BAD_GATEWAY })),
        ).await;
        let p24_base = format!("http://{p24_addr}");
        assert!(fetch_agentmail_full_message(&http, &p24_base, "k", "inb_24", &json!({"message_id": "m_incomp", "from": "owner@example.com"})).await.is_err());
        assert!(matches!(
            fetch_agentmail_full_message(&http, &p24_base, "k", "inb_24", &json!({"message_id": "m_429", "from": "owner@example.com"})).await,
            Err(HydrateEmailError::InboxOutage(_))
        ));
        let att_ex = hydrate_agentmail_message(&http, &p24_base, "k", "inb_24", &json!({"message_id": "m_att5", "from": "owner@example.com"}), true, true).await.unwrap();
        assert_eq!(att_ex["text"], "Important body");
        assert!(att_ex["attachments"][0]["download_error"].as_str().is_some(), "exhausted 5th attempt must degrade attachment and keep email body");
        // (3) Failed hydration reconciles EXPIRED `staging` row, refuses ACTIVE staging lease,
        //     omits untrusted subject, and settles scoped poll_id across restart.
        let st_msg = InboundMessage::new(DEFAULT_TENANT, "email", "owner@example.com", "draft")
            .with_ids(Some("<stg24@host>".into()), None, Some("owner@example.com".into()));
        let _ = crate::db::record_inbound_staging_intake(&db.lock().unwrap(), &crate::db::InboundIntake::from_message(&st_msg, Some("<stg24@host>"), None), "w", 60_000, t0).unwrap();
        // Active staging lease (`t0 + 3000 < t0 + 60_000`) MUST NOT be overwritten!
        let stg_payload = json!({"message_id": "<stg24@host>", "from": "owner@example.com", "subject": "SECRET_SPOOF_SUBJECT"});
        let env_stg24 = parse_email_envelope(&stg_payload, "");
        let id_stg24 = EmailEventIdentity::Stable("<stg24@host>".into());
        assert!(record_failed_email_hydration_env(&db, &cfg, ("inb_24", &id_stg24), &env_stg24, None, Some(""), "HTTP 500", t0 + 3000).is_err());
        assert_eq!(crate::db::find_inbound_by_event(&db.lock().unwrap(), DEFAULT_TENANT, "email", "", "owner@example.com", "<stg24@host>").unwrap().unwrap().admission_state, "staging");
        // Once expired (`t0 + 90_000`), failed hydration reconciles it cleanly without leaking subject!
        record_failed_email_hydration_env(&db, &cfg, ("inb_24", &id_stg24), &env_stg24, None, Some(""), "HTTP 500", t0 + 90_000).unwrap();
        let st_after = crate::db::find_inbound_by_event(&db.lock().unwrap(), DEFAULT_TENANT, "email", "", "owner@example.com", "<stg24@host>").unwrap().unwrap();
        assert_eq!((st_after.admission_state.as_str(), st_after.result_status.as_deref()), ("finished", Some("failed")));
        assert!(!st_after.result_summary.as_deref().unwrap_or("").contains("SECRET_SPOOF_SUBJECT"));
        assert!(email_event_already_settled(&db, DEFAULT_TENANT, "", "owner@example.com", &["<stg24@host>"], None));
        assert!(!email_event_already_settled(&db, DEFAULT_TENANT, "other@inbox.test", "owner@example.com", &["<stg24@host>"], None), "settlement lookup must be inbox-scoped");

        // Email body/HTML guard, future Date clamp, legacy identity, and retry classification regressions:
        // (1) HTML-only email parses HTML text instead of executing subject as a control command!
        let html_mail = parse_webhook(&json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "Approve",
            "html": "<style>.x{color:red}</style><p>Not yet, change the amount first</p>", "dmarc": "pass"
        }), "default", "yori@example.com").unwrap();
        assert!(html_mail.text.contains("Not yet, change the amount first") && html_mail.text != "Approve", "HTML-only mail must never execute subject control: {}", html_mail.text);
        // (2) Subject-only email with empty Gmail HTML wrapper (`<div dir="ltr"><br></div>`) works cleanly,
        //     while image-only HTML (`<img src="cid:1"/>`) still blocks subject control and records a durable disposition!
        let gmail_empty_stop = json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "stop",
            "text": "", "html": "<div dir=\"ltr\"><br></div>", "dmarc": "pass", "timestamp": t0
        });
        assert!(has_consumable_email_content_env(&parse_email_envelope(&gmail_empty_stop, "yori@example.com"), true, false), "empty HTML wrapper with subject must be consumable");
        assert_eq!(parse_webhook(&gmail_empty_stop, "default", "yori@example.com").unwrap().text, "stop");
        let gmail_empty_task = json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "Remind me to buy milk",
            "text": "", "html": "<div dir=\"ltr\"><br></div>", "dmarc": "pass", "timestamp": t0
        });
        assert_eq!(parse_webhook(&gmail_empty_task, "default", "yori@example.com").unwrap().text, "Remind me to buy milk");
        let img_only = json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "Approve",
            "text": "", "html": "<div><img src=\"cid:img1\"/></div>", "dmarc": "pass", "message_id": "<img-only@host>"
        });
        let env_img = parse_email_envelope(&img_only, "yori@example.com");
        assert!(!has_consumable_email_content_env(&env_img, true, false), "image-only HTML without text must NOT pass as bodyless");
        assert!(parse_webhook(&img_only, "default", "yori@example.com").is_none());
        record_unusable_webhook_email(&db, &cfg, &img_only, &env_img, DEFAULT_TENANT, "yori@example.com", None).unwrap();
        let img_row = crate::db::find_inbound_by_event(&db.lock().unwrap(), "default", "email", "yori@example.com", "owner@example.com", "<img-only@host>").unwrap().unwrap();
        assert_eq!((img_row.admission_state.as_str(), img_row.result_status.as_deref()), ("finished", Some("failed")));
        // (3) Subject `verify <code>` MUST NOT bypass HTML or attachment guard (plain-text exception preserved).
        let verify_html = parse_webhook(&json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "verify ABCD-1234",
            "html": "<p>Here is my real content</p>", "dmarc": "pass"
        }), "default", "yori@example.com").unwrap();
        assert!(verify_html.text.contains("Here is my real content") && verify_html.text != "verify ABCD-1234", "substantive HTML must block subject verify: {}", verify_html.text);
        let verify_att = parse_webhook(&json!({
            "from": "owner@example.com", "to": "yori@example.com", "subject": "verify ABCD-1234",
            "text": "", "dmarc": "pass",
            "attachments": [{"filename": "doc.pdf", "content_type": "application/pdf", "content": base64::engine::general_purpose::STANDARD.encode(b"pdf")}]
        }), "default", "yori@example.com").unwrap();
        assert_eq!(verify_att.text, "Subject: verify ABCD-1234", "attachments must block subject verify command");
        // (4) Future email Date header is clamped to now_ms so quiet hours cannot be bypassed.
        let future_ts = crate::db::now_ms() + 365 * 86_400_000;
        let future_mail = parse_webhook(&json!({
            "from": "owner@example.com", "to": "yori@example.com", "text": "hello", "timestamp": future_ts, "dmarc": "pass"
        }), "default", "yori@example.com").unwrap();
        assert!(future_mail.received_at <= crate::db::now_ms() + 1_000, "future email Date must be clamped: {}", future_mail.received_at);
        // (5) Repeat ID-less `stop` emails on different days have distinct timestamps -> distinct IDs.
        let stop_d1 = json!({"from": "owner@example.com", "subject": "stop", "text": "", "timestamp": t0});
        let stop_d2 = json!({"from": "owner@example.com", "subject": "stop", "text": "", "timestamp": t0 + 86_400_000});
        assert_ne!(
            canonical_email_identity(&parse_email_envelope(&stop_d1, "yori@example.com"), None, None),
            canonical_email_identity(&parse_email_envelope(&stop_d2, "yori@example.com"), None, None)
        );
        // (6) Legacy migration fixtures for `poll-hash:` and `email-fp:`.
        const EXPECTED_1097A38_KEY: &str = "poll-hash:f7141a9f54848c4f3dcce5cc15ee65fc";
        const EXPECTED_LEGACY_FP_KEY: &str = "email-fp:5c3a9f5cee88b3ccfb09c6a25591d345";
        let hist_item = json!({"from": "Alex Rivera <alex@example.com>", "subject": "Hello", "preview": "Preview body", "timestamp": t0 + 1000});
        assert_eq!(legacy_email_poll_hash_v1("inb_hist", &hist_item, Some(t0 + 1000)), EXPECTED_1097A38_KEY);
        assert_eq!(legacy_email_fp_v2("yori@example.com", "alex@example.com", None, "Subject: Hello\n\nFull body", &[]), EXPECTED_LEGACY_FP_KEY);
        let hist_full = json!({"from": "Alex Rivera <alex@example.com>", "to": "yori@example.com", "subject": "Hello", "text": "Full body", "timestamp": t0 + 1000});
        let mut hist_m = parse_webhook(&hist_full, "default", "yori@example.com").unwrap();
        let _ = admit_inbound_email_with_identity(&db, &cfg, &mut hist_m, &EmailEventIdentity::Stable(EXPECTED_LEGACY_FP_KEY.into()), false).unwrap();
        let created_hist = crate::db::find_inbound_by_event(&db.lock().unwrap(), "default", "email", "yori@example.com", "alex@example.com", EXPECTED_LEGACY_FP_KEY).unwrap().unwrap().created_at;
        assert!(email_event_already_settled(&db, DEFAULT_TENANT, "yori@example.com", "alex@example.com", &["email-fp:new"], Some((&[EXPECTED_LEGACY_FP_KEY], created_hist - 300_000, created_hist + 300_000))));
        assert!(!email_event_already_settled(&db, DEFAULT_TENANT, "yori@example.com", "alex@example.com", &["email-fp:new"], Some((&[EXPECTED_LEGACY_FP_KEY], created_hist + 600_000, created_hist + 900_000))), "legacy email-fp must NOT suppress messages outside the overlap window");
        // (7) Undated ID-less consequential control (`Approve`) is rejected without executing,
        //     while a provider delivery header (`svix-id`) establishes a stable deterministic event identity.
        let undated_approve = json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "Approve", "text": "", "dmarc": "pass"});
        let env_ua = parse_email_envelope(&undated_approve, "yori@example.com");
        assert_eq!(canonical_email_identity(&env_ua, None, Some("svix_123")), EmailEventIdentity::Stable("email-ev:svix_123".into()));
        let mut ua_msg = parse_webhook_from_envelope(&undated_approve, &env_ua, "default").unwrap();
        let ua_res = admit_inbound_email_with_identity(&db, &cfg, &mut ua_msg, &canonical_email_identity(&env_ua, None, None), false).unwrap();
        let crate::db::IntakeOutcome::Duplicate(ua_row) = ua_res else { panic!("undated ID-less approve must NOT spawn execution") };
        assert_eq!((ua_row.admission_state.as_str(), ua_row.result_status.as_deref()), ("rejected", Some("ambiguous_undated_control")));
        // (8) Metadata 429 & download 429 -> InboxOutage; metadata 403 -> Transient (degrades on exhaustion,
        //     never blocking inbox forever); expired signed download URL (403 -> refresh metadata -> 200) recovers cleanly!
        let signed_refreshes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sr = signed_refreshes.clone();
        let dl_base26 = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let dlb26 = dl_base26.clone();
        let att_out_addr = crate::integration_tests::spawn_router(
            Router::new()
                .route("/v0/inboxes/inb_o/messages/m_429m", get(|| async {
                    Json(json!({"message_id": "m_429m", "from": "owner@example.com", "text": "body", "attachments": [{"attachment_id": "a_429m", "filename": "f.pdf"}]}))
                }))
                .route("/v0/inboxes/inb_o/messages/m_429m/attachments/a_429m", get(|| async { axum::http::StatusCode::TOO_MANY_REQUESTS }))
                .route("/v0/inboxes/inb_o/messages/m_403m", get(|| async {
                    Json(json!({"message_id": "m_403m", "from": "owner@example.com", "text": "body 403", "attachments": [{"attachment_id": "a_403m", "filename": "f.pdf"}]}))
                }))
                .route("/v0/inboxes/inb_o/messages/m_403m/attachments/a_403m", get(|| async { axum::http::StatusCode::FORBIDDEN }))
                .route("/v0/inboxes/inb_o/messages/m_429d", get(|| async {
                    Json(json!({"message_id": "m_429d", "from": "owner@example.com", "text": "body", "attachments": [{"attachment_id": "a_429d", "filename": "f.pdf"}]}))
                }))
                .route("/v0/inboxes/inb_o/messages/m_429d/attachments/a_429d", get({
                    let b = dlb26.clone();
                    move || async move {
                        let base = b.lock().unwrap().clone();
                        Json(json!({"attachment_id": "a_429d", "size": 5, "download_url": format!("{base}/dl/429")}))
                    }
                }))
                .route("/dl/429", get(|| async { axum::http::StatusCode::TOO_MANY_REQUESTS }))
                .route("/v0/inboxes/inb_o/messages/m_exp", get(|| async {
                    Json(json!({"message_id": "m_exp", "from": "owner@example.com", "text": "body", "attachments": [{"attachment_id": "a_exp", "filename": "ok.txt"}]}))
                }))
                .route("/v0/inboxes/inb_o/messages/m_exp/attachments/a_exp", get({
                    let b = dlb26.clone();
                    let sr = sr.clone();
                    move || async move {
                        let n = sr.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let base = b.lock().unwrap().clone();
                        let path = if n == 0 { "/dl/expired" } else { "/dl/fresh" };
                        Json(json!({"attachment_id": "a_exp", "size": 5, "download_url": format!("{base}{path}")}))
                    }
                }))
                .route("/dl/expired", get(|| async { axum::http::StatusCode::FORBIDDEN }))
                .route("/dl/fresh", get(|| async { b"fresh".as_slice() })),
        ).await;
        let out_base = format!("http://{att_out_addr}");
        *dl_base26.lock().unwrap() = out_base.clone();
        assert!(matches!(
            hydrate_agentmail_message(&http, &out_base, "k", "inb_o", &json!({"message_id": "m_429m", "from": "owner@example.com"}), true, true).await,
            Err(HydrateEmailError::InboxOutage(_))
        ));
        assert!(matches!(
            hydrate_agentmail_message(&http, &out_base, "k", "inb_o", &json!({"message_id": "m_429d", "from": "owner@example.com"}), true, true).await,
            Err(HydrateEmailError::InboxOutage(_))
), "download 429 must be InboxOutage, never burning per-item retries");
        assert!(matches!(
            hydrate_agentmail_message(&http, &out_base, "k", "inb_o", &json!({"message_id": "m_403m", "from": "owner@example.com"}), true, false).await,
            Err(HydrateEmailError::Transient(_))
), "per-attachment metadata 403 must be per-item Transient, not InboxOutage");
        let deg_403 = hydrate_agentmail_message(&http, &out_base, "k", "inb_o", &json!({"message_id": "m_403m", "from": "owner@example.com"}), true, true).await.unwrap();
        assert_eq!(deg_403["text"], "body 403");
        assert!(deg_403["attachments"][0]["download_error"].as_str().is_some());
        let refreshed_ok = hydrate_agentmail_message(&http, &out_base, "k", "inb_o", &json!({"message_id": "m_exp", "from": "owner@example.com"}), true, false).await.unwrap();
        assert_eq!(refreshed_ok["attachments"][0]["content"], base64::engine::general_purpose::STANDARD.encode(b"fresh"));
        assert_eq!(signed_refreshes.load(std::sync::atomic::Ordering::SeqCst), 2, "expired signed URL must refresh metadata once");

        // Email identity parity, undated control rejection, and tenant-scoped failure regressions:
        // (1) Dated ID-less webhook WITH `svix-id` produces the EXACT same `email-fp:` as the poller!
        let dated_wh = parse_email_envelope(&idless, "yori@example.com");
        assert_eq!(
            canonical_email_identity(&dated_wh, Some("yori@example.com"), Some("svix_dated_9")),
            canonical_email_identity(&dated_wh, None, None),
            "dated ID-less webhook with delivery header must match poller email-fp: identity"
        );
        // (2) Legacy poller fixture for subject+control body (`Subject: Re: travel\n\nApprove`).
        let ctrl_8f = json!({"from": "alex@example.com", "to": "yori@example.com", "subject": "Re: travel", "text": "Approve"});
        let env_ctrl_8f = parse_email_envelope(&ctrl_8f, "yori@example.com");
        assert_eq!(
            legacy_email_fp_v2_from_raw(&ctrl_8f, &env_ctrl_8f),
            "email-fp:10f3994c32d6a45875b96ab2fd4b85b4",
            "legacy poller fingerprint must match pre-control-parsing text"
        );
        // (3) Undated ID-less destructive controls (`cancel reminder`, `undo`) reject cleanly without executing!
        for cmd_text in ["cancel reminder dentist", "undo"] {
            let undated_cmd = json!({"from": "owner@example.com", "to": "yori@example.com", "subject": cmd_text, "text": "", "dmarc": "pass"});
            let env_uc = parse_email_envelope(&undated_cmd, "yori@example.com");
            let mut uc_msg = parse_webhook_from_envelope(&undated_cmd, &env_uc, DEFAULT_TENANT).unwrap();
            let crate::db::IntakeOutcome::Duplicate(uc_row) = admit_inbound_email_with_identity(&db, &cfg, &mut uc_msg, &canonical_email_identity(&env_uc, None, None), false).unwrap() else {
                panic!("undated control {cmd_text:?} must not spawn execution");
            };
            assert_eq!((uc_row.admission_state.as_str(), uc_row.result_status.as_deref()), ("rejected", Some("ambiguous_undated_control")));
        }
        // (4) Incomplete metadata-only summaries defer ONLY when
        //     a real poller can hydrate them (`default` with AgentMail polling); unpolled tenants (`ten_b27`)
        //     MUST record a durable non-executing failure row instead of silently dropping mail!
        {
            let conn = db.lock().unwrap();
            conn.execute(
                "INSERT INTO tenants(id,slug,kageha_url,kageha_token,timezone,quiet_start,quiet_end,status,created_at) VALUES('ten_b27','ten_b27','http://127.0.0.1:1','t','UTC',22,8,'active',1000)",
                [],
            ).unwrap();
        }
        let meta_only_wh = json!({"message_id": "<meta-only-27@host>", "from": "bob@example.com", "subject": "Pending hydration", "dmarc": "pass"});
        let env_meta27 = parse_email_envelope(&meta_only_wh, "own:ten_b27");
        assert!(is_incomplete_email_summary(&env_meta27), "metadata-only summary with subject must be classified incomplete");
        let meta_email_id = json!({"data": {"email_id": "em_29", "from": "bob@example.com", "subject": "Alt ID summary"}});
        assert!(is_incomplete_email_summary(&parse_email_envelope(&meta_email_id, "yori@example.com")), "data.email_id without body must be incomplete");
        let meta_empty_att = json!({"message_id": "<att-empty-29@host>", "from": "bob@example.com", "subject": "Files", "attachments": [{"filename": "a.pdf", "size": 100}]});
        assert!(is_incomplete_email_summary(&parse_email_envelope(&meta_empty_att, "yori@example.com")), "content-less attachment descriptors must be incomplete");
        let polled_cfg = EmailConfig { enabled: true, poll: true, provider: "agentmail".into(), api_key: Some("k".into()), inbox_id: Some("inb".into()), agent_email: "yori@example.com".into(), ..Default::default() };
        // Before poller initializes activation cursor, `can_poller_hydrate_email` MUST return false!
        assert!(!can_poller_hydrate_email(&db, DEFAULT_TENANT, &polled_cfg, &env_meta27), "uninitialized poller must not defer summary");
        let _ = load_or_init_email_cursors(&db, "inb", t0).unwrap();
        let env_meta_default = parse_email_envelope(&meta_only_wh, "yori@example.com");
        assert!(can_poller_hydrate_email(&db, DEFAULT_TENANT, &polled_cfg, &env_meta_default));
        assert!(!can_poller_hydrate_email(&db, DEFAULT_TENANT, &polled_cfg, &env_meta27), "env targeting own:ten_b27 must NOT match yori@example.com poller");
        let pre_act_env = parse_email_envelope(&json!({"message_id": "<old-29@host>", "from": "bob@example.com", "timestamp": t0 - 60_000}), "yori@example.com");
        assert!(!can_poller_hydrate_email(&db, DEFAULT_TENANT, &polled_cfg, &pre_act_env), "pre-activation summary must not defer to poller");
        assert!(!can_poller_hydrate_email(&db, "ten_b27", &polled_cfg, &env_meta27), "non-default tenants have no background poller");
        assert!(!can_poller_hydrate_email(&db, DEFAULT_TENANT, &EmailConfig { poll: false, ..polled_cfg.clone() }, &env_meta27));
        assert!(!can_poller_hydrate_email(&db, DEFAULT_TENANT, &EmailConfig { provider: "resend".into(), ..polled_cfg }, &env_meta27));
        // Durable failure row when NO poller exists (`ten_b27`):
        record_unusable_webhook_email(&db, &cfg, &meta_only_wh, &env_meta27, "ten_b27", "own:ten_b27", None).unwrap();
        let meta_row_b27 = crate::db::find_inbound_by_event(&db.lock().unwrap(), "ten_b27", "email", "own:ten_b27", "bob@example.com", "<meta-only-27@host>").unwrap().expect("unpolled tenant must get durable failed row");
        assert_eq!((meta_row_b27.admission_state.as_str(), meta_row_b27.result_status.as_deref()), ("finished", Some("failed")));
        let img_b27 = json!({"message_id": "<img-b27@host>", "from": "bob@example.com", "text": "", "html": "<div style=\"background-image:url(cid:1)\"></div>", "dmarc": "pass"});
        let env_img_b27 = parse_email_envelope(&img_b27, "own:ten_b27");
        assert!(!has_consumable_email_content_env(&env_img_b27, true, false), "CSS background-image HTML must NOT pass as empty wrapper");
        record_unusable_webhook_email(&db, &cfg, &img_b27, &env_img_b27, "ten_b27", "own:ten_b27", None).unwrap();
        assert!(crate::db::find_inbound_by_event(&db.lock().unwrap(), "ten_b27", "email", "own:ten_b27", "bob@example.com", "<img-b27@host>").unwrap().is_some(), "unusable webhook email must record under pinned tenant ten_b27");
        assert!(crate::db::find_inbound_by_event(&db.lock().unwrap(), DEFAULT_TENANT, "email", "own:ten_b27", "bob@example.com", "<img-b27@host>").unwrap().is_none(), "must NOT leak into default tenant");
        // (5) Authenticated ID-less poll summary with empty HTML wrapper & subject passes `fetch_agentmail_full_message`!
        assert!(fetch_agentmail_full_message(&http, &base, "k", "inb1", &gmail_empty_stop).await.is_ok(), "authenticated ID-less empty-HTML subject-only summary must pass hydration");
        // Email backfill cursor, empty address, and attachment-validation regressions:
        let wrapped_p31 = json!({
            "id": "ev_outer_31",
            "data": {
                "email_id": "em_inner_31",
                "from": "bob@example.com",
                "headers": {"Message-ID": "<real-msg-31@host>"},
                "text": "hello"
            }
        });
        let env_wrapped_p31 = parse_email_envelope(&wrapped_p31, "yori@example.com");
        assert_eq!(env_wrapped_p31.provider_msg_id.as_deref(), Some("<real-msg-31@host>"), "provider_msg_id must ignore data.email_id/payload.id and prefer Message-ID header");
        assert_eq!(env_wrapped_p31.delivery_event_id.as_deref(), Some("ev_outer_31"), "delivery_event_id must keep envelope event ID");
        let bad_att_env = parse_email_envelope(&json!({
            "message_id": "<bad-att-31@host>",
            "from": "bob@example.com",
            "subject": "Files",
            "attachments": [{"filename": "a.pdf", "content_type": "application/pdf", "content": "!!!not-base64!!!"}]
        }), "yori@example.com");
        assert!(is_incomplete_email_summary(&bad_att_env), "invalid base64 attachment content must stay incomplete");
        let good_att_env = parse_email_envelope(&json!({
            "message_id": "<good-att-31@host>",
            "from": "bob@example.com",
            "subject": "Files",
            "attachments": [{"filename": "a.pdf", "content_type": "application/pdf", "content": base64::engine::general_purpose::STANDARD.encode(b"pdf-bytes")}]
        }), "yori@example.com");
        assert!(!is_incomplete_email_summary(&good_att_env), "valid bounded base64 attachment satisfies completeness");
        let cfg_inbox_a = EmailConfig {
            enabled: true, poll: true, provider: "agentmail".into(),
            api_key: Some("k".into()), inbox_id: Some("inb".into()), agent_email: "inbox-a@example.com".into(),
            ..Default::default()
        };
        let env_inbox_b = parse_email_envelope(&json!({"message_id": "<other-inb-31@host>", "from": "bob@example.com", "to": "inbox-b@example.com"}), "inbox-b@example.com");
        assert!(!can_poller_hydrate_email(&db, DEFAULT_TENANT, &cfg_inbox_a, &env_inbox_b), "mismatched to_addr must not defer to another inbox's poller");
        let cfg_empty_addr = EmailConfig { agent_email: String::new(), ..cfg_inbox_a };
        assert!(!can_poller_hydrate_email(&db, DEFAULT_TENANT, &cfg_empty_addr, &env_inbox_b), "empty agent_email must NOT wildcard-match an explicit to_addr");
        assert!(!has_consumable_email_content_env(&bad_att_env, false, false), "invalid base64 attachment must NOT satisfy poller completeness");
        assert!(has_consumable_email_content_env(&good_att_env, false, false), "valid base64 attachment satisfies poller completeness");
        // Attachment-only AgentMail descriptor passes pre-hydration check!
        let att_only_desc_env = parse_email_envelope(&json!({
            "message_id": "<att-only-33@host>", "from": "bob@example.com", "dmarc": "pass",
            "attachments": [{"attachment_id": "att_33", "filename": "doc.pdf", "content_type": "application/pdf"}]
        }), "yori@example.com");
        assert!(!has_consumable_email_content_env(&att_only_desc_env, true, false), "unhydrated descriptor must NOT bypass strict post-hydration check");
        assert!(has_consumable_email_content_env(&att_only_desc_env, true, true), "unhydrated descriptor MUST pass pre-hydration check so attachment downloads run");
        // Tenant-scoped settlement check: `meta_row_b27` lives in `ten_b27`, NOT `DEFAULT_TENANT`.
        assert!(email_event_already_settled(&db, "ten_b27", "own:ten_b27", "bob@example.com", &["<meta-only-27@host>"], None));
        assert!(!email_event_already_settled(&db, DEFAULT_TENANT, "own:ten_b27", "bob@example.com", &["<meta-only-27@host>"], None), "settlement lookup must be tenant-scoped");
        // Attachment-stage transient errors bump failure count,
        // settle durably on exhaustion, and `InboxOutage` breaks without burning retries.
        let env_att36 = parse_email_envelope(&json!({"message_id": "<att-ex-36@host>", "from": "bob@example.com", "to": "yori@example.com", "subject": "Report"}), "yori@example.com");
        let id_att36 = canonical_email_identity(&env_att36, None, None);
        let mut seen36 = std::collections::VecDeque::new();
        assert_eq!(handle_email_hydrate_err(&db, &cfg, "inb36", "p36", &id_att36, &env_att36, &mut seen36, "default:p36".into(), HydrateEmailError::InboxOutage("429".into()), 3, t0), HydrateErrAction::Break);
        assert_eq!(get_email_hydrate_failures(&db, "inb36", "p36").unwrap(), 0);
        for _ in 0..2 {
            assert_eq!(handle_email_hydrate_err(&db, &cfg, "inb36", "p36", &id_att36, &env_att36, &mut seen36, "default:p36".into(), HydrateEmailError::Transient("attachment download HTTP 500".into()), 3, t0), HydrateErrAction::ContinueRetry);
        }
        assert_eq!(handle_email_hydrate_err(&db, &cfg, "inb36", "p36", &id_att36, &env_att36, &mut seen36, "default:p36".into(), HydrateEmailError::Transient("attachment download HTTP 500".into()), 3, t0), HydrateErrAction::ContinueSettled);
        assert!(seen36.iter().any(|s| s == "default:p36"));
        assert_eq!(get_email_hydrate_failures(&db, "inb36", "p36").unwrap(), 0);
        let row36 = crate::db::find_inbound_by_event(&db.lock().unwrap(), DEFAULT_TENANT, "email", "yori@example.com", "bob@example.com", "<att-ex-36@host>").unwrap().expect("exhausted attachment must settle durably");
        assert_eq!((row36.admission_state.as_str(), row36.result_status.as_deref()), ("finished", Some("failed")));
    }
}
