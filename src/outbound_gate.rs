use crate::channels::{ChannelCircuitBreaker, CircuitKey, CircuitPermit, MAX_RETRY_AFTER_MS};
use crate::config::policy;
use crate::db::{self, cached_sql, map_outbox, now_ms, OutboxRow, Tenant, OUTBOX_SELECT_COLS};
use crate::kageha::NotificationDisposition::{self, Expired, Superseded, Unknown, Valid};
use jiff::{tz::TimeZone, Timestamp};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

pub const ONE_HOUR_MS: i64 = 60 * 60 * 1000;
pub const STALE_REMINDER_MS: i64 = 2 * 60 * 60 * 1000; // >2h overdue => honest missed notice
pub const EXPIRED_PROACTIVE_MS: i64 = 24 * 60 * 60 * 1000; // >24h overdue => suppress
pub const DECISION_FRESH_MS: i64 = 20 * 60 * 1000; // owner engaged within 20m => deliver approval/question live

const COALESCE_PREFIX: &str = "While you were quiet";
const COALESCE_MAX_SIBLINGS: usize = 7; // bundle <= 8 rows
const COALESCE_CANDIDATE_WINDOW: usize = 32; // bounded candidate pool for submodular facility-location selection
const COALESCE_LINE_CHARS: usize = 140;

/// Maps the authoritative `delivery_state` to the legacy `outbox.status` column via one helper.
pub fn legacy_status_for(delivery_state: &str) -> &'static str {
    match delivery_state {
        "sending" => "claimed",
        "accepted" | "delivered" => "sent",
        "unconfirmed" => "unconfirmed",
        "held" => "held",
        "cancelled" => "cancelled",
        "suppressed" => "suppressed",
        "failed" => "failed",
        _ => "queued",
    }
}

#[cfg(test)]
pub(crate) fn approval_dedupe_key(tenant_id: &str, approval_id: &str, revision: Option<i64>) -> String {
    match revision { Some(rev) => format!("approval_r:{tenant_id}:{rev}:{approval_id}"), None => format!("approval:{tenant_id}:{approval_id}") }
}

pub(crate) fn approval_dedupe_key_scoped(tenant_id: &str, session_id: &str, approval_id: &str, revision: Option<i64>) -> String {
    let sid = session_id.trim();
    match (sid.is_empty(), revision) {
        (false, Some(rev)) => format!("approval_rs:{tenant_id}:{rev}:{sid}:{approval_id}"),
        (false, None) => format!("approval_s:{tenant_id}:{sid}:{approval_id}"),
        (true, Some(rev)) => format!("approval_r:{tenant_id}:{rev}:{approval_id}"),
        (true, None) => format!("approval:{tenant_id}:{approval_id}"),
    }
}

pub(crate) fn question_dedupe_key_scoped(tenant_id: &str, session_id: &str, question_id: &str) -> String {
    let sid = session_id.trim();
    if sid.is_empty() { format!("q:{tenant_id}:{question_id}") } else { format!("qs:{tenant_id}:{sid}:{question_id}") }
}

fn strip_scoped<'a>(s: &'a str, tag: &str, scope: &str) -> Option<&'a str> {
    s.strip_prefix(tag)?.strip_prefix(':')?.strip_prefix(scope)?.strip_prefix(':')
}

fn valid_decision_id(id: &str) -> Option<&str> {
    (!matches!(id.trim(), "" | "pending")).then_some(id)
}

pub(crate) enum QuestionKeyParse<'a> {
    NonQuestion,
    ParkedPending { occ: Option<&'a str> },
    Malformed,
    Exact { session_id: Option<&'a str>, question_id: &'a str },
}

/// Single shared question dedupe-key parser used by both `outbound_gate::decision_ref` and `db::quoted_question_ref`.
pub(crate) fn parse_question_dedupe_key<'a>(
    raw_key: &'a str, tenant_id: &str, thread_id: Option<&str>,
) -> QuestionKeyParse<'a> {
    let key = base_part_dedupe_key(raw_key);
    if key.starts_with("handoff:") || key.starts_with("secret:") || key.starts_with("secret-blocked:") || key.starts_with("apr-stale:") {
        return QuestionKeyParse::NonQuestion;
    }
    let (sid, qid) = if let Some((s, q)) = strip_scoped(key, "qs", tenant_id).and_then(|r| r.split_once(':')) {
        if s.is_empty() { return QuestionKeyParse::Malformed; }
        (Some(s), q)
    } else if let Some(q) = strip_scoped(key, "q", tenant_id) {
        (None, q)
    } else if let Some((t, q)) = strip_scoped(key, "wait", tenant_id).and_then(|r| r.split_once(':')) {
        if thread_id.is_some_and(|expected| expected != t) {
            return QuestionKeyParse::Malformed;
        }
        if let Some(occ) = q.strip_prefix("pending:").map(str::trim).filter(|s| !s.is_empty()) {
            return QuestionKeyParse::ParkedPending { occ: Some(occ) };
        }
        (None, q)
    } else {
        return QuestionKeyParse::Malformed;
    };
    let qid = qid.trim();
    if qid.is_empty() {
        QuestionKeyParse::Malformed
    } else if qid == "pending" {
        QuestionKeyParse::ParkedPending { occ: None }
    } else {
        QuestionKeyParse::Exact { session_id: sid, question_id: qid }
    }
}

pub(crate) fn stale_approval_dedupe_key(tenant_id: &str, session_id: &str, approval_id: &str, revision: Option<i64>) -> String {
    format!("apr-stale:{tenant_id}:{session_id}:{approval_id}:{}", revision.unwrap_or(0))
}

fn parse_stale_approval_key<'a>(raw_key: &'a str, tenant_id: &str) -> Option<(&'a str, &'a str, i64)> {
    let rest = strip_scoped(base_part_dedupe_key(raw_key), "apr-stale", tenant_id)?;
    let (sid, rem) = rest.split_once(':')?;
    let (aid, rev_s) = rem.rsplit_once(':')?;
    (!sid.is_empty() && !aid.is_empty()).then_some((sid, aid, rev_s.parse().ok()?))
}

pub(crate) fn is_approval_dedupe_key(raw_key: &str) -> bool {
    let key = base_part_dedupe_key(raw_key);
    key.starts_with("approval:") || key.starts_with("approval_r:")
        || key.starts_with("approval_s:") || key.starts_with("approval_rs:")
        || key.starts_with("apr-stale:")
}

pub(crate) fn parse_handoff_dedupe_key<'a>(raw_key: &'a str, tenant_id: &str, thread_id: Option<&str>) -> Option<(&'static str, &'a str)> {
    let key = base_part_dedupe_key(raw_key);
    for (prefix, kind) in [("secret", "secret_handoff"), ("handoff", "browser_handoff")] {
        if let Some((t, did)) = strip_scoped(key, prefix, tenant_id).and_then(|r| r.split_once(':')) {
            if thread_id.is_none_or(|exp| exp == t) {
                return valid_decision_id(did).map(|id| (kind, id));
            }
        }
    }
    None
}

pub(crate) fn approval_ref(row: &OutboxRow) -> Option<(&str, Option<i64>)> {
    if row.category != "approval" { return None; }
    let key = base_part_dedupe_key(row.dedupe_key.as_deref()?);
    if let Some((rev_s, rest)) = strip_scoped(key, "approval_rs", &row.tenant_id).and_then(|r| r.split_once(':')) {
        let (sid, id) = rest.split_once(':')?;
        return (!sid.is_empty()).then_some((valid_decision_id(id)?, Some(rev_s.parse().ok()?)));
    }
    if let Some((sid, id)) = strip_scoped(key, "approval_s", &row.tenant_id).and_then(|r| r.split_once(':')) {
        return (!sid.is_empty()).then_some((valid_decision_id(id)?, None));
    }
    if let Some((rev_s, id)) = strip_scoped(key, "approval_r", &row.tenant_id).and_then(|r| r.split_once(':')) {
        return Some((valid_decision_id(id)?, Some(rev_s.parse().ok()?)));
    }
    strip_scoped(key, "approval", &row.tenant_id).and_then(valid_decision_id).map(|id| (id, None))
}

/// One-Integer 4-bit Outbox Fence ranks (`fence = (epoch << 4) | rank`).
pub const FENCE_HELD_UNDO: i64 = 0;
pub const FENCE_QUEUED: i64 = 1;
pub const FENCE_CLAIMED: i64 = 2;
pub const FENCE_HELD_AUTH: i64 = 3;
pub const FENCE_UNCONFIRMED: i64 = 5;
pub const FENCE_ACCEPTED: i64 = 6;
pub const FENCE_FAILED: i64 = 7;
pub const FENCE_CANCELLED: i64 = 8;
pub const FENCE_DELIVERED: i64 = 9;

#[inline]
fn initial_fence(delivery_state: &str, suppression_reason: Option<&str>) -> i64 {
    match (delivery_state, suppression_reason) {
        ("held", Some("held_undo")) => FENCE_HELD_UNDO,
        ("held", _) => FENCE_HELD_AUTH,
        ("suppressed" | "cancelled", _) => FENCE_CANCELLED,
        ("failed", _) => FENCE_FAILED,
        _ => FENCE_QUEUED,
    }
}

/// Shared dedupe + insert helper for both held and gated outbox rows.
fn insert_outbox_row(
    conn: &Connection, req: &OutboundRequest<'_>, meta: &DeliveryMeta<'_>,
    state: (&str, Option<&str>, i64, i64), now_millis: i64,
) -> rusqlite::Result<Option<OutboxRow>> {
    let (delivery_state, suppression_reason, next_attempt_at, undo_served_ms) = state;
    let id = format!("out_{}", uuid::Uuid::new_v4().simple());
    let provider_request_key = format!("yori-{id}");
    let media_json = serde_json::to_string(req.media).unwrap_or_else(|_| "[]".into());
    let fence = initial_fence(delivery_state, suppression_reason);
    let mut stmt = cached_sql!(
        conn,
        "INSERT INTO outbox(
            id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json,
            status, suppression_reason, attempts, next_attempt_at, created_at,
            result_ref, part_index, provider_request_key, delivery_state, source_due_at, notification_created_at,
            destination_link_id, provider_account, message_id, responsibility_id, responsibility_revision, expires_at, fence, undo_served_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27)
         ON CONFLICT(tenant_id, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING RETURNING {OUTBOX_SELECT_COLS}"
    )?;
    stmt.query_row(
        params![
            id, req.tenant.id, req.channel_id, req.peer_id, req.thread_id, req.category.as_str(),
            req.dedupe_key, req.body, media_json, legacy_status_for(delivery_state), suppression_reason, next_attempt_at,
            now_millis, meta.result_ref, meta.part_index, provider_request_key, delivery_state,
            req.source_due_at, meta.notification_created_at, meta.destination_link_id, meta.provider_account, meta.message_id,
            meta.responsibility_id, meta.responsibility_revision, meta.expires_at, fence, undo_served_ms,
        ],
        map_outbox,
    ).optional()
}

#[derive(Debug, Clone, Default)]
pub struct DeliveryMeta<'a> {
    pub hold_reason: Option<&'a str>,
    pub message_id: Option<&'a str>,
    pub result_ref: Option<&'a str>,
    pub part_index: i64,
    pub notification_created_at: Option<i64>,
    pub responsibility_id: Option<&'a str>,
    pub responsibility_revision: Option<i64>,
    pub expires_at: Option<i64>,
    pub destination_link_id: Option<&'a str>,
    pub provider_account: &'a str,
    pub allow_undo_hold: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageCategory {
    Reply, Approval, Question, Reminder, Event, Digest, VerifyReply, VoiceCall,
}

impl MessageCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reply => "reply", Self::Approval => "approval", Self::Question => "question",
            Self::Reminder => "reminder", Self::Event => "event", Self::Digest => "digest",
            Self::VerifyReply => "verify_reply", Self::VoiceCall => "voice_call",
        }
    }

    pub fn from_db(value: &str) -> rusqlite::Result<Self> {
        use MessageCategory::*;
        [Reply, Approval, Question, Reminder, Event, Digest, VerifyReply, VoiceCall]
            .into_iter().find(|c| c.as_str() == value).ok_or(rusqlite::Error::InvalidQuery)
    }

    pub fn is_proactive(self) -> bool {
        matches!(self, Self::Reminder | Self::Event | Self::Digest | Self::VoiceCall)
    }

    pub fn is_decision(self) -> bool {
        matches!(self, Self::Approval | Self::Question)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateDecision {
    Allow,
    Defer { next_attempt_at: i64, reason: &'static str },
    Suppress { reason: &'static str },
}

pub fn local_hour(now_millis: i64, timezone: &str) -> u8 {
    let ts = Timestamp::from_millisecond(now_millis).unwrap_or_else(|_| Timestamp::now());
    let tz = TimeZone::get(timezone).unwrap_or(TimeZone::UTC);
    tz.to_datetime(ts).hour() as u8
}

pub fn in_quiet_hours(now_millis: i64, timezone: &str, quiet_start: u8, quiet_end: u8) -> bool {
    if quiet_start == quiet_end { return false; }
    let h = local_hour(now_millis, timezone);
    (h >= quiet_start) ^ (h >= quiet_end) ^ (quiet_start > quiet_end)
}

/// Exact UTC millisecond when local civil time first leaves `[quiet_start, quiet_end)`,
/// resolving DST fall-back folds to the later occurrence so quiet hours never reopen midway.
pub fn next_quiet_exit_ms(now_millis: i64, timezone: &str, quiet_start: u8, quiet_end: u8) -> i64 {
    if !in_quiet_hours(now_millis, timezone, quiet_start, quiet_end) { return now_millis; }
    let ts = Timestamp::from_millisecond(now_millis).unwrap_or_else(|_| Timestamp::now());
    let tz = TimeZone::get(timezone).unwrap_or(TimeZone::UTC);
    let local = tz.to_datetime(ts);
    let mut date = local.date();
    if local.hour() as u8 >= quiet_end {
        date = date.tomorrow().unwrap_or(date);
    }
    let exit_dt = date.at(quiet_end.min(23) as i8, 0, 0, 0);
    // In a fall-back fold choose the later instant; in a spring-forward gap `later()` resolves after the gap.
    let ts_ms = tz.to_ambiguous_timestamp(exit_dt).later().ok().map(|t| t.as_millisecond());
    ts_ms.filter(|&t| t > now_millis).unwrap_or(now_millis.saturating_add(15 * 60 * 1000))
}

/// Conservative active proactive occupancy: accepted dispatches + in-flight `sending` + `unconfirmed`
/// external sends within the rolling 1h window (Conservation Law of Attention).
pub fn count_recent_proactive(
    conn: &Connection, tenant_id: &str, channel_id: &str, now_millis: i64,
) -> rusqlite::Result<usize> {
    let cutoff = now_millis.saturating_sub(ONE_HOUR_MS);
    let count: i64 = conn
        .prepare_cached(
            "SELECT (SELECT COUNT(*) FROM outbound_policy_log
                      WHERE tenant_id=?1 AND channel_id=?2 AND dispatched_at >= ?3)
                  + (SELECT COUNT(*) FROM outbox WHERE tenant_id=?1 AND channel_id=?2
                      AND category IN ('reminder','event','digest','voice_call')
                      AND (delivery_state='sending' OR (delivery_state='unconfirmed' AND next_attempt_at >= ?3)))",
        )?
        .query_row(params![tenant_id, channel_id, cutoff], |r| r.get(0))?;
    Ok(count.max(0) as usize)
}

/// Exact Order-Statistic Release Frontier `r_(C)` for rolling cap `C = min(3, cap)`.
fn next_cap_release_ms(
    conn: &Connection, tenant_id: &str, channel_id: &str, cap: usize, now_millis: i64,
) -> rusqlite::Result<i64> {
    if cap == 0 { return Ok(now_millis.saturating_add(15 * 60 * 1000)); }
    let cutoff = now_millis.saturating_sub(ONE_HOUR_MS);
    let mut releases = Vec::<i64>::with_capacity(6);
    {
        let mut s = conn.prepare_cached(
            "SELECT dispatched_at FROM outbound_policy_log
             WHERE tenant_id=?1 AND channel_id=?2 AND dispatched_at >= ?3
             ORDER BY dispatched_at DESC LIMIT 3",
        )?;
        for r in s.query_map(params![tenant_id, channel_id, cutoff], |r| r.get::<_, i64>(0))? {
            releases.push(r?.saturating_add(ONE_HOUR_MS).saturating_add(1));
        }
    }
    {
        let mut s = conn.prepare_cached(
            "SELECT CASE delivery_state WHEN 'sending' THEN ?4 ELSE next_attempt_at + ?5 END AS rel
             FROM outbox
             WHERE tenant_id=?1 AND channel_id=?2
               AND category IN ('reminder','event','digest','voice_call')
               AND (delivery_state='sending' OR (delivery_state='unconfirmed' AND next_attempt_at >= ?3))
             ORDER BY rel DESC LIMIT 3",
        )?;
        let send_rel = now_millis.saturating_add(30_000);
        let unc_off = ONE_HOUR_MS.saturating_add(1);
        for r in s.query_map(params![tenant_id, channel_id, cutoff, send_rel, unc_off], |r| r.get::<_, i64>(0))? {
            releases.push(r?);
        }
    }
    if releases.len() < cap { return Ok(now_millis); }
    releases.sort_unstable_by(|a, b| b.cmp(a));
    Ok(releases[cap - 1].max(now_millis.saturating_add(1)))
}

pub fn evaluate_policy(
    conn: &Connection, tenant: &Tenant, channel_id: &str, category: MessageCategory,
    source_due_at: Option<i64>, proactive_cap_per_hour: usize, now_millis: i64,
) -> rusqlite::Result<GateDecision> {
    if !category.is_proactive() { return Ok(GateDecision::Allow); }
    if source_due_at.is_some_and(|due_at| now_millis.saturating_sub(due_at) > EXPIRED_PROACTIVE_MS) {
        return Ok(GateDecision::Suppress { reason: "expired_over_24h" });
    }
    if in_quiet_hours(now_millis, &tenant.timezone, tenant.quiet_start, tenant.quiet_end) {
        let exit = next_quiet_exit_ms(now_millis, &tenant.timezone, tenant.quiet_start, tenant.quiet_end);
        return Ok(GateDecision::Defer { next_attempt_at: exit, reason: "quiet_hours" });
    }
    let cap = proactive_cap_per_hour.min(3);
    if count_recent_proactive(conn, &tenant.id, channel_id, now_millis)? >= cap {
        let cap_at = next_cap_release_ms(conn, &tenant.id, channel_id, cap, now_millis)?;
        let wake = next_quiet_exit_ms(cap_at, &tenant.timezone, tenant.quiet_start, tenant.quiet_end);
        return Ok(GateDecision::Defer { next_attempt_at: wake, reason: "proactive_hourly_cap" });
    }
    Ok(GateDecision::Allow)
}

#[derive(Debug, Clone)]
pub struct OutboundRequest<'a> {
    pub tenant: &'a Tenant,
    pub channel_id: &'a str,
    pub peer_id: &'a str,
    pub thread_id: Option<&'a str>,
    pub category: MessageCategory,
    pub dedupe_key: Option<&'a str>,
    pub body: &'a str,
    pub media: &'a [Value],
    pub source_due_at: Option<i64>,
    pub proactive_cap_per_hour: usize,
}

pub(crate) type ReplyPart<'a> = (Option<String>, &'a str, &'a [Value]);

/// Provider-aware physical message planner shared by interactive replies and proactive sends:
/// combines text + media ONLY when a single physical provider API call delivers both, and splits
/// excess attachments into separate gated rows so neither the 3/hr cap nor file delivery is bypassed.
pub(crate) fn plan_provider_parts<'a>(
    channel_id: &str,
    chunks: &'a [String],
    media: &'a [Value],
    mut next_dedupe: impl FnMut(usize) -> Option<String>,
) -> Vec<ReplyPart<'a>> {
    let mut parts: Vec<ReplyPart<'a>> = Vec::new();
    let inline_count = if chunks.is_empty() {
        0
    } else {
        match channel_id {
            "desk" | "web_push" => media.len(),
            "email" => media.len().min(crate::channels::email::MAX_ATTACHMENTS),
            "linq" | "twilio_sms" | "twilio_whatsapp" if media.len() == 1 => 1,
            _ => 0,
        }
    };
    for (idx, chunk) in chunks.iter().enumerate() {
        let m = if inline_count > 0 && idx + 1 == chunks.len() { &media[..inline_count] } else { &[] };
        parts.push((next_dedupe(idx), chunk.as_str(), m));
    }
    let remaining = &media[inline_count..];
    if !remaining.is_empty() {
        let batch = if matches!(channel_id, "desk" | "web_push") {
            remaining.len()
        } else if channel_id == "email" {
            crate::channels::email::MAX_ATTACHMENTS
        } else {
            1
        };
        for items in remaining.chunks(batch) {
            parts.push((next_dedupe(parts.len()), "", items));
        }
    }
    parts
}

/// Shared destination compatibility step for both interactive replies and proactive notifications:
/// converts URL-only attachments to body links on local-file-only or HTTPS-only transports, preserves
/// external HTTPS URLs on Linq while claiming Desk Files ONLY for blob-backed items, and adds a
/// Personal Desk pointer for Web Push so files never disappear silently or generate blank pushes.
pub(crate) fn prepare_destination_media(
    channel_id: &str,
    public_url: &str,
    linq_is_local_test: bool,
    body: &mut String,
    media: Vec<Value>,
) -> Vec<Value> {
    if media.is_empty() {
        return media;
    }
    let append_url = |body: &mut String, item: &Value| {
        if let Some(url) = item["url"]
            .as_str()
            .map(str::trim)
            .filter(|u| (u.starts_with("https://") || u.starts_with("http://")) && !body.contains(*u))
        {
            if !body.is_empty() {
                body.push_str("\n\n");
            }
            body.push_str(url);
        }
    };
    match channel_id {
        "email" | "mac_imessage" | "whatsapp_qr" => media
            .into_iter()
            .filter(|item| {
                if item["local_path"].as_str().is_some_and(|s| !s.trim().is_empty()) {
                    return true;
                }
                append_url(body, item);
                false
            })
            .collect(),
        "telegram" => media
            .into_iter()
            .filter(|item| {
                let has_local = item["local_path"].as_str().is_some_and(|s| !s.trim().is_empty());
                let has_https = item["url"].as_str().map(str::trim).is_some_and(|u| u.starts_with("https://"));
                if has_local || has_https {
                    return true;
                }
                append_url(body, item);
                false
            })
            .collect(),
        "linq" if !linq_is_local_test => {
            let mut keep = Vec::new();
            let mut desk_backed = 0usize;
            for item in media {
                let url = item["url"].as_str().map(str::trim).unwrap_or("");
                if url.starts_with("https://") {
                    keep.push(item);
                } else if !public_url.starts_with("https://")
                    && item["token"].as_str().is_some_and(|s| !s.trim().is_empty())
                {
                    desk_backed += 1;
                } else {
                    append_url(body, &item);
                }
            }
            if desk_backed > 0 {
                if !body.is_empty() {
                    body.push_str("\n\n");
                }
                body.push_str(&format!(
                    "Saved {desk_backed} file(s) to Owner Desk -> Files (start an HTTPS tunnel in Channels to receive images & videos directly in iMessage)."
                ));
            }
            keep
        }
        "web_push" => {
            if !body.to_ascii_lowercase().contains("personal desk") {
                let note = format!("({} file(s) ready in Personal Desk)", media.len());
                if body.is_empty() {
                    body.push_str(&note);
                } else {
                    body.push_str("\n\n");
                    body.push_str(&note);
                }
            }
            media
        }
        _ => media,
    }
}

fn base_part_dedupe_key(key: &str) -> &str {
    key.rsplit_once(":part:")
        .filter(|(_, suffix)| !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()))
        .map(|(base, _)| base)
        .unwrap_or(key)
}

fn is_part_key_in_group(candidate: &str, base: &str, prefix: &str) -> bool {
    candidate == base
        || candidate
            .strip_prefix(prefix)
            .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
}

fn logical_group_rows(
    conn: &Connection,
    tenant_id: &str,
    row_id: &str,
    dedupe_key: Option<&str>,
) -> rusqlite::Result<Vec<(String, String, Option<String>)>> {
    let Some(key) = dedupe_key.map(str::trim).filter(|s| !s.is_empty()) else {
        return query_vec(
            conn,
            "SELECT id, delivery_state, suppression_reason FROM outbox WHERE tenant_id=?1 AND id=?2",
            params![tenant_id, row_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        );
    };
    let base = base_part_dedupe_key(key);
    let prefix = format!("{base}:part:");
    let rows = query_vec(
        conn,
        "SELECT id, delivery_state, suppression_reason, dedupe_key FROM outbox
         WHERE tenant_id=?1 AND (dedupe_key=?2 OR substr(dedupe_key, 1, length(?3)) = ?3)
         ORDER BY part_index ASC, rowid ASC",
        params![tenant_id, base, prefix],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<String>>(2)?, r.get::<_, Option<String>>(3)?)),
    )?;
    let mut out: Vec<(String, String, Option<String>)> = rows
        .into_iter()
        .filter(|(_, _, _, dk)| dk.as_deref().is_some_and(|k| is_part_key_in_group(k, base, &prefix)))
        .map(|(id, st, reason, _)| (id, st, reason))
        .collect();
    if !out.iter().any(|(id, _, _)| id == row_id) {
        if let Some(single) = conn
            .prepare_cached("SELECT id, delivery_state, suppression_reason FROM outbox WHERE tenant_id=?1 AND id=?2")?
            .query_row(params![tenant_id, row_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?
        {
            out.push(single);
        }
    }
    Ok(out)
}

fn aggregate_group_delivery_state(states: &[&str]) -> &'static str {
    if states.contains(&"failed") { "failed" }
    else if states.contains(&"unconfirmed") { "unconfirmed" }
    else if states.contains(&"held") { "held" }
    else if states.contains(&"sending") { "sending" }
    else if states.contains(&"queued") { "queued" }
    else if !states.is_empty() && states.iter().all(|s| *s == "delivered") { "delivered" }
    else if !states.is_empty() && states.iter().all(|s| matches!(*s, "delivered" | "accepted")) { "accepted" }
    else if states.contains(&"cancelled") { "cancelled" }
    else if states.contains(&"suppressed") { "suppressed" }
    else { "queued" }
}

fn sync_schedule_delivery_state(
    conn: &Connection,
    tenant_id: &str,
    row_id: &str,
    dedupe_key: Option<&str>,
    confirmed_at: Option<i64>,
) -> rusqlite::Result<()> {
    let group = logical_group_rows(conn, tenant_id, row_id, dedupe_key)?;
    if group.is_empty() {
        return Ok(());
    }
    let state_refs: Vec<&str> = group.iter().map(|(_, s, _)| s.as_str()).collect();
    let agg = aggregate_group_delivery_state(&state_refs);
    let delivered_ts = if agg == "delivered" { confirmed_at.unwrap_or_else(now_ms) } else { 0 };
    let mut stmt = conn.prepare_cached(
        "UPDATE schedule_deliveries
         SET delivery_state=?1, delivered_at=CASE WHEN ?1='delivered' THEN CASE WHEN delivered_at > 0 THEN delivered_at ELSE ?2 END ELSE 0 END
         WHERE tenant_id=?3 AND outbox_id=?4",
    )?;
    for (gid, _, _) in &group {
        stmt.execute(params![agg, delivered_ts, tenant_id, gid])?;
    }
    Ok(())
}

pub(crate) fn enqueue_parts(
    conn: &Connection, cfg: &crate::config::Config, tenant: &Tenant,
    destination: (&str, &str, Option<&str>), mut meta: DeliveryMeta<'_>,
    category: MessageCategory, parts: &[ReplyPart<'_>],
) -> Result<(), String> {
    let (channel_id, peer_id, thread_id) = destination;
    let now = now_ms();
    for (index, (key, body, media)) in parts.iter().enumerate() {
        meta.part_index = index as i64;
        let req = OutboundRequest {
            tenant, channel_id, peer_id, thread_id, category,
            dedupe_key: key.as_deref(), body, media, source_due_at: None,
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        };
        enqueue_gated_with_meta(conn, &req, &meta, now).map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
pub fn enqueue_gated(
    conn: &Connection,
    req: &OutboundRequest<'_>,
    now_millis: i64,
) -> rusqlite::Result<Option<OutboxRow>> {
    enqueue_gated_with_meta(conn, req, &DeliveryMeta::default(), now_millis)
}

fn decision_policy(
    conn: &Connection,
    tenant: &Tenant,
    channel_id: &str,
    thread_id: Option<&str>,
    now_millis: i64,
) -> rusqlite::Result<GateDecision> {
    if channel_id == "desk" || !in_quiet_hours(now_millis, &tenant.timezone, tenant.quiet_start, tenant.quiet_end) {
        return Ok(GateDecision::Allow);
    }
    let last_owner_at: i64 = match thread_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some(tid) => conn
            .prepare_cached("SELECT last_owner_at FROM threads WHERE id=?1 AND tenant_id=?2")?
            .query_row(params![tid, tenant.id], |r| r.get(0))
            .optional()?
            .unwrap_or(0),
        None => conn
            .prepare_cached("SELECT COALESCE(MAX(last_owner_at), 0) FROM threads WHERE tenant_id=?1 AND last_owner_at <= ?2")?
            .query_row(params![tenant.id, now_millis], |r| r.get(0))
            .unwrap_or(0),
    };
    // Ignore future `last_owner_at` timestamps so forged email Date headers never bypass quiet hours.
    if last_owner_at > 0 && last_owner_at <= now_millis && now_millis - last_owner_at <= DECISION_FRESH_MS {
        return Ok(GateDecision::Allow);
    }
    let exit = next_quiet_exit_ms(now_millis, &tenant.timezone, tenant.quiet_start, tenant.quiet_end);
    // Re-check within 15 minutes so an owner who becomes active during quiet hours still receives approvals promptly.
    Ok(GateDecision::Defer { next_attempt_at: exit.min(now_millis.saturating_add(15 * 60 * 1000)), reason: "quiet_hours_decision" })
}

fn decision_ref(row: &OutboxRow) -> Option<(&'static str, &str)> {
    if let Some((aid, _)) = approval_ref(row) {
        return Some(("approval", aid));
    }
    let key = row.dedupe_key.as_deref()?;
    if let Some(h) = parse_handoff_dedupe_key(key, &row.tenant_id, row.thread_id.as_deref()) {
        return Some(h);
    }
    match parse_question_dedupe_key(key, &row.tenant_id, row.thread_id.as_deref()) {
        QuestionKeyParse::Exact { question_id, .. } => Some(("question", question_id)),
        _ => None,
    }
}

fn uses_decision_scheduling(category: MessageCategory, dedupe_key: Option<&str>) -> bool {
    category.is_decision() || dedupe_key.is_some_and(is_approval_dedupe_key)
}

pub fn enqueue_gated_with_meta(
    conn: &Connection,
    req: &OutboundRequest<'_>,
    meta: &DeliveryMeta<'_>,
    now_millis: i64,
) -> rusqlite::Result<Option<OutboxRow>> {
    if let Some(reason) = meta.hold_reason {
        return insert_outbox_row(conn, req, meta, ("held", Some(reason), now_millis, 0), now_millis);
    }
    let decision = if uses_decision_scheduling(req.category, req.dedupe_key) {
        decision_policy(conn, req.tenant, req.channel_id, req.thread_id, now_millis)?
    } else {
        evaluate_policy(
            conn, req.tenant, req.channel_id, req.category, req.source_due_at, req.proactive_cap_per_hour, now_millis,
        )?
    };
    let state = match decision {
        GateDecision::Allow => {
            let mut grace_ms = if req.category.is_proactive() || meta.allow_undo_hold {
                db::get_undo_grace_ms(conn, &req.tenant.id).unwrap_or(0)
            } else { 0 };
            if req.category.is_proactive() && crate::corroborate::is_proactive_revoked(conn, &req.tenant.id, req.category.as_str())? {
                grace_ms = grace_ms.max(60_000);
            }
            if grace_ms > 0 { ("held", Some("held_undo"), now_millis + grace_ms, -grace_ms) }
            else { ("queued", None, now_millis, 0) }
        }
        GateDecision::Defer { next_attempt_at, reason } => ("queued", Some(reason), next_attempt_at, 0),
        GateDecision::Suppress { reason } => ("suppressed", Some(reason), now_millis, 0),
    };
    insert_outbox_row(conn, req, meta, state, now_millis)
}

pub fn release_due_undo_holds(conn: &Connection, now_millis: i64) -> rusqlite::Result<usize> {
    conn.prepare_cached(
        "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason=NULL,
             undo_served_ms = CASE WHEN undo_served_ms < 0 THEN -undo_served_ms
                                   ELSE MAX(undo_served_ms, MAX(1, next_attempt_at - created_at)) END,
             fence=((fence >> 4) << 4) + 1
         WHERE delivery_state='held' AND suppression_reason='held_undo' AND next_attempt_at <= ?1",
    )?
    .execute(params![now_millis])
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelOutboxOutcome {
    Cancelled,
    AlreadySent(String),
    InFlight(String),
    NotFound,
}

pub(crate) fn with_savepoint<T>(conn: &Connection, name: &str, f: impl FnOnce() -> rusqlite::Result<T>) -> rusqlite::Result<T> {
    conn.execute_batch(&format!("SAVEPOINT {name}"))?;
    match f() {
        Ok(val) => {
            if let Err(e) = conn.execute_batch(&format!("RELEASE SAVEPOINT {name}")) {
                if let Err(re) = conn.execute_batch(&format!("ROLLBACK TO SAVEPOINT {name}; RELEASE SAVEPOINT {name}")) {
                    eprintln!("[yori] savepoint {name} rollback failed after release error: {re}");
                }
                return Err(e);
            }
            Ok(val)
        }
        Err(e) => {
            if let Err(re) = conn.execute_batch(&format!("ROLLBACK TO SAVEPOINT {name}; RELEASE SAVEPOINT {name}")) {
                eprintln!("[yori] savepoint {name} rollback failed: {re}");
            }
            Err(e)
        }
    }
}

/// Atomically cancels a `held_undo` outbox row (by explicit `outbox_id` or the latest held_undo
/// row for the tenant/peer), reporting honest state if it is already sending or sent.
pub fn cancel_held_outbox_row(
    conn: &Connection,
    tenant_id: &str,
    outbox_id: Option<&str>,
    peer_filter: Option<(&str, &str)>,
) -> rusqlite::Result<CancelOutboxOutcome> {
    let lookup_id = match outbox_id {
        Some(_) => None,
        None => {
            let (ch, peer) = peer_filter.unzip();
            conn.prepare_cached(
                "SELECT id FROM outbox
                 WHERE tenant_id=?1 AND delivery_state='held' AND suppression_reason='held_undo'
                   AND (?2 IS NULL OR ?2 = 'desk' OR (channel_id=?2 AND peer_id=?3))
                 ORDER BY CASE WHEN ?2 IS NOT NULL AND channel_id=?2 AND peer_id=?3 THEN 0 ELSE 1 END,
                          created_at DESC, rowid DESC LIMIT 1",
            )?
            .query_row(params![tenant_id, ch, peer], |r| r.get::<_, String>(0))
            .optional()?
        }
    };
    let Some(id) = outbox_id.or(lookup_id.as_deref()) else {
        return Ok(CancelOutboxOutcome::NotFound);
    };
    if with_savepoint(conn, "cancel_undo", || {
        let target: Option<(String, Option<String>)> = conn
            .prepare_cached(
                "SELECT category, dedupe_key FROM outbox
                 WHERE tenant_id=?1 AND id=?2 AND delivery_state='held' AND suppression_reason='held_undo'",
            )?
            .query_row(params![tenant_id, id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        let Some((category, dedupe_key)) = target else {
            return Ok(false);
        };
        let group = logical_group_rows(conn, tenant_id, id, dedupe_key.as_deref())?;
        // Cancel every unsent sibling in the logical group (both `held_undo` and deferred `queued` parts)
        // so owner `undo` NEVER leaves trailing attachment parts eligible for later dispatch.
        let target_ids: Vec<String> = group
            .into_iter()
            .filter(|(_, st, reason)| (st == "held" && reason.as_deref() == Some("held_undo")) || st == "queued")
            .map(|(gid, _, _)| gid)
            .collect();
        let now = now_ms();
        let mut cancel_stmt = conn.prepare_cached(
            "UPDATE outbox SET delivery_state='cancelled', status='cancelled', suppression_reason='owner_undo',
                 fence=((fence >> 4) << 4) + 8
             WHERE tenant_id=?1 AND id=?2
               AND ((delivery_state='held' AND suppression_reason='held_undo') OR delivery_state='queued')",
        )?;
        let mut cancelled_any = false;
        for cid in &target_ids {
            if cancel_stmt.execute(params![tenant_id, cid])? > 0 {
                cancelled_any = true;
                let settled_sibs = settle_coalesced(conn, tenant_id, cid, "cancelled", None, now)?;
                let mut parts: Vec<&[u8]> = vec![category.as_bytes(), b"owner_undo"];
                for s in &settled_sibs { parts.push(s.as_bytes()); }
                let _ = db::append_receipt_ledger(conn, tenant_id, "outbox.owner_undo", cid, &parts, now)?;
            }
        }
        if cancelled_any {
            sync_schedule_delivery_state(conn, tenant_id, id, dedupe_key.as_deref(), None)?;
            if MessageCategory::from_db(&category)?.is_proactive() {
                crate::corroborate::record_proactive_outcome(conn, tenant_id, &category, 1.0, now)?;
            }
        }
        Ok(cancelled_any)
    })? {
        return Ok(CancelOutboxOutcome::Cancelled);
    }
    let state: Option<String> = conn
        .prepare_cached("SELECT delivery_state FROM outbox WHERE id=?1 AND tenant_id=?2")?
        .query_row(params![id, tenant_id], |r| r.get(0))
        .optional()?;
    Ok(match state.as_deref() {
        Some("cancelled") if outbox_id.is_some() => CancelOutboxOutcome::Cancelled,
        Some("queued" | "sending" | "unconfirmed") => CancelOutboxOutcome::InFlight(state.unwrap_or_default()),
        Some("accepted" | "delivered") => CancelOutboxOutcome::AlreadySent(state.unwrap_or_default()),
        _ => CancelOutboxOutcome::NotFound,
    })
}

/// Authorizes a proactive or delegated outbound voice call through Yori's single safety gate
/// (`outbound_gate.rs`: quiet hours, rolling hourly cap, active tenant, revocation, and verified owner link).
pub fn authorize_proactive_voice_call(
    conn: &Connection,
    tenant: &Tenant,
    proactive_cap_per_hour: usize,
    now_millis: i64,
) -> rusqlite::Result<GateDecision> {
    if tenant.status != "active" {
        return Ok(GateDecision::Suppress { reason: "tenant_not_active" });
    }
    if crate::corroborate::is_proactive_revoked(conn, &tenant.id, "voice_call")? {
        return Ok(GateDecision::Suppress { reason: "capability_revoked" });
    }
    let decision = evaluate_policy(
        conn, tenant, "twilio_voice", MessageCategory::VoiceCall, Some(now_millis), proactive_cap_per_hour, now_millis,
    )?;
    if decision == GateDecision::Allow {
        record_proactive_dispatch(conn, &tenant.id, "twilio_voice", "voice_call", now_millis)?;
    }
    Ok(decision)
}

pub fn record_proactive_dispatch(
    conn: &Connection, tenant_id: &str, channel_id: &str, category: &str, now_millis: i64,
) -> rusqlite::Result<()> {
    if MessageCategory::from_db(category)?.is_proactive() {
        conn.prepare_cached("INSERT INTO outbound_policy_log(tenant_id, channel_id, category, dispatched_at) VALUES (?1, ?2, ?3, ?4)")?
            .execute(params![tenant_id, channel_id, category, now_millis])?;
    }
    Ok(())
}

fn hold_coalesced_siblings(
    conn: &Connection, carriers: &[(String, String)], reason: &str, fence_rank: i64,
) -> rusqlite::Result<usize> {
    let mut total = carriers.len();
    let mut sib_stmt = conn.prepare_cached(
        "UPDATE outbox SET delivery_state='held', status='held', suppression_reason=?3,
             fence=((fence >> 4) << 4) + ?4
         WHERE tenant_id=?1 AND delivery_state='suppressed' AND suppression_reason=?2
         RETURNING id",
    )?;
    let mut sd_stmt = conn.prepare_cached("UPDATE schedule_deliveries SET delivery_state='held' WHERE outbox_id=?1")?;
    for (cid, tid) in carriers {
        sd_stmt.execute([cid])?;
        let sibs: Vec<String> = sib_stmt
            .query_map(params![tid, format!("coalesced_into:{cid}"), reason, fence_rank], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        for sid in &sibs { sd_stmt.execute([sid])?; }
        total += sibs.len();
    }
    Ok(total)
}

fn query_vec<T, P: rusqlite::Params, F: FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>>(
    conn: &Connection, sql: &str, params: P, f: F,
) -> rusqlite::Result<Vec<T>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let out = stmt.query_map(params, f)?.collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(out)
}

/// Bundle-aware bulk hold for a revoked verified link: holds matching queued carriers, restores
/// their immutable `raw_body`, and holds any `coalesced_into:<carrier>` siblings at rank 3 so zero
/// siblings are ever stranded in `suppressed` under a held carrier.
pub fn hold_link_outbox_rows(
    conn: &Connection, tenant_id: &str, link_id: &str, channel_id: &str, provider_account: &str, peer_id: &str,
) -> rusqlite::Result<usize> {
    const REASON: &str = "link_revoked_or_expired";
    let carriers = query_vec(
        conn,
        "UPDATE outbox SET delivery_state='held', status='held', suppression_reason='link_revoked_or_expired',
             body=COALESCE(raw_body, body), raw_body=NULL, fence=((fence >> 4) << 4) + 3
         WHERE delivery_state='queued'
           AND (destination_link_id=?1 OR (tenant_id=?2 AND channel_id=?3 AND provider_account=?4 AND peer_id=?5))
         RETURNING id, tenant_id",
        params![link_id, tenant_id, channel_id, provider_account, peer_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    hold_coalesced_siblings(conn, &carriers, REASON, 3)
}

/// Bundle-aware bulk hold for tenant suspension (`external_only = true`) or teardown (`external_only = false`).
pub fn hold_tenant_outbox_rows(
    conn: &Connection, tenant_id: &str, reason: &str, external_only: bool,
) -> rusqlite::Result<usize> {
    let carriers = query_vec(
        conn,
        "UPDATE outbox SET delivery_state='held', status='held', suppression_reason=?2,
             body=COALESCE(raw_body, body), raw_body=NULL, fence=((fence >> 4) << 4) + 3
         WHERE tenant_id=?1 AND delivery_state='queued' AND (?3 = 0 OR channel_id != 'desk')
         RETURNING id, tenant_id",
        params![tenant_id, reason, i64::from(external_only)],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    hold_coalesced_siblings(conn, &carriers, reason, 3)
}

/// Bundle-aware backup-restore quarantine (rank 4 = `FENCE_QUARANTINED`) for ALL pre-backup
/// queued, held_undo, and coalesced external rows so restore never replays sends or strands siblings.
pub fn quarantine_restored_external_rows(conn: &Connection, _now: i64) -> rusqlite::Result<usize> {
    const REASON: &str = "restored_from_backup_requires_reconciliation";
    let carriers = query_vec(
        conn,
        "UPDATE outbox
         SET delivery_state='held', status='held',
             suppression_reason='restored_from_backup_requires_reconciliation',
             body=COALESCE(raw_body, body), raw_body=NULL,
             fence=((fence >> 4) << 4) + 4
         WHERE channel_id != 'desk'
           AND (delivery_state='queued' OR (delivery_state='held' AND suppression_reason='held_undo'))
         RETURNING id, tenant_id",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    hold_coalesced_siblings(conn, &carriers, REASON, 4)
}

#[allow(clippy::too_many_arguments)]
fn settle_orphaned_carriers(
    conn: &Connection,
    rows: &[(String, String, Option<String>)],
    state: &str,
    ledger_kind: &str,
    sib_reason_override: Option<&str>,
    zero_sib_next: bool,
    fence_rank: i64,
    now: i64,
) -> rusqlite::Result<()> {
    for (cid, tid, req_key) in rows {
        let cid_dk: Option<String> = conn
            .prepare_cached("SELECT dedupe_key FROM outbox WHERE id=?1 AND tenant_id=?2")?
            .query_row(params![cid, tid], |r| r.get(0))
            .optional()?
            .flatten();
        conn.prepare_cached(
            "UPDATE delivery_attempts SET outcome=?3, error_detail='interrupted_during_send', finished_at=?1
             WHERE outcome='sending' AND outbox_id=?2",
        )?.execute(params![now, cid, state])?;
        sync_schedule_delivery_state(conn, tid, cid, cid_dk.as_deref(), None)?;
        let reason_key = format!("coalesced_into:{cid}");
        let mut sibs: Vec<(String, Option<String>)> = query_vec(
            conn,
            "UPDATE outbox SET delivery_state=?3, status=?3,
                 suppression_reason=COALESCE(?4, suppression_reason),
                 next_attempt_at=CASE WHEN ?5=1 THEN 0 ELSE next_attempt_at END,
                 fence=((fence >> 4) << 4) + ?6
             WHERE tenant_id=?1 AND delivery_state='suppressed' AND suppression_reason=?2
             RETURNING id, dedupe_key",
            params![tid, reason_key, state, sib_reason_override, i64::from(zero_sib_next), fence_rank],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        for (sid, s_dk) in &sibs {
            let att_id = format!("att_{}", uuid::Uuid::new_v4().simple());
            conn.prepare_cached(
                "INSERT INTO delivery_attempts(id, tenant_id, outbox_id, attempt_no, provider_request_key, provider_receipt, outcome, error_detail, started_at, finished_at)
                 VALUES (?1, ?2, ?3, 1, ?4, NULL, ?5, ?6, ?7, ?7)",
            )?.execute(params![att_id, tid, sid, req_key, state, reason_key, now])?;
            sync_schedule_delivery_state(conn, tid, sid, s_dk.as_deref(), None)?;
        }
        sibs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut parts: Vec<&[u8]> = vec![state.as_bytes(), b"interrupted_during_send"];
        for (s, _) in &sibs { parts.push(s.as_bytes()); }
        let _ = db::append_receipt_ledger(conn, tid, ledger_kind, cid, &parts, now)?;
    }
    Ok(())
}

/// Reconciles outbox rows orphaned in `sending` (e.g., crash between provider send and receipt save).
/// Local `desk` rows close their prior `sending` attempt as `'interrupted'` and re-queue; exhausted
/// local rows settle siblings to `'failed'`; external channel sends become `'unconfirmed'` with
/// matching sibling attempt records and atomic receipt-ledger commitments.
pub fn reconcile_orphaned_sending(conn: &Connection, now: i64, stale_before: i64) -> rusqlite::Result<usize> {
    with_savepoint(conn, "reconcile_orphans", || {
        // Close prior `sending` attempt BEFORE requeuing local Desk rows so retry acceptance
        // can never mark two historical attempts as `'delivered'`.
        conn.prepare_cached(
            "UPDATE delivery_attempts SET outcome='interrupted', error_detail='interrupted_during_send', finished_at=?1
             WHERE outcome='sending' AND outbox_id IN (
                 SELECT id FROM outbox WHERE delivery_state='sending' AND channel_id='desk' AND next_attempt_at <= ?2 AND attempts < ?3
             )",
        )?.execute(params![now, stale_before, policy::MAX_SEND_ATTEMPTS])?;
        let local_requeued = conn
            .prepare_cached(
                "UPDATE outbox SET delivery_state='queued', status='queued', next_attempt_at=?1,
                     fence=(((fence >> 4) + 1) << 4) + 1
                 WHERE delivery_state='sending' AND channel_id='desk' AND next_attempt_at <= ?2 AND attempts < ?3",
            )?
            .execute(params![now, stale_before, policy::MAX_SEND_ATTEMPTS])?;

        let local_failed_rows = query_vec(
            conn,
            "UPDATE outbox SET delivery_state='failed', status='failed', suppression_reason='interrupted_during_send',
                 fence=((fence >> 4) << 4) + 7
             WHERE delivery_state='sending' AND channel_id='desk' AND next_attempt_at <= ?1 AND attempts >= ?2
             RETURNING id, tenant_id, provider_request_key",
            params![stale_before, policy::MAX_SEND_ATTEMPTS],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        settle_orphaned_carriers(conn, &local_failed_rows, "failed", "outbox.orphan_failed", Some("carrier_suppressed"), false, 7, now)?;

        // Preserve `coalesced_into:<carrier_id>` on external unconfirmed siblings so late acceptance
        // still settles siblings, and zero `next_attempt_at` so `count_recent_proactive` counts once.
        let ext_rows = query_vec(
            conn,
            "UPDATE outbox SET delivery_state='unconfirmed', status='unconfirmed', suppression_reason='interrupted_during_send',
                 fence=((fence >> 4) << 4) + 5
             WHERE delivery_state='sending' AND channel_id != 'desk' AND next_attempt_at <= ?1
             RETURNING id, tenant_id, provider_request_key",
            params![stale_before],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        settle_orphaned_carriers(conn, &ext_rows, "unconfirmed", "outbox.orphan_unconfirmed", None, true, 5, now)?;
        Ok(local_requeued + local_failed_rows.len() + ext_rows.len())
    })
}

/// Fail-closed authorization check executed both at claim time and immediately prior to
/// each external provider dispatch. Binds strictly to `destination_link_id` when present so a
/// newly created replacement link never automatically authorizes old queued/claimed content.
pub fn is_destination_authorized(
    conn: &Connection,
    row: &OutboxRow,
    now: i64,
) -> rusqlite::Result<bool> {
    // Check tenant status first: suspended or torn-down tenants NEVER dispatch (even to `desk` or `verify_reply`)!
    let tenant_active: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM tenants WHERE id=?1 AND status='active')")?
        .query_row([&row.tenant_id], |r| r.get(0))?;
    if !tenant_active {
        return Ok(false);
    }
    is_link_authorized(conn, row, now)
}

fn is_link_authorized(conn: &Connection, row: &OutboxRow, now: i64) -> rusqlite::Result<bool> {
    if row.channel_id == "desk" || row.category == "verify_reply" {
        return Ok(true);
    }
    // Validate the COMPLETE binding (`id`, `tenant_id`, `channel_id`, `provider_account`, `peer_id`)
    // so a valid link ID can never authorize a mismatched recipient or channel!
    if let Some(link_id) = row.destination_link_id.as_deref() {
        return conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM verified_channel_links
                    WHERE id=?1 AND tenant_id=?2 AND channel_id=?3
                      AND provider_account=?4 AND peer_id=?5
                      AND status='active' AND (expires_at IS NULL OR expires_at > ?6)
                 )",
            )?
            .query_row(params![link_id, row.tenant_id, row.channel_id, row.provider_account, row.peer_id, now], |r| r.get(0));
    }
    if let Some(link) = crate::db::find_active_verified_link(conn, &row.channel_id, &row.provider_account, &row.peer_id, now)? {
        return Ok(link.tenant_id == row.tenant_id);
    }
    // Fail closed if this tenant has any revoked/expired link or any verified link configured;
    // preserve legacy single-owner rows ONLY when zero verified links exist for the tenant.
    let has_any_links: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM verified_channel_links WHERE tenant_id=?1)")?
        .query_row([&row.tenant_id], |r| r.get(0))?;
    Ok(!has_any_links)
}

fn fetch_represented_siblings(conn: &Connection, tenant_id: &str, carrier_id: &str) -> rusqlite::Result<Vec<OutboxRow>> {
    let marker = format!("coalesced_into:{carrier_id}");
    let mut stmt = cached_sql!(
        conn,
        "SELECT {OUTBOX_SELECT_COLS} FROM outbox WHERE tenant_id=?1 AND delivery_state='suppressed' AND suppression_reason=?2 ORDER BY created_at, rowid"
    )?;
    let rows = stmt.query_map(params![tenant_id, marker], map_outbox)?;
    rows.collect()
}

fn unbundle_carrier_and_requeue_siblings(
    conn: &Connection, tenant_id: &str, carrier_id: &str, next_attempt_at: i64,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "UPDATE outbox SET body=COALESCE(raw_body, body), raw_body=NULL WHERE tenant_id=?1 AND id=?2 AND raw_body IS NOT NULL",
    )?.execute(params![tenant_id, carrier_id])?;
    let reason_key = format!("coalesced_into:{carrier_id}");
    conn.prepare_cached(
        "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason='quiet_hours',
             next_attempt_at=?1, fence=(((fence >> 4) + 1) << 4) + 1
         WHERE tenant_id=?2 AND delivery_state='suppressed' AND suppression_reason=?3",
    )?.execute(params![next_attempt_at, tenant_id, reason_key])?;
    Ok(())
}

fn is_oauth_reconnect_row(row: &OutboxRow) -> bool {
    row.dedupe_key.as_deref().is_some_and(|k| k.starts_with("oauth-reconnect:"))
}

fn coalesce_siblings(conn: &Connection, carrier: &OutboxRow, now: i64) -> rusqlite::Result<Vec<OutboxRow>> {
    let mut stmt = cached_sql!(
        conn,
        "SELECT {OUTBOX_SELECT_COLS} FROM outbox
         WHERE tenant_id=?1 AND channel_id=?2 AND peer_id=?3
           AND delivery_state='queued' AND category='event' AND next_attempt_at <= ?4 AND id != ?5
           AND suppression_reason IN ('quiet_hours','proactive_hourly_cap')
           AND media_json='[]'
           AND body NOT LIKE 'While you were quiet%'
           AND COALESCE(dedupe_key, '') NOT LIKE 'oauth-reconnect:%'
           AND NOT EXISTS (SELECT 1 FROM outbox c WHERE c.tenant_id = outbox.tenant_id
                           AND c.delivery_state='suppressed' AND c.suppression_reason = 'coalesced_into:' || outbox.id)
           AND provider_account=?6 AND COALESCE(destination_link_id,'')=?7
           AND COALESCE(source_due_at, created_at) > ?4 - ?8
           AND (expires_at IS NULL OR expires_at > ?4)
         ORDER BY created_at, rowid LIMIT ?9"
    )?;
    let link_id = carrier.destination_link_id.as_deref().unwrap_or("");
    let rows = stmt.query_map(
        params![
            carrier.tenant_id, carrier.channel_id, carrier.peer_id, now, carrier.id,
            carrier.provider_account, link_id, EXPIRED_PROACTIVE_MS, COALESCE_CANDIDATE_WINDOW as i64,
        ],
        map_outbox,
    )?;
    // Confidentiality boundary: never pull restricted-secret or oauth-reconnect rows into a coalesced bundle candidate pool.
    Ok(rows
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter(|r| !is_oauth_reconnect_row(r) && !crate::corroborate::is_restricted_secret(&r.body))
        .collect())
}

fn write_coalesce_bullet(out: &mut String, body: &str) {
    let mut count = 0usize;
    for word in body.split_whitespace() {
        if count > 0 {
            if count >= COALESCE_LINE_CHARS { out.push('…'); return; }
            out.push(' ');
            count += 1;
        }
        for ch in word.chars() {
            if count >= COALESCE_LINE_CHARS { out.push('…'); return; }
            out.push(ch);
            count += 1;
        }
    }
}

/// Receipt-preserving submodular facility-location bundle constructor:
/// - Queries the actual Web Push envelope serializer budget (`effective_push_body_budgets`) so
///   every included sibling physically fits with zero truncation (`ReceiptMembers(a) ⊆ RepresentedMembers(a)`).
/// - Fast-paths when `<= COALESCE_MAX_SIBLINGS` and all fit (monotone optimality, zero embedding overhead).
/// - When cardinality or wire budget binds, maximizes monotone submodular facility-location coverage
///   `F(S) = sum_e max_{j in {c_0} U S} sim^+(e, j)` (with identity self-similarity `s_{ee} = 1` for
///   zero-vector/emoji resilience and chronological tie/slot-fill), rendering picked bullets chronologically.
fn build_receipt_preserving_bundle<'a>(carrier: &OutboxRow, sibs: &'a [OutboxRow]) -> (String, Vec<&'a OutboxRow>) {
    use std::fmt::Write;
    // Confidentiality lattice guard: restricted-secret carriers and siblings never coalesce.
    if crate::corroborate::is_restricted_secret(&carrier.body) {
        return (carrier.body.clone(), Vec::new());
    }
    let eligible_sibs: Vec<&'a OutboxRow> = sibs
        .iter()
        .filter(|s| !crate::corroborate::is_restricted_secret(&s.body))
        .collect();
    if eligible_sibs.is_empty() {
        return (carrier.body.clone(), Vec::new());
    }
    let (utf8_cap, json_cap) = if carrier.channel_id == "web_push" {
        let (u, j) = crate::channels::web_push::effective_push_body_budgets(carrier);
        (u.min(2360), j.min(3500))
    } else {
        (usize::MAX, usize::MAX)
    };
    let format_bullet = |body: &str| {
        let mut s = String::with_capacity(body.len().min(COALESCE_LINE_CHARS + 4));
        write_coalesce_bullet(&mut s, body);
        s
    };
    let bullet_costs = |b: &str| -> (usize, usize) {
        let u = 5 + b.len(); // "\n• " (5 UTF-8 bytes)
        let j = 6 + b.chars().map(crate::channels::web_push::json_char_cost).sum::<usize>();
        (u, j)
    };
    let first = format_bullet(&carrier.body);
    let (u_base, j_base) = bullet_costs(&first);
    let header_reserve = COALESCE_PREFIX.len() + 18; // >= "While you were quiet (99 updates):"
    let u0 = u_base.saturating_add(header_reserve);
    let j0 = j_base.saturating_add(header_reserve);
    let rendered_sibs: Vec<(String, usize, usize)> = eligible_sibs.iter().map(|s| {
        let b = format_bullet(&s.body);
        let (du, dj) = bullet_costs(&b);
        (b, du, dj)
    }).collect();

    let total_u = rendered_sibs.iter().fold(u0, |acc, &(_, du, _)| acc.saturating_add(du));
    let total_j = rendered_sibs.iter().fold(j0, |acc, &(_, _, dj)| acc.saturating_add(dj));
    let selected_indices: Vec<usize> = if eligible_sibs.len() <= COALESCE_MAX_SIBLINGS && total_u <= utf8_cap && total_j <= json_cap {
        (0..eligible_sibs.len()).collect()
    } else {
        let n = eligible_sibs.len();
        let c_vec = crate::corroborate::embed_text(&first);
        let vecs: Vec<crate::corroborate::TextVec> = rendered_sibs.iter().map(|(b, _, _)| crate::corroborate::embed_text(b)).collect();
        // Precompute symmetric similarity matrix with exact identity self-similarity s_{ee} = 1.0.
        let mut sim = vec![0.0f32; n * n];
        for i in 0..n {
            sim[i * n + i] = 1.0;
            for j in (i + 1)..n {
                let s = crate::corroborate::cosine_sim_pos(&vecs[i], &vecs[j]);
                sim[i * n + j] = s;
                sim[j * n + i] = s;
            }
        }
        let mut cov: Vec<f32> = vecs.iter().map(|v| crate::corroborate::cosine_sim_pos(&c_vec, v)).collect();
        let mut chosen = vec![false; n];
        let mut picked = Vec::<usize>::with_capacity(COALESCE_MAX_SIBLINGS.min(n));
        let (mut u_used, mut j_used) = (u0, j0);
        for _ in 0..COALESCE_MAX_SIBLINGS {
            let mut best: Option<(usize, f32)> = None;
            for j in 0..n {
                if chosen[j] { continue; }
                let (_, du, dj) = rendered_sibs[j];
                if u_used.saturating_add(du) > utf8_cap || j_used.saturating_add(dj) > json_cap { continue; }
                let mut gain = 0.0f32;
                let row_off = j * n;
                for e in 0..n {
                    let delta = sim[row_off + e] - cov[e];
                    if delta > 0.0 { gain += delta; }
                }
                if best.is_none_or(|(_, bg)| gain > bg + 1e-6) {
                    best = Some((j, gain));
                }
            }
            let Some((pick, _)) = best else { break };
            chosen[pick] = true;
            u_used += rendered_sibs[pick].1;
            j_used += rendered_sibs[pick].2;
            let row_off = pick * n;
            for e in 0..n {
                if sim[row_off + e] > cov[e] { cov[e] = sim[row_off + e]; }
            }
            picked.push(pick);
        }
        picked.sort_unstable();
        picked
    };

    // Composition guard: ensure combining individually safe bullets never crosses into
    // CONF_RESTRICTED_SECRET (which would cause Web Push stub redaction to drop bullet coverage).
    let mut safe_indices = Vec::with_capacity(selected_indices.len());
    let mut acc_text = format!("\n• {first}");
    for idx in selected_indices {
        let candidate = format!("{acc_text}\n• {}", rendered_sibs[idx].0);
        if !crate::corroborate::is_restricted_secret(&candidate) {
            acc_text = candidate;
            safe_indices.push(idx);
        }
    }
    if safe_indices.is_empty() {
        return (carrier.body.clone(), Vec::new());
    }

    let included: Vec<&OutboxRow> = safe_indices.iter().map(|&i| eligible_sibs[i]).collect();
    let mut out = String::with_capacity(64 + (1 + safe_indices.len()) * 96);
    let _ = write!(out, "{COALESCE_PREFIX} ({} updates):", 1 + safe_indices.len());
    out.push_str(&acc_text);
    (out, included)
}

fn fence_rank_for(state: &str) -> i64 {
    match state {
        "held" => FENCE_HELD_AUTH,
        "unconfirmed" => FENCE_UNCONFIRMED,
        "accepted" => FENCE_ACCEPTED,
        "failed" => FENCE_FAILED,
        "delivered" => FENCE_DELIVERED,
        _ => FENCE_CANCELLED,
    }
}

fn requeue_suppressed_sibling(conn: &Connection, id: &str, next_attempt_at: i64) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason='quiet_hours',
             next_attempt_at=?1, fence=(((fence >> 4) + 1) << 4) + 1
         WHERE id=?2 AND delivery_state='suppressed'",
    )?
    .execute(params![next_attempt_at, id])?;
    Ok(())
}

fn settle_coalesced(
    conn: &Connection,
    tenant_id: &str,
    carrier_id: &str,
    state: &str,
    provider_receipt: Option<&str>,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let reason_key = format!("coalesced_into:{carrier_id}");
    if state == "held" {
        unbundle_carrier_and_requeue_siblings(conn, tenant_id, carrier_id, now + 15 * 60 * 1000)?;
        return Ok(Vec::new());
    }
    let confirmed_at = (state == "delivered").then_some(now);
    let sent_at = matches!(state, "accepted" | "delivered").then_some(now);
    let rank = fence_rank_for(state);
    let mut siblings_with_keys: Vec<(String, Option<String>)> = {
        let mut stmt = conn.prepare_cached(
            "UPDATE outbox
             SET delivery_state=?1, status=?2,
                 suppression_reason=CASE WHEN ?1 IN ('suppressed','cancelled') THEN 'carrier_suppressed' ELSE suppression_reason END,
                 next_attempt_at=CASE WHEN ?1='unconfirmed' THEN 0 ELSE next_attempt_at END,
                 provider_receipt=COALESCE(?3, provider_receipt),
                 sent_at=COALESCE(sent_at, ?4),
                 confirmed_at=COALESCE(confirmed_at, ?5),
                 message_id=COALESCE(message_id, (SELECT message_id FROM outbox WHERE id=?6)),
                 thread_id=COALESCE(thread_id, (SELECT thread_id FROM outbox WHERE id=?6)),
                 fence=((fence >> 4) << 4) + ?8
             WHERE tenant_id=?9 AND delivery_state IN ('suppressed','unconfirmed') AND suppression_reason=?7
             RETURNING id, dedupe_key",
        )?;
        let rows = stmt.query_map(
            params![state, legacy_status_for(state), provider_receipt, sent_at, confirmed_at, carrier_id, reason_key, rank, tenant_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    if siblings_with_keys.is_empty() {
        return Ok(Vec::new());
    }
    siblings_with_keys.sort_by(|a, b| a.0.cmp(&b.0));
    let req_key: Option<String> = conn
        .prepare_cached("SELECT provider_request_key FROM outbox WHERE id=?1")?
        .query_row([carrier_id], |r| r.get(0))
        .optional()?
        .flatten();
    let mut upd_att_stmt = conn.prepare_cached(
        "UPDATE delivery_attempts
         SET outcome=?1, provider_receipt=COALESCE(?2, provider_receipt), finished_at=?3
         WHERE outbox_id=?4 AND outcome='unconfirmed'",
    )?;
    let mut att_stmt = conn.prepare_cached(
        "INSERT INTO delivery_attempts(id, tenant_id, outbox_id, attempt_no, provider_request_key, provider_receipt, outcome, error_detail, started_at, finished_at)
         VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8, ?8)",
    )?;
    for (sid, s_dk) in &siblings_with_keys {
        let reconciled = if matches!(state, "accepted" | "delivered" | "failed") {
            upd_att_stmt.execute(params![state, provider_receipt, now, sid])?
        } else { 0 };
        if reconciled == 0 {
            let att_id = format!("att_{}", uuid::Uuid::new_v4().simple());
            att_stmt.execute(params![att_id, tenant_id, sid, req_key, provider_receipt, state, reason_key, now])?;
        }
        sync_schedule_delivery_state(conn, tenant_id, sid, s_dk.as_deref(), confirmed_at)?;
    }
    Ok(siblings_with_keys.into_iter().map(|(id, _)| id).collect())
}

fn set_row_terminal_state(
    conn: &Connection, id: &str, state: &str, reason: &str, expected_fence: Option<i64>, now: i64,
) -> rusqlite::Result<bool> {
    let rank = fence_rank_for(state);
    with_savepoint(conn, "row_term", || {
        let updated: Option<(String, Option<String>)> = conn.prepare_cached(
            "UPDATE outbox SET delivery_state=?1, status=?2, suppression_reason=?3,
                 fence=((fence >> 4) << 4) + ?5
             WHERE id=?4 AND ((?6 IS NOT NULL AND fence=?6) OR (?6 IS NULL AND delivery_state IN ('queued','sending')))
             RETURNING tenant_id, dedupe_key",
        )?.query_row(params![state, legacy_status_for(state), reason, id, rank, expected_fence], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
        let Some((tid, dedupe_key)) = updated else { return Ok(false); };
        conn.prepare_cached("UPDATE delivery_attempts SET outcome=?1, error_detail=?2, finished_at=?3 WHERE outbox_id=?4 AND outcome IN ('sending','unconfirmed')")?
            .execute(params![state, reason, now, id])?;
        sync_schedule_delivery_state(conn, &tid, id, dedupe_key.as_deref(), None)?;
        let settled_sibs = settle_coalesced(conn, &tid, id, state, None, now)?;
        if matches!(state, "unconfirmed" | "failed" | "cancelled") {
            let ev_kind = format!("outbox.{state}");
            let mut parts: Vec<&[u8]> = vec![state.as_bytes(), reason.as_bytes()];
            for s in &settled_sibs { parts.push(s.as_bytes()); }
            let _ = db::append_receipt_ledger(conn, &tid, &ev_kind, id, &parts, now)?;
        }
        Ok(true)
    })
}

pub fn hold_outbox_row(conn: &Connection, row_id: &str, reason: &str) -> rusqlite::Result<()> {
    let _ = set_row_terminal_state(conn, row_id, "held", reason, None, now_ms())?;
    Ok(())
}

pub fn hold_outbox_row_fenced(conn: &Connection, row: &OutboxRow, reason: &str) -> rusqlite::Result<bool> {
    set_row_terminal_state(conn, &row.id, "held", reason, Some(row.fence), now_ms())
}

#[cfg(test)]
pub fn claim_due_outbox_with_cap(
    conn: &Connection,
    channel_filter: Option<&str>,
    tenant_filter: Option<&str>,
    limit: usize,
    proactive_cap_per_hour: usize,
) -> rusqlite::Result<Vec<OutboxRow>> {
    let bridge = (channel_filter == Some("mac_imessage")).then_some(true);
    claim_batch(conn, channel_filter, tenant_filter, limit, proactive_cap_per_hour, bridge)
}

#[cfg(test)]
pub(crate) fn claim_batch(
    conn: &Connection, channel: Option<&str>, tenant: Option<&str>, limit: usize, cap: usize, local_mac: Option<bool>,
) -> rusqlite::Result<Vec<OutboxRow>> {
    claim(conn, None, (channel, tenant, limit, local_mac), cap, None, Instant::now(), |_, _, _| Valid)
        .map(|rows| rows.into_iter().map(|(r, _)| r).collect())
}

#[cfg(test)]
pub(crate) fn claim_batch_with_cfg(
    conn: &Connection, cfg: &crate::config::Config, limit: usize, cap: usize,
) -> rusqlite::Result<Vec<OutboxRow>> {
    claim(conn, Some(cfg), (None, None, limit, None), cap, None, Instant::now(), |_, _, _| Valid)
        .map(|rows| rows.into_iter().map(|(r, _)| r).collect())
}

#[cfg(test)]
pub(crate) fn claim_batch_with_breaker(
    conn: &Connection,
    channel: Option<&str>,
    tenant: Option<&str>,
    limit: usize,
    cap: usize,
    breaker: &Arc<ChannelCircuitBreaker>,
    now_inst: Instant,
) -> rusqlite::Result<Vec<(OutboxRow, Option<CircuitPermit>)>> {
    claim(conn, None, (channel, tenant, limit, None), cap, Some(breaker), now_inst, |_, _, _| Valid)
}

type Batch<'a> = (Option<&'a str>, Option<&'a str>, usize, Option<bool>);

/// Production SQL query for head-of-line FIFO due outbox selection with optional normalized
/// scalar-JSON circuit exclusion (`?6`), exposed for `EXPLAIN QUERY PLAN` regression testing.
pub(crate) fn due_rows_sql(select_cols: &str) -> String {
    const INTERACTIVE: &str = "('reply','question','approval','verify_reply')";
    format!(
        "SELECT {select_cols} FROM outbox o
         WHERE delivery_state='queued' AND next_attempt_at <= ?1
           AND (?2 IS NULL OR channel_id = ?2)
           AND (?3 IS NULL OR tenant_id = ?3)
           AND (?5 IS NULL OR ?5 OR channel_id!='mac_imessage')
           AND (?6 IS NULL OR json_array(o.tenant_id, o.channel_id, o.provider_account) NOT IN (
                SELECT json_array(j.value ->> 0, j.value ->> 1, j.value ->> 2) FROM json_each(?6) AS j
           ))
           AND NOT EXISTS (
             SELECT 1 FROM outbox prev WHERE prev.tenant_id=o.tenant_id AND prev.channel_id=o.channel_id
               AND prev.provider_account=o.provider_account
               AND prev.peer_id=o.peer_id AND prev.delivery_state IN ('queued','sending')
               AND NOT (prev.delivery_state='queued' AND prev.next_attempt_at > ?1 AND prev.suppression_reason IS 'quiet_hours_decision')
               AND (?5 IS NOT NULL OR o.category IN {INTERACTIVE}
                    OR (prev.delivery_state='sending' AND prev.category IN {INTERACTIVE}))
               AND (prev.delivery_state='sending' OR
                    (prev.category NOT IN {INTERACTIVE}, prev.created_at, prev.rowid) <
                    (o.category NOT IN {INTERACTIVE}, o.created_at, o.rowid)))
         ORDER BY created_at, o.rowid LIMIT ?4"
    )
}

fn notification(row: &OutboxRow) -> Option<Value> {
    let key = row.dedupe_key.as_deref().unwrap_or_default();
    if !key.starts_with("knotif:") && !key.starts_with("notif:") && row.responsibility_id.is_none()
        && row.responsibility_revision.is_none() && row.expires_at.is_none() {
        return None;
    }
    Some(serde_json::json!({"id": row.result_ref, "responsibility_id": row.responsibility_id,
        "responsibility_revision": row.responsibility_revision, "expires_at": row.expires_at}))
}

fn cached_active_tenant<'a>(
    conn: &Connection,
    cache: &'a mut HashMap<String, Option<Tenant>>,
    tenant_id: &str,
) -> rusqlite::Result<Option<&'a Tenant>> {
    if !cache.contains_key(tenant_id) {
        cache.insert(tenant_id.to_string(), db::get_tenant(conn, tenant_id)?);
    }
    Ok(cache.get(tenant_id).and_then(Option::as_ref).filter(|t| t.status == "active"))
}

fn is_fresh_coalesce_carrier(row: &OutboxRow) -> bool {
    row.category == "event"
        && row.media_json == "[]"
        && !is_oauth_reconnect_row(row)
        && matches!(row.suppression_reason.as_deref(), Some("quiet_hours" | "proactive_hourly_cap"))
}

fn collect_validation_siblings(conn: &Connection, row: &OutboxRow, now: i64) -> rusqlite::Result<Vec<OutboxRow>> {
    let rep = fetch_represented_siblings(conn, &row.tenant_id, &row.id)?;
    if !rep.is_empty() {
        Ok(rep)
    } else if is_fresh_coalesce_carrier(row) {
        coalesce_siblings(conn, row, now)
    } else {
        Ok(Vec::new())
    }
}

fn persist_bundle_body<'a>(conn: &Connection, row: &mut OutboxRow, sibs: &'a [OutboxRow]) -> rusqlite::Result<Vec<&'a OutboxRow>> {
    let (bundled, included) = build_receipt_preserving_bundle(row, sibs);
    if !included.is_empty() {
        conn.execute("UPDATE outbox SET raw_body=COALESCE(raw_body, body), body=?1 WHERE id=?2", params![bundled, row.id])?;
        row.body = bundled;
    }
    Ok(included)
}

/// Snapshot due notifications, validate per workspace without the SQLite mutex, then
/// reselect under a write transaction so a concurrent claim or interactive reply wins.
pub(crate) async fn claim_validated(
    db: &db::Db, cfg: &crate::config::Config, limit: usize, cap: usize, local_mac: bool, bridge: Option<(&str, &str)>,
) -> rusqlite::Result<Vec<OutboxRow>> {
    claim_validated_with_breaker(db, cfg, limit, cap, local_mac, bridge, None)
        .await
        .map(|rows| rows.into_iter().map(|(r, _)| r).collect())
}

pub(crate) async fn claim_validated_with_breaker(
    db: &db::Db,
    cfg: &crate::config::Config,
    limit: usize,
    cap: usize,
    local_mac: bool,
    bridge: Option<(&str, &str)>,
    breaker: Option<&Arc<ChannelCircuitBreaker>>,
) -> rusqlite::Result<Vec<(OutboxRow, Option<CircuitPermit>)>> {
    let batch = (bridge.map(|_| "mac_imessage"), bridge.map(|(id, _)| id), limit, Some(local_mac));
    let lock = || db.lock().map_err(|_| rusqlite::Error::InvalidQuery);
    let requests = {
        let now_inst = Instant::now();
        let blocked_json = breaker.and_then(|b| b.blocked_keys_json(now_inst));
        let conn = lock()?;
        if let Some((id, token)) = bridge {
            if crate::auth::verify_bridge_token(&conn, token)?.as_deref() != Some(id) { return Ok(Vec::new()); }
        }
        let now = now_ms();
        let _ = release_due_undo_holds(&conn, now);
        let due = due_rows(&conn, batch, now, blocked_json.as_deref())?;
        if due.is_empty() {
            let _ = reconcile_orphaned_sending(&conn, now, now - 5 * 60 * 1000);
            return Ok(Vec::new());
        }
        let mut groups = HashMap::<String, Vec<(String, Value)>>::new();
        let mut tenants = HashMap::<String, Option<Tenant>>::new();
        let mut seen_ids = HashSet::<String>::new();
        let mut enqueue_validation = |r: &OutboxRow| {
            if seen_ids.insert(r.id.clone()) {
                if let Some(item) = notification(r).filter(|_| r.expires_at.is_none_or(|exp| exp > now)) {
                    groups.entry(r.tenant_id.clone()).or_default().push((r.id.clone(), item));
                }
            }
        };
        for row in &due {
            if cached_active_tenant(&conn, &mut tenants, &row.tenant_id)?.is_none() || !is_link_authorized(&conn, row, now)? {
                continue;
            }
            enqueue_validation(row);
            for sib in collect_validation_siblings(&conn, row, now)? {
                if sib.destination_link_id == row.destination_link_id || is_link_authorized(&conn, &sib, now)? {
                    enqueue_validation(&sib);
                }
            }
        }
        if groups.is_empty() {
            // Fast path: zero rows require remote Kageha notification validation -> claim in this single lock!
            return claim(&conn, Some(cfg), batch, cap, breaker, now_inst, |_, _, _| Unknown);
        }
        groups.into_iter().filter_map(|(id, rows)| {
            let tenant = tenants.remove(&id).flatten()?;
            let (eff_url, eff_tok, _) = db::effective_kageha(cfg, &tenant);
            let (eff_url, eff_tok) = (eff_url.to_string(), eff_tok.to_string());
            Some(async move {
                let client = crate::kageha::KagehaClient::new(&eff_url, &eff_tok);
                let items: Vec<_> = rows.iter().map(|(_, v)| v.clone()).collect();
                // Per-tenant bounded timeout prevents one hung Hub tenant from freezing all others.
                let checks = tokio::time::timeout(
                    std::time::Duration::from_secs(8),
                    client.validate_notifications(&items),
                ).await.unwrap_or_else(|_| vec![Unknown; items.len()]);
                (tenant.id, eff_url, eff_tok, rows, checks)
            })
        }).collect::<Vec<_>>()
    };
    let validated = futures_util::future::join_all(requests).await;
    // O(N) lookup table keyed by `(tenant_id, eff_url, eff_tok, row_id)` -> `(item, disposition)`.
    type ValidationKey = (String, String, String, String);
    type ValidationMap = HashMap<ValidationKey, Option<(Value, NotificationDisposition)>>;
    let mut verdict_map: ValidationMap =
        HashMap::with_capacity(validated.iter().map(|(_, _, _, r, _)| r.len()).sum());
    for (tid, url, tok, rows, checks) in validated {
        for ((row_id, item), disp) in rows.into_iter().zip(checks) {
            let key = (tid.clone(), url.clone(), tok.clone(), row_id);
            verdict_map
                .entry(key)
                .and_modify(|slot| *slot = None)
                .or_insert(Some((item, disp)));
        }
    }
    let now_inst = Instant::now();
    let conn = lock()?;
    if let Some((id, token)) = bridge {
        if crate::auth::verify_bridge_token(&conn, token)?.as_deref() != Some(id) { return Ok(Vec::new()); }
    }
    claim(&conn, Some(cfg), batch, cap, breaker, now_inst, |tenant, row_id, current| {
        let (eff_url, eff_tok, _) = db::effective_kageha(cfg, tenant);
        verdict_map
            .get(&(tenant.id.clone(), eff_url.to_string(), eff_tok.to_string(), row_id.to_string()))
            .and_then(Option::as_ref)
            .filter(|(item, _)| item == current)
            .map_or(Unknown, |(_, disposition)| *disposition)
    })
}

/// Atomically transitions a single queued outbox row to `sending`, initializes `provider_request_key`,
/// and records the matching `delivery_attempts` row. Shared by batch claim and synchronous test ping.
pub(crate) fn claim_single_row(conn: &Connection, row: &mut OutboxRow, now: i64) -> rusqlite::Result<bool> {
    let next_attempt = row.attempts.saturating_add(1);
    let req_key = row.provider_request_key.take().unwrap_or_else(|| format!("yori-{}", row.id));
    let next_fence = ((row.fence >> 4) << 4) | FENCE_CLAIMED;
    if conn
        .prepare_cached(
            "UPDATE outbox SET delivery_state='sending', status='claimed', attempts=?1, next_attempt_at=?2,
                 provider_request_key=?3, fence=?5
             WHERE id=?4 AND delivery_state='queued' AND next_attempt_at<=?2 AND fence=?6",
        )?
        .execute(params![next_attempt, now, req_key, row.id, next_fence, row.fence])?
        == 0
    {
        return Ok(false);
    }
    let attempt_id = format!("att_{}", uuid::Uuid::new_v4().simple());
    conn.prepare_cached(
        "INSERT INTO delivery_attempts(id, tenant_id, outbox_id, attempt_no, provider_request_key, outcome, started_at)
         VALUES (?1, ?2, ?3, ?4, ?5, 'sending', ?6)",
    )?
    .execute(params![attempt_id, row.tenant_id, row.id, next_attempt, req_key, now])?;
    row.attempts = next_attempt;
    row.delivery_state = "sending".into();
    row.status = "claimed".into();
    row.provider_request_key = Some(req_key);
    row.fence = next_fence;
    Ok(true)
}

fn due_rows(conn: &Connection, batch: Batch<'_>, now: i64, blocked_json: Option<&str>) -> rusqlite::Result<Vec<OutboxRow>> {
    let (channel_filter, tenant_filter, limit, local_mac) = batch;
    static SQL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let mut stmt = conn.prepare_cached(SQL.get_or_init(|| due_rows_sql(OUTBOX_SELECT_COLS)))?;
    let rows = stmt.query_map(params![now, channel_filter, tenant_filter, limit.max(1) as i64, local_mac, blocked_json], map_outbox)?;
    rows.collect()
}

pub(crate) const BLOCKED_TAINTED_SECRET_MSG: &str = "Blocked a credential handoff request on this topic because it contains untrusted or forwarded content. Start a fresh private topic (`/new`) if you want to connect credentials.";
pub(crate) const DEFAULT_SECRET_DETAIL: &str = "A private credential is required. Never paste it in chat.";
pub(crate) const DEFAULT_BROWSER_REASON: &str = "I need a quick sign-in or verification in the browser.";

#[allow(clippy::too_many_arguments)]
pub(crate) fn format_handoff_delivery_body(
    dkind: &str, detail: &str, public_url: &str, desk_target: bool,
    auth_secret: &str, tenant_id: &str, sid: &str, tid: &str, did: &str,
) -> String {
    if dkind == "secret_handoff" {
        let shown = if detail.trim().is_empty() { DEFAULT_SECRET_DETAIL } else { detail.trim() };
        let remote = reqwest::Url::parse(public_url).is_ok_and(|u| u.scheme() == "https" && !crate::api::handoff::is_loopback_url(public_url));
        if !desk_target && remote {
            let url = crate::auth::secret_handoff_url(public_url, auth_secret, tenant_id, sid, tid, did);
            format!("{shown}\nOpen the secure form (15 minutes): {url}")
        } else {
            format!("{shown} Open Owner Desk to continue securely.")
        }
    } else {
        let reason = if detail.trim().is_empty() { DEFAULT_BROWSER_REASON } else { detail.trim() };
        let cta = crate::api::handoff::format_handoff_cta(public_url, desk_target, auth_secret, tenant_id, sid, tid);
        format!("Quick browser step needed: {reason}\n{cta}")
    }
}

fn claim(
    conn: &Connection,
    cfg: Option<&crate::config::Config>,
    batch: Batch<'_>,
    proactive_cap_per_hour: usize,
    breaker: Option<&Arc<ChannelCircuitBreaker>>,
    now_inst: Instant,
    check: impl Fn(&Tenant, &str, &Value) -> NotificationDisposition,
) -> rusqlite::Result<Vec<(OutboxRow, Option<CircuitPermit>)>> {
    let blocked_json = breaker.and_then(|b| b.blocked_keys_json(now_inst));
    let now = now_ms();
    let tx = conn.unchecked_transaction()?;
    let conn = &tx;
    release_due_undo_holds(conn, now)?;
    reconcile_orphaned_sending(conn, now, now - 5 * 60 * 1000)?;
    let mut claimed = Vec::new();
    let mut consumed = HashSet::<String>::new();
    let mut tenants = HashMap::<String, Option<Tenant>>::new();
    for mut row in due_rows(conn, batch, now, blocked_json.as_deref())? {
        if consumed.contains(&row.id) {
            continue;
        }
        let Some(tenant) = cached_active_tenant(conn, &mut tenants, &row.tenant_id)? else {
            hold_outbox_row(conn, &row.id, "link_revoked_or_expired")?;
            continue;
        };
        if !is_link_authorized(conn, &row, now)? {
            hold_outbox_row(conn, &row.id, "link_revoked_or_expired")?;
            continue;
        }
        let category = MessageCategory::from_db(&row.category)?;
        if uses_decision_scheduling(category, row.dedupe_key.as_deref()) {
            let was_qh = row.suppression_reason.as_deref() == Some("quiet_hours_decision");
            if let GateDecision::Defer { next_attempt_at, reason } =
                decision_policy(conn, tenant, &row.channel_id, row.thread_id.as_deref(), now)?
            {
                conn.execute(
                    "UPDATE outbox SET next_attempt_at=?1, suppression_reason=?2 WHERE id=?3",
                    params![next_attempt_at, reason, row.id],
                )?;
                continue;
            }
            if category == MessageCategory::Reply {
                if let Some((sid, aid, rev)) = row.dedupe_key.as_deref().and_then(|k| parse_stale_approval_key(k, &row.tenant_id)) {
                    let still_stale: bool = conn.prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM pending_decisions
                         WHERE tenant_id=?1 AND kageha_session_id=?2 AND kind='approval' AND decision_id=?3
                           AND status='stale' AND (?4 = 0 OR expected_revision IS ?4))",
                    )?.query_row(params![row.tenant_id, sid, aid, rev], |r| r.get(0))?;
                    if !still_stale {
                        let _ = set_row_terminal_state(conn, &row.id, "suppressed", "decision_resolved", None, now)?;
                        continue;
                    }
                }
            }
            if category == MessageCategory::Question {
                if let Some(QuestionKeyParse::ParkedPending { occ }) = row.dedupe_key.as_deref()
                    .map(|k| parse_question_dedupe_key(k, &row.tenant_id, row.thread_id.as_deref()))
                {
                    // Reuse `db::live_parked_question_row` while preserving legacy no-row fallback.
                    let parked_state: Option<Option<i64>> = row.thread_id.as_deref().and_then(|tid| {
                        let thr_wait: Option<Option<String>> = conn.prepare_cached(
                            "SELECT last_turn_id FROM threads WHERE tenant_id=?1 AND id=?2 AND state='waiting' AND waiting_for='question:pending'",
                        ).and_then(|mut s| s.query_row(params![row.tenant_id, tid], |r| r.get(0)).optional()).ok().flatten();
                        let last_turn = thr_wait?;
                        if let Some(live) = crate::db::live_parked_question_row(conn, &row.tenant_id, tid, None).ok().flatten() {
                            return occ.is_none_or(|o| live.occ == o).then_some(live.expires_at);
                        }
                        let no_row = conn.prepare_cached(
                            "SELECT NOT EXISTS(SELECT 1 FROM pending_decisions WHERE tenant_id=?1 AND thread_id=?2 AND kind='question' AND decision_id='pending')",
                        ).and_then(|mut s| s.query_row(params![row.tenant_id, tid], |r| r.get::<_, bool>(0))).unwrap_or(false);
                        (no_row && occ.is_none_or(|o| last_turn.as_deref() == Some(o))).then_some(None)
                    });
                    match parked_state {
                        None => {
                            let _ = set_row_terminal_state(conn, &row.id, "suppressed", "decision_resolved", None, now)?;
                            continue;
                        }
                        Some(exp_raw) if crate::db::is_decision_expired(exp_raw, now) => {
                            let _ = set_row_terminal_state(conn, &row.id, "suppressed", "decision_expired", None, now)?;
                            continue;
                        }
                        Some(_) => {}
                    }
                }
            }
            if let Some((dkind, did_ref)) = category.is_decision().then(|| decision_ref(&row)).flatten() {
                let did = did_ref.to_string();
                let expected_rev = approval_ref(&row).and_then(|(_, rev)| rev);
                let pd = conn.prepare_cached(
                    "SELECT status, detail, expires_at, expected_revision, kageha_session_id FROM pending_decisions
                     WHERE tenant_id=?1 AND (?2 IS NULL OR thread_id=?2) AND kind=?3 AND decision_id=?4
                     ORDER BY updated_at DESC LIMIT 1",
                )?.query_row(params![row.tenant_id, row.thread_id.as_deref(), dkind, did.as_str()], |r| {
                    <(String, String, Option<i64>, Option<i64>, String)>::try_from(r)
                }).optional()?;
                let is_handoff = matches!(dkind, "secret_handoff" | "browser_handoff");
                if let Some((status, detail, exp_raw, stored_rev, sid)) = pd {
                    if status != "pending" || (expected_rev.is_some() && stored_rev != expected_rev) {
                        let _ = set_row_terminal_state(conn, &row.id, "suppressed", "decision_resolved", None, now)?;
                        continue;
                    }
                    if dkind == "secret_handoff" {
                        if let Some(tid) = row.thread_id.as_deref() {
                            match crate::turn_runner::thread_taint(conn, &row.tenant_id, tid, None) {
                                Ok(None) => {}
                                Err(_) => continue,
                                Ok(Some(_)) => {
                                    row.body = if matches!(row.channel_id.as_str(), "desk" | "email") {
                                        BLOCKED_TAINTED_SECRET_MSG.into()
                                    } else {
                                        crate::renderer::normalize_phone_text(BLOCKED_TAINTED_SECRET_MSG)
                                    };
                                    row.category = "reply".into();
                                    conn.execute(
                                        "UPDATE outbox SET body=?1, category='reply', suppression_reason=NULL WHERE id=?2",
                                        params![row.body, row.id],
                                    )?;
                                    let _ = conn.execute(
                                        "UPDATE pending_decisions SET status='cancelled', updated_at=?1
                                         WHERE tenant_id=?2 AND thread_id=?3 AND kind='secret_handoff' AND decision_id=?4 AND status='pending'",
                                        params![now, row.tenant_id, tid, did.as_str()],
                                    );
                                    let wf = format!("secret_handoff:{did}");
                                    let _ = conn.execute(
                                        "UPDATE threads SET state='active', waiting_for=NULL, updated_at=?1
                                         WHERE tenant_id=?2 AND id=?3 AND state='waiting' AND waiting_for=?4",
                                        params![now, row.tenant_id, tid, wf],
                                    );
                                    conn.execute(
                                        "UPDATE inbound_requests SET admission_state='finished', waiting_for=NULL, waiting_id=NULL,
                                         result_status='blocked', result_summary=?1, lease_owner=NULL, lease_expires_at=0, updated_at=?2
                                         WHERE tenant_id=?3 AND thread_id=?4 AND admission_state='waiting' AND waiting_id=?5",
                                        params![BLOCKED_TAINTED_SECRET_MSG, now, row.tenant_id, tid, did.as_str()],
                                    )?;
                                    crate::db::cleanup_terminal_thread_request_kv_tx(conn, &row.tenant_id, tid)?;
                                }
                            }
                        }
                    }
                    if row.category != "reply" && crate::db::is_decision_expired(exp_raw, now) {
                        if was_qh {
                            let shown = if detail.trim().is_empty() { "that action" } else { detail.trim() };
                            row.body = format!(
                                "While quiet hours were on, this request expired before you could answer, so I didn't get your OK: {shown}. Ask me in Personal Desk if you still want it."
                            );
                            row.category = "reply".into();
                            conn.execute(
                                "UPDATE outbox SET body=?1, category='reply', suppression_reason=NULL WHERE id=?2",
                                params![row.body, row.id],
                            )?;
                        } else {
                            let _ = set_row_terminal_state(conn, &row.id, "suppressed", "expired", None, now)?;
                            continue;
                        }
                    } else if row.category != "reply" && is_handoff && row.channel_id != "desk" {
                        if let (Some(c), Some(tid)) = (cfg, row.thread_id.as_deref()) {
                            if sid.trim().is_empty() {
                                let _ = set_row_terminal_state(conn, &row.id, "suppressed", "handoff_unavailable", None, now)?;
                                continue;
                            }
                            let public_url = db::effective_public_url(tenant, &c.public_url);
                            let raw_refreshed = format_handoff_delivery_body(dkind, &detail, &public_url, false, &c.auth_secret, &tenant.id, &sid, tid, &did);
                            let refreshed = if row.channel_id == "email" { raw_refreshed } else { crate::renderer::normalize_phone_text(&raw_refreshed) };
                            if refreshed != row.body {
                                row.body = refreshed;
                                conn.execute("UPDATE outbox SET body=?1 WHERE id=?2", params![row.body, row.id])?;
                            }
                        }
                    }
                } else if is_handoff && row.channel_id != "desk" {
                    let _ = set_row_terminal_state(conn, &row.id, "suppressed", "decision_resolved", None, now)?;
                    continue;
                }
            }
        }
        // Acquire generation-fenced transport permit BEFORE mutating row or coalesced siblings.
        // Any early `continue`, SQL error, or rollback drops `permit` and releases HalfOpen probes.
        let permit = match breaker {
            Some(b) => match b.try_admit(CircuitKey::for_row(&row), now_inst) {
                Some(p) => Some(p),
                None => continue,
            },
            None => None,
        };
        let is_oauth = is_oauth_reconnect_row(&row);
        if category.is_proactive() {
            let oauth_ep_state = if is_oauth {
                match row.result_ref.as_deref().and_then(crate::proactive::parse_oauth_reconnect_ref) {
                    Some((pbase, rev_opt, gen)) => {
                        match crate::proactive::load_or_heal_oauth_health(conn, &row.tenant_id, &pbase, now) {
                            Ok((Some(st), false)) => Some((pbase, rev_opt, gen, st)),
                            Ok((None, _)) | Ok((_, true)) => None,
                            Err(e) => {
                                eprintln!("[yori] oauth_health read failed during claim for tenant {}: {e}", row.tenant_id);
                                continue;
                            }
                        }
                    }
                    None => None,
                }
            } else {
                None
            };
            let oauth_obsolete = is_oauth
                && match oauth_ep_state.as_ref() {
                    Some((_, rev_opt, gen, st)) => {
                        st.good > 0
                            || st.confirmed_healthy
                            || st.rev != *rev_opt
                            || st.generation != *gen
                            || st.pending_key.as_deref() != row.dedupe_key.as_deref()
                    }
                    None => true,
                };
            if oauth_obsolete {
                let _ = set_row_terminal_state(conn, &row.id, "suppressed", "superseded", None, now)?;
                continue;
            }
            let due = row.source_due_at.unwrap_or(row.created_at);
            let policy = evaluate_policy(conn, tenant, &row.channel_id, category, Some(due), proactive_cap_per_hour, now)?;
            let verdict = if row.expires_at.is_some_and(|exp| exp <= now) {
                Expired
            } else if let Some(item) = notification(&row) {
                check(tenant, &row.id, &item)
            } else {
                Valid
            };
            let decision = match verdict {
                Superseded => GateDecision::Suppress { reason: "superseded" },
                Expired => GateDecision::Suppress { reason: "expired" },
                Unknown if policy == GateDecision::Allow => {
                    const MAX_VALIDATION_PENDING_MS: i64 = 30 * 60 * 1000;
                    let reason = "validation_pending";
                    let pending_since: Option<i64> = conn
                        .prepare_cached("SELECT validation_pending_since FROM outbox WHERE id=?1")?
                        .query_row(params![row.id], |r| r.get(0))
                        .ok()
                        .flatten();
                    let since = pending_since.unwrap_or(due);
                    if row.suppression_reason.as_deref() == Some(reason)
                        && now.saturating_sub(since) > MAX_VALIDATION_PENDING_MS
                    {
                        GateDecision::Suppress { reason: "validation_unavailable" }
                    } else {
                        let delay = if row.suppression_reason.as_deref() == Some(reason) {
                            policy::COALESCE_WINDOW_MS
                        } else {
                            policy::REQUEUE_DELAY_MS
                        };
                        GateDecision::Defer { next_attempt_at: now + delay, reason }
                    }
                }
                _ => policy,
            };
            let revoked = crate::corroborate::is_proactive_revoked(conn, &row.tenant_id, category.as_str())?;
            match decision {
                GateDecision::Allow => {
                    // Revalidate EVERY represented sibling inside a previously coalesced carrier before
                    // redispatch so expired, superseded, revoked-link, unknown, or unserved siblings
                    // can never ride along inside a retried bundle or inherit its receipt.
                    let rep_sibs = fetch_represented_siblings(conn, &row.tenant_id, &row.id)?;
                    if !rep_sibs.is_empty() {
                        let orig_raw_body: Option<String> = conn.query_row(
                            "SELECT raw_body FROM outbox WHERE id=?1",
                            params![row.id],
                            |r| r.get(0),
                        )?;
                        let mut needs_rebuild = crate::corroborate::is_restricted_secret(&row.body)
                            || orig_raw_body.as_deref().is_some_and(crate::corroborate::is_restricted_secret);
                        let mut valid_sibs = Vec::new();
                        let mut terminal_sibs: Vec<(String, &'static str)> = Vec::new();
                        let mut requeue_sibs: Vec<String> = Vec::new();
                        for s in rep_sibs {
                            let sib_due = s.source_due_at.unwrap_or(s.created_at);
                            if s.expires_at.is_some_and(|exp| exp <= now) {
                                needs_rebuild = true;
                                terminal_sibs.push((s.id, "expired"));
                            } else if now.saturating_sub(sib_due) > EXPIRED_PROACTIVE_MS {
                                needs_rebuild = true;
                                terminal_sibs.push((s.id, "expired_over_24h"));
                            } else if crate::corroborate::is_restricted_secret(&s.body) {
                                needs_rebuild = true;
                                requeue_sibs.push(s.id);
                            } else {
                                let v = notification(&s).map_or(Valid, |it| check(tenant, &s.id, &it));
                                match v {
                                    Expired => { needs_rebuild = true; terminal_sibs.push((s.id, "expired")); }
                                    Superseded => { needs_rebuild = true; terminal_sibs.push((s.id, "superseded")); }
                                    Unknown => { needs_rebuild = true; requeue_sibs.push(s.id); }
                                    Valid if revoked && s.undo_served_ms < 60_000 => {
                                        needs_rebuild = true;
                                        requeue_sibs.push(s.id);
                                    }
                                    Valid if !is_link_authorized(conn, &s, now)? => {
                                        needs_rebuild = true;
                                        requeue_sibs.push(s.id);
                                    }
                                    Valid => valid_sibs.push(s),
                                }
                            }
                        }
                        if needs_rebuild {
                            // Settle expired/superseded siblings terminally and requeue unknown/unserved/restricted siblings.
                            for (sid, reason) in terminal_sibs {
                                conn.prepare_cached(
                                    "UPDATE outbox SET suppression_reason=?1, fence=((fence >> 4) << 4) + ?3
                                     WHERE id=?2 AND delivery_state='suppressed'",
                                )?.execute(params![reason, sid, FENCE_CANCELLED])?;
                                conn.prepare_cached("UPDATE schedule_deliveries SET delivery_state='suppressed' WHERE outbox_id=?1")?
                                    .execute(params![sid])?;
                            }
                            for sid in requeue_sibs {
                                requeue_suppressed_sibling(conn, &sid, now + 15_000)?;
                            }
                            let Some(orig_body) = orig_raw_body else {
                                // Fail closed on legacy carriers with NULL raw_body: never redispatch
                                // a stale bundled body containing a dropped sibling's text; preserve
                                // remaining valid siblings individually instead.
                                for s in &valid_sibs {
                                    requeue_suppressed_sibling(conn, &s.id, now + 15_000)?;
                                }
                                let _ = set_row_terminal_state(conn, &row.id, "suppressed", "bundle_unreconstructible", None, now)?;
                                continue;
                            };
                            conn.prepare_cached(
                                "UPDATE outbox SET body=?1, raw_body=NULL WHERE id=?2",
                            )?.execute(params![orig_body, row.id])?;
                            row.body = orig_body;
                            let carrier_must_hold = revoked && row.undo_served_ms < 60_000;
                            let mut requeue_valid = carrier_must_hold || valid_sibs.is_empty();
                            if !requeue_valid {
                                let included = persist_bundle_body(conn, &mut row, &valid_sibs)?;
                                if !included.is_empty() {
                                    let included_ids: HashSet<&str> = included.iter().map(|s| s.id.as_str()).collect();
                                    for s in &valid_sibs {
                                        if !included_ids.contains(s.id.as_str()) {
                                            requeue_suppressed_sibling(conn, &s.id, now + policy::REQUEUE_DELAY_MS)?;
                                        }
                                    }
                                } else {
                                    requeue_valid = true;
                                }
                            }
                            if requeue_valid {
                                for s in &valid_sibs {
                                    requeue_suppressed_sibling(conn, &s.id, now + policy::REQUEUE_DELAY_MS)?;
                                }
                            }
                        }
                    }
                    // Unified recoverable Page-CUSUM revocation enforcement across ALL proactive rows
                    // (queued, deferred, retried, or short-hold <60s): require one 60s `held_undo` window
                    // atomically across the entire unsent logical part group so no trailing attachment escapes.
                    if revoked && row.undo_served_ms < 60_000 {
                        let hold_until = now + 60_000;
                        let changed = conn.prepare_cached(
                            "UPDATE outbox SET delivery_state='held', status='held', suppression_reason='held_undo',
                                 next_attempt_at=?1, undo_served_ms=-60000, fence=(((fence >> 4) + 1) << 4)
                             WHERE id=?2 AND delivery_state='queued' AND fence=?3",
                        )?
                        .execute(params![hold_until, row.id, row.fence])?;
                        if changed > 0 {
                            let group = logical_group_rows(conn, &row.tenant_id, &row.id, row.dedupe_key.as_deref())?;
                            let mut sib_hold = conn.prepare_cached(
                                "UPDATE outbox SET delivery_state='held', status='held', suppression_reason='held_undo',
                                     next_attempt_at=?1, undo_served_ms=-60000, fence=(((fence >> 4) + 1) << 4)
                                 WHERE tenant_id=?2 AND id=?3 AND delivery_state='queued' AND undo_served_ms < 60000",
                            )?;
                            for (gid, st, _) in &group {
                                if gid != &row.id && st == "queued" {
                                    let _ = sib_hold.execute(params![hold_until, row.tenant_id, gid])?;
                                    consumed.insert(gid.clone());
                                }
                            }
                            sync_schedule_delivery_state(conn, &row.tenant_id, &row.id, row.dedupe_key.as_deref(), None)?;
                        }
                        continue;
                    }
                }
                GateDecision::Suppress { reason } => {
                    // Before suppressing a retried bundled carrier, restore its raw_body and requeue
                    // any coalesced siblings individually so live events are never silently dropped
                    // when their carrier expires or is superseded.
                    unbundle_carrier_and_requeue_siblings(conn, &row.tenant_id, &row.id, now + policy::REQUEUE_DELAY_MS)?;
                    let _ = set_row_terminal_state(conn, &row.id, "suppressed", reason, None, now)?;
                    continue;
                }
                GateDecision::Defer { next_attempt_at, reason } => {
                    if reason == "validation_pending" {
                        conn.execute(
                            "UPDATE outbox SET next_attempt_at=?1, suppression_reason=?2,
                                 validation_pending_since=COALESCE(validation_pending_since, ?4)
                             WHERE id=?3",
                            params![next_attempt_at, reason, row.id, now],
                        )?;
                    } else {
                        conn.execute(
                            "UPDATE outbox SET next_attempt_at=?1, suppression_reason=?2,
                                 validation_pending_since=NULL
                             WHERE id=?3",
                            params![next_attempt_at, reason, row.id],
                        )?;
                    }
                    continue;
                }
            }
            if category == MessageCategory::Event && !row.body.starts_with(COALESCE_PREFIX) && is_fresh_coalesce_carrier(&row) {
                let sibs: Vec<OutboxRow> = coalesce_siblings(conn, &row, now)?
                    .into_iter()
                    .filter(|s| {
                        (!revoked || s.undo_served_ms >= 60_000)
                            && (s.destination_link_id == row.destination_link_id || is_link_authorized(conn, s, now).unwrap_or(false))
                            && matches!(notification(s).map_or(Valid, |it| check(tenant, &s.id, &it)), Valid)
                    })
                    .collect();
                if !sibs.is_empty() {
                    let included = persist_bundle_body(conn, &mut row, &sibs)?;
                    if !included.is_empty() {
                        let marker = format!("coalesced_into:{}", row.id);
                        let mut sup_stmt = conn.prepare_cached(
                            "UPDATE outbox SET delivery_state='suppressed', status='suppressed', suppression_reason=?1,
                                 fence=((fence >> 4) << 4) + 2
                             WHERE id=?2 AND delivery_state='queued'",
                        )?;
                        for s in included {
                            if sup_stmt.execute(params![marker, s.id])? != 1 {
                                return Err(rusqlite::Error::QueryReturnedNoRows);
                            }
                            consumed.insert(s.id.clone());
                        }
                    }
                }
            }
            if is_oauth {
                if let (Some(c), Some((pbase, _, _, st))) = (cfg, oauth_ep_state) {
                    let public_url = db::effective_public_url(tenant, &c.public_url);
                    let refreshed = crate::api::handoff::format_oauth_reconnect_body(
                        &crate::api::handoff::OAuthReconnectRender {
                            label: &st.label,
                            channel_id: &row.channel_id,
                            mode: c.mode,
                            public_url: &public_url,
                            secret: &c.auth_secret,
                            tenant_id: &tenant.id,
                            provider_base: &pbase,
                            cred_rev: st.rev,
                            enable_send: st.enable_send,
                            redirect_uri: &st.redirect_uri,
                            now,
                        },
                    );
                    if refreshed != row.body {
                        row.body = refreshed;
                        conn.execute("UPDATE outbox SET body=?1 WHERE id=?2", params![row.body, row.id])?;
                    }
                }
            }
            if category == MessageCategory::Reminder
                && row.part_index == 0
                && !row.body.trim().is_empty()
                && now.saturating_sub(due) > STALE_REMINDER_MS
                && !row.body.starts_with("Missed reminder")
            {
                let stripped = row.body.strip_prefix("Reminder: ").unwrap_or(&row.body);
                row.body = format!("Missed reminder (was due {}): {stripped}", crate::router::format_local_time(due, &tenant.timezone));
                conn.execute("UPDATE outbox SET body=?1 WHERE id=?2", params![row.body, row.id])?;
            }
        }
        if !claim_single_row(conn, &mut row, now)? {
            continue;
        }
        claimed.push((row, permit));
    }
    tx.commit()?;
    Ok(claimed)
}

pub fn mark_accepted(conn: &Connection, row: &OutboxRow, provider_receipt: Option<&str>) -> rusqlite::Result<bool> {
    if row.fence < 0 || !matches!(row.fence & 15, FENCE_CLAIMED | FENCE_UNCONFIRMED) {
        return Ok(false);
    }
    let now = now_ms();
    let tx = conn.unchecked_transaction()?;
    let conn = &tx;
    let state = if row.channel_id == "desk" { "delivered" } else { "accepted" };
    let rank = if state == "delivered" { FENCE_DELIVERED } else { FENCE_ACCEPTED };
    let confirmed_at = (state == "delivered").then_some(now);
    let unc_fence = ((row.fence >> 4) << 4) | FENCE_UNCONFIRMED;
    let changed = conn.prepare_cached(
        "UPDATE outbox SET delivery_state=?1, status=?2, suppression_reason=NULL,
             provider_receipt=COALESCE(?3, provider_receipt),
             sent_at=COALESCE(sent_at, ?4), confirmed_at=COALESCE(confirmed_at, ?5),
             fence=((fence >> 4) << 4) + ?7
         WHERE id=?6 AND delivery_state IN ('sending','unconfirmed') AND fence IN (?8, ?9)",
    )?
    .execute(params![state, legacy_status_for(state), provider_receipt, now, confirmed_at, row.id, rank, row.fence, unc_fence])?;
    if changed == 0 { tx.commit()?; return Ok(false); }
    let needs_webpush_desk_record = row.channel_id == "web_push"
        && (row.media_json != "[]"
            || is_oauth_reconnect_row(row)
            || (crate::corroborate::is_restricted_secret(&row.body)
                && !row.body.to_ascii_lowercase().contains("/handoff/")))
        && conn
            .prepare_cached("SELECT message_id FROM outbox WHERE id=?1")?
            .query_row([&row.id], |r| r.get::<_, Option<String>>(0))
            .optional()?
            .flatten()
            .is_none();
    if (state == "delivered" && MessageCategory::from_db(&row.category)?.is_proactive()) || needs_webpush_desk_record {
        let sys_tid;
        let tid = match row.thread_id.as_deref() {
            Some(id) => id,
            None => { sys_tid = crate::db::ensure_desk_system_thread(conn, &row.tenant_id)?; &sys_tid }
        };
        let parsed_media: Vec<Value> = if row.media_json == "[]" { Vec::new() } else { serde_json::from_str(&row.media_json).unwrap_or_default() };
        let mid = crate::db::record_message(conn, &row.tenant_id, tid, "desk", None, "out", &row.body, &parsed_media, None)?;
        conn.prepare_cached("UPDATE outbox SET message_id=?1, thread_id=?2 WHERE id=?3")?.execute(params![mid, tid, row.id])?;
    }
    if let Some(receipt) = provider_receipt {
        conn.prepare_cached(
            "UPDATE messages SET external_msg_id=COALESCE(external_msg_id, ?1)
             WHERE tenant_id=?2 AND channel_id=?3 AND direction='out'
               AND id=(SELECT message_id FROM outbox WHERE id=?4 AND tenant_id=?2)",
        )?
        .execute(params![receipt, row.tenant_id, row.channel_id, row.id])?;
    }
    conn.prepare_cached("UPDATE delivery_attempts SET outcome=?1, provider_receipt=COALESCE(?2, provider_receipt), finished_at=?3 WHERE outbox_id=?4 AND outcome IN ('sending','unconfirmed')")?
        .execute(params![state, provider_receipt, now, row.id])?;
    sync_schedule_delivery_state(conn, &row.tenant_id, &row.id, row.dedupe_key.as_deref(), confirmed_at)?;
    record_proactive_dispatch(conn, &row.tenant_id, &row.channel_id, &row.category, now)?;
    if MessageCategory::from_db(&row.category)?.is_proactive() && row.undo_served_ms > 0 {
        crate::corroborate::record_proactive_outcome(conn, &row.tenant_id, &row.category, 0.0, now)?;
    }
    let settled_sibs = settle_coalesced(conn, &row.tenant_id, &row.id, state, provider_receipt, now)?;
    let epoch_str = (row.fence >> 4).to_string();
    let rcpt_bytes = provider_receipt.unwrap_or("").as_bytes();
    let ev_kind = format!("outbox.{state}");
    let mut parts: Vec<&[u8]> = vec![row.channel_id.as_bytes(), row.category.as_bytes(), epoch_str.as_bytes(), rcpt_bytes];
    for s in &settled_sibs { parts.push(s.as_bytes()); }
    let _ = db::append_receipt_ledger(conn, &row.tenant_id, &ev_kind, &row.id, &parts, now)?;
    tx.commit()?;
    Ok(true)
}

pub fn mark_unconfirmed(conn: &Connection, row: &OutboxRow, reason: &str) -> rusqlite::Result<()> {
    let _ = mark_unconfirmed_fenced(conn, row, reason)?;
    Ok(())
}

pub fn mark_unconfirmed_fenced(conn: &Connection, row: &OutboxRow, reason: &str) -> rusqlite::Result<bool> {
    set_row_terminal_state(conn, &row.id, "unconfirmed", reason, Some(row.fence), now_ms())
}

/// Equal-jitter exponential backoff lower-bounded by server `Retry-After` (capped at 900s):
/// `U_k = min(300_000, 5_000 * 2^clamp(k, 0, 6))`, `J_k in [U_k/2, U_k]`, `D_k = max(J_k, R)`.
pub(crate) fn compute_retry_delay_ms(attempts: i64, retry_after_ms: Option<u64>, jitter_unit: f64) -> i64 {
    let clamped = attempts.clamp(0, 6) as u32;
    let upper = (5_000i64 << clamped).min(300_000);
    let half = upper / 2;
    let jitter = half + ((upper - half) as f64 * jitter_unit.clamp(0.0, 1.0)).round() as i64;
    let server = retry_after_ms.unwrap_or(0).min(MAX_RETRY_AFTER_MS) as i64;
    jitter.max(server)
}

fn row_retry_jitter_unit(row_id: &str, attempts: i64, now: i64) -> f64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64 ^ (now as u64) ^ (attempts as u64).rotate_left(13);
    for &b in row_id.as_bytes() {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    h = h.wrapping_add(0x9E37_79B9_7F4A_7C15);
    h = (h ^ (h >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    h ^= h >> 31;
    ((h >> 11) as f64) / ((1u64 << 53) as f64)
}

pub fn mark_retry_or_fail_fenced(conn: &Connection, row: &OutboxRow, attempts: i64, reason: &str) -> rusqlite::Result<bool> {
    mark_retry_or_fail_fenced_after(conn, row, attempts, reason, None)
}

pub fn mark_retry_or_fail_fenced_after(
    conn: &Connection,
    row: &OutboxRow,
    attempts: i64,
    reason: &str,
    retry_after_ms: Option<u64>,
) -> rusqlite::Result<bool> {
    if row.fence < 0 || (row.fence & 15) != FENCE_CLAIMED {
        return Ok(false);
    }
    let now = now_ms();
    let clamped = attempts.clamp(0, 10);
    if clamped >= policy::MAX_SEND_ATTEMPTS {
        return set_row_terminal_state(conn, &row.id, "failed", reason, Some(row.fence), now);
    }
    let jitter_unit = row_retry_jitter_unit(&row.id, clamped, now);
    let backoff_ms = compute_retry_delay_ms(clamped, retry_after_ms, jitter_unit);
    let next_at = now.saturating_add(backoff_ms);
    // Fenced retry: atomically requeues ONLY the matching `sending` fence, NEVER resurrecting `unconfirmed` or terminal states.
    with_savepoint(conn, "row_retry", || {
        let changed = conn.prepare_cached(
            "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason=NULL,
                 next_attempt_at=?1, fence=(((fence >> 4) + 1) << 4) + 1
             WHERE id=?2 AND delivery_state='sending' AND fence=?3",
        )?.execute(params![next_at, row.id, row.fence])?;
        if changed > 0 {
            conn.prepare_cached(
                "UPDATE delivery_attempts SET outcome='failed', error_detail=?1, finished_at=?2
                 WHERE outbox_id=?3 AND outcome='sending'",
            )?.execute(params![reason, now, row.id])?;
            sync_schedule_delivery_state(conn, &row.tenant_id, &row.id, row.dedupe_key.as_deref(), None)?;
        }
        Ok(changed > 0)
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[tokio::test]
    async fn notifications_require_a_fresh_verdict_on_local_and_bridge_claims() {
        use axum::{http::StatusCode, routing::post, Json, Router};
        use serde_json::json;
        for (code, verdict, expected) in [
            (200, "valid", "sending"), (200, "expired", "suppressed"), (200, "superseded", "suppressed"),
            (404, "unknown", "sending"), (405, "unknown", "sending"), (501, "unknown", "sending"),
            (200, "unknown", "queued"), (503, "valid", "queued"), (404, "expired", "suppressed"),
        ] {
            let db = db::open_memory().unwrap();
            let probe = db.clone();
            let app = Router::new().route("/api/notifications/validate", post(move |Json(body): Json<Value>| async move {
                assert!(probe.try_lock().is_ok());
                let item = &body["items"][0];
                assert_eq!(item["responsibility_id"], "work");
                assert_eq!(item["responsibility_revision"], 7);
                let result = json!({"items": [{"id": item["id"], "disposition": verdict}]});
                (StatusCode::from_u16(code).unwrap(), Json(result))
            }));
            let url = format!("http://{}", crate::integration_tests::spawn_router(app).await);
            let now = now_ms();
            let expiry = if code == 404 && verdict == "expired" { now } else { now + 60_000 };
            let bridge = {
                let mut conn = db.lock().unwrap();
                let t = db::ensure_default_tenant(&conn, &url, "", "UTC", 0, 0).unwrap();
                let item = json!({"id":"n", "body":"Update", "responsibility_id":"work",
                    "responsibility_revision":7, "expires_at":expiry});
                let mut cfg = crate::config::Config::from_env();
                cfg.proactive_cap_per_hour = 3;
                crate::proactive::ingest_kageha_notifications(&mut conn, &cfg, &t, &[item], None, now).unwrap();
                if matches!(code, 405 | 503) || verdict == "superseded" {
                    conn.execute("UPDATE outbox SET channel_id='mac_imessage'", []).unwrap();
                    Some(crate::auth::issue_bridge_token(&conn, &t.id).unwrap())
                } else { None }
            };
            let cfg = crate::config::Config::from_env();
            let rows = claim_validated(&db, &cfg, 8, 3, bridge.is_some(), bridge.as_deref().map(|b| ("default", b))).await.unwrap();
            assert_eq!(!rows.is_empty(), expected == "sending");
            let row = db.lock().unwrap().query_row(&format!("SELECT {OUTBOX_SELECT_COLS} FROM outbox"), [], map_outbox).unwrap();
            assert_eq!(row.delivery_state, expected);
            assert_eq!(row.expires_at, Some(expiry));
            assert_eq!(row.attempts, i64::from(expected == "sending"));
            if expected == "queued" { assert!(row.next_attempt_at > now); }
            if expected == "suppressed" { assert_eq!(row.suppression_reason.as_deref(), Some(verdict)); }
        }
    }

    fn utc_ms(iso: &str) -> i64 {
        iso.parse::<Timestamp>().unwrap().as_millisecond()
    }

    fn gate_fixture(zone: &str, start: u8, end: u8) -> (db::Db, Tenant) {
        crate::integration_tests::mem_tenant("http://127.0.0.1:8787", zone, start, end)
    }

    fn policy_at<'a>(conn: &'a Connection, tenant: &'a Tenant, now: i64, cap: usize)
        -> impl Fn(&str, MessageCategory, Option<i64>) -> GateDecision + 'a
    {
        move |ch, category, due| evaluate_policy(conn, tenant, ch, category, due, cap, now).unwrap()
    }

    pub(crate) fn test_request<'a>(
        tenant: &'a Tenant, (channel_id, peer_id): (&'a str, &'a str), category: MessageCategory,
        key: &'a str, body: &'a str, source_due_at: Option<i64>,
    ) -> OutboundRequest<'a> {
        OutboundRequest {
            tenant, channel_id, peer_id, thread_id: None, category, dedupe_key: Some(key),
            body, media: &[], source_due_at, proactive_cap_per_hour: 3,
        }
    }

    #[test]
    fn quiet_hours_respect_owner_timezone_and_allow_interactive_replies() {
        let (db, tenant) = gate_fixture("America/Toronto", 22, 8);
        let conn = db.lock().unwrap();
        let night_ms = utc_ms("2026-07-01T03:30:00Z"); // 23:30 EDT in Toronto
        assert!(in_quiet_hours(night_ms, "America/Toronto", 22, 8));
        let policy = policy_at(&conn, &tenant, night_ms, 3);
        assert!(matches!(policy("imessage", MessageCategory::Reminder, Some(night_ms)), GateDecision::Defer { reason: "quiet_hours", .. }));
        assert_eq!(policy("imessage", MessageCategory::Reply, None), GateDecision::Allow);
    }

    #[test]
    fn enforces_rolling_hourly_proactive_cap_and_24h_expiry() {
        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let noon = utc_ms("2026-07-01T12:00:00Z");
        for i in 0..3 { record_proactive_dispatch(&conn, &tenant.id, "telegram", "reminder", noon - i * 60_000).unwrap(); }
        let policy = policy_at(&conn, &tenant, noon, 3);
        assert!(matches!(policy("telegram", MessageCategory::Event, Some(noon)), GateDecision::Defer { reason: "proactive_hourly_cap", .. }));
        assert_eq!(policy("imessage", MessageCategory::Event, Some(noon)), GateDecision::Allow);
        assert_eq!(policy("imessage", MessageCategory::Reminder, Some(noon - EXPIRED_PROACTIVE_MS - 1000)), GateDecision::Suppress { reason: "expired_over_24h" });
    }

    #[test]
    fn deduplicates_and_backs_off_retries_then_fails_at_5() {
        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let now = utc_ms("2026-07-01T12:00:00Z");
        let req = test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder, "rem:1:due", "Call Alex", Some(now));
        let mut row = enqueue_gated(&conn, &req, now).unwrap().unwrap();
        assert!(enqueue_gated(&conn, &req, now).unwrap().is_none());

        for (att, msg, want) in [(1, "temp error", "queued"), (5, "permanent error", "failed")] {
            let f: i64 = conn.query_row("SELECT fence FROM outbox WHERE id=?1", [&row.id], |r| r.get(0)).unwrap();
            row.fence = ((f >> 4) << 4) | FENCE_CLAIMED;
            conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=?2 WHERE id=?1", params![row.id, row.fence]).unwrap();
            assert!(mark_retry_or_fail_fenced(&conn, &row, att, msg).unwrap());
            assert_eq!(crate::integration_tests::outbox_state(&conn, &row.id).1, want);
        }
    }

    #[test]
    fn voice_call_counted_in_hourly_cap_and_claim_cap() {
        let (db, mut tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let noon = utc_ms("2026-07-01T12:00:00Z");
        for i in 0..3 { record_proactive_dispatch(&conn, &tenant.id, "twilio_voice", "voice_call", noon - i * 60_000).unwrap(); }
        assert!(matches!(policy_at(&conn, &tenant, noon, 3)("twilio_voice", MessageCategory::VoiceCall, Some(noon)), GateDecision::Defer { reason: "proactive_hourly_cap", .. }));

        conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id=?1", [&tenant.id]).unwrap();
        (tenant.quiet_start, tenant.quiet_end) = (0, 0);
        let cap_now = now_ms();
        for idx in 0..3 {
            let dedupe = format!("vc:{idx}");
            enqueue_gated(&conn, &OutboundRequest { proactive_cap_per_hour: 10, ..test_request(&tenant, ("desk", "owner"), MessageCategory::VoiceCall, &dedupe, "Call status", Some(cap_now)) }, cap_now).unwrap();
        }
        assert_eq!(claim_due_outbox_with_cap(&conn, Some("desk"), Some(&tenant.id), 10, 2).unwrap().len(), 2);
        assert_eq!(conn.query_row::<Option<String>, _, _>("SELECT suppression_reason FROM outbox WHERE dedupe_key='vc:2'", [], |r| r.get(0)).unwrap().as_deref(), Some("proactive_hourly_cap"));
        conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE dedupe_key='vc:2'", []).unwrap();
        conn.execute("DROP TABLE outbound_policy_log", []).unwrap();
        assert!(claim_due_outbox_with_cap(&conn, Some("desk"), Some(&tenant.id), 1, 3).is_err());
        assert!(conn.query_row::<bool, _, _>("SELECT delivery_state='queued' FROM outbox WHERE dedupe_key='vc:2'", [], |r| r.get(0)).unwrap());
    }

    #[test]
    fn suspended_tenant_blocked_even_for_desk_and_verify_reply() {
        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let now = utc_ms("2026-07-01T12:00:00Z");
        let desk_row = enqueue_gated(&conn, &test_request(&tenant, ("desk", "owner"), MessageCategory::Reply, "desk-1", "Hi", None), now).unwrap().unwrap();
        let verify_row = enqueue_gated(&conn, &test_request(&tenant, ("telegram", "peer_1"), MessageCategory::VerifyReply, "ver-1", "Verified!", None), now).unwrap().unwrap();
        assert!(is_destination_authorized(&conn, &desk_row, now).unwrap() && is_destination_authorized(&conn, &verify_row, now).unwrap());
        conn.execute("UPDATE tenants SET status='suspended' WHERE id=?1", [&tenant.id]).unwrap();
        assert!(!is_destination_authorized(&conn, &desk_row, now).unwrap() && !is_destination_authorized(&conn, &verify_row, now).unwrap());
    }

    #[test]
    fn quiet_hours_edge_cases_dst_and_zero_cap() {
        for hour in ["00", "09", "17", "23"] { assert!(!in_quiet_hours(utc_ms(&format!("2026-07-01T{hour}:30:00Z")), "UTC", 22, 22)); }
        for (iso, s, e, want) in [
            ("2026-07-01T08:59:59Z", 9, 17, false), ("2026-07-01T09:00:00Z", 9, 17, true),
            ("2026-07-01T16:59:59Z", 9, 17, true), ("2026-07-01T17:00:00Z", 9, 17, false),
            ("2026-07-01T21:59:59Z", 22, 8, false), ("2026-07-01T22:00:00Z", 22, 8, true),
            ("2026-07-02T07:59:59Z", 22, 8, true), ("2026-07-02T08:00:00Z", 22, 8, false),
        ] {
            assert_eq!(in_quiet_hours(utc_ms(iso), "UTC", s, e), want, "{iso}");
        }
        // DST spring-forward & fall-back in America/Toronto
        assert_eq!((local_hour(utc_ms("2026-03-08T06:59:00Z"), "America/Toronto"), local_hour(utc_ms("2026-03-08T07:00:00Z"), "America/Toronto")), (1, 3));
        assert!(in_quiet_hours(utc_ms("2026-03-08T07:00:00Z"), "America/Toronto", 22, 8));
        assert_eq!((local_hour(utc_ms("2026-11-01T05:30:00Z"), "America/Toronto"), local_hour(utc_ms("2026-11-01T06:30:00Z"), "America/Toronto")), (1, 1));
        assert!(in_quiet_hours(utc_ms("2026-11-01T06:30:00Z"), "America/Toronto", 22, 8));

        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let noon = utc_ms("2026-07-01T12:00:00Z");
        assert!(matches!(policy_at(&db.lock().unwrap(), &tenant, noon, 0)("telegram", MessageCategory::Reminder, Some(noon)), GateDecision::Defer { reason: "proactive_hourly_cap", .. }));
    }

    #[test]
    fn reconcile_orphaned_sending_marks_schedule_deliveries_unconfirmed_and_negative_attempts_safe() {
        let (db, tenant) = gate_fixture("UTC", 0, 0);
        let conn = db.lock().unwrap();
        let now = now_ms();
        crate::integration_tests::seed_link_row(&conn, "lnk_tg_99", &tenant.id, "owner", "telegram", "", "99", "TG 99", "active", now);

        let row = enqueue_gated(&conn, &test_request(&tenant, ("telegram", "99"), MessageCategory::Digest, "sched-orphan-1", "Scheduled run", Some(now)), now).unwrap().unwrap();
        conn.execute("INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state) VALUES (?1, 'sched_1', ?2, ?2, ?3, 'queued')", params![tenant.id, now, row.id]).unwrap();
        assert_eq!(claim_due_outbox_with_cap(&conn, Some("telegram"), Some(&tenant.id), 5, 3).unwrap().len(), 1);
        assert_eq!(reconcile_orphaned_sending(&conn, now + 10_000, now + 10_000).unwrap(), 1);
        let (ob_state, sd_state): (String, String) = conn.query_row("SELECT o.delivery_state, sd.delivery_state FROM outbox o JOIN schedule_deliveries sd ON sd.outbox_id = o.id WHERE o.id=?1", [&row.id], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((ob_state.as_str(), sd_state.as_str()), ("unconfirmed", "unconfirmed"));

        // mark_retry_or_fail_fenced with negative attempts does not panic and leaves suppression_reason NULL
        let mut row2 = enqueue_gated(&conn, &test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder, "neg-attempt-1", "Retry me", Some(now)), now).unwrap().unwrap();
        row2.fence = ((row2.fence >> 4) << 4) | FENCE_CLAIMED;
        conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=?2 WHERE id=?1", params![row2.id, row2.fence]).unwrap();
        assert!(mark_retry_or_fail_fenced(&conn, &row2, -3, "transient network hiccup").unwrap());
        let (st2, _, reason2) = crate::integration_tests::outbox_state(&conn, &row2.id);
        assert_eq!((st2.as_str(), reason2), ("queued", None));
    }

    #[test]
    fn dispatch_rewrites_stale_reminder_and_counts_inflight_across_claim_batches() {
        let (db, tenant) = gate_fixture("UTC", 2, 2);
        let conn = db.lock().unwrap();
        let now = now_ms();
        crate::integration_tests::seed_link_row(&conn, "lnk_stale", "default", "owner", "telegram", "bot", "99", "TG", "active", now);

        let three_hours_ago = now - STALE_REMINDER_MS - 3_600_000;
        let meta = DeliveryMeta { destination_link_id: Some("lnk_stale"), provider_account: "bot", ..Default::default() };
        enqueue_gated_with_meta(&conn, &test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder, "stale-rem-1", "Reminder: Take vitamins", Some(three_hours_ago)), &meta, now).unwrap().unwrap();
        let first_batch = claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 1, 2).unwrap();
        assert_eq!(first_batch.len(), 1);
        assert!(first_batch[0].body.starts_with("Missed reminder (was due ") && first_batch[0].body.contains("Take vitamins"));

        for i in 2..=3 {
            let key = format!("cap-rem-{i}");
            let r = OutboundRequest { proactive_cap_per_hour: 2, ..test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder, &key, "Reminder: Check status", Some(now)) };
            enqueue_gated_with_meta(&conn, &r, &meta, now).unwrap().unwrap();
        }
        assert_eq!(claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 5, 2).unwrap().len(), 1);
    }

    #[test]
    fn validation_pending_suppresses_after_max_deferral_window() {
        let (db, tenant) = gate_fixture("UTC", 2, 2);
        let conn = db.lock().unwrap();
        let now = now_ms();
        let row = enqueue_gated_with_meta(&conn, &test_request(&tenant, ("telegram", "99"), MessageCategory::Event, "val-cap-1", "Check alert", Some(now - 35 * 60 * 1000)), &DeliveryMeta { responsibility_id: Some("resp_1"), ..Default::default() }, now).unwrap().unwrap();
        conn.execute("UPDATE outbox SET suppression_reason='validation_pending', next_attempt_at=?1 WHERE id=?2", params![now - 1000, row.id]).unwrap();
        assert!(claim(&conn, None, (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Unknown).unwrap().is_empty());
        let (state, _, reason) = crate::integration_tests::outbox_state(&conn, &row.id);
        assert_eq!((state.as_str(), reason.as_deref()), ("suppressed", Some("validation_unavailable")));

        // Deferred secret_handoff revalidates pending state and refreshes signed URL at dispatch time.
        let mut cfg = crate::config::Config::from_env();
        cfg.public_url = "https://yori.example.com".into();
        let thr = db::create_thread(&conn, "default", "telegram", "99", "sess_sh", "Secret").unwrap();
        db::upsert_pending_decision(&conn, "default", None, &thr.id, "sess_sh", None, "secret_handoff", "ch_1", "Need key", Some(now + 3_600_000), None, None).unwrap();
        let sh_key = format!("secret:default:{}:ch_1", thr.id);
        let sh_req = OutboundRequest {
            thread_id: Some(&thr.id),
            ..test_request(&tenant, ("telegram", "99"), MessageCategory::Question, &sh_key, "Need key\nOpen: https://yori.example.com/handoff/secret/stale_tok", None)
        };
        let sh_row = enqueue_gated(&conn, &sh_req, now).unwrap().unwrap();
        let claimed = claim(&conn, Some(&cfg), (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Valid).unwrap();
        assert_eq!(claimed.len(), 1);
        assert!(!claimed[0].0.body.contains("stale_tok") && claimed[0].0.body.contains("/handoff/secret/"), "deferred secret handoff must refresh signed token: {}", claimed[0].0.body);
        assert_eq!(claimed[0].0.id, sh_row.id);
        // Resolved handoff suppresses cleanly instead of delivering a dead link.
        db::upsert_pending_decision(&conn, "default", None, &thr.id, "sess_sh", None, "secret_handoff", "ch_2", "Done", None, None, None).unwrap();
        db::resolve_pending_decision(&conn, "default", "sess_sh", "secret_handoff", "ch_2", "resolved").unwrap();
        let sh2_key = format!("secret:default:{}:ch_2", thr.id);
        let sh2 = enqueue_gated(&conn, &OutboundRequest { thread_id: Some(&thr.id), ..test_request(&tenant, ("telegram", "99"), MessageCategory::Question, &sh2_key, "Done", None) }, now + 1).unwrap().unwrap();
        let _ = mark_accepted(&conn, &claimed[0].0, Some("rcpt_sh1")).unwrap();
        assert!(claim(&conn, Some(&cfg), (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Valid).unwrap().is_empty());
        assert_eq!(crate::integration_tests::outbox_state(&conn, &sh2.id).2.as_deref(), Some("decision_resolved"));
        // Browser handoff with multi-byte whitespace before vendor `/handoff/` URL never panics or rewrites vendor URL,
        // and re-evaluates loopback/public_url eligibility.
        let vendor_reason = "Sign in at\u{00A0}https://vendor.example/handoff/login";
        db::upsert_pending_decision(&conn, "default", None, &thr.id, "sess_sh", None, "browser_handoff", "bh_20", vendor_reason, None, None, None).unwrap();
        let bh_key = format!("handoff:default:{}:bh_20", thr.id);
        let bh_body = format!("Quick browser step needed: {vendor_reason}\nOpen live browser: https://yori.example.com/handoff/old_tok");
        enqueue_gated(&conn, &OutboundRequest { thread_id: Some(&thr.id), ..test_request(&tenant, ("telegram", "99"), MessageCategory::Question, &bh_key, &bh_body, None) }, now + 2).unwrap().unwrap();
        cfg.public_url = "http://127.0.0.1:4142".into();
        let bh_claimed = claim(&conn, Some(&cfg), (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Valid).unwrap();
        assert_eq!(bh_claimed.len(), 1);
        assert!(bh_claimed[0].0.body.contains(vendor_reason) && !bh_claimed[0].0.body.contains("old_tok") && bh_claimed[0].0.body.contains("no public HTTPS URL"), "must preserve vendor URL and switch to Desk-only CTA on loopback: {}", bh_claimed[0].0.body);
        let _ = mark_accepted(&conn, &bh_claimed[0].0, Some("rcpt_bh20")).unwrap();
        // Tainted secret_handoff rewrites to honest blocked reply instead of silently vanishing.
        conn.execute(
            "INSERT INTO inbound_requests(id,tenant_id,channel_id,peer_id,client_request_id,thread_id,kageha_session_id,raw_text,conversation_kind,admission_state,received_at,created_at,updated_at)
             VALUES('req_taint20','default','telegram','99','cr_taint20',?1,'sess_sh','fwd','owner_forwarded','finished',1000,1000,1000)",
            [&thr.id],
        ).unwrap();
        db::upsert_pending_decision(&conn, "default", None, &thr.id, "sess_sh", None, "secret_handoff", "ch_t20", "Need key", Some(now + 3_600_000), None, None).unwrap();
        let sht_key = format!("secret:default:{}:ch_t20", thr.id);
        enqueue_gated(&conn, &OutboundRequest { thread_id: Some(&thr.id), ..test_request(&tenant, ("telegram", "99"), MessageCategory::Question, &sht_key, "Need key\nOpen: https://yori.example.com/handoff/secret/tok", None) }, now + 3).unwrap().unwrap();
        let sht_claimed = claim(&conn, Some(&cfg), (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Valid).unwrap();
        assert_eq!((sht_claimed.len(), sht_claimed[0].0.category.as_str()), (1, "reply"));
        assert!(sht_claimed[0].0.body.contains("Blocked a credential handoff") && !sht_claimed[0].0.body.contains("/handoff/secret/"));
        // `apr-stale:` includes session_id, is classified as approval non-question,
        // and queued approvals entering quiet hours re-evaluate `decision_policy` even with NULL suppression_reason.
        let sk = stale_approval_dedupe_key("default", "sess_sh", "apr_x", Some(2));
        assert!(sk.contains(":sess_sh:") && is_approval_dedupe_key(&sk) && matches!(parse_question_dedupe_key(&sk, "default", Some(&thr.id)), QuestionKeyParse::NonQuestion));
        let _ = mark_accepted(&conn, &sht_claimed[0].0, Some("rcpt_sht20")).unwrap();
        let hr = local_hour(now, "UTC");
        conn.execute("UPDATE tenants SET quiet_start=?1, quiet_end=?2 WHERE id='default'", params![hr, (hr + 1) % 24]).unwrap();
        conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - 3_600_000, thr.id]).unwrap();
        db::upsert_pending_decision(&conn, "default", None, &thr.id, "sess_sh", None, "approval", "apr_qh20", "Send?", Some(now + 3_600_000), Some(1), None).unwrap();
        let qh_k = approval_dedupe_key_scoped("default", "sess_sh", "apr_qh20", Some(1));
        let qh_row = enqueue_gated(&conn, &OutboundRequest { thread_id: Some(&thr.id), ..test_request(&tenant, ("telegram", "99"), MessageCategory::Approval, &qh_k, "Approve?", None) }, now + 4).unwrap().unwrap();
        conn.execute("UPDATE outbox SET suppression_reason=NULL, next_attempt_at=?1 WHERE id=?2", params![now - 1000, qh_row.id]).unwrap();
        assert!(claim(&conn, Some(&cfg), (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Valid).unwrap().is_empty());
        assert_eq!(crate::integration_tests::outbox_state(&conn, &qh_row.id).2.as_deref(), Some("quiet_hours_decision"));
        // Stale approval warnings (`apr-stale:`) also obey decision quiet-hours policy even with category='reply'.
        let quiet_tenant = db::get_tenant(&conn, "default").unwrap().unwrap();
        let sw_row = enqueue_gated(&conn, &OutboundRequest { thread_id: Some(&thr.id), ..test_request(&quiet_tenant, ("telegram", "99"), MessageCategory::Reply, &sk, "Stale warn", None) }, now + 5).unwrap().unwrap();
        assert_eq!(sw_row.suppression_reason.as_deref(), Some("quiet_hours_decision"));
    }

    #[tokio::test]
    async fn backoff_fifo_cross_account_breaker_starvation_and_decision_guards() {
        use axum::{routing::post, Json, Router};
        use crate::channels::{ChannelCircuitBreaker, CircuitKey, TransportObservation};
        use crate::integration_tests::spawn_router;
        use serde_json::json;

        // 1. Equal-jitter bounds & Retry-After dominance + 900s policy cap.
        for (att, min_ms, max_ms) in [(1, 5_000, 10_000), (2, 10_000, 20_000), (3, 20_000, 40_000), (4, 40_000, 80_000)] {
            assert_eq!(compute_retry_delay_ms(att, None, 0.0), min_ms);
            assert_eq!(compute_retry_delay_ms(att, None, 1.0), max_ms);
            assert_eq!(compute_retry_delay_ms(att, Some(120_000), 0.5), 120_000);
            assert_eq!(compute_retry_delay_ms(att, Some(3_600_000), 0.5), 900_000);
        }

        let (db, tenant) = gate_fixture("UTC", 0, 0);
        let now = now_ms() - 100;
        let t0 = Instant::now();
        {
            let conn = db.lock().unwrap();
            // 2. P1.5: Future retry with suppression_reason=NULL MUST NOT be overtaken by later same-destination reply.
            let r1 = enqueue_gated(&conn, &test_request(&tenant, ("telegram", "42"), MessageCategory::Reply, "fifo:1", "First", None), now).unwrap().unwrap();
            let r2 = enqueue_gated(&conn, &test_request(&tenant, ("telegram", "42"), MessageCategory::Reply, "fifo:2", "Second", None), now + 1).unwrap().unwrap();
            let c1 = claim_batch(&conn, Some("telegram"), Some("default"), 5, 3, None).unwrap();
            assert_eq!((c1.len(), &c1[0].id), (1, &r1.id));
            assert!(mark_retry_or_fail_fenced_after(&conn, &c1[0], 1, "429", Some(30_000)).unwrap());
            let c2 = claim_batch(&conn, Some("telegram"), Some("default"), 5, 3, None).unwrap();
            assert!(c2.is_empty(), "later reply {} must NOT overtake future retry {} with NULL suppression_reason", r2.id, r1.id);

            // 3. Same peer, distinct provider_account: blocked/retrying bot_a MUST NOT block healthy bot_b!
            let meta_b = DeliveryMeta { provider_account: "bot_b", ..Default::default() };
            let rb = enqueue_gated_with_meta(&conn, &test_request(&tenant, ("telegram", "42"), MessageCategory::Reply, "fifo:b", "Bot B", None), &meta_b, now + 2).unwrap().unwrap();
            let cb = claim_batch(&conn, Some("telegram"), Some("default"), 5, 3, None).unwrap();
            assert_eq!((cb.len(), &cb[0].id), (1, &rb.id));

            // 4. P1.8: Non-quiet-hours approval resolved OR expired OR revision-bumped during cooldown -> suppressed, NEVER sent stale!
            let thr = db::create_thread(&conn, "default", "telegram", "77", "sess_cd", "Cooldown").unwrap();
            db::upsert_pending_decision(&conn, "default", None, &thr.id, "sess_cd", Some("t1"), "approval", "apr_cd_res", "Wire", Some(now + 60_000), Some(1), None).unwrap();
            db::upsert_pending_decision(&conn, "default", None, &thr.id, "sess_cd", Some("t2"), "approval", "apr_cd_exp", "Old", Some(now - 1_000), Some(1), None).unwrap();
            db::upsert_pending_decision(&conn, "default", None, &thr.id, "sess_cd", Some("t3"), "approval", "apr_cd_rev", "Bumped", Some(now + 60_000), Some(2), None).unwrap();
            let a_res = enqueue_gated(&conn, &OutboundRequest { thread_id: Some(&thr.id), ..test_request(&tenant, ("telegram", "77"), MessageCategory::Approval, "approval_r:default:1:apr_cd_res", "Apr 1", None) }, now).unwrap().unwrap();
            let a_exp = enqueue_gated(&conn, &OutboundRequest { thread_id: Some(&thr.id), ..test_request(&tenant, ("telegram", "78"), MessageCategory::Approval, "approval_r:default:1:apr_cd_exp", "Apr 2", None) }, now).unwrap().unwrap();
            let a_rev = enqueue_gated(&conn, &OutboundRequest { thread_id: Some(&thr.id), ..test_request(&tenant, ("telegram", "79"), MessageCategory::Approval, "approval_r:default:1:apr_cd_rev", "Apr 3", None) }, now).unwrap().unwrap();
            assert_eq!(db::resolve_pending_decision(&conn, "default", "sess_cd", "approval", "apr_cd_res", "approved").unwrap(), 1);
            let cd_claimed = claim_batch(&conn, Some("telegram"), Some("default"), 10, 3, None).unwrap();
            assert!(cd_claimed.is_empty(), "resolved/expired/superseded approvals must never claim");
            for (id, want) in [(&a_res.id, "decision_resolved"), (&a_exp.id, "expired"), (&a_rev.id, "decision_resolved")] {
                let (st, reason): (String, Option<String>) = conn.query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [id], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
                assert_eq!((st.as_str(), reason.as_deref()), ("suppressed", Some(want)), "row {id}");
            }
        }

        // 5. 50 blocked Telegram peers + 3 healthy channels (desk, linq, email) -> healthy channels selected immediately before LIMIT 8!
        let (db2, t2) = gate_fixture("UTC", 0, 0);
        let breaker = ChannelCircuitBreaker::new();
        {
            let conn = db2.lock().unwrap();
            for i in 0..50 {
                let peer = format!("tg_peer_{i}");
                let key = format!("blk:{i}");
                let meta = DeliveryMeta { provider_account: "bot_blk", ..Default::default() };
                enqueue_gated_with_meta(&conn, &test_request(&t2, ("telegram", &peer), MessageCategory::Reply, &key, "Blocked TG", None), &meta, now - 200 + i).unwrap();
            }
            for (ch, peer, key) in [("desk", "owner", "ok:desk"), ("linq", "+15550001", "ok:linq"), ("email", "a@b.test", "ok:email")] {
                enqueue_gated(&conn, &test_request(&t2, (ch, peer), MessageCategory::Reply, key, "Healthy", None), now - 50).unwrap();
            }
            let p = breaker.try_admit(CircuitKey { tenant_id: "default".into(), channel_id: "telegram".into(), provider_account: "bot_blk".into() }, t0).unwrap();
            p.finish_with_jitter(TransportObservation::RateLimited { retry_after_ms: Some(60_000) }, t0, 0.5);

            let claimed = claim_batch_with_breaker(&conn, None, Some("default"), 8, 3, &breaker, t0 + std::time::Duration::from_secs(1)).unwrap();
            let chans: HashSet<&str> = claimed.iter().map(|(r, _)| r.channel_id.as_str()).collect();
            assert_eq!(chans, HashSet::from(["desk", "linq", "email"]), "all 3 healthy channels must bypass 50 blocked Telegram peers");
        }

        // 6. Circuit opens DURING Kageha /api/notifications/validate -> final transactional claim skips blocked rows!
        let breaker_mid = ChannelCircuitBreaker::new();
        let b_hook = breaker_mid.clone();
        let app = Router::new().route("/api/notifications/validate", post(move |Json(body): Json<Value>| {
            let b_hook = b_hook.clone();
            async move {
                // Trip telegram circuit mid-validation!
                if let Some(p) = b_hook.try_admit(CircuitKey { tenant_id: "default".into(), channel_id: "telegram".into(), provider_account: "bot_mid".into() }, Instant::now()) {
                    p.finish_with_jitter(TransportObservation::RateLimited { retry_after_ms: Some(60_000) }, Instant::now(), 0.5);
                }
                let out: Vec<Value> = body["items"].as_array().unwrap().iter().map(|it| json!({"id": it["id"], "disposition": "valid"})).collect();
                Json(json!({"items": out}))
            }
        }));
        let mock_addr = spawn_router(app).await;
        let db3 = db::open_memory().unwrap();
        {
            let conn = db3.lock().unwrap();
            let t3 = db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
            let meta = DeliveryMeta { provider_account: "bot_mid", result_ref: Some("n_mid"), responsibility_id: Some("r1"), responsibility_revision: Some(1), ..Default::default() };
            enqueue_gated_with_meta(&conn, &test_request(&t3, ("telegram", "88"), MessageCategory::Event, "knotif:mid", "Mid validation", Some(now)), &meta, now).unwrap();
        }
        let cfg3 = crate::config::Config::from_env();
        let mid_claimed = claim_validated_with_breaker(&db3, &cfg3, 8, 3, false, None, Some(&breaker_mid)).await.unwrap();
        assert!(mid_claimed.is_empty(), "circuit opened during Kageha validation must block final transactional claim");
        let st: String = db3.lock().unwrap().query_row("SELECT delivery_state FROM outbox WHERE dedupe_key='knotif:mid'", [], |r| r.get(0)).unwrap();
        assert_eq!(st, "queued", "row must stay queued with zero attempts burned");

        // When KAGEHA_URL is set via Config and tenant.kageha_url is empty (Docker / remote Kageha),
        // claim_validated MUST use effective_kageha(cfg, tenant) instead of failing with Unknown forever!
        let db_env = db::open_memory().unwrap();
        {
            let conn = db_env.lock().unwrap();
            let t_empty = db::ensure_default_tenant(&conn, "", "", "UTC", 0, 0).unwrap();
            let meta = DeliveryMeta { provider_account: "bot_env", result_ref: Some("n_env_ok"), responsibility_id: Some("r1"), responsibility_revision: Some(1), ..Default::default() };
            enqueue_gated_with_meta(&conn, &test_request(&t_empty, ("desk", "owner"), MessageCategory::Reminder, "knotif:env", "Take pills", Some(now)), &meta, now).unwrap();
        }
        let mut cfg_env = crate::config::Config::from_env();
        cfg_env.kageha_url = Some(format!("http://{mock_addr}"));
        let env_claimed = claim_validated(&db_env, &cfg_env, 8, 3, false, None).await.unwrap();
        assert_eq!(env_claimed.len(), 1, "reminder with KAGEHA_URL env override must validate and claim");
    }

    #[test]
    fn secret_aware_coalescing_retry_unbundle_and_webpush_desk_preservation() {
        let (db, tenant) = gate_fixture("UTC", 0, 0);
        let conn = db.lock().unwrap();
        let now = now_ms();

        // 1. Restricted carrier OR sibling never coalesces in build_receipt_preserving_bundle.
        let safe_row = enqueue_gated(&conn, &test_request(&tenant, ("desk", "owner"), MessageCategory::Event, "l6:s1", "Booking code ZPH-8472 confirmed", Some(now)), now).unwrap().unwrap();
        let secret_row = enqueue_gated(&conn, &test_request(&tenant, ("desk", "owner"), MessageCategory::Event, "l6:sec", "Your 2FA code is 482913", Some(now)), now).unwrap().unwrap();
        let safe_sib = enqueue_gated(&conn, &test_request(&tenant, ("desk", "owner"), MessageCategory::Event, "l6:s2", "Reminder: review code changes for 2026", Some(now)), now).unwrap().unwrap();
        assert!(build_receipt_preserving_bundle(&secret_row, std::slice::from_ref(&safe_row)).1.is_empty());
        let cand_sibs = [secret_row.clone(), safe_sib.clone()];
        let (bundled, inc) = build_receipt_preserving_bundle(&safe_row, &cand_sibs);
        assert_eq!(inc.len(), 1);
        assert_eq!(inc[0].id, safe_sib.id);
        assert!(!bundled.contains("482913") && bundled.contains("ZPH-8472") && bundled.contains("2026"));

        // 2. Previously persisted bundle containing a restricted sibling -> retry claim unbundles/requeues restricted
        //    sibling individually so it NEVER rides along or inherits an unrelated receipt!
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, category, body, raw_body, status, delivery_state, suppression_reason, fence, next_attempt_at, source_due_at, created_at)
             VALUES ('ob_l6_car','default','desk','owner','event','While you were quiet (2 updates):\n• Safe carrier\n• DB_PASSWORD=hunter2','Safe carrier','queued','queued',NULL,17,?1,?1,?1),
                    ('ob_l6_sec','default','desk','owner','event','DB_PASSWORD=hunter2',NULL,'suppressed','suppressed','coalesced_into:ob_l6_car',2,?1,?1,?1)",
            params![now - 5_000],
        ).unwrap();
        let claimed = claim_batch(&conn, Some("desk"), Some("default"), 10, 3, None).unwrap();
        let car = claimed.iter().find(|r| r.id == "ob_l6_car").expect("carrier should claim after stripping secret sibling");
        assert_eq!(car.body, "Safe carrier");
        let sec_st: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id='ob_l6_sec'", [], |r| r.get(0)).unwrap();
        assert_eq!(sec_st, "queued", "restricted sibling must be requeued individually");
        assert!(mark_accepted(&conn, car, Some("rcpt_car_only")).unwrap());
        let sec_rcpt: Option<String> = conn.query_row("SELECT provider_receipt FROM outbox WHERE id='ob_l6_sec'", [], |r| r.get(0)).unwrap();
        assert!(sec_rcpt.is_none(), "requeued restricted sibling must NEVER inherit carrier receipt");

        // 3. Web Push lock-screen preview redaction preserves full canonical Desk record idempotently!
        let wp_secret = enqueue_gated(&conn, &test_request(&tenant, ("web_push", "sub_1"), MessageCategory::Reply, "l6:wp_sec", "Your 2FA code is 482913", None), now).unwrap().unwrap();
        let wp_normal = enqueue_gated(&conn, &test_request(&tenant, ("web_push", "sub_1"), MessageCategory::Reply, "l6:wp_ok", "Booking code ZPH-8472 ready", None), now).unwrap().unwrap();
        let p_sec = String::from_utf8(crate::channels::web_push::build_push_payload_bytes_for_test(&wp_secret)).unwrap();
        let p_ok = String::from_utf8(crate::channels::web_push::build_push_payload_bytes_for_test(&wp_normal)).unwrap();
        assert!(p_sec.contains(crate::channels::web_push::REDACTED_PUSH_PREVIEW) && !p_sec.contains("482913"));
        assert!(p_ok.contains("ZPH-8472"));
        let mut wp_sending = wp_secret;
        wp_sending.fence = ((wp_sending.fence >> 4) << 4) | FENCE_CLAIMED;
        conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=?2 WHERE id=?1", params![wp_sending.id, wp_sending.fence]).unwrap();
        assert!(mark_accepted(&conn, &wp_sending, Some("wp_rcpt_1")).unwrap());
        let linked_mid: Option<String> = conn.query_row("SELECT message_id FROM outbox WHERE id=?1", [&wp_sending.id], |r| r.get(0)).unwrap();
        assert!(linked_mid.is_some(), "redacted Web Push must ensure an authenticated Desk record exists");
        let desk_body: String = conn.query_row("SELECT body FROM messages WHERE id=?1", [linked_mid.unwrap()], |r| r.get(0)).unwrap();
        assert!(desk_body.contains("482913") || desk_body.contains("2FA"));
    }

    #[test]
    fn fence_blocks_unconfirmed_resurrection_and_reconciles_single_sibling_attempt() {
        let (db, tenant) = gate_fixture("UTC", 0, 0);
        let conn = db.lock().unwrap();
        let now = now_ms();
        let req = test_request(&tenant, ("telegram", "99"), MessageCategory::Event, "fence:1", "Alert", Some(now));
        enqueue_gated(&conn, &req, now).unwrap().unwrap();
        let claimed = claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert_eq!(claimed.len(), 1);
        reconcile_orphaned_sending(&conn, now + 400_000, now + 1_000).unwrap();
        assert!(!mark_retry_or_fail_fenced(&conn, &claimed[0], 1, "late 429").unwrap());
        let st: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&claimed[0].id], |r| r.get(0)).unwrap();
        assert_eq!(st, "unconfirmed", "stale worker must never resurrect unconfirmed");
        assert!(conn.execute("UPDATE outbox SET fence = (((fence >> 4) + 1) << 4) + 1 WHERE id=?1", [&claimed[0].id]).is_err());
        assert!(conn.execute("UPDATE outbox SET delivery_state='queued', status='queued' WHERE id=?1", [&claimed[0].id]).is_err());
        let mut bad_q = claimed[0].clone();
        bad_q.fence = 1;
        assert!(!mark_accepted(&conn, &bad_q, Some("forged")).unwrap());
        assert!(mark_accepted(&conn, &claimed[0], Some("late_ok")).unwrap());
        let mut bad_acc = claimed[0].clone();
        bad_acc.fence = 6;
        assert!(!mark_retry_or_fail_fenced(&conn, &bad_acc, 5, "forged_fail").unwrap());

        // Explicit unconfirmed -> late acceptance on a coalesced bundle reconciles ONE logical sibling attempt.
        let (db_u, _) = gate_fixture("UTC", 0, 24);
        let conn_u = db_u.lock().unwrap();
        let qt = db::get_tenant(&conn_u, "default").unwrap().unwrap();
        let c1 = enqueue_gated(&conn_u, &test_request(&qt, ("telegram", "55"), MessageCategory::Event, "unc:1", "Carrier", Some(now - 2_000)), now - 2_000).unwrap().unwrap();
        let c2 = enqueue_gated(&conn_u, &test_request(&qt, ("telegram", "55"), MessageCategory::Event, "unc:2", "Sibling", Some(now - 1_000)), now - 1_000).unwrap().unwrap();
        conn_u.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
        conn_u.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
        let cl = claim_due_outbox_with_cap(&conn_u, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert_eq!((cl.len(), cl[0].id.as_str()), (1, c1.id.as_str()));
        mark_unconfirmed(&conn_u, &cl[0], "timeout").unwrap();
        assert!(mark_accepted(&conn_u, &cl[0], Some("rcpt_late")).unwrap());
        let (att_cnt, att_out, att_rcpt): (i64, String, Option<String>) = conn_u.query_row(
            "SELECT COUNT(*), MAX(outcome), MAX(provider_receipt) FROM delivery_attempts WHERE outbox_id=?1",
            [&c2.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!((att_cnt, att_out.as_str(), att_rcpt.as_deref()), (1, "accepted", Some("rcpt_late")));
        // Verify BOTH carrier AND sibling attempts reconciled cleanly to `accepted`.
        let (c1_att_cnt, c1_att_out): (i64, String) = conn_u.query_row(
            "SELECT COUNT(*), MAX(outcome) FROM delivery_attempts WHERE outbox_id=?1",
            [&c1.id], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!((c1_att_cnt, c1_att_out.as_str()), (1, "accepted"));
        assert!(matches!(db::verify_receipt_ledger(&conn_u, "default").unwrap(), db::LedgerVerification::Consistent { entries, .. } if entries >= 2));

        // Exhausted orphaned Desk carrier settles its suppressed siblings to failed (never stranded).
        let (db_d, _) = gate_fixture("UTC", 0, 24);
        let conn_d = db_d.lock().unwrap();
        let qtd = db::get_tenant(&conn_d, "default").unwrap().unwrap();
        let d1 = enqueue_gated(&conn_d, &test_request(&qtd, ("desk", "owner"), MessageCategory::Event, "df:1", "Desk-1", Some(now - 2_000)), now - 2_000).unwrap().unwrap();
        let d2 = enqueue_gated(&conn_d, &test_request(&qtd, ("desk", "owner"), MessageCategory::Event, "df:2", "Desk-2", Some(now - 1_000)), now - 1_000).unwrap().unwrap();
        conn_d.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
        conn_d.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
        let dl = claim_due_outbox_with_cap(&conn_d, Some("desk"), Some("default"), 5, 3).unwrap();
        assert_eq!((dl.len(), dl[0].id.as_str()), (1, d1.id.as_str()));
        conn_d.execute("UPDATE outbox SET attempts=5, next_attempt_at=?1 WHERE id=?2", params![now - 600_000, d1.id]).unwrap();
        reconcile_orphaned_sending(&conn_d, now, now - 300_000).unwrap();
        let d2_state: String = conn_d.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&d2.id], |r| r.get(0)).unwrap();
        assert_eq!(d2_state, "failed", "exhausted orphaned desk carrier must settle coalesced sibling to failed");
    }

    #[test]
    fn facility_location_bundle_preserves_exact_web_push_budget_and_prefers_diverse_updates() {
        let (db, tenant) = gate_fixture("UTC", 0, 0);
        let conn = db.lock().unwrap();
        let now = now_ms();
        let mut carrier = enqueue_gated(&conn, &test_request(&tenant, ("web_push", "sub1"), MessageCategory::Event, "wp:0", &"🚀".repeat(140), Some(now)), now).unwrap().unwrap();
        let sibs: Vec<OutboxRow> = (1..=7).map(|i| {
            let mut r = carrier.clone();
            r.id = format!("ob_wp_{i}");
            r
        }).collect();
        // 8x140 4-byte emoji (zero-vector bodies): exactly 4 total bullets (carrier + 3 siblings) fit under 2360B UTF-8!
        let (bundled, included) = build_receipt_preserving_bundle(&carrier, &sibs);
        assert_eq!(included.len(), 3, "exact 4 total bullets (carrier + 3 siblings) must fit");
        assert_eq!(included.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(), vec!["ob_wp_1", "ob_wp_2", "ob_wp_3"]);
        let (u_bud, j_bud) = crate::channels::web_push::effective_push_body_budgets(&carrier);
        let j_cost: usize = bundled.chars().map(crate::channels::web_push::json_char_cost).sum();
        assert!(bundled.len() <= u_bud && j_cost <= j_bud, "bundle must fit actual Web Push serializer budgets without truncation");

        // Submodular facility-location diversity: 6 near-duplicate CI alerts + 2 distinct flight/wire alerts
        // inside a 7-sibling cap -> both distinct alerts MUST be included ahead of duplicate CI noise!
        carrier.channel_id = "telegram".into();
        carrier.body = "CI pipeline build 401 failed on main branch".into();
        let bodies = [
            "CI pipeline build 402 failed on main branch",
            "CI pipeline build 403 failed on main branch",
            "CI pipeline build 404 failed on main branch",
            "CI pipeline build 405 failed on main branch",
            "CI pipeline build 406 failed on main branch",
            "CI pipeline build 407 failed on main branch",
            "CI pipeline build 408 failed on main branch",
            "Delta flight DL402 gate changed to B14 boarding now",
            "Wire transfer approval expires in 15 minutes",
        ];
        let div_sibs: Vec<OutboxRow> = bodies.iter().enumerate().map(|(i, b)| {
            let mut r = carrier.clone();
            r.id = format!("ob_div_{i}");
            r.body = (*b).into();
            r
        }).collect();
        let (div_body, div_inc) = build_receipt_preserving_bundle(&carrier, &div_sibs);
        assert_eq!(div_inc.len(), COALESCE_MAX_SIBLINGS);
        assert!(div_body.contains("Delta flight DL402") && div_body.contains("Wire transfer approval"),
            "submodular facility-location must prioritize distinct alerts over near-duplicate flood: {div_body}");
    }

    #[test]
    fn retried_bundle_requeues_live_siblings_strips_stale_and_fails_closed_on_legacy_null() {
        let now = now_ms();
        // 1. Suppressing a retried bundled carrier after >24h restores carrier raw_body and requeues live siblings.
        let (db2, _) = gate_fixture("UTC", 0, 24);
        let conn2 = db2.lock().unwrap();
        let qt = db::get_tenant(&conn2, "default").unwrap().unwrap();
        let old = now - EXPIRED_PROACTIVE_MS - 60_000;
        let b1 = enqueue_gated(&conn2, &test_request(&qt, ("telegram", "88"), MessageCategory::Event, "expb:1", "E1", Some(now - 10_000)), now - 10_000).unwrap().unwrap();
        let b2 = enqueue_gated(&conn2, &test_request(&qt, ("telegram", "88"), MessageCategory::Event, "expb:2", "E2", Some(now - 9_000)), now - 9_000).unwrap().unwrap();
        conn2.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
        conn2.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
        let bc = claim_due_outbox_with_cap(&conn2, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert_eq!(bc.len(), 1);
        assert!(mark_retry_or_fail_fenced(&conn2, &bc[0], 1, "502").unwrap());
        conn2.execute("UPDATE outbox SET source_due_at=?1, next_attempt_at=0 WHERE id=?2", params![old, b1.id]).unwrap();
        let live_ok = enqueue_gated(&conn2, &test_request(&db::get_tenant(&conn2, "default").unwrap().unwrap(), ("telegram", "77"), MessageCategory::Reply, "expb:ok", "Alive", None), now).unwrap().unwrap();
        let after = claim_due_outbox_with_cap(&conn2, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert_eq!((after.len(), after[0].id.as_str()), (1, live_ok.id.as_str()));
        let (b1_ds, b1_f, b1_body, b1_raw): (String, i64, String, Option<String>) = conn2.query_row(
            "SELECT delivery_state, fence, body, raw_body FROM outbox WHERE id=?1", [&b1.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        ).unwrap();
        assert_eq!((b1_ds.as_str(), b1_f & 15, b1_body.as_str(), b1_raw), ("suppressed", FENCE_CANCELLED, "E1", None));
        let (b2_ds, b2_f): (String, i64) = conn2.query_row("SELECT delivery_state, fence FROM outbox WHERE id=?1", [&b2.id], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((b2_ds.as_str(), b2_f & 15), ("queued", 1));
        assert!(b2_f >= 17);
        conn2.execute("UPDATE outbox SET next_attempt_at=0 WHERE id=?1", [&b2.id]).unwrap();
        let sib_claim = claim_due_outbox_with_cap(&conn2, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert_eq!((sib_claim.len(), sib_claim[0].id.as_str(), sib_claim[0].body.as_str()), (1, b2.id.as_str(), "E2"));

        // 2. Retried bundle strips expired (>24h stale AND explicit expires_at) siblings before redispatch.
        let (db3, _) = gate_fixture("UTC", 0, 24);
        let conn3 = db3.lock().unwrap();
        let qt3 = db::get_tenant(&conn3, "default").unwrap().unwrap();
        let s1 = enqueue_gated(&conn3, &test_request(&qt3, ("telegram", "99"), MessageCategory::Event, "rb:1", "Keep-1", Some(now - 3_000)), now - 3_000).unwrap().unwrap();
        let s2 = enqueue_gated(&conn3, &test_request(&qt3, ("telegram", "99"), MessageCategory::Event, "rb:2", "Expire-2", Some(now - 2_000)), now - 2_000).unwrap().unwrap();
        let s2b = enqueue_gated(&conn3, &test_request(&qt3, ("telegram", "99"), MessageCategory::Event, "rb:2b", "Stale24h-2b", Some(now - 1_500)), now - 1_500).unwrap().unwrap();
        let s3 = enqueue_gated(&conn3, &test_request(&qt3, ("telegram", "99"), MessageCategory::Event, "rb:3", "Keep-3", Some(now - 1_000)), now - 1_000).unwrap().unwrap();
        conn3.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
        conn3.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
        let first = claim_due_outbox_with_cap(&conn3, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert!(first.len() == 1 && first[0].body.contains("Expire-2") && first[0].body.contains("Stale24h-2b") && first[0].body.contains("Keep-3"));
        assert!(mark_retry_or_fail_fenced(&conn3, &first[0], 1, "502").unwrap());
        conn3.execute("UPDATE outbox SET expires_at=?1 WHERE id=?2", params![now - 1000, s2.id]).unwrap();
        conn3.execute("UPDATE outbox SET source_due_at=?1 WHERE id=?2", params![now - EXPIRED_PROACTIVE_MS - 60_000, s2b.id]).unwrap();
        conn3.execute("UPDATE outbox SET next_attempt_at=0 WHERE id=?1", params![s1.id]).unwrap();
        let retried = claim_due_outbox_with_cap(&conn3, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert!(retried.len() == 1 && retried[0].body.contains("Keep-1") && retried[0].body.contains("Keep-3") && !retried[0].body.contains("Expire-2") && !retried[0].body.contains("Stale24h-2b"));
        assert!(mark_accepted(&conn3, &retried[0], Some("rcpt_retry")).unwrap());
        for (id, exp_ds, exp_rsn, exp_rcpt) in [
            (&s2.id, "suppressed", Some("expired"), None),
            (&s2b.id, "suppressed", Some("expired_over_24h"), None),
            (&s3.id, "accepted", None, Some("rcpt_retry")),
        ] {
            let (ds, rsn, rcpt): (String, Option<String>, Option<String>) = conn3.query_row(
                "SELECT delivery_state, suppression_reason, provider_receipt FROM outbox WHERE id=?1", [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).unwrap();
            assert_eq!(ds.as_str(), exp_ds);
            if exp_rsn.is_some() { assert_eq!(rsn.as_deref(), exp_rsn); }
            assert_eq!(rcpt.as_deref(), exp_rcpt);
        }

        // 3. Legacy retried carrier with raw_body=NULL fails closed when any sibling is dropped, preserving live siblings.
        let (db4, _) = gate_fixture("UTC", 0, 24);
        let conn4 = db4.lock().unwrap();
        let qt4 = db::get_tenant(&conn4, "default").unwrap().unwrap();
        let la = enqueue_gated(&conn4, &test_request(&qt4, ("telegram", "66"), MessageCategory::Event, "leg:a", "Keep-A", Some(now - 3_000)), now - 3_000).unwrap().unwrap();
        let lb = enqueue_gated(&conn4, &test_request(&qt4, ("telegram", "66"), MessageCategory::Event, "leg:b", "Drop-B", Some(now - 2_000)), now - 2_000).unwrap().unwrap();
        let lc = enqueue_gated(&conn4, &test_request(&qt4, ("telegram", "66"), MessageCategory::Event, "leg:c", "Live-C", Some(now - 1_000)), now - 1_000).unwrap().unwrap();
        conn4.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
        conn4.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
        let leg_first = claim_due_outbox_with_cap(&conn4, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert!(leg_first.len() == 1 && mark_retry_or_fail_fenced(&conn4, &leg_first[0], 1, "502").unwrap());
        conn4.execute("UPDATE outbox SET raw_body=NULL, next_attempt_at=0 WHERE id=?1", params![la.id]).unwrap();
        conn4.execute("UPDATE outbox SET expires_at=?1 WHERE id=?2", params![now - 1_000, lb.id]).unwrap();
        assert!(claim_due_outbox_with_cap(&conn4, Some("telegram"), Some("default"), 5, 3).unwrap().is_empty());
        assert_eq!(conn4.query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [&la.id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))).unwrap(), ("suppressed".into(), Some("bundle_unreconstructible".into())));
        assert_eq!(conn4.query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [&lb.id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))).unwrap(), ("suppressed".into(), Some("expired".into())));
        conn4.execute("UPDATE outbox SET next_attempt_at=0 WHERE id=?1", [&lc.id]).unwrap();
        let lc_claim = claim_due_outbox_with_cap(&conn4, Some("telegram"), Some("default"), 5, 3).unwrap();
        assert_eq!((lc_claim.len(), lc_claim[0].id.as_str(), lc_claim[0].body.as_str()), (1, lc.id.as_str(), "Live-C"));
    }

    #[tokio::test]
    async fn claim_validated_retried_bundle_handles_superseded_and_unknown_siblings() {
        use axum::{routing::post, Json, Router};
        let app = Router::new().route("/api/notifications/validate", post(|Json(body): Json<Value>| async move {
            let items = body["items"].as_array().cloned().unwrap_or_default();
            let out: Vec<Value> = items.iter().map(|it| {
                let id = it["id"].as_str().unwrap_or("");
                let disp = match id {
                    "n_sup" | "n_car_sup" => "superseded",
                    "n_unk" => "unknown",
                    _ => "valid",
                };
                serde_json::json!({"id": id, "disposition": disp})
            }).collect();
            Json(serde_json::json!({"items": out}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });

        let (db, _) = gate_fixture("UTC", 0, 24);
        let now = now_ms();
        let (id1, id_sup, id_unk) = {
            let conn = db.lock().unwrap();
            conn.execute("UPDATE tenants SET kageha_url=?1 WHERE id='default'", params![format!("http://{addr}")]).unwrap();
            let qt = db::get_tenant(&conn, "default").unwrap().unwrap();
            let e1 = enqueue_gated(&conn, &test_request(&qt, ("telegram", "55"), MessageCategory::Event, "knotif:1", "Keep-Main", Some(now - 3000)), now - 3000).unwrap().unwrap();
            let e2 = enqueue_gated(&conn, &test_request(&qt, ("telegram", "55"), MessageCategory::Event, "knotif:2", "Drop-Sup", Some(now - 2000)), now - 2000).unwrap().unwrap();
            let e3 = enqueue_gated(&conn, &test_request(&qt, ("telegram", "55"), MessageCategory::Event, "knotif:3", "Requeue-Unk", Some(now - 1000)), now - 1000).unwrap().unwrap();
            conn.execute("UPDATE outbox SET result_ref='n_ok' WHERE id=?1", params![e1.id]).unwrap();
            conn.execute("UPDATE outbox SET result_ref='n_sup' WHERE id=?1", params![e2.id]).unwrap();
            conn.execute("UPDATE outbox SET result_ref='n_unk' WHERE id=?1", params![e3.id]).unwrap();
            conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
            conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
            // First claim bundles all 3, then fails transiently.
            let c1 = claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 5, 3).unwrap();
            assert_eq!(c1.len(), 1);
            assert!(c1[0].body.contains("Drop-Sup") && c1[0].body.contains("Requeue-Unk"));
            assert!(mark_retry_or_fail_fenced(&conn, &c1[0], 1, "502").unwrap());
            conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE id=?1", params![e1.id]).unwrap();
            (e1.id, e2.id, e3.id)
        };
        let cfg_v = crate::config::Config::from_env();
        let claimed = claim_validated(&db, &cfg_v, 5, 3, false, None).await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, id1);
        assert_eq!(claimed[0].body, "Keep-Main", "superseded & unknown siblings must be stripped on retry");
        {
            let conn = db.lock().unwrap();
            let (sup_st, sup_rsn): (String, Option<String>) = conn.query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [&id_sup], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            assert_eq!((sup_st.as_str(), sup_rsn.as_deref()), ("suppressed", Some("superseded")));
            let unk_st: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&id_unk], |r| r.get(0)).unwrap();
            assert_eq!(unk_st, "queued");
            assert!(mark_accepted(&conn, &claimed[0], Some("rcpt_main")).unwrap());
            conn.execute("DELETE FROM outbox", []).unwrap();
        }

        // Case B: Superseded carrier with a still-valid sibling must suppress ONLY the carrier and
        // requeue the valid sibling so it is validated and claimed cleanly on the next pass.
        let (car_id, live_sib_id) = {
            let conn = db.lock().unwrap();
            conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=24 WHERE id='default'", []).unwrap();
            let qt = db::get_tenant(&conn, "default").unwrap().unwrap();
            let c = enqueue_gated(&conn, &test_request(&qt, ("telegram", "56"), MessageCategory::Event, "knotif:car1", "Superseded-Carrier", Some(now - 2000)), now - 2000).unwrap().unwrap();
            let s = enqueue_gated(&conn, &test_request(&qt, ("telegram", "56"), MessageCategory::Event, "knotif:car2", "Valid-Sibling", Some(now - 1000)), now - 1000).unwrap().unwrap();
            conn.execute("UPDATE outbox SET result_ref='n_car_sup' WHERE id=?1", params![c.id]).unwrap();
            conn.execute("UPDATE outbox SET result_ref='n_sib_ok' WHERE id=?1", params![s.id]).unwrap();
            conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
            conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
            let first = claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 5, 3).unwrap();
            assert_eq!(first.len(), 1);
            assert!(first[0].body.contains("Valid-Sibling"));
            assert!(mark_retry_or_fail_fenced(&conn, &first[0], 1, "502").unwrap());
            conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE id=?1", params![c.id]).unwrap();
            (c.id, s.id)
        };
        let first_claim = claim_validated(&db, &cfg_v, 5, 3, false, None).await.unwrap();
        assert!(first_claim.is_empty(), "superseded carrier must not be claimed");
        {
            let conn = db.lock().unwrap();
            let (c_st, c_rsn, c_body, c_raw): (String, Option<String>, String, Option<String>) = conn.query_row(
                "SELECT delivery_state, suppression_reason, body, raw_body FROM outbox WHERE id=?1",
                [&car_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            ).unwrap();
            assert_eq!((c_st.as_str(), c_rsn.as_deref(), c_body.as_str(), c_raw), ("suppressed", Some("superseded"), "Superseded-Carrier", None));
            let s_st: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&live_sib_id], |r| r.get(0)).unwrap();
            assert_eq!(s_st, "queued", "valid sibling must be requeued when carrier is superseded");
            conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE id=?1", [&live_sib_id]).unwrap();
        }
        let second_claim = claim_validated(&db, &cfg_v, 5, 3, false, None).await.unwrap();
        assert_eq!(second_claim.len(), 1);
        assert_eq!((second_claim[0].id.as_str(), second_claim[0].body.as_str()), (live_sib_id.as_str(), "Valid-Sibling"));
    }

    #[test]
    fn receipt_ledger_is_injective_immutable_cascade_safe_and_atomic() {
        // 1. Injective length-prefixed framing prevents NUL-delimiter spoofing ("a\0b"+"c" != "a"+"b\0c").
        let p1 = db::canonical_payload_hash(&[b"a\0b", b"c"]);
        let p2 = db::canonical_payload_hash(&[b"a", b"b\0c"]);
        assert_ne!(p1, p2);
        let z = [0u8; 32];
        assert_ne!(
            db::compute_ledger_entry_hash("default", 1, "a\0b", "c", 1000, &z, &p1),
            db::compute_ledger_entry_hash("default", 1, "a", "b\0c", 1000, &z, &p1),
        );

        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
             VALUES ('t_del', 'del', 'http://127.0.0.1:2', '', 'UTC', 0, 0, 1)", [],
        ).unwrap();
        assert_eq!(db::verify_receipt_ledger(&conn, "default").unwrap(), db::LedgerVerification::Empty);

        let (s1, h1) = db::append_receipt_ledger(&conn, "default", "outbox.accepted", "ob_1", &[b"rcpt_1"], 1000).unwrap();
        let (s2, h2) = db::append_receipt_ledger(&conn, "default", "decision.approval.approved", "ap_1", &[b"rev_1"], 1001).unwrap();
        let _ = db::append_receipt_ledger(&conn, "t_del", "outbox.delivered", "ob_d", &[b"desk"], 1002).unwrap();
        assert_eq!((s1, s2), (1, 2));
        assert_eq!(
            db::verify_receipt_ledger(&conn, "default").unwrap(),
            db::LedgerVerification::Consistent { entries: 2, head_hash: hex::encode(h2) },
        );

        // 2. Direct UPDATE, DELETE, INSERT OR REPLACE, sequence gap, and forged prev_hash are ALL blocked!
        assert!(conn.execute("UPDATE receipt_ledger SET entity_id='tampered' WHERE tenant_id='default' AND seq=1", []).is_err());
        assert!(conn.execute("DELETE FROM receipt_ledger WHERE tenant_id='default' AND seq=2", []).is_err());
        assert!(conn.execute(
            "INSERT OR REPLACE INTO receipt_ledger(tenant_id, seq, event_kind, entity_id, payload_hash, prev_hash, entry_hash, created_at)
             VALUES ('default', 1, 'forged', 'ob_1', ?1, ?2, ?3, 9999)",
            params![p1.as_slice(), z.as_slice(), h1.as_slice()],
        ).is_err(), "recursive_triggers=ON must block INSERT OR REPLACE overwrite");
        assert!(conn.execute(
            "INSERT INTO receipt_ledger(tenant_id, seq, event_kind, entity_id, payload_hash, prev_hash, entry_hash, created_at)
             VALUES ('default', 4, 'gap', 'ob_4', ?1, ?2, ?3, 1005)",
            params![p1.as_slice(), h2.as_slice(), h2.as_slice()],
        ).is_err());
        assert!(conn.execute(
            "INSERT INTO receipt_ledger(tenant_id, seq, event_kind, entity_id, payload_hash, prev_hash, entry_hash, created_at)
             VALUES ('default', 3, 'bad_prev', 'ob_3', ?1, ?2, ?3, 1005)",
            params![p1.as_slice(), z.as_slice(), h2.as_slice()],
        ).is_err());

        // 3. Parent tenant DELETE cascades cleanly without disturbing surviving tenants or foreign_key_check!
        conn.execute("DELETE FROM tenants WHERE id='t_del'", []).unwrap();
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM receipt_ledger WHERE tenant_id='t_del'", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
        assert!(conn.query_row("PRAGMA foreign_key_check", [], |r| r.get::<_, String>(0)).optional().unwrap().is_none());
        assert!(matches!(db::verify_receipt_ledger(&conn, "default").unwrap(), db::LedgerVerification::Consistent { entries: 2, .. }));

        // 4. Tamper detection: flipping 1 byte after dropping immutability trigger fails verification at exact seq!
        conn.execute_batch("DROP TRIGGER receipt_ledger_no_update;").unwrap();
        conn.execute("UPDATE receipt_ledger SET entity_id='ob_evil' WHERE tenant_id='default' AND seq=1", []).unwrap();
        assert!(matches!(
            db::verify_receipt_ledger(&conn, "default").unwrap(),
            db::LedgerVerification::Invalid { first_bad_seq: 1, .. }
        ));
    }

    #[test]
    fn bfs_model_checker_proves_outbox_fence_receipt_and_ledger_invariants() {
        use std::collections::{HashSet, VecDeque};

        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        enum Action {
            Claim,
            Accept,
            Retry,
            ExplicitUnconfirmed,
            PermanentFail,
            CrashOrphan,
            LateAcceptStale,
            StaleWorkerRetry,
            ExpireSibling1,
            ExpireCarrier,
            RevokeLink,
            SuspendTenant,
            RestoreQuarantine,
            RevokeCapability,
            ReleaseUndoHold,
            OwnerCancelUndo,
        }

        const ACTIONS: &[Action] = &[
            Action::Claim, Action::Accept, Action::Retry, Action::ExplicitUnconfirmed,
            Action::PermanentFail, Action::CrashOrphan, Action::LateAcceptStale, Action::StaleWorkerRetry,
            Action::ExpireSibling1, Action::ExpireCarrier, Action::RevokeLink, Action::SuspendTenant,
            Action::RestoreQuarantine, Action::RevokeCapability, Action::ReleaseUndoHold, Action::OwnerCancelUndo,
        ];

        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        struct RowObs {
            state: String,
            reason: Option<String>,
            fence: i64,
            undo_served_ms: i64,
            expired: bool,
            has_receipt: bool,
            attempts_sending: i64,
            attempts_accepted_or_delivered: i64,
            attempts_unconfirmed: i64,
            attempts_failed: i64,
        }

        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        struct Snapshot {
            rows: [RowObs; 3],
            tenant_active: bool,
            link_active: bool,
            cat_revoked: bool,
            global_revoked: bool,
            live_worker: Option<(u8, i64)>,
            stale_worker: Option<(u8, i64)>,
            policy_slots: i64,
            ledger_entries: i64,
            owner_undo_events: i64,
        }

        fn clone_sqlite_memory(src: &Connection) -> Connection {
            let mut dst = Connection::open_in_memory().unwrap();
            {
                let backup = rusqlite::backup::Backup::new(src, &mut dst).unwrap();
                backup.step(-1).unwrap();
            }
            dst.execute_batch("PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON;").unwrap();
            dst
        }

        let worker_key = |w: &Option<OutboxRow>, ids: &[String; 3]| -> Option<(u8, i64)> {
            w.as_ref().map(|r| {
                let idx = ids.iter().position(|id| id == &r.id).expect("unknown worker outbox_id") as u8;
                (idx, r.fence)
            })
        };

        let observe = |conn: &Connection, ids: &[String; 3], live: &Option<OutboxRow>, stale: &Option<OutboxRow>| -> (Snapshot, Option<(i64, [u8; 32])>) {
            let mut rows_vec = Vec::with_capacity(3);
            for id in ids {
                let (state, reason, fence, undo_served_ms, rcpt, exp): (String, Option<String>, i64, i64, Option<String>, Option<i64>) = conn.query_row(
                    "SELECT delivery_state, suppression_reason, fence, undo_served_ms, provider_receipt, expires_at FROM outbox WHERE id=?1",
                    [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
                ).unwrap();
                let (s_cnt, a_cnt, u_cnt, f_cnt): (i64, i64, i64, i64) = conn.query_row(
                    "SELECT
                        COALESCE(SUM(CASE WHEN outcome='sending' THEN 1 ELSE 0 END), 0),
                        COALESCE(SUM(CASE WHEN outcome IN ('accepted','delivered') THEN 1 ELSE 0 END), 0),
                        COALESCE(SUM(CASE WHEN outcome='unconfirmed' THEN 1 ELSE 0 END), 0),
                        COALESCE(SUM(CASE WHEN outcome='failed' THEN 1 ELSE 0 END), 0)
                     FROM delivery_attempts WHERE outbox_id=?1",
                    [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                ).unwrap();
                let norm_reason = reason.map(|r| {
                    if let Some(cid) = r.strip_prefix("coalesced_into:") {
                        let cidx = ids.iter().position(|x| x == cid)
                            .unwrap_or_else(|| panic!("unrecognized coalesced_into target: {cid}"));
                        format!("coalesced_into:{cidx}")
                    } else { r }
                });
                rows_vec.push(RowObs {
                    state, reason: norm_reason, fence, undo_served_ms, expired: exp.is_some(), has_receipt: rcpt.is_some(),
                    attempts_sending: s_cnt, attempts_accepted_or_delivered: a_cnt,
                    attempts_unconfirmed: u_cnt, attempts_failed: f_cnt,
                });
            }
            let tenant_active: bool = conn.query_row("SELECT status='active' FROM tenants WHERE id='default'", [], |r| r.get(0)).unwrap();
            let link_active: bool = conn.query_row("SELECT COALESCE((SELECT status='active' FROM verified_channel_links WHERE id='lnk_m1'), 1)", [], |r| r.get(0)).unwrap();
            let cat_revoked = crate::corroborate::is_capability_revoked(conn, "default", "proactive_undo:event").unwrap();
            let global_revoked = crate::corroborate::is_capability_revoked(conn, "default", "proactive_undo").unwrap();
            let policy_slots: i64 = conn.query_row("SELECT COUNT(*) FROM outbound_policy_log", [], |r| r.get(0)).unwrap();
            let ledger_entries: i64 = conn.query_row("SELECT COUNT(*) FROM receipt_ledger WHERE tenant_id='default'", [], |r| r.get(0)).unwrap();
            let owner_undo_events: i64 = conn.query_row(
                "SELECT COUNT(*) FROM receipt_ledger WHERE tenant_id='default' AND event_kind='outbox.owner_undo'", [], |r| r.get(0),
            ).unwrap();
            let head: Option<(i64, [u8; 32])> = conn.query_row(
                "SELECT seq, entry_hash FROM receipt_ledger WHERE tenant_id='default' ORDER BY seq DESC LIMIT 1",
                [], |r| {
                    let seq: i64 = r.get(0)?;
                    let bytes: Vec<u8> = r.get(1)?;
                    let h: [u8; 32] = bytes.try_into().expect("32-byte ledger hash");
                    Ok((seq, h))
                },
            ).optional().unwrap();
            (Snapshot {
                rows: rows_vec.try_into().unwrap(),
                tenant_active, link_active, cat_revoked, global_revoked,
                live_worker: worker_key(live, ids),
                stale_worker: worker_key(stale, ids),
                policy_slots, ledger_entries, owner_undo_events,
            }, head)
        };

        let check_invariants = |conn: &Connection, channel: &str, before: &Snapshot, parent_head: Option<(i64, [u8; 32])>, action: Action, after: &Snapshot, trace: &[Action]| {
            // 1. Fence monotonicity, absorbing cancellation, non-resurrection, and state-dependent undo_served_ms safety.
            for (idx, (b, a)) in before.rows.iter().zip(&after.rows).enumerate() {
                assert!(a.fence >= b.fence, "[{channel}] row {idx} fence regressed {} -> {} on {action:?} trace={trace:?}", b.fence, a.fence);
                if b.state == "cancelled" {
                    assert_eq!(a.state, "cancelled", "[{channel}] cancelled row {idx} is absorbing, moved to {} trace={trace:?}", a.state);
                    assert!(!a.has_receipt && a.attempts_accepted_or_delivered == 0 && a.attempts_sending == 0,
                        "[{channel}] cancelled row {idx} acquired delivery evidence trace={trace:?}");
                }
                if matches!(b.state.as_str(), "unconfirmed" | "accepted" | "delivered") {
                    assert!(
                        !matches!(a.state.as_str(), "queued" | "sending" | "held"),
                        "[{channel}] row {idx} resurrected {} -> {} on {action:?} trace={trace:?}", b.state, a.state
                    );
                }
                if b.undo_served_ms >= 60_000 {
                    assert!(a.undo_served_ms >= 60_000, "[{channel}] completed undo grace lost on row {idx}: {} -> {} trace={trace:?}", b.undo_served_ms, a.undo_served_ms);
                }
                if a.state == "held" && a.reason.as_deref() == Some("held_undo") {
                    assert!(a.undo_served_ms < 0, "[{channel}] held_undo row {idx} must record negative pending grace, got {} trace={trace:?}", a.undo_served_ms);
                }
                if action == Action::ReleaseUndoHold && b.state == "held" && b.reason.as_deref() != Some("held_undo") {
                    assert_eq!(a.state, "held", "[{channel}] ReleaseUndoHold illegally released non-undo hold ({:?}) on row {idx} trace={trace:?}", b.reason);
                }
                // 2. No duplicate accepted/delivered attempts (catches Desk orphan double-delivered bug!).
                assert!(a.attempts_accepted_or_delivered <= 1, "[{channel}] row {idx} duplicate accepted/delivered attempts={} trace={trace:?}", a.attempts_accepted_or_delivered);
                // 3. Zero stale `sending` attempts once row leaves `sending`.
                if a.state != "sending" {
                    assert_eq!(a.attempts_sending, 0, "[{channel}] row {idx} in {} has open sending attempt trace={trace:?}", a.state);
                }
                // 4. Carrier-sibling attempt agreement on accepted/delivered/unconfirmed.
                if matches!(a.state.as_str(), "accepted" | "delivered") {
                    assert_eq!(a.attempts_accepted_or_delivered, 1, "[{channel}] row {idx} in {} missing accepted/delivered attempt trace={trace:?}", a.state);
                    assert_eq!(a.attempts_unconfirmed, 0, "[{channel}] row {idx} in {} still has unconfirmed attempt trace={trace:?}", a.state);
                }
                if a.state == "unconfirmed" {
                    assert!(a.attempts_unconfirmed >= 1, "[{channel}] row {idx} in unconfirmed missing unconfirmed attempt trace={trace:?}");
                }
                // 5. Revoked-link / suspended-tenant exclusion: no new transition into `sending` while unauthorized.
                if (!before.tenant_active || (channel != "desk" && !before.link_active)) && b.state != "sending" {
                    assert_ne!(a.state, "sending", "[{channel}] unauthorized row {idx} entered sending trace={trace:?}");
                }
            }
            // 6. Zero stranded coalesced siblings under ANY non-live carrier.
            for (idx, r) in after.rows.iter().enumerate() {
                if r.state == "suppressed" {
                    if let Some(ci) = r.reason.as_deref().and_then(|s| s.strip_prefix("coalesced_into:")).and_then(|s| s.parse::<usize>().ok()) {
                        let c_state = after.rows[ci].state.as_str();
                        assert!(
                            matches!(c_state, "queued" | "sending"),
                            "[{channel}] sibling {idx} stranded in suppressed under carrier {ci} in state {c_state} after {action:?} trace={trace:?}"
                        );
                    }
                }
            }
            // 7. Exact 1:1 proactive policy slot per physical delivered carrier in this all-Event fixture.
            let physical_delivered_carriers = after.rows.iter().filter(|r| {
                matches!(r.state.as_str(), "accepted" | "delivered")
                    && !r.reason.as_deref().is_some_and(|s| s.starts_with("coalesced_into:"))
            }).count() as i64;
            assert_eq!(after.policy_slots, physical_delivered_carriers,
                "[{channel}] proactive policy slots {} != physical carriers {} trace={trace:?}", after.policy_slots, physical_delivered_carriers);
            // 8. Owner-undo ledger exactness: exactly 1 `outbox.owner_undo` event per newly cancelled row.
            let new_cancels = before.rows.iter().zip(&after.rows).filter(|(b, a)| b.state != "cancelled" && a.state == "cancelled").count() as i64;
            assert_eq!(after.owner_undo_events - before.owner_undo_events, new_cancels,
                "[{channel}] owner_undo ledger delta mismatch on {action:?} trace={trace:?}");
            // 9. Cryptographic SHA-256 receipt ledger consistency AND exact parent-prefix inclusion on EVERY edge!
            assert!(after.ledger_entries >= before.ledger_entries, "[{channel}] ledger shrank trace={trace:?}");
            if let Some((p_seq, p_hash)) = parent_head {
                let inc = db::verify_ledger_prefix_inclusion(conn, "default", p_seq, &p_hash).unwrap();
                assert!(matches!(inc.checkpoint, db::CheckpointStatus::Anchored { .. }) && inc.is_healthy(),
                    "[{channel}] parent ledger prefix inclusion broken after {action:?}: {inc:?} trace={trace:?}");
            } else {
                assert!(
                    !matches!(db::verify_receipt_ledger(conn, "default").unwrap(), db::LedgerVerification::Invalid { .. }),
                    "[{channel}] receipt ledger broken after {action:?} trace={trace:?}"
                );
            }
        };

        let apply_action = |conn: &mut Connection, channel: &str, ids: &[String; 3], live: &mut Option<OutboxRow>, stale: &mut Option<OutboxRow>, act: Action, t: i64| {
            match act {
                Action::Claim => {
                    let _ = conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE delivery_state='queued'", []);
                    let cl = claim_due_outbox_with_cap(conn, Some(channel), Some("default"), 1, 3).unwrap();
                    if let Some(r) = cl.into_iter().next() {
                        if live.is_some() { *stale = live.take(); }
                        *live = Some(r);
                    }
                }
                Action::Accept => if let Some(w) = live.take() {
                    let _ = mark_accepted(conn, &w, Some("rcpt_bfs")).unwrap();
                    *stale = Some(w);
                },
                Action::Retry => if let Some(w) = live.take() {
                    let _ = mark_retry_or_fail_fenced(conn, &w, w.attempts, "502").unwrap();
                    *stale = Some(w);
                },
                Action::ExplicitUnconfirmed => if let Some(w) = live.take() {
                    mark_unconfirmed(conn, &w, "timeout").unwrap();
                    *stale = Some(w);
                },
                Action::PermanentFail => if let Some(w) = live.take() {
                    let _ = mark_retry_or_fail_fenced(conn, &w, 5, "perm_500").unwrap();
                    *stale = Some(w);
                },
                Action::CrashOrphan => {
                    let _ = conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE delivery_state='sending'", []);
                    let _ = reconcile_orphaned_sending(conn, t, t).unwrap();
                    if let Some(w) = live.take() { *stale = Some(w); }
                }
                Action::LateAcceptStale => if let Some(w) = stale.as_ref() {
                    let _ = mark_accepted(conn, w, Some("rcpt_late")).unwrap();
                },
                Action::StaleWorkerRetry => if let Some(w) = stale.as_ref() {
                    let _ = mark_retry_or_fail_fenced(conn, w, 1, "stale_429").unwrap();
                },
                Action::ExpireSibling1 => {
                    let _ = conn.execute("UPDATE outbox SET expires_at=1 WHERE id=?1", [&ids[1]]);
                }
                Action::ExpireCarrier => {
                    let _ = conn.execute("UPDATE outbox SET expires_at=1 WHERE id=?1", [&ids[0]]);
                }
                Action::RevokeLink => if channel != "desk" {
                    let _ = crate::auth::revoke_channel_link(conn, "default", "lnk_m1").unwrap();
                },
                Action::SuspendTenant => {
                    let _ = db::set_tenant_status(conn, "default", "suspended").unwrap();
                }
                Action::RestoreQuarantine => {
                    let _ = quarantine_restored_external_rows(conn, t).unwrap();
                }
                Action::RevokeCapability => {
                    for k in 0..3 {
                        let _ = crate::corroborate::record_proactive_outcome(conn, "default", "event", 1.0, t + k).unwrap();
                    }
                }
                Action::ReleaseUndoHold => {
                    let _ = conn.execute("UPDATE outbox SET next_attempt_at=?1 WHERE delivery_state='held' AND suppression_reason='held_undo'", [t]);
                    let _ = release_due_undo_holds(conn, t).unwrap();
                }
                Action::OwnerCancelUndo => {
                    let _ = cancel_held_outbox_row(conn, "default", None, None).unwrap();
                }
            }
        };

        let t0 = std::time::Instant::now();
        let mut total_states = 0usize;
        let mut total_edges = 0usize;
        let base_now = now_ms();
        const MAX_STATES_PER_CHANNEL: usize = 180;

        for channel in ["telegram", "desk"] {
            let (template_db, _) = gate_fixture("UTC", 0, 24);
            let ids: [String; 3] = {
                let conn = template_db.lock().unwrap();
                if channel != "desk" {
                    conn.execute(
                        "INSERT INTO verified_channel_links(id, tenant_id, channel_id, provider_account, peer_id, status, verified_at, updated_at)
                         VALUES ('lnk_m1','default',?1,'bot_m','peer_m','active',1000,1000)",
                        [channel],
                    ).unwrap();
                }
                let qt = db::get_tenant(&conn, "default").unwrap().unwrap();
                let link_opt = (channel != "desk").then_some("lnk_m1");
                let acct = if channel != "desk" { "bot_m" } else { "" };
                let peer = if channel != "desk" { "peer_m" } else { "owner" };
                let mut out_ids = Vec::with_capacity(3);
                for k in 0..3 {
                    let key = format!("bfs:{channel}:{k}");
                    let body = format!("Update {k} on {channel}");
                    let req = OutboundRequest {
                        tenant: &qt, channel_id: channel, peer_id: peer, thread_id: None,
                        category: MessageCategory::Event, dedupe_key: Some(&key), body: &body,
                        media: &[], source_due_at: Some(base_now - (3 - k as i64) * 1000), proactive_cap_per_hour: 3,
                    };
                    let meta = DeliveryMeta { destination_link_id: link_opt, provider_account: acct, ..Default::default() };
                    let row = enqueue_gated_with_meta(&conn, &req, &meta, base_now - (3 - k as i64) * 1000).unwrap().unwrap();
                    out_ids.push(row.id);
                }
                conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
                conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
                out_ids.try_into().unwrap()
            };

            let init_conn = clone_sqlite_memory(&template_db.lock().unwrap());
            let (init_snap, init_head) = observe(&init_conn, &ids, &None, &None);
            let mut visited = HashSet::<Snapshot>::new();
            let mut queue = VecDeque::<(Vec<Action>, Connection, Option<OutboxRow>, Option<OutboxRow>, Snapshot, Option<(i64, [u8; 32])>)>::new();
            visited.insert(init_snap.clone());
            queue.push_back((Vec::new(), init_conn, None, None, init_snap, init_head));

            let (mut ch_states, mut ch_edges) = (0usize, 0usize);
            let (mut saw_accepted_bundle, mut saw_unconfirmed_bundle, mut saw_quarantined_bundle, mut saw_expiry_drop) = (false, false, false, false);
            let (mut saw_undo_release_deliver, mut saw_owner_cancel_undo) = (false, false);

            while let Some((trace, parent_conn, parent_live, parent_stale, before, parent_head)) = queue.pop_front() {
                ch_states += 1;
                if trace.len() >= 5 || ch_states >= MAX_STATES_PER_CHANNEL { continue; }
                let has_held_undo = before.rows.iter().any(|r| r.state == "held" && r.reason.as_deref() == Some("held_undo"));
                for &act in ACTIONS {
                    let enabled = match act {
                        Action::Accept | Action::Retry | Action::ExplicitUnconfirmed | Action::PermanentFail => before.live_worker.is_some(),
                        Action::LateAcceptStale | Action::StaleWorkerRetry => before.stale_worker.is_some(),
                        Action::ExpireSibling1 => !before.rows[1].expired && matches!(before.rows[1].state.as_str(), "queued" | "suppressed"),
                        Action::ExpireCarrier => !before.rows[0].expired && matches!(before.rows[0].state.as_str(), "queued" | "sending"),
                        Action::RevokeLink => channel != "desk" && before.link_active,
                        Action::SuspendTenant => before.tenant_active,
                        Action::RestoreQuarantine => channel != "desk",
                        Action::RevokeCapability => !before.cat_revoked && before.rows.iter().any(|r| r.state == "queued"),
                        Action::ReleaseUndoHold | Action::OwnerCancelUndo => has_held_undo,
                        Action::Claim => before.rows.iter().any(|r| r.state == "queued"),
                        Action::CrashOrphan => before.rows.iter().any(|r| r.state == "sending"),
                    };
                    if !enabled { continue; }
                    let mut next_trace = trace.clone();
                    next_trace.push(act);
                    let mut child_conn = clone_sqlite_memory(&parent_conn);
                    let (mut child_live, mut child_stale) = (parent_live.clone(), parent_stale.clone());
                    let t = base_now + (next_trace.len() as i64) * 120_000;
                    apply_action(&mut child_conn, channel, &ids, &mut child_live, &mut child_stale, act, t);
                    let (after, child_head) = observe(&child_conn, &ids, &child_live, &child_stale);
                    check_invariants(&child_conn, channel, &before, parent_head, act, &after, &next_trace);

                    if after.rows.iter().all(|r| matches!(r.state.as_str(), "accepted" | "delivered")) {
                        saw_accepted_bundle = true;
                    }
                    if after.rows.iter().all(|r| r.state == "unconfirmed") {
                        saw_unconfirmed_bundle = true;
                    }
                    if after.rows.iter().all(|r| r.state == "held" && r.reason.as_deref() == Some("restored_from_backup_requires_reconciliation")) {
                        saw_quarantined_bundle = true;
                    }
                    if after.rows.iter().any(|r| r.state == "suppressed" && r.reason.as_deref() == Some("expired")) {
                        saw_expiry_drop = true;
                    }
                    if after.rows.iter().any(|r| matches!(r.state.as_str(), "accepted" | "delivered") && r.undo_served_ms >= 60_000) {
                        saw_undo_release_deliver = true;
                    }
                    if after.rows.iter().any(|r| r.state == "cancelled" && r.reason.as_deref() == Some("owner_undo")) {
                        saw_owner_cancel_undo = true;
                    }
                    ch_edges += 1;
                    if visited.insert(after.clone()) && ch_states + queue.len() < MAX_STATES_PER_CHANNEL {
                        queue.push_back((next_trace, child_conn, child_live, child_stale, after, child_head));
                    }
                }
            }

            // Explicit depth-5 witness replay for `RevokeCapability -> Claim -> ReleaseUndoHold -> Claim -> Accept`
            // if bounded BFS queue cap filled before reaching depth 5, guaranteeing zero blind spot!
            if !saw_undo_release_deliver {
                let witness = [Action::RevokeCapability, Action::Claim, Action::ReleaseUndoHold, Action::Claim, Action::Accept];
                let mut w_conn = clone_sqlite_memory(&template_db.lock().unwrap());
                let (mut w_live, mut w_stale) = (None, None);
                let (mut w_prev, mut w_head) = observe(&w_conn, &ids, &w_live, &w_stale);
                for (i, &act) in witness.iter().enumerate() {
                    let t = base_now + (i as i64 + 1) * 120_000;
                    apply_action(&mut w_conn, channel, &ids, &mut w_live, &mut w_stale, act, t);
                    let (w_next, next_head) = observe(&w_conn, &ids, &w_live, &w_stale);
                    check_invariants(&w_conn, channel, &w_prev, w_head, act, &w_next, &witness[..=i]);
                    w_prev = w_next;
                    w_head = next_head;
                    ch_edges += 1;
                }
                if w_prev.rows.iter().any(|r| matches!(r.state.as_str(), "accepted" | "delivered") && r.undo_served_ms >= 60_000) {
                    saw_undo_release_deliver = true;
                }
            }

            assert!(ch_states >= 80 && ch_edges >= 300, "[{channel}] BFS explored too few states ({ch_states}) / edges ({ch_edges})");
            assert!(saw_accepted_bundle && saw_unconfirmed_bundle && saw_expiry_drop && saw_undo_release_deliver && saw_owner_cancel_undo,
                "[{channel}] BFS coverage failed: acc={saw_accepted_bundle} unconf={saw_unconfirmed_bundle} exp={saw_expiry_drop} undo_rel_deliv={saw_undo_release_deliver} cancel_undo={saw_owner_cancel_undo}");
            if channel != "desk" {
                assert!(saw_quarantined_bundle, "[{channel}] BFS did not reach restore quarantine");
            }
            total_states += ch_states;
            total_edges += ch_edges;
        }
        assert!(
            total_states >= 360 && total_edges >= 1727,
            "BFS coverage regressed below baseline: states={total_states} (need >= 360), edges={total_edges} (need >= 1727)"
        );
        eprintln!("BFS model checker verified {total_states} distinct canonical states across {total_edges} real SQLite transitions in {:?} with 0 invariant violations.", t0.elapsed());
    }

    #[test]
    fn p1_undo_channel_isolation_and_overnight_validation_grace() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 2, 2).unwrap();
        db::set_undo_grace_ms(&conn, &tenant.id, 30_000).unwrap();
        let now = now_ms();

        // P1 #16: Telegram `undo` must NOT cancel a held email row! Desk (`peer_filter = None`) CAN cancel it.
        let req_email = test_request(&tenant, ("email", "alice@example.com"), MessageCategory::Reminder, "undo-iso-1", "Email reminder", Some(now));
        let meta = DeliveryMeta { allow_undo_hold: true, ..Default::default() };
        let email_row = enqueue_gated_with_meta(&conn, &req_email, &meta, now).unwrap().unwrap();
        assert_eq!(email_row.delivery_state, "held");
        assert_eq!(
            cancel_held_outbox_row(&conn, &tenant.id, None, Some(("telegram", "12345"))).unwrap(),
            CancelOutboxOutcome::NotFound,
            "Telegram undo must not cancel held email delivery"
        );
        let state_after_tg: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&email_row.id], |r| r.get(0)).unwrap();
        assert_eq!(state_after_tg, "held");
        assert_eq!(cancel_held_outbox_row(&conn, &tenant.id, None, None).unwrap(), CancelOutboxOutcome::Cancelled);

        // P1 #19: Overnight reminder (due 9h ago) gets full 30m validation retry grace from first failure, not due_at!
        let due_9h_ago = now - 9 * 3600 * 1000;
        let req_rem = test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder, "overnight-val-1", "Take meds", Some(due_9h_ago));
        let rem_meta = DeliveryMeta { responsibility_id: Some("resp_overnight"), ..Default::default() };
        let rem_row = enqueue_gated_with_meta(&conn, &req_rem, &rem_meta, now).unwrap().unwrap();
        // 1st Unknown check -> deferred 15s and stamps validation_pending_since = now
        assert!(claim(&conn, None, (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Unknown).unwrap().is_empty());
        // Advance next_attempt_at to simulate 2nd check 20s later -> MUST STILL defer (NOT suppress!)
        conn.execute("UPDATE outbox SET next_attempt_at=?1 WHERE id=?2", params![now - 1000, rem_row.id]).unwrap();
        assert!(claim(&conn, None, (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Unknown).unwrap().is_empty());
        let (st2, reason2): (String, Option<String>) = conn
            .query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [&rem_row.id], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(st2, "queued", "overnight reminder must not vanish after 20s validation blip");
        assert_eq!(reason2.as_deref(), Some("validation_pending"));
        // After >30m of sustained validation failure -> now suppresses cleanly
        conn.execute(
            "UPDATE outbox SET validation_pending_since=?1, next_attempt_at=?2 WHERE id=?3",
            params![now - 31 * 60 * 1000, now - 1000, rem_row.id],
        ).unwrap();
        assert!(claim(&conn, None, (Some("telegram"), Some("default"), 5, None), 3, None, Instant::now(), |_, _, _| Unknown).unwrap().is_empty());
        let (st3, reason3): (String, Option<String>) = conn
            .query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [&rem_row.id], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(st3, "suppressed");
        assert_eq!(reason3.as_deref(), Some("validation_unavailable"));
    }

    #[tokio::test]
    async fn overdue_multipart_reminder_and_atomic_group_undo_and_schedule_agg() {
        use axum::{http::StatusCode, routing::post, Json, Router};
        use serde_json::json;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (db, tenant) = gate_fixture("UTC", 0, 0);
        let cfg = crate::config::Config::from_env();
        let now = now_ms();
        let due_3h_ago = now - 3 * 3600 * 1000;

        // 1. Overdue multi-part reminder (text + 2 files on Telegram): part 0 gets Missed reminder prefix,
        // parts 1 & 2 stay empty body -> strictly 3 physical Telegram HTTP calls (never 5)!
        let send_hits = Arc::new(AtomicUsize::new(0));
        let hits_c = send_hits.clone();
        let tg_mock = Router::new().route(
            "/botTOKEN/{method}",
            post(move || {
                let h = hits_c.clone();
                async move {
                    let n = h.fetch_add(1, Ordering::SeqCst) + 1;
                    (StatusCode::OK, Json(json!({ "ok": true, "result": { "message_id": n } })))
                }
            }),
        );
        let tg_addr = crate::integration_tests::spawn_router(tg_mock).await;
        let media = vec![
            json!({ "url": "https://example.com/a.pdf", "name": "a.pdf", "mime_type": "application/pdf" }),
            json!({ "url": "https://example.com/b.pdf", "name": "b.pdf", "mime_type": "application/pdf" }),
        ];
        let dest = crate::proactive::ProactiveDest::Verified {
            channel_id: "telegram".into(),
            peer_id: "42".into(),
            thread_id: None,
            link_id: Some("lnk_tg_over".into()),
            provider_account: "bot".into(),
        };
        let claimed = {
            let conn = db.lock().unwrap();
            conn.execute(
                "INSERT INTO verified_channel_links(id, tenant_id, channel_id, provider_account, peer_id, status, verified_at, updated_at)
                 VALUES ('lnk_tg_over', 'default', 'telegram', 'bot', '42', 'active', ?1, ?1)",
                [now],
            ).unwrap();
            let first = crate::proactive::enqueue_for_dest(
                &conn, &cfg, &tenant, &dest, now,
                crate::proactive::ProactiveItem {
                    thread_id_override: None,
                    category: MessageCategory::Reminder,
                    dedupe_key: "rem:overdue:multi",
                    body: "Reminder: Send Q4 packet",
                    media: &media,
                    source_due_at: due_3h_ago,
                    meta: DeliveryMeta { result_ref: Some("sched_over"), ..Default::default() },
                },
            ).unwrap().unwrap();
            conn.execute(
                "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
                 VALUES ('default', 'sched_over', ?1, 0, ?2, 'queued')",
                params![due_3h_ago, first.id],
            ).unwrap();
            claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 10, 3).unwrap()
        };
        assert_eq!(claimed.len(), 3, "text + 2 files must claim 3 gated rows");
        assert!(claimed[0].body.starts_with("Missed reminder (was due "), "part 0 must be formatted stale: {}", claimed[0].body);
        assert!(claimed[1].body.is_empty(), "media-only part 1 must keep empty body, got: {:?}", claimed[1].body);
        assert!(claimed[2].body.is_empty(), "media-only part 2 must keep empty body, got: {:?}", claimed[2].body);

        let http = reqwest::Client::new();
        let tg_cfg = crate::config::TelegramConfig {
            api_base: format!("http://{tg_addr}"),
            bot_token: Some("TOKEN".into()),
            ..Default::default()
        };
        for (idx, row) in claimed.iter().enumerate() {
            let parsed_media: Vec<Value> = serde_json::from_str(&row.media_json).unwrap();
            let rcpt = crate::channels::telegram::send(&http, &tg_cfg, &row.peer_id, &row.body, &parsed_media, None).await.unwrap();
            assert!(rcpt.is_some());
            let conn = db.lock().unwrap();
            assert!(mark_accepted(&conn, row, rcpt.as_deref()).unwrap());
            let sd_state: String = conn.query_row(
                "SELECT delivery_state FROM schedule_deliveries WHERE schedule_id='sched_over'",
                [], |r| r.get(0),
            ).unwrap();
            if idx < 2 {
                assert_ne!(sd_state, "accepted", "schedule_deliveries must NOT report accepted while sibling parts are still sending");
            } else {
                assert_eq!(sd_state, "accepted", "schedule_deliveries must report accepted once all parts complete");
            }
        }
        assert_eq!(send_hits.load(Ordering::SeqCst), 3, "strictly 3 physical Telegram sends (never 5)");

        // 2. Atomic multi-part undo cancels ALL held parts and marks schedule_deliveries cancelled!
        let conn = db.lock().unwrap();
        db::set_undo_grace_ms(&conn, "default", 30_000).unwrap();
        let next_window = now + 3_700_000;
        let undo_first = crate::proactive::enqueue_for_dest(
            &conn, &cfg, &tenant, &dest, next_window,
            crate::proactive::ProactiveItem {
                thread_id_override: None,
                category: MessageCategory::Digest,
                dedupe_key: "dig:undo:multi",
                body: "Digest with 2 files",
                media: &media,
                source_due_at: next_window,
                meta: DeliveryMeta { result_ref: Some("sched_undo"), ..Default::default() },
            },
        ).unwrap().unwrap();
        conn.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES ('default', 'sched_undo', ?1, 0, ?2, 'held')",
            params![next_window, undo_first.id],
        ).unwrap();
        assert_eq!(cancel_held_outbox_row(&conn, "default", None, Some(("telegram", "42"))).unwrap(), CancelOutboxOutcome::Cancelled);
        let held_left: i64 = conn.query_row(
            "SELECT COUNT(*) FROM outbox WHERE result_ref='sched_undo' AND delivery_state='held'",
            [], |r| r.get(0),
        ).unwrap();
        let cancelled_n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM outbox WHERE result_ref='sched_undo' AND delivery_state='cancelled'",
            [], |r| r.get(0),
        ).unwrap();
        let sd_undo: String = conn.query_row(
            "SELECT delivery_state FROM schedule_deliveries WHERE schedule_id='sched_undo'",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(held_left, 0, "multi-part undo must leave 0 held siblings");
        assert_eq!(cancelled_n, 3, "multi-part undo must cancel all 3 parts atomically");
        assert_eq!(sd_undo, "cancelled");
    }

    #[test]
    fn revocation_hold_undo_coalesce_and_telegram_linq_media() {
        use serde_json::json;
        let (db, tenant) = gate_fixture("UTC", 0, 0);
        let cfg = crate::config::Config::from_env();
        let now = now_ms();
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, channel_id, provider_account, peer_id, status, verified_at, updated_at)
             VALUES ('lnk_p4_tg', 'default', 'telegram', 'bot', '42', 'active', ?1, ?1)",
            [now],
        ).unwrap();
        let dest = crate::proactive::ProactiveDest::Verified {
            channel_id: "telegram".into(), peer_id: "42".into(), thread_id: None,
            link_id: Some("lnk_p4_tg".into()), provider_account: "bot".into(),
        };
        let media = vec![json!({"url": "https://example.com/a.pdf", "name": "a.pdf", "mime_type": "application/pdf"})];

        // 1. P0-2: Deferred multipart event hits Page-CUSUM revocation -> hold applies to ALL unsent parts,
        // and Undo cancels ALL parts so trailing attachment cannot dispatch later!
        let b0 = crate::proactive::enqueue_for_dest(
            &conn, &cfg, &tenant, &dest, now,
            crate::proactive::ProactiveItem {
                thread_id_override: None, category: MessageCategory::Event, dedupe_key: "evt:p4:b",
                body: "Update B", media: &media, source_due_at: now,
                meta: DeliveryMeta { result_ref: Some("sched_b"), ..Default::default() },
            },
        ).unwrap().unwrap();
        conn.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES ('default', 'sched_b', ?1, 0, ?2, 'queued')",
            params![now, b0.id],
        ).unwrap();
        for k in 0..3 {
            crate::corroborate::record_proactive_outcome(&conn, "default", "event", 1.0, now + k).unwrap();
        }
        assert!(claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 1, 3).unwrap().is_empty());
        let held_b: i64 = conn.query_row("SELECT COUNT(*) FROM outbox WHERE result_ref='sched_b' AND delivery_state='held'", [], |r| r.get(0)).unwrap();
        assert_eq!(held_b, 2, "mandatory revocation hold must hold ALL queued parts of logical group");
        assert_eq!(cancel_held_outbox_row(&conn, "default", None, Some(("telegram", "42"))).unwrap(), CancelOutboxOutcome::Cancelled);
        let queued_left: i64 = conn.query_row("SELECT COUNT(*) FROM outbox WHERE result_ref='sched_b' AND delivery_state IN ('queued','held')", [], |r| r.get(0)).unwrap();
        assert_eq!(queued_left, 0, "undo must leave zero queued or held siblings eligible for dispatch");

        // 2. P1-2: Coalescing multipart event C's text part into carrier A must keep schedule C in `queued` while C:part:1 is still queued!
        let (db2, tenant2) = gate_fixture("UTC", 0, 0);
        let conn2 = db2.lock().unwrap();
        conn2.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, channel_id, provider_account, peer_id, status, verified_at, updated_at)
             VALUES ('lnk_p4_tg', 'default', 'telegram', 'bot', '42', 'active', ?1, ?1)",
            [now],
        ).unwrap();
        let _a0 = crate::proactive::enqueue_for_dest(
            &conn2, &cfg, &tenant2, &dest, now - 2000,
            crate::proactive::ProactiveItem {
                thread_id_override: None, category: MessageCategory::Event, dedupe_key: "evt:p4:a",
                body: "Update A", media: &[], source_due_at: now - 2000,
                meta: DeliveryMeta { result_ref: Some("sched_a"), ..Default::default() },
            },
        ).unwrap().unwrap();
        let c0 = crate::proactive::enqueue_for_dest(
            &conn2, &cfg, &tenant2, &dest, now - 1000,
            crate::proactive::ProactiveItem {
                thread_id_override: None, category: MessageCategory::Event, dedupe_key: "evt:p4:c",
                body: "Update C", media: &media, source_due_at: now - 1000,
                meta: DeliveryMeta { result_ref: Some("sched_c"), ..Default::default() },
            },
        ).unwrap().unwrap();
        conn2.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES ('default', 'sched_c', ?1, 0, ?2, 'queued')",
            params![now - 1000, c0.id],
        ).unwrap();
        let claimed_a = claim_due_outbox_with_cap(&conn2, Some("telegram"), Some("default"), 1, 3).unwrap();
        assert_eq!(claimed_a.len(), 1);
        assert!(mark_accepted(&conn2, &claimed_a[0], Some("rcpt_a")).unwrap());
        let sched_c_state: String = conn2.query_row("SELECT delivery_state FROM schedule_deliveries WHERE schedule_id='sched_c'", [], |r| r.get(0)).unwrap();
        assert_eq!(sched_c_state, "queued", "schedule C must NOT report accepted while C:part:1 attachment is still queued");

        // 3. P1-3 & P1-4: Telegram folds plain HTTP URL into body; Linq preserves external HTTPS and only claims Desk Files for token-backed blobs!
        let mut tg_body = "See file".to_string();
        let tg_out = prepare_destination_media("telegram", "http://127.0.0.1:4142", false, &mut tg_body, vec![
            json!({"url": "http://insecure.example.com/a.pdf"}),
            json!({"url": "https://secure.example.com/b.pdf"}),
        ]);
        assert_eq!(tg_out.len(), 1);
        assert_eq!(tg_out[0]["url"], "https://secure.example.com/b.pdf");
        assert!(tg_body.contains("http://insecure.example.com/a.pdf"));

        let mut linq_body = "Report".to_string();
        let linq_out = prepare_destination_media("linq", "http://127.0.0.1:4142", false, &mut linq_body, vec![
            json!({"url": "https://cdn.example.com/public.png"}),
            json!({"url": "http://plain.example.com/raw.txt"}),
        ]);
        assert_eq!(linq_out.len(), 1, "Linq must keep external HTTPS deliverable");
        assert!(linq_body.contains("http://plain.example.com/raw.txt"));
        assert!(!linq_body.contains("Owner Desk -> Files"), "Linq must NOT falsely claim non-blob URL was saved to Desk Files");

        // 4. Obsolete `apr-stale:` warning and obsolete `wait:...:pending` placeholder suppressed at claim time!
        let (db3, tenant3) = gate_fixture("UTC", 0, 0);
        let conn3 = db3.lock().unwrap();
        conn3.execute("INSERT INTO verified_channel_links(id, tenant_id, channel_id, provider_account, peer_id, status, verified_at, updated_at) VALUES ('lnk_p22', 'default', 'telegram', 'bot', '42', 'active', ?1, ?1)", [now]).unwrap();
        let thr3 = db::create_thread(&conn3, "default", "telegram", "42", "sess_p22", "StaleCheck").unwrap();
        let stale_dk = stale_approval_dedupe_key("default", "sess_p22", "apr_s22", Some(1));
        let pend_dk = format!("wait:default:{}:pending", thr3.id);
        let meta = DeliveryMeta { destination_link_id: Some("lnk_p22"), provider_account: "bot", ..Default::default() };
        enqueue_parts(&conn3, &cfg, &tenant3, ("telegram", "42", Some(&thr3.id)), meta.clone(), MessageCategory::Reply, &[(Some(stale_dk.clone()), "Stale warn", &[])]).unwrap();
        enqueue_parts(&conn3, &cfg, &tenant3, ("telegram", "42", Some(&thr3.id)), meta, MessageCategory::Question, &[(Some(pend_dk.clone()), "Parked Q", &[])]).unwrap();
        // Per-peer FIFO claims one interactive head-of-line row per pass; two passes suppress both obsolete rows.
        assert!(claim_due_outbox_with_cap(&conn3, Some("telegram"), Some("default"), 10, 3).unwrap().is_empty());
        assert!(claim_due_outbox_with_cap(&conn3, Some("telegram"), Some("default"), 10, 3).unwrap().is_empty());
        for dk in [&stale_dk, &pend_dk] {
            let (ds, sr): (String, Option<String>) = conn3.query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE dedupe_key=?1", [dk], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            assert_eq!((ds.as_str(), sr.as_deref()), ("suppressed", Some("decision_resolved")), "obsolete {dk} must suppress at claim");
        }
    }
}
