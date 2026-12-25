use crate::db::{self, map_outbox, now_ms, OutboxRow, Tenant, OUTBOX_SELECT_COLS};
use crate::kageha::NotificationDisposition::{self, Expired, Superseded, Unknown, Valid};
use jiff::{tz::TimeZone, Timestamp};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

macro_rules! cached_sql {
    ($conn:expr, $($arg:tt)*) => {{
        static SQL: OnceLock<String> = OnceLock::new();
        $conn.prepare_cached(SQL.get_or_init(|| format!($($arg)*)))
    }};
}

pub const ONE_HOUR_MS: i64 = 60 * 60 * 1000;
pub const STALE_REMINDER_MS: i64 = 2 * 60 * 60 * 1000; // >2h overdue => honest missed notice
pub const EXPIRED_PROACTIVE_MS: i64 = 24 * 60 * 60 * 1000; // >24h overdue => suppress
pub const DECISION_FRESH_MS: i64 = 20 * 60 * 1000; // owner engaged within 20m => deliver approval/question live

const COALESCE_PREFIX: &str = "While you were quiet";
const COALESCE_MAX_SIBLINGS: usize = 7; // bundle <= 8 rows
const COALESCE_LINE_CHARS: usize = 140;

/// Maps the authoritative `delivery_state` to the legacy `outbox.status` column via one helper.
pub fn legacy_status_for(delivery_state: &str) -> &'static str {
    match delivery_state {
        "queued" => "queued",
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

pub(crate) fn approval_dedupe_key(tenant_id: &str, approval_id: &str, revision: Option<i64>) -> String {
    match revision {
        Some(rev) => format!("approval_r:{tenant_id}:{rev}:{approval_id}"),
        None => format!("approval:{tenant_id}:{approval_id}"),
    }
}

fn strip_scoped<'a>(s: &'a str, tag: &str, scope: &str) -> Option<&'a str> {
    s.strip_prefix(tag)?.strip_prefix(':')?.strip_prefix(scope)?.strip_prefix(':')
}

fn valid_decision_id(id: &str) -> Option<&str> {
    (!matches!(id.trim(), "" | "pending")).then_some(id)
}

pub(crate) fn approval_ref(row: &OutboxRow) -> Option<(&str, Option<i64>)> {
    if row.category != "approval" { return None; }
    let key = row.dedupe_key.as_deref()?;
    if let Some((rev_s, id)) = strip_scoped(key, "approval_r", &row.tenant_id).and_then(|r| r.split_once(':')) {
        return Some((valid_decision_id(id)?, Some(rev_s.parse().ok()?)));
    }
    strip_scoped(key, "approval", &row.tenant_id).and_then(valid_decision_id).map(|id| (id, None))
}

/// Shared dedupe + insert helper for both held and gated outbox rows.
fn insert_outbox_row(
    conn: &Connection,
    req: &OutboundRequest<'_>,
    meta: &DeliveryMeta<'_>,
    delivery_state: &str,
    suppression_reason: Option<&str>,
    next_attempt_at: i64,
    now_millis: i64,
) -> rusqlite::Result<Option<OutboxRow>> {
    let id = format!("out_{}", uuid::Uuid::new_v4().simple());
    let provider_request_key = format!("yori-{id}");
    let media_json = serde_json::to_string(req.media).unwrap_or_else(|_| "[]".into());
    let mut stmt = cached_sql!(
        conn,
        "INSERT INTO outbox(
            id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json,
            status, suppression_reason, attempts, next_attempt_at, created_at,
            result_ref, part_index, provider_request_key, delivery_state, source_due_at, notification_created_at,
            destination_link_id, provider_account, message_id, responsibility_id, responsibility_revision, expires_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25)
         ON CONFLICT(tenant_id, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING RETURNING {OUTBOX_SELECT_COLS}"
    )?;
    stmt.query_row(
        params![
            id, req.tenant.id, req.channel_id, req.peer_id, req.thread_id, req.category.as_str(),
            req.dedupe_key, req.body, media_json, legacy_status_for(delivery_state), suppression_reason, next_attempt_at,
            now_millis, meta.result_ref, meta.part_index, provider_request_key, delivery_state,
            req.source_due_at, meta.notification_created_at, meta.destination_link_id, meta.provider_account, meta.message_id,
            meta.responsibility_id, meta.responsibility_revision, meta.expires_at,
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
    if quiet_start == quiet_end {
        return false;
    }
    let hour = local_hour(now_millis, timezone);
    if quiet_start > quiet_end {
        // Overnight window (e.g. 22 -> 08)
        hour >= quiet_start || hour < quiet_end
    } else {
        hour >= quiet_start && hour < quiet_end
    }
}

pub fn count_recent_proactive(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    now_millis: i64,
) -> rusqlite::Result<usize> {
    let count: i64 = conn
        .prepare_cached(
            "SELECT (SELECT COUNT(*) FROM outbound_policy_log
                      WHERE tenant_id=?1 AND channel_id=?2 AND dispatched_at >= ?3)
                  + (SELECT COUNT(*) FROM outbox WHERE tenant_id=?1 AND channel_id=?2
                      AND delivery_state='sending' AND category IN ('reminder','event','digest','voice_call'))",
        )?
        .query_row(params![tenant_id, channel_id, now_millis - ONE_HOUR_MS], |r| r.get(0))?;
    Ok(count.max(0) as usize)
}

pub fn evaluate_policy(
    conn: &Connection, tenant: &Tenant, channel_id: &str, category: MessageCategory,
    source_due_at: Option<i64>, proactive_cap_per_hour: usize, now_millis: i64,
) -> rusqlite::Result<GateDecision> {
    // Interactive replies, approvals, and clarifying questions are never blocked by quiet hours or proactive caps.
    if !category.is_proactive() {
        return Ok(GateDecision::Allow);
    }
    if source_due_at.is_some_and(|due_at| now_millis - due_at > EXPIRED_PROACTIVE_MS) {
        return Ok(GateDecision::Suppress { reason: "expired_over_24h" });
    }
    if in_quiet_hours(now_millis, &tenant.timezone, tenant.quiet_start, tenant.quiet_end) {
        return Ok(GateDecision::Defer { next_attempt_at: now_millis + 15 * 60 * 1000, reason: "quiet_hours" });
    }
    if count_recent_proactive(conn, &tenant.id, channel_id, now_millis)? >= proactive_cap_per_hour.min(3) {
        return Ok(GateDecision::Defer { next_attempt_at: now_millis + 15 * 60 * 1000, reason: "proactive_hourly_cap" });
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
            .prepare_cached("SELECT COALESCE(MAX(last_owner_at), 0) FROM threads WHERE tenant_id=?1")?
            .query_row(params![tenant.id], |r| r.get(0))
            .unwrap_or(0),
    };
    if last_owner_at > 0 && now_millis.saturating_sub(last_owner_at) <= DECISION_FRESH_MS {
        return Ok(GateDecision::Allow);
    }
    Ok(GateDecision::Defer { next_attempt_at: now_millis + 15 * 60 * 1000, reason: "quiet_hours_decision" })
}

fn decision_ref(row: &OutboxRow) -> Option<(&'static str, &str)> {
    if let Some((aid, _)) = approval_ref(row) {
        return Some(("approval", aid));
    }
    let key = row.dedupe_key.as_deref()?;
    strip_scoped(key, "q", &row.tenant_id)
        .or_else(|| strip_scoped(key, "wait", &row.tenant_id)?.strip_prefix(row.thread_id.as_deref()?)?.strip_prefix(':'))
        .and_then(valid_decision_id)
        .map(|qid| ("question", qid))
}

pub fn enqueue_gated_with_meta(
    conn: &Connection,
    req: &OutboundRequest<'_>,
    meta: &DeliveryMeta<'_>,
    now_millis: i64,
) -> rusqlite::Result<Option<OutboxRow>> {
    if let Some(reason) = meta.hold_reason {
        return insert_outbox_row(conn, req, meta, "held", Some(reason), now_millis, now_millis);
    }
    let decision = if req.category.is_decision() {
        decision_policy(conn, req.tenant, req.channel_id, req.thread_id, now_millis)?
    } else {
        evaluate_policy(
            conn, req.tenant, req.channel_id, req.category, req.source_due_at, req.proactive_cap_per_hour, now_millis,
        )?
    };
    let (delivery_state, suppression_reason, next_attempt_at) = match decision {
        GateDecision::Allow => {
            let undo_eligible = req.category.is_proactive() || meta.allow_undo_hold;
            let grace_ms = if undo_eligible {
                db::get_undo_grace_ms(conn, &req.tenant.id).unwrap_or(0)
            } else {
                0
            };
            if grace_ms > 0 {
                ("held", Some("held_undo"), now_millis + grace_ms)
            } else {
                ("queued", None, now_millis)
            }
        }
        GateDecision::Defer { next_attempt_at, reason } => ("queued", Some(reason), next_attempt_at),
        GateDecision::Suppress { reason } => ("suppressed", Some(reason), now_millis),
    };
    insert_outbox_row(conn, req, meta, delivery_state, suppression_reason, next_attempt_at, now_millis)
}

pub fn release_due_undo_holds(conn: &Connection, now_millis: i64) -> rusqlite::Result<usize> {
    conn.prepare_cached(
        "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason=NULL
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
    let changed = conn
        .prepare_cached(
            "UPDATE outbox SET delivery_state='cancelled', status='cancelled', suppression_reason='owner_undo'
             WHERE tenant_id=?1 AND id=?2 AND delivery_state='held' AND suppression_reason='held_undo'",
        )?
        .execute(params![tenant_id, id])?;
    if changed == 1 {
        let _ = conn.execute("UPDATE schedule_deliveries SET delivery_state='cancelled' WHERE outbox_id=?1", params![id]);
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
/// (`outbound_gate.rs`: quiet hours, rolling hourly cap, active tenant, and verified owner link).
pub fn authorize_proactive_voice_call(
    conn: &Connection,
    tenant: &Tenant,
    proactive_cap_per_hour: usize,
    now_millis: i64,
) -> rusqlite::Result<GateDecision> {
    if tenant.status != "active" {
        return Ok(GateDecision::Suppress { reason: "tenant_not_active" });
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

/// Reconciles outbox rows orphaned in `sending` (e.g., crash between provider send and receipt save).
/// Local `desk` rows are idempotent and re-queued; external channel sends become `unconfirmed`
/// so Yori never blindly duplicates an outbound message whose provider acceptance is unknown.
pub fn reconcile_orphaned_sending(conn: &Connection, now: i64, stale_before: i64) -> rusqlite::Result<usize> {
    let local_requeued = conn
        .prepare_cached(
            "UPDATE outbox SET delivery_state='queued', status='queued', next_attempt_at=?1
             WHERE delivery_state='sending' AND channel_id='desk' AND next_attempt_at <= ?2 AND attempts < 5",
        )?
        .execute(params![now, stale_before])?;
    let local_failed = conn
        .prepare_cached(
            "UPDATE outbox SET delivery_state='failed', status='failed', suppression_reason='interrupted_during_send'
             WHERE delivery_state='sending' AND channel_id='desk' AND next_attempt_at <= ?1 AND attempts >= 5",
        )?
        .execute(params![stale_before])?;
    if local_failed > 0 {
        let _ = conn.execute(
            "UPDATE delivery_attempts SET outcome='failed', error_detail='interrupted_during_send', finished_at=?1
             WHERE outcome='sending' AND outbox_id IN (SELECT id FROM outbox WHERE delivery_state='failed' AND suppression_reason='interrupted_during_send')",
            params![now],
        );
        let _ = conn.execute(
            "UPDATE schedule_deliveries SET delivery_state='failed'
             WHERE outbox_id IN (SELECT id FROM outbox WHERE delivery_state='failed' AND suppression_reason='interrupted_during_send')",
            [],
        );
    }
    let external_unconfirmed = conn
        .prepare_cached(
            "UPDATE outbox SET delivery_state='unconfirmed', status='unconfirmed', suppression_reason='interrupted_during_send'
             WHERE delivery_state='sending' AND channel_id != 'desk' AND next_attempt_at <= ?1",
        )?
        .execute(params![stale_before])?;
    if external_unconfirmed > 0 {
        // Mirror unconfirmed state onto any siblings coalesced into an orphaned carrier first,
        // so delivery_attempts and schedule_deliveries cover both carrier and siblings.
        let _ = conn.execute(
            "UPDATE outbox SET delivery_state='unconfirmed', status='unconfirmed', suppression_reason='interrupted_during_send'
             WHERE delivery_state='suppressed' AND suppression_reason LIKE 'coalesced_into:%'
               AND SUBSTR(suppression_reason, 16) IN (SELECT id FROM outbox WHERE delivery_state='unconfirmed')",
            [],
        );
        let _ = conn.execute(
            "UPDATE delivery_attempts SET outcome='unconfirmed', error_detail='interrupted_during_send', finished_at=?1
             WHERE outcome='sending' AND outbox_id IN (SELECT id FROM outbox WHERE delivery_state='unconfirmed')",
            params![now],
        );
        let _ = conn.execute(
            "UPDATE schedule_deliveries SET delivery_state='unconfirmed'
             WHERE outbox_id IN (SELECT id FROM outbox WHERE delivery_state='unconfirmed')",
            [],
        );
    }
    Ok(local_requeued + local_failed + external_unconfirmed)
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

fn coalesce_siblings(conn: &Connection, carrier: &OutboxRow, now: i64) -> rusqlite::Result<Vec<OutboxRow>> {
    let mut stmt = cached_sql!(
        conn,
        "SELECT {OUTBOX_SELECT_COLS} FROM outbox
         WHERE tenant_id=?1 AND channel_id=?2 AND peer_id=?3
           AND delivery_state='queued' AND category='event' AND next_attempt_at <= ?4 AND id != ?5
           AND suppression_reason IN ('quiet_hours','proactive_hourly_cap')
           AND media_json='[]'
           AND provider_account=?6 AND COALESCE(destination_link_id,'')=?7
           AND COALESCE(source_due_at, created_at) > ?4 - ?8
           AND (expires_at IS NULL OR expires_at > ?4)
         ORDER BY created_at, rowid LIMIT ?9"
    )?;
    let link_id = carrier.destination_link_id.as_deref().unwrap_or("");
    let rows = stmt.query_map(
        params![
            carrier.tenant_id, carrier.channel_id, carrier.peer_id, now, carrier.id,
            carrier.provider_account, link_id, EXPIRED_PROACTIVE_MS, COALESCE_MAX_SIBLINGS as i64,
        ],
        map_outbox,
    )?;
    rows.collect()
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

fn bundle_body(carrier: &OutboxRow, sibs: &[OutboxRow]) -> String {
    use std::fmt::Write;
    let total = 1 + sibs.len();
    let mut out = String::with_capacity(64 + total * 96);
    let _ = write!(out, "{COALESCE_PREFIX} ({total} updates):");
    for r in std::iter::once(carrier).chain(sibs) {
        out.push_str("\n• ");
        write_coalesce_bullet(&mut out, &r.body);
    }
    out
}

fn settle_coalesced(
    conn: &Connection,
    carrier_id: &str,
    state: &str,
    provider_receipt: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    let reason_key = format!("coalesced_into:{carrier_id}");
    if state == "held" {
        conn.prepare_cached(
            "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason='quiet_hours', next_attempt_at=?1
             WHERE delivery_state='suppressed' AND suppression_reason=?2",
        )?
        .execute(params![now + 15 * 60 * 1000, reason_key])?;
        return Ok(());
    }
    let confirmed_at = (state == "delivered").then_some(now);
    let sent_at = matches!(state, "accepted" | "delivered").then_some(now);
    let siblings: Vec<(String, String)> = {
        let mut stmt = conn.prepare_cached(
            "UPDATE outbox
             SET delivery_state=?1, status=?2,
                 provider_receipt=COALESCE(?3, provider_receipt),
                 sent_at=COALESCE(sent_at, ?4),
                 confirmed_at=COALESCE(confirmed_at, ?5),
                 message_id=COALESCE(message_id, (SELECT message_id FROM outbox WHERE id=?6)),
                 thread_id=COALESCE(thread_id, (SELECT thread_id FROM outbox WHERE id=?6))
             WHERE delivery_state='suppressed' AND suppression_reason=?7
             RETURNING id, tenant_id",
        )?;
        let rows = stmt.query_map(
            params![state, legacy_status_for(state), provider_receipt, sent_at, confirmed_at, carrier_id, reason_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    if siblings.is_empty() {
        return Ok(());
    }
    let req_key: Option<String> = conn
        .prepare_cached("SELECT provider_request_key FROM outbox WHERE id=?1")?
        .query_row([carrier_id], |r| r.get(0))
        .optional()?
        .flatten();
    let mut att_stmt = conn.prepare_cached(
        "INSERT INTO delivery_attempts(id, tenant_id, outbox_id, attempt_no, provider_request_key, provider_receipt, outcome, error_detail, started_at, finished_at)
         VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8, ?8)",
    )?;
    let mut sd_stmt = conn.prepare_cached(
        "UPDATE schedule_deliveries SET delivery_state=?1, delivered_at=COALESCE(?3, delivered_at) WHERE outbox_id=?2",
    )?;
    for (sid, tid) in &siblings {
        let att_id = format!("att_{}", uuid::Uuid::new_v4().simple());
        let _ = att_stmt.execute(params![att_id, tid, sid, req_key, provider_receipt, state, reason_key, now]);
        let _ = sd_stmt.execute(params![state, sid, confirmed_at]);
    }
    Ok(())
}

fn set_row_terminal_state(
    conn: &Connection,
    id: &str,
    state: &str,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute_batch("SAVEPOINT row_term")?;
    let res = (|| {
        conn.prepare_cached("UPDATE outbox SET delivery_state=?1, status=?2, suppression_reason=?3 WHERE id=?4")?
            .execute(params![state, legacy_status_for(state), reason, id])?;
        let _ = conn.prepare_cached("UPDATE delivery_attempts SET outcome=?1, error_detail=?2, finished_at=?3 WHERE outbox_id=?4 AND outcome='sending'")
            .and_then(|mut s| s.execute(params![state, reason, now, id]));
        let _ = conn.prepare_cached("UPDATE schedule_deliveries SET delivery_state=?1 WHERE outbox_id=?2")
            .and_then(|mut s| s.execute(params![state, id]));
        let _ = settle_coalesced(conn, id, state, None, now);
        Ok(())
    })();
    if res.is_ok() {
        conn.execute_batch("RELEASE row_term")?;
    } else {
        let _ = conn.execute_batch("ROLLBACK TO row_term; RELEASE row_term");
    }
    res
}

pub fn hold_outbox_row(conn: &Connection, row_id: &str, reason: &str) -> rusqlite::Result<()> {
    set_row_terminal_state(conn, row_id, "held", reason, now_ms())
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
    claim(conn, (channel, tenant, limit, local_mac), cap, |_, _, _| Valid)
}

type Batch<'a> = (Option<&'a str>, Option<&'a str>, usize, Option<bool>);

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

/// Snapshot due notifications, validate per workspace without the SQLite mutex, then
/// reselect under a write transaction so a concurrent claim or interactive reply wins.
pub(crate) async fn claim_validated(
    db: &db::Db, limit: usize, cap: usize, local_mac: bool, bridge: Option<(&str, &str)>,
) -> rusqlite::Result<Vec<OutboxRow>> {
    let batch = (bridge.map(|_| "mac_imessage"), bridge.map(|(id, _)| id), limit, Some(local_mac));
    let lock = || db.lock().map_err(|_| rusqlite::Error::InvalidQuery);
    let requests = {
        let conn = lock()?;
        let now = now_ms();
        let _ = release_due_undo_holds(&conn, now);
        let mut groups = HashMap::<String, Vec<(String, Value)>>::new();
        let mut tenants = HashMap::<String, Option<Tenant>>::new();
        let mut seen_ids = HashSet::<String>::new();
        for row in due_rows(&conn, batch, now)? {
            if cached_active_tenant(&conn, &mut tenants, &row.tenant_id)?.is_none() || !is_link_authorized(&conn, &row, now)? {
                continue;
            }
            if seen_ids.insert(row.id.clone()) {
                if let Some(item) = notification(&row).filter(|_| row.expires_at.is_none_or(|exp| exp > now)) {
                    groups.entry(row.tenant_id.clone()).or_default().push((row.id.clone(), item));
                }
            }
            if row.category == "event"
                && row.media_json == "[]"
                && matches!(row.suppression_reason.as_deref(), Some("quiet_hours" | "proactive_hourly_cap"))
            {
                for sib in coalesce_siblings(&conn, &row, now)? {
                    let sib_ok = sib.destination_link_id == row.destination_link_id || is_link_authorized(&conn, &sib, now)?;
                    if sib_ok && seen_ids.insert(sib.id.clone()) {
                        if let Some(item) = notification(&sib).filter(|_| sib.expires_at.is_none_or(|exp| exp > now)) {
                            groups.entry(sib.tenant_id.clone()).or_default().push((sib.id, item));
                        }
                    }
                }
            }
        }
        groups.into_iter().filter_map(|(id, rows)| {
            let tenant = tenants.remove(&id).flatten()?;
            Some(async move {
                let client = crate::kageha::KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
                let items: Vec<_> = rows.iter().map(|(_, v)| v.clone()).collect();
                let checks = client.validate_notifications(&items).await;
                (tenant, rows, checks)
            })
        }).collect::<Vec<_>>()
    };
    let validated = futures_util::future::join_all(requests).await;
    let conn = lock()?;
    if let Some((id, token)) = bridge {
        if crate::auth::verify_bridge_token(&conn, token)?.as_deref() != Some(id) { return Ok(Vec::new()); }
    }
    claim(&conn, batch, cap, |tenant, row_id, current| {
        validated.iter().find(|(t, _, _)| t.id == tenant.id && t.kageha_url == tenant.kageha_url && t.kageha_token == tenant.kageha_token)
            .and_then(|(_, rows, checks)| rows.iter().zip(checks)
                .find(|((id, item), _)| id == row_id && item == current))
            .map_or(Unknown, |(_, disposition)| *disposition)
    })
}

fn due_rows(conn: &Connection, batch: Batch<'_>, now: i64) -> rusqlite::Result<Vec<OutboxRow>> {
    let (channel_filter, tenant_filter, limit, local_mac) = batch;
    const INTERACTIVE: &str = "('reply','question','approval','verify_reply')";
    let mut stmt = cached_sql!(
        conn,
        "SELECT {OUTBOX_SELECT_COLS} FROM outbox o
         WHERE delivery_state='queued' AND next_attempt_at <= ?1
           AND (?2 IS NULL OR channel_id = ?2)
           AND (?3 IS NULL OR tenant_id = ?3)
           AND (?5 IS NULL OR ?5 OR channel_id!='mac_imessage')
           AND NOT EXISTS (
             SELECT 1 FROM outbox prev WHERE prev.tenant_id=o.tenant_id AND prev.channel_id=o.channel_id
               AND prev.peer_id=o.peer_id AND prev.delivery_state IN ('queued','sending')
               AND NOT (prev.delivery_state='queued' AND prev.next_attempt_at > ?1 AND prev.suppression_reason='quiet_hours_decision')
               AND (?5 IS NOT NULL OR o.category IN {INTERACTIVE}
                    OR (prev.delivery_state='sending' AND prev.category IN {INTERACTIVE}))
               AND (prev.delivery_state='sending' OR
                    (prev.category NOT IN {INTERACTIVE}, prev.created_at, prev.rowid) <
                    (o.category NOT IN {INTERACTIVE}, o.created_at, o.rowid)))
         ORDER BY created_at, o.rowid LIMIT ?4"
    )?;
    let rows = stmt.query_map(params![now, channel_filter, tenant_filter, limit.max(1) as i64, local_mac], map_outbox)?;
    rows.collect()
}

fn claim(
    conn: &Connection, batch: Batch<'_>, proactive_cap_per_hour: usize,
    check: impl Fn(&Tenant, &str, &Value) -> NotificationDisposition,
) -> rusqlite::Result<Vec<OutboxRow>> {
    let now = now_ms();
    let tx = conn.unchecked_transaction()?;
    let conn = &tx;
    release_due_undo_holds(conn, now)?;
    reconcile_orphaned_sending(conn, now, now - 5 * 60 * 1000)?;
    let mut claimed = Vec::new();
    let mut consumed = HashSet::<String>::new();
    let mut tenants = HashMap::<String, Option<Tenant>>::new();
    for mut row in due_rows(conn, batch, now)? {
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
        if category.is_decision() && row.suppression_reason.as_deref() == Some("quiet_hours_decision") {
            if let GateDecision::Defer { next_attempt_at, reason } =
                decision_policy(conn, tenant, &row.channel_id, row.thread_id.as_deref(), now)?
            {
                conn.execute(
                    "UPDATE outbox SET next_attempt_at=?1, suppression_reason=?2 WHERE id=?3",
                    params![next_attempt_at, reason, row.id],
                )?;
                continue;
            }
            if let Some((dkind, did)) = decision_ref(&row) {
                let pd: Option<(String, String, Option<i64>)> = if let Some(tid) = row.thread_id.as_deref() {
                    conn.prepare_cached(
                        "SELECT status, detail, expires_at FROM pending_decisions
                         WHERE tenant_id=?1 AND thread_id=?2 AND kind=?3 AND decision_id=?4
                         ORDER BY updated_at DESC LIMIT 1",
                    )?
                    .query_row(params![row.tenant_id, tid, dkind, did], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .optional()?
                } else {
                    conn.prepare_cached(
                        "SELECT status, detail, expires_at FROM pending_decisions
                         WHERE tenant_id=?1 AND kind=?2 AND decision_id=?3
                         ORDER BY updated_at DESC LIMIT 1",
                    )?
                    .query_row(params![row.tenant_id, dkind, did], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .optional()?
                };
                if let Some((status, detail, exp_raw)) = pd {
                    if status != "pending" {
                        set_row_terminal_state(conn, &row.id, "suppressed", "decision_resolved", now)?;
                        continue;
                    }
                    let exp_ms = exp_raw.map(|e| crate::proactive::normalize_epoch_ms(e, None));
                    if exp_ms.is_some_and(|e| e > 0 && e <= now) {
                        let shown = if detail.trim().is_empty() { "that action" } else { detail.trim() };
                        row.body = format!(
                            "While quiet hours were on, this request expired before you could answer, so I didn't get your OK: {shown}. Ask me in Personal Desk if you still want it."
                        );
                        row.category = "reply".into();
                        conn.execute(
                            "UPDATE outbox SET body=?1, category='reply', suppression_reason=NULL WHERE id=?2",
                            params![row.body, row.id],
                        )?;
                    }
                }
            }
        } else if category.is_proactive() {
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
                    if row.suppression_reason.as_deref() == Some(reason)
                        && now - due > MAX_VALIDATION_PENDING_MS
                    {
                        GateDecision::Suppress { reason: "validation_unavailable" }
                    } else {
                        let delay = if row.suppression_reason.as_deref() == Some(reason) { 60_000 } else { 15_000 };
                        GateDecision::Defer { next_attempt_at: now + delay, reason }
                    }
                }
                _ => policy,
            };
            match decision {
                GateDecision::Allow => {}
                GateDecision::Suppress { reason } => {
                    set_row_terminal_state(conn, &row.id, "suppressed", reason, now)?;
                    continue;
                }
                GateDecision::Defer { next_attempt_at, reason } => {
                    conn.execute("UPDATE outbox SET next_attempt_at=?1, suppression_reason=?2 WHERE id=?3",
                        params![next_attempt_at, reason, row.id])?;
                    continue;
                }
            }
            if category == MessageCategory::Event
                && row.media_json == "[]"
                && !row.body.starts_with(COALESCE_PREFIX)
                && matches!(row.suppression_reason.as_deref(), Some("quiet_hours" | "proactive_hourly_cap"))
            {
                let sibs: Vec<OutboxRow> = coalesce_siblings(conn, &row, now)?
                    .into_iter()
                    .filter(|s| {
                        (s.destination_link_id == row.destination_link_id || is_link_authorized(conn, s, now).unwrap_or(false))
                            && matches!(notification(s).map_or(Valid, |it| check(tenant, &s.id, &it)), Valid)
                    })
                    .collect();
                if !sibs.is_empty() {
                    row.body = bundle_body(&row, &sibs);
                    conn.execute("UPDATE outbox SET body=?1 WHERE id=?2", params![row.body, row.id])?;
                    let marker = format!("coalesced_into:{}", row.id);
                    let mut sup_stmt = conn.prepare_cached(
                        "UPDATE outbox SET delivery_state='suppressed', status='suppressed', suppression_reason=?1
                         WHERE id=?2 AND delivery_state='queued'",
                    )?;
                    for s in sibs {
                        sup_stmt.execute(params![marker, s.id])?;
                        consumed.insert(s.id);
                    }
                }
            }
            if category == MessageCategory::Reminder && now - due > STALE_REMINDER_MS && !row.body.starts_with("Missed reminder") {
                let stripped = row.body.strip_prefix("Reminder: ").unwrap_or(&row.body);
                row.body = format!("Missed reminder (was due {}): {stripped}", crate::router::format_local_time(due, &tenant.timezone));
                conn.execute("UPDATE outbox SET body=?1 WHERE id=?2", params![row.body, row.id])?;
            }
        }
        let next_attempt = row.attempts + 1;
        let req_key = row.provider_request_key.take().unwrap_or_else(|| format!("yori-{}", row.id));
        if conn
            .prepare_cached(
                "UPDATE outbox SET delivery_state='sending', status='claimed', attempts=?1, next_attempt_at=?2, provider_request_key=?3
                 WHERE id=?4 AND delivery_state='queued' AND next_attempt_at<=?2",
            )?
            .execute(params![next_attempt, now, req_key, row.id])?
            == 0
        {
            continue;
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
        claimed.push(row);
    }
    tx.commit()?;
    Ok(claimed)
}

pub fn mark_accepted(conn: &Connection, row: &OutboxRow, provider_receipt: Option<&str>) -> rusqlite::Result<()> {
    let now = now_ms();
    let tx = conn.unchecked_transaction()?;
    let conn = &tx;
    let state = if row.channel_id == "desk" { "delivered" } else { "accepted" };
    let confirmed_at = (state == "delivered").then_some(now);
    conn.prepare_cached(
        "UPDATE outbox SET delivery_state=?1, status=?2, suppression_reason=NULL,
             provider_receipt=COALESCE(?3, provider_receipt),
             sent_at=COALESCE(sent_at, ?4), confirmed_at=COALESCE(confirmed_at, ?5)
         WHERE id=?6",
    )?
    .execute(params![state, legacy_status_for(state), provider_receipt, now, confirmed_at, row.id])?;
    if state == "delivered" && MessageCategory::from_db(&row.category)?.is_proactive() {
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
    conn.prepare_cached("UPDATE delivery_attempts SET outcome=?1, provider_receipt=COALESCE(?2, provider_receipt), finished_at=?3 WHERE outbox_id=?4 AND outcome='sending'")?
        .execute(params![state, provider_receipt, now, row.id])?;
    conn.prepare_cached("UPDATE schedule_deliveries SET delivery_state=?1, delivered_at=COALESCE(?3, 0) WHERE outbox_id=?2")?
        .execute(params![state, row.id, confirmed_at])?;
    record_proactive_dispatch(conn, &row.tenant_id, &row.channel_id, &row.category, now)?;
    settle_coalesced(conn, &row.id, state, provider_receipt, now)?;
    tx.commit()
}

pub fn mark_unconfirmed(conn: &Connection, row: &OutboxRow, reason: &str) -> rusqlite::Result<()> {
    set_row_terminal_state(conn, &row.id, "unconfirmed", reason, now_ms())
}

pub fn mark_retry_or_fail(conn: &Connection, id: &str, attempts: i64, reason: &str) -> rusqlite::Result<()> {
    let now = now_ms();
    let clamped = attempts.clamp(0, 10);
    if clamped >= 5 {
        return set_row_terminal_state(conn, id, "failed", reason, now);
    }
    let _ = conn.execute(
        "UPDATE delivery_attempts SET outcome='failed', error_detail=?1, finished_at=?2
         WHERE outbox_id=?3 AND outcome='sending'",
        params![reason, now, id],
    );
    let backoff_ms = 5_000 * (1i64 << clamped.min(5));
    conn.execute(
        "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason=NULL, next_attempt_at=?1 WHERE id=?2",
        params![now + backoff_ms, id],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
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
            let rows = claim_validated(&db, 8, 3, bridge.is_some(), bridge.as_deref().map(|b| ("default", b))).await.unwrap();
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
        let db = db::open_memory().unwrap();
        let tenant = db::ensure_default_tenant(&db.lock().unwrap(), "http://127.0.0.1:8787", "", zone, start, end).unwrap();
        (db, tenant)
    }

    fn policy_at<'a>(conn: &'a Connection, tenant: &'a Tenant, now: i64, cap: usize)
        -> impl Fn(&str, MessageCategory, Option<i64>) -> GateDecision + 'a
    {
        move |ch, category, due| evaluate_policy(conn, tenant, ch, category, due, cap, now).unwrap()
    }

    fn test_request<'a>(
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

        // 2026-07-01T03:30:00Z is 23:30 EDT in Toronto (inside 22..08 quiet hours)
        let night_ms = utc_ms("2026-07-01T03:30:00Z");
        assert!(in_quiet_hours(night_ms, "America/Toronto", 22, 8));

        let policy = policy_at(&conn, &tenant, night_ms, 3);
        let proactive = policy("imessage", MessageCategory::Reminder, Some(night_ms));
        assert!(matches!(
            proactive,
            GateDecision::Defer {
                reason: "quiet_hours",
                ..
            }
        ));

        let reply = policy("imessage", MessageCategory::Reply, None);
        assert_eq!(reply, GateDecision::Allow);
    }

    #[test]
    fn enforces_rolling_hourly_proactive_cap_and_24h_expiry() {
        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let noon = utc_ms("2026-07-01T12:00:00Z");

        for i in 0..3 {
            record_proactive_dispatch(&conn, &tenant.id, "telegram", "reminder", noon - i * 60_000)
                .unwrap();
        }
        let policy = policy_at(&conn, &tenant, noon, 3);
        let fourth = policy("telegram", MessageCategory::Event, Some(noon));
        assert!(matches!(
            fourth,
            GateDecision::Defer {
                reason: "proactive_hourly_cap",
                ..
            }
        ));

        // Different channel is independent
        let other = policy("imessage", MessageCategory::Event, Some(noon));
        assert_eq!(other, GateDecision::Allow);

        // Over 24h stale is suppressed
        let stale = policy("imessage", MessageCategory::Reminder, Some(noon - EXPIRED_PROACTIVE_MS - 1000));
        assert_eq!(
            stale,
            GateDecision::Suppress {
                reason: "expired_over_24h"
            }
        );
    }

    #[test]
    fn deduplicates_and_backs_off_retries_then_fails_at_5() {
        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let now = utc_ms("2026-07-01T12:00:00Z");

        let req = test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder,
            "rem:1:due", "Call Alex", Some(now));
        let first = enqueue_gated(&conn, &req, now).unwrap();
        assert!(first.is_some());
        let dup = enqueue_gated(&conn, &req, now).unwrap();
        assert!(dup.is_none());

        let id = first.unwrap().id;
        mark_retry_or_fail(&conn, &id, 1, "temp error").unwrap();
        let status_after_1: String = conn
            .query_row("SELECT status FROM outbox WHERE id=?1", [&id], |r| r.get(0))
            .unwrap();
        assert_eq!(status_after_1, "queued");

        mark_retry_or_fail(&conn, &id, 5, "permanent error").unwrap();
        let status_after_5: String = conn
            .query_row("SELECT status FROM outbox WHERE id=?1", [&id], |r| r.get(0))
            .unwrap();
        assert_eq!(status_after_5, "failed");
    }

    #[test]
    fn voice_call_counted_in_hourly_cap_and_claim_cap() {
        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let noon = utc_ms("2026-07-01T12:00:00Z");

        for i in 0..3 {
            record_proactive_dispatch(
                &conn,
                &tenant.id,
                "twilio_voice",
                "voice_call",
                noon - i * 60_000,
            )
            .unwrap();
        }
        let policy = policy_at(&conn, &tenant, noon, 3);
        let capped = policy("twilio_voice", MessageCategory::VoiceCall, Some(noon));
        assert!(matches!(
            capped,
            GateDecision::Defer {
                reason: "proactive_hourly_cap",
                ..
            }
        ));

        // Claiming queued `voice_call` rows respects proactive_cap_per_hour
        conn.execute(
            "UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id=?1",
            [&tenant.id],
        )
        .unwrap();
        let mut cap_tenant = tenant.clone();
        cap_tenant.quiet_start = 0;
        cap_tenant.quiet_end = 0;
        let cap_now = now_ms();
        for idx in 0..3 {
            let dedupe = format!("vc:{idx}");
            let req = OutboundRequest {
                proactive_cap_per_hour: 10,
                ..test_request(&cap_tenant, ("desk", "owner"), MessageCategory::VoiceCall, &dedupe, "Call status", Some(cap_now))
            };
            enqueue_gated(&conn, &req, cap_now).unwrap();
        }
        let claimed = claim_due_outbox_with_cap(&conn, Some("desk"), Some(&tenant.id), 10, 2).unwrap();
        assert_eq!(claimed.len(), 2);
        let deferred_reason: Option<String> = conn
            .query_row(
                "SELECT suppression_reason FROM outbox WHERE dedupe_key='vc:2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(deferred_reason.as_deref(), Some("proactive_hourly_cap"));
        conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE dedupe_key='vc:2'", []).unwrap();
        conn.execute("DROP TABLE outbound_policy_log", []).unwrap();
        assert!(claim_due_outbox_with_cap(&conn, Some("desk"), Some(&tenant.id), 1, 3).is_err());
        let queued: bool = conn.query_row("SELECT delivery_state='queued' FROM outbox WHERE dedupe_key='vc:2'",
            [], |r| r.get(0)).unwrap();
        assert!(queued);
    }

    #[test]
    fn suspended_tenant_blocked_even_for_desk_and_verify_reply() {
        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let now = utc_ms("2026-07-01T12:00:00Z");

        let desk_req = test_request(&tenant, ("desk", "owner"), MessageCategory::Reply, "desk-1", "Hi", None);
        let desk_row = enqueue_gated(&conn, &desk_req, now).unwrap().unwrap();
        assert!(is_destination_authorized(&conn, &desk_row, now).unwrap());

        let verify_req = test_request(&tenant, ("telegram", "peer_1"), MessageCategory::VerifyReply, "ver-1", "Verified!", None);
        let verify_row = enqueue_gated(&conn, &verify_req, now).unwrap().unwrap();
        assert!(is_destination_authorized(&conn, &verify_row, now).unwrap());

        conn.execute(
            "UPDATE tenants SET status='suspended' WHERE id=?1",
            [&tenant.id],
        )
        .unwrap();
        assert!(!is_destination_authorized(&conn, &desk_row, now).unwrap());
        assert!(!is_destination_authorized(&conn, &verify_row, now).unwrap());
    }

    #[test]
    fn quiet_hours_edge_cases_dst_and_zero_cap() {
        // quiet_start == quiet_end disables quiet hours
        for hour in ["00", "09", "17", "23"] {
            let ts = utc_ms(&format!("2026-07-01T{hour}:30:00Z"));
            assert!(!in_quiet_hours(ts, "UTC", 22, 22));
        }

        // Daytime quiet window (9..17) and exact boundary hours
        assert!(!in_quiet_hours(utc_ms("2026-07-01T08:59:59Z"), "UTC", 9, 17));
        assert!(in_quiet_hours(utc_ms("2026-07-01T09:00:00Z"), "UTC", 9, 17));
        assert!(in_quiet_hours(utc_ms("2026-07-01T16:59:59Z"), "UTC", 9, 17));
        assert!(!in_quiet_hours(utc_ms("2026-07-01T17:00:00Z"), "UTC", 9, 17));

        // Overnight window exact boundary hours (22..8)
        assert!(!in_quiet_hours(utc_ms("2026-07-01T21:59:59Z"), "UTC", 22, 8));
        assert!(in_quiet_hours(utc_ms("2026-07-01T22:00:00Z"), "UTC", 22, 8));
        assert!(in_quiet_hours(utc_ms("2026-07-02T07:59:59Z"), "UTC", 22, 8));
        assert!(!in_quiet_hours(utc_ms("2026-07-02T08:00:00Z"), "UTC", 22, 8));

        // DST spring-forward in America/Toronto (2026-03-08 02:00 jumps to 03:00 EDT)
        // 06:59Z = 01:59 EST (hour 1); 07:00Z = 03:00 EDT (hour 3)
        assert_eq!(local_hour(utc_ms("2026-03-08T06:59:00Z"), "America/Toronto"), 1);
        assert_eq!(local_hour(utc_ms("2026-03-08T07:00:00Z"), "America/Toronto"), 3);
        assert!(in_quiet_hours(
            utc_ms("2026-03-08T07:00:00Z"),
            "America/Toronto",
            22,
            8
        ));

        // DST fall-back in America/Toronto (2026-11-01 02:00 EDT -> 01:00 EST)
        // 05:30Z = 01:30 EDT (hour 1); 06:30Z = 01:30 EST (hour 1)
        assert_eq!(local_hour(utc_ms("2026-11-01T05:30:00Z"), "America/Toronto"), 1);
        assert_eq!(local_hour(utc_ms("2026-11-01T06:30:00Z"), "America/Toronto"), 1);
        assert!(in_quiet_hours(
            utc_ms("2026-11-01T06:30:00Z"),
            "America/Toronto",
            22,
            8
        ));

        // proactive_cap_per_hour == 0 defers immediately even with 0 prior dispatches
        let (db, tenant) = gate_fixture("UTC", 22, 8);
        let conn = db.lock().unwrap();
        let noon = utc_ms("2026-07-01T12:00:00Z");
        let policy = policy_at(&conn, &tenant, noon, 0);
        let decision = policy("telegram", MessageCategory::Reminder, Some(noon));
        assert!(matches!(
            decision,
            GateDecision::Defer {
                reason: "proactive_hourly_cap",
                ..
            }
        ));
    }

    #[test]
    fn reconcile_orphaned_sending_marks_schedule_deliveries_unconfirmed_and_negative_attempts_safe() {
        let (db, tenant) = gate_fixture("UTC", 0, 0);
        let conn = db.lock().unwrap();
        let now = now_ms();
        conn.execute(
            "INSERT INTO verified_channel_links(
                id, tenant_id, channel_id, provider_account, peer_id, display_label,
                status, verified_at, updated_at
             ) VALUES ('lnk_tg_99', ?1, 'telegram', '', '99', 'TG 99', 'active', ?2, ?2)",
            params![tenant.id, now],
        )
        .unwrap();

        let req = test_request(&tenant, ("telegram", "99"), MessageCategory::Digest,
            "sched-orphan-1", "Scheduled run", Some(now));
        let row = enqueue_gated(&conn, &req, now).unwrap().unwrap();
        conn.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES (?1, 'sched_1', ?2, ?2, ?3, 'queued')",
            params![tenant.id, now, row.id],
        )
        .unwrap();

        let claimed = claim_due_outbox_with_cap(&conn, Some("telegram"), Some(&tenant.id), 5, 3).unwrap();
        assert_eq!(claimed.len(), 1);
        let reconciled = reconcile_orphaned_sending(&conn, now + 10_000, now + 10_000).unwrap();
        assert_eq!(reconciled, 1);

        let (ob_state, sd_state): (String, String) = conn
            .query_row(
                "SELECT o.delivery_state, sd.delivery_state
                 FROM outbox o JOIN schedule_deliveries sd ON sd.outbox_id = o.id
                 WHERE o.id=?1",
                [&row.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(ob_state, "unconfirmed");
        assert_eq!(sd_state, "unconfirmed");

        // mark_retry_or_fail with negative attempts does not panic and leaves suppression_reason NULL
        let req2 = test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder,
            "neg-attempt-1", "Retry me", Some(now));
        let row2 = enqueue_gated(&conn, &req2, now).unwrap().unwrap();
        mark_retry_or_fail(&conn, &row2.id, -3, "transient network hiccup").unwrap();
        let (st2, reason2): (String, Option<String>) = conn
            .query_row(
                "SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1",
                [&row2.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(st2, "queued");
        assert_eq!(reason2, None);
    }

    #[test]
    fn dispatch_rewrites_stale_reminder_and_counts_inflight_across_claim_batches() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        // Disable quiet hours (2..2) so claim_due_outbox_with_cap runs at any wall clock time.
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 2, 2).unwrap();
        let now = now_ms();
        conn.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at)
             VALUES ('lnk_stale', 'default', 'telegram', 'bot', '99', 'TG', 'active', ?1, ?1)",
            [now],
        )
        .unwrap();

        // 1. Enqueue a reminder whose original due time is 3h ago (>2h STALE_REMINDER_MS, <24h).
        let three_hours_ago = now - STALE_REMINDER_MS - 3_600_000;
        let stale_req = test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder,
            "stale-rem-1", "Reminder: Take vitamins", Some(three_hours_ago));
        let meta = DeliveryMeta {
            destination_link_id: Some("lnk_stale"),
            provider_account: "bot",
            ..Default::default()
        };
        enqueue_gated_with_meta(&conn, &stale_req, &meta, now).unwrap().unwrap();
        let first_batch = claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 1, 2).unwrap();
        assert_eq!(first_batch.len(), 1);
        assert!(
            first_batch[0].body.starts_with("Missed reminder (was due "),
            "expected missed-reminder rewrite, got: {}",
            first_batch[0].body
        );
        assert!(first_batch[0].body.contains("Take vitamins"));

        // 2. While first_batch[0] is still in `delivery_state='sending'` (1 in-flight),
        //    enqueue 2 more proactive reminders and claim with cap=2 -> only 1 more may claim!
        for i in 2..=3 {
            let key = format!("cap-rem-{i}");
            let r = OutboundRequest {
                proactive_cap_per_hour: 2,
                ..test_request(&tenant, ("telegram", "99"), MessageCategory::Reminder,
                    &key, "Reminder: Check status", Some(now))
            };
            enqueue_gated_with_meta(&conn, &r, &meta, now).unwrap().unwrap();
        }
        let second_batch = claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 5, 2).unwrap();
        assert_eq!(second_batch.len(), 1, "in-flight sending row must count toward hourly cap");
    }

    #[test]
    fn validation_pending_suppresses_after_max_deferral_window() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 2, 2).unwrap();
        let now = now_ms();
        let stale_due = now - 35 * 60 * 1000;
        let req = test_request(&tenant, ("telegram", "99"), MessageCategory::Event, "val-cap-1", "Check alert", Some(stale_due));
        let meta = DeliveryMeta { responsibility_id: Some("resp_1"), ..Default::default() };
        let row = enqueue_gated_with_meta(&conn, &req, &meta, now).unwrap().unwrap();
        // Simulate prior validation_pending deferral past the 30-minute cap.
        conn.execute(
            "UPDATE outbox SET suppression_reason='validation_pending', next_attempt_at=?1 WHERE id=?2",
            params![now - 1000, row.id],
        ).unwrap();
        let claimed = claim(&conn, (Some("telegram"), Some("default"), 5, None), 3, |_, _, _| Unknown).unwrap();
        assert!(claimed.is_empty());
        let (state, reason): (String, Option<String>) = conn
            .query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [&row.id], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(state, "suppressed");
        assert_eq!(reason.as_deref(), Some("validation_unavailable"));
    }
}
