use crate::db::{map_outbox, now_ms, OutboxRow, Tenant, OUTBOX_SELECT_COLS};
use jiff::tz::TimeZone;
use jiff::Timestamp;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const ONE_HOUR_MS: i64 = 60 * 60 * 1000;
pub const STALE_REMINDER_MS: i64 = 2 * 60 * 60 * 1000; // >2h overdue => honest missed notice
pub const EXPIRED_PROACTIVE_MS: i64 = 24 * 60 * 60 * 1000; // >24h overdue => suppress

/// Maps the authoritative `delivery_state` to the legacy `outbox.status` column via one helper.
pub fn legacy_status_for(delivery_state: &str) -> &'static str {
    match delivery_state {
        "queued" => "queued",
        "sending" => "claimed",
        "accepted" | "delivered" => "sent",
        "unconfirmed" => "unconfirmed",
        "held" => "held",
        "suppressed" => "suppressed",
        "failed" => "failed",
        _ => "queued",
    }
}

/// Inserts an outbound item directly in `held` state (e.g., preferred verified link revoked/expired)
/// so the update is preserved for the owner without guessing an unverified destination.
pub fn enqueue_held(
    conn: &Connection,
    req: &OutboundRequest<'_>,
    meta: &DeliveryMeta<'_>,
    reason: &str,
    now_millis: i64,
) -> rusqlite::Result<Option<OutboxRow>> {
    if let Some(key) = req.dedupe_key {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM outbox WHERE tenant_id=?1 AND dedupe_key=?2)",
            params![req.tenant.id, key],
            |r| r.get(0),
        )?;
        if exists {
            return Ok(None);
        }
    }
    let id = format!("out_{}", uuid::Uuid::new_v4().simple());
    let provider_request_key = format!("yori-{id}");
    let media_json = serde_json::to_string(req.media).unwrap_or_else(|_| "[]".into());
    conn.execute(
        "INSERT INTO outbox(
            id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json,
            status, suppression_reason, attempts, next_attempt_at, created_at,
            result_ref, part_index, provider_request_key, delivery_state, source_due_at, notification_created_at,
            destination_link_id, provider_account
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'held', ?10, 0, ?11, ?12, ?13, ?14, ?15, 'held', ?16, ?17, ?18, ?19)",
        params![
            id,
            req.tenant.id,
            req.channel_id,
            req.peer_id,
            req.thread_id,
            req.category.as_str(),
            req.dedupe_key,
            req.body,
            media_json,
            reason,
            now_millis,
            now_millis,
            meta.result_ref,
            meta.part_index,
            provider_request_key,
            req.source_due_at,
            meta.notification_created_at,
            meta.destination_link_id,
            meta.provider_account,
        ],
    )?;
    conn.query_row(
        &format!("SELECT {OUTBOX_SELECT_COLS} FROM outbox WHERE id=?1"),
        [&id],
        map_outbox,
    )
    .map(Some)
}

#[derive(Debug, Clone, Default)]
pub struct DeliveryMeta<'a> {
    pub result_ref: Option<&'a str>,
    pub part_index: i64,
    pub notification_created_at: Option<i64>,
    pub destination_link_id: Option<&'a str>,
    pub provider_account: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageCategory {
    Reply,
    Approval,
    Question,
    Reminder,
    Event,
    Digest,
    VerifyReply,
    VoiceCall,
}

impl MessageCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reply => "reply",
            Self::Approval => "approval",
            Self::Question => "question",
            Self::Reminder => "reminder",
            Self::Event => "event",
            Self::Digest => "digest",
            Self::VerifyReply => "verify_reply",
            Self::VoiceCall => "voice_call",
        }
    }

    pub fn is_proactive(self) -> bool {
        matches!(
            self,
            Self::Reminder | Self::Event | Self::Digest | Self::VoiceCall
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateDecision {
    Allow,
    Defer {
        next_attempt_at: i64,
        reason: &'static str,
    },
    Suppress {
        reason: &'static str,
    },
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
    let since = now_millis - ONE_HOUR_MS;
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM outbound_policy_log
         WHERE tenant_id=?1 AND channel_id=?2 AND dispatched_at >= ?3",
        params![tenant_id, channel_id, since],
        |r| r.get(0),
    )?;
    Ok(count.max(0) as usize)
}

pub fn evaluate_policy(
    conn: &Connection,
    tenant: &Tenant,
    channel_id: &str,
    category: MessageCategory,
    source_due_at: Option<i64>,
    proactive_cap_per_hour: usize,
    now_millis: i64,
) -> rusqlite::Result<GateDecision> {
    // Interactive replies, approvals, and clarifying questions are never blocked by quiet hours or proactive caps.
    if !category.is_proactive() {
        return Ok(GateDecision::Allow);
    }

    if let Some(due_at) = source_due_at {
        if now_millis - due_at > EXPIRED_PROACTIVE_MS {
            return Ok(GateDecision::Suppress {
                reason: "expired_over_24h",
            });
        }
    }

    if in_quiet_hours(
        now_millis,
        &tenant.timezone,
        tenant.quiet_start,
        tenant.quiet_end,
    ) {
        return Ok(GateDecision::Defer {
            next_attempt_at: now_millis + 15 * 60 * 1000,
            reason: "quiet_hours",
        });
    }

    let recent = count_recent_proactive(conn, &tenant.id, channel_id, now_millis)?;
    if recent >= proactive_cap_per_hour {
        return Ok(GateDecision::Defer {
            next_attempt_at: now_millis + 15 * 60 * 1000,
            reason: "proactive_hourly_cap",
        });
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

pub fn enqueue_gated(
    conn: &Connection,
    req: &OutboundRequest<'_>,
    now_millis: i64,
) -> rusqlite::Result<Option<OutboxRow>> {
    enqueue_gated_with_meta(conn, req, &DeliveryMeta::default(), now_millis)
}

pub fn enqueue_gated_with_meta(
    conn: &Connection,
    req: &OutboundRequest<'_>,
    meta: &DeliveryMeta<'_>,
    now_millis: i64,
) -> rusqlite::Result<Option<OutboxRow>> {
    // Deduplicate before inserting
    if let Some(key) = req.dedupe_key {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM outbox WHERE tenant_id=?1 AND dedupe_key=?2)",
            params![req.tenant.id, key],
            |r| r.get(0),
        )?;
        if exists {
            return Ok(None);
        }
    }

    let decision = evaluate_policy(
        conn,
        req.tenant,
        req.channel_id,
        req.category,
        req.source_due_at,
        req.proactive_cap_per_hour,
        now_millis,
    )?;

    let (delivery_state, suppression_reason, next_attempt_at) = match decision {
        GateDecision::Allow => ("queued", None, now_millis),
        GateDecision::Defer {
            next_attempt_at,
            reason,
        } => ("queued", Some(reason), next_attempt_at),
        GateDecision::Suppress { reason } => ("suppressed", Some(reason), now_millis),
    };
    let status = legacy_status_for(delivery_state);

    let id = format!("out_{}", uuid::Uuid::new_v4().simple());
    let provider_request_key = format!("yori-{id}");
    let media_json = serde_json::to_string(req.media).unwrap_or_else(|_| "[]".into());
    conn.execute(
        "INSERT INTO outbox(
            id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json,
            status, suppression_reason, attempts, next_attempt_at, created_at,
            result_ref, part_index, provider_request_key, delivery_state, source_due_at, notification_created_at,
            destination_link_id, provider_account
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21)",
        params![
            id,
            req.tenant.id,
            req.channel_id,
            req.peer_id,
            req.thread_id,
            req.category.as_str(),
            req.dedupe_key,
            req.body,
            media_json,
            status,
            suppression_reason,
            next_attempt_at,
            now_millis,
            meta.result_ref,
            meta.part_index,
            provider_request_key,
            delivery_state,
            req.source_due_at,
            meta.notification_created_at,
            meta.destination_link_id,
            meta.provider_account,
        ],
    )?;

    conn.query_row(
        &format!("SELECT {OUTBOX_SELECT_COLS} FROM outbox WHERE id=?1"),
        [&id],
        map_outbox,
    )
    .map(Some)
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
        return Ok(GateDecision::Suppress {
            reason: "tenant_not_active",
        });
    }
    let decision = evaluate_policy(
        conn,
        tenant,
        "twilio_voice",
        MessageCategory::VoiceCall,
        Some(now_millis),
        proactive_cap_per_hour,
        now_millis,
    )?;
    if decision == GateDecision::Allow {
        conn.execute(
            "INSERT INTO outbound_policy_log(tenant_id, channel_id, category, dispatched_at)
             VALUES (?1, 'twilio_voice', 'voice_call', ?2)",
            params![tenant.id, now_millis],
        )?;
    }
    Ok(decision)
}

pub fn record_proactive_dispatch(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    category: &str,
    now_millis: i64,
) -> rusqlite::Result<()> {
    if matches!(category, "reminder" | "event" | "digest") {
        conn.execute(
            "INSERT INTO outbound_policy_log(tenant_id, channel_id, category, dispatched_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![tenant_id, channel_id, category, now_millis],
        )?;
    }
    Ok(())
}

/// Reconciles outbox rows orphaned in `sending` (e.g., crash between provider send and receipt save).
/// Local `desk` rows are idempotent and re-queued; external channel sends become `unconfirmed`
/// so Yori never blindly duplicates an outbound message whose provider acceptance is unknown.
pub fn reconcile_orphaned_sending(conn: &Connection, now: i64, stale_before: i64) -> rusqlite::Result<usize> {
    let local_requeued = conn.execute(
        "UPDATE outbox
         SET delivery_state='queued', status='queued', next_attempt_at=?1
         WHERE delivery_state='sending' AND channel_id='desk' AND next_attempt_at <= ?2 AND attempts < 5",
        params![now, stale_before],
    )?;
    let external_unconfirmed = conn.execute(
        "UPDATE outbox
         SET delivery_state='unconfirmed', status='unconfirmed',
             suppression_reason='interrupted_during_send'
         WHERE delivery_state='sending' AND channel_id != 'desk' AND next_attempt_at <= ?1",
        params![stale_before],
    )?;
    if external_unconfirmed > 0 {
        let _ = conn.execute(
            "UPDATE delivery_attempts
             SET outcome='unconfirmed', error_detail='interrupted_during_send', finished_at=?1
             WHERE outcome='sending' AND outbox_id IN (
                 SELECT id FROM outbox WHERE delivery_state='unconfirmed'
             )",
            params![now],
        );
    }
    Ok(local_requeued + external_unconfirmed)
}

#[allow(dead_code)]
pub fn claim_due_outbox(
    conn: &Connection,
    channel_filter: Option<&str>,
    tenant_filter: Option<&str>,
    limit: usize,
) -> rusqlite::Result<Vec<OutboxRow>> {
    claim_due_outbox_with_cap(conn, channel_filter, tenant_filter, limit, 3)
}

/// Fail-closed authorization check executed both at claim time and immediately prior to
/// each external provider dispatch. Binds strictly to `destination_link_id` when present so a
/// newly created replacement link never automatically authorizes old queued/claimed content.
pub fn is_destination_authorized(
    conn: &Connection,
    row: &OutboxRow,
    now: i64,
) -> rusqlite::Result<bool> {
    if row.channel_id == "desk" || row.category == "verify_reply" {
        return Ok(true);
    }
    // Check tenant status first: suspended or torn-down tenants NEVER dispatch externally!
    let tenant_active: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM tenants WHERE id=?1 AND status='active')",
        [&row.tenant_id],
        |r| r.get(0),
    )?;
    if !tenant_active {
        return Ok(false);
    }
    // Validate the COMPLETE binding (`id`, `tenant_id`, `channel_id`, `provider_account`, `peer_id`)
    // so a valid link ID can never authorize a mismatched recipient or channel!
    if let Some(link_id) = row.destination_link_id.as_deref() {
        return conn.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM verified_channel_links
                WHERE id=?1 AND tenant_id=?2 AND channel_id=?3
                  AND provider_account=?4 AND peer_id=?5
                  AND status='active'
                  AND (expires_at IS NULL OR expires_at > ?6)
             )",
            params![
                link_id,
                row.tenant_id,
                row.channel_id,
                row.provider_account,
                row.peer_id,
                now
            ],
            |r| r.get(0),
        );
    }
    let active = crate::db::find_active_verified_link(
        conn,
        &row.channel_id,
        &row.provider_account,
        &row.peer_id,
        now,
    )?;
    if let Some(link) = active {
        return Ok(link.tenant_id == row.tenant_id);
    }
    // Fail closed if this tenant has any revoked/expired link or any verified link configured;
    // preserve legacy single-owner rows ONLY when zero verified links exist for the tenant.
    let has_any_links: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM verified_channel_links WHERE tenant_id=?1)",
        [&row.tenant_id],
        |r| r.get(0),
    )?;
    Ok(!has_any_links)
}

pub fn hold_outbox_row(conn: &Connection, row_id: &str, reason: &str) -> rusqlite::Result<()> {
    let now = now_ms();
    conn.execute(
        "UPDATE outbox SET delivery_state='held', status='held', suppression_reason=?1 WHERE id=?2",
        params![reason, row_id],
    )?;
    let _ = conn.execute(
        "UPDATE delivery_attempts SET outcome='held', error_detail=?1, finished_at=?2
         WHERE outbox_id=?3 AND outcome='sending'",
        params![reason, now, row_id],
    );
    let _ = conn.execute(
        "UPDATE schedule_deliveries SET delivery_state='held' WHERE outbox_id=?1",
        [row_id],
    );
    Ok(())
}

pub fn claim_due_outbox_with_cap(
    conn: &Connection,
    channel_filter: Option<&str>,
    tenant_filter: Option<&str>,
    limit: usize,
    proactive_cap_per_hour: usize,
) -> rusqlite::Result<Vec<OutboxRow>> {
    let now = now_ms();
    let stale_before = now - 5 * 60 * 1000;
    let _ = reconcile_orphaned_sending(conn, now, stale_before);

    let mut sql = format!(
        "SELECT {OUTBOX_SELECT_COLS}
         FROM outbox
         WHERE delivery_state='queued' AND next_attempt_at <= ?1"
    );
    if channel_filter.is_some() {
        sql.push_str(" AND channel_id = ?2");
    }
    if tenant_filter.is_some() {
        sql.push_str(if channel_filter.is_some() {
            " AND tenant_id = ?3"
        } else {
            " AND tenant_id = ?2"
        });
    }
    sql.push_str(" ORDER BY created_at ASC, part_index ASC LIMIT ");
    sql.push_str(&limit.max(1).to_string());

    let mut stmt = conn.prepare(&sql)?;
    let rows: Vec<OutboxRow> = match (channel_filter, tenant_filter) {
        (Some(ch), Some(t)) => stmt
            .query_map(params![now, ch, t], map_outbox)?
            .collect::<rusqlite::Result<Vec<_>>>()?,
        (Some(ch), None) => stmt
            .query_map(params![now, ch], map_outbox)?
            .collect::<rusqlite::Result<Vec<_>>>()?,
        (None, Some(t)) => stmt
            .query_map(params![now, t], map_outbox)?
            .collect::<rusqlite::Result<Vec<_>>>()?,
        (None, None) => stmt
            .query_map(params![now], map_outbox)?
            .collect::<rusqlite::Result<Vec<_>>>()?,
    };

    let mut claimed = Vec::new();
    let mut batch_proactive: std::collections::HashMap<(String, String), usize> =
        std::collections::HashMap::new();
    for mut row in rows {
        // Fail-closed revalidation of verified destination link before claiming for external dispatch.
        match is_destination_authorized(conn, &row, now) {
            Ok(true) => {}
            Ok(false) => {
                let _ = hold_outbox_row(conn, &row.id, "link_revoked_or_expired");
                continue;
            }
            Err(_) => {
                // Fail closed on verification query errors — do NOT dispatch.
                continue;
            }
        }
        let is_proactive = matches!(row.category.as_str(), "reminder" | "event" | "digest");
        if is_proactive {
            // Re-enforce 24h expiry (using source_due_at when known), quiet hours, and rolling hourly cap at dispatch time
            let reference_time = row.source_due_at.unwrap_or(row.created_at);
            if now - reference_time > EXPIRED_PROACTIVE_MS {
                let _ = conn.execute(
                    "UPDATE outbox SET delivery_state='suppressed', status='suppressed', suppression_reason='expired_over_24h' WHERE id=?1",
                    [&row.id],
                );
                continue;
            }
            if let Ok(Some(tenant)) = crate::db::get_tenant(conn, &row.tenant_id) {
                if in_quiet_hours(now, &tenant.timezone, tenant.quiet_start, tenant.quiet_end) {
                    let _ = conn.execute(
                        "UPDATE outbox SET next_attempt_at=?1, suppression_reason='quiet_hours' WHERE id=?2",
                        params![now + 15 * 60 * 1000, row.id],
                    );
                    continue;
                }
                let sent_recent =
                    count_recent_proactive(conn, &tenant.id, &row.channel_id, now).unwrap_or(0);
                let key = (tenant.id.clone(), row.channel_id.clone());
                let inflight = *batch_proactive.get(&key).unwrap_or(&0);
                if sent_recent + inflight >= proactive_cap_per_hour {
                    let _ = conn.execute(
                        "UPDATE outbox SET next_attempt_at=?1, suppression_reason='proactive_hourly_cap' WHERE id=?2",
                        params![now + 15 * 60 * 1000, row.id],
                    );
                    continue;
                }
                *batch_proactive.entry(key).or_insert(0) += 1;
            }
        }
        let next_attempt = row.attempts + 1;
        let req_key = row
            .provider_request_key
            .clone()
            .unwrap_or_else(|| format!("yori-{}", row.id));
        conn.execute(
            "UPDATE outbox
             SET delivery_state='sending', status='claimed', attempts=?1, next_attempt_at=?2, provider_request_key=?3
             WHERE id=?4",
            params![next_attempt, now, req_key, row.id],
        )?;
        let attempt_id = format!("att_{}", uuid::Uuid::new_v4().simple());
        let _ = conn.execute(
            "INSERT INTO delivery_attempts(id, tenant_id, outbox_id, attempt_no, provider_request_key, outcome, started_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'sending', ?6)",
            params![attempt_id, row.tenant_id, row.id, next_attempt, req_key, now],
        );
        row.attempts = next_attempt;
        row.delivery_state = "sending".into();
        row.status = "claimed".into();
        row.provider_request_key = Some(req_key);
        claimed.push(row);
    }
    Ok(claimed)
}

#[allow(dead_code)]
pub fn mark_sent(conn: &Connection, row: &OutboxRow) -> rusqlite::Result<()> {
    mark_accepted(conn, row, None)
}

pub fn mark_accepted(
    conn: &Connection,
    row: &OutboxRow,
    provider_receipt: Option<&str>,
) -> rusqlite::Result<()> {
    let now = now_ms();
    let state = if row.channel_id == "desk" {
        "delivered"
    } else {
        "accepted"
    };
    let confirmed_at = if state == "delivered" { Some(now) } else { None };
    conn.execute(
        "UPDATE outbox
         SET delivery_state=?1, status=?2, suppression_reason=NULL,
             provider_receipt=COALESCE(?3, provider_receipt),
             sent_at=COALESCE(sent_at, ?4),
             confirmed_at=COALESCE(confirmed_at, ?5)
         WHERE id=?6",
        params![
            state,
            legacy_status_for(state),
            provider_receipt,
            now,
            confirmed_at,
            row.id
        ],
    )?;
    let _ = conn.execute(
        "UPDATE delivery_attempts
         SET outcome=?1, provider_receipt=COALESCE(?2, provider_receipt), finished_at=?3
         WHERE outbox_id=?4 AND outcome='sending'",
        params![state, provider_receipt, now, row.id],
    );
    let _ = conn.execute(
        "UPDATE schedule_deliveries SET delivery_state=?1 WHERE outbox_id=?2",
        params![state, row.id],
    );
    record_proactive_dispatch(
        conn,
        &row.tenant_id,
        &row.channel_id,
        &row.category,
        now,
    )?;
    Ok(())
}

pub fn mark_unconfirmed(
    conn: &Connection,
    row: &OutboxRow,
    reason: &str,
) -> rusqlite::Result<()> {
    let now = now_ms();
    conn.execute(
        "UPDATE outbox
         SET delivery_state='unconfirmed', status='unconfirmed', suppression_reason=?1
         WHERE id=?2",
        params![reason, row.id],
    )?;
    let _ = conn.execute(
        "UPDATE delivery_attempts
         SET outcome='unconfirmed', error_detail=?1, finished_at=?2
         WHERE outbox_id=?3 AND outcome='sending'",
        params![reason, now, row.id],
    );
    let _ = conn.execute(
        "UPDATE schedule_deliveries SET delivery_state='unconfirmed' WHERE outbox_id=?1",
        params![row.id],
    );
    Ok(())
}

pub fn mark_retry_or_fail(
    conn: &Connection,
    id: &str,
    attempts: i64,
    reason: &str,
) -> rusqlite::Result<()> {
    let now = now_ms();
    let _ = conn.execute(
        "UPDATE delivery_attempts
         SET outcome='failed', error_detail=?1, finished_at=?2
         WHERE outbox_id=?3 AND outcome='sending'",
        params![reason, now, id],
    );
    if attempts >= 5 {
        conn.execute(
            "UPDATE outbox SET delivery_state='failed', status='failed', suppression_reason=?1 WHERE id=?2",
            params![reason, id],
        )?;
        let _ = conn.execute(
            "UPDATE schedule_deliveries SET delivery_state='failed' WHERE outbox_id=?1",
            params![id],
        );
    } else {
        let backoff_ms = 5_000 * (1i64 << attempts.min(5));
        conn.execute(
            "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason=?1, next_attempt_at=?2 WHERE id=?3",
            params![reason, now + backoff_ms, id],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    fn utc_ms(iso: &str) -> i64 {
        iso.parse::<Timestamp>().unwrap().as_millisecond()
    }

    #[test]
    fn quiet_hours_respect_owner_timezone_and_allow_interactive_replies() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let tenant =
            db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "America/Toronto", 22, 8)
                .unwrap();

        // 2026-07-01T03:30:00Z is 23:30 EDT in Toronto (inside 22..08 quiet hours)
        let night_ms = utc_ms("2026-07-01T03:30:00Z");
        assert!(in_quiet_hours(night_ms, "America/Toronto", 22, 8));

        let proactive = evaluate_policy(
            &conn,
            &tenant,
            "imessage",
            MessageCategory::Reminder,
            Some(night_ms),
            3,
            night_ms,
        )
        .unwrap();
        assert!(matches!(
            proactive,
            GateDecision::Defer {
                reason: "quiet_hours",
                ..
            }
        ));

        let reply = evaluate_policy(
            &conn,
            &tenant,
            "imessage",
            MessageCategory::Reply,
            None,
            3,
            night_ms,
        )
        .unwrap();
        assert_eq!(reply, GateDecision::Allow);
    }

    #[test]
    fn enforces_rolling_hourly_proactive_cap_and_24h_expiry() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let tenant =
            db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        let noon = utc_ms("2026-07-01T12:00:00Z");

        for i in 0..3 {
            record_proactive_dispatch(&conn, &tenant.id, "telegram", "reminder", noon - i * 60_000)
                .unwrap();
        }
        let fourth = evaluate_policy(
            &conn,
            &tenant,
            "telegram",
            MessageCategory::Event,
            Some(noon),
            3,
            noon,
        )
        .unwrap();
        assert!(matches!(
            fourth,
            GateDecision::Defer {
                reason: "proactive_hourly_cap",
                ..
            }
        ));

        // Different channel is independent
        let other = evaluate_policy(
            &conn,
            &tenant,
            "imessage",
            MessageCategory::Event,
            Some(noon),
            3,
            noon,
        )
        .unwrap();
        assert_eq!(other, GateDecision::Allow);

        // Over 24h stale is suppressed
        let stale = evaluate_policy(
            &conn,
            &tenant,
            "imessage",
            MessageCategory::Reminder,
            Some(noon - EXPIRED_PROACTIVE_MS - 1000),
            3,
            noon,
        )
        .unwrap();
        assert_eq!(
            stale,
            GateDecision::Suppress {
                reason: "expired_over_24h"
            }
        );
    }

    #[test]
    fn deduplicates_and_backs_off_retries_then_fails_at_5() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let tenant =
            db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        let now = utc_ms("2026-07-01T12:00:00Z");

        let req = OutboundRequest {
            tenant: &tenant,
            channel_id: "telegram",
            peer_id: "99",
            thread_id: None,
            category: MessageCategory::Reminder,
            dedupe_key: Some("rem:1:due"),
            body: "Call Alex",
            media: &[],
            source_due_at: Some(now),
            proactive_cap_per_hour: 3,
        };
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
}
