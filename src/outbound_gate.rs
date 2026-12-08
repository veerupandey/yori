use crate::db::{map_outbox, now_ms, OutboxRow, Tenant};
use jiff::tz::TimeZone;
use jiff::Timestamp;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const ONE_HOUR_MS: i64 = 60 * 60 * 1000;
pub const STALE_REMINDER_MS: i64 = 2 * 60 * 60 * 1000; // >2h overdue => honest missed notice
pub const EXPIRED_PROACTIVE_MS: i64 = 24 * 60 * 60 * 1000; // >24h overdue => suppress

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageCategory {
    Reply,
    Approval,
    Question,
    Reminder,
    Event,
    Digest,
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
        }
    }

    pub fn is_proactive(self) -> bool {
        matches!(self, Self::Reminder | Self::Event | Self::Digest)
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

    let (status, suppression_reason, next_attempt_at) = match decision {
        GateDecision::Allow => ("queued", None, now_millis),
        GateDecision::Defer {
            next_attempt_at,
            reason,
        } => ("queued", Some(reason), next_attempt_at),
        GateDecision::Suppress { reason } => ("suppressed", Some(reason), now_millis),
    };

    let id = format!("out_{}", uuid::Uuid::new_v4().simple());
    let media_json = serde_json::to_string(req.media).unwrap_or_else(|_| "[]".into());
    conn.execute(
        "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json, status, suppression_reason, attempts, next_attempt_at, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13)",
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
            now_millis
        ],
    )?;

    conn.query_row(
        "SELECT id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json,
                status, suppression_reason, attempts, next_attempt_at, created_at
         FROM outbox WHERE id=?1",
        [&id],
        map_outbox,
    )
    .map(Some)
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

pub fn claim_due_outbox(
    conn: &Connection,
    channel_filter: Option<&str>,
    tenant_filter: Option<&str>,
    limit: usize,
) -> rusqlite::Result<Vec<OutboxRow>> {
    let now = now_ms();
    // Recover rows orphaned in `claimed` (e.g. after a crash/restart) after 5 minutes
    let stale_before = now - 5 * 60 * 1000;
    let _ = conn.execute(
        "UPDATE outbox SET status='queued', next_attempt_at=?1
         WHERE status='claimed' AND next_attempt_at <= ?2 AND attempts < 5",
        params![now, stale_before],
    );

    let mut sql = String::from(
        "SELECT id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json,
                status, suppression_reason, attempts, next_attempt_at, created_at
         FROM outbox
         WHERE status='queued' AND next_attempt_at <= ?1",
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
    sql.push_str(" ORDER BY created_at ASC LIMIT ");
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
    for row in rows {
        let is_proactive = matches!(row.category.as_str(), "reminder" | "event" | "digest");
        if is_proactive {
            // Re-enforce 24h expiry, quiet hours, and rolling hourly cap at dispatch time
            if now - row.created_at > EXPIRED_PROACTIVE_MS {
                let _ = conn.execute(
                    "UPDATE outbox SET status='suppressed', suppression_reason='expired_over_24h' WHERE id=?1",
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
                if sent_recent + inflight >= 3 {
                    let _ = conn.execute(
                        "UPDATE outbox SET next_attempt_at=?1, suppression_reason='proactive_cap' WHERE id=?2",
                        params![now + 15 * 60 * 1000, row.id],
                    );
                    continue;
                }
                *batch_proactive.entry(key).or_insert(0) += 1;
            }
        }
        conn.execute(
            "UPDATE outbox SET status='claimed', attempts=attempts+1, next_attempt_at=?1 WHERE id=?2",
            params![now, row.id],
        )?;
        claimed.push(row);
    }
    Ok(claimed)
}

pub fn mark_sent(conn: &Connection, row: &OutboxRow) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE outbox SET status='sent', suppression_reason=NULL WHERE id=?1",
        [&row.id],
    )?;
    record_proactive_dispatch(
        conn,
        &row.tenant_id,
        &row.channel_id,
        &row.category,
        now_ms(),
    )?;
    Ok(())
}

pub fn mark_retry_or_fail(
    conn: &Connection,
    id: &str,
    attempts: i64,
    reason: &str,
) -> rusqlite::Result<()> {
    if attempts >= 5 {
        conn.execute(
            "UPDATE outbox SET status='failed', suppression_reason=?1 WHERE id=?2",
            params![reason, id],
        )?;
    } else {
        let backoff_ms = 5_000 * (1i64 << attempts.min(5));
        conn.execute(
            "UPDATE outbox SET status='queued', suppression_reason=?1, next_attempt_at=?2 WHERE id=?3",
            params![reason, now_ms() + backoff_ms, id],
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
