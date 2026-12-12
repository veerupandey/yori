use crate::config::Config;
use crate::db::{self, Db, EventFollowRow, ReminderRow, Tenant};
use crate::kageha::KagehaClient;
use crate::outbound_gate::{
    self, DeliveryMeta, MessageCategory, OutboundRequest, EXPIRED_PROACTIVE_MS, STALE_REMINDER_MS,
};
use crate::router::format_local_time;
use jiff::civil::DateTime;
use jiff::tz::TimeZone;
use jiff::Timestamp;
use rusqlite::{params, Connection};
use std::sync::Arc;
use std::time::Duration;

const EVENT_HEADS_UP_MS: i64 = 15 * 60 * 1000;

#[derive(Debug, Clone)]
pub struct ParsedIcsEvent {
    pub uid: String,
    pub title: String,
    pub start_at: i64,
    pub timezone: String,
    pub location: Option<String>,
    pub cancelled: bool,
}

/// Parses VEVENT blocks from an ICS payload with explicit TZID/UTC handling and EXDATE skipping.
pub fn parse_ics_events(ics: &str, fallback_tz: &str) -> Vec<ParsedIcsEvent> {
    // Unfold RFC 5545 folded lines (CRLF/LF followed by space or tab)
    let unfolded = ics
        .replace("\r\n ", "")
        .replace("\r\n\t", "")
        .replace("\n ", "")
        .replace("\n\t", "");

    let mut out = Vec::new();
    let mut in_event = false;
    let mut uid = String::new();
    let mut title = String::new();
    let mut dtstart_raw = String::new();
    let mut tzid: Option<String> = None;
    let mut location: Option<String> = None;
    let mut cancelled = false;
    let mut exdates: Vec<String> = Vec::new();

    for raw in unfolded.lines() {
        let line = raw.trim();
        if line == "BEGIN:VEVENT" {
            in_event = true;
            uid.clear();
            title.clear();
            dtstart_raw.clear();
            tzid = None;
            location = None;
            cancelled = false;
            exdates.clear();
            continue;
        }
        if line == "END:VEVENT" && in_event {
            in_event = false;
            if !uid.is_empty() && !dtstart_raw.is_empty() {
                let effective_tz = tzid.clone().unwrap_or_else(|| fallback_tz.to_string());
                if let Some(start_at) = parse_ics_timestamp(&dtstart_raw, &effective_tz) {
                    let excluded = exdates.iter().any(|ex| {
                        parse_ics_timestamp(ex, &effective_tz)
                            .map(|ex_ms| ex_ms == start_at)
                            .unwrap_or(false)
                    });
                    if !excluded {
                        out.push(ParsedIcsEvent {
                            uid: uid.clone(),
                            title: if title.is_empty() {
                                "Calendar event".into()
                            } else {
                                title.clone()
                            },
                            start_at,
                            timezone: effective_tz,
                            location: location.clone(),
                            cancelled,
                        });
                    }
                }
            }
            continue;
        }
        if !in_event {
            continue;
        }
        let Some((key_part, val)) = line.split_once(':') else {
            continue;
        };
        let mut key_segments = key_part.split(';');
        let prop = key_segments.next().unwrap_or("").to_ascii_uppercase();
        match prop.as_str() {
            "UID" => uid = val.trim().to_string(),
            "SUMMARY" => title = val.trim().to_string(),
            "LOCATION" => {
                let loc = val.trim();
                if !loc.is_empty() {
                    location = Some(loc.to_string());
                }
            }
            "STATUS" => {
                if val.trim().eq_ignore_ascii_case("CANCELLED") {
                    cancelled = true;
                }
            }
            "DTSTART" => {
                dtstart_raw = val.trim().to_string();
                for param in key_segments {
                    if let Some(z) = param
                        .strip_prefix("TZID=")
                        .or_else(|| param.strip_prefix("tzid="))
                    {
                        tzid = Some(z.trim().to_string());
                    }
                }
            }
            "EXDATE" => {
                for item in val.split(',') {
                    let trimmed = item.trim();
                    if !trimmed.is_empty() {
                        exdates.push(trimmed.to_string());
                    }
                }
            }
            _ => {}
        }
    }
    out
}

fn parse_ics_timestamp(raw: &str, tz_name: &str) -> Option<i64> {
    let s = raw.trim();
    if s.len() == 16 && s.ends_with('Z') && s.as_bytes()[8] == b'T' {
        let dt = parse_compact_dt(&s[..15])?;
        let ts = TimeZone::UTC.to_ambiguous_timestamp(dt).compatible().ok()?;
        return Some(ts.as_millisecond());
    }
    if s.len() == 15 && s.as_bytes()[8] == b'T' {
        let dt = parse_compact_dt(s)?;
        let tz = TimeZone::get(tz_name).unwrap_or(TimeZone::UTC);
        // `compatible` handles spring-forward gaps & fall-back DST ambiguity cleanly
        let ts = tz.to_ambiguous_timestamp(dt).compatible().ok()?;
        return Some(ts.as_millisecond());
    }
    if let Ok(ts) = s.parse::<Timestamp>() {
        return Some(ts.as_millisecond());
    }
    None
}

fn parse_compact_dt(s: &str) -> Option<DateTime> {
    let year: i16 = s[0..4].parse().ok()?;
    let month: i8 = s[4..6].parse().ok()?;
    let day: i8 = s[6..8].parse().ok()?;
    let hour: i8 = s[9..11].parse().ok()?;
    let minute: i8 = s[11..13].parse().ok()?;
    let second: i8 = s[13..15].parse().ok()?;
    DateTime::new(year, month, day, hour, minute, second, 0).ok()
}

pub fn create_reminder(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    peer_id: &str,
    thread_id: Option<&str>,
    title: &str,
    due_at: i64,
) -> rusqlite::Result<ReminderRow> {
    let id = format!("rem_{}", uuid::Uuid::new_v4().simple());
    let now = db::now_ms();
    conn.execute(
        "INSERT INTO reminders(id, tenant_id, channel_id, peer_id, thread_id, title, due_at, status, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8)",
        params![id, tenant_id, channel_id, peer_id, thread_id, title, due_at, now],
    )?;
    Ok(ReminderRow {
        id,
        tenant_id: tenant_id.to_string(),
        channel_id: channel_id.to_string(),
        peer_id: peer_id.to_string(),
        thread_id: thread_id.map(str::to_string),
        title: title.to_string(),
        due_at,
        status: "pending".into(),
        created_at: now,
    })
}

pub fn upsert_event_follow(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    peer_id: &str,
    ev: &ParsedIcsEvent,
) -> rusqlite::Result<String> {
    let id = format!("evt_{}", uuid::Uuid::new_v4().simple());
    let status = if ev.cancelled { "cancelled" } else { "active" };
    let now = db::now_ms();
    conn.execute(
        "INSERT INTO event_follows(id, tenant_id, channel_id, peer_id, source_uid, title, start_at, timezone, location, status, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(tenant_id, source_uid) DO UPDATE SET
            title=excluded.title,
            start_at=excluded.start_at,
            timezone=excluded.timezone,
            location=excluded.location,
            status=excluded.status,
            updated_at=excluded.updated_at",
        params![
            id,
            tenant_id,
            channel_id,
            peer_id,
            ev.uid,
            ev.title,
            ev.start_at,
            ev.timezone,
            ev.location,
            status,
            now
        ],
    )?;
    Ok(id)
}

pub fn process_due_reminders(
    conn: &Connection,
    cfg: &Config,
    now_millis: i64,
) -> rusqlite::Result<usize> {
    let mut stmt = conn.prepare(
        "SELECT id, tenant_id, channel_id, peer_id, thread_id, title, due_at, status, created_at
         FROM reminders
         WHERE status='pending' AND due_at <= ?1
         ORDER BY due_at ASC LIMIT 50",
    )?;
    let due: Vec<ReminderRow> = stmt
        .query_map([now_millis], |r| {
            Ok(ReminderRow {
                id: r.get(0)?,
                tenant_id: r.get(1)?,
                channel_id: r.get(2)?,
                peer_id: r.get(3)?,
                thread_id: r.get(4)?,
                title: r.get(5)?,
                due_at: r.get(6)?,
                status: r.get(7)?,
                created_at: r.get(8)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut processed = 0;
    for rem in due {
        let Some(tenant) = db::get_tenant(conn, &rem.tenant_id)? else {
            continue;
        };
        let overdue = now_millis - rem.due_at;
        if overdue > EXPIRED_PROACTIVE_MS {
            conn.execute(
                "UPDATE reminders SET status='missed' WHERE id=?1",
                [&rem.id],
            )?;
            continue;
        }
        let (next_status, body, dedupe) = if overdue > STALE_REMINDER_MS {
            (
                "missed",
                format!(
                    "Missed reminder (was due {}): {}",
                    format_local_time(rem.due_at, &tenant.timezone),
                    rem.title
                ),
                format!("rem:{}:missed", rem.id),
            )
        } else {
            (
                "sent",
                format!("Reminder: {}", rem.title),
                format!("rem:{}:due", rem.id),
            )
        };

        let dest = if rem.channel_id == "desk" {
            ProactiveDest::Verified {
                channel_id: rem.channel_id.clone(),
                peer_id: rem.peer_id.clone(),
                thread_id: rem.thread_id.clone(),
                link_id: None,
                provider_account: String::new(),
            }
        } else {
            resolve_proactive_destination(conn, &tenant, None, now_millis)?
        };
        let (channel_id, peer_id, link_id, provider_account, hold_reason) = match dest {
            ProactiveDest::Verified {
                channel_id,
                peer_id,
                link_id,
                provider_account,
                ..
            } => (channel_id, peer_id, link_id, provider_account, None),
            ProactiveDest::Held {
                channel_id,
                peer_id,
                reason,
            } => (channel_id, peer_id, None, String::new(), Some(reason)),
            ProactiveDest::None => (
                rem.channel_id.clone(),
                rem.peer_id.clone(),
                None,
                String::new(),
                Some("no_verified_destination"),
            ),
        };
        let out_req = OutboundRequest {
            tenant: &tenant,
            channel_id: &channel_id,
            peer_id: &peer_id,
            thread_id: rem.thread_id.as_deref(),
            category: MessageCategory::Reminder,
            dedupe_key: Some(&dedupe),
            body: &body,
            media: &[],
            source_due_at: Some(rem.due_at),
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        };
        let meta = DeliveryMeta {
            result_ref: Some(&rem.id),
            part_index: 0,
            notification_created_at: None,
            destination_link_id: link_id.as_deref(),
            provider_account: &provider_account,
        };
        if let Some(reason) = hold_reason {
            outbound_gate::enqueue_held(conn, &out_req, &meta, reason, now_millis)?;
        } else {
            outbound_gate::enqueue_gated_with_meta(conn, &out_req, &meta, now_millis)?;
        }
        conn.execute(
            "UPDATE reminders SET status=?1 WHERE id=?2",
            params![next_status, rem.id],
        )?;
        processed += 1;
    }
    Ok(processed)
}

pub fn process_due_events(
    conn: &Connection,
    cfg: &Config,
    now_millis: i64,
) -> rusqlite::Result<usize> {
    let horizon = now_millis + EVENT_HEADS_UP_MS;
    let mut stmt = conn.prepare(
        "SELECT id, tenant_id, channel_id, peer_id, source_uid, title, start_at, timezone, location, status, reminded_at, updated_at
         FROM event_follows
         WHERE status='active' AND reminded_at IS NULL AND start_at <= ?1
         ORDER BY start_at ASC LIMIT 50",
    )?;
    let events: Vec<EventFollowRow> = stmt
        .query_map([horizon], |r| {
            Ok(EventFollowRow {
                id: r.get(0)?,
                tenant_id: r.get(1)?,
                channel_id: r.get(2)?,
                peer_id: r.get(3)?,
                source_uid: r.get(4)?,
                title: r.get(5)?,
                start_at: r.get(6)?,
                timezone: r.get(7)?,
                location: r.get(8)?,
                status: r.get(9)?,
                reminded_at: r.get(10)?,
                updated_at: r.get(11)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut processed = 0;
    for ev in events {
        let Some(tenant) = db::get_tenant(conn, &ev.tenant_id)? else {
            continue;
        };
        let overdue = now_millis - ev.start_at;
        if overdue > EXPIRED_PROACTIVE_MS {
            conn.execute(
                "UPDATE event_follows SET reminded_at=?1, status='missed' WHERE id=?2",
                params![now_millis, ev.id],
            )?;
            continue;
        }
        let loc_suffix = ev
            .location
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|l| format!(" @ {l}"))
            .unwrap_or_default();
        let when = format_local_time(ev.start_at, &ev.timezone);
        let (body, dedupe) = if overdue > 0 {
            (
                format!(
                    "Missed event alert: {}{} (started {})",
                    ev.title, loc_suffix, when
                ),
                format!("event:{}:missed:{}", ev.id, ev.start_at),
            )
        } else {
            (
                format!("Coming up: {}{} at {}", ev.title, loc_suffix, when),
                format!("event:{}:heads_up:{}", ev.id, ev.start_at),
            )
        };

        let dest = if ev.channel_id == "desk" {
            ProactiveDest::Verified {
                channel_id: ev.channel_id.clone(),
                peer_id: ev.peer_id.clone(),
                thread_id: None,
                link_id: None,
                provider_account: String::new(),
            }
        } else {
            resolve_proactive_destination(conn, &tenant, None, now_millis)?
        };
        let (channel_id, peer_id, link_id, provider_account, hold_reason) = match dest {
            ProactiveDest::Verified {
                channel_id,
                peer_id,
                link_id,
                provider_account,
                ..
            } => (channel_id, peer_id, link_id, provider_account, None),
            ProactiveDest::Held {
                channel_id,
                peer_id,
                reason,
            } => (channel_id, peer_id, None, String::new(), Some(reason)),
            ProactiveDest::None => (
                ev.channel_id.clone(),
                ev.peer_id.clone(),
                None,
                String::new(),
                Some("no_verified_destination"),
            ),
        };
        let out_req = OutboundRequest {
            tenant: &tenant,
            channel_id: &channel_id,
            peer_id: &peer_id,
            thread_id: None,
            category: MessageCategory::Event,
            dedupe_key: Some(&dedupe),
            body: &body,
            media: &[],
            source_due_at: Some(ev.start_at),
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        };
        let meta = DeliveryMeta {
            result_ref: Some(&ev.id),
            part_index: 0,
            notification_created_at: None,
            destination_link_id: link_id.as_deref(),
            provider_account: &provider_account,
        };
        if let Some(reason) = hold_reason {
            outbound_gate::enqueue_held(conn, &out_req, &meta, reason, now_millis)?;
        } else {
            outbound_gate::enqueue_gated_with_meta(conn, &out_req, &meta, now_millis)?;
        }
        conn.execute(
            "UPDATE event_follows SET reminded_at=?1 WHERE id=?2",
            params![now_millis, ev.id],
        )?;
        processed += 1;
    }
    Ok(processed)
}

pub fn process_daily_digests(
    conn: &Connection,
    cfg: &Config,
    now_millis: i64,
) -> rusqlite::Result<usize> {
    let tenants = db::list_tenants(conn)?;
    let mut sent = 0;
    for tenant in tenants {
        let Some(target_hour) = tenant.digest_hour else {
            continue;
        };
        let ts = Timestamp::from_millisecond(now_millis).unwrap_or_else(|_| Timestamp::now());
        let tz = TimeZone::get(&tenant.timezone).unwrap_or(TimeZone::UTC);
        let zoned = tz.to_datetime(ts);
        if zoned.hour() as u8 != target_hour {
            continue;
        }
        let date_key = format!(
            "{:04}-{:02}-{:02}",
            zoned.year(),
            zoned.month(),
            zoned.day()
        );
        let dedupe = format!("digest:{}:{}", tenant.id, date_key);

        let pending_reminders: i64 = conn.query_row(
            "SELECT COUNT(*) FROM reminders WHERE tenant_id=?1 AND status='pending'",
            [&tenant.id],
            |r| r.get(0),
        )?;
        let waiting_topics: i64 = conn.query_row(
            "SELECT COUNT(*) FROM threads WHERE tenant_id=?1 AND state='waiting'",
            [&tenant.id],
            |r| r.get(0),
        )?;
        if pending_reminders == 0 && waiting_topics == 0 {
            continue;
        }
        let dest = resolve_proactive_destination(conn, &tenant, None, now_millis)?;
        let (channel_id, peer_id, link_id, provider_account, hold_reason) = match dest {
            ProactiveDest::Verified {
                channel_id,
                peer_id,
                link_id,
                provider_account,
                ..
            } => (channel_id, peer_id, link_id, provider_account, None),
            ProactiveDest::Held {
                channel_id,
                peer_id,
                reason,
            } => (channel_id, peer_id, None, String::new(), Some(reason)),
            ProactiveDest::None => continue,
        };

        let body = format!(
            "Morning brief ({date_key}): {pending_reminders} pending reminder(s), {waiting_topics} topic(s) waiting on you."
        );
        let req = OutboundRequest {
            tenant: &tenant,
            channel_id: &channel_id,
            peer_id: &peer_id,
            thread_id: None,
            category: MessageCategory::Digest,
            dedupe_key: Some(&dedupe),
            body: &body,
            media: &[],
            source_due_at: Some(now_millis),
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        };
        let meta = DeliveryMeta {
            result_ref: Some(&dedupe),
            part_index: 0,
            notification_created_at: None,
            destination_link_id: link_id.as_deref(),
            provider_account: &provider_account,
        };
        if let Some(reason) = hold_reason {
            let _ = outbound_gate::enqueue_held(conn, &req, &meta, reason, now_millis)?;
        } else if outbound_gate::enqueue_gated_with_meta(conn, &req, &meta, now_millis)?.is_some() {
            sent += 1;
        }
    }
    Ok(sent)
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum ProactiveDest {
    Verified {
        channel_id: String,
        peer_id: String,
        thread_id: Option<String>,
        link_id: Option<String>,
        provider_account: String,
    },
    Held {
        channel_id: String,
        peer_id: String,
        reason: &'static str,
    },
    None,
}

/// Resolves the proactive destination for an owner without EVER picking recipients by recent activity.
/// Uses `owner_preferences.preferred_link_id` -> active verified link -> held (if links exist but revoked/expired)
/// -> local Owner Desk fallback when no external verified links exist.
pub fn resolve_proactive_destination(
    conn: &Connection,
    tenant: &Tenant,
    origin_session_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<ProactiveDest> {
    if let Some(pref_id) = db::get_preferred_link_id(conn, &tenant.id)? {
        if let Some(link) = db::get_verified_link_by_id(conn, &tenant.id, &pref_id)? {
            let active = link.status == "active"
                && link.expires_at.is_none_or(|exp| exp > now);
            if active {
                return Ok(ProactiveDest::Verified {
                    channel_id: link.channel_id,
                    peer_id: link.peer_id,
                    thread_id: None,
                    link_id: Some(link.id),
                    provider_account: link.provider_account,
                });
            }
            return Ok(ProactiveDest::Held {
                channel_id: link.channel_id,
                peer_id: link.peer_id,
                reason: "preferred_link_revoked_or_expired",
            });
        }
        return Ok(ProactiveDest::Held {
            channel_id: "desk".into(),
            peer_id: "owner".into(),
            reason: "preferred_link_missing",
        });
    }

    // If any verified link exists for this tenant, use an active verified link or hold if all revoked.
    let links = db::list_verified_links(conn, &tenant.id)?;
    if !links.is_empty() {
        if let Some(active) = links
            .iter()
            .find(|l| l.status == "active" && l.expires_at.is_none_or(|exp| exp > now))
        {
            return Ok(ProactiveDest::Verified {
                channel_id: active.channel_id.clone(),
                peer_id: active.peer_id.clone(),
                thread_id: None,
                link_id: Some(active.id.clone()),
                provider_account: active.provider_account.clone(),
            });
        }
        let last = &links[0];
        return Ok(ProactiveDest::Held {
            channel_id: last.channel_id.clone(),
            peer_id: last.peer_id.clone(),
            reason: "verified_link_revoked_or_expired",
        });
    }

    // Single-owner local Desk-only fallback when no external verified links exist:
    // never pick an unverified external peer by recent thread activity.
    if let Some((ch, peer, tid)) = origin_peer_for_session(conn, &tenant.id, origin_session_id)? {
        if ch == "desk" {
            return Ok(ProactiveDest::Verified {
                channel_id: ch,
                peer_id: peer,
                thread_id: tid,
                link_id: None,
                provider_account: String::new(),
            });
        }
    }
    Ok(ProactiveDest::Verified {
        channel_id: "desk".into(),
        peer_id: "owner".into(),
        thread_id: None,
        link_id: None,
        provider_account: String::new(),
    })
}

/// Converts a documented epoch timestamp (seconds or milliseconds) to epoch milliseconds once.
/// Kageha schedule/notification timestamps are epoch seconds; values below 1e11 are treated as seconds.
pub fn normalize_epoch_ms(raw: i64, unit_hint: Option<&str>) -> i64 {
    if raw <= 0 {
        return raw;
    }
    match unit_hint {
        Some("seconds") if raw < 100_000_000_000 => raw.saturating_mul(1000),
        Some("milliseconds") => raw,
        _ => {
            if raw < 100_000_000_000 {
                raw.saturating_mul(1000)
            } else {
                raw
            }
        }
    }
}

fn origin_peer_for_session(
    conn: &Connection,
    tenant_id: &str,
    origin_session_id: Option<&str>,
) -> rusqlite::Result<Option<(String, String, Option<String>)>> {
    let Some(sid) = origin_session_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let mut stmt = conn.prepare(
        "SELECT channel_id, peer_id, id FROM threads
         WHERE tenant_id=?1 AND kageha_session_id=?2
         ORDER BY updated_at DESC LIMIT 1",
    )?;
    let mut rows = stmt.query(params![tenant_id, sid])?;
    if let Some(row) = rows.next()? {
        return Ok(Some((row.get(0)?, row.get(1)?, Some(row.get(2)?))));
    }
    Ok(None)
}

pub fn ingest_kageha_notifications(
    conn: &mut Connection,
    cfg: &Config,
    tenant: &Tenant,
    items: &[serde_json::Value],
    unit_hint: Option<&str>,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut to_mark_read = Vec::new();
    for item in items {
        if item["read"].as_bool() == Some(true) || item["read_at"].is_i64() {
            continue;
        }
        let nid = item["id"].as_str().unwrap_or("");
        let summary = item["summary"]
            .as_str()
            .or_else(|| item["body"].as_str())
            .or_else(|| item["message"].as_str())
            .unwrap_or("")
            .trim();
        if nid.is_empty() || summary.is_empty() {
            continue;
        }
        let origin_sid = item["origin_session_id"].as_str();
        let dest = resolve_proactive_destination(conn, tenant, origin_sid, now)?;
        let (channel_id, peer_id, thread_id, link_id, provider_account, hold_reason) = match dest {
            ProactiveDest::Verified {
                channel_id,
                peer_id,
                thread_id,
                link_id,
                provider_account,
            } => (channel_id, peer_id, thread_id, link_id, provider_account, None),
            ProactiveDest::Held {
                channel_id,
                peer_id,
                reason,
            } => (channel_id, peer_id, None, None, String::new(), Some(reason)),
            ProactiveDest::None => continue,
        };

        let notif_created_at = item["created_at"]
            .as_i64()
            .map(|t| normalize_epoch_ms(t, unit_hint));
        let due_at = item["due_at"]
            .as_i64()
            .map(|t| normalize_epoch_ms(t, unit_hint))
            .or_else(|| {
                item["scheduled_for"]
                    .as_i64()
                    .map(|t| normalize_epoch_ms(t, unit_hint))
            })
            .or(notif_created_at)
            .unwrap_or(now);

        let tx = conn.transaction()?;
        let already: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM schedule_deliveries WHERE tenant_id=?1 AND schedule_id=?2 AND due_at=?3)",
                params![tenant.id, nid, due_at],
                |r| r.get(0),
            )
            .unwrap_or(true);
        if already {
            tx.commit()?;
            to_mark_read.push(nid.to_string());
            continue;
        }
        let title = item["title"]
            .as_str()
            .or_else(|| item["job_name"].as_str())
            .unwrap_or("Scheduled check");
        let kind = item["kind"].as_str().unwrap_or("schedule_run");
        let category = if kind.eq_ignore_ascii_case("reminder") {
            MessageCategory::Reminder
        } else {
            MessageCategory::Digest
        };
        let overdue = now - due_at;
        let body = if category == MessageCategory::Reminder && overdue > STALE_REMINDER_MS {
            format!(
                "Missed reminder (was due {}): {}\n{}",
                format_local_time(due_at, &tenant.timezone),
                title,
                summary
            )
        } else {
            format!("{title}:\n{summary}")
        };
        let dedupe = format!("notif:{}:{}:{}:{}:part:0", tenant.id, nid, channel_id, peer_id);
        let out_req = OutboundRequest {
            tenant,
            channel_id: &channel_id,
            peer_id: &peer_id,
            thread_id: thread_id.as_deref(),
            category,
            dedupe_key: Some(&dedupe),
            body: &body,
            media: &[],
            source_due_at: Some(due_at),
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        };
        let meta = DeliveryMeta {
            result_ref: Some(nid),
            part_index: 0,
            notification_created_at: notif_created_at,
            destination_link_id: link_id.as_deref(),
            provider_account: &provider_account,
        };
        let enqueued = if let Some(reason) = hold_reason {
            outbound_gate::enqueue_held(&tx, &out_req, &meta, reason, now)?
        } else {
            outbound_gate::enqueue_gated_with_meta(&tx, &out_req, &meta, now)?
        };
        let (outbox_id, delivery_state) = match enqueued {
            Some(row) => (Some(row.id), row.delivery_state),
            None => (None, "deduped".into()),
        };
        tx.execute(
            "INSERT OR IGNORE INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![tenant.id, nid, due_at, now, outbox_id, delivery_state],
        )?;
        tx.commit()?;
        to_mark_read.push(nid.to_string());
    }
    Ok(to_mark_read)
}

async fn poll_kageha_schedules(db: &Db, cfg: &Config) {
    let tenants = match db.lock() {
        Ok(conn) => db::list_tenants(&conn).unwrap_or_default(),
        Err(_) => return,
    };
    for tenant in tenants {
        let client = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
        let unit_hint = client
            .capabilities()
            .await
            .ok()
            .and_then(|c| c.schedule_time_unit);
        let Ok(resp) = client.list_notifications().await else {
            continue;
        };
        let Some(items) = resp["notifications"]
            .as_array()
            .or_else(|| resp["items"].as_array())
            .or_else(|| resp.as_array())
        else {
            continue;
        };
        let to_mark_read = {
            let Ok(mut conn) = db.lock() else {
                continue;
            };
            ingest_kageha_notifications(
                &mut conn,
                cfg,
                &tenant,
                items,
                unit_hint.as_deref(),
                db::now_ms(),
            )
            .unwrap_or_default()
        };
        for nid in to_mark_read {
            let _ = client.mark_notification_read(&nid).await;
        }
    }
}

pub fn spawn_proactive_loop(db: Db, cfg: Arc<Config>) {
    tokio::spawn(async move {
        let mut tick = 0u64;
        loop {
            let now = db::now_ms();
            if let Ok(conn) = db.lock() {
                let _ = process_due_reminders(&conn, &cfg, now);
                let _ = process_due_events(&conn, &cfg, now);
                let _ = process_daily_digests(&conn, &cfg, now);
            }
            if tick.is_multiple_of(4) {
                poll_kageha_schedules(&db, &cfg).await;
            }
            tick = tick.wrapping_add(1);
            tokio::time::sleep(Duration::from_secs(15)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ics_with_tzid_and_skips_exdate() {
        let ics = "BEGIN:VCALENDAR\r\n\
BEGIN:VEVENT\r\n\
UID:evt-dentist-1\r\n\
SUMMARY:Dentist checkup\r\n\
DTSTART;TZID=America/Toronto:20260715T143000\r\n\
LOCATION:Queen St Dental\r\n\
END:VEVENT\r\n\
BEGIN:VEVENT\r\n\
UID:evt-excluded-2\r\n\
SUMMARY:Skipped meeting\r\n\
DTSTART;TZID=America/Toronto:20260715T160000\r\n\
EXDATE;TZID=America/Toronto:20260715T160000\r\n\
END:VEVENT\r\n\
END:VCALENDAR";

        let events = parse_ics_events(ics, "UTC");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].uid, "evt-dentist-1");
        assert_eq!(events[0].title, "Dentist checkup");
        assert_eq!(events[0].location.as_deref(), Some("Queen St Dental"));
        // 2026-07-15 14:30 EDT == 18:30 UTC
        let expected = "2026-07-15T18:30:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_millisecond();
        assert_eq!(events[0].start_at, expected);
    }

    #[test]
    fn overdue_reminder_emits_honest_missed_notice_instead_of_stale_reminder() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let cfg = Config::from_env();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let noon = "2026-07-01T14:00:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_millisecond();
        let due_3h_ago = noon - 3 * 60 * 60 * 1000;
        create_reminder(
            &conn,
            "default",
            "telegram",
            "42",
            None,
            "Take vitamins",
            due_3h_ago,
        )
        .unwrap();

        let count = process_due_reminders(&conn, &cfg, noon).unwrap();
        assert_eq!(count, 1);

        let (status, body): (String, String) = conn
            .query_row(
                "SELECT r.status, o.body FROM reminders r JOIN outbox o ON o.tenant_id=r.tenant_id",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(status, "missed");
        assert!(body.starts_with("Missed reminder"));
        assert!(body.contains("Take vitamins"));
    }

    #[test]
    fn daily_digest_fires_once_per_local_date_when_pending_work_exists() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let cfg = Config::from_env();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "America/Toronto", 22, 8)
            .unwrap();
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", [])
            .unwrap();
        db::create_thread(&conn, "default", "telegram", "42", "sess_1", "Topic").unwrap();
        // 2026-07-01T13:15:00Z is 09:15 EDT in Toronto
        let morning = "2026-07-01T13:15:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_millisecond();
        create_reminder(
            &conn,
            "default",
            "telegram",
            "42",
            None,
            "Prep board deck",
            morning + 3_600_000,
        )
        .unwrap();

        assert_eq!(process_daily_digests(&conn, &cfg, morning).unwrap(), 1);
        // Same day second tick deduplicates cleanly
        assert_eq!(
            process_daily_digests(&conn, &cfg, morning + 60_000).unwrap(),
            0
        );
    }
}
