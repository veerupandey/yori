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
use rusqlite::{params, Connection, OptionalExtension};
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
    let mut exdates: Vec<(String, Option<String>)> = Vec::new();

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
                    let excluded = exdates.iter().any(|(ex, ex_tz)| {
                        let tz_for_ex = ex_tz.as_deref().unwrap_or(&effective_tz);
                        parse_ics_timestamp(ex, tz_for_ex)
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
                location = (!val.trim().is_empty()).then(|| val.trim().to_string());
            }
            "STATUS" if val.trim().eq_ignore_ascii_case("CANCELLED") => cancelled = true,
            "DTSTART" => {
                dtstart_raw = val.trim().to_string();
                if let Some(z) = extract_tzid(key_segments) {
                    tzid = Some(z);
                }
            }
            "EXDATE" => {
                let ex_tz = extract_tzid(key_segments);
                for item in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    exdates.push((item.to_string(), ex_tz.clone()));
                }
            }
            _ => {}
        }
    }
    out
}

fn extract_tzid<'a>(mut params: impl Iterator<Item = &'a str>) -> Option<String> {
    params.find_map(|param| {
        let (k, v) = param.trim().split_once('=')?;
        if !k.trim().eq_ignore_ascii_case("TZID") {
            return None;
        }
        let val = v.trim();
        let unquoted = val.strip_prefix('"').and_then(|s| s.strip_suffix('"')).unwrap_or(val).trim();
        (!unquoted.is_empty()).then(|| unquoted.to_string())
    })
}

fn parse_ics_timestamp(raw: &str, tz_name: &str) -> Option<i64> {
    let s = raw.trim();
    if !s.is_ascii() {
        return None;
    }
    let tz_for_name = || TimeZone::get(tz_name).unwrap_or(TimeZone::UTC);
    let (dt, tz) = if s.len() == 16 && s.ends_with('Z') && s.as_bytes()[8] == b'T' {
        (parse_compact_dt(&s[..15])?, TimeZone::UTC)
    } else if s.len() == 15 && s.as_bytes()[8] == b'T' {
        (parse_compact_dt(s)?, tz_for_name())
    } else if s.len() == 8 && s.bytes().all(|b| b.is_ascii_digit()) {
        let dt = DateTime::new(s[0..4].parse().ok()?, s[4..6].parse().ok()?, s[6..8].parse().ok()?, 0, 0, 0, 0).ok()?;
        (dt, tz_for_name())
    } else {
        return s.parse::<Timestamp>().ok().map(|ts| ts.as_millisecond());
    };
    // `compatible` handles spring-forward gaps & fall-back DST ambiguity cleanly
    tz.to_ambiguous_timestamp(dt).compatible().ok().map(|ts| ts.as_millisecond())
}

fn parse_compact_dt(s: &str) -> Option<DateTime> {
    if !s.is_ascii() || s.len() < 15 {
        return None;
    }
    DateTime::new(
        s[0..4].parse().ok()?, s[4..6].parse().ok()?, s[6..8].parse().ok()?,
        s[9..11].parse().ok()?, s[11..13].parse().ok()?, s[13..15].parse().ok()?, 0,
    ).ok()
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
            channel_id=excluded.channel_id, peer_id=excluded.peer_id, title=excluded.title,
            start_at=excluded.start_at, timezone=excluded.timezone, location=excluded.location, status=excluded.status,
            reminded_at=CASE WHEN event_follows.start_at != excluded.start_at THEN NULL ELSE event_follows.reminded_at END,
            updated_at=excluded.updated_at",
        params![id, tenant_id, channel_id, peer_id, ev.uid, ev.title, ev.start_at, ev.timezone, ev.location, status, now],
    )?;
    Ok(id)
}

fn desk_or_verified_dest(
    conn: &Connection,
    tenant: &Tenant,
    channel_id: &str,
    peer_id: &str,
    thread_id: Option<&str>,
    now_millis: i64,
) -> rusqlite::Result<ProactiveDest> {
    if channel_id == "desk" {
        Ok(local_verified_dest(channel_id, peer_id, thread_id))
    } else {
        resolve_proactive_destination(conn, tenant, None, now_millis)
    }
}

pub fn process_due_reminders(conn: &Connection, cfg: &Config, now_millis: i64) -> rusqlite::Result<usize> {
    let mut stmt = conn.prepare(
        "SELECT id, tenant_id, channel_id, peer_id, thread_id, title, due_at, status, created_at
         FROM reminders WHERE status='pending' AND due_at <= ?1 ORDER BY due_at ASC LIMIT 50",
    )?;
    let due: Vec<ReminderRow> = stmt
        .query_map([now_millis], |r| {
            Ok(ReminderRow {
                id: r.get(0)?, tenant_id: r.get(1)?, channel_id: r.get(2)?, peer_id: r.get(3)?,
                thread_id: r.get(4)?, title: r.get(5)?, due_at: r.get(6)?, status: r.get(7)?, created_at: r.get(8)?,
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
            conn.execute("UPDATE reminders SET status='missed' WHERE id=?1", [&rem.id])?;
            continue;
        }
        let (next_status, body, dedupe) = if overdue > STALE_REMINDER_MS {
            (
                "missed",
                format!("Missed reminder (was due {}): {}", format_local_time(rem.due_at, &tenant.timezone), rem.title),
                format!("rem:{}:missed", rem.id),
            )
        } else {
            ("sent", format!("Reminder: {}", rem.title), format!("rem:{}:due", rem.id))
        };

        let dest = desk_or_verified_dest(conn, &tenant, &rem.channel_id, &rem.peer_id, rem.thread_id.as_deref(), now_millis)?;
        enqueue_for_dest(conn, cfg, &tenant, &dest, now_millis, ProactiveItem {
            thread_id_override: rem.thread_id.as_deref(),
            category: MessageCategory::Reminder,
            dedupe_key: &dedupe,
            body: &body,
            source_due_at: rem.due_at,
            result_ref: &rem.id,
            notification_created_at: None,
        })?;
        conn.execute("UPDATE reminders SET status=?1 WHERE id=?2", params![next_status, rem.id])?;
        processed += 1;
    }
    Ok(processed)
}

pub fn process_due_events(conn: &Connection, cfg: &Config, now_millis: i64) -> rusqlite::Result<usize> {
    let mut stmt = conn.prepare(
        "SELECT id, tenant_id, channel_id, peer_id, source_uid, title, start_at, timezone, location, status, reminded_at, updated_at
         FROM event_follows WHERE status='active' AND reminded_at IS NULL AND start_at <= ?1 ORDER BY start_at ASC LIMIT 50",
    )?;
    let events: Vec<EventFollowRow> = stmt
        .query_map([now_millis + EVENT_HEADS_UP_MS], |r| {
            Ok(EventFollowRow {
                id: r.get(0)?, tenant_id: r.get(1)?, channel_id: r.get(2)?, peer_id: r.get(3)?,
                source_uid: r.get(4)?, title: r.get(5)?, start_at: r.get(6)?, timezone: r.get(7)?,
                location: r.get(8)?, status: r.get(9)?, reminded_at: r.get(10)?, updated_at: r.get(11)?,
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
            conn.execute("UPDATE event_follows SET reminded_at=?1, status='missed' WHERE id=?2", params![now_millis, ev.id])?;
            continue;
        }
        let loc = ev.location.as_deref().filter(|s| !s.is_empty()).map(|l| format!(" @ {l}")).unwrap_or_default();
        let when = format_local_time(ev.start_at, &ev.timezone);
        let (body, dedupe) = if overdue > 0 {
            (format!("Missed event alert: {}{} (started {})", ev.title, loc, when), format!("event:{}:missed:{}", ev.id, ev.start_at))
        } else {
            (format!("Coming up: {}{} at {}", ev.title, loc, when), format!("event:{}:heads_up:{}", ev.id, ev.start_at))
        };

        let dest = desk_or_verified_dest(conn, &tenant, &ev.channel_id, &ev.peer_id, None, now_millis)?;
        enqueue_for_dest(conn, cfg, &tenant, &dest, now_millis, ProactiveItem {
            thread_id_override: None,
            category: MessageCategory::Event,
            dedupe_key: &dedupe,
            body: &body,
            source_due_at: ev.start_at,
            result_ref: &ev.id,
            notification_created_at: None,
        })?;
        conn.execute("UPDATE event_follows SET reminded_at=?1 WHERE id=?2", params![now_millis, ev.id])?;
        processed += 1;
    }
    Ok(processed)
}

pub fn process_daily_digests(conn: &Connection, cfg: &Config, now_millis: i64) -> rusqlite::Result<usize> {
    let mut sent = 0;
    for tenant in db::list_tenants(conn)? {
        let Some(target_hour) = tenant.digest_hour else {
            continue;
        };
        let ts = Timestamp::from_millisecond(now_millis).unwrap_or_else(|_| Timestamp::now());
        let zoned = TimeZone::get(&tenant.timezone).unwrap_or(TimeZone::UTC).to_datetime(ts);
        if zoned.hour() as u8 != target_hour {
            continue;
        }
        let date_key = format!("{:04}-{:02}-{:02}", zoned.year(), zoned.month(), zoned.day());
        let dedupe = format!("digest:{}:{date_key}", tenant.id);

        let (pending_reminders, waiting_topics): (i64, i64) = conn.query_row(
            "SELECT (SELECT COUNT(*) FROM reminders WHERE tenant_id=?1 AND status='pending'),
                    (SELECT COUNT(*) FROM threads WHERE tenant_id=?1 AND state='waiting')",
            [&tenant.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if pending_reminders == 0 && waiting_topics == 0 {
            continue;
        }
        let dest = resolve_proactive_destination(conn, &tenant, None, now_millis)?;
        let body = format!(
            "Morning brief ({date_key}): {pending_reminders} pending reminder(s), {waiting_topics} topic(s) waiting on you."
        );
        let enqueued = enqueue_for_dest(conn, cfg, &tenant, &dest, now_millis, ProactiveItem {
            thread_id_override: None,
            category: MessageCategory::Digest,
            dedupe_key: &dedupe,
            body: &body,
            source_due_at: now_millis,
            result_ref: &dedupe,
            notification_created_at: None,
        })?;
        if matches!(dest, ProactiveDest::Verified { .. })
            && enqueued.as_ref().is_some_and(|row| row.delivery_state == "queued" && row.suppression_reason.is_none())
        {
            sent += 1;
        }
    }
    Ok(sent)
}

#[derive(Debug, Clone)]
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
}

impl ProactiveDest {
    fn channel_peer(&self) -> (&str, &str) {
        match self {
            Self::Verified { channel_id, peer_id, .. } | Self::Held { channel_id, peer_id, .. } => {
                (channel_id.as_str(), peer_id.as_str())
            }
        }
    }
}

fn local_verified_dest(channel_id: &str, peer_id: &str, thread_id: Option<&str>) -> ProactiveDest {
    ProactiveDest::Verified {
        channel_id: channel_id.to_string(),
        peer_id: peer_id.to_string(),
        thread_id: thread_id.map(str::to_string),
        link_id: None,
        provider_account: String::new(),
    }
}

pub(crate) struct ProactiveItem<'a> {
    pub thread_id_override: Option<&'a str>,
    pub category: MessageCategory,
    pub dedupe_key: &'a str,
    pub body: &'a str,
    pub source_due_at: i64,
    pub result_ref: &'a str,
    pub notification_created_at: Option<i64>,
}

pub(crate) fn enqueue_for_dest(
    conn: &Connection,
    cfg: &Config,
    tenant: &Tenant,
    dest: &ProactiveDest,
    now_millis: i64,
    item: ProactiveItem<'_>,
) -> rusqlite::Result<Option<db::OutboxRow>> {
    let (channel_id, peer_id) = dest.channel_peer();
    let (thread_id, link_id, provider_account, hold_reason) = match dest {
        ProactiveDest::Verified { thread_id, link_id, provider_account, .. } => (
            item.thread_id_override.or(thread_id.as_deref()),
            link_id.as_deref(),
            provider_account.as_str(),
            None,
        ),
        ProactiveDest::Held { reason, .. } => (item.thread_id_override, None, "", Some(*reason)),
    };
    let req = OutboundRequest {
        tenant,
        channel_id,
        peer_id,
        thread_id,
        category: item.category,
        dedupe_key: Some(item.dedupe_key),
        body: item.body,
        media: &[],
        source_due_at: Some(item.source_due_at),
        proactive_cap_per_hour: cfg.proactive_cap_per_hour,
    };
    let meta = DeliveryMeta {
        result_ref: Some(item.result_ref),
        part_index: 0,
        notification_created_at: item.notification_created_at,
        destination_link_id: link_id,
        provider_account,
    };
    if let Some(reason) = hold_reason {
        outbound_gate::enqueue_held(conn, &req, &meta, reason, now_millis)
    } else {
        outbound_gate::enqueue_gated_with_meta(conn, &req, &meta, now_millis)
    }
}

fn verified_dest_from_link(link: db::VerifiedChannelLink) -> ProactiveDest {
    ProactiveDest::Verified {
        channel_id: link.channel_id,
        peer_id: link.peer_id,
        thread_id: None,
        link_id: Some(link.id),
        provider_account: link.provider_account,
    }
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
        return Ok(match db::get_verified_link_by_id(conn, &tenant.id, &pref_id)? {
            Some(link) if link.status == "active" && link.expires_at.is_none_or(|exp| exp > now) => {
                verified_dest_from_link(link)
            }
            Some(link) => ProactiveDest::Held {
                channel_id: link.channel_id,
                peer_id: link.peer_id,
                reason: "preferred_link_revoked_or_expired",
            },
            None => ProactiveDest::Held {
                channel_id: "desk".into(),
                peer_id: "owner".into(),
                reason: "preferred_link_missing",
            },
        });
    }

    // If any verified link exists for this tenant, use an active verified link or hold if all revoked.
    let links = db::list_verified_links(conn, &tenant.id)?;
    if !links.is_empty() {
        if let Some(active) = links
            .iter()
            .find(|l| l.status == "active" && l.expires_at.is_none_or(|exp| exp > now))
            .cloned()
        {
            return Ok(verified_dest_from_link(active));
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
            return Ok(local_verified_dest(&ch, &peer, tid.as_deref()));
        }
    }
    Ok(local_verified_dest("desk", "owner", None))
}

/// Converts a documented epoch timestamp (seconds or milliseconds) to epoch milliseconds once.
/// Kageha schedule/notification timestamps are epoch seconds; values below 1e11 are treated as seconds.
pub fn normalize_epoch_ms(raw: i64, unit_hint: Option<&str>) -> i64 {
    if raw <= 0 || unit_hint == Some("milliseconds") || raw >= 100_000_000_000 {
        raw
    } else {
        raw.saturating_mul(1000)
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
         WHERE tenant_id=?1 AND kageha_session_id=?2 ORDER BY updated_at DESC LIMIT 1",
    )?;
    let mut rows = stmt.query(params![tenant_id, sid])?;
    rows.next()?.map(|r| Ok((r.get(0)?, r.get(1)?, Some(r.get(2)?)))).transpose()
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
        let summary = item["summary"].as_str()
            .or_else(|| item["body"].as_str())
            .or_else(|| item["message"].as_str())
            .unwrap_or("")
            .trim();
        if nid.is_empty() || summary.is_empty() {
            continue;
        }
        let dest = resolve_proactive_destination(conn, tenant, item["origin_session_id"].as_str(), now)?;
        let (channel_id, peer_id) = dest.channel_peer();

        let norm = |k: &str| item[k].as_i64().map(|t| normalize_epoch_ms(t, unit_hint));
        let notif_created_at = norm("created_at");
        let due_at = norm("due_at").or_else(|| norm("scheduled_for")).or(notif_created_at).unwrap_or(now);

        let tx = conn.transaction()?;
        let existing_state: Option<String> = tx
            .query_row(
                "SELECT delivery_state FROM schedule_deliveries WHERE tenant_id=?1 AND schedule_id=?2 AND due_at=?3",
                params![tenant.id, nid, due_at],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(prev_state) = existing_state.as_deref() {
            if prev_state != "held" {
                tx.commit()?;
                if !matches!(dest, ProactiveDest::Held { .. }) {
                    to_mark_read.push(nid.to_string());
                }
                continue;
            }
            // Previously held because no verified destination was active: if still held, keep
            // waiting unread on Kageha; once a verified destination exists, fall through to release!
            if matches!(dest, ProactiveDest::Held { .. }) {
                tx.commit()?;
                continue;
            }
        }
        let title = item["title"].as_str().or_else(|| item["job_name"].as_str()).unwrap_or("Scheduled check");
        let kind = item["kind"].as_str().unwrap_or("schedule_run");
        let category = if kind.eq_ignore_ascii_case("reminder") {
            MessageCategory::Reminder
        } else if kind.eq_ignore_ascii_case("allowance_depleted") {
            MessageCategory::Event
        } else {
            MessageCategory::Digest
        };
        let body = if category == MessageCategory::Reminder && now - due_at > STALE_REMINDER_MS {
            format!("Missed reminder (was due {}): {title}\n{summary}", format_local_time(due_at, &tenant.timezone))
        } else {
            format!("{title}:\n{summary}")
        };
        let dedupe = if existing_state.is_some() {
            format!("notif:{}:{nid}:{due_at}:{channel_id}:{peer_id}:released:part:0", tenant.id)
        } else {
            format!("notif:{}:{nid}:{due_at}:{channel_id}:{peer_id}:part:0", tenant.id)
        };
        let enqueued = enqueue_for_dest(&tx, cfg, tenant, &dest, now, ProactiveItem {
            thread_id_override: None,
            category,
            dedupe_key: &dedupe,
            body: &body,
            source_due_at: due_at,
            result_ref: nid,
            notification_created_at: notif_created_at,
        })?;
        let (outbox_id, delivery_state) = match enqueued {
            Some(row) => (Some(row.id), row.delivery_state),
            None => (None, "deduped".into()),
        };
        if existing_state.is_some() {
            tx.execute(
                "UPDATE schedule_deliveries SET outbox_id=?1, delivery_state=?2, delivered_at=?3
                 WHERE tenant_id=?4 AND schedule_id=?5 AND due_at=?6",
                params![outbox_id, delivery_state, now, tenant.id, nid, due_at],
            )?;
        } else {
            tx.execute(
                "INSERT OR IGNORE INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![tenant.id, nid, due_at, now, outbox_id, delivery_state],
            )?;
        }
        tx.commit()?;
        if !matches!(dest, ProactiveDest::Held { .. }) && delivery_state != "held" {
            to_mark_read.push(nid.to_string());
        }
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

    #[test]
    fn parses_ics_edge_cases_safely_without_panics() {
        // Non-ASCII 15/16-byte DTSTART with 'T' at byte 8 must not panic
        let non_ascii_ics = "BEGIN:VCALENDAR\r\n\
BEGIN:VEVENT\r\n\
UID:utf8-15\r\n\
DTSTART:20260715T1430é\r\n\
END:VEVENT\r\n\
BEGIN:VEVENT\r\n\
UID:utf8-16\r\n\
DTSTART:20260715T1430éZ\r\n\
END:VEVENT\r\n\
END:VCALENDAR";
        assert!(parse_ics_events(non_ascii_ics, "UTC").is_empty());

        // Quoted TZID, VALUE=DATE, folded lines (\r\n  and \n\t), STATUS:CANCELLED, EXDATE with different TZID
        let ics = "BEGIN:VCALENDAR\r\n\
BEGIN:VEVENT\r\n\
UID:quoted-tz\r\n\
SUMMARY:Quoted \r\n TZ Event\r\n\
LOCATION:Room\n\t101\r\n\
DTSTART;TZID=\"America/Toronto\":20260715T143000\r\n\
END:VEVENT\r\n\
BEGIN:VEVENT\r\n\
UID:all-day\r\n\
SUMMARY:Canada Day\r\n\
DTSTART;VALUE=DATE:20260701\r\n\
END:VEVENT\r\n\
BEGIN:VEVENT\r\n\
UID:cancelled-evt\r\n\
SUMMARY:Cancelled Sync\r\n\
DTSTART:20260715T120000Z\r\n\
STATUS:CANCELLED\r\n\
END:VEVENT\r\n\
BEGIN:VEVENT\r\n\
UID:exdate-diff-tz\r\n\
SUMMARY:Excluded by UTC EXDATE\r\n\
DTSTART;TZID=\"America/Toronto\":20260715T143000\r\n\
EXDATE;TZID=UTC:20260715T183000\r\n\
END:VEVENT\r\n\
END:VCALENDAR";

        let events = parse_ics_events(ics, "America/Toronto");
        assert_eq!(events.len(), 3);

        let q = events.iter().find(|e| e.uid == "quoted-tz").unwrap();
        assert_eq!(q.title, "Quoted TZ Event");
        assert_eq!(q.location.as_deref(), Some("Room101"));
        assert_eq!(q.timezone, "America/Toronto");
        assert!(!q.cancelled);
        assert_eq!(
            q.start_at,
            "2026-07-15T18:30:00Z"
                .parse::<Timestamp>()
                .unwrap()
                .as_millisecond()
        );

        let all_day = events.iter().find(|e| e.uid == "all-day").unwrap();
        assert_eq!(
            all_day.start_at,
            "2026-07-01T04:00:00Z"
                .parse::<Timestamp>()
                .unwrap()
                .as_millisecond()
        );

        let cancelled = events.iter().find(|e| e.uid == "cancelled-evt").unwrap();
        assert!(cancelled.cancelled);
    }

    #[test]
    fn upsert_event_follow_resets_reminded_at_on_reschedule_only() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let mut ev = ParsedIcsEvent {
            uid: "uid-resched-1".into(),
            title: "Standup".into(),
            start_at: 1_780_000_000_000,
            timezone: "UTC".into(),
            location: None,
            cancelled: false,
        };
        upsert_event_follow(&conn, "default", "desk", "owner", &ev).unwrap();
        conn.execute(
            "UPDATE event_follows SET reminded_at=999 WHERE source_uid='uid-resched-1'",
            [],
        )
        .unwrap();

        // Same start_at keeps reminded_at
        upsert_event_follow(&conn, "default", "desk", "owner", &ev).unwrap();
        let kept: Option<i64> = conn
            .query_row(
                "SELECT reminded_at FROM event_follows WHERE source_uid='uid-resched-1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(kept, Some(999));

        // Rescheduled start_at resets reminded_at and updates channel_id/peer_id
        ev.start_at += 3_600_000;
        upsert_event_follow(&conn, "default", "telegram", "peer_7", &ev).unwrap();
        let (reset, ch, peer): (Option<i64>, String, String) = conn
            .query_row(
                "SELECT reminded_at, channel_id, peer_id FROM event_follows WHERE source_uid='uid-resched-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(reset, None);
        assert_eq!(ch, "telegram");
        assert_eq!(peer, "peer_7");
    }

    #[test]
    fn ingest_kageha_notifications_delivers_recurring_runs_and_skips_mark_read_when_held() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let tenant =
            db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let base_sec = 1_780_000_000i64;
        let run1 = serde_json::json!({
            "id": "sched_daily_1",
            "kind": "schedule_run",
            "title": "Morning check",
            "body": "Run 1",
            "created_at": base_sec,
            "due_at": base_sec
        });
        let run2 = serde_json::json!({
            "id": "sched_daily_1",
            "kind": "schedule_run",
            "title": "Morning check",
            "body": "Run 2",
            "created_at": base_sec + 86_400,
            "due_at": base_sec + 86_400
        });
        let ack1 = ingest_kageha_notifications(
            &mut conn,
            &cfg,
            &tenant,
            &[run1],
            Some("seconds"),
            base_sec * 1000,
        )
        .unwrap();
        let ack2 = ingest_kageha_notifications(
            &mut conn,
            &cfg,
            &tenant,
            &[run2],
            Some("seconds"),
            (base_sec + 86_400) * 1000,
        )
        .unwrap();
        assert_eq!(ack1, vec!["sched_daily_1"]);
        assert_eq!(ack2, vec!["sched_daily_1"]);
        let outbox_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM outbox WHERE result_ref='sched_daily_1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(outbox_count, 2);

        // Held destination (revoked preferred link) must NOT mark notification read
        conn.execute(
            "INSERT INTO verified_channel_links(
                id, tenant_id, channel_id, provider_account, peer_id, display_label,
                status, verified_at, revoked_at, updated_at
             ) VALUES ('revoked_link_1', ?1, 'telegram', 'bot', '999', 'TG', 'revoked', ?2, ?2, ?2)",
            params![tenant.id, base_sec * 1000],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO owner_preferences(tenant_id, preferred_link_id, updated_at)
             VALUES (?1, 'revoked_link_1', ?2)
             ON CONFLICT(tenant_id) DO UPDATE SET preferred_link_id='revoked_link_1'",
            params![tenant.id, base_sec * 1000],
        )
        .unwrap();
        let held_item = serde_json::json!({
            "id": "sched_held_1",
            "kind": "schedule_run",
            "title": "Hold check",
            "body": "Should stay unread",
            "created_at": base_sec,
            "due_at": base_sec
        });
        let ack_held = ingest_kageha_notifications(
            &mut conn,
            &cfg,
            &tenant,
            &[held_item],
            Some("seconds"),
            base_sec * 1000,
        )
        .unwrap();
        assert!(ack_held.is_empty());

        // Once the owner re-verifies a channel, re-polling the held notification MUST release it
        // to the newly verified destination instead of marking it read while silently held!
        let new_link_id = "lnk_recovered_1";
        conn.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at)
             VALUES (?1, 'default', 'telegram', 'bot', '999', 'Recovered TG', 'active', ?2, ?2)",
            params![new_link_id, base_sec * 1000],
        )
        .unwrap();
        conn.execute(
            "UPDATE owner_preferences SET preferred_link_id=?1, updated_at=?2 WHERE tenant_id='default'",
            params![new_link_id, base_sec * 1000],
        )
        .unwrap();
        let held_retry = serde_json::json!({
            "id": "sched_held_1",
            "kind": "schedule_run",
            "title": "Hold check",
            "body": "Should stay unread",
            "created_at": base_sec,
            "due_at": base_sec
        });
        let ack_released = ingest_kageha_notifications(
            &mut conn,
            &cfg,
            &tenant,
            &[held_retry],
            Some("seconds"),
            base_sec * 1000 + 60_000,
        )
        .unwrap();
        assert_eq!(ack_released, vec!["sched_held_1".to_string()]);
        let (sd_state, ob_state): (String, String) = conn
            .query_row(
                "SELECT sd.delivery_state, o.delivery_state
                 FROM schedule_deliveries sd JOIN outbox o ON o.id = sd.outbox_id
                 WHERE sd.schedule_id='sched_held_1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(sd_state, "queued");
        assert_eq!(ob_state, "queued");
    }

    #[test]
    fn normalize_epoch_ms_boundary_and_daily_digest_deferred_not_counted_sent() {
        assert_eq!(normalize_epoch_ms(0, None), 0);
        assert_eq!(normalize_epoch_ms(-5, None), -5);
        assert_eq!(normalize_epoch_ms(99_999_999_999, None), 99_999_999_999_000);
        assert_eq!(normalize_epoch_ms(100_000_000_000, None), 100_000_000_000);
        assert_eq!(normalize_epoch_ms(12345, Some("milliseconds")), 12345);

        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let cfg = Config::from_env();
        // Quiet hours 0..23 covers hour 9!
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 0, 23).unwrap();
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", [])
            .unwrap();
        let morning = "2026-07-01T09:15:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_millisecond();
        create_reminder(
            &conn,
            "default",
            "telegram",
            "42",
            None,
            "Deferred task",
            morning + 3_600_000,
        )
        .unwrap();
        assert_eq!(process_daily_digests(&conn, &cfg, morning).unwrap(), 0);
    }
}
