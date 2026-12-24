use crate::config::Config;
use crate::db::{self, Db, Tenant};
use crate::kageha::KagehaClient;
use crate::outbound_gate::{
    self, DeliveryMeta, MessageCategory, OutboundRequest, STALE_REMINDER_MS,
};
use crate::router::format_local_time;
use jiff::tz::TimeZone;
use jiff::Timestamp;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

pub fn process_daily_digests(conn: &Connection, cfg: &Config, now_millis: i64) -> rusqlite::Result<usize> {
    let ts = Timestamp::from_millisecond(now_millis).unwrap_or_else(|_| Timestamp::now());
    let mut queued = 0;
    for tenant in db::list_tenants(conn)? {
        let Some(hour) = tenant.digest_hour else { continue };
        let local = TimeZone::get(&tenant.timezone).unwrap_or(TimeZone::UTC).to_datetime(ts);
        // 10-minute grace window so Kageha's Morning Brief routine (or SILENT_OK) lands first.
        if local.hour() as u8 != hour || local.minute() < 10 { continue; }
        let today_local = format!("{:04}-{:02}-{:02}", local.year(), local.month(), local.day());
        if let Some(latest) = db::get_morning_brief_snapshot(conn, &tenant.id)? {
            if latest["date_local"].as_str() == Some(today_local.as_str()) {
                continue;
            }
        }

        // Legacy digest_hour stays local. SQLite's single MAX selects one recent preview per count.
        let preview = |sql: &str| conn.query_row(sql, [&tenant.id], |r| {
            let label = r.get::<_, Option<String>>(1)?;
            Ok((r.get::<_, i64>(0)?, label.as_deref().map(crate::router::summarize_title)))
        });
        let (topics, title) = preview(
            "SELECT count(*), title, max(last_owner_at) FROM threads WHERE tenant_id=?1 AND state IN ('working','waiting')")?;
        let (pending, detail) = preview(
            "SELECT count(*), detail, max(updated_at) FROM pending_decisions WHERE tenant_id=?1 AND status='pending'")?;
        if topics + pending == 0 { continue; }

        let dedupe = format!("digest:{}:{:04}-{:02}-{:02}", tenant.id, local.year(), local.month(), local.day());
        let base = db::effective_public_url(&tenant, &cfg.public_url);
        let highlights = [detail, title].into_iter().flatten().collect::<Vec<_>>().join(" · ");
        let body = format!("{topics} active/waiting topic(s), {pending} pending decision(s)\n{highlights}\n{base}/desk/");
        let dest = resolve_proactive_destination(conn, &tenant, None, now_millis)?;
        let row = enqueue_for_dest(conn, cfg, &tenant, &dest, now_millis, ProactiveItem {
            thread_id_override: None,
            category: MessageCategory::Digest,
            dedupe_key: &dedupe,
            body: &body,
            media: &[],
            source_due_at: now_millis,
            meta: DeliveryMeta { result_ref: Some(&dedupe), ..Default::default() },
        })?;
        if row.is_some_and(|r| r.delivery_state == "queued" && r.suppression_reason.is_none()) {
            queued += 1;
        }
    }
    Ok(queued)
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
    pub media: &'a [serde_json::Value],
    pub source_due_at: i64,
    pub meta: DeliveryMeta<'a>,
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
    let normalized;
    let body = if matches!(channel_id, "desk" | "email") {
        item.body
    } else {
        normalized = crate::renderer::normalize_phone_text(item.body);
        &normalized
    };
    let req = OutboundRequest {
        tenant,
        channel_id,
        peer_id,
        thread_id,
        category: item.category,
        dedupe_key: Some(item.dedupe_key),
        body,
        media: item.media,
        source_due_at: Some(item.source_due_at),
        proactive_cap_per_hour: cfg.proactive_cap_per_hour,
    };
    let meta = DeliveryMeta { hold_reason, destination_link_id: link_id, provider_account, ..item.meta };
    outbound_gate::enqueue_gated_with_meta(conn, &req, &meta, now_millis)
}

fn verified_dest_from_link(link: db::VerifiedChannelLink, thread_id: Option<String>) -> ProactiveDest {
    ProactiveDest::Verified {
        channel_id: link.channel_id,
        peer_id: link.peer_id,
        thread_id,
        link_id: Some(link.id),
        provider_account: link.provider_account,
    }
}

/// Resolves the proactive destination for an owner without EVER picking recipients by recent activity.
/// Uses `owner_preferences.preferred_link_id` -> active verified link -> held (if links exist but revoked/expired)
/// -> local Owner Desk fallback when no external verified links exist, preserving originating thread correlation.
pub fn resolve_proactive_destination(
    conn: &Connection,
    tenant: &Tenant,
    origin_session_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<ProactiveDest> {
    let origin = origin_peer_for_session(conn, &tenant.id, origin_session_id)?;
    let origin_tid = origin.as_ref().and_then(|(_, _, tid)| tid.clone());
    if let Some(pref_id) = db::get_preferred_link_id(conn, &tenant.id)? {
        return Ok(match db::get_verified_link_by_id(conn, &tenant.id, &pref_id)? {
            Some(link) if link.status == "active" && link.expires_at.is_none_or(|exp| exp > now) => {
                verified_dest_from_link(link, origin_tid)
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
            return Ok(verified_dest_from_link(active, origin_tid));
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
    if let Some((ch, peer, tid)) = origin {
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
    conn: &mut Connection, cfg: &Config, tenant: &Tenant, items: &[Value], unit_hint: Option<&str>, now: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut read = Vec::new();
    for item in items {
        if ingest(conn, cfg, tenant, item, &[], unit_hint, now)? {
            read.push(item["id"].as_str().unwrap_or_default().to_owned());
        }
    }
    Ok(read)
}

fn already_read(item: &Value) -> bool {
    item["read"] == true || item["read_at"].is_i64()
}

pub fn is_morning_brief(item: &Value) -> bool {
    let kind = item["kind"].as_str().unwrap_or_default().trim().to_ascii_lowercase();
    if kind == "morning_brief" {
        return true;
    }
    let matches_brief = |raw: &str| {
        let low = raw.trim().to_ascii_lowercase();
        low.contains("morning brief")
            || low.contains("morning_brief")
            || low.contains("morning-brief")
            || low.contains("owner-briefing")
            || low.contains("owner_briefing")
            || low.contains("daily brief")
    };
    ["title", "job_name", "schedule_id", "skill", "id"]
        .into_iter()
        .filter_map(|k| item[k].as_str())
        .any(matches_brief)
}

fn is_silent_notification(item: &Value, summary: &str) -> bool {
    if item["status"].as_str().is_some_and(|s| s.eq_ignore_ascii_case("silent"))
        || item["silent"] == true
    {
        return true;
    }
    let trimmed = summary.trim();
    trimmed.eq_ignore_ascii_case("SILENT_OK")
        || trimmed.eq_ignore_ascii_case("NO_UPDATE_NEEDED")
        || trimmed.eq_ignore_ascii_case("[SILENT]")
}

fn extract_iso_date(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    let b = trimmed.as_bytes();
    if b.len() >= 10
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
    {
        Some(&trimmed[..10])
    } else {
        None
    }
}

pub fn ingest_kageha_silent_runs(
    conn: &Connection,
    tenant: &Tenant,
    silent_runs: &[Value],
    unit_hint: Option<&str>,
    now: i64,
) -> rusqlite::Result<usize> {
    let mut recorded = 0;
    for item in silent_runs {
        if item["silent"].as_bool() == Some(false) || !is_morning_brief(item) {
            continue;
        }
        let norm = |k: &str| item[k].as_i64().map(|t| normalize_epoch_ms(t, unit_hint));
        let created = norm("created_at");
        let due = norm("due_at").or_else(|| norm("scheduled_for"));
        let due_at = due.or(created).unwrap_or(now);
        let date_local = if due.is_some() {
            local_date_string(due_at, &tenant.timezone)
        } else {
            item["due_local"]
                .as_str()
                .and_then(extract_iso_date)
                .map(str::to_string)
                .unwrap_or_else(|| local_date_string(due_at, &tenant.timezone))
        };
        let id = item["id"]
            .as_str()
            .or_else(|| item["schedule_id"].as_str())
            .unwrap_or_default();
        let title = item["title"]
            .as_str()
            .or_else(|| item["job_name"].as_str())
            .unwrap_or("Morning Brief");
        let snapshot = serde_json::json!({
            "id": id,
            "date_local": date_local,
            "title": title,
            "body": "",
            "created_at": created.unwrap_or(due_at),
            "due_at": due_at,
            "silent_ok": true,
            "delivery_state": "silent",
        });
        if db::upsert_morning_brief_snapshot(conn, &tenant.id, &snapshot, now)? {
            recorded += 1;
        }
    }
    Ok(recorded)
}

fn local_date_string(ts_ms: i64, timezone: &str) -> String {
    let ts = Timestamp::from_millisecond(ts_ms).unwrap_or_else(|_| Timestamp::now());
    let local = TimeZone::get(timezone).unwrap_or(TimeZone::UTC).to_datetime(ts);
    format!("{:04}-{:02}-{:02}", local.year(), local.month(), local.day())
}

fn ingest(
    conn: &mut Connection, cfg: &Config, tenant: &Tenant, item: &Value, media: &[Value], unit: Option<&str>, now: i64,
) -> rusqlite::Result<bool> {
    let nid = item["id"].as_str().unwrap_or_default();
    let kind = item["kind"].as_str().unwrap_or_default();
    let milestone = kind == "owner_notify";
    let summary = if milestone { item["body"].as_str() } else {
        item["summary"].as_str().or_else(|| item["body"].as_str()).or_else(|| item["message"].as_str())
    }.unwrap_or_default().trim();
    if nid.trim().is_empty() || already_read(item) {
        return Ok(false);
    }
    let norm = |k: &str| item[k].as_i64().map(|t| normalize_epoch_ms(t, unit));
    let created = norm("created_at");
    let due = norm("due_at").or_else(|| norm("scheduled_for"));
    let due_at = due.or(created).unwrap_or(now);
    let morning_brief = !milestone && is_morning_brief(item);
    let title = item["title"].as_str().or_else(|| item["job_name"].as_str()).unwrap_or(
        if morning_brief { "Morning Brief" } else { "Scheduled check" }
    );
    if is_silent_notification(item, summary) {
        if morning_brief {
            let snapshot = serde_json::json!({
                "id": nid,
                "date_local": local_date_string(due_at, &tenant.timezone),
                "title": title,
                "body": "",
                "created_at": created.unwrap_or(due_at),
                "due_at": due_at,
                "silent_ok": true,
                "delivery_state": "silent",
            });
            db::upsert_morning_brief_snapshot(conn, &tenant.id, &snapshot, now)?;
        }
        return Ok(true);
    }
    if summary.is_empty() {
        return Ok(false);
    }
    let dest = resolve_proactive_destination(conn, tenant, item["origin_session_id"].as_str(), now)?;
    let held = matches!(dest, ProactiveDest::Held { .. });
    // Legacy recurring schedules reuse one ID across runs. Milestones keep the same
    // identity across polling, restart, destination changes and missing timestamps.
    let dedupe = if !milestone && (kind == "schedule_run" || due.is_some()) {
        format!("notif:{}:{nid}:{due_at}", tenant.id)
    } else {
        format!("knotif:{}:{nid}", tenant.id)
    };
    let tx = conn.transaction()?;
    let existing: Option<String> = tx.query_row(
        "SELECT delivery_state FROM outbox WHERE tenant_id=?1 AND dedupe_key=?2
         UNION ALL SELECT delivery_state FROM schedule_deliveries WHERE tenant_id=?1 AND schedule_id=?3 AND due_at=?4 LIMIT 1",
        params![tenant.id, dedupe, nid, due_at], |r| r.get(0),
    ).optional()?;
    if let Some(state) = existing {
        if held || state != "held" { return Ok(!held); }
        // Preserve the held audit row while releasing its identity to the verified destination.
        tx.execute("UPDATE outbox SET dedupe_key=NULL WHERE tenant_id=?1 AND dedupe_key=?2 AND delivery_state='held'",
            params![tenant.id, dedupe])?;
    }
    let category = if kind.eq_ignore_ascii_case("reminder") { MessageCategory::Reminder }
        else if milestone
            || kind.eq_ignore_ascii_case("allowance_depleted")
            || kind.eq_ignore_ascii_case("web_diff")
            || kind.eq_ignore_ascii_case("monitor")
        { MessageCategory::Event }
        else { MessageCategory::Digest };
    let body = if milestone {
        summary.to_owned()
    } else if category == MessageCategory::Reminder && now - due_at > STALE_REMINDER_MS {
        format!("Missed reminder (was due {}): {title}\n{summary}", format_local_time(due_at, &tenant.timezone))
    } else {
        format!("{title}:\n{summary}")
    };
    let row = enqueue_for_dest(&tx, cfg, tenant, &dest, now, ProactiveItem {
        thread_id_override: None, category, dedupe_key: &dedupe, body: &body, media, source_due_at: due_at,
        meta: DeliveryMeta {
            result_ref: Some(nid), notification_created_at: created, expires_at: norm("expires_at"),
            responsibility_id: item["responsibility_id"].as_str(),
            responsibility_revision: item["responsibility_revision"].as_i64(),
            ..Default::default()
        },
    })?;
    let mut delivery_state = "queued".to_string();
    if let Some(row) = row {
        delivery_state = row.delivery_state.clone();
        tx.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES (?1, ?2, ?3, 0, ?4, ?5)
             ON CONFLICT(tenant_id, schedule_id, due_at) DO UPDATE SET
               delivered_at=0, outbox_id=excluded.outbox_id, delivery_state=excluded.delivery_state",
            params![tenant.id, nid, due_at, row.id, row.delivery_state],
        )?;
    }
    if morning_brief {
        let snapshot = serde_json::json!({
            "id": nid,
            "date_local": local_date_string(due_at, &tenant.timezone),
            "title": title,
            "body": summary,
            "created_at": created.unwrap_or(due_at),
            "due_at": due_at,
            "silent_ok": false,
            "delivery_state": delivery_state,
        });
        db::upsert_morning_brief_snapshot(&tx, &tenant.id, &snapshot, now)?;
    }
    tx.commit()?;
    Ok(!held)
}

pub(crate) async fn owner_notify(
    db: &Db, cfg: &Config, tenant: &Tenant, client: &KagehaClient, item: &Value, session: &str, unit: Option<&str>,
) -> Result<bool, String> {
    if already_read(item) || ["id", "body"].iter().any(|k| crate::channels::media_str(item, k).is_none()) {
        return Ok(false);
    }
    let mut item = item.clone();
    item["kind"] = "owner_notify".into();
    item["origin_session_id"] = session.into();
    let mut refs = Vec::new();
    crate::turn_runner::collect_artifacts(&mut refs, &item, &["deliverable_refs"]);
    for entry in &mut refs { entry["explicit"] = true.into(); }
    let (media, missing, omitted) = crate::turn_runner::stage_turn_artifacts(db, cfg, tenant, client, session, &refs).await;
    if !missing.is_empty() || omitted > 0 {
        item["body"] = format!("{}\n{} file(s) could not be attached.", item["body"].as_str().unwrap_or_default(), missing.len() + omitted).into();
    }
    let mut conn = db.lock().map_err(|_| "db poisoned")?;
    ingest(&mut conn, cfg, tenant, &item, &media, unit, db::now_ms()).map_err(|e| e.to_string())
}

async fn poll_kageha_schedules(db: &Db, cfg: &Config) {
    let tenants = match db.lock() {
        Ok(conn) => db::list_tenants(&conn).unwrap_or_default(),
        Err(_) => return,
    };
    use futures_util::StreamExt;
    futures_util::stream::iter(tenants.into_iter().filter(|t| t.status == "active"))
        .for_each_concurrent(4, |tenant| poll_tenant(db, cfg, tenant)).await;
}

async fn poll_tenant(db: &Db, cfg: &Config, tenant: Tenant) {
    let client = KagehaClient::for_tenant(cfg, &tenant);
    let unit_hint = client
        .capabilities()
        .await
        .ok()
        .and_then(|c| c.schedule_time_unit);
    let Ok(resp) = client.list_notifications().await else {
        return;
    };
    if let Some(silent_runs) = resp["silent_runs"].as_array() {
        if let Ok(conn) = db.lock() {
            let _ = ingest_kageha_silent_runs(
                &conn,
                &tenant,
                silent_runs,
                unit_hint.as_deref(),
                db::now_ms(),
            );
        }
    }
    let Some(items) = resp["notifications"]
        .as_array()
        .or_else(|| resp["items"].as_array())
        .or_else(|| resp.as_array())
    else {
        return;
    };
    for item in items {
        let read = if item["kind"] == "owner_notify" {
            let session = item["origin_session_id"].as_str().unwrap_or_default();
            owner_notify(db, cfg, &tenant, &client, item, session, unit_hint.as_deref()).await.unwrap_or(false)
        } else {
            db.lock().is_ok_and(|mut conn| ingest_kageha_notifications(
                &mut conn, cfg, &tenant, std::slice::from_ref(item), unit_hint.as_deref(), db::now_ms(),
            ).is_ok_and(|ids| !ids.is_empty()))
        };
        if read {
            let _ = client.mark_notification_read(item["id"].as_str().unwrap_or_default()).await;
        }
    }
}

pub fn spawn_proactive_loop(db: Db, cfg: Arc<Config>) {
    tokio::spawn(async move {
        loop {
            poll_kageha_schedules(&db, &cfg).await;
            let now = db::now_ms();
            if let Ok(conn) = db.lock() {
                let _ = process_daily_digests(&conn, &cfg, now);
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overdue_kageha_reminder_emits_honest_missed_notice_instead_of_stale_reminder() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let tenant =
            db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let noon = "2026-07-01T14:00:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_millisecond();
        let due_3h_ago_sec = (noon - 3 * 60 * 60 * 1000) / 1000;
        let overdue_item = serde_json::json!({
            "id": "rem_kageha_1",
            "kind": "reminder",
            "title": "Take vitamins",
            "summary": "Daily multivitamin",
            "created_at": due_3h_ago_sec,
            "due_at": due_3h_ago_sec
        });

        let ack = ingest_kageha_notifications(
            &mut conn,
            &cfg,
            &tenant,
            &[overdue_item],
            Some("seconds"),
            noon,
        )
        .unwrap();
        assert_eq!(ack, vec!["rem_kageha_1"]);

        let (delivery_state, body): (String, String) = conn
            .query_row(
                "SELECT delivery_state, body FROM outbox WHERE result_ref='rem_kageha_1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(delivery_state, "queued");
        assert!(body.starts_with("Missed reminder (was due "));
        assert!(body.contains("Take vitamins"));
        assert!(body.contains("Daily multivitamin"));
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
        let t = db::create_thread(&conn, "default", "telegram", "42", "sess_1", "Topic").unwrap();
        db::update_thread_state(&conn, &t.id, "waiting", Some("question:q_1"), None).unwrap();
        db::upsert_pending_decision(
            &conn,
            "default",
            None,
            &t.id,
            "sess_1",
            None,
            "approval",
            "apr_1",
            "Prep board deck",
            None,
            Some(1),
            None,
        )
        .unwrap();
        // 2026-07-01T13:15:00Z is 09:15 EDT in Toronto
        let morning = "2026-07-01T13:15:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .as_millisecond();

        assert_eq!(process_daily_digests(&conn, &cfg, morning).unwrap(), 1);
        let body: String = conn
            .query_row(
                "SELECT body FROM outbox WHERE category='digest'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(body.contains("1 active/waiting topic(s), 1 pending decision(s)"));
        assert!(body.contains("Prep board deck") && body.contains("Topic") && body.contains("/desk/"));
        // Same day second tick deduplicates cleanly
        assert_eq!(
            process_daily_digests(&conn, &cfg, morning + 60_000).unwrap(),
            0
        );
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
        let ingest_run = |conn: &mut Connection, item, now| {
            ingest_kageha_notifications(conn, &cfg, &tenant, &[item], Some("seconds"), now).unwrap()
        };
        let ack1 = ingest_run(&mut conn, run1, base_sec * 1000);
        let ack2 = ingest_run(&mut conn, run2, (base_sec + 86_400) * 1000);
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
        let ack_held = ingest_run(&mut conn, held_item.clone(), base_sec * 1000);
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
        let ack_released = ingest_run(&mut conn, held_item, base_sec * 1000 + 60_000);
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
        let t = db::create_thread(&conn, "default", "telegram", "42", "sess_1", "Topic").unwrap();
        db::update_thread_state(&conn, &t.id, "working", None, None).unwrap();
        assert_eq!(process_daily_digests(&conn, &cfg, morning).unwrap(), 0);
    }

    #[test]
    fn proactive_phone_push_strips_markdown_and_preserves_origin_thread() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        let now = "2026-07-01T14:00:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let thr = db::create_thread(&conn, &tenant.id, "telegram", "77", "sess_orig", "Vocab").unwrap();
        conn.execute("INSERT INTO verified_channel_links(id,tenant_id,owner_id,channel_id,provider_account,peer_id,sender_id,display_label,status,verified_at,updated_at) VALUES ('lnk_tg','default','owner','telegram','bot','77','77','tg:77','active',?1,?1)", [now]).unwrap();
        let items = vec![serde_json::json!({"id":"n_md_1","kind":"schedule_run","title":"Daily Vocab","summary":"**Edition:** today\n- **Word:** lucid","origin_session_id":"sess_orig","due_at":now/1000})];
        assert_eq!(ingest_kageha_notifications(&mut conn, &Config::from_env(), &tenant, &items, Some("seconds"), now).unwrap(), vec!["n_md_1"]);
        let (body, tid): (String, Option<String>) = conn.query_row("SELECT body, thread_id FROM outbox WHERE channel_id='telegram' LIMIT 1", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert!(!body.contains("**") && tid.as_deref() == Some(thr.id.as_str()));
    }

    #[test]
    fn morning_brief_kv_snapshot_silent_ok_and_10min_grace_window() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", []).unwrap();
        let t = db::create_thread(&conn, "default", "desk", "owner", "sess_mb", "Active work").unwrap();
        db::update_thread_state(&conn, &t.id, "working", None, None).unwrap();

        let at_09_05 = "2026-07-01T09:05:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let at_09_10 = "2026-07-01T09:10:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let at_09_15 = "2026-07-01T09:15:00Z".parse::<Timestamp>().unwrap().as_millisecond();

        // 1. Grace window: MUST NOT fire at 09:05
        assert_eq!(process_daily_digests(&conn, &cfg, at_09_05).unwrap(), 0);

        // 2. Fires at 09:10 when no Morning Brief / SILENT_OK exists for today_local
        assert_eq!(process_daily_digests(&conn, &cfg, at_09_10).unwrap(), 1);

        // 3. Next day: non-silent Morning Brief arrives at 09:02 -> stored in kv_state AND enqueued via outbound_gate
        let day2_09_02 = "2026-07-02T09:02:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let day2_09_15 = "2026-07-02T09:15:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let brief_item = serde_json::json!({
            "id": "mb_day2",
            "kind": "morning_brief",
            "title": "Morning Brief",
            "summary": "## Needs your decision\n- Approve invoice",
            "created_at": day2_09_02 / 1000,
            "due_at": day2_09_02 / 1000
        });
        let read_ids = ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[brief_item], Some("seconds"), day2_09_02).unwrap();
        assert_eq!(read_ids, vec!["mb_day2"]);
        let snap = db::get_morning_brief_snapshot(&conn, "default").unwrap().expect("snapshot saved");
        assert_eq!(snap["date_local"], "2026-07-02");
        assert_eq!(snap["silent_ok"], false);
        assert_eq!(snap["title"], "Morning Brief");
        assert!(snap["body"].as_str().unwrap().contains("Approve invoice"));
        // Local fallback MUST NOT fire at 09:15 because day2 brief already landed
        assert_eq!(process_daily_digests(&conn, &cfg, day2_09_15).unwrap(), 0);

        // 4. Day 3: SILENT_OK morning brief marks read, enqueues ZERO outbox rows, records silent_ok=true, and suppresses 09:15 fallback
        let day3_09_01 = "2026-07-03T09:01:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let day3_09_15 = "2026-07-03T09:15:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let outbox_before: i64 = conn.query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap();
        let silent_brief = serde_json::json!({
            "id": "mb_day3_silent",
            "kind": "schedule_run",
            "job_name": "owner-briefing",
            "summary": "SILENT_OK",
            "created_at": day3_09_01 / 1000,
            "due_at": day3_09_01 / 1000
        });
        let silent_ack = ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[silent_brief], Some("seconds"), day3_09_01).unwrap();
        assert_eq!(silent_ack, vec!["mb_day3_silent"]);
        let outbox_after: i64 = conn.query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap();
        assert_eq!(outbox_after, outbox_before, "SILENT_OK must enqueue zero outbox rows");
        let snap3 = db::get_morning_brief_snapshot(&conn, "default").unwrap().expect("silent snapshot saved");
        assert_eq!(snap3["date_local"], "2026-07-03");
        assert_eq!(snap3["silent_ok"], true);
        assert_eq!(process_daily_digests(&conn, &cfg, day3_09_15).unwrap(), 0);
        // Also verify at_09_15 on day1 does not re-fire
        assert_eq!(process_daily_digests(&conn, &cfg, at_09_15).unwrap(), 0);

        // 5. Generic status=="silent" notification with empty summary also marks read without enqueuing
        let generic_silent = serde_json::json!({
            "id": "watch_silent_1",
            "kind": "web_diff",
            "status": "silent",
            "summary": ""
        });
        assert_eq!(
            ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[generic_silent], Some("seconds"), day3_09_15).unwrap(),
            vec!["watch_silent_1"]
        );
        let outbox_final: i64 = conn.query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap();
        assert_eq!(outbox_final, outbox_before);
    }

    #[test]
    fn web_diff_watcher_alerts_pass_through_outbound_gate_quiet_hours() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        // 02:00 UTC is inside quiet hours 22..08 -> outbound_gate must defer!
        let quiet_ts = "2026-07-04T02:00:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let item = serde_json::json!({
            "id": "webdiff:abc123def456",
            "kind": "web_diff",
            "title": "Price page changed",
            "summary": "Pro tier changed from $20 to $25",
            "created_at": quiet_ts / 1000,
            "due_at": quiet_ts / 1000
        });
        let ack = ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[item], Some("seconds"), quiet_ts).unwrap();
        assert_eq!(ack, vec!["webdiff:abc123def456"]);
        let (cat, reason, next_attempt): (String, Option<String>, i64) = conn.query_row(
            "SELECT category, suppression_reason, next_attempt_at FROM outbox WHERE result_ref='webdiff:abc123def456'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!(cat, "event");
        assert_eq!(reason.as_deref(), Some("quiet_hours"));
        assert!(next_attempt > quiet_ts, "quiet hours must defer web_diff alert via outbound_gate");
    }

    #[test]
    fn ingest_kageha_silent_runs_records_silent_ok_and_suppresses_daily_digest_fallback() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", []).unwrap();
        let t = db::create_thread(&conn, "default", "desk", "owner", "sess_sr", "Pending work").unwrap();
        db::update_thread_state(&conn, &t.id, "working", None, None).unwrap();

        let at_09_00 = "2026-07-07T09:00:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let at_09_15 = "2026-07-07T09:15:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let silent_runs = vec![
            serde_json::json!({
                "id": "sr_other_1",
                "schedule_id": "watch_prices",
                "title": "Price watcher",
                "due_at": at_09_00 / 1000,
                "due_local": "2026-07-07T09:00:00Z",
                "status": "silent",
                "silent": true
            }),
            serde_json::json!({
                "id": "sr_mb_1",
                "schedule_id": "morning-brief",
                "title": "Morning Brief",
                "due_at": at_09_00 / 1000,
                "due_local": "2026-07-07T09:00:00Z",
                "status": "silent",
                "silent": true
            }),
        ];

        let recorded = ingest_kageha_silent_runs(&conn, &tenant, &silent_runs, Some("seconds"), at_09_00).unwrap();
        assert_eq!(recorded, 1);
        let outbox_count: i64 = conn.query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap();
        assert_eq!(outbox_count, 0, "silent_runs must enqueue zero outbound messages");

        let snap = db::get_morning_brief_snapshot(&conn, "default").unwrap().expect("silent snapshot saved");
        assert_eq!(snap["id"], "sr_mb_1");
        assert_eq!(snap["date_local"], "2026-07-07");
        assert_eq!(snap["silent_ok"], true);
        assert_eq!(snap["delivery_state"], "silent");

        // After 09:10, process_daily_digests MUST be suppressed because silent_runs already recorded today's brief.
        assert_eq!(process_daily_digests(&conn, &cfg, at_09_15).unwrap(), 0);
    }

    #[test]
    fn silent_ok_prefix_with_real_alert_is_not_suppressed() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
        let now = "2026-07-08T09:02:00Z".parse::<Timestamp>().unwrap().as_millisecond();

        let urgent = serde_json::json!({
            "id": "mb_urgent_prefix",
            "kind": "morning_brief",
            "title": "Morning Brief",
            "summary": "SILENT_OK — actually here is an urgent flight cancellation",
            "created_at": now / 1000,
            "due_at": now / 1000
        });
        let ack = ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[urgent], Some("seconds"), now).unwrap();
        assert_eq!(ack, vec!["mb_urgent_prefix"]);

        let body: String = conn.query_row(
            "SELECT body FROM outbox WHERE result_ref='mb_urgent_prefix'",
            [],
            |r| r.get(0),
        ).unwrap();
        assert!(body.contains("urgent flight cancellation"));
        let snap = db::get_morning_brief_snapshot(&conn, "default").unwrap().expect("snapshot saved");
        assert_eq!(snap["silent_ok"], false);
        assert!(snap["body"].as_str().unwrap().contains("urgent flight cancellation"));
    }

    #[test]
    fn morning_brief_snapshot_is_monotonic_against_older_unread_briefs() {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();

        let today_09_30 = "2026-07-10T09:30:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let today_09_00 = "2026-07-10T09:00:00Z".parse::<Timestamp>().unwrap().as_millisecond();
        let yesterday_09_00 = "2026-07-09T09:00:00Z".parse::<Timestamp>().unwrap().as_millisecond();

        // 1. Ingest today's 09:30 brief first.
        let newer = serde_json::json!({
            "id": "mb_today_0930",
            "kind": "morning_brief",
            "title": "Morning Brief",
            "summary": "Today 09:30 brief",
            "created_at": today_09_30 / 1000,
            "due_at": today_09_30 / 1000
        });
        ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[newer], Some("seconds"), today_09_30).unwrap();

        // 2. Older unread brief from yesterday arrives afterwards -> MUST NOT overwrite today's snapshot.
        let yesterday = serde_json::json!({
            "id": "mb_yesterday",
            "kind": "morning_brief",
            "title": "Morning Brief",
            "summary": "Yesterday brief",
            "created_at": yesterday_09_00 / 1000,
            "due_at": yesterday_09_00 / 1000
        });
        ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[yesterday], Some("seconds"), today_09_30 + 1000).unwrap();

        // 3. Earlier timestamp today (both as notification and as silent_run) -> MUST NOT overwrite 09:30 snapshot.
        let earlier_today = serde_json::json!({
            "id": "mb_today_0900",
            "kind": "morning_brief",
            "title": "Morning Brief",
            "summary": "Earlier today 09:00 brief",
            "created_at": today_09_00 / 1000,
            "due_at": today_09_00 / 1000
        });
        ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[earlier_today], Some("seconds"), today_09_30 + 2000).unwrap();
        let earlier_silent = serde_json::json!({
            "id": "sr_today_0900",
            "schedule_id": "morning-brief",
            "title": "Morning Brief",
            "due_at": today_09_00 / 1000,
            "status": "silent",
            "silent": true
        });
        assert_eq!(
            ingest_kageha_silent_runs(&conn, &tenant, &[earlier_silent], Some("seconds"), today_09_30 + 3000).unwrap(),
            0
        );

        let snap = db::get_morning_brief_snapshot(&conn, "default").unwrap().expect("snapshot preserved");
        assert_eq!(snap["id"], "mb_today_0930");
        assert_eq!(snap["date_local"], "2026-07-10");
        assert_eq!(snap["due_at"], today_09_30);
        assert_eq!(snap["body"], "Today 09:30 brief");
        assert_eq!(snap["silent_ok"], false);
    }
}
