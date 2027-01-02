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
        let tz = TimeZone::get(&tenant.timezone).unwrap_or(TimeZone::UTC);
        let local = tz.to_datetime(ts);
        // DST-total daily digest boundary within a 3-hour morning window: fires when
        // target_ms <= now < target_ms + 3h so spring-forward gaps never skip the day's brief
        // while enabling a morning digest at night doesn't fire late that evening.
        let target_dt = local.date().at(hour.min(23) as i8, 10, 0, 0);
        let target_ms = tz.to_ambiguous_timestamp(target_dt).compatible().ok()
            .map(|t| t.as_millisecond()).unwrap_or(now_millis + 1);
        if now_millis < target_ms || now_millis >= target_ms.saturating_add(3 * 60 * 60 * 1000) { continue; }
        let today_local = format!("{:04}-{:02}-{:02}", local.year(), local.month(), local.day());
        if let Some(latest) = db::get_morning_brief_snapshot(conn, &tenant.id)? {
            if latest["date_local"].as_str() == Some(today_local.as_str()) {
                continue;
            }
        }

        // Legacy digest_hour stays local. SQLite's single MAX selects one recent preview per count.
        let preview = |sql: &str| conn.prepare_cached(sql)?.query_row([&tenant.id], |r| {
            let label = r.get::<_, Option<String>>(1)?;
            Ok((r.get::<_, i64>(0)?, label.as_deref().map(crate::router::summarize_title)))
        });
        let (topics, title) = preview(
            "SELECT count(*), title, max(last_owner_at) FROM threads WHERE tenant_id=?1 AND state IN ('working','waiting')")?;
        let (pending, detail) = preview(
            "SELECT count(*), detail, max(updated_at) FROM pending_decisions WHERE tenant_id=?1 AND status='pending'")?;
        if topics + pending == 0 { continue; }

        let dedupe = format!("digest:{}:{today_local}", tenant.id);
        let dest = resolve_proactive_destination(conn, &tenant, None, now_millis)?;
        let (dest_ch, _) = dest.channel_peer();
        let base = db::effective_public_url(&tenant, &cfg.public_url);
        let highlights = [detail, title].into_iter().flatten().collect::<Vec<_>>().join(" · ");
        let t_lbl = if topics == 1 { "active topic" } else { "active topics" };
        let p_lbl = if pending == 1 { "pending decision" } else { "pending decisions" };
        let link = if dest_ch == "desk" || !crate::api::handoff::is_loopback_url(&base) { format!("\n{base}/desk/") } else { String::new() };
        let anchor_suffix = ledger_anchor_json(conn, &tenant.id)
            .and_then(|a| ledger_anchor_line(&a))
            .map(|l| format!("\n{l}"))
            .unwrap_or_default();
        let body = format!("{topics} {t_lbl}, {pending} {p_lbl}\n{highlights}{link}{anchor_suffix}");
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
    let mut body = if matches!(channel_id, "desk" | "email") {
        item.body.to_string()
    } else {
        crate::renderer::normalize_phone_text(item.body)
    };
    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let linq_local = channel_id == "linq"
        && !item.media.is_empty()
        && !public_url.starts_with("https://")
        && {
            let base = db::resolve_linq_config(conn, &tenant.id, &cfg.linq).0.api_base;
            base.starts_with("http://127.0.0.1") || base.starts_with("http://localhost")
        };
    let prepared_media = outbound_gate::prepare_destination_media(
        channel_id,
        &public_url,
        linq_local,
        &mut body,
        item.media.to_vec(),
    );
    let chunks: Vec<String> = if body.is_empty() { Vec::new() } else { vec![body] };
    let parts = outbound_gate::plan_provider_parts(channel_id, &chunks, &prepared_media, |idx| {
        Some(if idx == 0 { item.dedupe_key.to_string() } else { format!("{}:part:{idx}", item.dedupe_key) })
    });
    let mut first_row: Option<db::OutboxRow> = None;
    for (idx, (part_dedupe, part_body, part_media)) in parts.into_iter().enumerate() {
        let req = OutboundRequest {
            tenant,
            channel_id,
            peer_id,
            thread_id,
            category: item.category,
            dedupe_key: part_dedupe.as_deref(),
            body: part_body,
            media: part_media,
            source_due_at: Some(item.source_due_at),
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        };
        let meta = DeliveryMeta {
            hold_reason,
            destination_link_id: link_id,
            provider_account,
            part_index: idx as i64,
            ..item.meta
        };
        let row = outbound_gate::enqueue_gated_with_meta(conn, &req, &meta, now_millis)?;
        if idx == 0 {
            first_row = row;
        }
    }
    Ok(first_row)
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
    let mut links = db::list_verified_links(conn, &tenant.id)?;
    if !links.is_empty() {
        if let Some(pos) = links.iter().position(|l| l.status == "active" && l.expires_at.is_none_or(|exp| exp > now)) {
            return Ok(verified_dest_from_link(links.swap_remove(pos), origin_tid));
        }
        let last = links.swap_remove(0);
        return Ok(ProactiveDest::Held {
            channel_id: last.channel_id,
            peer_id: last.peer_id,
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
    conn.prepare_cached(
        "SELECT channel_id, peer_id, id FROM threads
         WHERE tenant_id=?1 AND kageha_session_id=?2 ORDER BY updated_at DESC LIMIT 1",
    )?
    .query_row(params![tenant_id, sid], |r| Ok((r.get(0)?, r.get(1)?, Some(r.get(2)?))))
    .optional()
}

#[cfg(test)]
pub fn ingest_kageha_notifications(
    conn: &mut Connection, cfg: &Config, tenant: &Tenant, items: &[Value], unit_hint: Option<&str>, now: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut read = Vec::new();
    for item in items {
        if ingest(conn, cfg, tenant, item, &[], unit_hint, now)?.0 {
            read.push(item["id"].as_str().unwrap_or_default().to_owned());
        }
    }
    Ok(read)
}

fn already_read(item: &Value) -> bool {
    item["read"] == true || item["read_at"].is_i64()
}

pub fn is_morning_brief(item: &Value) -> bool {
    if item["kind"].as_str().is_some_and(|k| k.trim().eq_ignore_ascii_case("morning_brief")) { return true; }
    ["title", "job_name", "schedule_id", "skill", "id"].into_iter().filter_map(|k| item[k].as_str()).any(|raw| {
        let low = raw.trim().to_ascii_lowercase();
        ["morning brief", "morning_brief", "morning-brief", "owner-briefing", "owner_briefing", "daily brief"].iter().any(|n| low.contains(n))
    })
}

fn is_silent_notification(item: &Value, summary: &str) -> bool {
    item["status"].as_str().is_some_and(|s| s.eq_ignore_ascii_case("silent")) || item["silent"] == true
        || matches!(summary.trim().to_ascii_uppercase().as_str(), "SILENT_OK" | "NO_UPDATE_NEEDED" | "[SILENT]")
}

fn extract_iso_date(raw: &str) -> Option<&str> {
    let t = raw.trim();
    let b = t.as_bytes();
    (b.len() >= 10 && b[4] == b'-' && b[7] == b'-'
        && [0..4, 5..7, 8..10].into_iter().all(|r| b[r].iter().all(u8::is_ascii_digit)))
        .then(|| &t[..10])
}

pub(crate) fn ledger_head_json(conn: &Connection, tenant_id: &str) -> Option<Value> {
    let (seq, head_hash) = db::receipt_ledger_head(conn, tenant_id).ok()??;
    Some(serde_json::json!({
        "status": "head",
        "entries": seq,
        "head_hash": head_hash,
        "short_hash": &head_hash[..head_hash.len().min(12)],
    }))
}

pub(crate) fn ledger_anchor_json(conn: &Connection, tenant_id: &str) -> Option<Value> {
    match db::verify_receipt_ledger(conn, tenant_id).ok()? {
        db::LedgerVerification::Consistent { entries, head_hash } => {
            let short_hash = &head_hash[..head_hash.len().min(12)];
            Some(serde_json::json!({
                "status": "consistent",
                "entries": entries,
                "head_hash": head_hash,
                "short_hash": short_hash,
            }))
        }
        db::LedgerVerification::Invalid { first_bad_seq, reason } => Some(serde_json::json!({
            "status": "invalid",
            "first_bad_seq": first_bad_seq,
            "reason": reason,
        })),
        db::LedgerVerification::Empty => None,
    }
}

pub(crate) fn ledger_anchor_line(anchor: &Value) -> Option<String> {
    match anchor["status"].as_str() {
        Some("consistent") => Some(format!(
            "Ledger anchor: seq #{} · {}",
            anchor["entries"].as_i64()?,
            anchor["short_hash"].as_str()?
        )),
        Some("invalid") => Some(format!(
            "Ledger anchor warning: integrity check failed at seq #{}",
            anchor["first_bad_seq"].as_i64()?
        )),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn morning_brief_snapshot(
    id: &str,
    date_local: String,
    title: &str,
    body: &str,
    created_at: i64,
    due_at: i64,
    silent_ok: bool,
    delivery_state: &str,
    item: Option<&Value>,
    ledger_anchor: Option<&Value>,
) -> Value {
    let mut snap = serde_json::json!({
        "id": id, "date_local": date_local, "title": title, "body": body,
        "created_at": created_at, "due_at": due_at, "silent_ok": silent_ok, "delivery_state": delivery_state,
    });
    if let Some(src) = item {
        if let Some(arr) = src.get("cards").and_then(Value::as_array) {
            let valid: Vec<Value> = arr.iter().filter(|v| v.is_object()).take(6).cloned().collect();
            if !valid.is_empty() {
                snap["cards"] = Value::Array(valid);
            }
        }
        if let Some(cov) = src.get("coverage").filter(|v| v.is_object()) {
            snap["coverage"] = cov.clone();
        }
    }
    if let Some(anchor) = ledger_anchor {
        snap["ledger_anchor"] = anchor.clone();
    }
    snap
}

pub fn ingest_kageha_silent_runs(conn: &Connection, tenant: &Tenant, silent_runs: &[Value], unit_hint: Option<&str>, now: i64) -> rusqlite::Result<usize> {
    let mut recorded = 0;
    for item in silent_runs {
        if item["silent"].as_bool() == Some(false) || !is_morning_brief(item) { continue; }
        let norm = |k: &str| item[k].as_i64().map(|t| normalize_epoch_ms(t, unit_hint));
        let (created, due) = (norm("created_at"), norm("due_at").or_else(|| norm("scheduled_for")));
        let due_at = due.or(created).unwrap_or(now);
        let date_local = if due.is_some() { local_date_string(due_at, &tenant.timezone) }
            else { item["due_local"].as_str().and_then(extract_iso_date).map(str::to_string).unwrap_or_else(|| local_date_string(due_at, &tenant.timezone)) };
        let id = item["id"].as_str().or_else(|| item["schedule_id"].as_str()).unwrap_or_default();
        let title = item["title"].as_str().or_else(|| item["job_name"].as_str()).unwrap_or("Morning Brief");
        let snap = morning_brief_snapshot(id, date_local, title, "", created.unwrap_or(due_at), due_at, true, "silent", Some(item), None);
        if db::upsert_morning_brief_snapshot(conn, &tenant.id, &snap, now)? { recorded += 1; }
    }
    Ok(recorded)
}

fn local_date_string(ts_ms: i64, timezone: &str) -> String {
    let local = TimeZone::get(timezone).unwrap_or(TimeZone::UTC).to_datetime(Timestamp::from_millisecond(ts_ms).unwrap_or_else(|_| Timestamp::now()));
    format!("{:04}-{:02}-{:02}", local.year(), local.month(), local.day())
}

fn is_reingest_link_hold(state: &str, reason: Option<&str>) -> bool {
    state == "held" && matches!(
        reason,
        Some("link_revoked_or_expired" | "preferred_link_revoked_or_expired" | "preferred_link_missing" | "verified_link_revoked_or_expired")
    )
}

struct NotifMeta<'a> {
    nid: &'a str,
    kind: &'a str,
    milestone: bool,
    summary: &'a str,
    created: Option<i64>,
    due_at: i64,
    dedupe_tpl: String,
}

fn notification_meta<'a>(item: &'a Value, unit: Option<&str>, now: i64) -> Option<NotifMeta<'a>> {
    let (nid, kind) = (item["id"].as_str().unwrap_or_default(), item["kind"].as_str().unwrap_or_default());
    let milestone = kind == "owner_notify";
    let summary = if milestone { item["body"].as_str() } else {
        item["summary"].as_str().or_else(|| item["body"].as_str()).or_else(|| item["message"].as_str())
    }.unwrap_or_default().trim();
    if nid.trim().is_empty() || already_read(item) { return None; }
    let norm = |k: &str| item[k].as_i64().map(|t| normalize_epoch_ms(t, unit));
    let (created, due) = (norm("created_at"), norm("due_at").or_else(|| norm("scheduled_for")));
    let due_at = due.or(created).unwrap_or(now);
    let stable_ts = due.or(created);
    let dedupe_tpl = if !milestone && (kind == "schedule_run" || due.is_some()) {
        match stable_ts {
            Some(ts) => format!("notif:{{TENANT}}:{nid}:{ts}"),
            None => format!("knotif:{{TENANT}}:{nid}"),
        }
    } else {
        format!("knotif:{{TENANT}}:{nid}")
    };
    Some(NotifMeta { nid, kind, milestone, summary, created, due_at, dedupe_tpl })
}

fn lookup_existing_delivery(
    conn: &Connection, tenant_id: &str, dedupe: &str, nid: &str, due_at: i64,
) -> rusqlite::Result<Option<(String, Option<String>)>> {
    conn.prepare_cached(
        "SELECT delivery_state, suppression_reason FROM outbox WHERE tenant_id=?1 AND dedupe_key=?2
         UNION ALL SELECT delivery_state, NULL FROM schedule_deliveries WHERE tenant_id=?1 AND schedule_id=?3 AND due_at=?4 LIMIT 1",
    )?
    .query_row(params![tenant_id, dedupe, nid, due_at], |r| Ok((r.get(0)?, r.get(1)?)))
    .optional()
}

fn should_stage_deliverables(conn: &Connection, tenant: &Tenant, item: &Value, unit: Option<&str>, now: i64) -> bool {
    let Some(m) = notification_meta(item, unit, now) else {
        return false;
    };
    if is_silent_notification(item, m.summary) || m.summary.is_empty() {
        return false;
    }
    let Ok(dest) = resolve_proactive_destination(conn, tenant, item["origin_session_id"].as_str(), now) else {
        return false;
    };
    if matches!(dest, ProactiveDest::Held { .. }) {
        return false;
    }
    let dedupe = m.dedupe_tpl.replace("{TENANT}", &tenant.id);
    match lookup_existing_delivery(conn, &tenant.id, &dedupe, m.nid, m.due_at).unwrap_or(None) {
        None => true,
        Some((state, reason)) => is_reingest_link_hold(&state, reason.as_deref()),
    }
}

async fn cleanup_uncommitted_staged_media(db: &Db, tenant_id: &str, media: &[Value]) {
    if media.is_empty() { return; }
    let paths: Vec<(String, String)> = {
        let Ok(conn) = db.lock() else { return; };
        media
            .iter()
            .filter_map(|m| m["token"].as_str().map(str::trim).filter(|s| !s.is_empty()))
            .filter_map(|tok| {
                conn.query_row(
                    "SELECT path FROM media_blobs WHERE tenant_id=?1 AND token=?2",
                    params![tenant_id, tok],
                    |r| r.get::<_, String>(0),
                )
                .optional()
                .ok()
                .flatten()
                .map(|p| (tok.to_string(), p))
            })
            .collect()
    };
    let mut removed = Vec::with_capacity(paths.len());
    for (tok, path) in paths {
        match tokio::fs::remove_file(&path).await {
            Ok(()) => removed.push((tok, tenant_id.to_string())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => removed.push((tok, tenant_id.to_string())),
            Err(_) => {}
        }
    }
    if !removed.is_empty() {
        if let Ok(conn) = db.lock() {
            db::finalize_deleted_media_blobs(&conn, &removed);
        }
    }
}

/// Returns `(mark_read_in_kageha, media_consumed_by_new_outbox_row)`.
fn ingest(
    conn: &mut Connection, cfg: &Config, tenant: &Tenant, item: &Value, media: &[Value], unit: Option<&str>, now: i64,
) -> rusqlite::Result<(bool, bool)> {
    let Some(NotifMeta { nid, kind, milestone, summary, created, due_at, dedupe_tpl }) = notification_meta(item, unit, now) else {
        return Ok((false, false));
    };
    let norm = |k: &str| item[k].as_i64().map(|t| normalize_epoch_ms(t, unit));
    let morning_brief = !milestone && is_morning_brief(item);
    let title = item["title"].as_str().or_else(|| item["job_name"].as_str())
        .unwrap_or(if morning_brief { "Morning Brief" } else { "Scheduled check" });
    if is_silent_notification(item, summary) {
        if morning_brief {
            let snap = morning_brief_snapshot(nid, local_date_string(due_at, &tenant.timezone), title, "", created.unwrap_or(due_at), due_at, true, "silent", Some(item), None);
            db::upsert_morning_brief_snapshot(conn, &tenant.id, &snap, now)?;
        }
        return Ok((true, false));
    }
    if summary.is_empty() { return Ok((false, false)); }
    if item["reason"].as_str() == Some("reconnect_required") {
        let account_base = item["account_id"]
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .filter(|_| matches!(item["provider"].as_str(), None | Some("gmail")))
            .map(|id| format!("gmail/accounts/{id}"))
            .filter(|b| crate::auth::is_valid_oauth_provider_base(b));
        let prov = account_base
            .as_deref()
            .or_else(|| item["provider"].as_str().filter(|p| crate::auth::is_valid_oauth_provider_base(p)));
        if let Some(prov) = prov {
            if let (Some(st), _) = load_or_heal_oauth_health(conn, &tenant.id, prov, now)? {
                let pending_active = if let Some(ref key) = st.pending_key {
                    let row: Option<(String, Option<String>)> = conn
                        .prepare_cached("SELECT delivery_state, suppression_reason FROM outbox WHERE tenant_id=?1 AND dedupe_key=?2 LIMIT 1")?
                        .query_row(params![tenant.id, key], |r| Ok((r.get(0)?, r.get(1)?)))
                        .optional()?;
                    matches!(
                        row.as_ref().map(|(s, r)| (s.as_str(), r.as_deref())),
                        Some(("queued" | "sending" | "accepted" | "delivered" | "unconfirmed", _))
                    ) || matches!(
                        row.as_ref().map(|(s, r)| (s.as_str(), r.as_deref())),
                        Some(("held", reason)) if !is_reingest_link_hold("held", reason)
                    )
                } else {
                    false
                };
                let episode_throttled = !st.confirmed_healthy
                    && (st.n >= OAUTH_MAX_ALERTS || (st.n > 0 && now < st.next_at));
                if pending_active || episode_throttled {
                    return Ok((true, false));
                }
            }
        }
    }
    let dest = resolve_proactive_destination(conn, tenant, item["origin_session_id"].as_str(), now)?;
    let held = matches!(dest, ProactiveDest::Held { .. });
    let dedupe = dedupe_tpl.replace("{TENANT}", &tenant.id);
    let tx = conn.transaction()?;
    if let Some((state, reason)) = lookup_existing_delivery(&tx, &tenant.id, &dedupe, nid, due_at)? {
        // Only allow re-ingestion when the prior row was held due to a revoked/missing destination
        // link (and the owner now has a verified destination). Never bypass undo/quarantine/suspension holds.
        let reingest_link_hold = is_reingest_link_hold(&state, reason.as_deref());
        if held || !reingest_link_hold {
            return Ok((!held, false));
        }
        tx.prepare_cached(
            "UPDATE outbox SET dedupe_key=NULL
             WHERE tenant_id=?1 AND (dedupe_key=?2 OR substr(dedupe_key, 1, length(?3)) = ?3) AND delivery_state='held'",
        )?
        .execute(params![tenant.id, dedupe, format!("{dedupe}:part:")])?;
    }
    let category = if kind.eq_ignore_ascii_case("reminder") { MessageCategory::Reminder }
        else if milestone || ["allowance_depleted", "web_diff", "monitor"].iter().any(|k| kind.eq_ignore_ascii_case(k)) { MessageCategory::Event }
        else { MessageCategory::Digest };
    let brief_anchor = morning_brief.then(|| ledger_anchor_json(&tx, &tenant.id)).flatten();
    let base_body = if milestone { summary.to_owned() }
        else if category == MessageCategory::Reminder && now.saturating_sub(due_at) > STALE_REMINDER_MS {
            format!("Missed reminder (was due {}): {title}\n{summary}", format_local_time(due_at, &tenant.timezone))
        } else { format!("{title}:\n{summary}") };
    let body = match brief_anchor.as_ref().and_then(ledger_anchor_line) {
        Some(line) if !base_body.contains("Ledger anchor") => format!("{base_body}\n{line}"),
        _ => base_body,
    };
    let row = enqueue_for_dest(&tx, cfg, tenant, &dest, now, ProactiveItem {
        thread_id_override: None, category, dedupe_key: &dedupe, body: &body, media, source_due_at: due_at,
        meta: DeliveryMeta {
            result_ref: Some(nid), notification_created_at: created, expires_at: norm("expires_at"),
            responsibility_id: item["responsibility_id"].as_str(),
            responsibility_revision: item["responsibility_revision"].as_i64(), ..Default::default()
        },
    })?;
    let consumed = row.is_some();
    let delivery_state = if let Some(row) = row {
        tx.prepare_cached(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state) VALUES (?1, ?2, ?3, 0, ?4, ?5)
             ON CONFLICT(tenant_id, schedule_id, due_at) DO UPDATE SET delivered_at=0, outbox_id=excluded.outbox_id, delivery_state=excluded.delivery_state",
        )?.execute(params![tenant.id, nid, due_at, row.id, row.delivery_state])?;
        row.delivery_state
    } else {
        "queued".to_string()
    };
    if morning_brief {
        let snap = morning_brief_snapshot(nid, local_date_string(due_at, &tenant.timezone), title, summary, created.unwrap_or(due_at), due_at, false, &delivery_state, Some(item), brief_anchor.as_ref());
        db::upsert_morning_brief_snapshot(&tx, &tenant.id, &snap, now)?;
    }
    tx.commit()?;
    Ok((!held, consumed))
}

async fn stage_explicit_deliverables(
    db: &Db, cfg: &Config, tenant: &Tenant, client: &KagehaClient, item: &Value, session: &str,
) -> (Vec<Value>, usize, usize) {
    let mut refs = Vec::new();
    crate::turn_runner::collect_artifacts(&mut refs, item, &["deliverable_refs"], false, true);
    if refs.is_empty() { return (Vec::new(), 0, 0); }
    let (media, missing, omitted) = crate::turn_runner::stage_turn_artifacts(db, cfg, tenant, client, session, &refs).await;
    (media, missing.len(), omitted)
}

/// Unified proactive ingestion pipeline for both `owner_notify` milestones and scheduled runs:
/// checks eligibility before staging files, appends honest unattached notices, ingests atomically,
/// and removes unconsumed staged files outside the SQLite mutex.
async fn ingest_with_deliverables(
    db: &Db, cfg: &Config, tenant: &Tenant, client: &KagehaClient, item: &Value, session: &str, unit: Option<&str>,
) -> Result<bool, String> {
    let milestone = item["kind"] == "owner_notify";
    let stage_ok = db.lock().map(|c| should_stage_deliverables(&c, tenant, item, unit, db::now_ms())).unwrap_or(false);
    let (media, missing_n, omitted) = if stage_ok {
        stage_explicit_deliverables(db, cfg, tenant, client, item, session).await
    } else {
        (Vec::new(), 0, 0)
    };
    let mut item_for_ingest = std::borrow::Cow::Borrowed(item);
    if missing_n > 0 || omitted > 0 {
        let count = missing_n + omitted;
        if !milestone {
            eprintln!(
                "yori: scheduled run {} left {} file(s) unattached ({} failed to stage, {} over the limit)",
                item["id"].as_str().unwrap_or_default(), count, missing_n, omitted
            );
        }
        let note = format!("{count} file(s) could not be attached.");
        let dst = item_for_ingest.to_mut();
        if !milestone && dst.get("summary").and_then(Value::as_str).is_some() {
            dst["summary"] = format!("{}\n{note}", dst["summary"].as_str().unwrap_or_default()).into();
        } else if dst.get("body").and_then(Value::as_str).is_some() || milestone {
            dst["body"] = format!("{}\n{note}", dst["body"].as_str().unwrap_or_default()).into();
        }
    }
    let res = {
        let mut conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        ingest(&mut conn, cfg, tenant, &item_for_ingest, &media, unit, db::now_ms()).map_err(|e| e.to_string())
    };
    let consumed = res.as_ref().is_ok_and(|&(_, c)| c);
    if !consumed && !media.is_empty() {
        cleanup_uncommitted_staged_media(db, &tenant.id, &media).await;
    }
    res.map(|(mark_read, _)| mark_read)
}

pub(crate) async fn owner_notify(
    db: &Db, cfg: &Config, tenant: &Tenant, client: &KagehaClient, item: &Value, session: &str, unit: Option<&str>,
) -> Result<bool, String> {
    if already_read(item) || ["id", "body"].iter().any(|k| crate::channels::media_str(item, k).is_none()) {
        return Ok(false);
    }
    let mut owned = item.clone();
    owned["kind"] = "owner_notify".into();
    owned["origin_session_id"] = session.into();
    ingest_with_deliverables(db, cfg, tenant, client, &owned, session, unit).await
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

/// A surfaced scheduled run: attach the deliverables the run left behind, then ingest.
async fn schedule_run(
    db: &Db, cfg: &Config, tenant: &Tenant, client: &KagehaClient, item: &Value, unit: Option<&str>,
) -> bool {
    let session = item["session_id"].as_str()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| item["origin_session_id"].as_str())
        .unwrap_or_default();
    ingest_with_deliverables(db, cfg, tenant, client, item, session, unit).await.unwrap_or(false)
}

async fn poll_tenant(db: &Db, cfg: &Config, tenant: Tenant) {
    let client = KagehaClient::for_tenant(cfg, &tenant);
    let Ok(resp) = client.list_notifications().await else { return };
    let silent_runs = resp["silent_runs"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    let items = resp["notifications"].as_array()
        .or_else(|| resp["items"].as_array())
        .or_else(|| resp.as_array())
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if silent_runs.is_empty() && items.is_empty() {
        return;
    }
    let unit_hint = client.capabilities().await.ok().and_then(|c| c.schedule_time_unit);
    if !silent_runs.is_empty() {
        if let Ok(conn) = db.lock() {
            let _ = ingest_kageha_silent_runs(&conn, &tenant, silent_runs, unit_hint.as_deref(), db::now_ms());
        }
    }
    for item in items {
        let read = if item["kind"] == "owner_notify" {
            let session = item["origin_session_id"].as_str().unwrap_or_default();
            owner_notify(db, cfg, &tenant, &client, item, session, unit_hint.as_deref()).await.unwrap_or(false)
        } else {
            schedule_run(db, cfg, &tenant, &client, item, unit_hint.as_deref()).await
        };
        if read { let _ = client.mark_notification_read(item["id"].as_str().unwrap_or_default()).await; }
    }
}

async fn cleanup_expired_media_blobs_async(
    db: &Db,
    now: i64,
    batch_limit: usize,
    cursor: &mut Option<(i64, String)>,
) {
    for _ in 0..8 {
        let batch = match db.lock() {
            Ok(conn) => db::collect_expired_media_blobs(
                &conn, now, cursor.as_ref().map(|(e, t)| (*e, t.as_str())), batch_limit,
            ),
            Err(_) => return,
        };
        if batch.is_empty() {
            *cursor = None;
            break;
        }
        let full_page = batch.len() >= batch_limit;
        if let Some((tok, _, _, exp)) = batch.last() {
            *cursor = Some((*exp, tok.clone()));
        }
        let mut deleted = Vec::with_capacity(batch.len());
        for (tok, tid, path, _) in batch {
            match tokio::fs::remove_file(&path).await {
                Ok(()) => deleted.push((tok, tid)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => deleted.push((tok, tid)),
                Err(_) => {}
            }
        }
        if !deleted.is_empty() {
            if let Ok(conn) = db.lock() {
                db::finalize_deleted_media_blobs(&conn, &deleted);
            }
        }
        if !full_page {
            *cursor = None;
            break;
        }
    }
}

pub(crate) const OAUTH_HEALTH_NS: &str = "oauth_health";
pub(crate) const OAUTH_DEBOUNCE_K: u8 = 2;
pub(crate) const OAUTH_MAX_ALERTS: u8 = 3;
pub(crate) const OAUTH_BASE_BACKOFF_MS: i64 = 6 * 3600 * 1000;
pub(crate) const OAUTH_MAX_BACKOFF_MS: i64 = 24 * 3600 * 1000;

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct OAuthHealthState {
    #[serde(default)]
    pub rev: Option<i64>,
    #[serde(default)]
    pub connected: bool,
    #[serde(default)]
    pub confirmed_healthy: bool,
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub bad: u8,
    #[serde(default)]
    pub good: u8,
    #[serde(default)]
    pub n: u8,
    #[serde(default)]
    pub retry_attempts: u8,
    #[serde(default)]
    pub next_at: i64,
    #[serde(default)]
    pub pending_key: Option<String>,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub enable_send: bool,
    #[serde(default)]
    pub redirect_uri: String,
}

#[derive(Debug, Clone)]
pub(crate) struct OAuthEntryMeta {
    pub rev: Option<i64>,
    pub connected: bool,
    pub enable_send: bool,
    pub redirect_uri: String,
    pub label: String,
}

#[derive(Debug, Clone)]
pub(crate) enum OAuthSignal {
    Healthy(OAuthEntryMeta),
    Unhealthy(OAuthEntryMeta),
    Unconfigured,
    Unknown,
}

#[derive(Debug, Clone)]
pub(crate) struct OAuthObservation {
    pub provider_base: String,
    pub signal: OAuthSignal,
}

impl OAuthHealthState {
    fn apply_meta(&mut self, meta: &OAuthEntryMeta) {
        self.rev = meta.rev;
        self.connected = meta.connected;
        self.enable_send = meta.enable_send;
        self.redirect_uri = meta.redirect_uri.clone();
        self.label = meta.label.clone();
    }
}

pub(crate) fn parse_oauth_reconnect_ref(result_ref: &str) -> Option<(String, Option<i64>, u64)> {
    let rest = result_ref.strip_prefix("oauth-reconnect:")?;
    let (head, gen_s) = rest.rsplit_once(':')?;
    let (provider_base, rev_s) = head.rsplit_once(':')?;
    if !crate::auth::is_valid_oauth_provider_base(provider_base) {
        return None;
    }
    let rev_raw: i64 = rev_s.parse().ok()?;
    let rev = if rev_raw == -1 { None } else if rev_raw >= 0 { Some(rev_raw) } else { return None; };
    Some((provider_base.to_string(), rev, gen_s.parse().ok()?))
}

fn oauth_backoff_ms(ordinal: u8) -> i64 {
    let shift = ordinal.saturating_sub(1).min(4) as u32;
    OAUTH_BASE_BACKOFF_MS.saturating_mul(1i64 << (shift * 2)).min(OAUTH_MAX_BACKOFF_MS)
}

fn reconcile_oauth_pending(conn: &Connection, tenant: &Tenant, st: &mut OAuthHealthState, now: i64) -> rusqlite::Result<()> {
    let Some(ref key) = st.pending_key.clone() else { return Ok(()); };
    struct PendingRow {
        state: String,
        confirmed_at: Option<i64>,
        sent_at: Option<i64>,
        reason: Option<String>,
    }
    let row = conn
        .prepare_cached(
            "SELECT delivery_state, confirmed_at, sent_at, suppression_reason FROM outbox WHERE tenant_id=?1 AND dedupe_key=?2 LIMIT 1",
        )?
        .query_row(params![tenant.id, key], |r| {
            Ok(PendingRow { state: r.get(0)?, confirmed_at: r.get(1)?, sent_at: r.get(2)?, reason: r.get(3)? })
        })
        .optional()?;
    match row.as_ref().map(|r| (r.state.as_str(), r.reason.as_deref())) {
        Some(("accepted" | "delivered" | "unconfirmed", _)) => {
            let delivered_at = row.and_then(|r| r.confirmed_at.or(r.sent_at)).unwrap_or(now);
            st.n = st.n.saturating_add(1).min(OAUTH_MAX_ALERTS);
            st.next_at = delivered_at.saturating_add(oauth_backoff_ms(st.n));
            st.pending_key = None;
            st.retry_attempts = 0;
        }
        Some(("cancelled", _)) => {
            st.n = st.n.saturating_add(1).min(OAUTH_MAX_ALERTS);
            st.next_at = now.saturating_add(oauth_backoff_ms(st.n));
            st.pending_key = None;
            st.retry_attempts = 0;
        }
        Some(("failed" | "suppressed", reason)) => {
            st.pending_key = None;
            if reason != Some("superseded") {
                st.retry_attempts = st.retry_attempts.saturating_add(1);
                st.next_at = now.saturating_add(oauth_backoff_ms(st.retry_attempts));
            }
        }
        Some(("held", reason)) if is_reingest_link_hold("held", reason) => {
            let dest = resolve_proactive_destination(conn, tenant, None, now)?;
            if !matches!(dest, ProactiveDest::Held { .. }) {
                st.pending_key = None;
            }
        }
        Some(_) => {}
        None => {
            st.pending_key = None;
        }
    }
    Ok(())
}

/// Pure hysteresis + bounded geometric renewal-process reducer for one integration account.
/// Returns `Ok(true)` iff a new gated alert row was enqueued. Atomic via SQLite savepoint.
pub(crate) fn step_oauth_health(
    conn: &Connection,
    cfg: &Config,
    tenant: &Tenant,
    obs: &OAuthObservation,
    now: i64,
) -> rusqlite::Result<bool> {
    outbound_gate::with_savepoint(conn, "oauth_health_step", || {
        step_oauth_health_inner(conn, cfg, tenant, obs, now)
    })
}

pub(crate) fn load_or_heal_oauth_health(
    conn: &Connection,
    tenant_id: &str,
    provider_base: &str,
    now: i64,
) -> rusqlite::Result<(Option<OAuthHealthState>, bool)> {
    match db::get_kv_json::<OAuthHealthState>(conn, tenant_id, OAUTH_HEALTH_NS, provider_base) {
        Ok(st) => Ok((st, false)),
        Err(
            rusqlite::Error::FromSqlConversionFailure(..)
            | rusqlite::Error::InvalidColumnType(..)
            | rusqlite::Error::Utf8Error(..),
        ) => {
            eprintln!("[yori] corrupt oauth_health JSON for tenant {tenant_id}; rebuilding monotonic state from outbox history");
            let prefix = format!("oauth-reconnect:{tenant_id}:{provider_base}:");
            let mut stmt = conn.prepare_cached(
                "SELECT dedupe_key FROM outbox WHERE tenant_id=?1 AND substr(dedupe_key, 1, length(?2)) = ?2",
            )?;
            let mut max_gen: u64 = 0;
            let mut max_seq: u64 = 0;
            for item in stmt.query_map(params![tenant_id, prefix], |r| r.get::<_, String>(0))? {
                let key = item?;
                let mut parts = key.rsplitn(3, ':');
                if let (Some(seq_s), Some(gen_s), Some(_)) = (parts.next(), parts.next(), parts.next()) {
                    if let (Ok(g), Ok(s)) = (gen_s.parse::<u64>(), seq_s.parse::<u64>()) {
                        max_gen = max_gen.max(g);
                        max_seq = max_seq.max(s);
                    }
                }
            }
            let healed = OAuthHealthState {
                generation: max_gen.saturating_add(1),
                seq: max_seq,
                ..Default::default()
            };
            db::put_kv_json(conn, tenant_id, OAUTH_HEALTH_NS, provider_base, &healed, now)?;
            Ok((Some(healed), true))
        }
        Err(e) => Err(e),
    }
}

fn step_oauth_health_inner(
    conn: &Connection,
    cfg: &Config,
    tenant: &Tenant,
    obs: &OAuthObservation,
    now: i64,
) -> rusqlite::Result<bool> {
    if matches!(obs.signal, OAuthSignal::Unknown) {
        return Ok(false);
    }
    let mut st: OAuthHealthState = load_or_heal_oauth_health(conn, &tenant.id, &obs.provider_base, now)?
        .0
        .unwrap_or_default();
    reconcile_oauth_pending(conn, tenant, &mut st, now)?;
    let mut enqueued = false;
    match &obs.signal {
        OAuthSignal::Unknown => return Ok(false),
        OAuthSignal::Unconfigured => {
            if st.pending_key.is_some() || st.bad > 0 || st.n > 0 || st.connected || st.confirmed_healthy {
                st.generation = st.generation.saturating_add(1);
            }
            st.connected = false;
            st.confirmed_healthy = false;
            st.bad = 0;
            st.good = 0;
            st.n = 0;
            st.retry_attempts = 0;
            st.next_at = 0;
            st.pending_key = None;
        }
        OAuthSignal::Healthy(meta) => {
            if st.rev != meta.rev {
                st.generation = st.generation.saturating_add(1);
                st.n = 0;
                st.retry_attempts = 0;
                st.next_at = 0;
                st.pending_key = None;
            }
            st.apply_meta(meta);
            st.bad = 0;
            st.good = st.good.saturating_add(1).min(OAUTH_DEBOUNCE_K);
            if st.good >= OAUTH_DEBOUNCE_K {
                st.confirmed_healthy = true;
                st.n = 0;
                st.retry_attempts = 0;
                st.next_at = 0;
                st.pending_key = None;
            }
        }
        OAuthSignal::Unhealthy(meta) => {
            let rev_changed = st.rev != meta.rev;
            let disconnected_edge = !rev_changed && st.confirmed_healthy;
            if rev_changed || disconnected_edge {
                st.generation = st.generation.saturating_add(1);
                st.n = 0;
                st.retry_attempts = 0;
                st.next_at = 0;
                st.pending_key = None;
                st.bad = 0;
            }
            st.apply_meta(meta);
            st.confirmed_healthy = false;
            st.good = 0;
            st.bad = st.bad.saturating_add(1).min(OAUTH_DEBOUNCE_K);
            if st.bad >= OAUTH_DEBOUNCE_K
                && st.pending_key.is_none()
                && st.n < OAUTH_MAX_ALERTS
                && st.retry_attempts < OAUTH_MAX_ALERTS
                && now >= st.next_at
            {
                let seq = st.seq.saturating_add(1);
                let rev_key = st.rev.unwrap_or(-1);
                let dedupe = format!("oauth-reconnect:{}:{}:{}:{}:{}", tenant.id, obs.provider_base, rev_key, st.generation, seq);
                let result_ref = format!("oauth-reconnect:{}:{}:{}", obs.provider_base, rev_key, st.generation);
                let dest = resolve_proactive_destination(conn, tenant, None, now)?;
                let (dest_ch, _) = dest.channel_peer();
                let public_url = db::effective_public_url(tenant, &cfg.public_url);
                let body = crate::api::handoff::format_oauth_reconnect_body(
                    &crate::api::handoff::OAuthReconnectRender {
                        label: &st.label,
                        channel_id: dest_ch,
                        mode: cfg.mode,
                        public_url: &public_url,
                        secret: &cfg.auth_secret,
                        tenant_id: &tenant.id,
                        provider_base: &obs.provider_base,
                        cred_rev: st.rev,
                        enable_send: st.enable_send,
                        redirect_uri: &st.redirect_uri,
                        now,
                    },
                );
                let row = enqueue_for_dest(conn, cfg, tenant, &dest, now, ProactiveItem {
                    thread_id_override: None,
                    category: MessageCategory::Event,
                    dedupe_key: &dedupe,
                    body: &body,
                    media: &[],
                    source_due_at: now,
                    meta: DeliveryMeta { result_ref: Some(&result_ref), ..Default::default() },
                })?;
                st.seq = seq;
                if row.is_some() {
                    st.pending_key = Some(dedupe);
                    enqueued = true;
                }
            }
        }
    }
    db::put_kv_json(conn, &tenant.id, OAUTH_HEALTH_NS, &obs.provider_base, &st, now)?;
    Ok(enqueued)
}

fn classify_oauth_entry(
    base: &str,
    name: &str,
    entry: &Value,
    root_fallback: Option<(Option<bool>, Option<&str>)>,
) -> OAuthObservation {
    let (root_cfg, root_redirect) = root_fallback.unwrap_or((None, None));
    let Some(configured) = entry["configured"].as_bool().or(root_cfg) else {
        return OAuthObservation { provider_base: base.to_string(), signal: OAuthSignal::Unknown };
    };
    if !configured {
        return OAuthObservation { provider_base: base.to_string(), signal: OAuthSignal::Unconfigured };
    }
    let Some(connected) = entry["connected"].as_bool() else {
        return OAuthObservation { provider_base: base.to_string(), signal: OAuthSignal::Unknown };
    };
    let rev = match entry.get("credential_revision") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_i64().filter(|&n| n >= 0) {
            Some(n) => Some(n),
            None => return OAuthObservation { provider_base: base.to_string(), signal: OAuthSignal::Unknown },
        },
    };
    let nr_flag = match entry.get("needs_reconnect") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return OAuthObservation { provider_base: base.to_string(), signal: OAuthSignal::Unknown },
    };
    let auth_err = match entry.get("authorization_error") {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) => !s.trim().is_empty(),
        Some(_) => return OAuthObservation { provider_base: base.to_string(), signal: OAuthSignal::Unknown },
    };
    let needs_reconnect = nr_flag || auth_err;
    let enable_send = crate::auth::oauth_root_provider(base) == "gmail" && entry["send_enabled"].as_bool() == Some(true);
    let redirect_uri = entry["redirect_uri"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .or(root_redirect)
        .unwrap_or_default()
        .to_string();
    let label = match entry["email"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
        Some(email) => format!("{name} ({email})"),
        None => name.to_string(),
    };
    let meta = OAuthEntryMeta { rev, connected, enable_send, redirect_uri, label };
    let signal = if needs_reconnect {
        OAuthSignal::Unhealthy(meta)
    } else if connected {
        OAuthSignal::Healthy(meta)
    } else {
        // Never-connected configured provider (no reconnect/auth error): do not spam.
        OAuthSignal::Unconfigured
    };
    OAuthObservation { provider_base: base.to_string(), signal }
}

pub(crate) async fn poll_tenant_oauth_health(db: &Db, cfg: &Config, tenant: &Tenant, now: i64) {
    let client = KagehaClient::for_tenant(cfg, tenant);
    const PROVIDERS: [(&str, &str); 4] = [
        ("gmail", "Gmail"),
        ("google-calendar", "Google Calendar"),
        ("google-drive", "Google Drive"),
        ("github", "GitHub"),
    ];
    let results = futures_util::future::join_all(PROVIDERS.iter().map(|&(root, name)| {
        let client = &client;
        async move { (root, name, client.integration_status(root).await) }
    }))
    .await;
    for (root, name, res) in results {
        // HTTP errors or malformed payloads are treated as Unknown (`⊥`), preserving counters.
        let Ok(status) = res else { continue };
        if !status.is_object() { continue; }
        let root_obs = classify_oauth_entry(root, name, &status, None);
        let mut obs_list = vec![root_obs];
        let mut seen_gmail_accts: Option<std::collections::HashSet<String>> = None;
        if root == "gmail" {
            let root_cfg = status["configured"].as_bool();
            let root_redirect = status["redirect_uri"].as_str().filter(|s| !s.trim().is_empty());
            if let Some(accts) = status["accounts"].as_array() {
                let mut seen = std::collections::HashSet::with_capacity(accts.len());
                let mut accts_complete = true;
                for acct in accts {
                    if !acct.is_object() {
                        accts_complete = false;
                        continue;
                    }
                    let Some(id) = acct["id"].as_str() else {
                        accts_complete = false;
                        continue;
                    };
                    let base = format!("gmail/accounts/{id}");
                    if !crate::auth::is_valid_oauth_provider_base(&base) {
                        accts_complete = false;
                        continue;
                    }
                    if !seen.insert(base.clone()) {
                        continue;
                    }
                    obs_list.push(classify_oauth_entry(&base, name, acct, Some((root_cfg, root_redirect))));
                }
                if accts_complete {
                    seen_gmail_accts = Some(seen);
                }
            }
        }
        if let Ok(conn) = db.lock() {
            if let Some(ref seen) = seen_gmail_accts {
                match db::list_kv_keys_with_prefix(&conn, &tenant.id, OAUTH_HEALTH_NS, "gmail/accounts/") {
                    Ok(existing) => {
                        for old_base in existing {
                            if !seen.contains(&old_base) {
                                obs_list.push(OAuthObservation { provider_base: old_base, signal: OAuthSignal::Unconfigured });
                            }
                        }
                    }
                    Err(e) => eprintln!("[yori] oauth_health account listing failed for tenant {}: {e}", tenant.id),
                }
            }
            for obs in &obs_list {
                if let Err(e) = step_oauth_health(&conn, cfg, tenant, obs, now) {
                    eprintln!("[yori] oauth_health step failed for tenant {}: {e}", tenant.id);
                }
            }
        }
    }
}

async fn poll_kageha_oauth_health(db: &Db, cfg: &Config) {
    let tenants = match db.lock() {
        Ok(conn) => match db::list_tenants(&conn) {
            Ok(t) => t,
            Err(e) => {
                eprintln!("[yori] oauth_health tenant listing failed: {e}");
                return;
            }
        },
        Err(_) => return,
    };
    let now = db::now_ms();
    use futures_util::StreamExt;
    futures_util::stream::iter(tenants.into_iter().filter(|t| t.status == "active"))
        .for_each_concurrent(4, |t| async move { poll_tenant_oauth_health(db, cfg, &t, now).await }).await;
}

pub fn spawn_proactive_loop(db: Db, cfg: Arc<Config>) {
    let oauth_db = db.clone();
    let oauth_cfg = cfg.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(300));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            poll_kageha_oauth_health(&oauth_db, &oauth_cfg).await;
        }
    });
    tokio::spawn(async move {
        let mut tick: u64 = 0;
        let mut media_cleanup_cursor: Option<(i64, String)> = None;
        loop {
            poll_kageha_schedules(&db, &cfg).await;
            let now = db::now_ms();
            if let Ok(conn) = db.lock() {
                let _ = process_daily_digests(&conn, &cfg, now);
            }
            if tick.is_multiple_of(10) {
                cleanup_expired_media_blobs_async(&db, now, 100, &mut media_cleanup_cursor).await;
            }
            tick = tick.wrapping_add(1);
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integration_tests::{mem_tenant, seed_link_row};
    use serde_json::json;

    fn utc(iso: &str) -> i64 { iso.parse::<Timestamp>().unwrap().as_millisecond() }
    fn mb_item(id: &str, summary: &str, ts_ms: i64) -> Value {
        json!({"id": id, "kind": "morning_brief", "title": "Morning Brief", "summary": summary, "created_at": ts_ms / 1000, "due_at": ts_ms / 1000})
    }

    #[tokio::test]
    async fn schedule_run_attaches_the_deliverables_the_run_left_behind() {
        use axum::{routing::get, Router};
        let app = Router::new().route("/api/sessions/sess-brief/files/workspace/outputs/vocab-brief.pdf", get(|| async { ([("content-type", "application/pdf")], b"%PDF-1.4 brief".to_vec()) }));
        let url = format!("http://{}", crate::integration_tests::spawn_router(app).await);
        let dir = tempfile::tempdir().unwrap();
        let (db, tenant) = mem_tenant(&url, "UTC", 22, 8);
        db::create_thread(&db.lock().unwrap(), "default", "telegram", "42", "sess-brief", "Vocab").unwrap();
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        let now = db::now_ms();
        let item = json!({"id": "turn-brief", "kind": "schedule_run", "title": "Daily Vocab", "summary": "Morning edition ready", "session_id": "sess-brief", "origin_session_id": "sess-brief", "created_at": now - 1000, "due_at": now - 1000, "deliverable_refs": [{"path": "workspace/outputs/vocab-brief.pdf"}]});
        assert!(schedule_run(&db, &cfg, &tenant, &KagehaClient::new(url, "tok"), &item, Some("seconds")).await);

        let media_json: String = db.lock().unwrap().query_row("SELECT media_json FROM outbox WHERE result_ref='turn-brief'", [], |r| r.get(0)).unwrap();
        assert!(media_json.contains("vocab-brief.pdf") && media_json.contains("application/pdf"));
        let staged: Value = serde_json::from_str(&media_json).unwrap();
        assert_eq!((staged.as_array().unwrap().len(), staged[0]["name"].as_str(), staged[0]["kageha_path"].as_str(), staged[0]["explicit"].as_bool()),
            (1, Some("vocab-brief.pdf"), Some("workspace/outputs/vocab-brief.pdf"), Some(true)));
        assert_eq!(std::fs::read(staged[0]["local_path"].as_str().unwrap()).unwrap(), b"%PDF-1.4 brief");
    }

    #[tokio::test]
    async fn schedule_run_without_deliverables_stays_text_only() {
        let dir = tempfile::tempdir().unwrap();
        let (db, tenant) = mem_tenant("http://127.0.0.1:1", "UTC", 22, 8);
        db::create_thread(&db.lock().unwrap(), "default", "telegram", "42", "sess-plain", "Plain").unwrap();
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        let now = db::now_ms();
        let item = json!({"id": "turn-plain", "kind": "schedule_run", "title": "Check", "summary": "Nothing due today", "session_id": "sess-plain", "created_at": now - 1000, "due_at": now - 1000});
        assert!(schedule_run(&db, &cfg, &tenant, &KagehaClient::new("http://127.0.0.1:1", "tok"), &item, Some("seconds")).await);
        assert_eq!(db.lock().unwrap().query_row::<String, _, _>("SELECT media_json FROM outbox WHERE result_ref='turn-plain'", [], |r| r.get(0)).unwrap(), "[]");
    }

    #[test]
    fn overdue_kageha_reminder_emits_honest_missed_notice_instead_of_stale_reminder() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut conn = db.lock().unwrap();
        let noon = utc("2026-07-01T14:00:00Z");
        let due_3h_ago_sec = (noon - 3 * 60 * 60 * 1000) / 1000;
        let overdue = json!({"id": "rem_kageha_1", "kind": "reminder", "title": "Take vitamins", "summary": "Daily multivitamin", "created_at": due_3h_ago_sec, "due_at": due_3h_ago_sec});
        assert_eq!(ingest_kageha_notifications(&mut conn, &Config::from_env(), &tenant, &[overdue], Some("seconds"), noon).unwrap(), vec!["rem_kageha_1"]);
        let (delivery_state, body): (String, String) = conn.query_row("SELECT delivery_state, body FROM outbox WHERE result_ref='rem_kageha_1'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!(delivery_state, "queued");
        assert!(body.starts_with("Missed reminder (was due ") && body.contains("Take vitamins") && body.contains("Daily multivitamin"));
    }

    #[test]
    fn daily_digest_fires_once_per_local_date_when_pending_work_exists() {
        let (db, _) = mem_tenant("http://127.0.0.1:8787", "America/Toronto", 22, 8);
        let conn = db.lock().unwrap();
        let cfg = Config::from_env();
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", []).unwrap();
        let t = db::create_thread(&conn, "default", "telegram", "42", "sess_1", "Topic").unwrap();
        db::update_thread_state(&conn, &t.id, "waiting", Some("question:q_1"), None).unwrap();
        db::upsert_pending_decision(&conn, "default", None, &t.id, "sess_1", None, "approval", "apr_1", "Prep board deck", None, Some(1), None).unwrap();
        let morning = utc("2026-07-01T13:15:00Z"); // 09:15 EDT in Toronto
        assert_eq!(process_daily_digests(&conn, &cfg, morning).unwrap(), 1);
        let body: String = conn.query_row("SELECT body FROM outbox WHERE category='digest'", [], |r| r.get(0)).unwrap();
        assert!(body.contains("1 active topic, 1 pending decision") && body.contains("Prep board deck") && body.contains("Topic") && body.contains("/desk/"), "got: {body}");
        assert_eq!(process_daily_digests(&conn, &cfg, morning + 60_000).unwrap(), 0);

        // External Telegram digest omits ALL loopback URLs (including 127.0.0.2 and uppercase LOCALHOST)
        seed_link_row(&conn, "lnk_tg_dig", "default", "owner", "telegram", "bot", "42", "TG", "active", morning);
        for (idx, url) in ["http://127.0.0.2:4142", "http://LOCALHOST:4142"].into_iter().enumerate() {
            conn.execute("UPDATE tenants SET public_url=?1 WHERE id='default'", [url]).unwrap();
            let day = morning + ((idx as i64) + 1) * 86_400_000;
            assert_eq!(process_daily_digests(&conn, &cfg, day).unwrap(), 1);
            let ext_body: String = conn.query_row("SELECT body FROM outbox WHERE category='digest' ORDER BY created_at DESC LIMIT 1", [], |r| r.get(0)).unwrap();
            assert!(!ext_body.contains("/desk/"), "external digest leaked loopback url {url}: {ext_body}");
        }
    }

    #[test]
    fn ingest_kageha_notifications_delivers_recurring_runs_and_skips_mark_read_when_held() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let base_sec = 1_780_000_000i64;
        let run = |id: &str, body: &str, sec: i64| json!({"id": id, "kind": "schedule_run", "title": "Morning check", "body": body, "created_at": sec, "due_at": sec});
        let ingest = |c: &mut Connection, item, now| ingest_kageha_notifications(c, &cfg, &tenant, &[item], Some("seconds"), now).unwrap();
        assert_eq!(ingest(&mut conn, run("sched_daily_1", "Run 1", base_sec), base_sec * 1000), vec!["sched_daily_1"]);
        assert_eq!(ingest(&mut conn, run("sched_daily_1", "Run 2", base_sec + 86_400), (base_sec + 86_400) * 1000), vec!["sched_daily_1"]);
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox WHERE result_ref='sched_daily_1'", [], |r| r.get(0)).unwrap(), 2);

        // Held destination (revoked preferred link) must NOT mark notification read
        seed_link_row(&conn, "revoked_link_1", &tenant.id, "owner", "telegram", "bot", "999", "TG", "revoked", base_sec * 1000);
        conn.execute("UPDATE verified_channel_links SET revoked_at=?1 WHERE id='revoked_link_1'", [base_sec * 1000]).unwrap();
        conn.execute("INSERT INTO owner_preferences(tenant_id, preferred_link_id, updated_at) VALUES (?1, 'revoked_link_1', ?2) ON CONFLICT(tenant_id) DO UPDATE SET preferred_link_id='revoked_link_1'", params![tenant.id, base_sec * 1000]).unwrap();
        let held_item = run("sched_held_1", "Should stay unread", base_sec);
        assert!(ingest(&mut conn, held_item.clone(), base_sec * 1000).is_empty());

        // Re-verifying releases held notification cleanly to new destination!
        seed_link_row(&conn, "lnk_recovered_1", "default", "owner", "telegram", "bot", "999", "Recovered TG", "active", base_sec * 1000);
        conn.execute("UPDATE owner_preferences SET preferred_link_id='lnk_recovered_1', updated_at=?1 WHERE tenant_id='default'", [base_sec * 1000]).unwrap();
        assert_eq!(ingest(&mut conn, held_item, base_sec * 1000 + 60_000), vec!["sched_held_1"]);
        let (sd_state, ob_state): (String, String) = conn.query_row("SELECT sd.delivery_state, o.delivery_state FROM schedule_deliveries sd JOIN outbox o ON o.id = sd.outbox_id WHERE sd.schedule_id='sched_held_1'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((sd_state.as_str(), ob_state.as_str()), ("queued", "queued"));
    }

    #[test]
    fn normalize_epoch_ms_boundary_and_daily_digest_deferred_not_counted_sent() {
        assert_eq!((normalize_epoch_ms(0, None), normalize_epoch_ms(-5, None)), (0, -5));
        assert_eq!((normalize_epoch_ms(99_999_999_999, None), normalize_epoch_ms(100_000_000_000, None), normalize_epoch_ms(12345, Some("milliseconds"))),
            (99_999_999_999_000, 100_000_000_000, 12345));

        let (db, _) = mem_tenant("http://127.0.0.1:8787", "UTC", 0, 23); // quiet hours 0..23 covers hour 9
        let conn = db.lock().unwrap();
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", []).unwrap();
        let t = db::create_thread(&conn, "default", "telegram", "42", "sess_1", "Topic").unwrap();
        db::update_thread_state(&conn, &t.id, "working", None, None).unwrap();
        assert_eq!(process_daily_digests(&conn, &Config::from_env(), utc("2026-07-01T09:15:00Z")).unwrap(), 0);
    }

    #[test]
    fn proactive_phone_push_strips_markdown_and_preserves_origin_thread() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut conn = db.lock().unwrap();
        let now = utc("2026-07-01T14:00:00Z");
        let thr = db::create_thread(&conn, &tenant.id, "telegram", "77", "sess_orig", "Vocab").unwrap();
        seed_link_row(&conn, "lnk_tg", "default", "owner", "telegram", "bot", "77", "tg:77", "active", now);
        let items = vec![json!({"id":"n_md_1","kind":"schedule_run","title":"Daily Vocab","summary":"**Edition:** today\n- **Word:** lucid","origin_session_id":"sess_orig","due_at":now/1000})];
        assert_eq!(ingest_kageha_notifications(&mut conn, &Config::from_env(), &tenant, &items, Some("seconds"), now).unwrap(), vec!["n_md_1"]);
        let (body, tid): (String, Option<String>) = conn.query_row("SELECT body, thread_id FROM outbox WHERE channel_id='telegram' LIMIT 1", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert!(!body.contains("**") && tid.as_deref() == Some(thr.id.as_str()));
    }

    #[test]
    fn morning_brief_kv_snapshot_silent_ok_and_10min_grace_window() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", []).unwrap();
        let t = db::create_thread(&conn, "default", "desk", "owner", "sess_mb", "Active work").unwrap();
        db::update_thread_state(&conn, &t.id, "working", None, None).unwrap();

        assert_eq!(process_daily_digests(&conn, &cfg, utc("2026-07-01T09:05:00Z")).unwrap(), 0);
        assert_eq!(process_daily_digests(&conn, &cfg, utc("2026-07-01T09:10:00Z")).unwrap(), 1);

        let d2 = utc("2026-07-02T09:02:00Z");
        assert_eq!(ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[mb_item("mb_day2", "## Needs your decision\n- Approve invoice", d2)], Some("seconds"), d2).unwrap(), vec!["mb_day2"]);
        let snap = db::get_morning_brief_snapshot(&conn, "default").unwrap().unwrap();
        assert_eq!((&snap["date_local"], &snap["silent_ok"], &snap["title"]), (&json!("2026-07-02"), &json!(false), &json!("Morning Brief")));
        assert!(snap["body"].as_str().unwrap().contains("Approve invoice"));
        assert_eq!(process_daily_digests(&conn, &cfg, utc("2026-07-02T09:15:00Z")).unwrap(), 0);

        let (d3, d3_15) = (utc("2026-07-03T09:01:00Z"), utc("2026-07-03T09:15:00Z"));
        let outbox_before: i64 = conn.query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap();
        let silent_brief = json!({"id": "mb_day3_silent", "kind": "schedule_run", "job_name": "owner-briefing", "summary": "SILENT_OK", "created_at": d3 / 1000, "due_at": d3 / 1000});
        assert_eq!(ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[silent_brief], Some("seconds"), d3).unwrap(), vec!["mb_day3_silent"]);
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap(), outbox_before);
        let snap3 = db::get_morning_brief_snapshot(&conn, "default").unwrap().unwrap();
        assert_eq!((&snap3["date_local"], &snap3["silent_ok"]), (&json!("2026-07-03"), &json!(true)));
        assert_eq!(process_daily_digests(&conn, &cfg, d3_15).unwrap(), 0);
        assert_eq!(process_daily_digests(&conn, &cfg, utc("2026-07-01T09:15:00Z")).unwrap(), 0);

        let generic_silent = json!({"id": "watch_silent_1", "kind": "web_diff", "status": "silent", "summary": ""});
        assert_eq!(ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[generic_silent], Some("seconds"), d3_15).unwrap(), vec!["watch_silent_1"]);
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap(), outbox_before);
    }

    #[test]
    fn web_diff_watcher_alerts_pass_through_outbound_gate_quiet_hours() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut conn = db.lock().unwrap();
        let quiet_ts = utc("2026-07-04T02:00:00Z");
        let item = json!({"id": "webdiff:abc123def456", "kind": "web_diff", "title": "Price page changed", "summary": "Pro tier changed from $20 to $25", "created_at": quiet_ts / 1000, "due_at": quiet_ts / 1000});
        assert_eq!(ingest_kageha_notifications(&mut conn, &Config::from_env(), &tenant, &[item], Some("seconds"), quiet_ts).unwrap(), vec!["webdiff:abc123def456"]);
        let (cat, reason, next_attempt): (String, Option<String>, i64) = conn.query_row("SELECT category, suppression_reason, next_attempt_at FROM outbox WHERE result_ref='webdiff:abc123def456'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        assert_eq!((cat.as_str(), reason.as_deref()), ("event", Some("quiet_hours")));
        assert!(next_attempt > quiet_ts);
    }

    #[test]
    fn ingest_kageha_silent_runs_records_silent_ok_and_suppresses_daily_digest_fallback() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let conn = db.lock().unwrap();
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", []).unwrap();
        let t = db::create_thread(&conn, "default", "desk", "owner", "sess_sr", "Pending work").unwrap();
        db::update_thread_state(&conn, &t.id, "working", None, None).unwrap();

        let (at_09_00, at_09_15) = (utc("2026-07-07T09:00:00Z"), utc("2026-07-07T09:15:00Z"));
        let silent_runs = vec![
            json!({"id": "sr_other_1", "schedule_id": "watch_prices", "title": "Price watcher", "due_at": at_09_00 / 1000, "due_local": "2026-07-07T09:00:00Z", "status": "silent", "silent": true}),
            json!({"id": "sr_mb_1", "schedule_id": "morning-brief", "title": "Morning Brief", "due_at": at_09_00 / 1000, "due_local": "2026-07-07T09:00:00Z", "status": "silent", "silent": true}),
        ];
        assert_eq!(ingest_kageha_silent_runs(&conn, &tenant, &silent_runs, Some("seconds"), at_09_00).unwrap(), 1);
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap(), 0);
        let snap = db::get_morning_brief_snapshot(&conn, "default").unwrap().unwrap();
        assert_eq!((&snap["id"], &snap["date_local"], &snap["silent_ok"], &snap["delivery_state"]), (&json!("sr_mb_1"), &json!("2026-07-07"), &json!(true), &json!("silent")));
        assert_eq!(process_daily_digests(&conn, &Config::from_env(), at_09_15).unwrap(), 0);
    }

    #[test]
    fn silent_ok_prefix_with_real_alert_is_not_suppressed() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut conn = db.lock().unwrap();
        let now = utc("2026-07-08T09:02:00Z");
        let urgent = mb_item("mb_urgent_prefix", "SILENT_OK — actually here is an urgent flight cancellation", now);
        assert_eq!(ingest_kageha_notifications(&mut conn, &Config::from_env(), &tenant, &[urgent], Some("seconds"), now).unwrap(), vec!["mb_urgent_prefix"]);
        assert!(conn.query_row::<String, _, _>("SELECT body FROM outbox WHERE result_ref='mb_urgent_prefix'", [], |r| r.get(0)).unwrap().contains("urgent flight cancellation"));
        let snap = db::get_morning_brief_snapshot(&conn, "default").unwrap().unwrap();
        assert_eq!(snap["silent_ok"], false);
        assert!(snap["body"].as_str().unwrap().contains("urgent flight cancellation"));
    }

    #[test]
    fn morning_brief_snapshot_is_monotonic_against_older_unread_briefs() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let (today_09_30, today_09_00, yesterday_09_00) = (utc("2026-07-10T09:30:00Z"), utc("2026-07-10T09:00:00Z"), utc("2026-07-09T09:00:00Z"));
        ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[mb_item("mb_today_0930", "Today 09:30 brief", today_09_30)], Some("seconds"), today_09_30).unwrap();
        ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[mb_item("mb_yesterday", "Yesterday brief", yesterday_09_00)], Some("seconds"), today_09_30 + 1000).unwrap();
        ingest_kageha_notifications(&mut conn, &cfg, &tenant, &[mb_item("mb_today_0900", "Earlier today 09:00 brief", today_09_00)], Some("seconds"), today_09_30 + 2000).unwrap();
        let earlier_silent = json!({"id": "sr_today_0900", "schedule_id": "morning-brief", "title": "Morning Brief", "due_at": today_09_00 / 1000, "status": "silent", "silent": true});
        assert_eq!(ingest_kageha_silent_runs(&conn, &tenant, &[earlier_silent], Some("seconds"), today_09_30 + 3000).unwrap(), 0);
        let snap = db::get_morning_brief_snapshot(&conn, "default").unwrap().unwrap();
        assert_eq!((&snap["id"], &snap["date_local"], &snap["due_at"], &snap["body"], &snap["silent_ok"]),
            (&json!("mb_today_0930"), &json!("2026-07-10"), &json!(today_09_30), &json!("Today 09:30 brief"), &json!(false)));
    }

    #[tokio::test]
    async fn held_schedule_notification_never_downloads_or_stages_deliverables() {
        use axum::{routing::get, Router};
        use std::sync::{atomic::{AtomicUsize, Ordering}, Arc};
        let dl_hits = Arc::new(AtomicUsize::new(0));
        let dh = dl_hits.clone();
        let app = Router::new().route("/api/sessions/sess-held/files/workspace/outputs/big.pdf", get(move || {
            let dh = dh.clone();
            async move { dh.fetch_add(1, Ordering::SeqCst); ([("content-type", "application/pdf")], b"%PDF-1.4 big".to_vec()) }
        }));
        let url = format!("http://{}", crate::integration_tests::spawn_router(app).await);
        let dir = tempfile::tempdir().unwrap();
        let (db, tenant) = mem_tenant(&url, "UTC", 22, 8);
        let now = db::now_ms();
        {
            let conn = db.lock().unwrap();
            seed_link_row(&conn, "rev_pref_1", &tenant.id, "owner", "telegram", "bot", "99", "TG", "revoked", now);
            conn.execute("UPDATE verified_channel_links SET revoked_at=?1 WHERE id='rev_pref_1'", [now]).unwrap();
            conn.execute(
                "INSERT INTO owner_preferences(tenant_id, preferred_link_id, updated_at) VALUES (?1, 'rev_pref_1', ?2)
                 ON CONFLICT(tenant_id) DO UPDATE SET preferred_link_id='rev_pref_1'",
                params![tenant.id, now],
            ).unwrap();
        }
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        let item = json!({
            "id": "turn-held-dl", "kind": "schedule_run", "title": "Daily PDF", "summary": "Report ready",
            "session_id": "sess-held", "origin_session_id": "sess-held",
            "created_at": now - 1000, "due_at": now - 1000,
            "deliverable_refs": [{"path": "workspace/outputs/big.pdf"}]
        });
        let client = KagehaClient::new(&url, "tok");
        // Repeated polls while held must make ZERO file downloads and stage ZERO media_blobs!
        assert!(!schedule_run(&db, &cfg, &tenant, &client, &item, Some("milliseconds")).await);
        assert!(!schedule_run(&db, &cfg, &tenant, &client, &item, Some("milliseconds")).await);
        assert_eq!(dl_hits.load(Ordering::SeqCst), 0, "held notification must never download deliverables");
        assert_eq!(db.lock().unwrap().query_row::<i64, _, _>("SELECT COUNT(*) FROM media_blobs", [], |r| r.get(0)).unwrap(), 0);
    }

    #[test]
    fn proactive_multifile_partitions_by_channel_and_enforces_hourly_cap() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 0, 0);
        let mut conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let now = db::now_ms();

        // 1. Telegram proactive notification with text + 3 deliverables -> 4 separate physical outbox rows!
        seed_link_row(&conn, "lnk_tg_multi", &tenant.id, "owner", "telegram", "bot", "42", "TG", "active", now);
        let tg_media: Vec<Value> = (1..=3)
            .map(|i| json!({"token": format!("t{i}"), "name": format!("f{i}.pdf"), "mime_type": "application/pdf", "local_path": format!("/tmp/f{i}.pdf")}))
            .collect();
        let tg_item = json!({"id": "notif_tg_3f", "kind": "schedule_run", "title": "Report", "summary": "3 files ready", "due_at": now / 1000});
        assert!(ingest(&mut conn, &cfg, &tenant, &tg_item, &tg_media, Some("seconds"), now).unwrap().0);
        let tg_rows: i64 = conn.query_row("SELECT COUNT(*) FROM outbox WHERE result_ref='notif_tg_3f' AND channel_id='telegram'", [], |r| r.get(0)).unwrap();
        assert_eq!(tg_rows, 4, "Telegram text + 3 media must enqueue 4 separately gated rows");
        // Claiming respects the rolling 3/hr cap across physical rows (3 claimed, 4th deferred).
        let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(&tenant.id), 10, 3).unwrap();
        assert_eq!(claimed.len(), 3, "rolling 3/hr cap must claim 3 physical parts and defer the 4th");
        for (i, row) in claimed.iter().enumerate() {
            assert!(outbound_gate::mark_accepted(&conn, row, Some(&format!("tg_msg_{i}"))).unwrap());
        }
        let fourth = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(&tenant.id), 10, 3).unwrap();
        assert!(fourth.is_empty(), "rolling 3/hr cap must defer the 4th physical Telegram part");
        let reason: Option<String> = conn.query_row(
            "SELECT suppression_reason FROM outbox WHERE result_ref='notif_tg_3f' AND delivery_state='queued'",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(reason.as_deref(), Some("proactive_hourly_cap"));

        // 2. Email proactive notification with 7 deliverables -> 2 rows (6 + 1), zero dropped files!
        seed_link_row(&conn, "lnk_em_multi", &tenant.id, "owner", "email", "yori@test", "me@test", "Email", "active", now);
        conn.execute("INSERT INTO owner_preferences(tenant_id, preferred_link_id, updated_at) VALUES (?1, 'lnk_em_multi', ?2) ON CONFLICT(tenant_id) DO UPDATE SET preferred_link_id='lnk_em_multi'", params![tenant.id, now]).unwrap();
        let em_media: Vec<Value> = (1..=7)
            .map(|i| json!({"token": format!("e{i}"), "name": format!("doc{i}.pdf"), "mime_type": "application/pdf", "local_path": format!("/tmp/doc{i}.pdf")}))
            .collect();
        let em_item = json!({"id": "notif_em_7f", "kind": "schedule_run", "title": "Packet", "summary": "7 files", "due_at": now / 1000});
        assert!(ingest(&mut conn, &cfg, &tenant, &em_item, &em_media, Some("seconds"), now).unwrap().0);
        let mut s = conn.prepare("SELECT media_json FROM outbox WHERE result_ref='notif_em_7f' ORDER BY part_index ASC").unwrap();
        let lens: Vec<usize> = s.query_map([], |r| {
            let v: Value = serde_json::from_str(&r.get::<_, String>(0)?).unwrap();
            Ok(v.as_array().unwrap().len())
        }).unwrap().map(Result::unwrap).collect();
        assert_eq!(lens, vec![6, 1], "Email 7 deliverables must split into 6 + 1 without dropping file 7");
    }

    #[tokio::test]
    async fn web_push_and_url_only_media_and_non_starving_cleanup_cursor() {
        let (db, tenant) = mem_tenant("http://127.0.0.1:8787", "UTC", 0, 0);
        let cfg = Config::from_env();
        let now = db::now_ms();

        // 1. Web Push with 2 files -> strictly 1 outbox row, non-empty payload, and Desk message persisted on accept.
        {
            let mut conn = db.lock().unwrap();
            seed_link_row(&conn, "lnk_wp", &tenant.id, "owner", "web_push", "wp", "sub_1", "Browser", "active", now);
            conn.execute(
                "INSERT INTO owner_preferences(tenant_id, preferred_link_id, updated_at) VALUES (?1, 'lnk_wp', ?2)
                 ON CONFLICT(tenant_id) DO UPDATE SET preferred_link_id='lnk_wp'",
                params![tenant.id, now],
            ).unwrap();
            let files = vec![
                json!({"token": "wp1", "name": "a.pdf", "mime_type": "application/pdf", "local_path": "/tmp/a.pdf"}),
                json!({"token": "wp2", "name": "b.png", "mime_type": "image/png", "local_path": "/tmp/b.png"}),
            ];
            let wp_item = json!({"id": "notif_wp_2f", "kind": "schedule_run", "title": "Brief", "summary": "Charts ready", "due_at": now / 1000});
            assert!(ingest(&mut conn, &cfg, &tenant, &wp_item, &files, Some("seconds"), now).unwrap().0);
            let wp_rows: i64 = conn.query_row("SELECT COUNT(*) FROM outbox WHERE result_ref='notif_wp_2f' AND channel_id='web_push'", [], |r| r.get(0)).unwrap();
            assert_eq!(wp_rows, 1, "Web Push with files must enqueue strictly 1 row (zero blank pushes)");
            let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("web_push"), Some(&tenant.id), 10, 3).unwrap();
            assert_eq!(claimed.len(), 1);
            let payload: Value = serde_json::from_slice(&crate::channels::web_push::build_push_payload_bytes_for_test(&claimed[0])).unwrap();
            assert!(payload["body"].as_str().unwrap_or("").contains("Personal Desk"), "push body: {payload}");
            assert!(outbound_gate::mark_accepted(&conn, &claimed[0], Some("wp_rcpt_1")).unwrap());
            let desk_media: String = conn.query_row(
                "SELECT media_json FROM messages WHERE id=(SELECT message_id FROM outbox WHERE id=?1)",
                [&claimed[0].id], |r| r.get(0),
            ).unwrap();
            assert!(desk_media.contains("wp1") && desk_media.contains("wp2"), "Desk message must attach Web Push files: {desk_media}");

            // 2. Email & mac_imessage URL-only media converts into body links (never silently dropped or no-op rows).
            for (lid, ch, peer) in [("lnk_em_url", "email", "u@example.com"), ("lnk_mac_url", "mac_imessage", "+15550001111")] {
                seed_link_row(&conn, lid, &tenant.id, "owner", ch, "acct", peer, ch, "active", now);
                conn.execute("UPDATE owner_preferences SET preferred_link_id=?1 WHERE tenant_id=?2", params![lid, tenant.id]).unwrap();
                let url_media = vec![json!({"url": "https://files.example.com/report.pdf", "name": "report.pdf"})];
                let item = json!({"id": format!("notif_{ch}_url"), "kind": "schedule_run", "title": "URL", "summary": "See file", "due_at": now / 1000});
                assert!(ingest(&mut conn, &cfg, &tenant, &item, &url_media, Some("seconds"), now).unwrap().0);
                let (cnt, body, mjson): (i64, String, String) = conn.query_row(
                    "SELECT COUNT(*), MIN(body), MIN(media_json) FROM outbox WHERE result_ref=?1",
                    [format!("notif_{ch}_url")], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                ).unwrap();
                assert_eq!(cnt, 1, "{ch} URL-only deliverable must fold into the text row");
                assert!(body.contains("https://files.example.com/report.pdf"), "{ch} body missing URL: {body}");
                assert_eq!(mjson, "[]", "{ch} must not keep unattachable URL-only media row");
            }
        }

        // 3. Persistent cleanup cursor advances past undeletable directory entries instead of starving later rows.
        let dir = tempfile::tempdir().unwrap();
        let blocked_dir = dir.path().join("cannot_unlink_dir");
        std::fs::create_dir_all(blocked_dir.join("nested")).unwrap();
        let deletable = dir.path().join("deletable.bin");
        std::fs::write(&deletable, b"old").unwrap();
        {
            let conn = db.lock().unwrap();
            for i in 0..9 {
                conn.execute(
                    "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at, ephemeral)
                     VALUES (?1, 'default', 'd', 'application/octet-stream', ?2, 1, ?3, 0)",
                    params![format!("blk_{i:02}"), blocked_dir.to_string_lossy().as_ref(), now - 10_000 + i],
                ).unwrap();
            }
            conn.execute(
                "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at, ephemeral)
                 VALUES ('del_99', 'default', 'ok.bin', 'application/octet-stream', ?1, 3, ?2, 0)",
                params![deletable.to_string_lossy().as_ref(), now - 5_000],
            ).unwrap();
        }
        let mut cursor = None;
        // batch_limit=1 -> 8 pages per tick visit blk_00..blk_07 on tick 1, then tick 2 MUST reach del_99!
        cleanup_expired_media_blobs_async(&db, now, 1, &mut cursor).await;
        assert!(cursor.is_some(), "cursor must preserve progress when bounded sweep hits page cap");
        assert!(deletable.exists());
        cleanup_expired_media_blobs_async(&db, now, 1, &mut cursor).await;
        assert!(!deletable.exists(), "persistent cursor must reach later expired files without starvation");
        assert!(cursor.is_none(), "cursor resets cleanly once sweep reaches end of expired rows");
    }

    #[test]
    fn oauth_health_hysteresis_multi_account_backoff_and_gate_refresh() {
        let now = utc("2027-01-01T18:00:00Z"); // 18:00 UTC (awake under 22-08 quiet hours)
        let (db, tenant) = mem_tenant("http://127.0.0.1:9", "UTC", 22, 8);
        let mut cfg = Config::from_env();
        cfg.public_url = "https://yori.example.com".into();
        let cb = "https://yori.example.com/api/integrations/gmail/callback";
        let conn = db.lock().unwrap();
        seed_link_row(&conn, "lnk_o50", "default", "owner", "telegram", "bot", "42", "TG", "active", now);

        let mk = |base: &str, rev: i64, connected: bool, bad: bool| OAuthObservation {
            provider_base: base.into(),
            signal: {
                let meta = OAuthEntryMeta {
                    rev: Some(rev), connected, enable_send: false,
                    redirect_uri: cb.into(), label: format!("Gmail ({base})"),
                };
                if bad { OAuthSignal::Unhealthy(meta) } else { OAuthSignal::Healthy(meta) }
            },
        };

        // 6) Hysteresis: bad -> healthy -> bad does NOT alert; bad -> unknown (skipped) -> bad alerts ONCE!
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), now).unwrap());
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, true, false), now + 60_000).unwrap());
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), now + 120_000).unwrap());
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &OAuthObservation { provider_base: "gmail".into(), signal: OAuthSignal::Unknown }, now + 150_000).unwrap());
        assert!(step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), now + 180_000).unwrap());

        // Independent secondary Gmail account tracks its own episode!
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail/accounts/gmail-sec1", 5, false, true), now + 180_000).unwrap());
        assert!(step_oauth_health(&conn, &cfg, &tenant, &mk("gmail/accounts/gmail-sec1", 5, false, true), now + 240_000).unwrap());

        // 7) Geometric backoff: 0h, 6h, 30h, then N_max=3 ceiling!
        let mark_state_key = |k: &str, state: &str, rank: i64, ts: i64| {
            conn.execute("UPDATE outbox SET delivery_state='sending', status='sending', fence=2 WHERE dedupe_key=?1", params![k]).unwrap();
            conn.execute(
                "UPDATE outbox SET delivery_state=?1, status=?1, sent_at=?2, fence=?3 WHERE dedupe_key=?4",
                params![state, ts, rank, k],
            ).unwrap();
        };
        let t1 = now + 180_000;
        let k1 = "oauth-reconnect:default:gmail:10:1:1";
        mark_state_key(k1, "accepted", 6, t1);
        // P1-3 regression: a SINGLE healthy poll MUST NOT reset alert budget/backoff!
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, true, false), t1 + 3600 * 1000).unwrap());
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), t1 + 2 * 3600 * 1000).unwrap());
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), t1 + 5 * 3600 * 1000).unwrap());
        assert!(step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), t1 + 6 * 3600 * 1000).unwrap());
        // Mark alert #2 as ambiguous `unconfirmed` -> MUST reserve budget and wait +24h (total 30h)!
        let t2 = t1 + 6 * 3600 * 1000;
        mark_state_key("oauth-reconnect:default:gmail:10:1:2", "unconfirmed", 5, t2);
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), t2 + 23 * 3600 * 1000).unwrap());
        assert!(step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), t2 + 24 * 3600 * 1000).unwrap());
        // Mark alert #3 delivered -> ceiling N_max=3 reached, stays silent even after +48h!
        let t3 = t2 + 24 * 3600 * 1000;
        mark_state_key("oauth-reconnect:default:gmail:10:1:3", "accepted", 6, t3);
        assert!(!step_oauth_health(&conn, &cfg, &tenant, &mk("gmail", 10, false, true), t3 + 48 * 3600 * 1000).unwrap());
        // Structured reconnect_required notification MUST also deduplicate during backoff / exhausted budget!
        let dup_exhausted = json!({
            "id": "notif_dup_ex", "kind": "monitor", "title": "email watch stopped",
            "summary": "OAuth needs reconnect", "provider": "gmail", "reason": "reconnect_required",
            "created_at": t3 + 48 * 3600 * 1000, "due_at": t3 + 48 * 3600 * 1000
        });
        drop(conn);
        let mut guard_ex = db.lock().unwrap();
        let (mr_ex, cons_ex) = ingest(&mut guard_ex, &cfg, &tenant, &dup_exhausted, &[], None, t3 + 48 * 3600 * 1000).unwrap();
        assert!(mr_ex && !cons_ex, "exhausted episode must deduplicate structured reconnect_required notification");
        // Recovery (2 healthy obs) resets budget; same-revision disconnect bumps generation and alerts again!
        assert!(!step_oauth_health(&guard_ex, &cfg, &tenant, &mk("gmail", 10, true, false), t3 + 49 * 3600 * 1000).unwrap());
        assert!(!step_oauth_health(&guard_ex, &cfg, &tenant, &mk("gmail", 10, true, false), t3 + 50 * 3600 * 1000).unwrap());
        assert!(!step_oauth_health(&guard_ex, &cfg, &tenant, &mk("gmail", 10, false, true), t3 + 51 * 3600 * 1000).unwrap());
        assert!(step_oauth_health(&guard_ex, &cfg, &tenant, &mk("gmail", 10, false, true), t3 + 52 * 3600 * 1000).unwrap());
        // Unconfigured preserves generation & seq; subsequent alert uses new monotonic seq!
        assert!(!step_oauth_health(&guard_ex, &cfg, &tenant, &OAuthObservation { provider_base: "gmail".into(), signal: OAuthSignal::Unconfigured }, t3 + 53 * 3600 * 1000).unwrap());
        let st_unconf: OAuthHealthState = db::get_kv_json(&guard_ex, "default", OAUTH_HEALTH_NS, "gmail").unwrap().unwrap();
        assert!(st_unconf.generation >= 3 && st_unconf.seq >= 4, "Unconfigured must preserve monotonic generation & seq: {st_unconf:?}");
        // Failed alert clears pending_key and uses monotonic seq + backoff so renewal never stalls on dedupe conflict!
        let k4 = "oauth-reconnect:default:gmail:10:2:4";
        guard_ex.execute("UPDATE outbox SET delivery_state='sending', status='sending', fence=2 WHERE dedupe_key=?1", params![k4]).unwrap();
        guard_ex.execute("UPDATE outbox SET delivery_state='failed', status='failed', fence=7 WHERE dedupe_key=?1", params![k4]).unwrap();
        assert!(!step_oauth_health(&guard_ex, &cfg, &tenant, &mk("gmail", 10, false, true), t3 + 54 * 3600 * 1000).unwrap());
        assert!(step_oauth_health(&guard_ex, &cfg, &tenant, &mk("gmail", 10, false, true), t3 + 61 * 3600 * 1000).unwrap());
        drop(guard_ex);

        // 8) Structured Kageha `reconnect_required` watch notification deduplicates while episode pending,
        //    and quiet-hours oauth-reconnect row NEVER coalesces as carrier OR sibling!
        let mut c2 = db::open_memory().unwrap();
        let t_night = utc("2027-01-01T23:00:00Z"); // quiet hours!
        let mut guard = c2.lock().unwrap();
        let tn = db::ensure_default_tenant(&guard, "http://127.0.0.1:9", "", "UTC", 22, 8).unwrap();
        seed_link_row(&guard, "lnk_q50", "default", "owner", "telegram", "bot", "42", "TG", "active", t_night);
        assert!(!step_oauth_health(&guard, &cfg, &tn, &mk("gmail", 2, false, true), t_night).unwrap());
        assert!(step_oauth_health(&guard, &cfg, &tn, &mk("gmail", 2, false, true), t_night + 60_000).unwrap());
        // Seed an ordinary quiet-hours Event row alongside the oauth-reconnect row in the EXACT same (channel, account, peer, link) scope!
        let ev_meta = DeliveryMeta { provider_account: "bot", destination_link_id: Some("lnk_q50"), ..Default::default() };
        let req_ev = outbound_gate::OutboundRequest {
            tenant: &tn, channel_id: "telegram", peer_id: "42", thread_id: None,
            category: MessageCategory::Event, dedupe_key: Some("ev_sibling_51"),
            body: "Unrelated calendar reminder", media: &[], source_due_at: Some(t_night), proactive_cap_per_hour: 3,
        };
        let ev_row = outbound_gate::enqueue_gated_with_meta(&guard, &req_ev, &ev_meta, t_night).unwrap().unwrap();
        let dup_item = json!({
            "id": "notif_dup_50", "kind": "monitor", "title": "email watch stopped",
            "summary": "OAuth needs reconnect", "provider": "gmail", "reason": "reconnect_required",
            "created_at": t_night + 60_000, "due_at": t_night + 60_000
        });
        let (mark_read, consumed) = ingest(&mut guard, &cfg, &tn, &dup_item, &[], None, t_night + 60_000).unwrap();
        assert!(mark_read && !consumed, "structured reconnect_required notification must deduplicate without double-enqueue");

        // Morning dispatch: prove BOTH coalescing directions are blocked!
        // (a) Older ordinary Event carrier MUST NOT coalesce newer oauth-reconnect sibling.
        let cur_now = db::now_ms();
        let _ = guard.execute("UPDATE tenants SET quiet_start=23, quiet_end=23 WHERE id='default'", []);
        let tn_awake = db::get_tenant(&guard, "default").unwrap().unwrap();
        let _ = guard.execute(
            "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason='quiet_hours', next_attempt_at=?1, source_due_at=?2, created_at=?2, fence=1 WHERE id=?3",
            params![cur_now - 1_000, cur_now - 1_000, ev_row.id],
        );
        let _ = guard.execute(
            "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason='quiet_hours', next_attempt_at=?1, source_due_at=?2, created_at=?3, fence=1 WHERE dedupe_key='oauth-reconnect:default:gmail:2:1:1'",
            params![cur_now - 500, cur_now - 1_000, cur_now - 500],
        );
        let first_claimed = outbound_gate::claim_batch_with_cfg(&guard, &cfg, 3, 3).unwrap();
        assert_eq!(first_claimed.len(), 2, "ordinary carrier must claim individually without coalescing oauth-reconnect sibling");
        assert_eq!(first_claimed[0].id, ev_row.id);
        assert_eq!(first_claimed[0].body, "Unrelated calendar reminder", "ordinary carrier must not coalesce oauth-reconnect sibling");
        let oauth_row = &first_claimed[1];
        assert_eq!(oauth_row.dedupe_key.as_deref(), Some("oauth-reconnect:default:gmail:2:1:1"));
        let url_tok = oauth_row.body.split("/connect/").nth(1).unwrap().split_whitespace().next().unwrap();
        let verified = crate::auth::verify_oauth_reconnect_token(&cfg.auth_secret, url_tok, cur_now + 10 * 60 * 1000).expect("dispatch-time refreshed link must be fresh after overnight quiet-hours hold");
        assert_eq!(verified.provider_base, "gmail");
        assert_eq!(verified.expected_cred_rev, 2);
        let _ = guard.execute("UPDATE outbox SET delivery_state='accepted', status='accepted', sent_at=?1, fence=6 WHERE id IN (?2, ?3)", params![cur_now, ev_row.id, oauth_row.id]);

        // (b) Older oauth-reconnect carrier MUST NOT coalesce newer ordinary Event sibling.
        let t_rec = cur_now + 7 * 3600 * 1000;
        assert!(step_oauth_health(&guard, &cfg, &tn_awake, &mk("gmail", 2, false, true), t_rec).unwrap());
        let req_ev2 = outbound_gate::OutboundRequest {
            tenant: &tn_awake, channel_id: "telegram", peer_id: "42", thread_id: None,
            category: MessageCategory::Event, dedupe_key: Some("ev_after_oauth_51"),
            body: "Second unrelated calendar alert", media: &[], source_due_at: Some(cur_now - 500), proactive_cap_per_hour: 3,
        };
        let ev_row2 = outbound_gate::enqueue_gated_with_meta(&guard, &req_ev2, &ev_meta, t_rec + 10_000).unwrap().unwrap();
        let _ = guard.execute(
            "UPDATE outbox SET suppression_reason='quiet_hours', next_attempt_at=?1, source_due_at=?2, created_at=?2 WHERE dedupe_key='oauth-reconnect:default:gmail:2:1:2'",
            params![cur_now - 500, cur_now - 1_000],
        );
        let _ = guard.execute(
            "UPDATE outbox SET suppression_reason='quiet_hours', next_attempt_at=?1, source_due_at=?2, created_at=?2 WHERE id=?3",
            params![cur_now - 500, cur_now - 500, ev_row2.id],
        );
        let second_claimed = outbound_gate::claim_batch_with_cfg(&guard, &cfg, 3, 3).unwrap();
        assert_eq!(second_claimed.len(), 2, "oauth-reconnect carrier must claim individually without coalescing unrelated sibling");
        assert_eq!(second_claimed[0].dedupe_key.as_deref(), Some("oauth-reconnect:default:gmail:2:1:2"));
        assert!(!second_claimed[0].body.contains("Second unrelated"), "oauth carrier must not bundle unrelated sibling");
        assert_eq!(second_claimed[1].id, ev_row2.id);
        assert_eq!(second_claimed[1].body, "Second unrelated calendar alert", "sibling after oauth-reconnect carrier must remain intact");

        // Recovery during hold suppresses obsolete queued alert cleanly.
        let _ = guard.execute("UPDATE outbox SET delivery_state='accepted', status='accepted', sent_at=?1, fence=6 WHERE id IN (?2, ?3)", params![t_rec, second_claimed[0].id, ev_row2.id]);
        let t_rec2 = t_rec + 25 * 3600 * 1000;
        assert!(step_oauth_health(&guard, &cfg, &tn_awake, &mk("gmail", 2, false, true), t_rec2).unwrap());
        let _ = guard.execute("UPDATE outbox SET next_attempt_at=?1, source_due_at=?1 WHERE dedupe_key='oauth-reconnect:default:gmail:2:1:3'", params![cur_now - 1_000]);
        assert!(!step_oauth_health(&guard, &cfg, &tn_awake, &mk("gmail", 2, true, false), t_rec2 + 1000).unwrap());
        let sup = outbound_gate::claim_batch_with_cfg(&guard, &cfg, 3, 3).unwrap();
        assert!(sup.is_empty(), "recovered episode must suppress obsolete queued oauth-reconnect alert");

        // 9) Link-held alert does NOT suppress Kageha reconnect_required notification and recovers when link is restored!
        let mut c3 = db::open_memory().unwrap();
        let mut g3 = c3.lock().unwrap();
        let tn3 = db::ensure_default_tenant(&g3, "http://127.0.0.1:9", "", "UTC", 22, 8).unwrap();
        seed_link_row(&g3, "lnk_rev_51", "default", "owner", "telegram", "bot", "42", "TG", "revoked", now);
        assert!(!step_oauth_health(&g3, &cfg, &tn3, &mk("github", 3, false, true), now).unwrap());
        assert!(step_oauth_health(&g3, &cfg, &tn3, &mk("github", 3, false, true), now + 60_000).unwrap());
        let gh_notif = json!({
            "id": "notif_gh_51", "kind": "monitor", "title": "github watch stopped",
            "summary": "OAuth needs reconnect", "provider": "github", "reason": "reconnect_required",
            "created_at": now + 60_000, "due_at": now + 60_000
        });
        let (mr_gh, _) = ingest(&mut g3, &cfg, &tn3, &gh_notif, &[], None, now + 60_000).unwrap();
        assert!(!mr_gh, "link-held reconnect alert must keep Kageha notification unread");
        // Restore active verified link -> next unhealthy step immediately re-enqueues!
        g3.execute("UPDATE verified_channel_links SET status='active' WHERE id='lnk_rev_51'", []).unwrap();
        assert!(step_oauth_health(&g3, &cfg, &tn3, &mk("github", 3, false, true), now + 120_000).unwrap());

        // 10) OAuth reconnect and coalescing regressions:
        // (a) connected=true && needs_reconnect=true MUST be claimed & delivered (never suppressed by st.connected!).
        let mut c4 = db::open_memory().unwrap();
        let g4 = c4.lock().unwrap();
        let tn4 = db::ensure_default_tenant(&g4, "http://127.0.0.1:9", "", "UTC", 23, 23).unwrap();
        seed_link_row(&g4, "lnk_c52", "default", "owner", "telegram", "bot", "42", "TG", "active", now);
        assert!(!step_oauth_health(&g4, &cfg, &tn4, &mk("gmail", 9, true, true), cur_now - 60_000).unwrap());
        assert!(step_oauth_health(&g4, &cfg, &tn4, &mk("gmail", 9, true, true), cur_now - 1_000).unwrap());
        let claimed_conn_bad = outbound_gate::claim_batch_with_cfg(&g4, &cfg, 3, 3).unwrap();
        assert_eq!(claimed_conn_bad.len(), 1, "connected=true && needs_reconnect=true must deliver alert");
        assert!(claimed_conn_bad[0].body.contains("/connect/"));

        // (b) Malformed classification inputs return Unknown (preserving episode state).
        assert!(matches!(classify_oauth_entry("gmail", "Gmail", &json!({"configured": true, "connected": false, "needs_reconnect": "yes"}), None).signal, OAuthSignal::Unknown));
        assert!(matches!(classify_oauth_entry("gmail", "Gmail", &json!({"configured": true, "connected": false, "credential_revision": -5}), None).signal, OAuthSignal::Unknown));
        assert!(matches!(classify_oauth_entry("gmail", "Gmail", &json!({"configured": true, "connected": false, "authorization_error": 123}), None).signal, OAuthSignal::Unknown));

        // (c) Healthy poll at a new revision resets exhausted budget & bumps generation.
        let mut c5 = db::open_memory().unwrap();
        let mut g5 = c5.lock().unwrap();
        let tn5 = db::ensure_default_tenant(&g5, "http://127.0.0.1:9", "", "UTC", 23, 23).unwrap();
        seed_link_row(&g5, "lnk_r52", "default", "owner", "telegram", "bot", "42", "TG", "active", now);
        db::put_kv_json(&g5, "default", OAUTH_HEALTH_NS, "gmail", &OAuthHealthState {
            rev: Some(1), generation: 1, seq: 3, bad: 0, n: OAUTH_MAX_ALERTS, next_at: cur_now + 86_400_000, ..Default::default()
        }, cur_now).unwrap();
        // Failed alert with n==0 must NOT be deduplicated away by reconnect_required throttle (it enqueues -> consumed == true)!
        db::put_kv_json(&g5, "default", OAUTH_HEALTH_NS, "github", &OAuthHealthState {
            rev: Some(1), generation: 1, seq: 1, bad: 2, n: 0, retry_attempts: 1, next_at: cur_now + 3_600_000, ..Default::default()
        }, cur_now).unwrap();
        let (_, cons_n0) = ingest(&mut g5, &cfg, &tn5, &gh_notif, &[], None, cur_now).unwrap();
        assert!(cons_n0, "failed alert with n==0 must not be suppressed by reconnect_required backoff dedup");
        // Single healthy poll (bad=0, confirmed_healthy=false) with n>0 && now<next_at MUST still deduplicate!
        db::put_kv_json(&g5, "default", OAUTH_HEALTH_NS, "github", &OAuthHealthState {
            rev: Some(1), generation: 1, seq: 1, bad: 0, good: 1, confirmed_healthy: false, n: 1, next_at: cur_now + 3_600_000, ..Default::default()
        }, cur_now).unwrap();
        let gh_notif2 = json!({
            "id": "notif_gh_52b", "kind": "monitor", "title": "github watch stopped",
            "summary": "OAuth needs reconnect", "provider": "github", "reason": "reconnect_required",
            "created_at": cur_now, "due_at": cur_now
        });
        let (mr_n1, cons_n1) = ingest(&mut g5, &cfg, &tn5, &gh_notif2, &[], None, cur_now).unwrap();
        assert!(mr_n1 && !cons_n1, "n>0 inside backoff after single healthy poll must still deduplicate");
        assert!(!step_oauth_health(&g5, &cfg, &tn5, &mk("gmail", 2, true, false), cur_now).unwrap());
        let st_new_rev: OAuthHealthState = db::get_kv_json(&g5, "default", OAUTH_HEALTH_NS, "gmail").unwrap().unwrap();
        assert_eq!((st_new_rev.n, st_new_rev.generation), (0, 2), "new revision on Healthy must reset budget & bump generation");

        // 11) OAuth health recovery and redaction regressions:
        // (a) Corrupt oauth_health JSON heals monotonic gen/seq from outbox history, suppresses obsolete row,
        //     and successfully enqueues & claims a replacement alert at the SAME revision!
        let mut c6 = db::open_memory().unwrap();
        let g6 = c6.lock().unwrap();
        let tn6 = db::ensure_default_tenant(&g6, "http://127.0.0.1:9", "", "UTC", 23, 23).unwrap();
        seed_link_row(&g6, "lnk_h53", "default", "owner", "telegram", "bot", "42", "TG", "active", now);
        assert!(!step_oauth_health(&g6, &cfg, &tn6, &mk("gmail", 9, false, true), cur_now - 60_000).unwrap());
        assert!(step_oauth_health(&g6, &cfg, &tn6, &mk("gmail", 9, false, true), cur_now - 1_000).unwrap());
        // Corrupt the stored KV row.
        g6.execute("UPDATE kv_state SET val_text='{corrupt' WHERE tenant_id='default' AND ns='oauth_health' AND k='gmail'", []).unwrap();
        assert!(outbound_gate::claim_batch_with_cfg(&g6, &cfg, 3, 3).unwrap().is_empty(), "corrupt row must be suppressed without wedging FIFO");
        let healed: OAuthHealthState = db::get_kv_json(&g6, "default", OAUTH_HEALTH_NS, "gmail").unwrap().unwrap();
        assert!(healed.generation >= 2 && healed.seq >= 1, "healed state must advance monotonic gen/seq: {healed:?}");
        assert!(!step_oauth_health(&g6, &cfg, &tn6, &mk("gmail", 9, false, true), cur_now - 2_000).unwrap());
        assert!(step_oauth_health(&g6, &cfg, &tn6, &mk("gmail", 9, false, true), cur_now - 500).unwrap());
        let replaced = outbound_gate::claim_batch_with_cfg(&g6, &cfg, 3, 3).unwrap();
        assert_eq!(replaced.len(), 1, "replacement alert after corrupt-state heal must claim cleanly");
        assert!(replaced[0].dedupe_key.as_deref() != Some("oauth-reconnect:default:gmail:9:1:1"));

        // (b) Web Push oauth-reconnect alert MUST create a durable Desk message on mark_accepted!
        let wp_req = outbound_gate::OutboundRequest {
            tenant: &tn6, channel_id: "web_push", peer_id: "sub_53", thread_id: None,
            category: MessageCategory::Event, dedupe_key: Some("oauth-reconnect:default:github:1:1:1"),
            body: "GitHub needs to be reconnected. Open Yori Desk → Connections.", media: &[],
            source_due_at: Some(cur_now), proactive_cap_per_hour: 3,
        };
        let wp_row = outbound_gate::enqueue_gated_with_meta(&g6, &wp_req, &DeliveryMeta::default(), cur_now).unwrap().unwrap();
        g6.execute("UPDATE outbox SET delivery_state='sending', status='sending', fence=2 WHERE id=?1", [&wp_row.id]).unwrap();
        let mut wp_sending = wp_row.clone();
        wp_sending.delivery_state = "sending".into();
        wp_sending.fence = 2;
        assert!(outbound_gate::mark_accepted(&g6, &wp_sending, Some("wp-rcpt-53")).unwrap());
        let desk_msgs: i64 = g6.query_row("SELECT COUNT(*) FROM messages WHERE channel_id='desk' AND body LIKE 'GitHub needs to be reconnected%'", [], |r| r.get(0)).unwrap();
        assert_eq!(desk_msgs, 1, "web_push oauth-reconnect alert must record a durable Desk message");

        // (c) BLOB corruption in kv_state.val_text heals cleanly & unblocks subsequent queued FIFO message!
        let mut c7 = db::open_memory().unwrap();
        let g7 = c7.lock().unwrap();
        let tn7 = db::ensure_default_tenant(&g7, "http://127.0.0.1:9", "", "UTC", 23, 23).unwrap();
        seed_link_row(&g7, "lnk_b54", "default", "owner", "telegram", "bot", "42", "TG", "active", now);
        assert!(!step_oauth_health(&g7, &cfg, &tn7, &mk("gmail", 4, false, true), cur_now - 60_000).unwrap());
        assert!(step_oauth_health(&g7, &cfg, &tn7, &mk("gmail", 4, false, true), cur_now - 5_000).unwrap());
        let follow_req = outbound_gate::OutboundRequest {
            tenant: &tn7, channel_id: "telegram", peer_id: "42", thread_id: None,
            category: MessageCategory::Event, dedupe_key: Some("ev_after_blob_54"),
            body: "Unblocked event after BLOB heal", media: &[], source_due_at: Some(cur_now - 1_000), proactive_cap_per_hour: 3,
        };
        let follow_meta = DeliveryMeta { provider_account: "bot", destination_link_id: Some("lnk_b54"), ..Default::default() };
        outbound_gate::enqueue_gated_with_meta(&g7, &follow_req, &follow_meta, cur_now - 1_000).unwrap().unwrap();
        g7.execute("UPDATE kv_state SET val_text=X'DEADBEEF' WHERE tenant_id='default' AND ns='oauth_health' AND k='gmail'", []).unwrap();
        let unblocked = outbound_gate::claim_batch_with_cfg(&g7, &cfg, 3, 3).unwrap();
        assert_eq!(unblocked.len(), 1, "BLOB corruption must heal & unblock subsequent FIFO message");
        assert_eq!(unblocked[0].body, "Unblocked event after BLOB heal");

        drop(g7);
        drop(g6);
        drop(g5);
        drop(g4);
        drop(g3);
        drop(guard);
        let _ = (&mut c2, &mut c3, &mut c4, &mut c5, &mut c6, &mut c7);
    }

    #[test]
    fn morning_brief_and_daily_digest_anchor_receipt_ledger() {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let cfg = Config::from_env();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:9", "", "UTC", 22, 8).unwrap();
        let mut tenant = tenant;
        tenant.digest_hour = Some(9);
        conn.execute("UPDATE tenants SET digest_hour=9 WHERE id='default'", []).unwrap();
        let thr = db::create_thread(&conn, "default", "desk", "owner", "s_anc", "Vendor follow-up").unwrap();
        db::update_thread_state(&conn, &thr.id, "working", None, Some("t_anc")).unwrap();
        let morning = utc("2026-07-02T09:15:00Z");

        // Empty ledger omits anchor line.
        assert!(ledger_anchor_json(&conn, "default").is_none());
        assert_eq!(process_daily_digests(&conn, &cfg, morning).unwrap(), 1);
        let body_empty: String = conn.query_row("SELECT body FROM outbox ORDER BY created_at DESC LIMIT 1", [], |r| r.get(0)).unwrap();
        assert!(!body_empty.contains("Ledger anchor:"));

        // Non-empty ledger embeds exact seq + 12-hex head hash in both digest body & morning_brief_snapshot.
        conn.execute("DELETE FROM outbox", []).unwrap();
        let (_seq, head_bytes) = db::append_receipt_ledger(&conn, "default", "outbox.accepted", "ob_1", &[b"{}"], morning).unwrap();
        let head = hex::encode(head_bytes);
        let anchor = ledger_anchor_json(&conn, "default").expect("expected ledger anchor");
        assert_eq!(anchor["status"], "consistent");
        assert_eq!(anchor["entries"], 1);
        assert_eq!(anchor["short_hash"], &head[..12]);
        let line = ledger_anchor_line(&anchor).unwrap();
        assert_eq!(line, format!("Ledger anchor: seq #1 · {}", &head[..12]));
        assert_eq!(process_daily_digests(&conn, &cfg, morning).unwrap(), 1);
        let body_anchored: String = conn.query_row("SELECT body FROM outbox ORDER BY created_at DESC LIMIT 1", [], |r| r.get(0)).unwrap();
        assert!(body_anchored.contains(&line), "digest must include external ledger anchor: {body_anchored}");
        let snap = morning_brief_snapshot("mb_1", "2026-07-02".into(), "Morning Brief", "Summary", morning, morning, false, "queued", None, Some(&anchor));
        assert_eq!(snap["ledger_anchor"]["short_hash"], &head[..12]);
    }
}
