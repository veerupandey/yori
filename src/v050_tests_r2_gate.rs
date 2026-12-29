use crate::channels;
use crate::config::Config;
use crate::db::{self, Tenant, DEFAULT_TENANT};
use crate::integration_tests::{spawn_router, spawn_yori};
use crate::outbound_gate::{self, DeliveryMeta, MessageCategory, OutboundRequest, DECISION_FRESH_MS};
use crate::proactive;
use crate::router::{self, ChannelQueues};
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn active_quiet_window(now: i64) -> (u8, u8) {
    let hr = outbound_gate::local_hour(now, "UTC");
    (hr, (hr + 2) % 24)
}

fn insert_tenant(conn: &Connection, id: &str, quiet_start: u8, quiet_end: u8, now: i64) -> Tenant {
    conn.execute(
        "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
         VALUES (?1, ?1, 'http://127.0.0.1:1', '', 'UTC', ?2, ?3, ?4)",
        params![id, i64::from(quiet_start), i64::from(quiet_end), now],
    )
    .unwrap();
    db::get_tenant(conn, id).unwrap().unwrap()
}

fn insert_verified_link(
    conn: &Connection,
    link_id: &str,
    tenant_id: &str,
    (channel_id, provider_account, peer_id): (&str, &str, &str),
    status: &str,
    now: i64,
) {
    conn.execute(
        "INSERT INTO verified_channel_links(
            id, tenant_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?1, ?6, ?7, ?7)",
        params![link_id, tenant_id, channel_id, provider_account, peer_id, status, now],
    )
    .unwrap();
}

fn enqueue_event_with_link(
    conn: &Connection,
    tenant: &Tenant,
    (channel_id, peer_id, provider_account): (&str, &str, &str),
    destination_link_id: Option<&str>,
    dedupe_key: &str,
    body: &str,
    now: i64,
) -> db::OutboxRow {
    outbound_gate::enqueue_gated_with_meta(
        conn,
        &OutboundRequest {
            tenant,
            channel_id,
            peer_id,
            thread_id: None,
            category: MessageCategory::Event,
            dedupe_key: Some(dedupe_key),
            body,
            media: &[],
            source_due_at: Some(now - 5_000),
            proactive_cap_per_hour: 3,
        },
        &DeliveryMeta {
            destination_link_id,
            provider_account,
            ..Default::default()
        },
        now,
    )
    .unwrap()
    .unwrap()
}

#[test]
fn coalescing_isolates_peers_channels_tenants_accounts_and_destination_links() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);
    let tenant_a = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", qs, qe).unwrap();
    let tenant_b = insert_tenant(&conn, "tenant-iso", qs, qe, now);

    insert_verified_link(&conn, "lnk_a1", DEFAULT_TENANT, ("telegram", "bot_a", "peer_a"), "active", now);
    insert_verified_link(&conn, "lnk_revoked", DEFAULT_TENANT, ("telegram", "bot_a", "peer_a"), "revoked", now - 10_000);
    insert_verified_link(&conn, "lnk_bot_b", DEFAULT_TENANT, ("telegram", "bot_b", "peer_a"), "active", now);
    insert_verified_link(&conn, "lnk_peer_b", DEFAULT_TENANT, ("telegram", "bot_a", "peer_b"), "active", now);

    // Matching pair on (default, telegram, peer_a, bot_a, Some("lnk_a1")) -> MUST coalesce (2 updates).
    let c1 = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_a", "bot_a"), Some("lnk_a1"), "iso:1", "Match alpha", now);
    let c2 = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_a", "bot_a"), Some("lnk_a1"), "iso:2", "Match beta", now + 1);

    // Isolation axes that MUST NEVER merge into c1:
    // 1. Different destination_link_id (None vs Some("lnk_a1"), and Some("lnk_revoked") vs Some("lnk_a1"))
    let diff_link_none = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_a", "bot_a"), None, "iso:link_none", "Unlinked legacy row", now + 2);
    let diff_link_rev = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_a", "bot_a"), Some("lnk_revoked"), "iso:link_rev", "Old revoked link row", now + 3);
    // 2. Different provider_account ("bot_b" vs "bot_a")
    let diff_acct = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_a", "bot_b"), Some("lnk_bot_b"), "iso:acct", "Second bot account", now + 4);
    // 3. Different peer_id ("peer_b" vs "peer_a")
    let diff_peer = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_b", "bot_a"), Some("lnk_peer_b"), "iso:peer", "Other peer update", now + 5);
    // 4. Different channel_id ("desk" vs "telegram")
    let diff_chan = enqueue_event_with_link(&conn, &tenant_a, ("desk", "peer_a", ""), None, "iso:chan", "Desk channel update", now + 6);
    // 5. Different tenant_id ("tenant-iso" vs "default", identical channel/peer/link)
    let diff_tenant = enqueue_event_with_link(&conn, &tenant_b, ("desk", "peer_a", ""), None, "iso:tenant", "Tenant B secret update", now + 7);

    for r in [&c1, &c2, &diff_link_none, &diff_link_rev, &diff_acct, &diff_peer, &diff_chan, &diff_tenant] {
        assert_eq!(r.suppression_reason.as_deref(), Some("quiet_hours"));
    }

    // End quiet hours for both tenants and mark all rows due.
    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();

    // Claim with high limit; note telegram has 3/hr proactive cap per tenant, so check telegram + desk + tenant-iso cleanly.
    let tg_claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    let carrier = tg_claimed.iter().find(|r| r.id == c1.id).expect("carrier c1 should be claimed");
    assert_eq!(
        carrier.body,
        "While you were quiet (2 updates):\n• Match alpha\n• Match beta",
        "carrier must ONLY merge c2 and exclude every mismatched boundary"
    );

    let c2_reason: Option<String> = conn.query_row("SELECT suppression_reason FROM outbox WHERE id=?1", [&c2.id], |r| r.get(0)).unwrap();
    assert_eq!(c2_reason.as_deref(), Some(format!("coalesced_into:{}", c1.id).as_str()));

    // Revoked link row must be fail-closed held, NEVER merged into lnk_a1!
    let (rev_state, rev_reason): (String, Option<String>) = conn
        .query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [&diff_link_rev.id], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(rev_state, "held");
    assert_eq!(rev_reason.as_deref(), Some("link_revoked_or_expired"));

    // Single deferred events on distinct destination_link_id / provider_account / peer stay unbundled!
    for (single_id, expected_body) in [
        (&diff_link_none.id, "Unlinked legacy row"),
        (&diff_acct.id, "Second bot account"),
        (&diff_peer.id, "Other peer update"),
    ] {
        if let Some(claimed_row) = tg_claimed.iter().find(|r| &r.id == single_id) {
            assert_eq!(claimed_row.body, expected_body, "single deferred event must stay unbundled");
        } else {
            // Capped at 3 in-flight on telegram; clear in-flight policy count by resetting sending rows & claim remaining.
            let body_in_db: String = conn.query_row("SELECT body FROM outbox WHERE id=?1", [single_id], |r| r.get(0)).unwrap();
            assert_eq!(body_in_db, expected_body);
        }
    }

    let desk_a = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    assert_eq!(desk_a.len(), 1);
    assert_eq!(desk_a[0].id, diff_chan.id);
    assert_eq!(desk_a[0].body, "Desk channel update");

    let desk_b = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some("tenant-iso"), 10, 3).unwrap();
    assert_eq!(desk_b.len(), 1);
    assert_eq!(desk_b[0].id, diff_tenant.id);
    assert_eq!(desk_b[0].body, "Tenant B secret update");
}

#[test]
fn coalescing_never_bundles_fresh_events_media_events_reminders_or_digests() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);

    // 1. Fresh (non-deferred) events NEVER bundle with a deferred event or with each other.
    let t_fresh = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", qs, qe).unwrap();
    let def_ev = enqueue_event_with_link(&conn, &t_fresh, ("desk", "owner", ""), None, "fr:def", "Deferred overnight", now - 30);
    assert_eq!(def_ev.suppression_reason.as_deref(), Some("quiet_hours"));

    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE id=?1", [&def_ev.id]).unwrap();
    let t_fresh_awake = db::get_tenant(&conn, DEFAULT_TENANT).unwrap().unwrap();
    let fresh_1 = enqueue_event_with_link(&conn, &t_fresh_awake, ("desk", "owner", ""), None, "fr:1", "Live event one", now - 20);
    let fresh_2 = enqueue_event_with_link(&conn, &t_fresh_awake, ("desk", "owner", ""), None, "fr:2", "Live event two", now - 10);
    assert_eq!(fresh_1.suppression_reason, None);
    assert_eq!(fresh_2.suppression_reason, None);

    let claimed_fresh = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    assert_eq!(claimed_fresh.len(), 3, "deferred single + 2 fresh events must all claim separately");
    for r in &claimed_fresh {
        assert!(!r.body.starts_with("While you were quiet"), "unexpected bundle: {}", r.body);
    }

    // 2. Media events (media_json != "[]") NEVER bundle as carrier or sibling.
    let t_media = insert_tenant(&conn, "tenant-media", qs, qe, now);
    let media_item = [json!({"token": "fil_1", "mime_type": "image/png"})];
    for (k, b) in [("med:1", "Screenshot 1"), ("med:2", "Screenshot 2")] {
        let row = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &t_media,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Event,
                dedupe_key: Some(k),
                body: b,
                media: &media_item,
                source_due_at: Some(now - 1_000),
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
        assert_eq!(row.suppression_reason.as_deref(), Some("quiet_hours"));
    }
    let plain_with_media = enqueue_event_with_link(&conn, &t_media, ("desk", "owner", ""), None, "med:plain", "Plain text event", now + 5);
    assert_eq!(plain_with_media.suppression_reason.as_deref(), Some("quiet_hours"));

    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='tenant-media'", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE tenant_id='tenant-media'", []).unwrap();
    let claimed_media = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some("tenant-media"), 10, 3).unwrap();
    assert_eq!(claimed_media.len(), 3, "media events and single plain event must never bundle");
    for r in &claimed_media {
        assert!(!r.body.starts_with("While you were quiet"), "media bundle leak: {}", r.body);
    }

    // 3. Reminders and Digests NEVER bundle (with Events or among themselves).
    let t_cats = insert_tenant(&conn, "tenant-cats", qs, qe, now);
    for (cat, key, body) in [
        (MessageCategory::Event, "cat:ev", "Deferred event"),
        (MessageCategory::Reminder, "cat:rem1", "Reminder: Pay rent"),
        (MessageCategory::Digest, "cat:dig1", "Morning Brief:\n2 meetings"),
    ] {
        let row = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &t_cats,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: cat,
                dedupe_key: Some(key),
                body,
                media: &[],
                source_due_at: Some(now - 1_000),
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
        assert_eq!(row.suppression_reason.as_deref(), Some("quiet_hours"));
    }
    let t_rem_pair = insert_tenant(&conn, "tenant-rems", qs, qe, now);
    for (cat, key, body) in [
        (MessageCategory::Reminder, "rp:1", "Reminder: Dentist"),
        (MessageCategory::Reminder, "rp:2", "Reminder: Pharmacy"),
        (MessageCategory::Digest, "rp:3", "Digest: Summary"),
    ] {
        outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &t_rem_pair,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: cat,
                dedupe_key: Some(key),
                body,
                media: &[],
                source_due_at: Some(now - 1_000),
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
    }

    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id IN ('tenant-cats','tenant-rems')", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE tenant_id IN ('tenant-cats','tenant-rems')", []).unwrap();

    for tid in ["tenant-cats", "tenant-rems"] {
        let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some(tid), 10, 3).unwrap();
        assert_eq!(claimed.len(), 3, "tenant {tid}");
        for r in &claimed {
            assert!(!r.body.starts_with("While you were quiet"), "non-event bundled in {tid}: {}", r.body);
        }
    }
}

#[test]
fn coalesced_carrier_retry_keeps_siblings_suppressed_and_prefix_guard_blocks_rebundling() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", qs, qe).unwrap();
    insert_verified_link(&conn, "lnk_retry", DEFAULT_TENANT, ("telegram", "bot1", "42"), "active", now);

    let e1 = enqueue_event_with_link(&conn, &tenant, ("telegram", "42", "bot1"), Some("lnk_retry"), "rt:1", "Alert one", now);
    let e2 = enqueue_event_with_link(&conn, &tenant, ("telegram", "42", "bot1"), Some("lnk_retry"), "rt:2", "Alert two", now + 1);
    let e3 = enqueue_event_with_link(&conn, &tenant, ("telegram", "42", "bot1"), Some("lnk_retry"), "rt:3", "Alert three", now + 2);

    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();

    let first_claim = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 5, 3).unwrap();
    assert_eq!(first_claim.len(), 1);
    let carrier = &first_claim[0];
    assert_eq!(carrier.id, e1.id);
    let expected_bundle = "While you were quiet (3 updates):\n• Alert one\n• Alert two\n• Alert three";
    assert_eq!(carrier.body, expected_bundle);

    // Transient failure on attempt 1 -> carrier requeues, siblings MUST stay suppressed!
    assert!(outbound_gate::mark_retry_or_fail_fenced(&conn, carrier, 1, "502 bad gateway").unwrap());

    let (c_state, c_reason, c_next): (String, Option<String>, i64) = conn
        .query_row(
            "SELECT delivery_state, suppression_reason, next_attempt_at FROM outbox WHERE id=?1",
            [&carrier.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(c_state, "queued");
    assert_eq!(c_reason, None);
    assert!(c_next > now);

    let expected_marker = format!("coalesced_into:{}", carrier.id);
    for sib_id in [&e2.id, &e3.id] {
        let (s_state, s_reason): (String, Option<String>) = conn
            .query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [sib_id], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(s_state, "suppressed");
        assert_eq!(s_reason.as_deref(), Some(expected_marker.as_str()));
    }

    // Add a newly deferred event e4 AND force carrier's suppression_reason='proactive_hourly_cap'
    // (as happens if carrier hits hourly cap on retry) so the `While you were quiet` prefix guard
    // is the exact invariant preventing double-bundling!
    let awake_tenant = db::get_tenant(&conn, DEFAULT_TENANT).unwrap().unwrap();
    let e4 = outbound_gate::enqueue_gated_with_meta(
        &conn,
        &OutboundRequest {
            tenant: &awake_tenant,
            channel_id: "telegram",
            peer_id: "42",
            thread_id: None,
            category: MessageCategory::Event,
            dedupe_key: Some("rt:4"),
            body: "Alert four after retry",
            media: &[],
            source_due_at: Some(now),
            proactive_cap_per_hour: 0, // force proactive_hourly_cap deferral
        },
        &DeliveryMeta {
            destination_link_id: Some("lnk_retry"),
            provider_account: "bot1",
            ..Default::default()
        },
        now + 100,
    )
    .unwrap()
    .unwrap();
    assert_eq!(e4.suppression_reason.as_deref(), Some("proactive_hourly_cap"));
    conn.execute(
        "UPDATE outbox SET suppression_reason='proactive_hourly_cap', next_attempt_at=0 WHERE id IN (?1, ?2)",
        params![carrier.id, e4.id],
    )
    .unwrap();

    let retry_claim = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 1, 3).unwrap();
    assert_eq!(retry_claim.len(), 1);
    assert_eq!(retry_claim[0].id, carrier.id);
    assert_eq!(retry_claim[0].attempts, 2);
    assert_eq!(
        retry_claim[0].body, expected_bundle,
        "While you were quiet prefix guard must block re-bundling on retry"
    );

    let e4_state: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&e4.id], |r| r.get(0)).unwrap();
    assert_eq!(e4_state, "queued", "new deferred event must not be absorbed into already-bundled carrier");
}

#[test]
fn coalesced_carrier_exhausted_retries_marks_carrier_and_all_siblings_failed() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", qs, qe).unwrap();
    insert_verified_link(&conn, "lnk_fail5", DEFAULT_TENANT, ("telegram", "bot1", "77"), "active", now);

    let mut ids = Vec::new();
    for i in 1..=3 {
        let row = enqueue_event_with_link(
            &conn, &tenant, ("telegram", "77", "bot1"), Some("lnk_fail5"),
            &format!("f5:{i}"), &format!("Failing event #{i}"), now + i,
        );
        conn.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES ('default', ?1, ?2, 0, ?3, 'queued')",
            params![format!("sched_f5_{i}"), now + i, row.id],
        )
        .unwrap();
        ids.push(row.id);
    }

    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();

    let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 5, 3).unwrap();
    assert_eq!(claimed.len(), 1);
    let carrier_id = &claimed[0].id;
    assert_eq!(carrier_id, &ids[0]);

    // Exhaust retries (attempts=5) -> carrier AND all coalesced siblings must settle to failed!
    assert!(outbound_gate::mark_retry_or_fail_fenced(&conn, &claimed[0], 5, "permanent 403 forbidden").unwrap());

    for id in &ids {
        let (d_state, leg_status, sd_state, att_outcome): (String, String, String, String) = conn
            .query_row(
                "SELECT o.delivery_state, o.status, sd.delivery_state,
                        (SELECT outcome FROM delivery_attempts WHERE outbox_id=o.id ORDER BY attempt_no DESC LIMIT 1)
                 FROM outbox o JOIN schedule_deliveries sd ON sd.outbox_id = o.id
                 WHERE o.id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(d_state, "failed", "row {id}");
        assert_eq!(leg_status, "failed", "row {id}");
        assert_eq!(sd_state, "failed", "schedule_deliveries for {id}");
        assert_eq!(att_outcome, "failed", "delivery_attempts for {id}");
    }
}

#[test]
fn reconcile_orphaned_sending_mirrors_unconfirmed_to_siblings_and_hold_unsuppresses_siblings() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", qs, qe).unwrap();
    insert_verified_link(&conn, "lnk_orph", DEFAULT_TENANT, ("telegram", "bot1", "88"), "active", now);
    insert_verified_link(&conn, "lnk_hold", DEFAULT_TENANT, ("telegram", "bot1", "89"), "active", now);

    // Part A: Crash while external carrier is in `sending` -> reconcile_orphaned_sending marks carrier AND siblings `unconfirmed`.
    let o1 = enqueue_event_with_link(&conn, &tenant, ("telegram", "88", "bot1"), Some("lnk_orph"), "orph:1", "Orphan carrier", now);
    let o2 = enqueue_event_with_link(&conn, &tenant, ("telegram", "88", "bot1"), Some("lnk_orph"), "orph:2", "Orphan sibling A", now + 1);
    let o3 = enqueue_event_with_link(&conn, &tenant, ("telegram", "88", "bot1"), Some("lnk_orph"), "orph:3", "Orphan sibling B", now + 2);

    // Part B: hold_outbox_row on carrier un-suppresses siblings back to `queued` so they are never lost.
    let h1 = enqueue_event_with_link(&conn, &tenant, ("telegram", "89", "bot1"), Some("lnk_hold"), "hold:1", "Held carrier", now + 10);
    let h2 = enqueue_event_with_link(&conn, &tenant, ("telegram", "89", "bot1"), Some("lnk_hold"), "hold:2", "Rescued sibling A", now + 11);
    let h3 = enqueue_event_with_link(&conn, &tenant, ("telegram", "89", "bot1"), Some("lnk_hold"), "hold:3", "Rescued sibling B", now + 12);

    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();

    let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    assert_eq!(claimed.len(), 2, "one bundled carrier per peer");
    let claim_ts = db::now_ms();

    // First settle Part B via hold_outbox_row before reconciling stale sending rows.
    outbound_gate::hold_outbox_row(&conn, &h1.id, "link_revoked_or_expired").unwrap();
    let (h1_state, h1_reason): (String, Option<String>) = conn
        .query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE id=?1", [&h1.id], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(h1_state, "held");
    assert_eq!(h1_reason.as_deref(), Some("link_revoked_or_expired"));

    for (sib_id, orig_body) in [(&h2.id, "Rescued sibling A"), (&h3.id, "Rescued sibling B")] {
        let (st, leg, reason, body): (String, String, Option<String>, String) = conn
            .query_row(
                "SELECT delivery_state, status, suppression_reason, body FROM outbox WHERE id=?1",
                [sib_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(st, "queued", "sibling {sib_id} must be un-suppressed back to queued");
        assert_eq!(leg, "queued");
        assert_eq!(reason.as_deref(), Some("quiet_hours"));
        assert_eq!(body, orig_body, "sibling body must remain intact");
    }

    // Now reconcile orphaned `sending` carrier o1 -> o1, o2, and o3 MUST all become `unconfirmed`.
    let reconciled = outbound_gate::reconcile_orphaned_sending(&conn, claim_ts + 600_000, claim_ts + 1_000).unwrap();
    assert_eq!(reconciled, 1);

    let expected_sib_marker = format!("coalesced_into:{}", o1.id);
    for id in [&o1.id, &o2.id, &o3.id] {
        let (st, leg, reason): (String, String, Option<String>) = conn
            .query_row(
                "SELECT delivery_state, status, suppression_reason FROM outbox WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(st, "unconfirmed", "row {id} must mirror unconfirmed");
        assert_eq!(leg, "unconfirmed", "row {id} legacy status");
        let want_reason = if id == &o1.id { "interrupted_during_send" } else { expected_sib_marker.as_str() };
        assert_eq!(reason.as_deref(), Some(want_reason), "row {id} reason");
    }
    // Late receipt reconciliation on carrier o1 settles o1 AND its unconfirmed siblings o2, o3!
    let o1_claimed = claimed.iter().find(|r| r.id == o1.id).unwrap();
    assert!(outbound_gate::mark_accepted(&conn, o1_claimed, Some("late_rcpt_1")).unwrap());
    for id in [&o1.id, &o2.id, &o3.id] {
        let st: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [id], |r| r.get(0)).unwrap();
        assert_eq!(st, "accepted", "late receipt must settle {id}");
    }
}

#[tokio::test]
async fn claim_validated_excludes_superseded_sibling_from_coalesced_bundle() {
    let validate_calls = Arc::new(AtomicUsize::new(0));
    let vc = validate_calls.clone();
    let db = db::open_memory().unwrap();
    let db_probe = db.clone();

    let mock = Router::new().route(
        "/api/notifications/validate",
        post(move |Json(body): Json<Value>| {
            let vc = vc.clone();
            let probe = db_probe.clone();
            async move {
                // Must NEVER hold the SQLite mutex across /api/notifications/validate HTTP I/O!
                assert!(probe.try_lock().is_ok(), "SQLite lock held across Kageha HTTP validation");
                vc.fetch_add(1, Ordering::SeqCst);
                let out: Vec<Value> = body["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|it| {
                        let id = it["id"].as_str().unwrap_or("");
                        let disp = if id == "n_superseded" { "superseded" } else { "valid" };
                        json!({ "id": id, "disposition": disp })
                    })
                    .collect();
                Json(json!({ "items": out }))
            }
        }),
    );
    let mock_addr = spawn_router(mock).await;

    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);
    {
        let mut conn = db.lock().unwrap();
        let tenant = db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", qs, qe).unwrap();
        let mut cfg = Config::from_env();
        cfg.proactive_cap_per_hour = 3;

        let items = vec![
            json!({
                "id": "n_carrier",
                "kind": "owner_notify",
                "body": "Carrier flight watch active",
                "responsibility_id": "resp_travel",
                "responsibility_revision": 1,
                "created_at": now - 3_000,
                "expires_at": now + 300_000
            }),
            json!({
                "id": "n_superseded",
                "kind": "owner_notify",
                "body": "STALE SUPERSEDED FARE $990",
                "responsibility_id": "resp_travel",
                "responsibility_revision": 2,
                "created_at": now - 2_000,
                "expires_at": now + 300_000
            }),
            json!({
                "id": "n_valid_sib",
                "kind": "owner_notify",
                "body": "Fresh nonstop fare $610",
                "responsibility_id": "resp_travel",
                "responsibility_revision": 3,
                "created_at": now - 1_000,
                "expires_at": now + 300_000
            }),
        ];
        let ingested = proactive::ingest_kageha_notifications(&mut conn, &cfg, &tenant, &items, Some("milliseconds"), now).unwrap();
        assert_eq!(ingested.len(), 3);

        conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
        conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
    }

    let claimed = outbound_gate::claim_validated(&db, 8, 3, false, None).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(validate_calls.load(Ordering::SeqCst), 1);

    let carrier = &claimed[0];
    assert_eq!(
        carrier.body,
        "While you were quiet (2 updates):\n• Carrier flight watch active\n• Fresh nonstop fare $610",
        "superseded sibling MUST NOT be merged into carrier bundle"
    );
    assert!(!carrier.body.contains("STALE SUPERSEDED"));

    {
        let conn = db.lock().unwrap();
        let (valid_sib_state, valid_sib_reason): (String, Option<String>) = conn
            .query_row(
                "SELECT delivery_state, suppression_reason FROM outbox WHERE result_ref='n_valid_sib'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(valid_sib_state, "suppressed");
        assert_eq!(valid_sib_reason.as_deref(), Some(format!("coalesced_into:{}", carrier.id).as_str()));

        // Complete carrier so head-of-line advances, then verify n_superseded is suppressed as `superseded`.
        outbound_gate::mark_accepted(&conn, carrier, Some("desk_rcpt_1")).unwrap();
    }

    let follow_up = outbound_gate::claim_validated(&db, 8, 3, false, None).await.unwrap();
    assert!(follow_up.is_empty(), "superseded row must never be claimed for delivery");
    let (sup_state, sup_reason): (String, Option<String>) = db
        .lock()
        .unwrap()
        .query_row(
            "SELECT delivery_state, suppression_reason FROM outbox WHERE result_ref='n_superseded'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(sup_state, "suppressed");
    assert_eq!(sup_reason.as_deref(), Some("superseded"));
}

#[test]
fn decision_quiet_hours_thread_none_fallback_and_desk_always_allows() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", qs, qe).unwrap();
    let other_tenant = insert_tenant(&conn, "tenant-fresh-other", qs, qe, now);
    insert_verified_link(&conn, "lnk_dec", DEFAULT_TENANT, ("telegram", "bot1", "55"), "active", now);

    // 1. `desk` channel ALWAYS allows decisions in quiet hours, even with zero threads or stale threads.
    let desk_apr = outbound_gate::enqueue_gated(
        &conn,
        &OutboundRequest {
            tenant: &tenant,
            channel_id: "desk",
            peer_id: "owner",
            thread_id: None,
            category: MessageCategory::Approval,
            dedupe_key: Some("approval_r:default:1:apr_desk_qh"),
            body: "Approval needed on Desk",
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: 3,
        },
        now,
    )
    .unwrap()
    .unwrap();
    assert_eq!(desk_apr.delivery_state, "queued");
    assert_eq!(desk_apr.suppression_reason, None);
    assert_eq!(desk_apr.next_attempt_at, now);

    // 2. External channel + `thread_id: None` during quiet hours with NO tenant threads -> defers!
    //    (Even if a DIFFERENT tenant has a brand-new active thread right now!)
    let other_thr = db::create_thread(&conn, &other_tenant.id, "telegram", "99", "sess_other", "Other").unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now, other_thr.id]).unwrap();

    let cold_none = outbound_gate::enqueue_gated_with_meta(
        &conn,
        &OutboundRequest {
            tenant: &tenant,
            channel_id: "telegram",
            peer_id: "55",
            thread_id: None,
            category: MessageCategory::Approval,
            dedupe_key: Some("approval_r:default:1:apr_none_cold"),
            body: "Cold approval without thread_id",
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: 3,
        },
        &DeliveryMeta { destination_link_id: Some("lnk_dec"), provider_account: "bot1", ..Default::default() },
        now,
    )
    .unwrap()
    .unwrap();
    assert_eq!(cold_none.suppression_reason.as_deref(), Some("quiet_hours_decision"));
    assert_eq!(cold_none.next_attempt_at, now + 15 * 60 * 1000);

    // 3. Tenant threads exist, but latest `last_owner_at` is >20m stale (20m + 1ms) -> still defers!
    let t_ancient = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "55", "sess_anc", "Ancient").unwrap();
    let t_latest = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_lat", "Latest").unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - 3 * 3_600_000, t_ancient.id]).unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - DECISION_FRESH_MS - 1, t_latest.id]).unwrap();

    let stale_none = outbound_gate::enqueue_gated_with_meta(
        &conn,
        &OutboundRequest {
            tenant: &tenant,
            channel_id: "telegram",
            peer_id: "55",
            thread_id: None,
            category: MessageCategory::Question,
            dedupe_key: Some("q:default:q_none_stale"),
            body: "Clarifying question (>20m stale)",
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: 3,
        },
        &DeliveryMeta { destination_link_id: Some("lnk_dec"), provider_account: "bot1", ..Default::default() },
        now,
    )
    .unwrap()
    .unwrap();
    assert_eq!(stale_none.suppression_reason.as_deref(), Some("quiet_hours_decision"));

    // 4. Tenant's latest `threads.last_owner_at` is fresh (exact <=20m boundary: `now - DECISION_FRESH_MS`) -> allows live!
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - DECISION_FRESH_MS, t_latest.id]).unwrap();
    let fresh_none = outbound_gate::enqueue_gated_with_meta(
        &conn,
        &OutboundRequest {
            tenant: &tenant,
            channel_id: "telegram",
            peer_id: "55",
            thread_id: None,
            category: MessageCategory::Question,
            dedupe_key: Some("q:default:q_none_fresh"),
            body: "Clarifying question (<=20m fresh)",
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: 3,
        },
        &DeliveryMeta { destination_link_id: Some("lnk_dec"), provider_account: "bot1", ..Default::default() },
        now,
    )
    .unwrap()
    .unwrap();
    assert_eq!(fresh_none.suppression_reason, None);
    assert_eq!(fresh_none.next_attempt_at, now);
}

#[test]
fn decision_quiet_hours_suppresses_already_resolved_approved_and_denied_on_morning_claim() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", qs, qe).unwrap();
    insert_verified_link(&conn, "lnk_res", DEFAULT_TENANT, ("telegram", "bot1", "66"), "active", now);

    let thr = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "66", "sess_res", "Night Run").unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - 3_600_000, thr.id]).unwrap();

    db::upsert_pending_decision(
        &conn, DEFAULT_TENANT, None, &thr.id, "sess_res", Some("t1"),
        "approval", "apr_ok", "Book hotel", Some(now + 3_600_000), Some(1), None,
    )
    .unwrap();
    db::upsert_pending_decision(
        &conn, DEFAULT_TENANT, None, &thr.id, "sess_res", Some("t1"),
        "approval", "apr_no", "Wire funds", Some(now + 3_600_000), None, None,
    )
    .unwrap();
    db::upsert_pending_decision(
        &conn, DEFAULT_TENANT, None, &thr.id, "sess_res", Some("t1"),
        "question", "q_done", "Which seat?", Some(now + 3_600_000), None, None,
    )
    .unwrap();
    db::upsert_pending_decision(
        &conn, DEFAULT_TENANT, None, &thr.id, "sess_res", Some("t1"),
        "approval", "apr_still_open", "Confirm flight", Some(now + 3_600_000), Some(2), None,
    )
    .unwrap();

    let meta = DeliveryMeta { destination_link_id: Some("lnk_res"), provider_account: "bot1", ..Default::default() };
    let mut deferred_ids = Vec::new();
    for (idx, (cat, key, body)) in [
        (MessageCategory::Approval, "approval_r:default:1:apr_ok", "Approval needed: Book hotel"),
        (MessageCategory::Approval, "approval:default:apr_no", "Approval needed: Wire funds"),
        (MessageCategory::Question, "q:default:q_done", "Question: Which seat?"),
    ]
    .into_iter()
    .enumerate()
    {
        let row = outbound_gate::enqueue_gated_with_meta(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "telegram",
                peer_id: "66",
                thread_id: Some(&thr.id),
                category: cat,
                dedupe_key: Some(key),
                body,
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: 3,
            },
            &meta,
            now - 100 + idx as i64,
        )
        .unwrap()
        .unwrap();
        assert_eq!(row.suppression_reason.as_deref(), Some("quiet_hours_decision"));
        deferred_ids.push(row.id);
    }
    let open_row = outbound_gate::enqueue_gated_with_meta(
        &conn,
        &OutboundRequest {
            tenant: &tenant,
            channel_id: "telegram",
            peer_id: "66",
            thread_id: Some(&thr.id),
            category: MessageCategory::Approval,
            dedupe_key: Some("approval_r:default:2:apr_still_open"),
            body: "Approval needed: Confirm flight",
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: 3,
        },
        &meta,
        now - 50,
    )
    .unwrap()
    .unwrap();

    // Owner resolves the first three in Personal Desk overnight (`approved`, `denied`, `resolved`).
    assert_eq!(db::resolve_pending_decision(&conn, DEFAULT_TENANT, "sess_res", "approval", "apr_ok", "approved").unwrap(), 1);
    assert_eq!(db::resolve_pending_decision(&conn, DEFAULT_TENANT, "sess_res", "approval", "apr_no", "denied").unwrap(), 1);
    assert_eq!(db::resolve_pending_decision(&conn, DEFAULT_TENANT, "sess_res", "question", "q_done", "resolved").unwrap(), 1);

    // Morning arrives -> interactive FIFO due_rows advances head-of-line per tick, suppressing
    // each resolved decision with `decision_resolved` and zero stale dispatches, then claiming `open_row`.
    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();

    for step in 0..3 {
        let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
        assert!(claimed.is_empty(), "tick {step}: already-resolved decision must never be claimed");
    }

    for id in &deferred_ids {
        let (st, leg, reason): (String, String, Option<String>) = conn
            .query_row("SELECT delivery_state, status, suppression_reason FROM outbox WHERE id=?1", [id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        assert_eq!(st, "suppressed");
        assert_eq!(leg, "suppressed");
        assert_eq!(reason.as_deref(), Some("decision_resolved"));
    }

    // Once all resolved decisions at head-of-line are suppressed, the still-pending decision claims cleanly.
    let still_open_claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    assert_eq!(still_open_claimed.len(), 1);
    assert_eq!(still_open_claimed[0].id, open_row.id);
}

#[tokio::test]
async fn held_undo_http_cancel_endpoint_covers_idempotency_conflicts_and_not_found() {
    let db = db::open_memory().unwrap();
    let cfg = Arc::new(Config::from_env());
    let queues = Arc::new(ChannelQueues::default());
    let now = db::now_ms();

    let (held_id, queued_id, sending_id, delivered_id, accepted_id, perm_held_id, other_tenant_held_id) = {
        let conn = db.lock().unwrap();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let other = insert_tenant(&conn, "tenant-cancel-other", 0, 0, now);
        db::set_undo_grace_ms(&conn, DEFAULT_TENANT, 30_000).unwrap();
        db::set_undo_grace_ms(&conn, &other.id, 30_000).unwrap();

        // 1. held_undo proactive row (+ schedule_deliveries row to verify cancellation cascade)
        let held = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Reminder,
                dedupe_key: Some("cancel:held"),
                body: "Reminder: Send invoice",
                media: &[],
                source_due_at: Some(now),
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
        assert_eq!(held.delivery_state, "held");
        assert_eq!(held.suppression_reason.as_deref(), Some("held_undo"));
        conn.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES ('default', 'sched_undo_1', ?1, 0, ?2, 'held')",
            params![now, held.id],
        )
        .unwrap();

        // 2. queued interactive row (default allow_undo_hold=false -> immediately queued)
        let queued = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Reply,
                dedupe_key: Some("cancel:queued"),
                body: "Queued reply",
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
        assert_eq!(queued.delivery_state, "queued");

        // 3. sending row
        let sending = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Reply,
                dedupe_key: Some("cancel:sending"),
                body: "Sending reply",
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
        conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=((fence >> 4) << 4) + 2 WHERE id=?1", [&sending.id]).unwrap();

        // 4. delivered row (desk mark_accepted -> delivered)
        let mut delivered = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Reply,
                dedupe_key: Some("cancel:delivered"),
                body: "Delivered reply",
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
        delivered.fence = ((delivered.fence >> 4) << 4) | outbound_gate::FENCE_CLAIMED;
        conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=?2 WHERE id=?1", params![delivered.id, delivered.fence]).unwrap();
        assert!(outbound_gate::mark_accepted(&conn, &delivered, Some("desk_done_1")).unwrap());

        // 5. accepted row (external channel mark_accepted -> accepted)
        let mut accepted = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "telegram",
                peer_id: "42",
                thread_id: None,
                category: MessageCategory::Reply,
                dedupe_key: Some("cancel:accepted"),
                body: "Accepted external reply",
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
        accepted.fence = ((accepted.fence >> 4) << 4) | outbound_gate::FENCE_CLAIMED;
        conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=?2 WHERE id=?1", params![accepted.id, accepted.fence]).unwrap();
        assert!(outbound_gate::mark_accepted(&conn, &accepted, Some("tg_msg_99")).unwrap());

        // 6. permanent security hold (NOT held_undo -> must NOT be cancellable as undo)
        let perm_held = outbound_gate::enqueue_gated_with_meta(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "telegram",
                peer_id: "42",
                thread_id: None,
                category: MessageCategory::Event,
                dedupe_key: Some("cancel:perm_held"),
                body: "Revoked link hold",
                media: &[],
                source_due_at: Some(now),
                proactive_cap_per_hour: 3,
            },
            &DeliveryMeta { hold_reason: Some("link_revoked_or_expired"), ..Default::default() },
            now,
        )
        .unwrap()
        .unwrap();

        // 7. held_undo row belonging to a different tenant
        let other_held = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &other,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Reminder,
                dedupe_key: Some("cancel:other"),
                body: "Other tenant held reminder",
                media: &[],
                source_due_at: Some(now),
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();

        (held.id, queued.id, sending.id, delivered.id, accepted.id, perm_held.id, other_held.id)
    };

    let addr = spawn_yori(db.clone(), cfg, queues, "boot-r2-gate").await;
    let client = reqwest::Client::new();
    let cancel_url = |id: &str| format!("http://{addr}/api/desk/outbox/{id}/cancel");

    // Unauthenticated request -> 401
    let unauth = client.post(cancel_url(&held_id)).send().await.unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // First cancel on held_undo -> 200 OK
    let r1 = client.post(cancel_url(&held_id)).bearer_auth("boot-r2-gate").send().await.unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(b1["ok"], true);
    assert_eq!(b1["delivery_state"], "cancelled");

    // Double-click cancel on same ID -> idempotent 200 OK!
    let r2 = client.post(cancel_url(&held_id)).bearer_auth("boot-r2-gate").send().await.unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let b2: Value = r2.json().await.unwrap();
    assert_eq!(b2["ok"], true);
    assert_eq!(b2["delivery_state"], "cancelled");

    // Queued & sending rows -> 409 Conflict (InFlight)
    for (inflight_id, expected_state) in [(&queued_id, "queued"), (&sending_id, "sending")] {
        let resp = client.post(cancel_url(inflight_id)).bearer_auth("boot-r2-gate").send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["ok"], false);
        assert_eq!(body["delivery_state"], expected_state);
        assert!(body["error"].as_str().unwrap_or("").contains("in flight"));
    }

    // Delivered & accepted rows -> 409 Conflict (AlreadySent)
    for (sent_id, expected_state) in [(&delivered_id, "delivered"), (&accepted_id, "accepted")] {
        let resp = client.post(cancel_url(sent_id)).bearer_auth("boot-r2-gate").send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["ok"], false);
        assert_eq!(body["delivery_state"], expected_state);
        assert!(body["error"].as_str().unwrap_or("").contains("already sent"));
    }

    // Non-existent ID, permanent security hold, and other-tenant ID -> 404 Not Found
    for missing_id in ["out_nonexistent_999", perm_held_id.as_str(), other_tenant_held_id.as_str()] {
        let resp = client.post(cancel_url(missing_id)).bearer_auth("boot-r2-gate").send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "id {missing_id}");
    }

    // Verify DB post-conditions: schedule_deliveries cascaded to cancelled; other tenant & permanent hold untouched.
    let conn = db.lock().unwrap();
    let sd_state: String = conn
        .query_row("SELECT delivery_state FROM schedule_deliveries WHERE outbox_id=?1", [&held_id], |r| r.get(0))
        .unwrap();
    assert_eq!(sd_state, "cancelled");
    let other_state: String = conn
        .query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&other_tenant_held_id], |r| r.get(0))
        .unwrap();
    assert_eq!(other_state, "held");
}

#[tokio::test]
async fn undo_control_returns_honest_nothing_waiting_and_never_false_already_sent() {
    let db = db::open_memory().unwrap();
    let cfg = Arc::new(Config::from_env());
    let queues = Arc::new(ChannelQueues::default());
    let now = db::now_ms();

    {
        let conn = db.lock().unwrap();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        // Seed historical delivered + queued rows while ZERO rows are in `held_undo`.
        let mut sent_row = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Reply,
                dedupe_key: Some("undo:hist_sent"),
                body: "Earlier delivered reply",
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: 3,
            },
            now - 5_000,
        )
        .unwrap()
        .unwrap();
        sent_row.fence = ((sent_row.fence >> 4) << 4) | outbound_gate::FENCE_CLAIMED;
        conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=?2 WHERE id=?1", params![sent_row.id, sent_row.fence]).unwrap();
        assert!(outbound_gate::mark_accepted(&conn, &sent_row, Some("rcpt_hist")).unwrap());

        outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Reply,
                dedupe_key: Some("undo:hist_queued"),
                body: "Currently queued reply",
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: 3,
            },
            now - 1_000,
        )
        .unwrap()
        .unwrap();
    }

    // 1. When nothing is held, "undo" and "/undo" MUST return "Nothing is waiting to be cancelled." (NEVER "already sent"!).
    for cmd in ["undo", "/undo"] {
        let reply = router::handle_inbound(
            db.clone(),
            cfg.clone(),
            queues.clone(),
            channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", cmd),
        )
        .await
        .unwrap();
        assert_eq!(reply, "Nothing is waiting to be cancelled.");
        assert!(!reply.to_ascii_lowercase().contains("already sent"));
    }

    // 2. Enable undo grace window and enqueue two held_undo rows (one on telegram, one on desk).
    //    "undo" from desk cancels the caller's peer (desk/owner) first, then the remaining tenant row,
    //    and once empty returns "Nothing is waiting to be cancelled." again.
    let (tg_held_id, desk_held_id) = {
        let conn = db.lock().unwrap();
        let tenant = db::get_tenant(&conn, DEFAULT_TENANT).unwrap().unwrap();
        db::set_undo_grace_ms(&conn, DEFAULT_TENANT, 30_000).unwrap();

        let desk_held = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "desk",
                peer_id: "owner",
                thread_id: None,
                category: MessageCategory::Reminder,
                dedupe_key: Some("undo:desk_1"),
                body: "Reminder on Desk",
                media: &[],
                source_due_at: Some(now),
                proactive_cap_per_hour: 3,
            },
            now,
        )
        .unwrap()
        .unwrap();
        // Created later on telegram, yet "undo" on desk MUST prioritize matching (channel_id, peer_id)!
        let tg_held = outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant: &tenant,
                channel_id: "telegram",
                peer_id: "42",
                thread_id: None,
                category: MessageCategory::Reminder,
                dedupe_key: Some("undo:tg_1"),
                body: "Reminder on Telegram",
                media: &[],
                source_due_at: Some(now + 100),
                proactive_cap_per_hour: 3,
            },
            now + 100,
        )
        .unwrap()
        .unwrap();
        (tg_held.id, desk_held.id)
    };

    let first_undo = router::handle_inbound(
        db.clone(),
        cfg.clone(),
        queues.clone(),
        channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "undo"),
    )
    .await
    .unwrap();
    assert_eq!(first_undo, "Cancelled before send.");
    {
        let conn = db.lock().unwrap();
        let desk_st: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&desk_held_id], |r| r.get(0)).unwrap();
        let tg_st: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id=?1", [&tg_held_id], |r| r.get(0)).unwrap();
        assert_eq!(desk_st, "cancelled", "matching channel/peer held_undo row must cancel first");
        assert_eq!(tg_st, "held", "other channel held_undo row stays held");
    }

    let second_undo = router::handle_inbound(
        db.clone(),
        cfg.clone(),
        queues.clone(),
        channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "undo"),
    )
    .await
    .unwrap();
    assert_eq!(second_undo, "Cancelled before send.");

    let third_undo = router::handle_inbound(
        db,
        cfg,
        queues,
        channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "undo"),
    )
    .await
    .unwrap();
    assert_eq!(third_undo, "Nothing is waiting to be cancelled.");
}
