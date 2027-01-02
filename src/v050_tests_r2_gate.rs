use crate::channels;
use crate::config::Config;
use crate::db::{self, Tenant, DEFAULT_TENANT};
use crate::integration_tests::{outbox_state, seed_link_row, seed_tenant_row, spawn_router, spawn_yori};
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

fn insert_tenant(conn: &Connection, id: &str, qs: u8, qe: u8, now: i64) -> Tenant {
    seed_tenant_row(conn, id, id, "http://127.0.0.1:1", "", qs, qe, None, now)
}

fn insert_verified_link(conn: &Connection, link_id: &str, tid: &str, (ch, acct, peer): (&str, &str, &str), status: &str, now: i64) {
    seed_link_row(conn, link_id, tid, "owner", ch, acct, peer, link_id, status, now);
}

#[allow(clippy::too_many_arguments)]
fn enqueue_full(
    conn: &Connection, tenant: &Tenant, channel_id: &str, peer_id: &str, thread_id: Option<&str>,
    category: MessageCategory, dedupe_key: &str, body: &str, media: &[Value],
    source_due_at: Option<i64>, cap: usize, meta: &DeliveryMeta<'_>, now: i64,
) -> db::OutboxRow {
    let req = OutboundRequest { tenant, channel_id, peer_id, thread_id, category, dedupe_key: Some(dedupe_key), body, media, source_due_at, proactive_cap_per_hour: cap };
    outbound_gate::enqueue_gated_with_meta(conn, &req, meta, now).unwrap().unwrap()
}

#[allow(clippy::too_many_arguments)]
fn enqueue_simple(conn: &Connection, tenant: &Tenant, ch: &str, peer: &str, category: MessageCategory, key: &str, body: &str, due: Option<i64>, now: i64) -> db::OutboxRow {
    enqueue_full(conn, tenant, ch, peer, None, category, key, body, &[], due, 3, &DeliveryMeta::default(), now)
}

fn enqueue_event_with_link(conn: &Connection, tenant: &Tenant, (ch, peer, acct): (&str, &str, &str), link: Option<&str>, key: &str, body: &str, now: i64) -> db::OutboxRow {
    let meta = DeliveryMeta { destination_link_id: link, provider_account: acct, ..Default::default() };
    enqueue_full(conn, tenant, ch, peer, None, MessageCategory::Event, key, body, &[], Some(now - 5_000), 3, &meta, now)
}

fn force_mark_accepted(conn: &Connection, row: &mut db::OutboxRow, rcpt: &str) {
    row.fence = ((row.fence >> 4) << 4) | outbound_gate::FENCE_CLAIMED;
    conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=?2 WHERE id=?1", params![row.id, row.fence]).unwrap();
    assert!(outbound_gate::mark_accepted(conn, row, Some(rcpt)).unwrap());
}

fn wake_all(conn: &Connection, where_clause: &str) {
    let suffix = if where_clause.is_empty() { String::new() } else { format!(" WHERE {where_clause}") };
    conn.execute(&format!("UPDATE tenants SET quiet_start=0, quiet_end=0{suffix}"), []).unwrap();
    conn.execute(&format!("UPDATE outbox SET next_attempt_at=0{suffix}"), []).unwrap();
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
    let diff_link_none = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_a", "bot_a"), None, "iso:link_none", "Unlinked legacy row", now + 2);
    let diff_link_rev = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_a", "bot_a"), Some("lnk_revoked"), "iso:link_rev", "Old revoked link row", now + 3);
    let diff_acct = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_a", "bot_b"), Some("lnk_bot_b"), "iso:acct", "Second bot account", now + 4);
    let diff_peer = enqueue_event_with_link(&conn, &tenant_a, ("telegram", "peer_b", "bot_a"), Some("lnk_peer_b"), "iso:peer", "Other peer update", now + 5);
    let diff_chan = enqueue_event_with_link(&conn, &tenant_a, ("desk", "peer_a", ""), None, "iso:chan", "Desk channel update", now + 6);
    let diff_tenant = enqueue_event_with_link(&conn, &tenant_b, ("desk", "peer_a", ""), None, "iso:tenant", "Tenant B secret update", now + 7);

    for r in [&c1, &c2, &diff_link_none, &diff_link_rev, &diff_acct, &diff_peer, &diff_chan, &diff_tenant] {
        assert_eq!(r.suppression_reason.as_deref(), Some("quiet_hours"));
    }

    wake_all(&conn, "");

    let tg_claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    let carrier = tg_claimed.iter().find(|r| r.id == c1.id).expect("carrier c1 should be claimed");
    assert_eq!(
        carrier.body,
        "While you were quiet (2 updates):\n• Match alpha\n• Match beta",
        "carrier must ONLY merge c2 and exclude every mismatched boundary"
    );
    assert_eq!(outbox_state(&conn, &c2.id).2.as_deref(), Some(format!("coalesced_into:{}", c1.id).as_str()));

    // Revoked link row must be fail-closed held, NEVER merged into lnk_a1!
    let (rev_state, _, rev_reason) = outbox_state(&conn, &diff_link_rev.id);
    assert_eq!((rev_state.as_str(), rev_reason.as_deref()), ("held", Some("link_revoked_or_expired")));

    for (single_id, expected_body) in [
        (&diff_link_none.id, "Unlinked legacy row"),
        (&diff_acct.id, "Second bot account"),
        (&diff_peer.id, "Other peer update"),
    ] {
        if let Some(claimed_row) = tg_claimed.iter().find(|r| &r.id == single_id) {
            assert_eq!(claimed_row.body, expected_body, "single deferred event must stay unbundled");
        } else {
            let body_in_db: String = conn.query_row("SELECT body FROM outbox WHERE id=?1", [single_id], |r| r.get(0)).unwrap();
            assert_eq!(body_in_db, expected_body);
        }
    }

    for (tid, expected_id, expected_body) in [
        (DEFAULT_TENANT, &diff_chan.id, "Desk channel update"),
        ("tenant-iso", &diff_tenant.id, "Tenant B secret update"),
    ] {
        let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some(tid), 10, 3).unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!((&claimed[0].id, claimed[0].body.as_str()), (expected_id, expected_body));
    }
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
    let t_awake = db::get_tenant(&conn, DEFAULT_TENANT).unwrap().unwrap();
    let fresh_1 = enqueue_event_with_link(&conn, &t_awake, ("desk", "owner", ""), None, "fr:1", "Live event one", now - 20);
    let fresh_2 = enqueue_event_with_link(&conn, &t_awake, ("desk", "owner", ""), None, "fr:2", "Live event two", now - 10);
    assert_eq!((fresh_1.suppression_reason, fresh_2.suppression_reason), (None, None));

    let claimed_fresh = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    assert_eq!(claimed_fresh.len(), 3, "deferred single + 2 fresh events must all claim separately");
    assert!(claimed_fresh.iter().all(|r| !r.body.starts_with("While you were quiet")));

    // 2. Media events (media_json != "[]") NEVER bundle as carrier or sibling.
    let t_media = insert_tenant(&conn, "tenant-media", qs, qe, now);
    let media_item = [json!({"token": "fil_1", "mime_type": "image/png"})];
    for (k, b) in [("med:1", "Screenshot 1"), ("med:2", "Screenshot 2")] {
        let row = enqueue_full(&conn, &t_media, "desk", "owner", None, MessageCategory::Event, k, b, &media_item, Some(now - 1_000), 3, &DeliveryMeta::default(), now);
        assert_eq!(row.suppression_reason.as_deref(), Some("quiet_hours"));
    }
    let plain_with_media = enqueue_event_with_link(&conn, &t_media, ("desk", "owner", ""), None, "med:plain", "Plain text event", now + 5);
    assert_eq!(plain_with_media.suppression_reason.as_deref(), Some("quiet_hours"));

    // 3. Reminders and Digests NEVER bundle (with Events or among themselves).
    let t_cats = insert_tenant(&conn, "tenant-cats", qs, qe, now);
    let t_rems = insert_tenant(&conn, "tenant-rems", qs, qe, now);
    for (t, items) in [
        (&t_cats, [(MessageCategory::Event, "cat:ev", "Deferred event"), (MessageCategory::Reminder, "cat:rem1", "Reminder: Pay rent"), (MessageCategory::Digest, "cat:dig1", "Morning Brief:\n2 meetings")]),
        (&t_rems, [(MessageCategory::Reminder, "rp:1", "Reminder: Dentist"), (MessageCategory::Reminder, "rp:2", "Reminder: Pharmacy"), (MessageCategory::Digest, "rp:3", "Digest: Summary")]),
    ] {
        for (cat, key, body) in items {
            let row = enqueue_simple(&conn, t, "desk", "owner", cat, key, body, Some(now - 1_000), now);
            assert_eq!(row.suppression_reason.as_deref(), Some("quiet_hours"));
        }
    }

    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id IN ('tenant-media','tenant-cats','tenant-rems')", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE tenant_id IN ('tenant-media','tenant-cats','tenant-rems')", []).unwrap();

    for tid in ["tenant-media", "tenant-cats", "tenant-rems"] {
        let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some(tid), 10, 3).unwrap();
        assert_eq!(claimed.len(), 3, "tenant {tid}");
        assert!(claimed.iter().all(|r| !r.body.starts_with("While you were quiet")), "unexpected bundle in {tid}");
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

    wake_all(&conn, "");
    let first_claim = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 5, 3).unwrap();
    assert_eq!(first_claim.len(), 1);
    let carrier = &first_claim[0];
    let expected_bundle = "While you were quiet (3 updates):\n• Alert one\n• Alert two\n• Alert three";
    assert_eq!((&carrier.id, carrier.body.as_str()), (&e1.id, expected_bundle));

    // Transient failure on attempt 1 -> carrier requeues, siblings MUST stay suppressed!
    assert!(outbound_gate::mark_retry_or_fail_fenced(&conn, carrier, 1, "502 bad gateway").unwrap());
    let (c_state, _, c_reason) = outbox_state(&conn, &carrier.id);
    let c_next: i64 = conn.query_row("SELECT next_attempt_at FROM outbox WHERE id=?1", [&carrier.id], |r| r.get(0)).unwrap();
    assert_eq!((c_state.as_str(), c_reason, c_next > now), ("queued", None, true));

    let expected_marker = format!("coalesced_into:{}", carrier.id);
    for sib_id in [&e2.id, &e3.id] {
        let (s_state, _, s_reason) = outbox_state(&conn, sib_id);
        assert_eq!((s_state.as_str(), s_reason.as_deref()), ("suppressed", Some(expected_marker.as_str())));
    }

    // Force proactive_hourly_cap deferral on carrier & new e4 -> `While you were quiet` prefix guard blocks re-bundling!
    let awake_tenant = db::get_tenant(&conn, DEFAULT_TENANT).unwrap().unwrap();
    let meta = DeliveryMeta { destination_link_id: Some("lnk_retry"), provider_account: "bot1", ..Default::default() };
    let e4 = enqueue_full(&conn, &awake_tenant, "telegram", "42", None, MessageCategory::Event, "rt:4", "Alert four after retry", &[], Some(now), 0, &meta, now + 100);
    assert_eq!(e4.suppression_reason.as_deref(), Some("proactive_hourly_cap"));
    conn.execute("UPDATE outbox SET suppression_reason='proactive_hourly_cap', next_attempt_at=0 WHERE id IN (?1, ?2)", params![carrier.id, e4.id]).unwrap();

    let retry_claim = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 1, 3).unwrap();
    assert_eq!(retry_claim.len(), 1);
    assert_eq!((&retry_claim[0].id, retry_claim[0].attempts, retry_claim[0].body.as_str()), (&carrier.id, 2, expected_bundle));
    assert_eq!(outbox_state(&conn, &e4.id).0, "queued");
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
        let row = enqueue_event_with_link(&conn, &tenant, ("telegram", "77", "bot1"), Some("lnk_fail5"), &format!("f5:{i}"), &format!("Failing event #{i}"), now + i);
        conn.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES ('default', ?1, ?2, 0, ?3, 'queued')",
            params![format!("sched_f5_{i}"), now + i, row.id],
        )
        .unwrap();
        ids.push(row.id);
    }

    wake_all(&conn, "");
    let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 5, 3).unwrap();
    assert_eq!((claimed.len(), &claimed[0].id), (1, &ids[0]));
    assert!(outbound_gate::mark_retry_or_fail_fenced(&conn, &claimed[0], 5, "permanent 403 forbidden").unwrap());

    for id in &ids {
        let row: (String, String, String, String) = conn
            .query_row(
                "SELECT o.delivery_state, o.status, sd.delivery_state,
                        (SELECT outcome FROM delivery_attempts WHERE outbox_id=o.id ORDER BY attempt_no DESC LIMIT 1)
                 FROM outbox o JOIN schedule_deliveries sd ON sd.outbox_id = o.id WHERE o.id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(row, ("failed".into(), "failed".into(), "failed".into(), "failed".into()), "row {id}");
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

    // Part A: Crash while external carrier is in `sending` -> carrier AND siblings become `unconfirmed`.
    let o1 = enqueue_event_with_link(&conn, &tenant, ("telegram", "88", "bot1"), Some("lnk_orph"), "orph:1", "Orphan carrier", now);
    let o2 = enqueue_event_with_link(&conn, &tenant, ("telegram", "88", "bot1"), Some("lnk_orph"), "orph:2", "Orphan sibling A", now + 1);
    let o3 = enqueue_event_with_link(&conn, &tenant, ("telegram", "88", "bot1"), Some("lnk_orph"), "orph:3", "Orphan sibling B", now + 2);

    // Part B: hold_outbox_row on carrier un-suppresses siblings back to `queued`.
    let h1 = enqueue_event_with_link(&conn, &tenant, ("telegram", "89", "bot1"), Some("lnk_hold"), "hold:1", "Held carrier", now + 10);
    let h2 = enqueue_event_with_link(&conn, &tenant, ("telegram", "89", "bot1"), Some("lnk_hold"), "hold:2", "Rescued sibling A", now + 11);
    let h3 = enqueue_event_with_link(&conn, &tenant, ("telegram", "89", "bot1"), Some("lnk_hold"), "hold:3", "Rescued sibling B", now + 12);

    wake_all(&conn, "");
    let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    assert_eq!(claimed.len(), 2, "one bundled carrier per peer");
    let claim_ts = db::now_ms();

    outbound_gate::hold_outbox_row(&conn, &h1.id, "link_revoked_or_expired").unwrap();
    let (h1_st, _, h1_reason) = outbox_state(&conn, &h1.id);
    assert_eq!((h1_st.as_str(), h1_reason.as_deref()), ("held", Some("link_revoked_or_expired")));
    for (sib_id, orig_body) in [(&h2.id, "Rescued sibling A"), (&h3.id, "Rescued sibling B")] {
        let (st, leg, reason) = outbox_state(&conn, sib_id);
        let body: String = conn.query_row("SELECT body FROM outbox WHERE id=?1", [sib_id], |r| r.get(0)).unwrap();
        assert_eq!((st.as_str(), leg.as_str(), reason.as_deref(), body.as_str()), ("queued", "queued", Some("quiet_hours"), orig_body));
    }

    assert_eq!(outbound_gate::reconcile_orphaned_sending(&conn, claim_ts + 600_000, claim_ts + 1_000).unwrap(), 1);
    let expected_sib_marker = format!("coalesced_into:{}", o1.id);
    for id in [&o1.id, &o2.id, &o3.id] {
        let (st, leg, reason) = outbox_state(&conn, id);
        let want_reason = if id == &o1.id { "interrupted_during_send" } else { expected_sib_marker.as_str() };
        assert_eq!((st.as_str(), leg.as_str(), reason.as_deref()), ("unconfirmed", "unconfirmed", Some(want_reason)));
    }
    // Late receipt reconciliation on carrier o1 settles o1 AND its unconfirmed siblings o2, o3!
    let o1_claimed = claimed.iter().find(|r| r.id == o1.id).unwrap();
    assert!(outbound_gate::mark_accepted(&conn, o1_claimed, Some("late_rcpt_1")).unwrap());
    for id in [&o1.id, &o2.id, &o3.id] {
        assert_eq!(outbox_state(&conn, id).0, "accepted", "late receipt must settle {id}");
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
            let (vc, probe) = (vc.clone(), db_probe.clone());
            async move {
                assert!(probe.try_lock().is_ok(), "SQLite lock held across Kageha HTTP validation");
                vc.fetch_add(1, Ordering::SeqCst);
                let out: Vec<Value> = body["items"].as_array().unwrap().iter().map(|it| {
                    let id = it["id"].as_str().unwrap_or("");
                    json!({ "id": id, "disposition": if id == "n_superseded" { "superseded" } else { "valid" } })
                }).collect();
                Json(json!({ "items": out }))
            }
        }),
    );
    let mock_addr = spawn_router(mock).await;

    let now = db::now_ms();
    let (qs, qe) = active_quiet_window(now);
    let mut cfg = Config::from_env();
    cfg.proactive_cap_per_hour = 3;
    {
        let mut conn = db.lock().unwrap();
        let tenant = db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", qs, qe).unwrap();
        let items = vec![
            json!({"id": "n_carrier", "kind": "owner_notify", "body": "Carrier flight watch active", "responsibility_id": "resp_travel", "responsibility_revision": 1, "created_at": now - 3_000, "expires_at": now + 300_000}),
            json!({"id": "n_superseded", "kind": "owner_notify", "body": "STALE SUPERSEDED FARE $990", "responsibility_id": "resp_travel", "responsibility_revision": 2, "created_at": now - 2_000, "expires_at": now + 300_000}),
            json!({"id": "n_valid_sib", "kind": "owner_notify", "body": "Fresh nonstop fare $610", "responsibility_id": "resp_travel", "responsibility_revision": 3, "created_at": now - 1_000, "expires_at": now + 300_000}),
        ];
        assert_eq!(proactive::ingest_kageha_notifications(&mut conn, &cfg, &tenant, &items, Some("milliseconds"), now).unwrap().len(), 3);
        wake_all(&conn, "");
    }

    let claimed = outbound_gate::claim_validated(&db, &cfg, 8, 3, false, None).await.unwrap();
    assert_eq!((claimed.len(), validate_calls.load(Ordering::SeqCst)), (1, 1));
    let carrier = &claimed[0];
    assert_eq!(carrier.body, "While you were quiet (2 updates):\n• Carrier flight watch active\n• Fresh nonstop fare $610");

    {
        let conn = db.lock().unwrap();
        let (st, reason): (String, Option<String>) = conn
            .query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE result_ref='n_valid_sib'", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!((st.as_str(), reason.as_deref()), ("suppressed", Some(format!("coalesced_into:{}", carrier.id).as_str())));
        outbound_gate::mark_accepted(&conn, carrier, Some("desk_rcpt_1")).unwrap();
    }

    assert!(outbound_gate::claim_validated(&db, &cfg, 8, 3, false, None).await.unwrap().is_empty());
    let (sup_state, sup_reason): (String, Option<String>) = db
        .lock()
        .unwrap()
        .query_row("SELECT delivery_state, suppression_reason FROM outbox WHERE result_ref='n_superseded'", [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!((sup_state.as_str(), sup_reason.as_deref()), ("suppressed", Some("superseded")));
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
    let tg_meta = DeliveryMeta { destination_link_id: Some("lnk_dec"), provider_account: "bot1", ..Default::default() };

    // 1. `desk` ALWAYS allows decisions in quiet hours, even with zero/stale threads.
    let desk_apr = enqueue_simple(&conn, &tenant, "desk", "owner", MessageCategory::Approval, "approval_r:default:1:apr_desk_qh", "Approval needed on Desk", None, now);
    assert_eq!((desk_apr.delivery_state.as_str(), desk_apr.suppression_reason, desk_apr.next_attempt_at), ("queued", None, now));

    // 2. External channel + `thread_id: None` with NO tenant threads -> defers (even if another tenant is active).
    let other_thr = db::create_thread(&conn, &other_tenant.id, "telegram", "99", "sess_other", "Other").unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now, other_thr.id]).unwrap();
    let cold_none = enqueue_full(&conn, &tenant, "telegram", "55", None, MessageCategory::Approval, "approval_r:default:1:apr_none_cold", "Cold approval", &[], None, 3, &tg_meta, now);
    assert_eq!((cold_none.suppression_reason.as_deref(), cold_none.next_attempt_at), (Some("quiet_hours_decision"), now + 15 * 60 * 1000));

    // 3. Tenant threads exist, latest `last_owner_at` is >20m stale -> still defers.
    let t_ancient = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "55", "sess_anc", "Ancient").unwrap();
    let t_latest = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_lat", "Latest").unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - 3 * 3_600_000, t_ancient.id]).unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - DECISION_FRESH_MS - 1, t_latest.id]).unwrap();
    let stale_none = enqueue_full(&conn, &tenant, "telegram", "55", None, MessageCategory::Question, "q:default:q_none_stale", "Stale Q", &[], None, 3, &tg_meta, now);
    assert_eq!(stale_none.suppression_reason.as_deref(), Some("quiet_hours_decision"));

    // 4. Exact <=20m boundary (`now - DECISION_FRESH_MS`) -> allows live!
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - DECISION_FRESH_MS, t_latest.id]).unwrap();
    let fresh_none = enqueue_full(&conn, &tenant, "telegram", "55", None, MessageCategory::Question, "q:default:q_none_fresh", "Fresh Q", &[], None, 3, &tg_meta, now);
    assert_eq!((fresh_none.suppression_reason, fresh_none.next_attempt_at), (None, now));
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

    for (kind, id, detail, rev) in [
        ("approval", "apr_ok", "Book hotel", Some(1)),
        ("approval", "apr_no", "Wire funds", None),
        ("question", "q_done", "Which seat?", None),
        ("question", "q_skip", "Optional note?", None),
        ("approval", "apr_still_open", "Confirm flight", Some(2)),
    ] {
        db::upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_res", Some("t1"), kind, id, detail, Some(now + 3_600_000), rev, None).unwrap();
    }

    let meta = DeliveryMeta { destination_link_id: Some("lnk_res"), provider_account: "bot1", ..Default::default() };
    let deferred_ids: Vec<String> = [
        (MessageCategory::Approval, "approval_r:default:1:apr_ok", "Approval needed: Book hotel"),
        (MessageCategory::Approval, "approval:default:apr_no", "Approval needed: Wire funds"),
        (MessageCategory::Question, "q:default:q_done", "Question: Which seat?"),
        (MessageCategory::Question, "q:default:q_skip", "Question: Optional note?"),
    ]
    .into_iter()
    .enumerate()
    .map(|(idx, (cat, key, body))| {
        let row = enqueue_full(&conn, &tenant, "telegram", "66", Some(&thr.id), cat, key, body, &[], None, 3, &meta, now - 100 + idx as i64);
        assert_eq!(row.suppression_reason.as_deref(), Some("quiet_hours_decision"));
        row.id
    })
    .collect();
    let open_row = enqueue_full(&conn, &tenant, "telegram", "66", Some(&thr.id), MessageCategory::Approval, "approval_r:default:2:apr_still_open", "Approval needed: Confirm flight", &[], None, 3, &meta, now - 50);

    // Owner resolves the first four overnight (`approved`, `denied`, `answered`, `skipped`).
    for (kind, id, st) in [("approval", "apr_ok", "approved"), ("approval", "apr_no", "denied"), ("question", "q_done", "answered"), ("question", "q_skip", "skipped")] {
        assert_eq!(db::resolve_pending_decision(&conn, DEFAULT_TENANT, "sess_res", kind, id, st).unwrap(), 1);
    }

    wake_all(&conn, "");
    for step in 0..4 {
        assert!(outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap().is_empty(), "tick {step}");
    }
    for id in &deferred_ids {
        let (st, leg, reason) = outbox_state(&conn, id);
        assert_eq!((st.as_str(), leg.as_str(), reason.as_deref()), ("suppressed", "suppressed", Some("decision_resolved")));
    }

    let still_open = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    assert_eq!((still_open.len(), &still_open[0].id), (1, &open_row.id));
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

        let held = enqueue_simple(&conn, &tenant, "desk", "owner", MessageCategory::Reminder, "cancel:held", "Reminder: Send invoice", Some(now), now);
        assert_eq!((held.delivery_state.as_str(), held.suppression_reason.as_deref()), ("held", Some("held_undo")));
        conn.execute(
            "INSERT INTO schedule_deliveries(tenant_id, schedule_id, due_at, delivered_at, outbox_id, delivery_state)
             VALUES ('default', 'sched_undo_1', ?1, 0, ?2, 'held')",
            params![now, held.id],
        )
        .unwrap();

        let queued = enqueue_simple(&conn, &tenant, "desk", "owner", MessageCategory::Reply, "cancel:queued", "Queued reply", None, now);
        assert_eq!(queued.delivery_state, "queued");

        let sending = enqueue_simple(&conn, &tenant, "desk", "owner", MessageCategory::Reply, "cancel:sending", "Sending reply", None, now);
        conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=((fence >> 4) << 4) + 2 WHERE id=?1", [&sending.id]).unwrap();

        let mut delivered = enqueue_simple(&conn, &tenant, "desk", "owner", MessageCategory::Reply, "cancel:delivered", "Delivered reply", None, now);
        force_mark_accepted(&conn, &mut delivered, "desk_done_1");

        let mut accepted = enqueue_simple(&conn, &tenant, "telegram", "42", MessageCategory::Reply, "cancel:accepted", "Accepted external reply", None, now);
        force_mark_accepted(&conn, &mut accepted, "tg_msg_99");

        let perm_meta = DeliveryMeta { hold_reason: Some("link_revoked_or_expired"), ..Default::default() };
        let perm_held = enqueue_full(&conn, &tenant, "telegram", "42", None, MessageCategory::Event, "cancel:perm_held", "Revoked link hold", &[], Some(now), 3, &perm_meta, now);
        let other_held = enqueue_simple(&conn, &other, "desk", "owner", MessageCategory::Reminder, "cancel:other", "Other tenant held reminder", Some(now), now);

        (held.id, queued.id, sending.id, delivered.id, accepted.id, perm_held.id, other_held.id)
    };

    let addr = spawn_yori(db.clone(), cfg, queues, "boot-r2-gate").await;
    let client = reqwest::Client::new();
    let cancel_url = |id: &str| format!("http://{addr}/api/desk/outbox/{id}/cancel");

    assert_eq!(client.post(cancel_url(&held_id)).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);

    // First cancel AND idempotent double-click cancel -> 200 OK
    for _ in 0..2 {
        let resp = client.post(cancel_url(&held_id)).bearer_auth("boot-r2-gate").send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let b: Value = resp.json().await.unwrap();
        assert_eq!((b["ok"].clone(), b["delivery_state"].clone()), (json!(true), json!("cancelled")));
    }

    for (id, expected_state, needle) in [
        (&queued_id, "queued", "in flight"),
        (&sending_id, "sending", "in flight"),
        (&delivered_id, "delivered", "already sent"),
        (&accepted_id, "accepted", "already sent"),
    ] {
        let resp = client.post(cancel_url(id)).bearer_auth("boot-r2-gate").send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let b: Value = resp.json().await.unwrap();
        assert_eq!((b["ok"].clone(), b["delivery_state"].clone()), (json!(false), json!(expected_state)));
        assert!(b["error"].as_str().unwrap_or("").contains(needle));
    }

    for missing_id in ["out_nonexistent_999", perm_held_id.as_str(), other_tenant_held_id.as_str()] {
        let resp = client.post(cancel_url(missing_id)).bearer_auth("boot-r2-gate").send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "id {missing_id}");
    }

    let conn = db.lock().unwrap();
    let sd_state: String = conn.query_row("SELECT delivery_state FROM schedule_deliveries WHERE outbox_id=?1", [&held_id], |r| r.get(0)).unwrap();
    assert_eq!(sd_state, "cancelled");
    assert_eq!(outbox_state(&conn, &other_tenant_held_id).0, "held");
    let (perm_st, _, perm_reason) = outbox_state(&conn, &perm_held_id);
    assert_eq!((perm_st.as_str(), perm_reason.as_deref()), ("held", Some("link_revoked_or_expired")));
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
        let mut sent_row = enqueue_simple(&conn, &tenant, "desk", "owner", MessageCategory::Reply, "undo:hist_sent", "Earlier delivered reply", None, now - 5_000);
        force_mark_accepted(&conn, &mut sent_row, "rcpt_hist");
        enqueue_simple(&conn, &tenant, "desk", "owner", MessageCategory::Reply, "undo:hist_queued", "Currently queued reply", None, now - 1_000);
    }

    for cmd in ["undo", "/undo"] {
        let reply = router::handle_inbound(db.clone(), cfg.clone(), queues.clone(), channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", cmd)).await.unwrap();
        assert_eq!(reply, "Nothing is waiting to be cancelled.");
    }

    let (tg_held_id, desk_held_id) = {
        let conn = db.lock().unwrap();
        let tenant = db::get_tenant(&conn, DEFAULT_TENANT).unwrap().unwrap();
        db::set_undo_grace_ms(&conn, DEFAULT_TENANT, 30_000).unwrap();
        let desk_held = enqueue_simple(&conn, &tenant, "desk", "owner", MessageCategory::Reminder, "undo:desk_1", "Reminder on Desk", Some(now), now);
        let tg_held = enqueue_simple(&conn, &tenant, "telegram", "42", MessageCategory::Reminder, "undo:tg_1", "Reminder on Telegram", Some(now + 100), now + 100);
        (tg_held.id, desk_held.id)
    };

    assert_eq!(
        router::handle_inbound(db.clone(), cfg.clone(), queues.clone(), channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "undo")).await.unwrap(),
        "Cancelled before send."
    );
    {
        let conn = db.lock().unwrap();
        assert_eq!(outbox_state(&conn, &desk_held_id).0, "cancelled");
        assert_eq!(outbox_state(&conn, &tg_held_id).0, "held");
    }
    assert_eq!(
        router::handle_inbound(db.clone(), cfg.clone(), queues.clone(), channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "undo")).await.unwrap(),
        "Cancelled before send."
    );
    assert_eq!(
        router::handle_inbound(db, cfg, queues, channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "undo")).await.unwrap(),
        "Nothing is waiting to be cancelled."
    );
}
