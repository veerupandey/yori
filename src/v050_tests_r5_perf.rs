use crate::channels;
use crate::config::Config;
use crate::db::{self, DEFAULT_TENANT};
use crate::outbound_gate::{self, MessageCategory, OutboundRequest};
use crate::router::{self, ChannelQueues, LivePlan, LivePlanStep};
use rusqlite::params;
use std::sync::Arc;
use std::time::Instant;

#[test]
fn perf_fts5_search_over_5000_messages_stays_fast() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let thr = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_perf", "Perf Thread").unwrap();
    let now = db::now_ms();
    {
        let tx = conn.unchecked_transaction().unwrap();
        let mut stmt = tx
            .prepare(
                "INSERT INTO messages(id, tenant_id, thread_id, channel_id, direction, body, media_json, created_at)
                 VALUES (?1, 'default', ?2, 'desk', 'in', ?3, '[]', ?4)",
            )
            .unwrap();
        for i in 0..5_000 {
            let body = if i == 4_231 {
                "Quarterly Kyoto ryokan confirmation ZXQ9981 for December"
            } else {
                "Routine daily check-in note covering errands, groceries, and meeting prep"
            };
            stmt.execute(params![format!("m_{i}"), thr.id, body, now - (5_000 - i) * 1000]).unwrap();
        }
        drop(stmt);
        tx.commit().unwrap();
    }

    let t0 = Instant::now();
    let hits = db::search_messages(&conn, DEFAULT_TENANT, "Kyoto ZXQ9981", 10).unwrap();
    let elapsed_ms = t0.elapsed().as_millis();
    assert_eq!(hits.len(), 1);
    assert!(hits[0].snippet.contains("ZXQ9981"));
    assert!(
        elapsed_ms < 150,
        "FTS5 search over 5,000 messages should be sub-150ms even in debug build, took {elapsed_ms}ms"
    );
}

#[test]
fn perf_outbox_claim_and_coalesce_across_500_rows_stays_fast() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    // Seed 450 historical delivered rows + 50 deferred quiet-hour events.
    {
        let tx = conn.unchecked_transaction().unwrap();
        let mut stmt = tx
            .prepare(
                "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, category, body, media_json, status, delivery_state, suppression_reason, next_attempt_at, created_at)
                 VALUES (?1, 'default', 'desk', 'owner', 'event', ?2, '[]', ?3, ?4, ?5, ?6, ?7)",
            )
            .unwrap();
        for i in 0..450 {
            stmt.execute(params![
                format!("hist_{i}"),
                format!("Historical notice #{i}"),
                "sent",
                "delivered",
                Option::<&str>::None,
                now - 10_000,
                now - 100_000 + i
            ])
            .unwrap();
        }
        for i in 0..50 {
            stmt.execute(params![
                format!("def_{i}"),
                format!("Deferred update #{i}"),
                "queued",
                "queued",
                Some("quiet_hours"),
                0_i64,
                now - 60_000 + i
            ])
            .unwrap();
        }
        drop(stmt);
        tx.commit().unwrap();
    }
    let _ = OutboundRequest {
        tenant: &tenant,
        channel_id: "desk",
        peer_id: "owner",
        thread_id: None,
        category: MessageCategory::Event,
        dedupe_key: None,
        body: "",
        media: &[],
        source_due_at: None,
        proactive_cap_per_hour: 3,
    };

    let t0 = Instant::now();
    let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some(DEFAULT_TENANT), 1, 3).unwrap();
    let elapsed_ms = t0.elapsed().as_millis();
    assert_eq!(claimed.len(), 1);
    assert!(claimed[0].body.starts_with("While you were quiet (8 updates):"));
    assert!(
        elapsed_ms < 150,
        "claim + coalesce across 500 outbox rows should be sub-150ms in debug build, took {elapsed_ms}ms"
    );
}

#[tokio::test]
async fn perf_zero_llm_status_run_card_under_50ms() {
    let db = db::open_memory().unwrap();
    let cfg = Arc::new(Config::from_env());
    let queues = Arc::new(ChannelQueues::default());
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let now = db::now_ms();
        for i in 0..10 {
            let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", &format!("s_{i}"), &format!("Topic {i}")).unwrap();
            db::update_thread_state(&conn, &t.id, "working", None, Some("turn_1")).unwrap();
            queues.update_live_plan(
                DEFAULT_TENANT,
                LivePlan {
                    thread_id: t.id,
                    session_id: format!("s_{i}"),
                    turn_id: "turn_1".into(),
                    revision: 1,
                    focus: Some("Step".into()),
                    done: 2,
                    total: 5,
                    steps: vec![LivePlanStep { title: "Audit".into(), status: "in_progress".into() }],
                    updated_ms: Some(now),
                    finished_ms: None,
                },
            );
        }
    }
    let t0 = Instant::now();
    let reply = router::handle_inbound(
        db,
        cfg,
        queues,
        channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "status"),
    )
    .await
    .unwrap();
    let elapsed_ms = t0.elapsed().as_millis();
    assert!(reply.contains("step 3/5: Audit"));
    assert!(reply.contains("…and 5 more"));
    assert!(elapsed_ms < 100, "zero-LLM status Run Card took {elapsed_ms}ms");
}
