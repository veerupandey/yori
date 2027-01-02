use crate::channels::{self, InboundReaction, ReactionAction};
use crate::config::Config;
use crate::db::{self, DEFAULT_TENANT};
use crate::integration_tests::{mem_tenant, mock_session_perms, spawn_router, spawn_yori, TestHttp, TestRequest};
use crate::outbound_gate::tests::test_request;
use crate::outbound_gate::{self, CancelOutboxOutcome, DeliveryMeta, MessageCategory, OutboundRequest};
use crate::router::{self, ChannelQueues, ControlCommand, LivePlan, LivePlanStep};
use crate::turn_runner;
use crate::{auth, cli};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use rusqlite::params;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[test]
fn fail_closed_autonomy_and_rule_of_two() {
    for (raw, want) in [
        ("", "auto_review"), (" FULL ", "full"), ("auto", "auto_review"), ("session", "auto_review"),
        ("auto_review", "auto_review"), ("ask", "ask"), ("auto-review", "ask"), ("fulll", "ask"), ("read_only", "ask"),
    ] {
        assert_eq!(turn_runner::normalized_autonomy(raw), want, "{raw}");
    }
    for (mode, untrusted, want) in [("full", false, "full"), ("full", true, "auto_review"), ("auto_review", true, "auto_review"), ("ask", true, "ask")] {
        assert_eq!(turn_runner::turn_autonomy(mode, untrusted), want);
    }
}

#[test]
fn cross_channel_structural_provenance_detects_native_forwards() {
    for field in ["forward_origin", "forward_sender_name", "external_reply"] {
        let upd = json!({"update_id": 100, "message": {"message_id": 10, "from": {"id": 42}, "chat": {"id": 42, "type": "private"}, "text": "approve", field: {"type": "user"}, "document": {"file_id": "doc_1", "file_name": "bill.pdf", "mime_type": "application/pdf"}}});
        let msg = channels::telegram::parse_update(&upd, DEFAULT_TENANT, &["42".into()]).unwrap();
        assert_eq!((msg.conversation_kind.as_str(), msg.media[0]["provenance"].as_str()), ("owner_forwarded", Some("owner_forwarded")), "field {field}");
    }
    let plain_tg = channels::telegram::parse_update(&json!({"update_id": 101, "message": {"message_id": 11, "from": {"id": 42}, "chat": {"id": 42, "type": "private"}, "text": "status"}}), DEFAULT_TENANT, &["42".into()]).unwrap();
    assert_eq!(plain_tg.conversation_kind, "private");

    assert_eq!(channels::whatsapp_qr::parse_webhook(&json!({"id": "w1", "from": "15551234567@s.whatsapp.net", "text": "deal", "forwardingScore": 3}), DEFAULT_TENANT).unwrap().conversation_kind, "owner_forwarded");
    assert_eq!(channels::whatsapp_qr::parse_webhook(&json!({"id": "w2", "from": "15551234567@s.whatsapp.net", "text": "hi", "forwardingScore": 0}), DEFAULT_TENANT).unwrap().conversation_kind, "private");

    let channels::linq::LinqWebhookOutcome::Accepted(linq_fwd) = channels::linq::parse_webhook(
        &json!({"event_type": "message.received", "data": {"id": "m1", "chat_id": "c1", "from": "+15550001111", "text": "forwarded", "is_forwarded": true}}),
        DEFAULT_TENANT, &["+15550001111".into()],
    ) else { panic!("expected Accepted") };
    assert_eq!(linq_fwd.conversation_kind, "owner_forwarded");
}

#[test]
fn structured_phone_approval_body_matches_desk_and_preserves_empty_legacy_format() {
    let legacy = turn_runner::format_approval_body(
        "Send email to Alex?",
        "apr_1",
        "http://127.0.0.1:4141/desk/",
        &json!({}),
    );
    assert_eq!(
        legacy,
        "Approval needed: Send email to Alex?\nReply \"approve\" or \"deny\" (ID: apr_1), or review in Personal Desk: http://127.0.0.1:4141/desk/"
    );

    let rich = turn_runner::format_approval_body(
        "Pay invoice",
        "apr_2",
        "https://yori.test/desk/",
        &json!({
            "action": "stripe_pay",
            "recipient": "vendor@acme.test",
            "amount_cents": 1250,
            "currency": "USD",
            "risk_class": "high",
            "provenance": "owner_forwarded"
        }),
    );
    assert!(rich.contains("Action: stripe_pay"));
    assert!(rich.contains("Resource: vendor@acme.test"));
    assert!(rich.contains("Amount: 12.50 USD"));
    assert!(rich.contains("Risk: high"));
    assert!(rich.contains("⚠ untrusted input"));
}

#[test]
fn decision_aware_quiet_hours_defers_stale_decisions_and_rewrites_expired_on_morning_claim() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let hr = outbound_gate::local_hour(now, "UTC");
    let end_hr = (hr + 2) % 24;
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", hr, end_hr).unwrap();

    // Engaged thread (5m ago) -> delivers live even in quiet hours.
    let engaged = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "42", "sess_1", "Engaged").unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - 5 * 60 * 1000, engaged.id]).unwrap();
    let live_row = outbound_gate::enqueue_gated(
        &conn,
        &OutboundRequest { thread_id: Some(&engaged.id), ..test_request(&tenant, ("telegram", "42"), MessageCategory::Approval, "approval_r:default:1:apr_live", "Approval needed: Live", None) },
        now,
    ).unwrap().unwrap();
    assert_eq!(live_row.suppression_reason, None);

    // Stale thread (40m ago) -> deferred during quiet hours, and must NOT head-of-line block a live reply!
    let stale = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "99", "sess_2", "Stale").unwrap();
    conn.execute("UPDATE threads SET last_owner_at=?1 WHERE id=?2", params![now - 40 * 60 * 1000, stale.id]).unwrap();
    db::upsert_pending_decision(&conn, DEFAULT_TENANT, None, &stale.id, "sess_2", Some("t1"), "approval", "apr_exp", "Email Dana", Some(now - 60_000), Some(1), None).unwrap();
    let deferred = outbound_gate::enqueue_gated(
        &conn,
        &OutboundRequest { thread_id: Some(&stale.id), ..test_request(&tenant, ("telegram", "99"), MessageCategory::Approval, "approval_r:default:1:apr_exp", "Approval needed: Email Dana", None) },
        now,
    ).unwrap().unwrap();
    assert_eq!(deferred.suppression_reason.as_deref(), Some("quiet_hours_decision"));

    // A live Reply to the same peer must NOT be head-of-line blocked by the deferred decision.
    let live_reply = outbound_gate::enqueue_gated(
        &conn,
        &OutboundRequest { thread_id: Some(&stale.id), dedupe_key: None, ..test_request(&tenant, ("telegram", "99"), MessageCategory::Reply, "", "Live answer", None) },
        now,
    ).unwrap().unwrap();
    let claimed_now = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    assert!(claimed_now.iter().any(|r| r.id == live_reply.id), "live reply must bypass quiet_hours_decision");
    assert!(!claimed_now.iter().any(|r| r.id == deferred.id));
    outbound_gate::mark_accepted(&conn, claimed_now.iter().find(|r| r.id == live_reply.id).unwrap(), Some("tg_live_1")).unwrap();

    // Morning arrives (quiet hours off) -> expired approval rewrites honestly to category='reply'.
    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0 WHERE id=?1", [&deferred.id]).unwrap();
    let morning_claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some(DEFAULT_TENANT), 10, 3).unwrap();
    let exp_row = morning_claimed.iter().find(|r| r.id == deferred.id).expect("expired decision should be claimed");
    assert_eq!(exp_row.category, "reply");
    assert!(exp_row.body.contains("While quiet hours were on, this request expired"));
}

#[test]
fn coalescing_merges_deferred_events_mirrors_receipts_and_caps_at_eight() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let hr = outbound_gate::local_hour(now, "UTC");
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", hr, (hr + 2) % 24).unwrap();

    for i in 1..=10 {
        let (key, body) = (format!("ev:{i}"), format!("Update #{i} arrived"));
        let row = outbound_gate::enqueue_gated(&conn, &test_request(&tenant, ("desk", "owner"), MessageCategory::Event, &key, &body, Some(now - 60_000)), now).unwrap().unwrap();
        assert_eq!(row.suppression_reason.as_deref(), Some("quiet_hours"));
    }

    conn.execute("UPDATE tenants SET quiet_start=0, quiet_end=0 WHERE id='default'", []).unwrap();
    conn.execute("UPDATE outbox SET next_attempt_at=0", []).unwrap();
    let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("desk"), Some(DEFAULT_TENANT), 1, 3).unwrap();
    assert_eq!(claimed.len(), 1);
    let carrier = &claimed[0];
    assert!(carrier.body.starts_with("While you were quiet (8 updates):"), "body: {}", carrier.body);
    assert_eq!(carrier.body.matches("\n• ").count(), 8);
    assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox WHERE delivery_state='queued'", [], |r| r.get(0)).unwrap(), 2);

    outbound_gate::mark_accepted(&conn, carrier, Some("rcpt_bundle_1")).unwrap();
    assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox WHERE delivery_state='delivered' AND provider_receipt='rcpt_bundle_1'", [], |r| r.get(0)).unwrap(), 8);
    assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbound_policy_log", [], |r| r.get(0)).unwrap(), 1);

    // Re-enqueuing a sibling dedupe_key still dedupes cleanly.
    assert!(outbound_gate::enqueue_gated(&conn, &test_request(&tenant, ("desk", "owner"), MessageCategory::Event, "ev:3", "Update #3 arrived", Some(now)), now).unwrap().is_none());
}

#[test]
fn held_undo_grace_window_holds_cancels_and_never_releases_permanent_holds() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();

    assert_eq!(db::get_undo_grace_ms(&conn, DEFAULT_TENANT).unwrap(), 0);
    assert_eq!(db::set_undo_grace_ms(&conn, DEFAULT_TENANT, 15_000).unwrap(), 15_000);

    let held_row = outbound_gate::enqueue_gated(&conn, &test_request(&tenant, ("desk", "owner"), MessageCategory::Reminder, "rem:undo1", "Reminder: call Alex", Some(now)), now).unwrap().unwrap();
    assert_eq!((held_row.delivery_state.as_str(), held_row.suppression_reason.as_deref(), held_row.sent_at), ("held", Some("held_undo"), None));

    // Permanent hold must NEVER be released by release_due_undo_holds!
    let perm_hold = outbound_gate::enqueue_gated_with_meta(
        &conn,
        &test_request(&tenant, ("desk", "owner"), MessageCategory::Event, "ev:perm", "Perm hold", Some(now)),
        &DeliveryMeta { hold_reason: Some("link_revoked_or_expired"), ..Default::default() },
        now,
    ).unwrap().unwrap();
    outbound_gate::release_due_undo_holds(&conn, now + 60_000).unwrap();
    assert_eq!(conn.query_row::<String, _, _>("SELECT delivery_state FROM outbox WHERE id=?1", [&perm_hold.id], |r| r.get(0)).unwrap(), "held");

    // Enqueue a fresh held_undo row and cancel it atomically.
    let cancel_row = outbound_gate::enqueue_gated_with_meta(
        &conn,
        &test_request(&tenant, ("telegram", "42"), MessageCategory::Reminder, "undo:cancel_me", "Cancel me during grace", Some(now)),
        &DeliveryMeta { allow_undo_hold: true, ..Default::default() },
        now,
    ).unwrap().unwrap();
    assert_eq!(outbound_gate::cancel_held_outbox_row(&conn, DEFAULT_TENANT, Some(&cancel_row.id), None).unwrap(), CancelOutboxOutcome::Cancelled);

    // Already-sent row reports AlreadySent honestly.
    let mut sent_row = held_row;
    let f_send = ((sent_row.fence >> 4) << 4) | outbound_gate::FENCE_CLAIMED;
    conn.execute("UPDATE outbox SET delivery_state='sending', status='claimed', fence=?2 WHERE id=?1", params![sent_row.id, f_send]).unwrap();
    sent_row.fence = f_send;
    sent_row.channel_id = "desk".into();
    outbound_gate::mark_accepted(&conn, &sent_row, Some("desk_rcpt")).unwrap();
    assert_eq!(outbound_gate::cancel_held_outbox_row(&conn, DEFAULT_TENANT, Some(&sent_row.id), None).unwrap(), CancelOutboxOutcome::AlreadySent("delivered".into()));
}

#[test]
fn capture_token_scope_isolation_and_secret_redactor() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 22, 8).unwrap();
    let (tok1, _) = auth::rotate_capture_token(&conn, DEFAULT_TENANT).unwrap();
    assert!(tok1.starts_with("yori_cap_"));
    assert_eq!(auth::verify_gateway_token(&conn, &tok1, "capture").unwrap().as_deref(), Some(DEFAULT_TENANT));
    assert!(auth::verify_gateway_token(&conn, &tok1, "deliver").unwrap().is_none());

    let (tok2, _) = auth::rotate_capture_token(&conn, DEFAULT_TENANT).unwrap();
    assert!(auth::verify_gateway_token(&conn, &tok1, "capture").unwrap().is_none(), "rotation must revoke old token");
    assert_eq!(auth::verify_gateway_token(&conn, &tok2, "capture").unwrap().as_deref(), Some(DEFAULT_TENANT));
    assert!(auth::capture_token_info(&conn, DEFAULT_TENANT).unwrap().is_some());
    assert_eq!(auth::revoke_capture_tokens(&conn, DEFAULT_TENANT).unwrap(), 1);
    assert!(auth::verify_gateway_token(&conn, &tok2, "capture").unwrap().is_none());

    // yori import secret scanner redacts backticked tokens, base64 YAML values, and single-line PEMs
    let sample = "Prefers aisle seats.\nOPENAI_API_KEY=sk-proj-1234567890abcdef\nUse `ghp_1234567890abcdef` carefully\nAPI_KEY: dGhpcyBpcyBhIHNlY3JldA==\n-----BEGIN PRIVATE KEY-----abc-----END PRIVATE KEY-----\nLives in Vancouver.";
    let (clean, warns) = cli::strip_secret_lines("USER.md", sample);
    assert!(clean.contains("Prefers aisle seats."));
    assert!(clean.contains("Lives in Vancouver."));
    assert!(!clean.contains("sk-proj-"));
    assert!(!clean.contains("ghp_123456"));
    assert!(!clean.contains("dGhpcyBpcyBhIHNlY3JldA=="));
    assert!(!clean.contains("BEGIN PRIVATE KEY"));
    assert_eq!(warns.len(), 4);
}

#[tokio::test]
async fn capture_kit_search_api_and_zero_llm_status_run_card() {
    let kageha_hits = Arc::new(AtomicUsize::new(0));
    let captured_stream = Arc::new(Mutex::new(Vec::<Value>::new()));
    let (kh_c, cs_c) = (kageha_hits.clone(), captured_stream.clone());
    let mock = mock_session_perms("sess_cap")
        .route("/api/chat/stream", post(move |Json(body): Json<Value>| {
            let (kh, cs) = (kh_c.clone(), cs_c.clone());
            async move { kh.fetch_add(1, Ordering::SeqCst); cs.lock().unwrap().push(body); Json(json!({"turn_id": "t_cap", "answer": "Captured safely."})) }
        }));
    let mock_addr = spawn_router(mock).await;

    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.path().to_path_buf();
    let cfg = Arc::new(cfg);
    let queues = Arc::new(ChannelQueues::default());
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_work", "Tokyo Trip").unwrap();
        db::update_thread_state(&conn, &t.id, "working", None, Some("turn_w")).unwrap();
        db::record_message(&conn, DEFAULT_TENANT, &t.id, "desk", None, "in", "Compare flights to Haneda", &[], None).unwrap();
        let now = db::now_ms();
        conn.execute(
            "INSERT INTO inbound_requests(id, tenant_id, channel_id, peer_id, client_request_id, thread_id, kageha_session_id, raw_text, admission_state, received_at, created_at, updated_at)
             VALUES ('req_w', 'default', 'desk', 'owner', 'cr_w', ?1, 'sess_work', 'plan', 'accepted', ?2, ?2, ?2)",
            params![t.id, now - 125_000],
        )
        .unwrap();
        queues.update_live_plan(
            DEFAULT_TENANT,
            LivePlan {
                thread_id: t.id.clone(),
                session_id: "sess_work".into(),
                turn_id: "turn_w".into(),
                revision: 2,
                focus: Some("Compare flights".into()),
                done: 1,
                total: 5,
                steps: vec![
                    LivePlanStep { title: "Check dates".into(), status: "done".into() },
                    LivePlanStep { title: "Compare flights".into(), status: "in_progress".into() },
                ],
                updated_ms: Some(now),
                finished_ms: None,
            },
        );
    }

    // 1. Zero-LLM `status` Run Card + zero-LLM `search` control
    let status_reply = router::handle_inbound(
        db.clone(), cfg.clone(), queues.clone(),
        channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "status"),
    )
    .await
    .unwrap();
    assert!(status_reply.contains("step 2/5: Compare flights"), "got: {status_reply}");
    assert!(status_reply.contains("2m 0"), "expected ~2m elapsed, got: {status_reply}");
    assert_eq!(kageha_hits.load(Ordering::SeqCst), 0, "status MUST make zero Kageha/LLM calls");

    let search_reply = router::handle_inbound(
        db.clone(), cfg.clone(), queues.clone(),
        channels::InboundMessage::new(DEFAULT_TENANT, "desk", "owner", "/search Haneda"),
    )
    .await
    .unwrap();
    assert!(search_reply.contains("Haneda"), "got: {search_reply}");
    assert_eq!(kageha_hits.load(Ordering::SeqCst), 0, "/search MUST make zero Kageha/LLM calls");

    // 2. HTTP endpoints: /api/desk/search, /api/desk/capture/token, /api/desk/capture
    let addr = spawn_yori(db.clone(), cfg, queues, "boot-v050").await;
    let (pub_h, desk) = (TestHttp::new(addr), TestHttp::bearer(addr, "boot-v050"));

    assert_eq!(pub_h.get("/api/desk/search?q=Haneda").status().await, StatusCode::UNAUTHORIZED);
    let sr = desk.get("/api/desk/search?q=Haneda").json_response().await;
    assert!(sr["results"].as_array().unwrap().iter().any(|r| r["snippet"].as_str().unwrap_or("").contains("Compare flights to Haneda")));

    let cap_tok = desk.post("/api/desk/capture/token").json_response().await["token"].as_str().unwrap().to_string();
    assert!(cap_tok.starts_with("yori_cap_"));
    let st_get = desk.get("/api/desk/capture/token").json_response().await;
    assert_eq!(st_get["active"], true);
    assert!(st_get.get("token").is_none());

    let cap = TestHttp::bearer(addr, &cap_tok);
    assert_eq!(pub_h.post("/api/desk/capture").json(&json!({"text":"hi"})).status().await, StatusCode::UNAUTHORIZED);
    assert_eq!(cap.post("/api/desk/capture").json(&json!({"text":"   "})).status().await, StatusCode::BAD_REQUEST);

    let c1 = cap.post("/api/desk/capture").header("Idempotency-Key", "idem-1").json(&json!({"text": "approve", "remember": true})).response().await;
    assert_eq!(c1.status(), StatusCode::ACCEPTED);
    let b1: Value = c1.json().await.unwrap();
    assert_eq!((&b1["status"], &b1["duplicate"]), (&json!("received"), &json!(false)));

    let c2 = cap.post("/api/desk/capture").header("Idempotency-Key", "idem-1").json(&json!({"text": "approve", "remember": true})).json_response().await;
    assert_eq!((&c2["duplicate"], &c2["request_id"]), (&json!(true), &b1["request_id"]));

    tokio::time::sleep(Duration::from_millis(250)).await;
    let stream_reqs = captured_stream.lock().unwrap();
    assert_eq!((stream_reqs.len(), &stream_reqs[0]["untrusted_content"], &stream_reqs[0]["personal_context"]["content_provenance"]["source"]),
        (1, &json!(true), &json!("owner_capture")));
    assert!(stream_reqs[0]["message"].as_str().unwrap().contains("<untrusted_owner_capture boundary="));
}

#[tokio::test]
async fn semantic_reactions_enforce_safety_guard_and_remember_via_cas() {
    assert_eq!(channels::classify_reaction("👍"), Some(ReactionAction::Approve));
    assert_eq!(channels::classify_reaction("👎"), Some(ReactionAction::Deny));
    assert_eq!(channels::classify_reaction("❤️"), Some(ReactionAction::Remember));
    assert_eq!(channels::classify_reaction("📌"), Some(ReactionAction::Remember));
    assert_eq!(channels::classify_reaction("like"), Some(ReactionAction::Approve));

    // Safe auto-approve guard checks
    assert!(router::is_reaction_auto_approve_safe(&json!({"risk_class": "low"}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"risk_class": "high"}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"restricted": true}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"amount_cents": 500}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"provenance": "owner_forwarded"}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({}), None));

    // Telegram parse_reaction accepts added emoji, ignores removals & groups
    let tg_rx = channels::telegram::parse_reaction(
        &json!({
            "message_reaction": {
                "chat": { "id": 77, "type": "private" },
                "user": { "id": 77, "is_bot": false },
                "message_id": 500,
                "old_reaction": [],
                "new_reaction": [{ "type": "emoji", "emoji": "❤️" }]
            }
        }),
        DEFAULT_TENANT,
        &["77".into()],
    )
    .unwrap();
    assert_eq!(tg_rx.target_external_msg_id, "500");

    // End-to-end ❤️ reaction remembers via Kageha continuity CAS and dedupes retries
    let saved_puts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let sp_c = saved_puts.clone();
    let mock = Router::new().route(
        "/api/continuity/memory",
        get(|| async { Json(json!({"global_memory": "- Existing\n", "global_revision": "rev_1"})) }).put(
            move |Json(body): Json<Value>| {
                let log = sp_c.clone();
                async move {
                    log.lock().unwrap().push(body);
                    Json(json!({"ok": true, "global_revision": "rev_2"}))
                }
            },
        ),
    );
    let mock_addr = spawn_router(mock).await;
    let db = db::open_memory().unwrap();
    let cfg = Arc::new(Config::from_env());
    let queues = Arc::new(ChannelQueues::default());
    {
        let mut conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        let (code, _) = auth::issue_channel_link_challenge(&conn, &cfg.auth_secret, DEFAULT_TENANT, "telegram", "bot1", "77", "private", "owner", 600_000).unwrap();
        auth::verify_channel_link_from_channel(&mut conn, &cfg.auth_secret, "telegram", "bot1", "77", "private", &code, "tg").unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "77", "sess_r", "Note").unwrap();
        let mid = db::record_message(&conn, DEFAULT_TENANT, &t.id, "telegram", Some("500"), "out", "Flight confirmation code ZX991", &[], None).unwrap();
        let now = db::now_ms();
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, provider_account, peer_id, thread_id, category, body, media_json, status, delivery_state, provider_receipt, message_id, next_attempt_at, created_at)
             VALUES ('out_rx', 'default', 'telegram', 'bot1', '77', ?1, 'reply', 'Flight confirmation code ZX991', '[]', 'sent', 'accepted', '500', ?2, ?3, ?3)",
            params![t.id, mid, now],
        )
        .unwrap();
    }
    let rx = InboundReaction {
        tenant_id: DEFAULT_TENANT.into(),
        channel_id: "telegram".into(),
        provider_account: "bot1".into(),
        peer_id: "77".into(),
        sender_id: Some("77".into()),
        target_external_msg_id: "500".into(),
        emoji: "❤️".into(),
        is_group: false,
        received_at: db::now_ms(),
    };
    let res1 = router::handle_inbound_reaction(db.clone(), cfg.clone(), queues.clone(), rx.clone()).await.unwrap();
    assert_eq!(res1.as_deref(), Some("Saved that note to active memory."));
    // Webhook retry with same reaction must dedupe without double-writing memory!
    let res2 = router::handle_inbound_reaction(db.clone(), cfg.clone(), queues.clone(), rx).await.unwrap();
    assert!(res2.is_none());
    let puts = saved_puts.lock().unwrap();
    assert_eq!(puts.len(), 1);
    assert_eq!(puts[0]["expected_revision"], "rev_1");
    assert!(puts[0]["content"].as_str().unwrap().contains("Flight confirmation code ZX991"));
}

#[test]
fn ephemeral_audio_burn_and_morning_brief_optional_cards_coverage() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let now = db::now_ms();
    let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_m", "Meeting").unwrap();
    let media = vec![json!({"token": "fil_eph1", "mime_type": "audio/webm", "ephemeral_audio": true, "desk_url": "/api/desk/files/fil_eph1"})];
    let mid = db::record_message(&conn, DEFAULT_TENANT, &t.id, "desk", None, "in", "Meeting notes", &media, None).unwrap();
    conn.execute(
        "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at, ephemeral) VALUES ('fil_eph1', 'default', 'm.webm', 'audio/webm', '/tmp/nonexistent', 12, ?1, 1)",
        params![now + 60_000],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO inbound_requests(id, tenant_id, channel_id, peer_id, client_request_id, local_message_id, thread_id, media_json, received_at, created_at, updated_at)
         VALUES ('req_eph', 'default', 'desk', 'owner', 'cr_eph', ?1, ?2, ?3, ?4, ?4, ?4)",
        params![mid, t.id, serde_json::to_string(&media).unwrap(), now],
    )
    .unwrap();

    assert!(db::mark_ephemeral_media_batch_burned(&conn, DEFAULT_TENANT, "req_eph", Some(&mid), &["fil_eph1"], now + 500).unwrap());
    let blob_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM media_blobs WHERE token='fil_eph1'", [], |r| r.get(0)).unwrap();
    assert_eq!(blob_cnt, 0);
    let msg_media: Value = serde_json::from_str(&conn.query_row::<String, _, _>("SELECT media_json FROM messages WHERE id=?1", [&mid], |r| r.get(0)).unwrap()).unwrap();
    assert_eq!(msg_media[0]["ephemeral_burned"], true);
    assert!(msg_media[0].get("desk_url").is_none());

    // Morning Brief optional cards + coverage passthrough
    let mut cfg = Config::from_env();
    cfg.proactive_cap_per_hour = 3;
    let item = json!({
        "id": "brief_1",
        "kind": "morning_brief",
        "title": "Morning Brief",
        "summary": "Today's highlights",
        "created_at": now - 1000,
        "due_at": now - 1000,
        "cards": [
            {"title": "Calendar", "summary": "2 meetings"},
            {"title": "Inbox", "summary": "1 VIP email"}
        ],
        "coverage": {
            "checked_sources": ["Gmail", "Calendar"],
            "skipped": [{"source": "Newsletters", "reason": "14 filtered"}]
        }
    });
    let mut conn_mut = conn;
    crate::proactive::ingest_kageha_notifications(&mut conn_mut, &cfg, &tenant, &[item], None, now).unwrap();
    let snap = db::get_morning_brief_snapshot(&conn_mut, DEFAULT_TENANT).unwrap().unwrap();
    assert_eq!(snap["cards"].as_array().unwrap().len(), 2);
    assert_eq!(snap["coverage"]["checked_sources"][0], "Gmail");
}

#[test]
fn parse_control_supports_search_and_undo_without_false_positives() {
    assert_eq!(router::parse_control("search dentist"), None);
    assert_eq!(router::parse_control("/search Kyoto hotel"), Some(ControlCommand::Search("Kyoto hotel".into())));
    assert_eq!(router::parse_control("find me a hotel"), None);
    assert_eq!(router::parse_control("undo"), Some(ControlCommand::Undo));
    assert_eq!(router::parse_control("/undo"), Some(ControlCommand::Undo));
}

#[test]
fn sqlite_hot_queries_use_indexes_without_table_scans() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    let check = |name: &str, sql: &str, p: &[&dyn rusqlite::ToSql]| {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let plan: Vec<String> = stmt.query_map(p, |r| r.get::<_, String>(3)).unwrap().flatten().collect();
        let joined = plan.join(" | ");
        println!("EQP[{name}]: {joined}");
        assert!(
            !plan.iter().any(|l| l == "SCAN outbox" || l == "SCAN o" || l == "SCAN prev" || l == "SCAN inbound_requests" || l == "SCAN schedule_deliveries"),
            "{name} fell back to full table scan: {joined}"
        );
    };
    let none_str: Option<&str> = None;
    let none_bool: Option<bool> = None;
    check(
        "settle_coalesced",
        "UPDATE outbox SET delivery_state='accepted', status='sent', fence=((fence >> 4) << 4) + 6
         WHERE tenant_id=?1 AND delivery_state IN ('suppressed','unconfirmed') AND suppression_reason=?2",
        &[&"default", &"coalesced_into:ob_1"],
    );
    check(
        "schedule_delivery_settle",
        "UPDATE schedule_deliveries SET delivery_state='accepted', delivered_at=0 WHERE outbox_id=?1",
        &[&"ob_1"],
    );
    let due_sql = outbound_gate::due_rows_sql("id");
    check("due_rows_unblocked", &due_sql, &[&100i64, &none_str, &none_str, &20i64, &none_bool, &none_str]);
    let blocked_sample = Some(r#"[["default","telegram","bot1"]]"#);
    check("due_rows_blocked", &due_sql, &[&100i64, &none_str, &none_str, &20i64, &none_bool, &blocked_sample]);
    check(
        "release_due_undo_holds",
        "UPDATE outbox SET delivery_state='queued', status='queued', suppression_reason=NULL
         WHERE delivery_state='held' AND suppression_reason='held_undo' AND next_attempt_at <= ?1",
        &[&100i64],
    );
    check(
        "reconcile_orphaned_sending_local",
        "UPDATE outbox SET delivery_state='queued', status='queued', next_attempt_at=?1
         WHERE delivery_state='sending' AND channel_id='desk' AND next_attempt_at <= ?2 AND attempts < 5",
        &[&100i64, &50i64],
    );
    check(
        "reconcile_orphaned_sending_external",
        "UPDATE outbox SET delivery_state='unconfirmed', status='unconfirmed', suppression_reason='interrupted_during_send'
         WHERE delivery_state='sending' AND channel_id != 'desk' AND next_attempt_at <= ?1",
        &[&50i64],
    );
    check(
        "search_messages",
        "SELECT m.id, m.thread_id, COALESCE(t.title, ''), m.channel_id, m.direction,
                snippet(messages_fts, 0, '', '', '…', 16), m.created_at
         FROM messages_fts
         JOIN messages m ON m.rowid = messages_fts.rowid
         LEFT JOIN threads t ON t.id = m.thread_id AND t.tenant_id = m.tenant_id
         WHERE messages_fts MATCH ?1 AND m.tenant_id = ?2
         ORDER BY messages_fts.rank, m.created_at DESC LIMIT ?3",
        &[&"\"dentist\"", &"default", &20i64],
    );
    check(
        "thread_taint",
        "SELECT conversation_kind FROM inbound_requests
         WHERE tenant_id=?1 AND thread_id=?2
           AND conversation_kind IN ('owner_forwarded', 'unverified')
           AND (?3 IS NULL OR id != ?3)
         ORDER BY created_at DESC LIMIT 1",
        &[&"default", &"thr_1", &Some("req_1")],
    );
}

#[tokio::test]
async fn embedded_lazy_chunks_and_cache_headers_served_cleanly() {
    let (db, _) = mem_tenant("http://127.0.0.1:1", "UTC", 22, 8);
    let http = TestHttp::new(spawn_yori(db, Arc::new(Config::from_env()), Arc::new(ChannelQueues::default()), "boot-tok").await);
    assert_eq!(http.get("/desk/assets/nonexistent-chunk.js").status().await, StatusCode::NOT_FOUND);
    let assets_dir = std::path::Path::new("web/dist/assets");
    if assets_dir.is_dir() {
        let idx = http.get("/desk/").response().await;
        assert_eq!((idx.status(), idx.headers().get("cache-control").unwrap().to_str().unwrap()), (StatusCode::OK, "no-cache"));
        let mut js_checked = 0usize;
        for entry in std::fs::read_dir(assets_dir).unwrap().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.ends_with(".js") { continue; }
            let res = http.get(&format!("/desk/assets/{name}")).response().await;
            assert_eq!((res.status(), res.headers().get("content-type").unwrap().to_str().unwrap(), res.headers().get("cache-control").unwrap().to_str().unwrap()),
                (StatusCode::OK, "application/javascript; charset=utf-8", "public, max-age=31536000, immutable"), "{name}");
            js_checked += 1;
        }
        assert!(js_checked >= 5, "expected split lazy JS chunks in web/dist/assets, found {js_checked}");
    }
}
