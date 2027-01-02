use super::*;
use crate::integration_tests::{mock_session_perms, spawn_router, spawn_yori, TestHttp, TestRequest};
use axum::{extract::{Path as AxumPath, Query as AxumQuery}, http::StatusCode, routing::{delete, get, post}, Json, Router};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{atomic::{AtomicBool, AtomicUsize, Ordering}, Arc, Mutex};

fn fresh_cfg(dir: &std::path::Path, mode: config::Mode) -> Config {
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.to_path_buf();
    cfg.mode = mode;
    (cfg.kageha_url, cfg.kageha_token) = (None, None);
    cfg
}

async fn spawn_staff_desk(mock: Router, boot: &str, seed_thread: Option<(&str, &str)>) -> (tempfile::TempDir, db::Db, TestHttp, String) {
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tid = {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        seed_thread.map(|(sid, title)| db::create_thread(&conn, db::DEFAULT_TENANT, "desk", "owner", sid, title).unwrap().id).unwrap_or_default()
    };
    let addr = spawn_yori(db.clone(), Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), boot).await;
    (dir, db, TestHttp::bearer(addr, boot), tid)
}

fn seed_delegated_desk_approval(conn: &rusqlite::Connection, session_id: &str, decision_id: &str, meta: Value) {
    let thr = db::create_thread(conn, db::DEFAULT_TENANT, "desk", "owner", session_id, "Delegated").unwrap();
    db::upsert_pending_decision(conn, db::DEFAULT_TENANT, None, &thr.id, session_id, Some("t1"), "approval", decision_id, "Send draft", Some(db::now_ms() + 600_000), Some(2), Some(&meta.to_string())).unwrap();
}

#[tokio::test]
async fn generic_kageha_proxy_forbids_agents_teams_and_jobs() {
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let (_d, _db, http, _) = spawn_staff_desk(Router::new().fallback(move || { let h = h.clone(); async move { h.fetch_add(1, Ordering::SeqCst); Json(json!({"ok": true})) } }), "boot-proxy", None).await;
    for path in ["agents", "agents/researcher", "teams", "teams/panel", "jobs", "jobs/j1/cancel"] {
        assert_eq!(http.get(&format!("/api/desk/kageha/{path}")).status().await, StatusCode::FORBIDDEN);
    }
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn staff_preset_save_rejects_main_draft_and_unknown_preset_and_locks_allowlist() {
    let saved = Arc::new(Mutex::new(Vec::<Value>::new()));
    let (s_post, s_put) = (saved.clone(), saved.clone());
    let mock = Router::new()
        .route("/api/agents", get(|| async { Json(json!({"agents": [{"id": "main", "name": "Kageha"}, {"id": "tampered", "name": "Tampered", "yori_preset": "researcher", "tool_policy": {"allow": ["web_search", "shell"]}, "revision": 4}]})) })
            .post(move |Json(b): Json<Value>| {
                let s = s_post.clone();
                async move {
                    let mut list = s.lock().unwrap();
                    if list.iter().any(|d| d["id"] == b["id"]) { return (StatusCode::CONFLICT, Json(json!({"error": "Agent already exists"}))); }
                    list.push(b.clone());
                    (StatusCode::OK, Json(json!({"agent": {"id": b["id"], "revision": 1}})))
                }
            }))
        .route("/api/agents/{id}", axum::routing::put(move |AxumPath(id): AxumPath<String>, Json(b): Json<Value>| {
            let s = s_put.clone();
            async move { s.lock().unwrap().push(b); (StatusCode::OK, Json(json!({"agent": {"id": id, "revision": 2}}))) }
        }));
    let (_d, _db, http, _) = spawn_staff_desk(mock, "boot-staff", None).await;

    for (bad_id, expected) in [("main", StatusCode::BAD_REQUEST), ("draft", StatusCode::METHOD_NOT_ALLOWED)] {
        assert_eq!(http.put(&format!("/api/desk/staff/{bad_id}")).json(&json!({"preset": "researcher", "name": "Bad"})).status().await, expected);
    }
    for bad_preset in ["god_mode", "analyst"] {
        assert_eq!(http.put("/api/desk/staff/researcher").json(&json!({"preset": bad_preset, "name": "Bad"})).status().await, StatusCode::BAD_REQUEST);
    }

    let listed = http.get("/api/desk/staff").json_response().await;
    assert_eq!((&listed["staff"][0]["id"], &listed["staff"][0]["preset"], &listed["staff"][0]["read_only"]), (&json!("tampered"), &json!("custom"), &json!(false)));

    assert_eq!(http.put("/api/desk/staff/researcher").json(&json!({"preset": "researcher", "name": "Web Researcher", "tool_policy": {"allow": ["shell", "integration_read"], "deny": []}})).status().await, StatusCode::OK);
    assert_eq!(http.put("/api/desk/staff/researcher").json(&json!({"preset": "researcher", "name": "Overwrite Attempt"})).status().await, StatusCode::CONFLICT);
    assert_eq!(http.put("/api/desk/staff/researcher").json(&json!({"preset": "researcher", "name": "Web Researcher v2", "expected_revision": 1})).status().await, StatusCode::OK);

    let docs = saved.lock().unwrap();
    assert_eq!(docs.len(), 2);
    let allow: Vec<&str> = docs[0]["tool_policy"]["allow"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    let deny: Vec<&str> = docs[0]["tool_policy"]["deny"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert!(allow.contains(&"web_search") && allow.contains(&"web_fetch") && !allow.contains(&"shell") && !allow.contains(&"integration_read") && !allow.contains(&"read_file"));
    assert!(deny.contains(&"shell") && deny.contains(&"integration_read") && deny.contains(&"agent_spawn"));
    assert_eq!((&docs[0]["skills_restricted_to_pinned"], &docs[1]["expected_revision"]), (&json!(true), &json!(1)));
}

#[tokio::test]
async fn staff_draft_extracts_only_description_and_prompt_never_policy_or_grants() {
    let mock = Router::new().route("/api/agents/draft", post(|| async {
        Json(json!({"draft": {"description": "Tracks refundable fares.", "system_prompt": "Compare refundable flights and never book.", "tool_policy": {"allow": ["shell", "browser"]}, "model_preferences": {"default": "expensive"}, "grants": ["full"]}}))
    }));
    let (_d, _db, http, _) = spawn_staff_desk(mock, "boot-draft", None).await;
    let resp = http.post("/api/desk/staff/draft").json(&json!({"prompt": "Hire a flight researcher"})).response().await;
    assert_eq!(resp.status(), StatusCode::OK);
    let b: Value = resp.json().await.unwrap();
    assert_eq!((&b["draft"]["description"], &b["draft"]["system_prompt"]), (&json!("Tracks refundable fares."), &json!("Compare refundable flights and never book.")));
    assert!(b["draft"].get("tool_policy").is_none() && b["draft"].get("model_preferences").is_none() && b["draft"].get("grants").is_none());
}

#[tokio::test]
async fn staff_thread_family_is_scoped_redacted_and_rejects_foreign_job_stop() {
    let (cancel_calls, job_stopped) = (Arc::new(Mutex::new(Vec::<(String, Value)>::new())), Arc::new(AtomicBool::new(false)));
    let (cc, js1, js2) = (cancel_calls.clone(), job_stopped.clone(), job_stopped.clone());
    let mock = Router::new()
        .route("/api/jobs", get(move |AxumQuery(q): AxumQuery<HashMap<String, String>>| {
            let js = js1.clone();
            async move {
                assert_eq!(q.get("session_id").map(String::as_str), Some("sess-thr-a"));
                let st = if js.load(Ordering::SeqCst) { "cancelled" } else { "running" };
                Json(json!({"jobs": [{"id": "job-a1", "title": "Researcher", "state": st, "revision": 3, "root_session_id": "sess-thr-a", "objective": "SECRET_RAW_OBJECTIVE", "result": {"message": "SECRET_RAW_RESULT"}, "handoff": {"token": "SECRET_HANDOFF"}, "spec": {"persona_id": "researcher", "read_only": true}, "progress": {"turn_id": "t-w1", "elapsed_s": 14.2, "current_tool": {"label": "web search"}}}]}))
            }
        }))
        .route("/api/jobs/{id}/cancel", post(move |AxumPath(id): AxumPath<String>, Json(b): Json<Value>| {
            let (cc, js) = (cc.clone(), js2.clone());
            async move { cc.lock().unwrap().push((id.clone(), b)); js.store(true, Ordering::SeqCst); Json(json!({"ok": true, "job_id": id, "cancelled": true})) }
        }));
    let (_d, _db, http, tid) = spawn_staff_desk(mock, "boot-fam", Some(("sess-thr-a", "Review A"))).await;

    let list = http.get(&format!("/api/desk/threads/{tid}/staff")).response().await;
    assert_eq!(list.status(), StatusCode::OK);
    let text = list.text().await.unwrap();
    assert!(!text.contains("SECRET_RAW_OBJECTIVE") && !text.contains("SECRET_RAW_RESULT") && !text.contains("SECRET_HANDOFF"));
    let parsed: Value = serde_json::from_str(&text).unwrap();
    assert_eq!((&parsed["workers"][0]["title"], &parsed["workers"][0]["read_only"], &parsed["workers"][0]["current_tool"]), (&json!("Researcher"), &json!(true), &json!("web search")));

    assert_eq!(http.post(&format!("/api/desk/threads/{tid}/staff/job-foreign/stop")).status().await, StatusCode::NOT_FOUND);
    assert_eq!(http.post(&format!("/api/desk/threads/{tid}/staff/job-a1/stop")).json(&json!({"expected_revision": 2, "expected_turn_id": "t-w1"})).status().await, StatusCode::CONFLICT);
    assert!(cancel_calls.lock().unwrap().is_empty());

    let active_only = api::desk::project_only_active_staff_workers(&json!({"jobs": [{"id": "j-done", "title": "Old", "state": "succeeded"}, {"id": "j-live", "title": "Live", "state": "running"}]}));
    assert_eq!((active_only.len(), active_only[0].id.as_str()), (1, "j-live"));

    let stopped = http.post(&format!("/api/desk/threads/{tid}/staff/job-a1/stop")).json(&json!({"expected_revision": 3, "expected_turn_id": "t-w1"})).json_response().await;
    assert_eq!(stopped["status"], "stopped");
    let calls = cancel_calls.lock().unwrap();
    assert_eq!((calls.len(), calls[0].0.as_str(), &calls[0].1["expected_root_session_id"], &calls[0].1["expected_revision"], &calls[0].1["expected_turn_id"]), (1, "job-a1", &json!("sess-thr-a"), &json!(3), &json!("t-w1")));
}

#[tokio::test]
async fn hub_shared_kageha_url_disables_staff_for_aliases_and_disabled_tenants() {
    assert_eq!(api::desk::canonical_kageha_endpoint("http://localhost:9999/"), api::desk::canonical_kageha_endpoint("http://127.0.0.1:9999"));
    assert_eq!(api::desk::canonical_kageha_endpoint("http://[::1]:9999"), api::desk::canonical_kageha_endpoint("http://127.0.0.1:9999"));
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tok_a = {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://localhost:9999/", "", "UTC", 0, 0).unwrap();
        conn.execute("INSERT INTO tenants(id, slug, status, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at) VALUES ('tenant-b', 'tenant-b', 'disabled', 'http://127.0.0.1:9999', '', 'UTC', 0, 0, ?1)", [db::now_ms()]).unwrap();
        auth::create_session(&conn, db::DEFAULT_TENANT, "owner").unwrap()
    };
    let http = TestHttp::bearer(spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Hub)), Arc::new(ChannelQueues::default()), "boot-hub").await, &tok_a);
    assert_eq!(http.get("/api/desk/staff").status().await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn delegated_and_specialist_approvals_block_reactions_and_non_once_scopes() {
    assert!(!router::is_reaction_auto_approve_safe(&Value::Null, Some(1)) && router::approval_requires_explicit_id(&Value::Null));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"delegated": true, "risk_class": "low"}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"risk_class": "specialist"}), Some(1)));
    assert!(router::is_reaction_auto_approve_safe(&json!({"risk_class": "low"}), Some(1)));

    let body = turn_runner::format_approval_body("Send vendor questions", "A72", "https://desk.test", &json!({"delegated": true, "worker_title": "Inbox Analyst", "risk_class": "specialist"}));
    assert!(body.contains("Inbox Analyst (delegated by Yori)") && body.contains("Reply \"approve A72\" or \"deny A72\""));

    let mock = Router::new().route("/api/approvals", post(|| async { Json(json!({"ok": true, "approval_id": "app-del-1", "approved": true, "scope": "once"})) }));
    let (_d, db, http, _) = spawn_staff_desk(mock, "boot-ap", None).await;
    seed_delegated_desk_approval(&db.lock().unwrap(), "sess-ap", "app-del-1", json!({"delegated": true, "worker_title": "Inbox Analyst", "eligible_scopes": ["once", "session"]}));
    for bad_scope in ["session", "full"] {
        assert_eq!(http.post("/api/desk/approvals/app-del-1").json(&json!({"decision": "approve", "scope": bad_scope, "expected_revision": 2})).status().await, StatusCode::BAD_REQUEST);
    }
    assert_eq!(http.post("/api/desk/approvals/app-del-1").json(&json!({"decision": "approve", "scope": "once", "expected_revision": 2})).status().await, StatusCode::OK);
}

#[tokio::test]
async fn awaiting_workers_discloses_incomplete_and_ordinary_chat_makes_zero_job_calls() {
    let (job_hits, awaiting, seq) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
    let (jh, aw, sq) = (job_hits.clone(), awaiting.clone(), seq.clone());
    let mock = mock_session_perms("sess-solo")
        .route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "t-solo"})) }))
        .route("/api/sessions/{id}/events", get(move || {
            let (aw, sq) = (aw.clone(), sq.clone());
            async move {
                let s = sq.fetch_add(1, Ordering::SeqCst) + 1;
                Json(json!({"events": [{"sequence": s, "type": "done", "payload": {"message": "Initial summary.", "awaiting_workers": aw.load(Ordering::SeqCst)}}], "next_after": s, "live": {"running": false}, "turn": {"status": "completed", "native_status": "completed"}}))
            }
        }))
        .route("/api/sessions/{id}/turns/{tid}", get(|| async { Json(json!({"status": "completed", "answer": "Initial summary."})) }))
        .route("/api/jobs", get(move || { let jh = jh.clone(); async move { jh.fetch_add(1, Ordering::SeqCst); Json(json!({"jobs": []})) } }))
        .route("/api/agents/{id}", delete(|| async { Json(json!({"ok": true})) }));
    let (_d, _db, http, _) = spawn_staff_desk(mock, "boot-aw", None).await;

    let r1 = http.post("/api/desk/send").json(&json!({"text": "Hello solo", "client_send_id": "solo-1"})).json_response().await;
    assert_eq!((&r1["reply"], job_hits.load(Ordering::SeqCst)), (&json!("Initial summary."), 0));

    awaiting.store(true, Ordering::SeqCst);
    let r2 = http.post("/api/desk/send").json(&json!({"text": "Run staff check", "client_send_id": "solo-2"})).json_response().await;
    assert!(r2["reply"].as_str().unwrap_or("").contains("wait limit"));
}

#[tokio::test]
async fn stop_staff_reports_already_finished_when_kageha_returns_cancelled_false() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Router::new()
        .route("/api/jobs", get(move || {
            let st = if calls.fetch_add(1, Ordering::SeqCst) == 0 { "running" } else { "succeeded" };
            async move { Json(json!({"jobs": [{"id": "job-race", "title": "Researcher", "state": st, "revision": 1, "spec": {"read_only": true}, "progress": {"turn_id": "t-r1"}}]})) }
        }))
        .route("/api/jobs/{id}/cancel", post(|| async { Json(json!({"ok": true, "job_id": "job-race", "cancelled": false})) }));
    let (_d, _db, http, tid) = spawn_staff_desk(mock, "boot-race", Some(("sess-race", "Race"))).await;
    let res = http.post(&format!("/api/desk/threads/{tid}/staff/job-race/stop")).json(&json!({"expected_revision": 1, "expected_turn_id": "t-r1"})).json_response().await;
    assert_eq!(res["status"], "already_finished");
}

#[test]
fn status_card_requires_explicit_id_for_single_delegated_approval_and_lists_staff_workers() {
    let now = 1_760_000_000_000i64;
    let thr = db::ThreadRow { id: "thr-1".into(), tenant_id: db::DEFAULT_TENANT.into(), channel_id: "desk".into(), peer_id: "owner".into(), kageha_session_id: "sess-1".into(), title: "Vendor check".into(), state: "working".into(), waiting_for: None, last_turn_id: Some("t1".into()), last_event_seq: 1, pending_rest: None, updated_at: now, last_context_tokens: None, last_owner_at: now };
    let pending = vec![db::PendingDecisionRow { id: "pd-1".into(), tenant_id: db::DEFAULT_TENANT.into(), request_id: None, thread_id: "thr-1".into(), kageha_session_id: "sess-1".into(), turn_id: Some("t1".into()), kind: "approval".into(), decision_id: "A91".into(), detail: "Send vendor email".into(), status: "pending".into(), expected_revision: Some(2), meta_json: json!({"delegated": true, "worker_title": "Inbox Analyst"}).to_string(), expires_at: None, created_at: now - 30_000, updated_at: now }];
    let staff_map = HashMap::from([("thr-1".into(), vec![router::ActiveStaffWorker { id: "j-1".into(), title: "Researcher".into(), state: "running".into(), read_only: true, current_tool: Some("web_search".into()), elapsed_s: 12, can_cancel: true, revision: Some(1), turn_id: Some("t-w1".into()) }])]);
    let card = router::format_status_card(&[&thr], &HashMap::new(), &staff_map, &HashMap::from([("thr-1".to_string(), now - 45_000)]), &pending, now);
    assert!(card.contains("reply \"approve A91\" or \"deny A91\"") && !card.contains("reply \"approve\" or \"deny\"") && card.contains("staff · Researcher: web_search (12s)"));
}

#[tokio::test]
async fn bare_approve_on_delegated_approval_is_blocked_without_calling_kageha() {
    let approval_hits = Arc::new(AtomicUsize::new(0));
    let ah = approval_hits.clone();
    let mock_addr = spawn_router(Router::new().route("/api/approvals", post(move || { let ah = ah.clone(); async move { ah.fetch_add(1, Ordering::SeqCst); Json(json!({"ok": true})) } }))).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        seed_delegated_desk_approval(&conn, "sess-bare", "app-del-bare", json!({"delegated": true, "worker_title": "Inbox Analyst"}));
    }
    let reply = router::handle_inbound(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), crate::channels::InboundMessage::new(db::DEFAULT_TENANT, "desk", "owner", "approve")).await.unwrap();
    assert!(reply.contains("Inbox Analyst") && reply.contains("approve app-del-bare") && approval_hits.load(Ordering::SeqCst) == 0);
}

#[tokio::test]
async fn delete_staff_forwards_expected_revision_and_rejects_reserved_or_malformed_revision() {
    let deletes = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let dl = deletes.clone();
    let mock = Router::new().route("/api/agents/{id}", delete(move |AxumPath(id): AxumPath<String>, body: axum::body::Bytes| {
        let dl = dl.clone();
        async move { dl.lock().unwrap().push((id.clone(), serde_json::from_slice(&body).unwrap_or(Value::Null))); Json(json!({"deleted": true, "id": id})) }
    }));
    let (_d, _db, http, _) = spawn_staff_desk(mock, "boot-del", None).await;
    for (path, expected) in [("main", StatusCode::BAD_REQUEST), ("draft", StatusCode::METHOD_NOT_ALLOWED), ("researcher?expected_revision=abc", StatusCode::BAD_REQUEST)] {
        assert_eq!(http.delete(&format!("/api/desk/staff/{path}")).status().await, expected);
    }
    assert!(deletes.lock().unwrap().is_empty());
    assert_eq!(http.delete("/api/desk/staff/researcher?expected_revision=3").status().await, StatusCode::OK);
    let calls = deletes.lock().unwrap();
    assert_eq!((calls.len(), calls[0].0.as_str(), &calls[0].1), (1, "researcher", &json!({"expected_revision": 3})));
}

#[tokio::test]
async fn put_staff_update_propagates_409_and_rejects_mismatched_receipt_id_with_502() {
    let mock = Router::new().route("/api/agents/{id}", axum::routing::put(|AxumPath(id): AxumPath<String>, Json(b): Json<Value>| async move {
        match b["expected_revision"].as_i64() {
            Some(1) => (StatusCode::CONFLICT, Json(json!({"error": "stale revision"}))),
            Some(2) => (StatusCode::OK, Json(json!({"agent": {"id": "wrong-id", "revision": 3}}))),
            _ => (StatusCode::OK, Json(json!({"agent": {"id": id, "revision": 4}}))),
        }
    }));
    let (_d, _db, http, _) = spawn_staff_desk(mock, "boot-cas", None).await;
    for (rev, expected) in [(json!(1), StatusCode::CONFLICT), (json!(2), StatusCode::BAD_GATEWAY), (json!(3), StatusCode::OK), (json!("nope"), StatusCode::BAD_REQUEST)] {
        assert_eq!(http.put("/api/desk/staff/researcher").json(&json!({"preset": "researcher", "name": "Researcher", "expected_revision": rev})).status().await, expected);
    }
}

#[tokio::test]
async fn expert_hardening_regressions() {
    let projected = api::desk::project_active_staff_workers(&json!({"jobs": [{"id": "j-untitled", "label": "SECRET_PRIVATE_OBJECTIVE_DO_NOT_LEAK", "state": "running", "spec": {"persona_id": "skeptic", "read_only": true}}]}));
    assert_eq!((projected.len(), projected[0].title.as_str()), (1, "skeptic"));

    for bad in [json!({}), json!({"delegated": "true", "risk_class": "low"}), json!({"restricted": "yes", "risk_class": "low"}), json!({"risk_class": 123})] {
        assert!(!router::is_reaction_auto_approve_safe(&bad, Some(1)));
    }
    assert!(router::approval_requires_explicit_id(&json!({"delegated": "true"})));

    let expected = Some("http://loopback:9999".to_string());
    for alias in ["http://localhost:9999/", "http://127.0.0.1:09999", "http://[0:0:0:0:0:0:0:1]:9999", "http://[::ffff:127.0.0.1]:9999"] {
        assert_eq!(api::desk::canonical_kageha_endpoint(alias), expected);
    }
    assert_eq!((api::desk::canonical_kageha_endpoint("not-a-url"), api::desk::canonical_kageha_endpoint("ftp://127.0.0.1:9999")), (None, None));

    let q = ChannelQueues::default();
    let (_, g0) = q.staff_snapshot_for_tenant("t1");
    q.update_staff_workers("t1", "thr1", projected);
    let (w1, g1) = q.staff_snapshot_for_tenant("t1");
    assert_eq!((g1, w1.get("thr1").map(Vec::len)), (g0 + 1, Some(1)));

    let mock = Router::new()
        .route("/api/jobs", get(|| async { Json(json!({"jobs": [{"id": "j1", "title": "Skeptic", "state": "running", "revision": 2, "progress": {"turn_id": "t1"}}]})) }))
        .route("/api/jobs/{id}/cancel", post(|| async { Json(json!({"ok": true, "job_id": "wrong-job", "cancelled": true})) }));
    let (_d, _db, http, tid) = spawn_staff_desk(mock, "boot-r1", Some(("sess-r1", "R1"))).await;
    assert_eq!(http.put("/api/desk/staff/skeptic").json(&json!({"preset": "researcher", "name": "Skeptic with Web", "expected_revision": 1})).status().await, StatusCode::BAD_REQUEST);
    for (body, st) in [(json!({"expected_revision": "bad"}), StatusCode::BAD_REQUEST), (json!({"expected_turn_id": 123}), StatusCode::BAD_REQUEST), (json!({"expected_revision": 2, "expected_turn_id": "t1"}), StatusCode::BAD_GATEWAY)] {
        assert_eq!(http.post(&format!("/api/desk/threads/{tid}/staff/j1/stop")).json(&body).status().await, st);
    }

    for bad_meta in [json!({"risk_class": "low", "amount_cents": "500"}), json!({"risk_class": "low", "provenance": 123}), json!({"risk_class": "low", "delegated": null})] {
        assert!(!router::is_reaction_auto_approve_safe(&turn_runner::extract_approval_meta(&bad_meta), Some(1)));
    }
    assert!(router::is_reaction_auto_approve_safe(&turn_runner::extract_approval_meta(&json!({"risk_class": "low", "delegated": false, "restricted": false})), Some(1)));
}

#[tokio::test]
async fn stop_staff_returns_502_on_missing_receipt_job_id_and_unconfirmed_when_followup_omits_job() {
    let (calls, cancel_n) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let mock = Router::new()
        .route("/api/jobs", get(move || {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if matches!(n, 0 | 1 | 3) { Json(json!({"jobs": [{"id": "j-vanish", "title": "Researcher", "state": "running", "revision": 1, "progress": {"turn_id": "t1"}}]})) }
                else if n == 2 { Json(json!({"jobs": []})) }
                else { Json(json!({"jobs": [{"id": "j-vanish", "title": "Researcher", "revision": 1}]})) }
            }
        }))
        .route("/api/jobs/{id}/cancel", post(move || {
            let n = cancel_n.fetch_add(1, Ordering::SeqCst);
            async move { if n == 0 { Json(json!({"ok": true, "cancelled": true})) } else { Json(json!({"ok": true, "job_id": "j-vanish", "cancelled": true})) } }
        }));
    let (_d, _db, http, tid) = spawn_staff_desk(mock, "boot-van", Some(("sess-van", "Vanish"))).await;
    let url = format!("/api/desk/threads/{tid}/staff/j-vanish/stop");
    let body = json!({"expected_revision": 1, "expected_turn_id": "t1"});
    assert_eq!(http.post(&url).json(&body).status().await, StatusCode::BAD_GATEWAY);
    for _ in 0..2 {
        assert_eq!(http.post(&url).json(&body).json_response().await["status"], "unconfirmed");
    }
}
