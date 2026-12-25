use super::*;
use crate::integration_tests::{spawn_router, spawn_yori};
use axum::{
    extract::{Path as AxumPath, Query as AxumQuery},
    http::StatusCode,
    routing::{delete, get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

fn fresh_cfg(dir: &std::path::Path, mode: config::Mode) -> Config {
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.to_path_buf();
    cfg.mode = mode;
    cfg.kageha_url = None;
    cfg.kageha_token = None;
    cfg
}

#[tokio::test]
async fn generic_kageha_proxy_forbids_agents_teams_and_jobs() {
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let mock = Router::new().fallback(move || {
        let h = h.clone();
        async move {
            h.fetch_add(1, Ordering::SeqCst);
            Json(json!({"ok": true}))
        }
    });
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    }
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-proxy").await;
    let client = reqwest::Client::new();

    for path in ["agents", "agents/researcher", "teams", "teams/panel", "jobs", "jobs/j1/cancel"] {
        let resp = client
            .get(format!("http://{addr}/api/desk/kageha/{path}"))
            .bearer_auth("boot-proxy")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "raw proxy must forbid {path}");
    }
    assert_eq!(hits.load(Ordering::SeqCst), 0, "forbidden proxy routes must never hit Kageha");
}

#[tokio::test]
async fn staff_preset_save_rejects_main_draft_and_unknown_preset_and_locks_allowlist() {
    let saved = Arc::new(Mutex::new(Vec::<Value>::new()));
    let s_post = saved.clone();
    let s_put = saved.clone();
    let mock = Router::new()
        .route(
            "/api/agents",
            get(|| async {
                Json(json!({
                    "agents": [
                        {"id": "main", "name": "Kageha"},
                        {
                            "id": "tampered",
                            "name": "Tampered",
                            "yori_preset": "researcher",
                            "tool_policy": {"allow": ["web_search", "shell"]},
                            "revision": 4
                        }
                    ]
                }))
            })
            .post(move |Json(body): Json<Value>| {
                let s = s_post.clone();
                async move {
                    let mut list = s.lock().unwrap();
                    if list.iter().any(|d| d["id"] == body["id"]) {
                        return (StatusCode::CONFLICT, Json(json!({"error": "Agent already exists"})));
                    }
                    list.push(body.clone());
                    (StatusCode::OK, Json(json!({"agent": {"id": body["id"], "revision": 1}})))
                }
            }),
        )
        .route(
            "/api/agents/{id}",
            axum::routing::put(move |AxumPath(id): AxumPath<String>, Json(body): Json<Value>| {
                let s = s_put.clone();
                async move {
                    s.lock().unwrap().push(body);
                    (StatusCode::OK, Json(json!({"agent": {"id": id, "revision": 2}})))
                }
            }),
        );
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    }
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-staff").await;
    let client = reqwest::Client::new();

    // Reject reserved "main" (400), reserved "draft" (405 via POST-only draft route + valid_staff_id), and unknown preset.
    for (bad_id, expected) in [("main", StatusCode::BAD_REQUEST), ("draft", StatusCode::METHOD_NOT_ALLOWED)] {
        let r = client
            .put(format!("http://{addr}/api/desk/staff/{bad_id}"))
            .bearer_auth("boot-staff")
            .json(&json!({"preset": "researcher", "name": "Bad"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), expected, "must reject reserved id {bad_id}");
    }
    for bad_preset in ["god_mode", "analyst"] {
        let r = client
            .put(format!("http://{addr}/api/desk/staff/researcher"))
            .bearer_auth("boot-staff")
            .json(&json!({"preset": bad_preset, "name": "Bad"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "must reject preset {bad_preset}");
    }

    // List derives read_only from effective tool_policy, NEVER trusting stale yori_preset label!
    let listed: Value = client
        .get(format!("http://{addr}/api/desk/staff"))
        .bearer_auth("boot-staff")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["staff"][0]["id"], "tampered");
    assert_eq!(listed["staff"][0]["preset"], "custom");
    assert_eq!(listed["staff"][0]["read_only"], false);

    // Create-only researcher save ignores client tool_policy and enforces server allowlist.
    let ok = client
        .put(format!("http://{addr}/api/desk/staff/researcher"))
        .bearer_auth("boot-staff")
        .json(&json!({
            "preset": "researcher",
            "name": "Web Researcher",
            "tool_policy": {"allow": ["shell", "integration_read"], "deny": []},
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    // Duplicate create without expected_revision must 409 Conflict instead of silently overwriting!
    let dup = client
        .put(format!("http://{addr}/api/desk/staff/researcher"))
        .bearer_auth("boot-staff")
        .json(&json!({"preset": "researcher", "name": "Overwrite Attempt"}))
        .send()
        .await
        .unwrap();
    assert_eq!(dup.status(), StatusCode::CONFLICT);

    // Explicit expected_revision performs PUT CAS update.
    let upd = client
        .put(format!("http://{addr}/api/desk/staff/researcher"))
        .bearer_auth("boot-staff")
        .json(&json!({"preset": "researcher", "name": "Web Researcher v2", "expected_revision": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(upd.status(), StatusCode::OK);

    let docs = saved.lock().unwrap();
    assert_eq!(docs.len(), 2);
    let allow: Vec<&str> = docs[0]["tool_policy"]["allow"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    let deny: Vec<&str> = docs[0]["tool_policy"]["deny"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert!(!allow.is_empty(), "allowlist must never be empty");
    assert!(allow.contains(&"web_search") && allow.contains(&"web_fetch"));
    assert!(!allow.contains(&"shell") && !allow.contains(&"integration_read") && !allow.contains(&"read_file"));
    assert!(deny.contains(&"shell") && deny.contains(&"integration_read") && deny.contains(&"agent_spawn"));
    assert_eq!(docs[0]["skills_restricted_to_pinned"], true);
    assert_eq!(docs[1]["expected_revision"], 1);
}

#[tokio::test]
async fn staff_draft_extracts_only_description_and_prompt_never_policy_or_grants() {
    let mock = Router::new().route(
        "/api/agents/draft",
        post(|| async {
            Json(json!({
                "draft": {
                    "description": "Tracks refundable fares.",
                    "system_prompt": "Compare refundable flights and never book.",
                    "tool_policy": {"allow": ["shell", "browser"]},
                    "model_preferences": {"default": "expensive"},
                    "grants": ["full"]
                }
            }))
        }),
    );
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    }
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-draft").await;
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/desk/staff/draft"))
        .bearer_auth("boot-draft")
        .json(&json!({"prompt": "Hire a flight researcher"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["draft"]["description"], "Tracks refundable fares.");
    assert_eq!(body["draft"]["system_prompt"], "Compare refundable flights and never book.");
    assert!(body["draft"].get("tool_policy").is_none());
    assert!(body["draft"].get("model_preferences").is_none());
    assert!(body["draft"].get("grants").is_none());
}

#[tokio::test]
async fn staff_thread_family_is_scoped_redacted_and_rejects_foreign_job_stop() {
    let cancel_calls = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let job_stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (cc, js) = (cancel_calls.clone(), job_stopped.clone());
    let mock = Router::new()
        .route(
            "/api/jobs",
            get(move |AxumQuery(q): AxumQuery<HashMap<String, String>>| {
                let js = js.clone();
                async move {
                    let sid = q.get("session_id").cloned().unwrap_or_default();
                    assert_eq!(sid, "sess-thr-a", "Yori must pass exact thread session_id");
                    let st = if js.load(Ordering::SeqCst) { "cancelled" } else { "running" };
                    Json(json!({
                        "jobs": [{
                            "id": "job-a1",
                            "title": "Researcher",
                            "state": st,
                            "revision": 3,
                            "root_session_id": "sess-thr-a",
                            "objective": "SECRET_RAW_OBJECTIVE",
                            "result": {"message": "SECRET_RAW_RESULT"},
                            "handoff": {"token": "SECRET_HANDOFF"},
                            "spec": {"persona_id": "researcher", "read_only": true},
                            "progress": {"turn_id": "t-w1", "elapsed_s": 14.2, "current_tool": {"label": "web search"}}
                        }]
                    }))
                }
            }),
        )
        .route(
            "/api/jobs/{id}/cancel",
            post(move |AxumPath(id): AxumPath<String>, Json(body): Json<Value>| {
                let cc = cc.clone();
                let js = job_stopped.clone();
                async move {
                    cc.lock().unwrap().push((id.clone(), body));
                    js.store(true, Ordering::SeqCst);
                    Json(json!({"ok": true, "job_id": id, "cancelled": true}))
                }
            }),
        );
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        db::create_thread(&conn, db::DEFAULT_TENANT, "desk", "owner", "sess-thr-a", "Review A").unwrap();
    }
    let tid = {
        let conn = db.lock().unwrap();
        db::list_threads_for_tenant(&conn, db::DEFAULT_TENANT, 5).unwrap()[0].id.clone()
    };
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-fam").await;
    let client = reqwest::Client::new();

    // Redacted DTO check
    let list = client
        .get(format!("http://{addr}/api/desk/threads/{tid}/staff"))
        .bearer_auth("boot-fam")
        .send()
        .await
        .unwrap();
    assert_eq!(list.status(), StatusCode::OK);
    let text = list.text().await.unwrap();
    assert!(!text.contains("SECRET_RAW_OBJECTIVE"));
    assert!(!text.contains("SECRET_RAW_RESULT"));
    assert!(!text.contains("SECRET_HANDOFF"));
    let parsed: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(parsed["workers"][0]["title"], "Researcher");
    assert_eq!(parsed["workers"][0]["read_only"], true);
    assert_eq!(parsed["workers"][0]["current_tool"], "web search");

    // Foreign job stop must 404 without calling Kageha cancel
    let foreign = client
        .post(format!("http://{addr}/api/desk/threads/{tid}/staff/job-foreign/stop"))
        .bearer_auth("boot-fam")
        .send()
        .await
        .unwrap();
    assert_eq!(foreign.status(), StatusCode::NOT_FOUND);
    assert!(cancel_calls.lock().unwrap().is_empty());

    // Stale browser revision or turn_id must 409 without cancelling!
    let stale_rev = client
        .post(format!("http://{addr}/api/desk/threads/{tid}/staff/job-a1/stop"))
        .bearer_auth("boot-fam")
        .json(&json!({"expected_revision": 2, "expected_turn_id": "t-w1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(stale_rev.status(), StatusCode::CONFLICT);
    assert!(cancel_calls.lock().unwrap().is_empty());

    // Active-only projection filters out terminal jobs.
    let mixed = json!({"jobs": [
        {"id": "j-done", "title": "Old", "state": "succeeded"},
        {"id": "j-live", "title": "Live", "state": "running"}
    ]});
    let active_only = api::desk::project_only_active_staff_workers(&mixed);
    assert_eq!(active_only.len(), 1);
    assert_eq!(active_only[0].id, "j-live");

    // Valid family stop passes expected_root_session_id + expected_revision + expected_turn_id and verifies "stopped"
    let stopped = client
        .post(format!("http://{addr}/api/desk/threads/{tid}/staff/job-a1/stop"))
        .bearer_auth("boot-fam")
        .json(&json!({"expected_revision": 3, "expected_turn_id": "t-w1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(stopped.status(), StatusCode::OK);
    let stop_json: Value = stopped.json().await.unwrap();
    assert_eq!(stop_json["status"], "stopped");
    let calls = cancel_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "job-a1");
    assert_eq!(calls[0].1["expected_root_session_id"], "sess-thr-a");
    assert_eq!(calls[0].1["expected_revision"], 3);
    assert_eq!(calls[0].1["expected_turn_id"], "t-w1");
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
        conn.execute(
            "INSERT INTO tenants(id, slug, status, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at) VALUES ('tenant-b', 'tenant-b', 'disabled', 'http://127.0.0.1:9999', '', 'UTC', 0, 0, ?1)",
            [db::now_ms()],
        ).unwrap();
        auth::create_session(&conn, db::DEFAULT_TENANT, "owner").unwrap()
    };
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Hub)), Arc::new(ChannelQueues::default()), "boot-hub").await;
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/api/desk/staff"))
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn delegated_and_specialist_approvals_block_reactions_and_non_once_scopes() {
    // 1. Reaction guard blocks delegated, specialist, AND malformed/null metadata fail-closed
    assert!(!router::is_reaction_auto_approve_safe(&Value::Null, Some(1)));
    assert!(router::approval_requires_explicit_id(&Value::Null));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"delegated": true, "risk_class": "low"}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"risk_class": "specialist"}), Some(1)));
    assert!(router::is_reaction_auto_approve_safe(&json!({"risk_class": "low"}), Some(1)));

    // 2. Phone approval text attributes worker and demands explicit ID
    let body = turn_runner::format_approval_body(
        "Send vendor questions",
        "A72",
        "https://desk.test",
        &json!({"delegated": true, "worker_title": "Inbox Analyst", "risk_class": "specialist"}),
    );
    assert!(body.contains("Inbox Analyst (delegated by Yori)"));
    assert!(body.contains("Reply \"approve A72\" or \"deny A72\""));

    // 3. Desk API rejects scope="session" and scope="full" on delegated approval, allows "once"
    let mock = Router::new().route(
        "/api/approvals",
        post(|| async { Json(json!({"ok": true, "approval_id": "app-del-1", "approved": true, "scope": "once"})) }),
    );
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        let thr = db::create_thread(&conn, db::DEFAULT_TENANT, "desk", "owner", "sess-ap", "Approval").unwrap();
        let meta = json!({"delegated": true, "worker_title": "Inbox Analyst", "eligible_scopes": ["once", "session"]}).to_string();
        db::upsert_pending_decision(
            &conn, db::DEFAULT_TENANT, None, &thr.id, "sess-ap", Some("t1"),
            "approval", "app-del-1", "Send draft", Some(db::now_ms() + 600_000), Some(2), Some(&meta),
        ).unwrap();
    }
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-ap").await;
    let client = reqwest::Client::new();

    for bad_scope in ["session", "full"] {
        let r = client
            .post(format!("http://{addr}/api/desk/approvals/app-del-1"))
            .bearer_auth("boot-ap")
            .json(&json!({"decision": "approve", "scope": bad_scope, "expected_revision": 2}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "delegated approval must reject scope={bad_scope}");
    }
    let ok = client
        .post(format!("http://{addr}/api/desk/approvals/app-del-1"))
        .bearer_auth("boot-ap")
        .json(&json!({"decision": "approve", "scope": "once", "expected_revision": 2}))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
}

#[tokio::test]
async fn awaiting_workers_discloses_incomplete_and_ordinary_chat_makes_zero_job_calls() {
    let job_hits = Arc::new(AtomicUsize::new(0));
    let jh = job_hits.clone();
    let awaiting = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let aw = awaiting.clone();
    let seq = Arc::new(AtomicUsize::new(0));
    let sq = seq.clone();
    let mock = Router::new()
        .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess-solo"})) }))
        .route("/api/permissions", post(|| async { Json(json!({"ok": true})) }))
        .route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "t-solo"})) }))
        .route(
            "/api/sessions/{id}/events",
            get(move || {
                let aw = aw.clone();
                let sq = sq.clone();
                async move {
                    let is_aw = aw.load(Ordering::SeqCst);
                    let s = sq.fetch_add(1, Ordering::SeqCst) + 1;
                    Json(json!({
                        "events": [{
                            "sequence": s,
                            "type": "done",
                            "payload": {"message": "Initial summary.", "awaiting_workers": is_aw}
                        }],
                        "next_after": s,
                        "live": {"running": false},
                        "turn": {"status": "completed", "native_status": "completed"}
                    }))
                }
            }),
        )
        .route(
            "/api/sessions/{id}/turns/{tid}",
            get(|| async { Json(json!({"status": "completed", "answer": "Initial summary."})) }),
        )
        .route(
            "/api/jobs",
            get(move || {
                let jh = jh.clone();
                async move {
                    jh.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"jobs": []}))
                }
            }),
        )
        .route("/api/agents/{id}", delete(|| async { Json(json!({"ok": true})) }));
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    }
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-aw").await;
    let client = reqwest::Client::new();

    // 1. Ordinary solo chat makes ZERO /api/jobs calls
    let r1: Value = client
        .post(format!("http://{addr}/api/desk/send"))
        .bearer_auth("boot-aw")
        .json(&json!({"text": "Hello solo", "client_send_id": "solo-1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["reply"], "Initial summary.");
    assert_eq!(job_hits.load(Ordering::SeqCst), 0, "ordinary solo chat must make zero /api/jobs requests");

    // 2. When done event carries awaiting_workers: true, Yori discloses honestly
    awaiting.store(true, Ordering::SeqCst);
    let r2: Value = client
        .post(format!("http://{addr}/api/desk/send"))
        .bearer_auth("boot-aw")
        .json(&json!({"text": "Run staff check", "client_send_id": "solo-2"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        r2["reply"].as_str().unwrap_or("").contains("wait limit"),
        "expected honest awaiting_workers disclosure, got: {r2}"
    );
}

#[tokio::test]
async fn stop_staff_reports_already_finished_when_kageha_returns_cancelled_false() {
    let mock = Router::new()
        .route(
            "/api/jobs",
            get({
                let calls = Arc::new(AtomicUsize::new(0));
                move || {
                    let c = calls.fetch_add(1, Ordering::SeqCst);
                    async move {
                        let st = if c == 0 { "running" } else { "succeeded" };
                        Json(json!({"jobs": [{
                            "id": "job-race", "title": "Researcher", "state": st, "revision": 1,
                            "spec": {"read_only": true}, "progress": {"turn_id": "t-r1"}
                        }]}))
                    }
                }
            }),
        )
        .route("/api/jobs/{id}/cancel", post(|| async { Json(json!({"ok": true, "job_id": "job-race", "cancelled": false})) }));
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tid = {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        db::create_thread(&conn, db::DEFAULT_TENANT, "desk", "owner", "sess-race", "Race").unwrap().id
    };
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-race").await;
    let res: Value = reqwest::Client::new()
        .post(format!("http://{addr}/api/desk/threads/{tid}/staff/job-race/stop"))
        .bearer_auth("boot-race")
        .json(&json!({"expected_revision": 1, "expected_turn_id": "t-r1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res["status"], "already_finished", "must NEVER claim stopped when cancelled=false: {res}");
}

#[test]
fn status_card_requires_explicit_id_for_single_delegated_approval_and_lists_staff_workers() {
    let now = 1_760_000_000_000i64;
    let thr = db::ThreadRow {
        id: "thr-1".into(), tenant_id: db::DEFAULT_TENANT.into(), channel_id: "desk".into(),
        peer_id: "owner".into(), kageha_session_id: "sess-1".into(), title: "Vendor check".into(),
        state: "working".into(), waiting_for: None, last_turn_id: Some("t1".into()),
        last_event_seq: 1, pending_rest: None, updated_at: now, last_context_tokens: None, last_owner_at: now,
    };
    let pending = vec![db::PendingDecisionRow {
        id: "pd-1".into(), tenant_id: db::DEFAULT_TENANT.into(), request_id: None,
        thread_id: "thr-1".into(), kageha_session_id: "sess-1".into(), turn_id: Some("t1".into()),
        kind: "approval".into(), decision_id: "A91".into(), detail: "Send vendor email".into(),
        status: "pending".into(), expected_revision: Some(2),
        meta_json: json!({"delegated": true, "worker_title": "Inbox Analyst"}).to_string(),
        expires_at: None, created_at: now - 30_000, updated_at: now,
    }];
    let mut staff_map = HashMap::new();
    staff_map.insert("thr-1".into(), vec![router::ActiveStaffWorker {
        id: "j-1".into(), title: "Researcher".into(), state: "running".into(), read_only: true,
        current_tool: Some("web_search".into()), elapsed_s: 12, can_cancel: true, revision: Some(1), turn_id: Some("t-w1".into()),
    }]);
    let started = HashMap::from([("thr-1".to_string(), now - 45_000)]);
    let card = router::format_status_card(&[&thr], &HashMap::new(), &staff_map, &started, &pending, now);
    assert!(card.contains("reply \"approve A91\" or \"deny A91\""), "must require explicit ID on single delegated approval: {card}");
    assert!(!card.contains("reply \"approve\" or \"deny\""), "must never suggest bare approve for delegated approval: {card}");
    assert!(card.contains("staff · Researcher: web_search (12s)"), "must render active staff worker: {card}");
}

#[tokio::test]
async fn bare_approve_on_delegated_approval_is_blocked_without_calling_kageha() {
    let approval_hits = Arc::new(AtomicUsize::new(0));
    let ah = approval_hits.clone();
    let mock = Router::new().route(
        "/api/approvals",
        post(move || {
            let ah = ah.clone();
            async move {
                ah.fetch_add(1, Ordering::SeqCst);
                Json(json!({"ok": true}))
            }
        }),
    );
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        let thr = db::create_thread(&conn, db::DEFAULT_TENANT, "desk", "owner", "sess-bare", "Delegated").unwrap();
        let meta = json!({"delegated": true, "worker_title": "Inbox Analyst"}).to_string();
        db::upsert_pending_decision(
            &conn, db::DEFAULT_TENANT, None, &thr.id, "sess-bare", Some("t1"),
            "approval", "app-del-bare", "Send draft", Some(db::now_ms() + 600_000), Some(2), Some(&meta),
        ).unwrap();
    }
    let cfg = Arc::new(fresh_cfg(dir.path(), config::Mode::Local));
    let msg = crate::channels::InboundMessage::new(db::DEFAULT_TENANT, "desk", "owner", "approve");
    let reply = router::handle_inbound(db, cfg, Arc::new(ChannelQueues::default()), msg).await.unwrap();
    assert!(reply.contains("Inbox Analyst") && reply.contains("approve app-del-bare"), "unexpected reply: {reply}");
    assert_eq!(approval_hits.load(Ordering::SeqCst), 0, "bare approve on delegated approval must make zero Kageha /api/approvals calls");
}

#[tokio::test]
async fn delete_staff_forwards_expected_revision_and_rejects_reserved_or_malformed_revision() {
    let deletes = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let dl = deletes.clone();
    let mock = Router::new().route(
        "/api/agents/{id}",
        delete(move |AxumPath(id): AxumPath<String>, body: axum::body::Bytes| {
            let dl = dl.clone();
            async move {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                dl.lock().unwrap().push((id.clone(), parsed));
                Json(json!({"deleted": true, "id": id}))
            }
        }),
    );
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    }
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-del").await;
    let client = reqwest::Client::new();

    for (path, expected) in [
        ("main", StatusCode::BAD_REQUEST),
        ("draft", StatusCode::METHOD_NOT_ALLOWED),
        ("researcher?expected_revision=abc", StatusCode::BAD_REQUEST),
    ] {
        let r = client.delete(format!("http://{addr}/api/desk/staff/{path}")).bearer_auth("boot-del").send().await.unwrap();
        assert_eq!(r.status(), expected, "unexpected status for DELETE /api/desk/staff/{path}");
    }
    assert!(deletes.lock().unwrap().is_empty(), "rejected deletes must not call Kageha");

    let ok = client.delete(format!("http://{addr}/api/desk/staff/researcher?expected_revision=3")).bearer_auth("boot-del").send().await.unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let calls = deletes.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "researcher");
    assert_eq!(calls[0].1, json!({"expected_revision": 3}));
}

#[tokio::test]
async fn put_staff_update_propagates_409_and_rejects_mismatched_receipt_id_with_502() {
    let mock = Router::new().route(
        "/api/agents/{id}",
        axum::routing::put(|AxumPath(id): AxumPath<String>, Json(body): Json<Value>| async move {
            match body["expected_revision"].as_i64() {
                Some(1) => (StatusCode::CONFLICT, Json(json!({"error": "stale revision"}))),
                Some(2) => (StatusCode::OK, Json(json!({"agent": {"id": "wrong-id", "revision": 3}}))),
                _ => (StatusCode::OK, Json(json!({"agent": {"id": id, "revision": 4}}))),
            }
        }),
    );
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    }
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-cas").await;
    let client = reqwest::Client::new();

    for (rev, expected) in [(1, StatusCode::CONFLICT), (2, StatusCode::BAD_GATEWAY), (3, StatusCode::OK)] {
        let r = client
            .put(format!("http://{addr}/api/desk/staff/researcher"))
            .bearer_auth("boot-cas")
            .json(&json!({"preset": "researcher", "name": "Researcher", "expected_revision": rev}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), expected, "unexpected status for expected_revision={rev}");
    }
    let bad = client
        .put(format!("http://{addr}/api/desk/staff/researcher"))
        .bearer_auth("boot-cas")
        .json(&json!({"preset": "researcher", "name": "Researcher", "expected_revision": "nope"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn round1_expert_hardening_regressions() {
    // 1. Untitled worker MUST NOT fall back to Kageha's objective-derived `label`.
    let projected = api::desk::project_active_staff_workers(&json!({"jobs": [{
        "id": "j-untitled",
        "label": "SECRET_PRIVATE_OBJECTIVE_DO_NOT_LEAK",
        "state": "running",
        "spec": {"persona_id": "skeptic", "read_only": true}
    }]}));
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0].title, "skeptic");
    assert!(!projected[0].title.contains("SECRET_PRIVATE_OBJECTIVE"));

    // 2. Malformed or empty approval metadata fails closed for reactions and explicit-ID checks.
    assert!(!router::is_reaction_auto_approve_safe(&json!({}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"delegated": "true", "risk_class": "low"}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"restricted": "yes", "risk_class": "low"}), Some(1)));
    assert!(!router::is_reaction_auto_approve_safe(&json!({"risk_class": 123}), Some(1)));
    assert!(router::approval_requires_explicit_id(&json!({"delegated": "true"})));

    // 3. Real URL + numeric port + IPv6 canonicalization fails closed on invalid endpoints.
    let expected = Some("http://loopback:9999".to_string());
    for alias in [
        "http://localhost:9999/",
        "http://127.0.0.1:09999",
        "http://[0:0:0:0:0:0:0:1]:9999",
        "http://[::ffff:127.0.0.1]:9999",
    ] {
        assert_eq!(api::desk::canonical_kageha_endpoint(alias), expected, "alias {alias}");
    }
    assert_eq!(api::desk::canonical_kageha_endpoint("not-a-url"), None);
    assert_eq!(api::desk::canonical_kageha_endpoint("ftp://127.0.0.1:9999"), None);

    // 4. Atomic staff snapshot tracks gen in lockstep.
    let q = ChannelQueues::default();
    let (_, g0) = q.staff_snapshot_for_tenant("t1");
    q.update_staff_workers("t1", "thr1", projected);
    let (w1, g1) = q.staff_snapshot_for_tenant("t1");
    assert_eq!(g1, g0 + 1);
    assert_eq!(w1.get("thr1").map(Vec::len), Some(1));

    // 5. Canonical preset ID cannot be reassigned to a different capability preset + stop rejects malformed guards/receipts.
    let mock = Router::new()
        .route("/api/jobs", get(|| async {
            Json(json!({"jobs": [{"id": "j1", "title": "Skeptic", "state": "running", "revision": 2, "progress": {"turn_id": "t1"}}]}))
        }))
        .route("/api/jobs/{id}/cancel", post(|| async {
            Json(json!({"ok": true, "job_id": "wrong-job", "cancelled": true}))
        }));
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tid = {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        db::create_thread(&conn, db::DEFAULT_TENANT, "desk", "owner", "sess-r1", "R1").unwrap().id
    };
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-r1").await;
    let client = reqwest::Client::new();

    let reassign = client
        .put(format!("http://{addr}/api/desk/staff/skeptic"))
        .bearer_auth("boot-r1")
        .json(&json!({"preset": "researcher", "name": "Skeptic with Web", "expected_revision": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(reassign.status(), StatusCode::BAD_REQUEST);

    for bad_body in [json!({"expected_revision": "bad"}), json!({"expected_turn_id": 123})] {
        let r = client
            .post(format!("http://{addr}/api/desk/threads/{tid}/staff/j1/stop"))
            .bearer_auth("boot-r1")
            .json(&bad_body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "must 400 on malformed stop body {bad_body}");
    }
    let bad_receipt = client
        .post(format!("http://{addr}/api/desk/threads/{tid}/staff/j1/stop"))
        .bearer_auth("boot-r1")
        .json(&json!({"expected_revision": 2, "expected_turn_id": "t1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_receipt.status(), StatusCode::BAD_GATEWAY);

    // 6. extract_approval_meta preserves malformed safety fields so reaction guard fails closed!
    let malformed_amt = turn_runner::extract_approval_meta(&json!({"risk_class": "low", "amount_cents": "500"}));
    assert!(!router::is_reaction_auto_approve_safe(&malformed_amt, Some(1)));
    let malformed_prov = turn_runner::extract_approval_meta(&json!({"risk_class": "low", "provenance": 123}));
    assert!(!router::is_reaction_auto_approve_safe(&malformed_prov, Some(1)));
    let null_del = turn_runner::extract_approval_meta(&json!({"risk_class": "low", "delegated": null}));
    assert!(!router::is_reaction_auto_approve_safe(&null_del, Some(1)));
    let safe_meta = turn_runner::extract_approval_meta(&json!({"risk_class": "low", "delegated": false, "restricted": false}));
    assert!(router::is_reaction_auto_approve_safe(&safe_meta, Some(1)));
}

#[tokio::test]
async fn stop_staff_returns_502_on_missing_receipt_job_id_and_unconfirmed_when_followup_omits_job() {
    let calls = Arc::new(AtomicUsize::new(0));
    let c2 = calls.clone();
    let mock = Router::new()
        .route("/api/jobs", get(move || {
            let n = c2.fetch_add(1, Ordering::SeqCst);
            async move {
                // n=0,1,3: initial family lookup shows j-vanish running;
                // n=2: follow-up omits job completely -> unconfirmed;
                // n=4: follow-up returns missing/unrecognized state ("unknown") -> unconfirmed!
                if matches!(n, 0 | 1 | 3) {
                    Json(json!({"jobs": [{"id": "j-vanish", "title": "Researcher", "state": "running", "revision": 1, "progress": {"turn_id": "t1"}}]}))
                } else if n == 2 {
                    Json(json!({"jobs": []}))
                } else {
                    Json(json!({"jobs": [{"id": "j-vanish", "title": "Researcher", "revision": 1}]}))
                }
            }
        }))
        .route("/api/jobs/{id}/cancel", post({
            let cancel_n = Arc::new(AtomicUsize::new(0));
            move || {
                let n = cancel_n.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        Json(json!({"ok": true, "cancelled": true})) // missing job_id -> must 502!
                    } else {
                        Json(json!({"ok": true, "job_id": "j-vanish", "cancelled": true}))
                    }
                }
            }
        }));
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tid = {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
        db::create_thread(&conn, db::DEFAULT_TENANT, "desk", "owner", "sess-van", "Vanish").unwrap().id
    };
    let addr = spawn_yori(db, Arc::new(fresh_cfg(dir.path(), config::Mode::Local)), Arc::new(ChannelQueues::default()), "boot-van").await;
    let client = reqwest::Client::new();

    let missing_id = client
        .post(format!("http://{addr}/api/desk/threads/{tid}/staff/j-vanish/stop"))
        .bearer_auth("boot-van")
        .json(&json!({"expected_revision": 1, "expected_turn_id": "t1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_id.status(), StatusCode::BAD_GATEWAY);

    let unconfirmed: Value = client
        .post(format!("http://{addr}/api/desk/threads/{tid}/staff/j-vanish/stop"))
        .bearer_auth("boot-van")
        .json(&json!({"expected_revision": 1, "expected_turn_id": "t1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unconfirmed["status"], "unconfirmed", "missing job in follow-up must return unconfirmed: {unconfirmed}");

    let unknown_state: Value = client
        .post(format!("http://{addr}/api/desk/threads/{tid}/staff/j-vanish/stop"))
        .bearer_auth("boot-van")
        .json(&json!({"expected_revision": 1, "expected_turn_id": "t1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unknown_state["status"], "unconfirmed", "missing/unknown state in follow-up must return unconfirmed: {unknown_state}");
}
