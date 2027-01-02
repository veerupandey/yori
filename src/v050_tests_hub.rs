use super::*;
use crate::integration_tests::{seed_link_row, seed_tenant_row, spawn_router, spawn_yori, TestHttp, TestRequest};
use axum::{http::StatusCode, routing::{get, post}, Json, Router};
use serde_json::{json, Value};
use std::sync::{atomic::{AtomicBool, AtomicUsize, Ordering}, Arc};

fn hub_cfg(dir: &std::path::Path) -> Config {
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.to_path_buf();
    cfg.mode = config::Mode::Hub;
    cfg.admin_token = Some("hub-admin-secret".into());
    cfg.auth_secret = "deterministic-hub-test-secret".into();
    (cfg.kageha_url, cfg.kageha_token, cfg.kageha_bin) = (None, None, None);
    cfg.telegram.bot_token = Some("operator-global-tg-bot".into());
    cfg.telegram.webhook_secret = Some("shared-tg-secret".into());
    cfg.telegram.allowed_chat_ids.clear();
    cfg
}

fn seed_tenant(conn: &rusqlite::Connection, id: &str, slug: &str, url: &str, tok: &str, email: Option<&str>, now: i64) {
    seed_tenant_row(conn, id, slug, url, tok, 22, 8, email, now);
}

#[allow(clippy::too_many_arguments)]
fn seed_link(conn: &rusqlite::Connection, id: &str, tid: &str, owner: &str, ch: &str, acct: &str, peer: &str, label: &str, now: i64) {
    seed_link_row(conn, id, tid, owner, ch, acct, peer, label, "active", now);
}

fn admin_post(h: &TestHttp, p: &str) -> reqwest::RequestBuilder { h.post(p).bearer_auth("hub-admin-secret") }
fn admin_put(h: &TestHttp, p: &str) -> reqwest::RequestBuilder { h.put(p).bearer_auth("hub-admin-secret") }

#[tokio::test]
async fn hub_create_tenant_requires_token_unique_url_and_strict_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let http = TestHttp::new(spawn_yori(db.clone(), Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await);

    for bad in [
        json!({"slug": "alice", "kageha_url": "http://127.0.0.1:19991"}),
        json!({"slug": "alice", "kageha_url": "http://u:p@127.0.0.1:19991", "kageha_token": "tok"}),
    ] {
        assert_eq!(admin_post(&http, "/api/hub/tenants").json(&bad).status().await, StatusCode::BAD_REQUEST);
    }

    let created = admin_post(&http, "/api/hub/tenants").json(&json!({"slug": "alice", "kageha_url": "http://127.0.0.1:19991", "kageha_token": "tok-alice"})).json_response().await;
    let tid = created["tenant_id"].as_str().expect("tenant_id");
    assert_eq!(created["status"], "active");
    assert!(created["invite_url"].as_str().unwrap_or("").contains("#invite="));

    assert_eq!(admin_post(&http, "/api/hub/tenants").json(&json!({"slug": "bob", "kageha_url": "http://localhost:19991", "kageha_token": "tok-bob"})).status().await, StatusCode::CONFLICT);

    let prov = admin_post(&http, "/api/hub/tenants").json(&json!({"slug": "carol"})).json_response().await;
    let prov_id = prov["tenant_id"].as_str().unwrap();
    assert_eq!(prov["status"], "provisioning");
    assert_eq!(admin_post(&http, &format!("/api/hub/tenants/{prov_id}/resume")).status().await, StatusCode::CONFLICT);
    assert_eq!(admin_post(&http, &format!("/api/hub/tenants/{prov_id}/suspend")).status().await, StatusCode::CONFLICT);

    assert_eq!(http.post(&format!("/api/hub/tenants/{tid}/resume")).status().await, StatusCode::UNAUTHORIZED);
    assert_eq!(admin_post(&http, &format!("/api/hub/tenants/{tid}/suspend")).status().await, StatusCode::OK);
    assert_eq!(db::get_tenant(&db.lock().unwrap(), tid).unwrap().unwrap().status, "suspended");
    assert_eq!(admin_post(&http, &format!("/api/hub/tenants/{tid}/resume")).status().await, StatusCode::OK);
    assert_eq!(admin_post(&http, &format!("/api/hub/tenants/{tid}/resume")).status().await, StatusCode::OK);
    assert_eq!(db::get_tenant(&db.lock().unwrap(), tid).unwrap().unwrap().status, "active");

    assert_eq!(admin_post(&http, &format!("/api/hub/tenants/{tid}/teardown")).status().await, StatusCode::OK);
    assert_eq!(admin_post(&http, &format!("/api/hub/tenants/{tid}/suspend")).status().await, StatusCode::CONFLICT);
    assert_eq!(admin_post(&http, &format!("/api/hub/tenants/{tid}/resume")).status().await, StatusCode::CONFLICT);
}

#[tokio::test]
async fn hub_blocks_ssrf_channel_overrides_oauth_defaults_test_channel_and_tunnel() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let session_tok = {
        let conn = db.lock().unwrap();
        seed_tenant(&conn, "ten_hub", "alice", "http://127.0.0.1:19999", "tok", Some("alice@hub.test"), db::now_ms());
        auth::create_session(&conn, "ten_hub", "owner").unwrap()
    };
    let mut cfg = hub_cfg(dir.path());
    cfg.oauth_defaults.insert("github".into(), config::OAuthAppDefault { client_id: "op-id".into(), client_secret: "op-secret".into() });
    let http = TestHttp::bearer(spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot").await, &session_tok);

    for (path, payload) in [
        ("/api/desk/channels/whatsapp", json!({"sidecar_url": "http://169.254.169.254/latest"})),
        ("/api/desk/channels/whatsapp", json!({"shared_secret": "forged-wa-secret"})),
        ("/api/desk/channels/email", json!({"api_base": "http://127.0.0.1:8787"})),
        ("/api/desk/channels/linq", json!({"api_base": "http://10.0.0.1:8080"})),
    ] {
        assert_eq!(http.put(path).json(&payload).status().await, StatusCode::FORBIDDEN, "expected 403 on {path}");
    }

    assert_eq!(http.put("/api/desk/channels/telegram").json(&json!({"webhook_secret": "forged-secret"})).status().await, StatusCode::BAD_REQUEST);
    assert_eq!(http.put("/api/desk/channels/linq").json(&json!({"webhook_secret": "forged-linq-secret"})).status().await, StatusCode::BAD_REQUEST);

    assert_eq!(http.put("/api/desk/channels/email").json(&json!({"agent_email": "spoofed@victim.test"})).status().await, StatusCode::OK);
    {
        let conn = db.lock().unwrap();
        assert_eq!(db::resolve_email_config(&conn, "ten_hub").agent_email, "spoofed@victim.test");
        assert_eq!(db::get_tenant(&conn, "ten_hub").unwrap().unwrap().assigned_email.as_deref(), Some("alice@hub.test"));
    }

    assert_eq!(http.post("/api/desk/integrations/github/apply-defaults").status().await, StatusCode::FORBIDDEN);
    assert_eq!(http.post("/api/desk/channels/test").json(&json!({"channel": "telegram"})).status().await, StatusCode::NOT_FOUND);
    assert_eq!(http.get("/api/desk/tunnel").status().await, StatusCode::FORBIDDEN);
    assert_eq!(http.post("/api/desk/tunnel/stop").status().await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn hub_proxy_sandboxes_responses_strips_public_redirects_and_blocks_kageha_redirects() {
    let mock = Router::new()
        .route("/api/integrations/github/callback", get(|| async { ([("content-type", "image/svg+xml")], "<svg onload=alert(1)/>") }))
        .route("/api/integrations/gmail/callback", get(|| async { (StatusCode::FOUND, [("location", "https://evil.example/phish")], "") }))
        .route("/api/mcp/oauth/callback", get(|| async { ([("content-type", "text/html; charset=utf-8")], "<script>alert(1)</script>") }))
        .route("/api/owner-profile", get(|| async { (StatusCode::FOUND, [("location", "http://169.254.169.254/latest/meta-data/")], "") }));
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    seed_tenant(&db.lock().unwrap(), "ten_xss", "alice", &format!("http://{mock_addr}"), "tok", None, db::now_ms());
    let http = TestHttp::no_redirect(spawn_yori(db, Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await);

    for path in ["/t/ten_xss/api/integrations/github/callback", "/t/ten_xss/api/mcp/oauth/callback"] {
        let resp = http.get(path).response().await;
        assert_eq!(resp.status(), StatusCode::OK, "path {path}");
        assert_eq!(resp.headers().get("x-content-type-options").and_then(|v| v.to_str().ok()), Some("nosniff"));
        assert_eq!(resp.headers().get("content-security-policy").and_then(|v| v.to_str().ok()), Some("sandbox"));
    }

    let redir = http.get("/t/ten_xss/api/integrations/gmail/callback").response().await;
    assert_eq!(redir.headers().get("location"), None);
    assert_eq!(redir.headers().get("content-security-policy").and_then(|v| v.to_str().ok()), Some("sandbox"));

    let err = kageha::KagehaClient::new(format!("http://{mock_addr}"), "tok").get_owner_profile().await.unwrap_err();
    assert!(err.contains("302"), "expected non-redirected 302 error, got: {err}");
}

#[tokio::test]
async fn hub_telegram_shared_bot_blocks_unlinked_hijack_and_cross_tenant_reactions() {
    let decided = Arc::new(AtomicUsize::new(0));
    let d_hits = decided.clone();
    let mock_b = Router::new().route("/api/approvals", post(move || {
        let d = d_hits.clone();
        async move {
            d.fetch_add(1, Ordering::SeqCst);
            Json(json!({"ok": true, "status": "ok", "approval_id": "apr_bob", "session_id": "sess_b", "approved": true, "scope": "once", "decision": "approve"}))
        }
    }));
    let mock_b_addr = spawn_router(mock_b).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let now = db::now_ms();
    {
        let conn = db.lock().unwrap();
        seed_tenant(&conn, "ten_a", "alice", "http://127.0.0.1:19991", "tok-a", None, now);
        seed_tenant(&conn, "ten_b", "bob", &format!("http://{mock_b_addr}"), "tok-b", None, now);
        db::upsert_channel_config(&conn, "ten_a", "telegram", &json!({"enabled": true, "webhook_secret": "sec-a"})).unwrap();
        seed_link(&conn, "lnk_b", "ten_b", "owner", "telegram", "operator-global-tg-bot", "999001", "Bob TG", now);
        conn.execute("INSERT INTO threads(id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, updated_at, last_owner_at) VALUES ('thr_b', 'ten_b', 'telegram', '999001', 'sess_b', 'Bob', 'awaiting_approval', ?1, ?1)", [now]).unwrap();
        conn.execute("INSERT INTO messages(id, tenant_id, thread_id, channel_id, direction, body, media_json, created_at) VALUES ('msg_b', 'ten_b', 'thr_b', 'telegram', 'out', 'Approve?', '[]', ?1)", [now]).unwrap();
        conn.execute("INSERT INTO pending_decisions(id, tenant_id, thread_id, kageha_session_id, kind, decision_id, detail, meta_json, status, created_at, updated_at, expected_revision) VALUES ('pd_b', 'ten_b', 'thr_b', 'sess_b', 'approval', 'apr_bob', 'Allow read', '{\"tool\":\"web_fetch\",\"risk_class\":\"low\"}', 'pending', ?1, ?1, 1)", [now]).unwrap();
        conn.execute("INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, message_id, category, dedupe_key, body, media_json, status, delivery_state, provider_receipt, destination_link_id, provider_account, next_attempt_at, created_at) VALUES ('out_b', 'ten_b', 'telegram', '999001', 'thr_b', 'msg_b', 'approval', 'approval_r:ten_b:1:apr_bob', 'Approve?', '[]', 'sent', 'delivered', '42', 'lnk_b', 'operator-global-tg-bot', ?1, ?1)", [now]).unwrap();
    }
    let (cfg, queues) = (Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()));
    let http = TestHttp::new(spawn_yori(db.clone(), cfg.clone(), queues.clone(), "boot").await);

    assert_eq!(http.post("/hooks/telegram?tenant=ten_a").header("x-telegram-bot-api-secret-token", "sec-a").json(&json!({"update_id": 7000, "message": {"message_id": 41, "chat": {"id": 888777, "type": "private"}, "from": {"id": 888777}, "text": "verify 123456"}})).status().await, StatusCode::UNAUTHORIZED);
    assert_eq!(http.post("/hooks/telegram?tenant=ten_a").header("x-telegram-bot-api-secret-token", "shared-tg-secret").json(&json!({"update_id": 7001, "message": {"message_id": 42, "chat": {"id": 999001, "type": "private"}, "from": {"id": 999001}, "text": "impersonated"}})).status().await, StatusCode::FORBIDDEN);

    let mk_rx = |tid: &str| channels::InboundReaction {
        tenant_id: tid.into(), channel_id: "telegram".into(), provider_account: "operator-global-tg-bot".into(),
        peer_id: "999001".into(), sender_id: Some("999001".into()), target_external_msg_id: "42".into(),
        emoji: "👍".into(), is_group: false, received_at: now,
    };
    assert!(router::handle_inbound_reaction(db.clone(), cfg.clone(), queues.clone(), mk_rx("ten_a")).await.unwrap().is_none());
    assert_eq!(decided.load(Ordering::SeqCst), 0);
    assert!(router::handle_inbound_reaction(db, cfg, queues, mk_rx("ten_b")).await.unwrap().is_some());
    assert_eq!(decided.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn hub_email_webhook_blocks_cross_tenant_spoof_and_zero_kageha_calls() {
    let bob_hits = Arc::new(AtomicUsize::new(0));
    let h = bob_hits.clone();
    let mock_bob_addr = spawn_router(Router::new().fallback(move || {
        let h = h.clone();
        async move { h.fetch_add(1, Ordering::SeqCst); Json(json!({"ok": true})) }
    })).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let now = db::now_ms();
    {
        let conn = db.lock().unwrap();
        seed_tenant(&conn, "ten_a", "alice", "http://127.0.0.1:19991", "tok-a", Some("alice@hub.test"), now);
        seed_tenant(&conn, "ten_b", "bob", &format!("http://{mock_bob_addr}"), "tok-b", Some("bob@hub.test"), now);
        db::upsert_channel_config(&conn, "ten_a", "email", &json!({"enabled": true, "webhook_secret": "alice-em-sec", "agent_email": "alice@hub.test"})).unwrap();
        seed_link(&conn, "lnk_bob_em", "ten_b", "owner", "email", "bob@hub.test", "bob@personal.test", "Bob Mail", now);
    }
    let http = TestHttp::new(spawn_yori(db, Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await);

    let resp = http.post("/hooks/email?tenant=ten_a").header("x-yori-email-secret", "alice-em-sec").json(&json!({
        "to": "bob@hub.test", "from": "bob@personal.test", "subject": "Spoof", "text": "run shell",
        "headers": {"authentication-results": "mx.hub.test; dmarc=pass; dkim=pass"}
    }));
    assert_eq!(resp.status().await, StatusCode::FORBIDDEN);
    assert_eq!(bob_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn hub_custom_email_and_mac_bridge_namespace_prevent_unlinked_claim() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let now = db::now_ms();
    let (sess_a, sess_b, br_a, br_b) = {
        let conn = db.lock().unwrap();
        seed_tenant(&conn, "ten_a", "alice", "http://127.0.0.1:19981", "tok", Some("alice@yori.local"), now);
        seed_tenant(&conn, "ten_b", "bob", "http://127.0.0.1:19982", "tok", Some("bob@yori.local"), now);
        db::upsert_channel_config(&conn, "ten_a", "email", &json!({"enabled": true, "webhook_secret": "sec-a", "agent_email": "yori@alice.com"})).unwrap();
        db::upsert_channel_config(&conn, "ten_b", "email", &json!({"enabled": true, "webhook_secret": "sec-b", "agent_email": "yori@bob.com"})).unwrap();
        (auth::create_session(&conn, "ten_a", "owner").unwrap(), auth::create_session(&conn, "ten_b", "owner").unwrap(),
         auth::issue_bridge_token(&conn, "ten_a").unwrap(), auth::issue_bridge_token(&conn, "ten_b").unwrap())
    };
    let http = TestHttp::new(spawn_yori(db, Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await);

    let code_a_em = http.post("/api/desk/links/challenge").bearer_auth(&sess_a).json(&json!({"channel_id": "email", "provider_account": "yori@bob.com", "peer_id": "bob@personal.com"})).json_response().await["code"].as_str().unwrap().to_string();
    let code_a_br = http.post("/api/desk/links/challenge").bearer_auth(&sess_a).json(&json!({"channel_id": "mac_imessage", "provider_account": "bridge", "peer_id": "+15559990000"})).json_response().await["code"].as_str().unwrap().to_string();

    assert_eq!(http.post("/hooks/email?tenant=ten_a").header("x-yori-email-secret", "sec-a").json(&json!({"to": "yori@bob.com", "from": "bob@personal.com", "text": format!("verify {code_a_em}"), "headers": {"authentication-results": "mx.test; dmarc=pass"}})).status().await, StatusCode::OK);
    assert_eq!(http.post("/api/hub/bridge/inbound").bearer_auth(&br_a).json(&json!({"peer_id": "+15559990000", "text": format!("verify {code_a_br}")})).status().await, StatusCode::OK);

    let code_b_em = http.post("/api/desk/links/challenge").bearer_auth(&sess_b).json(&json!({"channel_id": "email", "provider_account": "yori@bob.com", "peer_id": "bob@personal.com"})).json_response().await["code"].as_str().unwrap().to_string();
    assert_eq!(http.post("/hooks/email?tenant=ten_b").header("x-yori-email-secret", "sec-b").json(&json!({"to": "yori@bob.com", "from": "bob@personal.com", "text": format!("verify {code_b_em}"), "headers": {"authentication-results": "mx.test; dmarc=pass"}})).status().await, StatusCode::OK);
    assert_eq!(http.post("/api/hub/bridge/inbound").bearer_auth(&br_b).json(&json!({"peer_id": "+15559990000", "text": "hello bob"})).status().await, StatusCode::OK);
}

#[tokio::test]
async fn desk_magic_link_control_end_to_end_and_security_guards() {
    use router::{parse_control, ControlCommand};
    for cmd in ["desk", "/desk", "DESK", "open desk", "desk link"] { assert_eq!(parse_control(cmd), Some(ControlCommand::DeskLink)); }
    for non_cmd in ["clean my desk", "desk setup", "at my desk", "open desk settings"] { assert_eq!(parse_control(non_cmd), None); }

    let kageha_hits = Arc::new(AtomicUsize::new(0));
    let kh = kageha_hits.clone();
    let mock_addr = spawn_router(Router::new().fallback(move || {
        let kh = kh.clone();
        async move { kh.fetch_add(1, Ordering::SeqCst); Json(json!({"ok": true})) }
    })).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let now = db::now_ms();
    let mut cfg_raw = hub_cfg(dir.path());
    cfg_raw.public_url = "https://yori.example.com".into();
    let (cfg, queues) = (Arc::new(cfg_raw), Arc::new(ChannelQueues::default()));
    {
        let conn = db.lock().unwrap();
        seed_tenant(&conn, "ten_desk", "alice", &format!("http://{mock_addr}"), "tok", Some("alice@hub.test"), now);
        seed_link(&conn, "lnk_tg_owner", "ten_desk", "owner", "telegram", "operator-global-tg-bot", "555001", "Alice TG", now);
        seed_link(&conn, "lnk_tg_guest", "ten_desk", "guest", "telegram", "operator-global-tg-bot", "555002", "Guest TG", now);
        seed_link(&conn, "lnk_em_owner", "ten_desk", "owner", "email", "alice@hub.test", "alice@personal.test", "Alice Mail", now);
    }
    let http = TestHttp::new(spawn_yori(db.clone(), cfg.clone(), queues.clone(), "boot").await);

    let run_inbound = |ch: &str, acct: &str, peer: &str, text: &str, ext: &str| {
        let (db, cfg, queues, ext) = (db.clone(), cfg.clone(), queues.clone(), ext.to_string());
        let mut msg = channels::InboundMessage::new("ten_desk", ch, peer, text).with_ids(Some(ext.clone()), None, Some(peer.into())).with_context(acct, vec![], false);
        msg.received_at = db::now_ms();
        async move {
            let row = match api::record_inbound_event(&db.lock().unwrap(), &msg, Some(&ext)).unwrap() {
                db::IntakeOutcome::Created(r) | db::IntakeOutcome::Duplicate(r) => r,
            };
            let reply = router::handle_durable_inbound(db, cfg, queues, row.clone(), msg).await.unwrap();
            (row.id, reply)
        }
    };

    let (req_id, reply) = run_inbound("telegram", "operator-global-tg-bot", "555001", "/desk", "tg_desk_1").await;
    assert_eq!(kageha_hits.load(Ordering::SeqCst), 0);
    assert!(reply.contains("https://yori.example.com/desk/#magic="));
    let (outbox_body, summary): (String, String) = {
        let conn = db.lock().unwrap();
        (conn.query_row("SELECT body FROM outbox WHERE tenant_id='ten_desk' AND peer_id='555001' ORDER BY created_at DESC LIMIT 1", [], |r| r.get(0)).unwrap(),
         conn.query_row("SELECT result_summary FROM inbound_requests WHERE id=?1", [&req_id], |r| r.get(0)).unwrap())
    };
    assert!(!summary.contains("#magic="));
    let token = outbox_body.split("https://yori.example.com/desk/#magic=").nth(1).unwrap().trim();

    let redeem = http.post("/api/auth/magic").json(&json!({"token": token})).response().await;
    assert_eq!(redeem.status(), StatusCode::OK);
    assert_eq!(redeem.json::<Value>().await.unwrap()["tenant_id"], "ten_desk");
    assert_eq!(http.post("/api/auth/magic").json(&json!({"token": token})).status().await, StatusCode::UNAUTHORIZED);

    let (_, em_reply) = run_inbound("email", "alice@hub.test", "alice@personal.test", "desk", "em_desk_1").await;
    assert!(!em_reply.contains("#magic=") && em_reply.to_lowercase().contains("email"));
    let (_, guest_reply) = run_inbound("telegram", "operator-global-tg-bot", "555002", "desk", "tg_guest_1").await;
    assert!(!guest_reply.contains("#magic="));
    let (_, desk_reply) = run_inbound("desk", "", "owner", "desk", "desk_self_1").await;
    assert!(!desk_reply.contains("#magic=") && desk_reply.contains("already signed in"));

    for (url, ext, expected) in [("http://127.0.0.1:4141", "tg_desk_loop", "public URL"), ("http://yori.example.com", "tg_desk_http", "HTTPS")] {
        db.lock().unwrap().execute("UPDATE tenants SET public_url=?1 WHERE id='ten_desk'", [url]).unwrap();
        let (_, r) = run_inbound("telegram", "operator-global-tg-bot", "555001", "desk", ext).await;
        assert!(!r.contains("#magic=") && r.contains(expected));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn hub_per_user_invite_quota_enforces_limits_rollbacks_and_reissue_isolation() {
    use tokio::{io::{AsyncBufReadExt, AsyncWriteExt, BufReader}, net::UnixListener};
    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("provisioner.sock");
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let (tok_alice, tok_stranger) = {
        let conn = db.lock().unwrap();
        seed_tenant(&conn, "ten_alice", "alice", "http://127.0.0.1:19801", "tok", None, db::now_ms());
        seed_tenant(&conn, "ten_other", "other", "http://127.0.0.1:19802", "tok", None, db::now_ms());
        (auth::create_session(&conn, "ten_alice", "owner").unwrap(), auth::create_session(&conn, "ten_other", "owner").unwrap())
    };
    let mut cfg = hub_cfg(dir.path());
    cfg.hub_provisioner_sock = Some(sock_path.clone());
    let addr = spawn_yori(db, Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot").await;
    let http = TestHttp::new(addr);
    let mock_kageha_addr = spawn_router(Router::new().route("/api/meta", get(|| async { Json(json!({"ok": true})) }))).await;

    let listener = UnixListener::bind(&sock_path).unwrap();
    let prov_task = tokio::spawn(async move {
        let hc = reqwest::Client::new();
        while let Ok((stream, _)) = listener.accept().await {
            let hc = hc.clone();
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut line = String::new();
                let _ = BufReader::new(r).read_line(&mut line).await;
                let req: Value = serde_json::from_str(line.trim()).unwrap_or_default();
                let (slug, invited_by) = (req["slug"].as_str().unwrap_or(""), req["invited_by"].as_str().unwrap_or(""));
                let resp = if slug == "failme" {
                    json!({"ok": false, "status": 502, "error": "simulated container error"})
                } else {
                    let body = hc.post(format!("http://{addr}/api/hub/tenants")).bearer_auth("hub-admin-secret")
                        .json(&json!({"slug": slug, "kageha_url": format!("http://{mock_kageha_addr}"), "kageha_token": "child-tok", "invited_by": invited_by}))
                        .json_response().await;
                    json!({"ok": true, "tenant_id": body["tenant_id"], "slug": slug, "invite_url": body["invite_url"]})
                };
                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
            });
        }
    });

    let list0 = http.cookie_get("/api/desk/invites", &tok_alice).json_response().await;
    assert_eq!((&list0["enabled"], &list0["invites_remaining"]), (&json!(false), &json!(0)));
    assert_eq!(http.cookie_post("/api/desk/invites", &tok_alice).json(&json!({"slug": "priya"})).status().await, StatusCode::FORBIDDEN);

    let grant = admin_put(&http, "/api/hub/tenants/ten_alice/invite-quota").json(&json!({"invite_quota": 35})).json_response().await;
    assert_eq!((&grant["invite_quota"], &grant["invites_remaining"]), (&json!(35), &json!(35)));

    for bad in ["", "admin", "yori", "-leading", "bad_char", "../x", "toolongslug123"] {
        assert_eq!(http.cookie_post("/api/desk/invites", &tok_alice).json(&json!({"slug": bad})).status().await, StatusCode::BAD_REQUEST, "slug {bad}");
    }

    assert_eq!(http.cookie_post("/api/desk/invites", &tok_alice).json(&json!({"slug": "failme"})).status().await, StatusCode::BAD_GATEWAY);
    let after_fail = http.cookie_get("/api/desk/invites", &tok_alice).json_response().await;
    assert_eq!((&after_fail["invites_used"], &after_fail["invites_remaining"]), (&json!(0), &json!(35)));

    let ok = http.cookie_post("/api/desk/invites", &tok_alice).json(&json!({"slug": "Priya"})).json_response().await;
    assert_eq!((&ok["ok"], &ok["slug"], &ok["invites_used"], &ok["invites_remaining"]), (&json!(true), &json!("priya"), &json!(1), &json!(34)));
    assert!(ok["invite_url"].as_str().unwrap().contains("/desk/#invite="));
    let priya_id = ok["tenant_id"].as_str().unwrap();

    let old_code = ok["invite_url"].as_str().unwrap().split("#invite=").nth(1).unwrap().to_string();
    let reissue_res = http.cookie_post(&format!("/api/desk/invites/{priya_id}/reissue"), &tok_alice).response().await;
    assert_eq!(reissue_res.status(), StatusCode::OK);
    let new_code = reissue_res.json::<Value>().await.unwrap()["invite_url"].as_str().unwrap().split("#invite=").nth(1).unwrap().to_string();
    assert_ne!(old_code, new_code);
    assert_eq!(http.cookie_post(&format!("/api/desk/invites/{priya_id}/reissue"), &tok_stranger).status().await, StatusCode::FORBIDDEN);

    assert_eq!(http.post("/api/auth/invite").json(&json!({"code": old_code})).status().await, StatusCode::UNAUTHORIZED);
    assert_eq!(http.post("/api/auth/invite").json(&json!({"code": new_code})).status().await, StatusCode::OK);
    assert_eq!(http.cookie_get("/api/desk/invites", &tok_alice).json_response().await["invited"][0]["claimed"], true);
    assert_eq!(http.cookie_post(&format!("/api/desk/invites/{priya_id}/reissue"), &tok_alice).status().await, StatusCode::CONFLICT);
    prov_task.abort();
}

#[tokio::test]
async fn hub_owner_password_pair_code_and_session_revocation_flow() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tok_initial = {
        let conn = db.lock().unwrap();
        seed_tenant(&conn, "ten_priya", "priya", "http://127.0.0.1:19811", "tok", None, db::now_ms());
        auth::create_session(&conn, "ten_priya", "owner").unwrap()
    };
    let http = TestHttp::new(spawn_yori(db, Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await);

    let sec0 = http.cookie_get("/api/desk/auth/security", &tok_initial).json_response().await;
    assert_eq!((&sec0["slug"], &sec0["has_password"], &sec0["active_sessions"]), (&json!("priya"), &json!(false), &json!(1)));

    assert_eq!(http.cookie_post("/api/desk/auth/password", &tok_initial).json(&json!({"new_password": "short"})).status().await, StatusCode::BAD_REQUEST);
    assert_eq!(http.cookie_post("/api/desk/auth/password", &tok_initial).json(&json!({"new_password": "correct-horse-battery"})).status().await, StatusCode::OK);
    assert_eq!(http.cookie_post("/api/desk/auth/password", &tok_initial).json(&json!({"new_password": "another-strong-pass"})).status().await, StatusCode::UNAUTHORIZED);

    let bad_user = http.post("/api/auth/login").json(&json!({"slug": "nobody", "password": "correct-horse-battery"})).response().await;
    assert_eq!(bad_user.status(), StatusCode::UNAUTHORIZED);
    let bad_pw = http.post("/api/auth/login").json(&json!({"slug": "priya", "password": "wrong-password-123"})).response().await;
    assert_eq!(bad_pw.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(bad_user.json::<Value>().await.unwrap()["error"], bad_pw.json::<Value>().await.unwrap()["error"]);

    let extract_cookie = |r: &reqwest::Response| r.headers().get("set-cookie").unwrap().to_str().unwrap().split(';').next().unwrap().strip_prefix("yori_session=").unwrap().to_string();
    let login_res = http.post("/api/auth/login").json(&json!({"slug": "priya", "password": "correct-horse-battery"})).response().await;
    assert_eq!(login_res.status(), StatusCode::OK);
    let tok_second = extract_cookie(&login_res);

    let pair_code = http.cookie_post("/api/desk/auth/pair-code", &tok_initial).json_response().await["code"].as_str().unwrap().to_string();
    assert!(pair_code.starts_with("pair_"));
    let pair_ok = http.post("/api/auth/pair").json(&json!({"code": pair_code})).response().await;
    assert_eq!(pair_ok.status(), StatusCode::OK);
    let tok_third = extract_cookie(&pair_ok);
    assert_eq!(http.post("/api/auth/pair").json(&json!({"code": pair_code})).status().await, StatusCode::UNAUTHORIZED);

    assert_eq!(http.cookie_post("/api/desk/auth/sessions/revoke-others", &tok_second).json_response().await["revoked"], 2);
    assert_eq!(http.cookie_get("/api/auth/me", &tok_second).json_response().await["authenticated"], true);
    for dead in [tok_initial, tok_third] {
        assert_eq!(http.cookie_get("/api/auth/me", &dead).json_response().await["authenticated"], false);
    }
}

#[tokio::test]
async fn hub_managed_llm_proxy_enforces_vkey_allowlist_quota_and_error_scrubbing() {
    use axum::{http::HeaderMap, response::IntoResponse};
    let (saw_leak, force_auth_err) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (saw_c, force_c) = (saw_leak.clone(), force_auth_err.clone());
    let up_addr = spawn_router(Router::new().route("/chat/completions", post(move |headers: HeaderMap, Json(body): Json<Value>| {
        let (saw_leak, force_err) = (saw_c.clone(), force_c.clone());
        async move {
            let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
            if auth != "Bearer sk-hub-master-secret-999" || headers.contains_key("cookie") || headers.contains_key("openai-organization") {
                saw_leak.store(true, Ordering::SeqCst);
            }
            if force_err.load(Ordering::SeqCst) {
                return (StatusCode::UNAUTHORIZED, "Invalid API key sk-hub-master-secret-999 for https://api.upstream.test?key=secret").into_response();
            }
            if body["stream"] == true {
                return (StatusCode::OK, [(axum::http::header::CONTENT_TYPE, "text/event-stream")], "data: {\"id\":\"cmpl_1\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n").into_response();
            }
            Json(json!({"id": "cmpl_1", "model": body["model"], "choices": [{"message": {"content": "ok"}}]})).into_response()
        }
    }))).await;

    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tok_user = {
        let conn = db.lock().unwrap();
        seed_tenant(&conn, "ten_u1", "u1", "http://127.0.0.1:19821", "tok", None, db::now_ms());
        auth::create_session(&conn, "ten_u1", "owner").unwrap()
    };
    let mut cfg = hub_cfg(dir.path());
    cfg.hub_llm_upstream_url = Some(format!("http://{up_addr}"));
    cfg.hub_llm_api_key = Some("sk-hub-master-secret-999".into());
    cfg.hub_llm_models = vec!["gpt-4.1-mini".into()];
    let http = TestHttp::new(spawn_yori(db, Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot").await);

    let vkey1 = admin_post(&http, "/api/hub/tenants/ten_u1/proxy-token").json_response().await["token"].as_str().unwrap().to_string();
    assert!(vkey1.starts_with("yori_vkey_"));
    assert_eq!(admin_put(&http, "/api/hub/tenants/ten_u1/proxy-limits").json(&json!({"llm_daily_limit": 2, "search_daily_limit": 5})).json_response().await["llm_daily_limit"], 2);

    let models = http.get("/api/managed/v1/models").bearer_auth(&vkey1).json_response().await;
    assert_eq!((models["data"].as_array().unwrap().len(), models["data"][0]["id"].as_str()), (1, Some("gpt-4.1-mini")));
    assert_eq!(http.post("/api/managed/v1/chat/completions").bearer_auth(&vkey1).json(&json!({"model": "gpt-5-expensive", "messages": []})).status().await, StatusCode::FORBIDDEN);

    assert_eq!(http.post("/api/managed/v1/chat/completions").bearer_auth(&vkey1).header("cookie", "steal=1").header("openai-organization", "evil").json(&json!({"model": "gpt-4.1-mini", "messages": [{"role": "user", "content": "hi"}]})).status().await, StatusCode::OK);
    assert!(!saw_leak.load(Ordering::SeqCst));

    let r2 = http.post("/api/managed/v1/chat/completions").bearer_auth(&vkey1).json(&json!({"model": "gpt-4.1-mini", "stream": true, "messages": []})).response().await;
    assert_eq!(r2.status(), StatusCode::OK);
    assert!(r2.text().await.unwrap().contains("data: [DONE]"));

    assert_eq!(http.post("/api/managed/v1/chat/completions").bearer_auth(&vkey1).json(&json!({"model": "gpt-4.1-mini", "messages": []})).status().await, StatusCode::TOO_MANY_REQUESTS);
    let desk_status = http.cookie_get("/api/desk/managed-proxy", &tok_user).json_response().await;
    assert_eq!((&desk_status["enabled"], &desk_status["llm_used_today"], &desk_status["llm_daily_limit"]), (&json!(true), &json!(2), &json!(2)));

    let _ = admin_put(&http, "/api/hub/tenants/ten_u1/proxy-limits").json(&json!({"llm_daily_limit": 10})).status().await;
    let vkey2 = admin_post(&http, "/api/hub/tenants/ten_u1/proxy-token").json_response().await["token"].as_str().unwrap().to_string();
    assert_eq!(http.get("/api/managed/v1/models").bearer_auth(&vkey1).status().await, StatusCode::UNAUTHORIZED);

    force_auth_err.store(true, Ordering::SeqCst);
    let err_res = http.post("/api/managed/v1/chat/completions").bearer_auth(&vkey2).json(&json!({"model": "gpt-4.1-mini", "messages": []})).response().await;
    assert_eq!(err_res.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!err_res.text().await.unwrap().contains("sk-hub-master-secret-999"));

    let _ = admin_post(&http, "/api/hub/tenants/ten_u1/suspend").status().await;
    assert!(matches!(http.get("/api/managed/v1/models").bearer_auth(&vkey2).status().await, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN));
}
