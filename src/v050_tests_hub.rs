use super::*;
use crate::integration_tests::{spawn_router, spawn_yori};
use axum::{http::StatusCode, routing::{get, post}, Json, Router};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn hub_cfg(dir: &std::path::Path) -> Config {
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.to_path_buf();
    cfg.mode = config::Mode::Hub;
    cfg.admin_token = Some("hub-admin-secret".into());
    cfg.auth_secret = "deterministic-hub-test-secret".into();
    cfg.kageha_url = None;
    cfg.kageha_token = None;
    cfg.kageha_bin = None;
    cfg.telegram.bot_token = Some("operator-global-tg-bot".into());
    cfg.telegram.webhook_secret = Some("shared-tg-secret".into());
    cfg.telegram.allowed_chat_ids.clear();
    cfg
}

#[tokio::test]
async fn hub_create_tenant_requires_token_unique_url_and_strict_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let addr = spawn_yori(db.clone(), Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await;
    let client = reqwest::Client::new();

    // Missing kageha_token or embedded URL credentials must be rejected (400).
    for bad in [
        json!({"slug": "alice", "kageha_url": "http://127.0.0.1:19991"}),
        json!({"slug": "alice", "kageha_url": "http://u:p@127.0.0.1:19991", "kageha_token": "tok"}),
    ] {
        let resp = client.post(format!("http://{addr}/api/hub/tenants")).bearer_auth("hub-admin-secret").json(&bad).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    // Valid tenant creation succeeds.
    let created: Value = client
        .post(format!("http://{addr}/api/hub/tenants"))
        .bearer_auth("hub-admin-secret")
        .json(&json!({"slug": "alice", "kageha_url": "http://127.0.0.1:19991", "kageha_token": "tok-alice"}))
        .send().await.unwrap().json().await.unwrap();
    let tid = created["tenant_id"].as_str().expect("tenant_id");
    assert_eq!(created["status"], "active");
    assert!(created["invite_url"].as_str().unwrap_or("").contains("#invite="));

    // Duplicate canonical kageha_url (localhost vs 127.0.0.1) must be rejected (409).
    let dup = client
        .post(format!("http://{addr}/api/hub/tenants"))
        .bearer_auth("hub-admin-secret")
        .json(&json!({"slug": "bob", "kageha_url": "http://localhost:19991", "kageha_token": "tok-bob"}))
        .send().await.unwrap();
    assert_eq!(dup.status(), StatusCode::CONFLICT);

    // Provisioning tenant cannot be resumed before activation (409).
    let prov: Value = client
        .post(format!("http://{addr}/api/hub/tenants"))
        .bearer_auth("hub-admin-secret")
        .json(&json!({"slug": "carol"}))
        .send().await.unwrap().json().await.unwrap();
    let prov_id = prov["tenant_id"].as_str().unwrap();
    assert_eq!(prov["status"], "provisioning");
    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{prov_id}/resume")).bearer_auth("hub-admin-secret").send().await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{prov_id}/suspend")).bearer_auth("hub-admin-secret").send().await.unwrap().status(),
        StatusCode::CONFLICT
    );

    // Unauthorized resume rejected (401); Suspend -> Resume -> Idempotent Resume -> Teardown -> Resume (409).
    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{tid}/resume")).send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{tid}/suspend")).bearer_auth("hub-admin-secret").send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(db::get_tenant(&db.lock().unwrap(), tid).unwrap().unwrap().status, "suspended");
    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{tid}/resume")).bearer_auth("hub-admin-secret").send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{tid}/resume")).bearer_auth("hub-admin-secret").send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(db::get_tenant(&db.lock().unwrap(), tid).unwrap().unwrap().status, "active");

    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{tid}/teardown")).bearer_auth("hub-admin-secret").send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{tid}/suspend")).bearer_auth("hub-admin-secret").send().await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        client.post(format!("http://{addr}/api/hub/tenants/{tid}/resume")).bearer_auth("hub-admin-secret").send().await.unwrap().status(),
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn hub_blocks_ssrf_channel_overrides_oauth_defaults_test_channel_and_tunnel() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let session_tok = {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, assigned_email, created_at)
             VALUES ('ten_hub', 'alice', 'http://127.0.0.1:19999', 'tok', 'configured', 'UTC', 22, 8, 'active', 'alice@hub.test', ?1)",
            [db::now_ms()],
        )
        .unwrap();
        auth::create_session(&conn, "ten_hub", "owner").unwrap()
    };
    let mut cfg = hub_cfg(dir.path());
    cfg.oauth_defaults.insert(
        "github".into(),
        config::OAuthAppDefault {
            client_id: "op-id".into(),
            client_secret: "op-secret".into(),
        },
    );
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot").await;
    let client = reqwest::Client::new();

    for (path, payload) in [
        ("/api/desk/channels/whatsapp", json!({"sidecar_url": "http://169.254.169.254/latest"})),
        ("/api/desk/channels/whatsapp", json!({"shared_secret": "forged-wa-secret"})),
        ("/api/desk/channels/email", json!({"api_base": "http://127.0.0.1:8787"})),
        ("/api/desk/channels/linq", json!({"api_base": "http://10.0.0.1:8080"})),
    ] {
        let resp = client.put(format!("http://{addr}{path}")).bearer_auth(&session_tok).json(&payload).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "expected 403 on {path}");
    }

    // Telegram and Linq webhook_secret without tenant's own credentials must be rejected (400).
    let bad_tg = client
        .put(format!("http://{addr}/api/desk/channels/telegram"))
        .bearer_auth(&session_tok)
        .json(&json!({"webhook_secret": "forged-secret"}))
        .send().await.unwrap();
    assert_eq!(bad_tg.status(), StatusCode::BAD_REQUEST);
    let bad_linq = client
        .put(format!("http://{addr}/api/desk/channels/linq"))
        .bearer_auth(&session_tok)
        .json(&json!({"webhook_secret": "forged-linq-secret"}))
        .send().await.unwrap();
    assert_eq!(bad_linq.status(), StatusCode::BAD_REQUEST);

    // Email agent_email updates channel config in Hub mode WITHOUT overwriting tenants.assigned_email.
    let ok_email = client
        .put(format!("http://{addr}/api/desk/channels/email"))
        .bearer_auth(&session_tok)
        .json(&json!({"agent_email": "spoofed@victim.test"}))
        .send().await.unwrap();
    assert_eq!(ok_email.status(), StatusCode::OK);
    {
        let conn = db.lock().unwrap();
        assert_eq!(db::resolve_email_config(&conn, "ten_hub").agent_email, "spoofed@victim.test");
        assert_eq!(db::get_tenant(&conn, "ten_hub").unwrap().unwrap().assigned_email.as_deref(), Some("alice@hub.test"));
    }

    // Shared operator OAuth defaults, direct test_channel SSRF, and host tunnel endpoints must be forbidden in Hub mode.
    assert_eq!(
        client.post(format!("http://{addr}/api/desk/integrations/github/apply-defaults")).bearer_auth(&session_tok).send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client.post(format!("http://{addr}/api/desk/channels/test")).bearer_auth(&session_tok).json(&json!({"channel": "telegram"})).send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client.get(format!("http://{addr}/api/desk/tunnel")).bearer_auth(&session_tok).send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client.post(format!("http://{addr}/api/desk/tunnel/stop")).bearer_auth(&session_tok).send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn hub_proxy_sandboxes_responses_strips_public_redirects_and_blocks_kageha_redirects() {
    let mock = Router::new()
        .route(
            "/api/integrations/github/callback",
            get(|| async { ([("content-type", "image/svg+xml")], "<svg onload=alert(1)/>") }),
        )
        .route(
            "/api/integrations/gmail/callback",
            get(|| async { (StatusCode::FOUND, [("location", "https://evil.example/phish")], "") }),
        )
        .route(
            "/api/mcp/oauth/callback",
            get(|| async { ([("content-type", "text/html; charset=utf-8")], "<script>alert(1)</script>") }),
        )
        .route(
            "/api/owner-profile",
            get(|| async { (StatusCode::FOUND, [("location", "http://169.254.169.254/latest/meta-data/")], "") }),
        );
    let mock_addr = spawn_router(mock).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, created_at)
             VALUES ('ten_xss', 'alice', ?1, 'tok', 'configured', 'UTC', 22, 8, 'active', ?2)",
            rusqlite::params![format!("http://{mock_addr}"), db::now_ms()],
        )
        .unwrap();
    }
    let addr = spawn_yori(db, Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await;
    let client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();

    for path in ["/t/ten_xss/api/integrations/github/callback", "/t/ten_xss/api/mcp/oauth/callback"] {
        let resp = client.get(format!("http://{addr}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "path {path}");
        assert_eq!(resp.headers().get("x-content-type-options").and_then(|v| v.to_str().ok()), Some("nosniff"));
        assert_eq!(resp.headers().get("content-security-policy").and_then(|v| v.to_str().ok()), Some("sandbox"));
    }

    // Public Hub integration proxy must strip upstream Location redirects.
    let redir = client.get(format!("http://{addr}/t/ten_xss/api/integrations/gmail/callback")).send().await.unwrap();
    assert_eq!(redir.headers().get("location"), None);
    assert_eq!(redir.headers().get("content-security-policy").and_then(|v| v.to_str().ok()), Some("sandbox"));

    // KagehaClient itself must never follow 302 redirects (e.g., to cloud metadata).
    let kc = kageha::KagehaClient::new(format!("http://{mock_addr}"), "tok");
    let err = kc.get_owner_profile().await.unwrap_err();
    assert!(err.contains("302"), "expected non-redirected 302 error, got: {err}");
}

#[tokio::test]
async fn hub_telegram_shared_bot_blocks_unlinked_hijack_and_cross_tenant_reactions() {
    let decided = Arc::new(AtomicUsize::new(0));
    let d_hits = decided.clone();
    let mock_b = Router::new().route(
        "/api/approvals",
        post(move || {
            let d = d_hits.clone();
            async move {
                d.fetch_add(1, Ordering::SeqCst);
                Json(json!({"ok": true, "status": "ok", "approval_id": "apr_bob", "session_id": "sess_b", "approved": true, "scope": "once", "decision": "approve"}))
            }
        }),
    );
    let mock_b_addr = spawn_router(mock_b).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let now = db::now_ms();
    {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, created_at)
             VALUES ('ten_a', 'alice', 'http://127.0.0.1:19991', 'tok-a', 'configured', 'UTC', 22, 8, 'active', ?1)",
            [now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, created_at)
             VALUES ('ten_b', 'bob', ?1, 'tok-b', 'configured', 'UTC', 22, 8, 'active', ?2)",
            rusqlite::params![format!("http://{mock_b_addr}"), now],
        )
        .unwrap();
        // Even if Tenant A previously persisted a webhook_secret without its own bot_token, it must be ignored.
        db::upsert_channel_config(&conn, "ten_a", "telegram", &json!({"enabled": true, "webhook_secret": "sec-a"})).unwrap();
        conn.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at, sender_id)
             VALUES ('lnk_b', 'ten_b', 'owner', 'telegram', 'operator-global-tg-bot', '999001', 'Bob TG', 'active', ?1, ?1, '999001')",
            [now],
        )
        .unwrap();
        // Seed a real pending approval + delivered outbox receipt on Tenant B so the reaction test has a positive control.
        conn.execute(
            "INSERT INTO threads(id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, updated_at, last_owner_at)
             VALUES ('thr_b', 'ten_b', 'telegram', '999001', 'sess_b', 'Bob', 'awaiting_approval', ?1, ?1)",
            [now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO messages(id, tenant_id, thread_id, channel_id, direction, body, media_json, created_at)
             VALUES ('msg_b', 'ten_b', 'thr_b', 'telegram', 'out', 'Approve?', '[]', ?1)",
            [now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO pending_decisions(id, tenant_id, thread_id, kageha_session_id, kind, decision_id, detail, meta_json, status, created_at, updated_at, expected_revision)
             VALUES ('pd_b', 'ten_b', 'thr_b', 'sess_b', 'approval', 'apr_bob', 'Allow read', '{\"tool\":\"web_fetch\",\"risk_class\":\"low\"}', 'pending', ?1, ?1, 1)",
            [now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, message_id, category, dedupe_key, body, media_json, status, delivery_state, provider_receipt, destination_link_id, provider_account, next_attempt_at, created_at)
             VALUES ('out_b', 'ten_b', 'telegram', '999001', 'thr_b', 'msg_b', 'approval', 'approval_r:ten_b:1:apr_bob', 'Approve?', '[]', 'sent', 'delivered', '42', 'lnk_b', 'operator-global-tg-bot', ?1, ?1)",
            [now],
        )
        .unwrap();
    }
    let cfg = Arc::new(hub_cfg(dir.path()));
    let queues = Arc::new(ChannelQueues::default());
    let addr = spawn_yori(db.clone(), cfg.clone(), queues.clone(), "boot").await;
    let client = reqwest::Client::new();

    // Unlinked victim hijack attempt by Tenant A using Tenant A's saved secret on shared bot must fail with 401!
    let unlinked_hijack = client
        .post(format!("http://{addr}/hooks/telegram?tenant=ten_a"))
        .header("x-telegram-bot-api-secret-token", "sec-a")
        .json(&json!({
            "update_id": 7000,
            "message": {"message_id": 41, "chat": {"id": 888777, "type": "private"}, "from": {"id": 888777}, "text": "verify 123456"}
        }))
        .send().await.unwrap();
    assert_eq!(unlinked_hijack.status(), StatusCode::UNAUTHORIZED);

    // Even with the shared operator secret, Tenant A's tenant-scoped webhook cannot impersonate Tenant B's linked peer (403).
    let cross_tenant = client
        .post(format!("http://{addr}/hooks/telegram?tenant=ten_a"))
        .header("x-telegram-bot-api-secret-token", "shared-tg-secret")
        .json(&json!({
            "update_id": 7001,
            "message": {"message_id": 42, "chat": {"id": 999001, "type": "private"}, "from": {"id": 999001}, "text": "impersonated"}
        }))
        .send().await.unwrap();
    assert_eq!(cross_tenant.status(), StatusCode::FORBIDDEN);

    // Cross-tenant reaction claiming Tenant B's verified peer must be ignored with ZERO side effects.
    let cross_rx = router::handle_inbound_reaction(
        db.clone(), cfg.clone(), queues.clone(),
        channels::InboundReaction {
            tenant_id: "ten_a".into(), channel_id: "telegram".into(), provider_account: "operator-global-tg-bot".into(),
            peer_id: "999001".into(), sender_id: Some("999001".into()), target_external_msg_id: "42".into(),
            emoji: "👍".into(), is_group: false, received_at: now,
        },
    ).await.unwrap();
    assert!(cross_rx.is_none(), "cross-tenant reaction must be ignored");
    assert_eq!(decided.load(Ordering::SeqCst), 0, "cross-tenant reaction must not call tenant B Kageha");

    // Positive control: same-tenant reaction on Tenant B succeeds and calls Tenant B's Kageha!
    let same_rx = router::handle_inbound_reaction(
        db.clone(), cfg, queues,
        channels::InboundReaction {
            tenant_id: "ten_b".into(), channel_id: "telegram".into(), provider_account: "operator-global-tg-bot".into(),
            peer_id: "999001".into(), sender_id: Some("999001".into()), target_external_msg_id: "42".into(),
            emoji: "👍".into(), is_group: false, received_at: now,
        },
    ).await.unwrap();
    assert!(same_rx.is_some(), "same-tenant positive control reaction must succeed");
    assert_eq!(decided.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn hub_email_webhook_blocks_cross_tenant_spoof_and_zero_kageha_calls() {
    let bob_hits = Arc::new(AtomicUsize::new(0));
    let h = bob_hits.clone();
    let mock_bob = Router::new().fallback(move || {
        let h = h.clone();
        async move {
            h.fetch_add(1, Ordering::SeqCst);
            Json(json!({"ok": true}))
        }
    });
    let mock_bob_addr = spawn_router(mock_bob).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let now = db::now_ms();
    {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, assigned_email, created_at)
             VALUES ('ten_a', 'alice', 'http://127.0.0.1:19991', 'tok-a', 'configured', 'UTC', 22, 8, 'active', 'alice@hub.test', ?1)",
            [now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, assigned_email, created_at)
             VALUES ('ten_b', 'bob', ?1, 'tok-b', 'configured', 'UTC', 22, 8, 'active', 'bob@hub.test', ?2)",
            rusqlite::params![format!("http://{mock_bob_addr}"), now],
        )
        .unwrap();
        db::upsert_channel_config(&conn, "ten_a", "email", &json!({"enabled": true, "webhook_secret": "alice-em-sec", "agent_email": "alice@hub.test"})).unwrap();
        conn.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at, sender_id)
             VALUES ('lnk_bob_em', 'ten_b', 'owner', 'email', 'bob@hub.test', 'bob@personal.test', 'Bob Mail', 'active', ?1, ?1, 'bob@personal.test')",
            [now],
        )
        .unwrap();
    }
    let addr = spawn_yori(db, Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await;
    let client = reqwest::Client::new();

    // Tenant A posting to /hooks/email?tenant=ten_a targeting Bob's agent_email + verified sender must get 403 and zero Bob Kageha calls.
    let resp = client
        .post(format!("http://{addr}/hooks/email?tenant=ten_a"))
        .header("x-yori-email-secret", "alice-em-sec")
        .json(&json!({
            "to": "bob@hub.test",
            "from": "bob@personal.test",
            "subject": "Spoof",
            "text": "run shell",
            "headers": {"authentication-results": "mx.hub.test; dmarc=pass; dkim=pass"}
        }))
        .send().await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(bob_hits.load(Ordering::SeqCst), 0, "Bob Kageha must receive zero requests");
}

#[tokio::test]
async fn hub_custom_email_and_mac_bridge_namespace_prevent_unlinked_claim() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let now = db::now_ms();
    let (sess_a, sess_b, br_a, br_b) = {
        let conn = db.lock().unwrap();
        for (id, slug, email) in [("ten_a", "alice", "alice@yori.local"), ("ten_b", "bob", "bob@yori.local")] {
            conn.execute(
                "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, assigned_email, created_at)
                 VALUES (?1, ?2, ?3, 'tok', 'configured', 'UTC', 22, 8, 'active', ?4, ?5)",
                rusqlite::params![id, slug, format!("http://127.0.0.1:{}", if id == "ten_a" { 19981 } else { 19982 }), email, now],
            )
            .unwrap();
        }
        db::upsert_channel_config(&conn, "ten_a", "email", &json!({"enabled": true, "webhook_secret": "sec-a", "agent_email": "yori@alice.com"})).unwrap();
        db::upsert_channel_config(&conn, "ten_b", "email", &json!({"enabled": true, "webhook_secret": "sec-b", "agent_email": "yori@bob.com"})).unwrap();
        (
            auth::create_session(&conn, "ten_a", "owner").unwrap(),
            auth::create_session(&conn, "ten_b", "owner").unwrap(),
            auth::issue_bridge_token(&conn, "ten_a").unwrap(),
            auth::issue_bridge_token(&conn, "ten_b").unwrap(),
        )
    };
    let addr = spawn_yori(db.clone(), Arc::new(hub_cfg(dir.path())), Arc::new(ChannelQueues::default()), "boot").await;
    let client = reqwest::Client::new();

    // Alice tries to pre-claim Bob's custom agent_email (yori@bob.com) & Bob's phone (+15559990000) via Desk challenge.
    let ch_a_em: Value = client
        .post(format!("http://{addr}/api/desk/links/challenge"))
        .bearer_auth(&sess_a)
        .json(&json!({"channel_id": "email", "provider_account": "yori@bob.com", "peer_id": "bob@personal.com"}))
        .send().await.unwrap().json().await.unwrap();
    let code_a_em = ch_a_em["code"].as_str().unwrap();

    let ch_a_br: Value = client
        .post(format!("http://{addr}/api/desk/links/challenge"))
        .bearer_auth(&sess_a)
        .json(&json!({"channel_id": "mac_imessage", "provider_account": "bridge", "peer_id": "+15559990000"}))
        .send().await.unwrap().json().await.unwrap();
    let code_a_br = ch_a_br["code"].as_str().unwrap();

    // Even if Alice verifies both under her own tenant, her links are namespaced (own:ten_a / bridge:ten_a),
    // so Bob's real webhook & Mac bridge are NEVER locked out (both return 200 OK).
    assert_eq!(
        client
            .post(format!("http://{addr}/hooks/email?tenant=ten_a"))
            .header("x-yori-email-secret", "sec-a")
            .json(&json!({
                "to": "yori@bob.com", "from": "bob@personal.com", "text": format!("verify {code_a_em}"),
                "headers": {"authentication-results": "mx.test; dmarc=pass"}
            }))
            .send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .post(format!("http://{addr}/api/hub/bridge/inbound"))
            .bearer_auth(&br_a)
            .json(&json!({"peer_id": "+15559990000", "text": format!("verify {code_a_br}")}))
            .send().await.unwrap().status(),
        StatusCode::OK
    );

    // Bob's own custom email challenge + inbound webhook and Mac Bridge inbound MUST NOT be blocked by Alice!
    let ch_b_em: Value = client
        .post(format!("http://{addr}/api/desk/links/challenge"))
        .bearer_auth(&sess_b)
        .json(&json!({"channel_id": "email", "provider_account": "yori@bob.com", "peer_id": "bob@personal.com"}))
        .send().await.unwrap().json().await.unwrap();
    let code_b_em = ch_b_em["code"].as_str().unwrap();
    assert_eq!(
        client
            .post(format!("http://{addr}/hooks/email?tenant=ten_b"))
            .header("x-yori-email-secret", "sec-b")
            .json(&json!({
                "to": "yori@bob.com", "from": "bob@personal.com", "text": format!("verify {code_b_em}"),
                "headers": {"authentication-results": "mx.test; dmarc=pass"}
            }))
            .send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .post(format!("http://{addr}/api/hub/bridge/inbound"))
            .bearer_auth(&br_b)
            .json(&json!({"peer_id": "+15559990000", "text": "hello bob"}))
            .send().await.unwrap().status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn desk_magic_link_control_end_to_end_and_security_guards() {
    use router::{parse_control, ControlCommand};

    // 1. Strict command parsing (no false positives on ordinary sentences).
    for cmd in ["desk", "/desk", "DESK", "open desk", "desk link"] {
        assert_eq!(parse_control(cmd), Some(ControlCommand::DeskLink), "expected DeskLink for {cmd}");
    }
    for non_cmd in ["clean my desk", "desk setup", "at my desk", "open desk settings"] {
        assert_eq!(parse_control(non_cmd), None, "unexpected control match for {non_cmd}");
    }

    // 2. End-to-end Hub Telegram owner -> outbox #magic= link -> POST /api/auth/magic -> single-use burn.
    let kageha_hits = Arc::new(AtomicUsize::new(0));
    let kh = kageha_hits.clone();
    let mock_kageha = Router::new().fallback(move || {
        let kh = kh.clone();
        async move {
            kh.fetch_add(1, Ordering::SeqCst);
            Json(json!({"ok": true}))
        }
    });
    let mock_addr = spawn_router(mock_kageha).await;
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let now = db::now_ms();
    let mut cfg_raw = hub_cfg(dir.path());
    cfg_raw.public_url = "https://yori.example.com".into();
    let cfg = Arc::new(cfg_raw);
    let queues = Arc::new(ChannelQueues::default());
    {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, assigned_email, created_at)
             VALUES ('ten_desk', 'alice', ?1, 'tok', 'configured', 'UTC', 22, 8, 'active', 'alice@hub.test', ?2)",
            rusqlite::params![format!("http://{mock_addr}"), now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at, sender_id)
             VALUES ('lnk_tg_owner', 'ten_desk', 'owner', 'telegram', 'operator-global-tg-bot', '555001', 'Alice TG', 'active', ?1, ?1, '555001')",
            [now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at, sender_id)
             VALUES ('lnk_tg_guest', 'ten_desk', 'guest', 'telegram', 'operator-global-tg-bot', '555002', 'Guest TG', 'active', ?1, ?1, '555002')",
            [now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO verified_channel_links(id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at, sender_id)
             VALUES ('lnk_em_owner', 'ten_desk', 'owner', 'email', 'alice@hub.test', 'alice@personal.test', 'Alice Mail', 'active', ?1, ?1, 'alice@personal.test')",
            [now],
        )
        .unwrap();
    }
    let addr = spawn_yori(db.clone(), cfg.clone(), queues.clone(), "boot").await;

    let run_inbound = |channel: &str, account: &str, peer: &str, text: &str, ext: &str| {
        let db = db.clone();
        let cfg = cfg.clone();
        let queues = queues.clone();
        let ext = ext.to_string();
        let mut msg = channels::InboundMessage::new("ten_desk", channel, peer, text)
            .with_ids(Some(ext.clone()), None, Some(peer.into()))
            .with_context(account, vec![], false);
        msg.received_at = db::now_ms();
        async move {
            let req_row = {
                let conn = db.lock().unwrap();
                match api::record_inbound_event(&conn, &msg, Some(&ext)).unwrap() {
                    db::IntakeOutcome::Created(r) => r,
                    db::IntakeOutcome::Duplicate(r) => r,
                }
            };
            let reply = router::handle_durable_inbound(db, cfg, queues, req_row.clone(), msg).await.unwrap();
            (req_row.id, reply)
        }
    };

    // Verified Telegram owner gets a valid single-use #magic= link via outbox (zero Kageha calls).
    let (req_id, reply) = run_inbound("telegram", "operator-global-tg-bot", "555001", "/desk", "tg_desk_1").await;
    assert_eq!(kageha_hits.load(Ordering::SeqCst), 0, "desk control must not call Kageha");
    assert!(reply.contains("https://yori.example.com/desk/#magic="), "reply: {reply}");

    // Verify rendered outbox body carries intact URL and inbound_requests.result_summary is redacted.
    let (outbox_body, summary): (String, String) = {
        let conn = db.lock().unwrap();
        let ob: String = conn
            .query_row("SELECT body FROM outbox WHERE tenant_id='ten_desk' AND peer_id='555001' ORDER BY created_at DESC LIMIT 1", [], |r| r.get(0))
            .unwrap();
        let sum: String = conn
            .query_row("SELECT result_summary FROM inbound_requests WHERE id=?1", [&req_id], |r| r.get(0))
            .unwrap();
        (ob, sum)
    };
    assert!(!summary.contains("#magic="), "inbound_requests.result_summary must not store raw magic token: {summary}");
    let token = outbox_body.split("https://yori.example.com/desk/#magic=").nth(1).expect("magic token in outbox").trim();

    // Redeem via POST /api/auth/magic -> 200 OK + session cookie; replay -> 401 Unauthorized.
    let client = reqwest::Client::new();
    let redeem = client.post(format!("http://{addr}/api/auth/magic")).json(&json!({"token": token})).send().await.unwrap();
    assert_eq!(redeem.status(), StatusCode::OK);
    let body: Value = redeem.json().await.unwrap();
    assert_eq!(body["tenant_id"], "ten_desk");
    let replay = client.post(format!("http://{addr}/api/auth/magic")).json(&json!({"token": token})).send().await.unwrap();
    assert_eq!(replay.status(), StatusCode::UNAUTHORIZED);

    // Email channel, Desk channel, and non-owner guest link must never receive a #magic= link.
    let (_, em_reply) = run_inbound("email", "alice@hub.test", "alice@personal.test", "desk", "em_desk_1").await;
    assert!(!em_reply.contains("#magic=") && em_reply.to_lowercase().contains("email"), "em_reply: {em_reply}");

    let (_, guest_reply) = run_inbound("telegram", "operator-global-tg-bot", "555002", "desk", "tg_guest_1").await;
    assert!(!guest_reply.contains("#magic="), "guest link must not get magic token: {guest_reply}");

    let (_, desk_reply) = run_inbound("desk", "", "owner", "desk", "desk_self_1").await;
    assert!(!desk_reply.contains("#magic=") && desk_reply.contains("already signed in"), "desk_reply: {desk_reply}");

    // Loopback public_url or cleartext http:// in Hub mode must refuse to mint a link.
    {
        let conn = db.lock().unwrap();
        conn.execute("UPDATE tenants SET public_url='http://127.0.0.1:4141' WHERE id='ten_desk'", []).unwrap();
    }
    let (_, loop_reply) = run_inbound("telegram", "operator-global-tg-bot", "555001", "desk", "tg_desk_loop").await;
    assert!(!loop_reply.contains("#magic=") && loop_reply.contains("public URL"), "loop_reply: {loop_reply}");

    {
        let conn = db.lock().unwrap();
        conn.execute("UPDATE tenants SET public_url='http://yori.example.com' WHERE id='ten_desk'", []).unwrap();
    }
    let (_, http_reply) = run_inbound("telegram", "operator-global-tg-bot", "555001", "desk", "tg_desk_http").await;
    assert!(!http_reply.contains("#magic=") && http_reply.contains("HTTPS"), "http_reply: {http_reply}");
}

#[cfg(unix)]
#[tokio::test]
async fn hub_per_user_invite_quota_enforces_limits_rollbacks_and_reissue_isolation() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("provisioner.sock");
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let (tok_rakesh, tok_stranger) = {
        let conn = db.lock().unwrap();
        for (id, slug, url) in [
            ("ten_rakesh", "rakesh", "http://127.0.0.1:19801"),
            ("ten_other", "other", "http://127.0.0.1:19802"),
        ] {
            conn.execute(
                "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, created_at)
                 VALUES (?1, ?2, ?3, 'tok', 'configured', 'UTC', 22, 8, 'active', ?4)",
                rusqlite::params![id, slug, url, db::now_ms()],
            ).unwrap();
        }
        (
            auth::create_session(&conn, "ten_rakesh", "owner").unwrap(),
            auth::create_session(&conn, "ten_other", "owner").unwrap(),
        )
    };

    let mut cfg = hub_cfg(dir.path());
    cfg.hub_provisioner_sock = Some(sock_path.clone());
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot").await;
    let mock_kageha_addr = spawn_router(Router::new().route("/api/meta", get(|| async { Json(json!({"ok": true})) }))).await;

    // Start a mock Unix-socket host provisioner that registers new tenants over /api/hub/tenants
    // (or simulates failure when slug == "failme").
    let listener = UnixListener::bind(&sock_path).unwrap();
    let prov_task = tokio::spawn(async move {
        let http = reqwest::Client::new();
        while let Ok((stream, _)) = listener.accept().await {
            let http = http.clone();
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut line = String::new();
                let _ = BufReader::new(r).read_line(&mut line).await;
                let req: Value = serde_json::from_str(line.trim()).unwrap_or_default();
                let slug = req["slug"].as_str().unwrap_or("");
                let invited_by = req["invited_by"].as_str().unwrap_or("");
                let resp = if slug == "failme" {
                    json!({"ok": false, "status": 502, "error": "simulated container error"})
                } else {
                    let create = http
                        .post(format!("http://{addr}/api/hub/tenants"))
                        .bearer_auth("hub-admin-secret")
                        .json(&json!({
                            "slug": slug,
                            "kageha_url": format!("http://{mock_kageha_addr}"),
                            "kageha_token": "child-tok",
                            "invited_by": invited_by,
                        }))
                        .send().await.unwrap();
                    let body: Value = create.json().await.unwrap();
                    json!({"ok": true, "tenant_id": body["tenant_id"], "slug": slug, "invite_url": body["invite_url"]})
                };
                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
            });
        }
    });

    let client = reqwest::Client::new();
    // 1. Default quota is 0 -> disabled and POST returns 403.
    let list0: Value = client.get(format!("http://{addr}/api/desk/invites"))
        .header("cookie", format!("yori_session={tok_rakesh}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(list0["enabled"], false);
    assert_eq!(list0["invites_remaining"], 0);
    let denied = client.post(format!("http://{addr}/api/desk/invites"))
        .header("cookie", format!("yori_session={tok_rakesh}"))
        .json(&json!({"slug": "priya"})).send().await.unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    // 2. Operator grants 35 invites via PUT /api/hub/tenants/{id}/invite-quota -> succeeds.
    let grant: Value = client.put(format!("http://{addr}/api/hub/tenants/ten_rakesh/invite-quota"))
        .bearer_auth("hub-admin-secret")
        .json(&json!({"invite_quota": 35}))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(grant["invite_quota"], 35);
    assert_eq!(grant["invites_remaining"], 35);

    // 3. Reserved/invalid slugs fail 400 without consuming quota.
    for bad in ["", "admin", "yori", "-leading", "bad_char", "../x", "toolongslug123"] {
        let r = client.post(format!("http://{addr}/api/desk/invites"))
            .header("cookie", format!("yori_session={tok_rakesh}"))
            .json(&json!({"slug": bad})).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "slug {bad}");
    }

    // 4. Provisioner failure rolls back reserved invite slot cleanly.
    let fail = client.post(format!("http://{addr}/api/desk/invites"))
        .header("cookie", format!("yori_session={tok_rakesh}"))
        .json(&json!({"slug": "failme"})).send().await.unwrap();
    assert_eq!(fail.status(), StatusCode::BAD_GATEWAY);
    let after_fail: Value = client.get(format!("http://{addr}/api/desk/invites"))
        .header("cookie", format!("yori_session={tok_rakesh}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(after_fail["invites_used"], 0);
    assert_eq!(after_fail["invites_remaining"], 35);

    // 5. Valid invite (including mixed-case input normalized to lowercase) provisions priya, decrements remaining to 34, and shows up in invited list.
    let ok: Value = client.post(format!("http://{addr}/api/desk/invites"))
        .header("cookie", format!("yori_session={tok_rakesh}"))
        .json(&json!({"slug": "Priya"})).send().await.unwrap().json().await.unwrap();
    assert_eq!(ok["ok"], true);
    assert_eq!(ok["slug"], "priya");
    assert_eq!(ok["invites_used"], 1);
    assert_eq!(ok["invites_remaining"], 34);
    assert!(ok["invite_url"].as_str().unwrap().contains("/desk/#invite="));
    let priya_id = ok["tenant_id"].as_str().unwrap().to_string();

    // 6. Inviter can rotate link while unclaimed (revoking previous link); unrelated tenant CANNOT (403).
    let old_code = ok["invite_url"].as_str().unwrap().split("#invite=").nth(1).unwrap().to_string();
    let reissue_res = client.post(format!("http://{addr}/api/desk/invites/{priya_id}/reissue"))
        .header("cookie", format!("yori_session={tok_rakesh}")).send().await.unwrap();
    assert_eq!(reissue_res.status(), StatusCode::OK);
    let reissue_body: Value = reissue_res.json().await.unwrap();
    let new_code = reissue_body["invite_url"].as_str().unwrap().split("#invite=").nth(1).unwrap().to_string();
    assert_ne!(old_code, new_code);
    let reissue_bad = client.post(format!("http://{addr}/api/desk/invites/{priya_id}/reissue"))
        .header("cookie", format!("yori_session={tok_stranger}")).send().await.unwrap();
    assert_eq!(reissue_bad.status(), StatusCode::FORBIDDEN);

    // 7. Old rotated code fails 401; new code succeeds; once claimed, inviter is permanently locked out (409).
    let old_redeem = client.post(format!("http://{addr}/api/auth/invite"))
        .json(&json!({"code": old_code})).send().await.unwrap();
    assert_eq!(old_redeem.status(), StatusCode::UNAUTHORIZED);
    let new_redeem = client.post(format!("http://{addr}/api/auth/invite"))
        .json(&json!({"code": new_code})).send().await.unwrap();
    assert_eq!(new_redeem.status(), StatusCode::OK);
    let list_claimed: Value = client.get(format!("http://{addr}/api/desk/invites"))
        .header("cookie", format!("yori_session={tok_rakesh}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(list_claimed["invited"][0]["claimed"], true);
    let reissue_after_claim = client.post(format!("http://{addr}/api/desk/invites/{priya_id}/reissue"))
        .header("cookie", format!("yori_session={tok_rakesh}")).send().await.unwrap();
    assert_eq!(reissue_after_claim.status(), StatusCode::CONFLICT);

    prov_task.abort();
}

#[tokio::test]
async fn hub_owner_password_pair_code_and_session_revocation_flow() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tok_initial = {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, created_at)
             VALUES ('ten_priya', 'priya', 'http://127.0.0.1:19811', 'tok', 'configured', 'UTC', 22, 8, 'active', ?1)",
            rusqlite::params![db::now_ms()],
        ).unwrap();
        auth::create_session(&conn, "ten_priya", "owner").unwrap()
    };

    let cfg = hub_cfg(dir.path());
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot").await;
    let client = reqwest::Client::new();

    // 1. Security status initially shows has_password = false, 1 session.
    let sec0: Value = client.get(format!("http://{addr}/api/desk/auth/security"))
        .header("cookie", format!("yori_session={tok_initial}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(sec0["slug"], "priya");
    assert_eq!(sec0["has_password"], false);
    assert_eq!(sec0["active_sessions"], 1);

    // 2. Too-short password rejected (400); 14-char password succeeds.
    let short = client.post(format!("http://{addr}/api/desk/auth/password"))
        .header("cookie", format!("yori_session={tok_initial}"))
        .json(&json!({"new_password": "short"})).send().await.unwrap();
    assert_eq!(short.status(), StatusCode::BAD_REQUEST);
    let set_pw = client.post(format!("http://{addr}/api/desk/auth/password"))
        .header("cookie", format!("yori_session={tok_initial}"))
        .json(&json!({"new_password": "correct-horse-battery"})).send().await.unwrap();
    assert_eq!(set_pw.status(), StatusCode::OK);

    // 3. Changing existing password requires current_password.
    let no_cur = client.post(format!("http://{addr}/api/desk/auth/password"))
        .header("cookie", format!("yori_session={tok_initial}"))
        .json(&json!({"new_password": "another-strong-pass"})).send().await.unwrap();
    assert_eq!(no_cur.status(), StatusCode::UNAUTHORIZED);

    // 4. Unknown slug and wrong password both return identical 401 "Invalid credentials".
    let bad_user = client.post(format!("http://{addr}/api/auth/login"))
        .json(&json!({"slug": "nobody", "password": "correct-horse-battery"})).send().await.unwrap();
    assert_eq!(bad_user.status(), StatusCode::UNAUTHORIZED);
    let bad_user_body: Value = bad_user.json().await.unwrap();
    let bad_pw = client.post(format!("http://{addr}/api/auth/login"))
        .json(&json!({"slug": "priya", "password": "wrong-password-123"})).send().await.unwrap();
    assert_eq!(bad_pw.status(), StatusCode::UNAUTHORIZED);
    let bad_pw_body: Value = bad_pw.json().await.unwrap();
    assert_eq!(bad_user_body["error"], bad_pw_body["error"]);

    // 5. Valid password login issues a second session cookie.
    let login_res = client.post(format!("http://{addr}/api/auth/login"))
        .json(&json!({"slug": "priya", "password": "correct-horse-battery"})).send().await.unwrap();
    assert_eq!(login_res.status(), StatusCode::OK);
    let set_cookie = login_res.headers().get("set-cookie").unwrap().to_str().unwrap().to_string();
    let tok_second = set_cookie.split(';').next().unwrap().strip_prefix("yori_session=").unwrap().to_string();

    // 6. Generate 5-min self-pairing code -> redeem once -> reuse rejected (401).
    let pair_meta: Value = client.post(format!("http://{addr}/api/desk/auth/pair-code"))
        .header("cookie", format!("yori_session={tok_initial}")).send().await.unwrap().json().await.unwrap();
    let pair_code = pair_meta["code"].as_str().unwrap().to_string();
    assert!(pair_code.starts_with("pair_"));
    let pair_ok = client.post(format!("http://{addr}/api/auth/pair"))
        .json(&json!({"code": pair_code})).send().await.unwrap();
    assert_eq!(pair_ok.status(), StatusCode::OK);
    let pair_cookie = pair_ok.headers().get("set-cookie").unwrap().to_str().unwrap().to_string();
    let tok_third = pair_cookie.split(';').next().unwrap().strip_prefix("yori_session=").unwrap().to_string();
    let pair_reuse = client.post(format!("http://{addr}/api/auth/pair"))
        .json(&json!({"code": pair_code})).send().await.unwrap();
    assert_eq!(pair_reuse.status(), StatusCode::UNAUTHORIZED);

    // 7. Revoke other sessions keeps current session alive and kills the other two.
    let rev: Value = client.post(format!("http://{addr}/api/desk/auth/sessions/revoke-others"))
        .header("cookie", format!("yori_session={tok_second}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(rev["revoked"], 2);
    let me_kept: Value = client.get(format!("http://{addr}/api/auth/me"))
        .header("cookie", format!("yori_session={tok_second}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(me_kept["authenticated"], true);
    for dead in [tok_initial, tok_third] {
        let me_dead: Value = client.get(format!("http://{addr}/api/auth/me"))
            .header("cookie", format!("yori_session={dead}")).send().await.unwrap().json().await.unwrap();
        assert_eq!(me_dead["authenticated"], false);
    }
}

#[tokio::test]
async fn hub_managed_llm_proxy_enforces_vkey_allowlist_quota_and_error_scrubbing() {
    use axum::http::HeaderMap;
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::Router;
    use std::sync::atomic::{AtomicBool, Ordering};

    let saw_leak = Arc::new(AtomicBool::new(false));
    let force_auth_err = Arc::new(AtomicBool::new(false));
    let saw_leak_c = saw_leak.clone();
    let force_err_c = force_auth_err.clone();
    let upstream_app = Router::new().route(
        "/chat/completions",
        post(move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
            let saw_leak = saw_leak_c.clone();
            let force_err = force_err_c.clone();
            async move {
                let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
                if auth != "Bearer sk-hub-master-secret-999"
                    || headers.contains_key("cookie")
                    || headers.contains_key("openai-organization")
                {
                    saw_leak.store(true, Ordering::SeqCst);
                }
                if force_err.load(Ordering::SeqCst) {
                    return (
                        StatusCode::UNAUTHORIZED,
                        "Invalid API key sk-hub-master-secret-999 for https://api.upstream.test?key=secret",
                    )
                        .into_response();
                }
                if body["stream"] == true {
                    let sse = "data: {\"id\":\"cmpl_1\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n";
                    return (
                        StatusCode::OK,
                        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                        sse,
                    )
                        .into_response();
                }
                axum::Json(json!({"id": "cmpl_1", "model": body["model"], "choices": [{"message": {"content": "ok"}}]})).into_response()
            }
        }),
    );
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let up_task = tokio::spawn(async move { axum::serve(up_listener, upstream_app).await.unwrap(); });

    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let tok_user = {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, status, created_at)
             VALUES ('ten_u1', 'u1', 'http://127.0.0.1:19821', 'tok', 'configured', 'UTC', 22, 8, 'active', ?1)",
            rusqlite::params![db::now_ms()],
        ).unwrap();
        auth::create_session(&conn, "ten_u1", "owner").unwrap()
    };

    let mut cfg = hub_cfg(dir.path());
    cfg.hub_llm_upstream_url = Some(format!("http://{up_addr}"));
    cfg.hub_llm_api_key = Some("sk-hub-master-secret-999".into());
    cfg.hub_llm_models = vec!["gpt-4.1-mini".into()];
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot").await;
    let client = reqwest::Client::new();

    // 1. Operator mints virtual key & sets daily limit to 2.
    let vkey_res: Value = client.post(format!("http://{addr}/api/hub/tenants/ten_u1/proxy-token"))
        .bearer_auth("hub-admin-secret").send().await.unwrap().json().await.unwrap();
    let vkey1 = vkey_res["token"].as_str().unwrap().to_string();
    assert!(vkey1.starts_with("yori_vkey_"));
    let lim_res: Value = client.put(format!("http://{addr}/api/hub/tenants/ten_u1/proxy-limits"))
        .bearer_auth("hub-admin-secret")
        .json(&json!({"llm_daily_limit": 2, "search_daily_limit": 5})).send().await.unwrap().json().await.unwrap();
    assert_eq!(lim_res["llm_daily_limit"], 2);

    // 2. GET /api/managed/v1/models lists only allowlisted model.
    let models: Value = client.get(format!("http://{addr}/api/managed/v1/models"))
        .bearer_auth(&vkey1).send().await.unwrap().json().await.unwrap();
    assert_eq!(models["data"].as_array().unwrap().len(), 1);
    assert_eq!(models["data"][0]["id"], "gpt-4.1-mini");

    // 3. Disallowed model rejected (403) without consuming quota.
    let bad_model = client.post(format!("http://{addr}/api/managed/v1/chat/completions"))
        .bearer_auth(&vkey1)
        .json(&json!({"model": "gpt-5-expensive", "messages": []})).send().await.unwrap();
    assert_eq!(bad_model.status(), StatusCode::FORBIDDEN);

    // 4. Allowed non-streaming & streaming requests succeed, strip tenant headers, inject master key.
    let r1 = client.post(format!("http://{addr}/api/managed/v1/chat/completions"))
        .bearer_auth(&vkey1)
        .header("cookie", "steal=1")
        .header("openai-organization", "evil")
        .json(&json!({"model": "gpt-4.1-mini", "messages": [{"role": "user", "content": "hi"}]}))
        .send().await.unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert!(!saw_leak.load(Ordering::SeqCst));

    let r2 = client.post(format!("http://{addr}/api/managed/v1/chat/completions"))
        .bearer_auth(&vkey1)
        .json(&json!({"model": "gpt-4.1-mini", "stream": true, "messages": []}))
        .send().await.unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let stream_body = r2.text().await.unwrap();
    assert!(stream_body.contains("data: [DONE]"));

    // 5. 3rd request hits daily limit (429) and Desk status reports 2/2.
    let r3 = client.post(format!("http://{addr}/api/managed/v1/chat/completions"))
        .bearer_auth(&vkey1)
        .json(&json!({"model": "gpt-4.1-mini", "messages": []})).send().await.unwrap();
    assert_eq!(r3.status(), StatusCode::TOO_MANY_REQUESTS);
    let desk_status: Value = client.get(format!("http://{addr}/api/desk/managed-proxy"))
        .header("cookie", format!("yori_session={tok_user}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(desk_status["enabled"], true);
    assert_eq!(desk_status["llm_used_today"], 2);
    assert_eq!(desk_status["llm_daily_limit"], 2);

    // 6. Raise limit, rotate token (old token revoked 401), verify upstream 401 scrubbed to 503 with zero secret leak.
    client.put(format!("http://{addr}/api/hub/tenants/ten_u1/proxy-limits"))
        .bearer_auth("hub-admin-secret").json(&json!({"llm_daily_limit": 10})).send().await.unwrap();
    let vkey2 = client.post(format!("http://{addr}/api/hub/tenants/ten_u1/proxy-token"))
        .bearer_auth("hub-admin-secret").send().await.unwrap().json::<Value>().await.unwrap()["token"].as_str().unwrap().to_string();
    let old_tok_res = client.get(format!("http://{addr}/api/managed/v1/models"))
        .bearer_auth(&vkey1).send().await.unwrap();
    assert_eq!(old_tok_res.status(), StatusCode::UNAUTHORIZED);

    force_auth_err.store(true, Ordering::SeqCst);
    let err_res = client.post(format!("http://{addr}/api/managed/v1/chat/completions"))
        .bearer_auth(&vkey2)
        .json(&json!({"model": "gpt-4.1-mini", "messages": []})).send().await.unwrap();
    assert_eq!(err_res.status(), StatusCode::SERVICE_UNAVAILABLE);
    let err_body = err_res.text().await.unwrap();
    assert!(!err_body.contains("sk-hub-master-secret-999"));

    // 7. Suspending tenant immediately invalidates virtual key.
    client.post(format!("http://{addr}/api/hub/tenants/ten_u1/suspend"))
        .bearer_auth("hub-admin-secret").send().await.unwrap();
    let susp = client.get(format!("http://{addr}/api/managed/v1/models"))
        .bearer_auth(&vkey2).send().await.unwrap();
    assert!(matches!(susp.status(), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN));

    up_task.abort();
}
