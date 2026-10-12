mod api;
mod auth;
mod channels;
mod cli;
mod config;
mod db;
mod kageha;
mod outbound_gate;
mod proactive;
mod renderer;
mod router;
mod turn_runner;

use api::AppState;
use config::{Config, Mode};
use kageha::{KagehaClient, KagehaSupervisor};
use router::ChannelQueues;
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let cmd = args.get(1).map(String::as_str).unwrap_or("serve");

    match cmd {
        "serve" => {
            let open_browser = args.iter().any(|a| a == "--open" || a == "-o");
            if let Err(e) = run_serve(open_browser).await {
                eprintln!("yori serve error: {e}");
                std::process::exit(1);
            }
        }
        "init" => {
            if let Err(e) = cli::run_init() {
                eprintln!("yori init error: {e}");
                std::process::exit(1);
            }
        }
        "service" => {
            let sub = args.get(2).map(String::as_str).unwrap_or("status");
            if let Err(e) = cli::run_service(sub) {
                eprintln!("yori service error: {e}");
                std::process::exit(1);
            }
        }
        "mac-bridge" => {
            config::load_dotenv_defaults();
            let hub_url =
                std::env::var("YORI_HUB_URL").unwrap_or_else(|_| "http://127.0.0.1:4141".into());
            let token = match std::env::var("YORI_BRIDGE_TOKEN") {
                Ok(t) if !t.trim().is_empty() => t,
                _ => {
                    eprintln!(
                        "YORI_BRIDGE_TOKEN is required (issue one via Owner Desk -> Channels or POST /api/hub/bridge/token)"
                    );
                    std::process::exit(1);
                }
            };
            let allowed = std::env::var("YORI_MAC_ALLOWED_HANDLE")
                .ok()
                .filter(|s| !s.trim().is_empty());
            if let Err(e) = channels::mac_messages::run_mac_bridge(hub_url, token, allowed).await {
                eprintln!("yori mac-bridge error: {e}");
                std::process::exit(1);
            }
        }
        "doctor" => run_doctor().await,
        "version" | "--version" | "-V" => {
            println!(
                "yori {} ({})",
                env!("CARGO_PKG_VERSION"),
                env!("YORI_GIT_SHA")
            );
        }
        "help" | "--help" | "-h" => {
            println!(
                "Yori {} — Personal Assistant Runtime (powered by Kageha)\n",
                env!("CARGO_PKG_VERSION")
            );
            println!("Commands:");
            println!("  yori init                        Interactive first-run setup wizard (~/.yori/.env)");
            println!("  yori serve [--open]              Start Yori server (optionally opens Owner Desk)");
            println!("  yori service [install|uninstall|status]  Manage macOS LaunchAgent / Linux systemd");
            println!(
                "  yori mac-bridge                  Relay macOS Messages.app to a remote Yori Hub"
            );
            println!("  yori doctor                      Check configuration, Kageha health, and channels");
            println!("  yori version                     Show version and build SHA");
        }
        other => {
            eprintln!(
                "Usage: yori [init | serve [--open] | service | mac-bridge | doctor | version]\nUnknown command: {other}"
            );
            std::process::exit(2);
        }
    }
}

async fn run_serve(open_browser: bool) -> Result<(), String> {
    let cfg = Arc::new(Config::from_env());
    std::fs::create_dir_all(&cfg.data_dir).map_err(|e| e.to_string())?;
    std::fs::create_dir_all(cfg.media_dir()).map_err(|e| e.to_string())?;

    // Resolve Kageha URL/token: use configured KAGEHA_URL, or auto-spawn local kageha-loop if discovered.
    // Never crash on startup if Kageha isn't installed yet — boot Owner Desk cleanly with guidance.
    let mut supervisor: Option<KagehaSupervisor> = None;
    let mut kageha_missing_hint = false;
    let (kageha_url, kageha_token) = if let Some(url) = cfg.kageha_url.clone() {
        (url, cfg.kageha_token.clone().unwrap_or_default())
    } else if cfg.mode == Mode::Local {
        if let Some(bin) = cfg.kageha_bin.clone() {
            eprintln!("Spawning local kageha-loop from {}...", bin.display());
            match KagehaSupervisor::spawn(
                bin,
                cfg.kageha_workspace.clone(),
                cfg.data_dir.clone(),
                cfg.kageha_resource_dir.clone(),
            )
            .await
            {
                Ok(sup) => {
                    let pair = (sup.url.clone(), sup.token.clone());
                    supervisor = Some(sup);
                    pair
                }
                Err(e) => {
                    eprintln!("Warning: could not auto-spawn kageha-loop ({e}). Continuing in setup mode.");
                    kageha_missing_hint = true;
                    (
                        "http://127.0.0.1:8787".to_string(),
                        cfg.kageha_token.clone().unwrap_or_default(),
                    )
                }
            }
        } else {
            kageha_missing_hint = true;
            (
                "http://127.0.0.1:8787".to_string(),
                cfg.kageha_token.clone().unwrap_or_default(),
            )
        }
    } else {
        (
            "http://127.0.0.1:8787".to_string(),
            cfg.kageha_token.clone().unwrap_or_default(),
        )
    };

    let db = db::open(&cfg.db_path()).map_err(|e| e.to_string())?;
    {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        db::ensure_default_tenant(
            &conn,
            &kageha_url,
            &kageha_token,
            &cfg.timezone,
            cfg.quiet_start_hour,
            cfg.quiet_end_hour,
        )
        .map_err(|e| e.to_string())?;
    }

    let queues = Arc::new(ChannelQueues::default());
    let local_bootstrap_token = auth::random_token(20);

    // Start background workers
    channels::spawn_outbox_dispatcher(db.clone(), cfg.clone());
    channels::telegram::spawn_poller(db.clone(), cfg.clone(), queues.clone());
    channels::mac_messages::spawn_local_watcher(db.clone(), cfg.clone(), queues.clone());
    proactive::spawn_proactive_loop(db.clone(), cfg.clone());

    let state = AppState {
        db,
        cfg: cfg.clone(),
        queues,
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("app http client"),
        local_bootstrap_token: local_bootstrap_token.clone(),
    };

    let app = api::build_router(state);
    let listener = tokio::net::TcpListener::bind(&cfg.bind)
        .await
        .map_err(|e| format!("Failed to bind {}: {e}", cfg.bind))?;
    let bound = listener.local_addr().map_err(|e| e.to_string())?;
    eprintln!(
        "Yori {} ({}) listening on http://{} [mode={:?}, kageha={}]",
        env!("CARGO_PKG_VERSION"),
        env!("YORI_GIT_SHA"),
        bound,
        cfg.mode,
        kageha_url
    );
    if kageha_missing_hint {
        eprintln!("Note: No local `kageha-loop` binary found and KAGEHA_URL is unset.");
        eprintln!("      Install Kageha (https://github.com/veerupandey/kageha) or connect a Kageha URL inside Owner Desk.");
    }
    if cfg.mode == Mode::Local {
        let magic = auth::sign_magic_token(&cfg.auth_secret, db::DEFAULT_TENANT, db::now_ms());
        let desk_url = format!("{}/desk/#magic={}", cfg.public_url, magic);
        eprintln!("Owner Desk: {desk_url}");
        if open_browser {
            cli::open_in_browser(&desk_url);
        }
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|e| e.to_string())?;

    if let Some(sup) = supervisor {
        sup.shutdown().await;
    }
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

async fn run_doctor() {
    let cfg = Config::from_env();
    println!(
        "Yori Doctor ({} / {})",
        env!("CARGO_PKG_VERSION"),
        env!("YORI_GIT_SHA")
    );
    println!("  Mode:          {:?}", cfg.mode);
    println!("  Bind:          {}", cfg.bind);
    println!("  Public URL:    {}", cfg.public_url);
    println!("  Data Dir:      {}", cfg.data_dir.display());
    println!("  Timezone:      {}", cfg.timezone);
    println!(
        "  Quiet Hours:   {:02}:00 - {:02}:00",
        cfg.quiet_start_hour, cfg.quiet_end_hour
    );
    if let Some(ref bin) = cfg.kageha_bin {
        println!("  Kageha Binary: {}", bin.display());
    } else {
        println!("  Kageha Binary: not found on PATH (https://github.com/veerupandey/kageha)");
    }
    let url = cfg.kageha_url.as_deref().unwrap_or("http://127.0.0.1:8787");
    let client = KagehaClient::new(url, cfg.kageha_token.as_deref().unwrap_or(""));
    match client.health_check().await {
        Ok(meta) => println!("  Kageha ({url}): OK (brand={})", meta["brand"]),
        Err(e) => println!("  Kageha ({url}): UNREACHABLE ({e})"),
    }
    println!("  Channels:");
    println!(
        "    - Mac Messages:    {}",
        if cfg.mac_messages_local {
            "built-in local watcher (YORI_MAC_MESSAGES=1)"
        } else {
            "ready via `yori mac-bridge` (or set YORI_MAC_MESSAGES=1 locally)"
        }
    );
    println!(
        "    - Linq iMessage:   {}",
        if cfg.linq.api_token.is_some() {
            "configured"
        } else {
            "unconfigured"
        }
    );
    println!(
        "    - Telegram:        {}",
        if cfg.telegram.bot_token.is_some() {
            "configured"
        } else {
            "unconfigured"
        }
    );
    println!(
        "    - Twilio SMS/WA:   {}",
        if cfg.twilio.account_sid.is_some() {
            "configured"
        } else {
            "unconfigured"
        }
    );
    println!(
        "    - WhatsApp QR:     {}",
        if cfg.whatsapp_qr.enabled {
            "enabled"
        } else {
            "disabled"
        }
    );
}

#[cfg(test)]
mod integration_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::routing::{get, post};
    use serde_json::{json, Value};

    async fn spawn_mock_kageha() -> String {
        let app = axum::Router::new()
            .route("/api/meta", get(|| async { axum::Json(json!({"brand": "Kageha"})) }))
            .route("/api/sessions", post(|| async { axum::Json(json!({"session_id": "sess_test_1"})) }))
            .route(
                "/api/chat/stream",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    let msg = body["message"].as_str().unwrap_or("");
                    assert!(body["client_request_id"].as_str().is_some_and(|s| s.starts_with("personal-")));
                    assert_eq!(body["event_stream"], "session");
                    if msg.contains("need approval") {
                        axum::Json(json!({"turn_id": "turn_approve_1", "status": "accepted", "after_sequence": 0}))
                    } else {
                        axum::Json(json!({"turn_id": "turn_1", "answer": format!("Echo from Kageha: {msg}")}))
                    }
                }),
            )
            .route(
                "/api/sessions/{id}/events",
                get(|| async {
                    axum::Json(json!({
                        "running": true,
                        "events": [],
                        "live": {
                            "pending_approval": {
                                "id": "apr_42",
                                "detail": "Send email to Alex?"
                            },
                            "browser_handoffs": []
                        }
                    }))
                }),
            )
            .route(
                "/api/approvals",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({"status": "recorded", "decision": body["decision"]}))
                }),
            )
            .route(
                "/api/decide",
                post(|| async {
                    axum::Json(json!({"status": "ok", "value": {"action": "continue", "thread_id": null}}))
                }),
            )
            .route(
                "/api/owner-profile",
                get(|| async { axum::Json(json!({"profile": {"name": "Alex"}})) }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn full_end_to_end_turn_approval_and_desk_flow() {
        let kageha_url = spawn_mock_kageha().await;
        let db = db::open_memory().unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "America/Toronto", 22, 8).unwrap();
        }
        let cfg = Arc::new(Config::from_env());
        let queues = Arc::new(ChannelQueues::default());

        // 1. Inbound message routes to Kageha and queues phone reply
        let msg = channels::InboundMessage {
            tenant_id: db::DEFAULT_TENANT.into(),
            channel_id: "telegram".into(),
            peer_id: "1001".into(),
            text: "Hello Yori".into(),
            external_msg_id: Some("tg-1".into()),
            reply_to_external_id: None,
            media: vec![],
            received_at: db::now_ms(),
        };
        let reply = router::handle_inbound(db.clone(), cfg.clone(), queues.clone(), msg)
            .await
            .unwrap();
        assert_eq!(reply, "Echo from Kageha: Hello Yori");

        // 2. Approval surfacing and deterministic "approve" control command
        let msg2 = channels::InboundMessage {
            tenant_id: db::DEFAULT_TENANT.into(),
            channel_id: "telegram".into(),
            peer_id: "1001".into(),
            text: "please need approval".into(),
            external_msg_id: Some("tg-2".into()),
            reply_to_external_id: None,
            media: vec![],
            received_at: db::now_ms(),
        };
        let approval_prompt = router::handle_inbound(db.clone(), cfg.clone(), queues.clone(), msg2)
            .await
            .unwrap();
        assert!(approval_prompt.contains("Approval needed: Send email to Alex?"));
        assert!(approval_prompt.contains("focus=approval"));

        let approve_msg = channels::InboundMessage {
            tenant_id: db::DEFAULT_TENANT.into(),
            channel_id: "telegram".into(),
            peer_id: "1001".into(),
            text: "approve".into(),
            external_msg_id: Some("tg-3".into()),
            reply_to_external_id: None,
            media: vec![],
            received_at: db::now_ms(),
        };
        let approved = router::handle_inbound(db.clone(), cfg.clone(), queues.clone(), approve_msg)
            .await
            .unwrap();
        assert!(approved.contains("Approved"));

        // 3. HTTP health & authenticated Owner Desk overview + profile proxy
        let state = AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: queues.clone(),
            http: reqwest::Client::new(),
            local_bootstrap_token: "test-local-token".into(),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = reqwest::Client::new();
        let health: Value = client
            .get(format!("http://{addr}/health"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(health["ok"], true);
        assert_eq!(health["service"], "yori");
        assert_eq!(health["kageha_reachable"], true);

        let profile: Value = client
            .get(format!("http://{addr}/api/desk/profile"))
            .bearer_auth("test-local-token")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(profile["profile"]["name"], "Alex");

        // 4. Embedded Owner Desk PWA HTML is served cleanly
        let desk_html = client
            .get(format!("http://{addr}/desk/"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(desk_html.contains("Yori — Owner Desk"));

        let _ = (Body::empty(), Request::builder(), StatusCode::OK);
    }

    #[tokio::test]
    async fn hub_multi_tenant_and_mac_bridge_roundtrip() {
        let kageha_url = spawn_mock_kageha().await;
        let db = db::open_memory().unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "UTC", 22, 8).unwrap();
        }
        let mut cfg = Config::from_env();
        cfg.mode = Mode::Hub;
        cfg.admin_token = Some("hub-admin-secret".into());
        let cfg = Arc::new(cfg);

        let state = AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: Arc::new(ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "unused-in-hub".into(),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = reqwest::Client::new();
        // 1. Admin creates an isolated tenant & gets an invite code
        let created: Value = client
            .post(format!("http://{addr}/api/hub/tenants"))
            .bearer_auth("hub-admin-secret")
            .json(&json!({ "slug": "alice", "kageha_url": kageha_url, "timezone": "America/New_York" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let invite_code = created["invite_code"].as_str().unwrap();
        let tenant_id = created["tenant_id"].as_str().unwrap();

        // 2. Redeem invite code to receive session cookie
        let redeem = client
            .post(format!("http://{addr}/api/auth/invite"))
            .json(&json!({ "code": invite_code }))
            .send()
            .await
            .unwrap();
        assert_eq!(redeem.status(), StatusCode::OK);
        let cookie = redeem
            .headers()
            .get(axum::http::header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();

        // 3. Issue Mac bridge token for Alice's tenant
        let br: Value = client
            .post(format!("http://{addr}/api/hub/bridge/token"))
            .header(axum::http::header::COOKIE, &cookie)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(br["tenant_id"], tenant_id);
        let bridge_token = br["bridge_token"].as_str().unwrap();

        // 4. Push inbound iMessage through Mac bridge -> pull outbox -> ACK
        let push = client
            .post(format!("http://{addr}/api/hub/bridge/inbound"))
            .bearer_auth(bridge_token)
            .json(&json!({ "peer_id": "+15551234567", "text": "Plan my weekend" }))
            .send()
            .await
            .unwrap();
        assert_eq!(push.status(), StatusCode::OK);

        let mut pulled_id = String::new();
        for _ in 0..30 {
            let out: Value = client
                .get(format!("http://{addr}/api/hub/bridge/outbox"))
                .bearer_auth(bridge_token)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(first) = out["items"].as_array().and_then(|a| a.first()) {
                assert_eq!(first["peer_id"], "+15551234567");
                assert!(first["body"].as_str().unwrap().contains("Plan my weekend"));
                pulled_id = first["id"].as_str().unwrap().to_string();
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            !pulled_id.is_empty(),
            "Mac bridge outbox should receive reply"
        );

        let ack = client
            .post(format!("http://{addr}/api/hub/bridge/ack"))
            .bearer_auth(bridge_token)
            .json(&json!({ "id": pulled_id, "ok": true }))
            .send()
            .await
            .unwrap();
        assert_eq!(ack.status(), StatusCode::OK);
    }
}
