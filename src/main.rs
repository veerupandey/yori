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
mod tunnel;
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
        "upgrade" => {
            if let Err(e) = cli::run_upgrade() {
                eprintln!("yori upgrade error: {e}");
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
        "models" | "llm" => {
            let rest = if args.len() > 2 { &args[2..] } else { &[] };
            if let Err(e) = cli::run_models(rest).await {
                eprintln!("yori models error: {e}");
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
            println!(
                "  yori models [list|set-default|set-key|test|unlock]  Configure & test AI models"
            );
            println!("  yori service [install|uninstall|status]  Manage macOS LaunchAgent / Linux systemd");
            println!("  yori upgrade                     Upgrade Yori to the latest release");
            println!(
                "  yori mac-bridge                  Relay macOS Messages.app to a remote Yori Hub"
            );
            println!("  yori doctor                      Check configuration, Kageha health, and channels");
            println!("  yori version                     Show version and build SHA");
        }
        other => {
            eprintln!(
                "Usage: yori [init | serve [--open] | models | service | mac-bridge | doctor | version]\nUnknown command: {other}"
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
        let tenant = db::ensure_default_tenant(
            &conn,
            &kageha_url,
            &kageha_token,
            &cfg.timezone,
            cfg.quiet_start_hour,
            cfg.quiet_end_hour,
        )
        .map_err(|e| e.to_string())?;
        // Ephemeral Cloudflare Quick Tunnel URLs expire on process exit; clear stale ones on startup.
        if tenant
            .public_url
            .as_deref()
            .is_some_and(|u| u.contains(".trycloudflare.com"))
        {
            let _ = db::set_tenant_public_url(&conn, db::DEFAULT_TENANT, None);
        }
        if std::env::var("YORI_AUTONOMY")
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
        {
            let _ = conn.execute(
                "UPDATE tenants SET autonomy=?1 WHERE id=?2",
                rusqlite::params![cfg.autonomy, db::DEFAULT_TENANT],
            );
        }
    }

    // Best-effort: if GEMINI_API_KEY/GOOGLE_API_KEY is in the environment, ensure Kageha's
    // `media:gemini` credential is also registered so image & video generation work out of the box.
    if let Some(gemini_key) = std::env::var("GEMINI_API_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("GOOGLE_API_KEY")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
    {
        let k_url = kageha_url.clone();
        let k_tok = kageha_token.clone();
        tokio::spawn(async move {
            let client = KagehaClient::new(&k_url, &k_tok);
            let already_ready = client.media_providers().await.ok().is_some_and(|v| {
                media_provider_kind_ready(&v, "image") && media_provider_kind_ready(&v, "video")
            });
            if !already_ready {
                let _ = client.connect_gemini_images(gemini_key.trim()).await;
            }
        });
    }

    let queues = Arc::new(ChannelQueues::default());
    let local_bootstrap_token = auth::random_token(20);

    // Start background workers
    channels::spawn_outbox_dispatcher(db.clone(), cfg.clone());
    channels::telegram::spawn_poller(db.clone(), cfg.clone(), queues.clone());
    channels::mac_messages::spawn_local_watcher(db.clone(), cfg.clone(), queues.clone());
    proactive::spawn_proactive_loop(db.clone(), cfg.clone());

    let (events, _) = tokio::sync::broadcast::channel(128);
    let tunnel = Arc::new(tunnel::TunnelManager::new());
    let state = AppState {
        db,
        cfg: cfg.clone(),
        queues,
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("app http client"),
        local_bootstrap_token: local_bootstrap_token.clone(),
        events,
        tunnel: tunnel.clone(),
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
        let local_host = if bound.ip().is_unspecified() {
            format!("127.0.0.1:{}", bound.port())
        } else {
            bound.to_string()
        };
        let desk_url = format!("http://{local_host}/desk/#magic={magic}");
        eprintln!("Owner Desk: {desk_url}");
        if open_browser {
            cli::open_in_browser(&desk_url);
        }
    }

    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .map_err(|e| e.to_string())?;

    tunnel.stop().await;
    if let Some(sup) = supervisor {
        sup.shutdown().await;
    }
    Ok(())
}

fn media_provider_kind_ready(mp: &serde_json::Value, kind: &str) -> bool {
    if let Some(arr) = mp["providers"][kind].as_array() {
        if arr.iter().any(|p| p["ready"] == true) {
            return true;
        }
    }
    mp[kind]["ready"].as_bool().unwrap_or(false)
        || mp["gemini_images"]["ready"].as_bool().unwrap_or(false)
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
    let (effective_public_url, live_linq_configured, live_autonomy) = if cfg.db_path().exists() {
        db::open(&cfg.db_path())
            .ok()
            .and_then(|conn| {
                let g = conn.lock().ok()?;
                let tenant = db::get_tenant(&g, db::DEFAULT_TENANT).ok().flatten();
                let pub_url = tenant
                    .as_ref()
                    .map(|t| db::effective_public_url(t, &cfg.public_url))
                    .unwrap_or_else(|| cfg.public_url.clone());
                let auto = tenant
                    .as_ref()
                    .map(|t| t.autonomy.clone())
                    .unwrap_or_else(|| cfg.autonomy.clone());
                let (linq_cfg, _) = db::resolve_linq_config(&g, db::DEFAULT_TENANT, &cfg.linq);
                Some((pub_url, linq_cfg.api_token.is_some(), auto))
            })
            .unwrap_or_else(|| {
                (
                    cfg.public_url.clone(),
                    cfg.linq.api_token.is_some(),
                    cfg.autonomy.clone(),
                )
            })
    } else {
        (
            cfg.public_url.clone(),
            cfg.linq.api_token.is_some(),
            cfg.autonomy.clone(),
        )
    };
    println!("  Mode:          {:?}", cfg.mode);
    println!("  Bind:          {}", cfg.bind);
    println!("  Public URL:    {effective_public_url}");
    println!("  Data Dir:      {}", cfg.data_dir.display());
    println!("  Autonomy:      {live_autonomy}");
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
    let (url, token) = cli::resolve_kageha_connection(&cfg);
    let client = KagehaClient::new(&url, &token);
    let env_llm_keys = cli::detected_llm_env_keys();
    println!(
        "  LLM Env Keys:  {}",
        if env_llm_keys.is_empty() {
            "none (use `yori models set-key` or Owner Desk -> Models)".to_string()
        } else {
            env_llm_keys.join(", ")
        }
    );
    match client.health_check().await {
        Ok(meta) => {
            println!("  Kageha ({url}): OK (brand={})", meta["brand"]);
            if let Ok(models) = client.list_models().await {
                let ready_arr: Vec<&serde_json::Value> = models["all"]
                    .as_array()
                    .map(|a| a.iter().filter(|m| m["ready"] == true).collect())
                    .unwrap_or_default();
                let vision_ready = ready_arr.iter().any(|m| {
                    m["capabilities"]
                        .as_array()
                        .is_some_and(|c| c.iter().any(|x| x.as_str() == Some("vision")))
                });
                println!(
                    "  AI Models:     {} ready (default={}, vision={})",
                    ready_arr.len(),
                    models["default"].as_str().unwrap_or("none"),
                    if vision_ready { "ready" } else { "unavailable" }
                );
            }
            if let Ok(mp) = client.media_providers().await {
                let img = media_provider_kind_ready(&mp, "image");
                let vid = media_provider_kind_ready(&mp, "video");
                println!(
                    "  Media Gen:     images={}, video={}",
                    if img {
                        "ready"
                    } else {
                        "needs Gemini/OpenAI API key"
                    },
                    if vid { "ready" } else { "needs Gemini API key" }
                );
            }
        }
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
        if live_linq_configured {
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
                "/api/permissions",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({
                        "ok": true,
                        "profile": body["profile"],
                        "session_id": body["session_id"]
                    }))
                }),
            )
            .route(
                "/api/media-providers",
                get(|| async {
                    axum::Json(json!({
                        "gemini_images": {"ready": true},
                        "image": {"ready": true, "provider": "gemini"},
                        "video": {"ready": true, "provider": "gemini"}
                    }))
                }),
            )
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
                                "approval_id": "apr_42",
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
                    assert!(body["approval_id"].is_string(), "Kageha requires approval_id");
                    assert!(body["approved"].is_boolean(), "Kageha requires boolean approved");
                    axum::Json(json!({"ok": true, "approved": body["approved"]}))
                }),
            )
            .route(
                "/api/sessions/{sid}/questions/{qid}",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    assert!(body["answer"].is_string() || body["skip"] == true);
                    axum::Json(json!({"ok": true}))
                }),
            )
            .route(
                "/api/decide",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    if body["purpose"] == "remind" {
                        axum::Json(json!({
                            "ok": true,
                            "value": {
                                "is_reminder": true,
                                "title": "Call Mom",
                                "due_iso": "2030-01-01T14:00:00Z"
                            }
                        }))
                    } else {
                        axum::Json(json!({"ok": true, "value": {"action": "continue", "thread_id": null}}))
                    }
                }),
            )
            .route(
                "/api/integrations/gmail",
                get(|| async { axum::Json(json!({"connected": true, "account": "alex@example.com"})) }),
            )
            .route(
                "/api/integrations/gmail/sign-in",
                get(|| async {
                    (
                        StatusCode::SEE_OTHER,
                        [(axum::http::header::LOCATION, "https://accounts.google.com/o/oauth2/auth?mock=1")],
                    )
                }),
            )
            .route(
                "/api/mcp",
                get(|| async { axum::Json(json!({"servers": [{"name": "github-mcp"}]})) }),
            )
            .route(
                "/api/models",
                get(|| async {
                    axum::Json(json!({
                        "default": "provider/frontier-1",
                        "all": [{"id": "provider/frontier-1", "display_name": "Frontier 1", "provider": "provider", "ready": true}]
                    }))
                }),
            )
            .route(
                "/api/provider-setup",
                get(|| async {
                    axum::Json(json!({
                        "ok": true,
                        "credentials": {"locked": false},
                        "default_model": "provider/frontier-1",
                        "roles": {"default": "provider/frontier-1", "planner": "provider/frontier-1", "worker": "provider/frontier-1"},
                        "models": [{"id": "provider/frontier-1", "display_name": "Frontier 1", "provider": "provider", "ready": true}],
                        "codex": {"available": false}
                    }))
                }),
            )
            .route(
                "/api/provider-setup/key",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({
                        "ok": true,
                        "provider": body["provider"],
                        "ready": true
                    }))
                }),
            )
            .route(
                "/api/provider-setup/roles",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({"ok": true, "roles": body}))
                }),
            )
            .route(
                "/api/provider-setup/test",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({"ok": true, "model_id": body["model_id"], "message": "OK"}))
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
        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: queues.clone(),
            http: reqwest::Client::new(),
            local_bootstrap_token: "test-local-token".into(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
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

        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: Arc::new(ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "unused-in-hub".into(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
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

    #[test]
    fn channel_parsers_and_twiml_escape_work_cleanly() {
        // Telegram allowlist + caption + reply
        let tg_upd = json!({
            "message": {
                "message_id": 77,
                "chat": {"id": 12345},
                "caption": "Check receipt",
                "photo": [{"file_id": "ph_small"}, {"file_id": "ph_large"}],
                "reply_to_message": {"message_id": 55}
            }
        });
        assert!(channels::telegram::parse_update(&tg_upd, "default", &["99999".into()]).is_none());
        let tg_msg =
            channels::telegram::parse_update(&tg_upd, "default", &["12345".into()]).unwrap();
        assert_eq!(tg_msg.text, "Check receipt");
        assert_eq!(tg_msg.reply_to_external_id.as_deref(), Some("55"));
        assert_eq!(tg_msg.media.len(), 1);

        // Linq multi-part + reply_to
        let linq_payload = json!({
            "data": {
                "id": "lq_99",
                "chat_id": "chat_abc",
                "reply_to": {"message_id": "lq_50"},
                "parts": [
                    {"type": "text", "value": "Book Friday 7pm"},
                    {"type": "media", "url": "https://cdn.example/menu.png", "mime_type": "image/png"}
                ]
            }
        });
        let channels::linq::LinqWebhookOutcome::Accepted(lq) =
            channels::linq::parse_webhook(&linq_payload, "default", &["chat_abc".to_string()])
        else {
            panic!("expected accepted Linq webhook");
        };
        assert_eq!(lq.peer_id, "chat_abc");
        assert_eq!(lq.text, "Book Friday 7pm");
        assert_eq!(lq.reply_to_external_id.as_deref(), Some("lq_50"));
        assert_eq!(lq.media.len(), 1);

        // Twilio WhatsApp stripping + TwiML escaping
        let mut form = std::collections::HashMap::new();
        form.insert("From".into(), "whatsapp:+15551112222".into());
        form.insert("Body".into(), "Hi & <hello>".into());
        form.insert("MessageSid".into(), "SM123".into());
        let tw = channels::twilio::parse_inbound_form(&form, "default", true).unwrap();
        assert_eq!(tw.channel_id, "twilio_whatsapp");
        assert_eq!(tw.peer_id, "+15551112222");
        let xml = channels::twilio::voice_twiml("Hi & <Alex>", None);
        assert!(xml.contains("Hi &amp; &lt;Alex&gt;"));

        // WhatsApp QR sidecar parser
        let wa = channels::whatsapp_qr::parse_webhook(
            &json!({"id": "wa_1", "from": "15550001111@s.whatsapp.net", "text": "status", "reply_to_id": "wa_0"}),
            "default",
        )
        .unwrap();
        assert_eq!(wa.channel_id, "whatsapp_qr");
        assert_eq!(wa.reply_to_external_id.as_deref(), Some("wa_0"));

        // Kageha proxy allowlist
        assert!(api::desk::allowed_kageha_proxy_path(
            "integrations/gmail/sign-in"
        ));
        assert!(api::desk::allowed_kageha_proxy_path("mcp"));
        assert!(api::desk::allowed_kageha_proxy_path("models"));
        assert!(!api::desk::allowed_kageha_proxy_path("sessions"));
        assert!(!api::desk::allowed_kageha_proxy_path("../etc/passwd"));
        assert!(!api::desk::allowed_kageha_proxy_path("mcp/%2e%2e/sessions"));
        assert!(!api::desk::allowed_kageha_proxy_path("mcp/./sessions"));
        assert!(!api::desk::allowed_kageha_proxy_path("mcp?foo=bar"));
        assert!(!api::desk::allowed_kageha_proxy_path("chat/stream"));
        assert!(api::desk::allowed_kageha_proxy_path("extensions/skills"));
        assert!(api::desk::allowed_kageha_proxy_path("permissions"));
    }

    #[tokio::test]
    async fn webhook_signatures_enforced_across_all_channels() {
        let kageha_url = spawn_mock_kageha().await;
        let db = db::open_memory().unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "UTC", 22, 8).unwrap();
        }
        let mut cfg = Config::from_env();
        cfg.telegram.webhook_secret = Some("tg-top-secret".into());
        cfg.linq.webhook_secret = Some("linq-top-secret".into());
        cfg.twilio.auth_token = Some("twilio-auth-secret".into());
        cfg.whatsapp_qr.shared_secret = Some("wa-sidecar-secret".into());
        let cfg = Arc::new(cfg);

        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db,
            cfg,
            queues: Arc::new(ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "tok".into(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = reqwest::Client::new();
        // Missing/bad secrets -> 401
        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/telegram"))
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/telegram"))
                .header("x-telegram-bot-api-secret-token", "tg-top-secret")
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/linq"))
                .body("{}")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/twilio/sms"))
                .body("From=%2B1555&Body=hi")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/whatsapp-qr"))
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/whatsapp-qr"))
                .header("x-yori-sidecar-secret", "wa-sidecar-secret")
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn files_upload_download_delete_and_cross_tenant_isolation() {
        let kageha_url = spawn_mock_kageha().await;
        let dir = tempfile::tempdir().unwrap();
        let db = db::open_memory().unwrap();
        let other_cookie = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "UTC", 22, 8).unwrap();
            conn.execute(
                "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
                 VALUES ('ten_other', 'other', ?1, '', 'UTC', 22, 8, ?2)",
                rusqlite::params![kageha_url, db::now_ms()],
            )
            .unwrap();
            auth::create_session(&conn, "ten_other", "owner").unwrap()
        };
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        let cfg = Arc::new(cfg);

        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db,
            cfg,
            queues: Arc::new(ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "owner-local-tok".into(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = reqwest::Client::new();
        let part = reqwest::multipart::Part::bytes(b"invoice total: $42.00".to_vec())
            .file_name("receipt.txt")
            .mime_str("text/plain")
            .unwrap();
        let form = reqwest::multipart::Form::new().part("file", part);
        let up: Value = client
            .post(format!("http://{addr}/api/desk/files"))
            .bearer_auth("owner-local-tok")
            .multipart(form)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let token = up["files"][0]["token"].as_str().unwrap();

        // Owner downloads exact bytes
        let dl = client
            .get(format!("http://{addr}/api/desk/files/{token}"))
            .bearer_auth("owner-local-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(dl.status(), StatusCode::OK);
        assert_eq!(
            dl.headers().get("x-content-type-options").unwrap(),
            "nosniff"
        );
        assert_eq!(dl.text().await.unwrap(), "invoice total: $42.00");

        // Second tenant MUST get 404
        let cross = client
            .get(format!("http://{addr}/api/desk/files/{token}"))
            .bearer_auth(&other_cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(cross.status(), StatusCode::NOT_FOUND);

        // Owner deletes file cleanly
        let del = client
            .delete(format!("http://{addr}/api/desk/files/{token}"))
            .bearer_auth("owner-local-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(del.status(), StatusCode::OK);
        let after = client
            .get(format!("http://{addr}/api/desk/files/{token}"))
            .bearer_auth("owner-local-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(after.status(), StatusCode::NOT_FOUND);

        // Upload >2 MiB .tar.gz archive (proves Axum DefaultBodyLimit was raised above 2 MiB
        // and archive MIME type is normalized from application/octet-stream -> application/gzip).
        let big_payload = vec![0x1fu8; 3 * 1024 * 1024];
        let big_part = reqwest::multipart::Part::bytes(big_payload)
            .file_name("bundle.tar.gz")
            .mime_str("application/octet-stream")
            .unwrap();
        let big_form = reqwest::multipart::Form::new().part("file", big_part);
        let big_res = client
            .post(format!("http://{addr}/api/desk/files"))
            .bearer_auth("owner-local-tok")
            .multipart(big_form)
            .send()
            .await
            .unwrap();
        assert_eq!(big_res.status(), StatusCode::OK);
        let big_json: Value = big_res.json().await.unwrap();
        assert_eq!(big_json["files"][0]["mime_type"], "application/gzip");
        assert_eq!(big_json["files"][0]["size_bytes"], 3 * 1024 * 1024);
    }

    #[tokio::test]
    async fn integrations_proxy_sse_stream_kageha_update_and_nl_reminders() {
        let kageha_url = spawn_mock_kageha().await;
        let db = db::open_memory().unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "America/Toronto", 22, 8).unwrap();
        }
        let cfg = Arc::new(Config::from_env());
        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: Arc::new(ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "desk-tok".into(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let no_redir = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        // 1. Aggregated integrations + models summary
        let intg: Value = no_redir
            .get(format!("http://{addr}/api/desk/integrations"))
            .bearer_auth("desk-tok")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(intg["providers"]["gmail"]["connected"], true);
        assert_eq!(intg["models"]["default"], "provider/frontier-1");
        assert_eq!(intg["mcp"]["servers"][0]["name"], "github-mcp");

        // 2. Allowlisted OAuth 303 redirect preserved; non-allowlisted path blocked with 403
        let oauth = no_redir
            .get(format!(
                "http://{addr}/api/desk/kageha/integrations/gmail/sign-in"
            ))
            .bearer_auth("desk-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(oauth.status(), StatusCode::SEE_OTHER);
        assert!(oauth
            .headers()
            .get(reqwest::header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("accounts.google.com"));

        let blocked = no_redir
            .get(format!("http://{addr}/api/desk/kageha/sessions"))
            .bearer_auth("desk-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(blocked.status(), StatusCode::FORBIDDEN);

        // 2b. LLM provider-setup proxy round-trips (GET setup, POST key, POST roles, POST test)
        let setup_resp: Value = no_redir
            .get(format!("http://{addr}/api/desk/kageha/provider-setup"))
            .bearer_auth("desk-tok")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(setup_resp["default_model"], "provider/frontier-1");

        let key_resp: Value = no_redir
            .post(format!("http://{addr}/api/desk/kageha/provider-setup/key"))
            .bearer_auth("desk-tok")
            .json(&json!({"provider": "openai", "api_key": "sk-test", "verify": true}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(key_resp["ok"], true);
        assert_eq!(key_resp["provider"], "openai");

        let roles_resp: Value = no_redir
            .post(format!(
                "http://{addr}/api/desk/kageha/provider-setup/roles"
            ))
            .bearer_auth("desk-tok")
            .json(&json!({"default": "provider/frontier-1"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(roles_resp["ok"], true);

        let test_resp: Value = no_redir
            .post(format!("http://{addr}/api/desk/kageha/provider-setup/test"))
            .bearer_auth("desk-tok")
            .json(&json!({"model_id": "provider/frontier-1"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(test_resp["message"], "OK");

        // 3. Natural-language reminders (relative + /api/decide absolute) + list + cancel
        let r1: Value = no_redir
            .post(format!("http://{addr}/api/desk/send"))
            .bearer_auth("desk-tok")
            .json(&json!({"text": "remind me in 15 minutes to stretch"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(r1["reply"]
            .as_str()
            .unwrap()
            .contains("Reminder set: \"stretch\""));

        let r2: Value = no_redir
            .post(format!("http://{addr}/api/desk/send"))
            .bearer_auth("desk-tok")
            .json(&json!({"text": "remind me tomorrow at 9am to call Mom"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(r2["reply"]
            .as_str()
            .unwrap()
            .contains("Reminder set: \"Call Mom\""));

        let list_r: Value = no_redir
            .post(format!("http://{addr}/api/desk/send"))
            .bearer_auth("desk-tok")
            .json(&json!({"text": "reminders"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let list_txt = list_r["reply"].as_str().unwrap();
        assert!(list_txt.contains("stretch") && list_txt.contains("Call Mom"));

        // 4. PUT /api/desk/kageha validation + live check
        let bad_k = no_redir
            .put(format!("http://{addr}/api/desk/kageha"))
            .bearer_auth("desk-tok")
            .json(&json!({"kageha_url": "ftp://bad.example"}))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_k.status(), StatusCode::BAD_REQUEST);

        let good_k: Value = no_redir
            .put(format!("http://{addr}/api/desk/kageha"))
            .bearer_auth("desk-tok")
            .json(&json!({"kageha_url": kageha_url}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(good_k["kageha_reachable"], true);

        // 5. SSE stream emits `ready` and live `update`
        let mut sse = no_redir
            .get(format!("http://{addr}/api/desk/stream"))
            .bearer_auth("desk-tok")
            .send()
            .await
            .unwrap();
        assert_eq!(sse.status(), StatusCode::OK);
        let first_chunk = sse.chunk().await.unwrap().unwrap();
        let first_str = String::from_utf8_lossy(&first_chunk);
        assert!(first_str.contains("event: ready"));
    }

    #[tokio::test]
    async fn linq_live_config_pending_sender_and_public_integration_proxy() {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        // Mock Kageha echoing callback query and webhook HMAC headers
        let mock_kageha = axum::Router::new()
            .route(
                "/api/integrations/gmail/callback",
                get(|axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>| async move {
                    axum::Json(json!({"callback": "gmail", "code": q.get("code"), "state": q.get("state")}))
                }),
            )
            .route(
                "/api/integrations/shopify/webhook",
                post(|headers: axum::http::HeaderMap, body: axum::body::Bytes| async move {
                    let hmac_hdr = headers
                        .get("x-shopify-hmac-sha256")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    let topic = headers
                        .get("x-shopify-topic")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    axum::Json(json!({"hmac": hmac_hdr, "topic": topic, "len": body.len()}))
                }),
            )
            .route(
                "/api/integrations/instagram/webhook",
                post(|headers: axum::http::HeaderMap| async move {
                    let sig = headers
                        .get("x-hub-signature-256")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    axum::Json(json!({"sig": sig}))
                }),
            );
        let k_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let k_addr = k_listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(k_listener, mock_kageha).await.unwrap() });
        let kageha_url = format!("http://{k_addr}");

        let db = db::open_memory().unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "UTC", 22, 8).unwrap();
        }
        let cfg = Arc::new(Config::from_env());
        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db: db.clone(),
            cfg,
            queues: Arc::new(ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "desk-tok".into(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = reqwest::Client::new();

        // 1. Proxy allowlist checks
        assert!(api::desk::allowed_kageha_proxy_path("email-commands"));
        assert!(api::desk::allowed_public_integration_path(
            &axum::http::Method::GET,
            "gmail/callback"
        ));
        assert!(api::desk::allowed_public_integration_path(
            &axum::http::Method::POST,
            "shopify/webhook"
        ));
        assert!(!api::desk::allowed_public_integration_path(
            &axum::http::Method::PUT,
            "gmail/setup"
        ));
        assert!(!api::desk::allowed_public_integration_path(
            &axum::http::Method::POST,
            "gmail/connect"
        ));

        // 2. Public OAuth callback & signed webhook passthrough (no Desk auth needed)
        let cb: Value = client
            .get(format!(
                "http://{addr}/api/integrations/gmail/callback?state=st1&code=cd2"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(cb["callback"], "gmail");
        assert_eq!(cb["code"], "cd2");
        assert_eq!(cb["state"], "st1");

        let shop_wh: Value = client
            .post(format!("http://{addr}/api/integrations/shopify/webhook"))
            .header("x-shopify-hmac-sha256", "sig-shop-123")
            .header("x-shopify-topic", "orders/create")
            .body(r#"{"id":1}"#)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(shop_wh["hmac"], "sig-shop-123");
        assert_eq!(shop_wh["topic"], "orders/create");

        let ig_wh: Value = client
            .post(format!("http://{addr}/api/integrations/instagram/webhook"))
            .header("x-hub-signature-256", "sha256=abc")
            .body("{}")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ig_wh["sig"], "sha256=abc");

        // Non-public root paths MUST be rejected with 403
        assert_eq!(
            client
                .put(format!("http://{addr}/api/integrations/gmail/setup"))
                .json(&json!({"client_id": "x"}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );

        // 3. Live Linq config via Owner Desk (zero restart, never echoes secrets)
        let save_res: Value = client
            .put(format!("http://{addr}/api/desk/channels/linq"))
            .bearer_auth("desk-tok")
            .json(&json!({
                "api_token": "linq-secret-tok",
                "webhook_secret": "linq-wh-sec",
                "from_number": "+15550001111",
                "allowed_senders": ""
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(save_res["configured"], true);
        assert_eq!(save_res["has_api_token"], true);
        assert_eq!(save_res["has_webhook_secret"], true);
        assert!(!save_res.to_string().contains("linq-secret-tok"));
        assert!(!save_res.to_string().contains("linq-wh-sec"));

        // 4. Outbound echo is ignored; unknown inbound sender is recorded as pending (not accepted)
        assert!(matches!(
            channels::linq::parse_webhook(
                &json!({"event_type": "message.sent", "data": {"from": "+15559998888", "text": "echo"}}),
                "default",
                &["+15559998888".into()]
            ),
            channels::linq::LinqWebhookOutcome::Ignored
        ));
        assert!(matches!(
            channels::linq::parse_webhook(
                &json!({"event_type": "message.received", "data": {"from": "+15559998888", "direction": "outbound", "text": "echo"}}),
                "default",
                &["+15559998888".into()]
            ),
            channels::linq::LinqWebhookOutcome::Ignored
        ));

        let body = serde_json::to_vec(&json!({
            "event_type": "message.received",
            "data": {
                "id": "m_1",
                "chat_id": "chat_owner",
                "from": "+15559998888",
                "text": "Hello Yori"
            }
        }))
        .unwrap();
        let ts = "1700000000";
        let mut mac = Hmac::<Sha256>::new_from_slice(b"linq-wh-sec").unwrap();
        mac.update(ts.as_bytes());
        mac.update(b".");
        mac.update(&body);
        let sig = hex::encode(mac.finalize().into_bytes());

        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/linq"))
                .header("x-webhook-timestamp", ts)
                .header("x-webhook-signature", sig)
                .body(body)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        let ch: Value = client
            .get(format!("http://{addr}/api/desk/channels"))
            .bearer_auth("desk-tok")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let pending = ch["channels"]["linq"]["pending_senders"]
            .as_array()
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0]["sender"], "+15559998888");
        assert!(!ch.to_string().contains("linq-secret-tok"));

        // Approve pending sender in 1 click
        let approved: Value = client
            .post(format!("http://{addr}/api/desk/channels/linq/pending"))
            .bearer_auth("desk-tok")
            .json(&json!({"sender": "+15559998888", "action": "approve"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(approved["allowed_senders"], json!(["+15559998888"]));

        // 5. Security & Hub routing regressions:
        // - Forged Host: localhost behind a tunnel/proxy header MUST NOT allow tokenless local login
        assert_eq!(
            client
                .post(format!("http://{addr}/api/auth/local"))
                .header("x-forwarded-for", "203.0.113.10")
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            client
                .post(format!("http://{addr}/api/auth/local"))
                .header("cf-connecting-ip", "203.0.113.10")
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        // - HEAD callback probe passes cleanly
        assert!(api::desk::allowed_public_integration_path(
            &axum::http::Method::HEAD,
            "gmail/callback"
        ));
        assert_eq!(
            client
                .head(format!("http://{addr}/api/integrations/gmail/callback"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        // - Multi-tenant /t/{tenant}/api/integrations/{provider}/callback routes to that tenant's Kageha
        assert_eq!(
            api::desk::tenant_integration_base(Mode::Hub, "https://hub.example.com", "tenant_a"),
            "https://hub.example.com/t/tenant_a/api/integrations"
        );
        {
            let mock_tenant_a = axum::Router::new().route(
                "/api/integrations/gmail/callback",
                get(|| async { axum::Json(json!({"routed_tenant": "tenant_a"})) }),
            );
            let tl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ta = tl.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(tl, mock_tenant_a).await.unwrap() });
            let conn = db.lock().unwrap();
            conn.execute(
                "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
                 VALUES ('tenant_a', 'alice', ?1, '', 'UTC', 22, 8, 1)",
                [format!("http://{ta}")],
            )
            .unwrap();
        }
        let tenant_cb: Value = client
            .get(format!(
                "http://{addr}/t/tenant_a/api/integrations/gmail/callback"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(tenant_cb["routed_tenant"], "tenant_a");

        // - Linq webhook without a configured signing secret MUST be rejected (401)
        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/linq?tenant=tenant_a"))
                .json(
                    &json!({"event_type": "message.received", "data": {"from": "+1", "text": "hi"}})
                )
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        // 6. Kageha bundle share/kageha discovery via symlink
        let tmp = tempfile::tempdir().unwrap();
        let bundle = tmp.path().join("kageha");
        std::fs::create_dir_all(bundle.join("bin")).unwrap();
        std::fs::create_dir_all(bundle.join("share/kageha/skills")).unwrap();
        let real_bin = bundle.join("bin/kageha-loop");
        std::fs::write(&real_bin, b"#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            let link = tmp.path().join("kageha-loop");
            std::os::unix::fs::symlink(&real_bin, &link).unwrap();
            let found = config::discover_kageha_resources(&link).unwrap();
            assert_eq!(
                std::fs::canonicalize(found).unwrap(),
                std::fs::canonicalize(bundle.join("share/kageha")).unwrap()
            );
        }
    }

    #[tokio::test]
    async fn autonomy_artifact_delivery_and_signed_media_roundtrip() {
        let perm_log = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let chat_log = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let perm_log_c = perm_log.clone();
        let chat_log_c = chat_log.clone();
        // Minimal 1x1 PNG bytes
        let png_bytes: Vec<u8> = vec![
            0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48,
            0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00,
            0x00, 0x1f, 0x15, 0xc4, 0x89,
        ];
        let png_bytes_c = png_bytes.clone();

        let mock_kageha = axum::Router::new()
            .route("/api/meta", get(|| async { axum::Json(json!({"brand": "Kageha"})) }))
            .route(
                "/api/sessions",
                post(|| async { axum::Json(json!({"session_id": "sess_slides_1"})) }),
            )
            .route(
                "/api/permissions",
                post(move |axum::Json(body): axum::Json<Value>| {
                    let log = perm_log_c.clone();
                    async move {
                        log.lock().unwrap().push(body.clone());
                        axum::Json(json!({"ok": true, "profile": body["profile"]}))
                    }
                }),
            )
            .route(
                "/api/chat/stream",
                post(move |axum::Json(body): axum::Json<Value>| {
                    let log = chat_log_c.clone();
                    async move {
                        log.lock().unwrap().push(body);
                        axum::Json(json!({"turn_id": "turn_slides", "status": "accepted", "after_sequence": 0}))
                    }
                }),
            )
            .route(
                "/api/sessions/{sid}/events",
                get(|| async {
                    axum::Json(json!({
                        "running": false,
                        "status": "completed",
                        "has_more": false,
                        "events": [{
                            "sequence": 1,
                            "kind": "done",
                            "payload": {
                                "message": "Rendered your **1080 × 1350** deck! See [Slide 1](artifacts/0123456789abcdef0123456789abcdef-slide-01.png).",
                                "turn_artifacts": [
                                    "artifacts/0123456789abcdef0123456789abcdef-slide-01.png"
                                ]
                            }
                        }],
                        "live": {}
                    }))
                }),
            )
            .route(
                "/api/sessions/{sid}/files/{*path}",
                get(move || {
                    let bytes = png_bytes_c.clone();
                    async move {
                        (
                            StatusCode::OK,
                            [(axum::http::header::CONTENT_TYPE, "image/png")],
                            bytes,
                        )
                    }
                }),
            );
        let kl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ka = kl.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(kl, mock_kageha).await.unwrap() });
        let kageha_url = format!("http://{ka}");

        let tmp = tempfile::tempdir().unwrap();
        let db = db::open(&tmp.path().join("yori.sqlite")).unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "kageha-tok", "UTC", 22, 8).unwrap();
        }
        let mut cfg = Config::from_env();
        cfg.data_dir = tmp.path().to_path_buf();
        cfg.auth_secret = "test-media-secret".into();
        let cfg = Arc::new(cfg);
        let queues = Arc::new(ChannelQueues::default());

        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: queues.clone(),
            http: reqwest::Client::new(),
            local_bootstrap_token: "desk-tok".into(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        // Point tenant public_url at our test server so signed media URLs resolve directly.
        {
            let conn = db.lock().unwrap();
            db::set_tenant_public_url(&conn, db::DEFAULT_TENANT, Some(&format!("http://{addr}")))
                .unwrap();
        }

        let msg = channels::InboundMessage {
            tenant_id: db::DEFAULT_TENANT.into(),
            channel_id: "desk".into(),
            peer_id: "owner".into(),
            text: "Make me a slide".into(),
            external_msg_id: None,
            reply_to_external_id: None,
            media: vec![],
            received_at: db::now_ms(),
        };
        let reply = router::handle_inbound(db.clone(), cfg.clone(), queues.clone(), msg)
            .await
            .unwrap();
        assert!(
            !reply.contains("**"),
            "Markdown bold must be stripped: {reply}"
        );
        assert!(reply.contains("1080 × 1350"));
        assert!(
            !reply.contains("artifacts/0123"),
            "Internal path must be stripped: {reply}"
        );

        // 1. Verify full autonomy was explicitly applied via POST /api/permissions
        let perms = perm_log.lock().unwrap().clone();
        assert!(
            perms.iter().any(|p| p["session_id"] == "sess_slides_1"
                && p["profile"] == "full"
                && p["confirm_full"] == true),
            "Expected full autonomy permission call, got: {perms:?}"
        );
        // 2. Verify human communication & scene_video context were passed to Kageha
        let chats = chat_log.lock().unwrap().clone();
        assert_eq!(chats.len(), 1);
        assert_eq!(chats[0]["personal_context"]["scene_video"], "generate");
        assert!(chats[0]["personal_context"]["communication_style"]
            .as_str()
            .is_some_and(|s| s.contains("warm")));

        // 3. Verify staged artifact appears in Owner Desk overview.messages & Files Shelf
        let client = reqwest::Client::new();
        let ov: Value = client
            .get(format!("http://{addr}/api/desk/overview"))
            .bearer_auth("desk-tok")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ov["tenant"]["autonomy"], "full");
        let out_msg = ov["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["direction"] == "out")
            .expect("outbound message recorded");
        let media = out_msg["media"].as_array().unwrap();
        assert_eq!(media.len(), 1);
        assert_eq!(media[0]["name"], "slide-01.png");
        let signed_url = media[0]["url"].as_str().unwrap();

        // 4. Signed URL returns PNG bytes with 200 OK; tampered signature returns 403
        let media_resp = client.get(signed_url).send().await.unwrap();
        assert_eq!(media_resp.status(), StatusCode::OK);
        assert_eq!(
            media_resp
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .unwrap(),
            "image/png"
        );
        assert_eq!(
            media_resp.bytes().await.unwrap().as_ref(),
            png_bytes.as_slice()
        );

        let tampered = signed_url.replacen("/slide-01.png", "bad/slide-01.png", 1);
        let bad_resp = client.get(tampered).send().await.unwrap();
        assert_eq!(bad_resp.status(), StatusCode::FORBIDDEN);

        // 5. Autonomy setting can be updated via PUT /api/desk/settings and rejects bad values
        let upd: Value = client
            .put(format!("http://{addr}/api/desk/settings"))
            .bearer_auth("desk-tok")
            .json(&json!({"autonomy": "auto_review"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(upd["autonomy"], "auto_review");
        assert_eq!(
            client
                .put(format!("http://{addr}/api/desk/settings"))
                .bearer_auth("desk-tok")
                .json(&json!({"autonomy": "bogus"}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
}
