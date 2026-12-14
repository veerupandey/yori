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
            let advanced = args.iter().any(|a| a == "--advanced" || a == "-a");
            if let Err(e) = cli::run_init(advanced) {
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
        "usage" | "cost" => {
            if let Err(e) = cli::run_usage(args.get(2..).unwrap_or(&[])).await {
                eprintln!("yori usage error: {e}");
                std::process::exit(1);
            }
        }
        "doctor" => run_doctor().await,
        "backup" => {
            let cfg = Config::from_env();
            let dest = args
                .get(2)
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| {
                    cfg.data_dir
                        .join("backups")
                        .join(format!("yori-backup-{}.sqlite", db::now_ms()))
                });
            match db::backup_database(&cfg.db_path(), &dest) {
                Ok(()) => println!("Backed up Yori state to {}", dest.display()),
                Err(e) => {
                    eprintln!("yori backup error: {e}");
                    std::process::exit(1);
                }
            }
        }
        "restore" => {
            let cfg = Config::from_env();
            let Some(src) = args.get(2).map(std::path::PathBuf::from) else {
                eprintln!("Usage: yori restore <backup.sqlite>");
                std::process::exit(2);
            };
            match db::restore_and_reconcile(&src, &cfg.db_path()) {
                Ok(summary) => println!(
                    "Restored {} and reconciled {} in-flight outbox row(s), {} active lease(s).",
                    src.display(),
                    summary.reconciled_outbox,
                    summary.released_leases
                ),
                Err(e) => {
                    eprintln!("yori restore error: {e}");
                    std::process::exit(1);
                }
            }
        }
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
            println!("  yori init [--advanced]           Quick setup wizard (~/.yori/.env)");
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

    let db = db::open(&cfg.db_path()).map_err(|e| e.to_string())?;

    // Resolve Kageha URL/token: use configured KAGEHA_URL, or reattach to a surviving local
    // kageha-loop after an abrupt crash (SIGKILL/OOM), or auto-spawn a fresh local kageha-loop.
    // Never crash on startup if Kageha isn't installed yet — boot Owner Desk cleanly with guidance.
    let mut supervisor: Option<KagehaSupervisor> = None;
    let mut kageha_missing_hint = false;
    let mut kageha_spawn_failed = false;
    let saved_local_kageha: Option<(String, String)> = if cfg.kageha_url.is_none() && cfg.mode == Mode::Local {
        db.lock()
            .ok()
            .and_then(|conn| db::get_tenant(&conn, db::DEFAULT_TENANT).ok().flatten())
            .filter(|t| {
                !t.kageha_token.trim().is_empty()
                    && (t.kageha_url.starts_with("http://127.0.0.1:")
                        || t.kageha_url.starts_with("http://localhost:"))
            })
            .map(|t| (t.kageha_url, t.kageha_token))
    } else {
        None
    };
    let reattached_kageha = match saved_local_kageha {
        Some((url, tok)) if KagehaClient::new(&url, &tok).health_check().await.is_ok() => {
            eprintln!("Reattached to surviving local kageha-loop at {url}");
            Some((url, tok))
        }
        _ => None,
    };
    let (kageha_url, kageha_token) = if let Some(url) = cfg.kageha_url.clone() {
        (url, cfg.kageha_token.clone().unwrap_or_default())
    } else if let Some(pair) = reattached_kageha {
        pair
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
                    kageha_spawn_failed = true;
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
    let (local_bootstrap_token, bootstrap_token_path) = config::load_or_create_bootstrap_token(&cfg.data_dir);

    // Sync active tenants' autonomy to Kageha's global /api/permissions on boot.
    let db_sync = db.clone();
    tokio::spawn(async move {
        let tenants = db_sync.lock().ok().and_then(|c| db::list_tenants(&c).ok()).unwrap_or_default();
        for t in tenants.into_iter().filter(|t| t.status == "active" && !t.kageha_url.is_empty()) {
            let _ = KagehaClient::new(&t.kageha_url, &t.kageha_token).set_global_permissions(&t.autonomy).await;
        }
    });

    // Start background workers
    channels::spawn_outbox_dispatcher(db.clone(), cfg.clone());
    turn_runner::spawn_recovery_loop(db.clone(), cfg.clone(), queues.clone());
    channels::telegram::spawn_poller(db.clone(), cfg.clone(), queues.clone());
    channels::email::spawn_poller(db.clone(), cfg.clone(), queues.clone());
    channels::mac_messages::spawn_local_watcher(db.clone(), cfg.clone(), queues.clone());
    proactive::spawn_proactive_loop(db.clone(), cfg.clone());

    let (events, _) = tokio::sync::broadcast::channel(128);
    let tunnel = Arc::new(tunnel::TunnelManager::new());
    let workers = Arc::new(kageha::WorkerPool::new());
    let whatsapp = Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new());
    if let Ok(conn) = db.lock() {
        let (wa_cfg, allow_self) = db::resolve_whatsapp_qr_config(&conn, db::DEFAULT_TENANT, &cfg.whatsapp_qr);
        if wa_cfg.enabled {
            let wa_mgr = whatsapp.clone();
            let data_dir = cfg.data_dir.clone();
            let bind = cfg.bind.clone();
            let port = wa_cfg
                .sidecar_url
                .rsplit_once(':')
                .and_then(|(_, p)| p.split('/').next())
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or(4143);
            let sec = wa_cfg.shared_secret.clone();
            tokio::spawn(async move {
                let _ = wa_mgr.start(&data_dir, &bind, port, sec.as_deref(), allow_self).await;
            });
        }
    }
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
        workers: workers.clone(),
        whatsapp: whatsapp.clone(),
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
        eprintln!("      Install Kageha (https://github.com/veerupandey/kageha) or connect a Kageha URL in Personal Desk -> Settings -> Runtime.");
    } else if kageha_spawn_failed {
        eprintln!("Note: Local `kageha-loop` failed to start. Check the warning above or configure KAGEHA_URL in Personal Desk -> Settings -> Runtime.");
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
        if let Some(ref tok_path) = bootstrap_token_path {
            eprintln!("Remote/tunnel sign-in bootstrap token file: {}", tok_path.display());
        } else {
            eprintln!("Remote/tunnel sign-in enabled via YORI_BOOTSTRAP_TOKEN.");
        }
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
    workers.shutdown_all().await;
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
            "none (use `yori models set-key` or Personal Desk -> Settings -> AI Models)".to_string()
        } else {
            env_llm_keys.join(", ")
        }
    );
    match client.health_check().await {
        Ok(meta) => {
            println!("  Kageha ({url}): OK (brand={})", meta["brand"]);
            if let Ok(caps) = client.capabilities().await {
                let compat = caps.evaluate_compatibility();
                println!(
                    "  Compatibility: {} (schedule_time_unit={})",
                    if compat.recovery_compatible {
                        "safe-recovery ready"
                    } else {
                        "upgrade recommended"
                    },
                    caps.schedule_time_unit.as_deref().unwrap_or("legacy")
                );
                for hint in &compat.upgrade_guidance {
                    println!("    - {hint}");
                }
            }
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
        Err(e) => {
            if cfg.kageha_url.is_none() && cfg.kageha_bin.is_some() {
                println!(
                    "  Kageha:        stopped (auto-started by `yori serve --open` or `yori service install`)"
                );
            } else {
                println!("  Kageha ({url}): UNREACHABLE ({e})");
            }
        }
    }
    println!("  Channels:");
    println!(
        "    - Mac Messages:    {}",
        if cfg.mac_messages_local {
            "built-in local watcher (YORI_MAC_MESSAGES=1)"
        } else if cfg!(target_os = "macos") {
            "ready via `yori mac-bridge` (or set YORI_MAC_MESSAGES=1 locally)"
        } else {
            "remote relay via `yori mac-bridge` on a Mac"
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
            );
        let mock_profile = Arc::new(std::sync::Mutex::new(json!({"name": "Alex"})));
        let mp_get = mock_profile.clone();
        let mp_put = mock_profile.clone();
        let mock_schedules = Arc::new(std::sync::Mutex::new((0usize, Vec::<Value>::new())));
        let ms_get = mock_schedules.clone();
        let ms_post = mock_schedules.clone();
        let app = app
            .route(
                "/api/schedules",
                get(move || {
                    let ms = ms_get.clone();
                    async move {
                        let jobs = ms.lock().unwrap().1.clone();
                        axum::Json(json!({"jobs": jobs}))
                    }
                })
                .post(move |axum::Json(body): axum::Json<Value>| {
                    let ms = ms_post.clone();
                    async move {
                        let mut guard = ms.lock().unwrap();
                        if body["op"] == "delete" {
                            let target = body["id"].as_str().unwrap_or("");
                            guard.1.retain(|j| j["id"].as_str() != Some(target));
                            return axum::Json(json!({"ok": true}));
                        }
                        guard.0 += 1;
                        let id = format!("sched_{}", guard.0);
                        let job = if body.get("job").is_some() { &body["job"] } else { &body };
                        let created = json!({
                            "id": id,
                            "name": job["name"].as_str().unwrap_or("reminder"),
                            "kind": job["kind"].as_str().unwrap_or("reminder"),
                            "active": job["active"].as_bool().unwrap_or(true),
                            "next_run": job["next_run"],
                        });
                        guard.1.push(created.clone());
                        axum::Json(json!({"ok": true, "id": id, "job": created}))
                    }
                }),
            )
            .route(
                "/api/owner-profile",
                get(move || {
                    let mp = mp_get.clone();
                    async move {
                        let p = mp.lock().unwrap().clone();
                        axum::Json(json!({"profile": p}))
                    }
                })
                .put(move |axum::Json(body): axum::Json<Value>| {
                    let mp = mp_put.clone();
                    async move {
                        *mp.lock().unwrap() = body.clone();
                        axum::Json(json!({"ok": true, "profile": body}))
                    }
                }),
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
        let cfg = Arc::new(Config::from_env());
        {
            let mut conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "America/Toronto", 22, 8).unwrap();
            let (code, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, db::DEFAULT_TENANT, "telegram", "", "1001", "private", "owner", 600_000,
            ).unwrap();
            auth::verify_channel_link_from_channel(
                &mut conn, &cfg.auth_secret, "telegram", "", "1001", "private", &code, "tg:1001",
            ).unwrap();
        }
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
            provider_account: String::new(),
            sender_id: Some("1001".into()),
            conversation_kind: "private".into(),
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
            provider_account: String::new(),
            sender_id: Some("1001".into()),
            conversation_kind: "private".into(),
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
            provider_account: String::new(),
            sender_id: Some("1001".into()),
            conversation_kind: "private".into(),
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
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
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
        assert!(desk_html.contains("Yori — Personal Desk"));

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
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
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

        // 4. Verify the iMessage peer for this tenant, then push inbound iMessage through Mac bridge -> pull outbox -> ACK
        {
            let mut conn = db.lock().unwrap();
            let (code, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, tenant_id, "mac_imessage", "bridge", "+15551234567", "private", "owner", 600_000,
            ).unwrap();
            auth::verify_channel_link_from_channel(
                &mut conn, &cfg.auth_secret, "mac_imessage", "bridge", "+15551234567", "private", &code, "imsg:owner",
            ).unwrap();
        }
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
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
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
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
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
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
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

        // 3. Natural & conditional reminder requests flow intact to Kageha (Yohaku-style autonomy),
        //    and Kageha /api/schedules reminders are listable and enforce unambiguous cancellation.
        let r1: Value = no_redir
            .post(format!("http://{addr}/api/desk/send"))
            .bearer_auth("desk-tok")
            .json(&json!({"text": "remind me if the supplier does not reply by Friday"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            r1["reply"].as_str().is_some_and(|s| !s.contains("Reminder set:")),
            "conditional reminder should go to Kageha, not local regex: {r1}"
        );

        let sched_a: Value = no_redir
            .post(format!("http://{addr}/api/desk/schedules"))
            .bearer_auth("desk-tok")
            .json(&json!({"name": "Call dentist", "kind": "reminder", "active": true}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let sched_b: Value = no_redir
            .post(format!("http://{addr}/api/desk/schedules"))
            .bearer_auth("desk-tok")
            .json(&json!({"name": "Call Mom", "kind": "reminder", "active": true}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let (sched_a_id, sched_b_id) = (
            sched_a["id"].as_str().unwrap().to_string(),
            sched_b["id"].as_str().unwrap().to_string(),
        );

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
        assert!(list_txt.contains(&sched_a_id) && list_txt.contains(&sched_b_id));

        // Ambiguous cancellation is rejected; exact ID cancels cleanly via Kageha /api/schedules.
        let ambig: Value = no_redir
            .post(format!("http://{addr}/api/desk/send"))
            .bearer_auth("desk-tok")
            .json(&json!({"text": "cancel reminder call"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(ambig["reply"].as_str().unwrap().contains("Multiple reminders matched"));

        let exact: Value = no_redir
            .post(format!("http://{addr}/api/desk/send"))
            .bearer_auth("desk-tok")
            .json(&json!({"text": format!("cancel reminder {sched_a_id}")}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(exact["reply"].as_str().unwrap().contains("Cancelled Kageha schedule"));

        let scheds_after: Value = no_redir
            .get(format!("http://{addr}/api/desk/schedules"))
            .bearer_auth("desk-tok")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let remaining = scheds_after["jobs"].as_array().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0]["id"], sched_b_id);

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
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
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
        let ts = (db::now_ms() / 1000).to_string();
        let mut mac = Hmac::<Sha256>::new_from_slice(b"linq-wh-sec").unwrap();
        mac.update(ts.as_bytes());
        mac.update(b".");
        mac.update(&body);
        let sig = hex::encode(mac.finalize().into_bytes());

        assert_eq!(
            client
                .post(format!("http://{addr}/hooks/linq"))
                .header("x-webhook-timestamp", &ts)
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
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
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
            provider_account: String::new(),
            sender_id: Some("owner".into()),
            conversation_kind: "private".into(),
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

    #[test]
    fn m1_durable_intake_dedupe_cross_peer_and_legacy_db_upgrade() {
        // 1. Simulate a pre-M1 SQLite database and verify opening/upgrading it TWICE
        //    preserves threads, messages, reminders, outbox rows, and backfills delivery_state.
        let tmp = std::env::temp_dir().join(format!(
            "yori-m1-upgrade-{}.sqlite",
            uuid::Uuid::new_v4().simple()
        ));
        {
            let conn = rusqlite::Connection::open(&tmp).unwrap();
            conn.execute_batch(
                "CREATE TABLE tenants(id TEXT PRIMARY KEY, slug TEXT NOT NULL UNIQUE, kageha_url TEXT NOT NULL, kageha_token TEXT NOT NULL DEFAULT '', timezone TEXT NOT NULL DEFAULT 'UTC', quiet_start INTEGER NOT NULL DEFAULT 22, quiet_end INTEGER NOT NULL DEFAULT 8, digest_hour INTEGER, bridge_token_hash TEXT, created_at INTEGER NOT NULL);
                 INSERT INTO tenants VALUES ('default','default','http://127.0.0.1:8787','', 'UTC',22,8,NULL,NULL,1000);
                 CREATE TABLE threads(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, channel_id TEXT NOT NULL, peer_id TEXT NOT NULL, kageha_session_id TEXT NOT NULL, title TEXT NOT NULL DEFAULT '', state TEXT NOT NULL DEFAULT 'active', waiting_for TEXT, last_turn_id TEXT, last_event_seq INTEGER NOT NULL DEFAULT 0, pending_rest TEXT, updated_at INTEGER NOT NULL);
                 INSERT INTO threads VALUES ('thr_legacy','default','telegram','100','sess_old','Old topic','active',NULL,'turn_1',4,NULL,2000);
                 CREATE TABLE outbox(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, channel_id TEXT NOT NULL, peer_id TEXT NOT NULL, thread_id TEXT, category TEXT NOT NULL, dedupe_key TEXT, body TEXT NOT NULL, media_json TEXT NOT NULL DEFAULT '[]', status TEXT NOT NULL DEFAULT 'queued', suppression_reason TEXT, attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at INTEGER NOT NULL, created_at INTEGER NOT NULL);
                 INSERT INTO outbox VALUES ('out_sent','default','telegram','100','thr_legacy','reply',NULL,'hi','[]','sent',NULL,1,2000,2000);
                 INSERT INTO outbox VALUES ('out_claimed','default','telegram','100','thr_legacy','reply',NULL,'mid-send','[]','claimed',NULL,1,2000,2000);
                 CREATE TABLE schedule_deliveries(tenant_id TEXT NOT NULL, schedule_id TEXT NOT NULL, due_at INTEGER NOT NULL, delivered_at INTEGER NOT NULL, PRIMARY KEY(tenant_id, schedule_id, due_at));",
            )
            .unwrap();
        }
        // Open and upgrade twice to confirm idempotency
        let db1 = db::open(&tmp).unwrap();
        drop(db1);
        let db2 = db::open(&tmp).unwrap();
        {
            let conn = db2.lock().unwrap();
            assert!(db::get_thread(&conn, "thr_legacy").unwrap().is_some());
            let st_sent: String = conn
                .query_row(
                    "SELECT delivery_state FROM outbox WHERE id='out_sent'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(st_sent, "accepted");
            let st_claimed: String = conn
                .query_row(
                    "SELECT delivery_state FROM outbox WHERE id='out_claimed'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(st_claimed, "unconfirmed");

            // 2. Chat-scoped Telegram message_id does NOT falsely dedupe across different peers,
            //    while identical (tenant, channel, account, peer, event_id) DOES dedupe.
            let p1 = db::record_inbound_request(
                &conn, "default", "telegram", "bot1", "chat_A", Some("42"), "hello", &[], None, 5000,
            )
            .unwrap();
            assert!(matches!(p1, db::IntakeOutcome::Created(_)));
            let p1_dup = db::record_inbound_request(
                &conn, "default", "telegram", "bot1", "chat_A", Some("42"), "hello", &[], None, 5001,
            )
            .unwrap();
            assert!(matches!(p1_dup, db::IntakeOutcome::Duplicate(_)));
            let p2 = db::record_inbound_request(
                &conn, "default", "telegram", "bot1", "chat_B", Some("42"), "hello", &[], None, 5002,
            )
            .unwrap();
            assert!(matches!(p2, db::IntakeOutcome::Created(_)));

            // Identical text without provider_event_id is two valid separate requests.
            let t1 = db::record_inbound_request(
                &conn, "default", "desk", "", "owner", None, "check status", &[], None, 5003,
            )
            .unwrap();
            let t2 = db::record_inbound_request(
                &conn, "default", "desk", "", "owner", None, "check status", &[], None, 5004,
            )
            .unwrap();
            assert!(matches!(t1, db::IntakeOutcome::Created(_)));
            assert!(matches!(t2, db::IntakeOutcome::Created(_)));
        }
        let _ = std::fs::remove_file(&tmp);
    }

    #[tokio::test]
    async fn m1_crash_recovery_reattaches_without_duplicating_and_uses_saved_turn_honestly() {
        use axum::{
            extract::{Path, State},
            routing::{get, post},
            Json, Router,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Clone)]
        struct MockState {
            submit_calls: Arc<AtomicUsize>,
            receipt_calls: Arc<AtomicUsize>,
            saved_turn_calls: Arc<AtomicUsize>,
        }

        let st = MockState {
            submit_calls: Arc::new(AtomicUsize::new(0)),
            receipt_calls: Arc::new(AtomicUsize::new(0)),
            saved_turn_calls: Arc::new(AtomicUsize::new(0)),
        };

        let mock = Router::new()
            .route(
                "/api/meta",
                get(|| async {
                    Json(json!({
                        "brand": "Kageha",
                        "capabilities": {
                            "request_lookup": true,
                            "replay_protection": true,
                            "saved_turns": true,
                            "schedule_time_unit": "seconds"
                        }
                    }))
                }),
            )
            .route(
                "/api/chat/stream",
                post(|State(s): State<MockState>, Json(_body): Json<Value>| async move {
                    s.submit_calls.fetch_add(1, Ordering::SeqCst);
                    Json(json!({ "turn_id": "turn_dup", "after_sequence": 0 }))
                }),
            )
            .route(
                "/api/sessions/{sid}/requests/{rid}",
                get(
                    |State(s): State<MockState>, Path((_sid, rid)): Path<(String, String)>| async move {
                        s.receipt_calls.fetch_add(1, Ordering::SeqCst);
                        if rid == "req-crash-after-accept" {
                            Json(json!({
                                "receipt": {
                                    "state": "finished",
                                    "turn_id": "turn_recovered_1",
                                    "result_status": "done"
                                },
                                "turn": {
                                    "turn_id": "turn_recovered_1",
                                    "status": "completed",
                                    "phase": "done"
                                }
                            }))
                        } else if rid == "req-empty-unverified" {
                            Json(json!({
                                "receipt": {
                                    "state": "finished",
                                    "turn_id": "turn_empty_1",
                                    "result_status": "done"
                                },
                                "turn": {
                                    "turn_id": "turn_empty_1",
                                    "status": "completed",
                                    "phase": "done"
                                }
                            }))
                        } else {
                            Json(json!({ "receipt": { "state": "interrupted", "turn_id": "", "result_status": "interrupted", "pre_effect": "browser_code_pending" } }))
                        }
                    },
                ),
            )
            .route(
                "/api/sessions/{sid}/events",
                get(|Path(_sid): Path<String>| async move {
                    // Simulate missing/pruned events so Yori must recover via GET /turns/{turn}.
                    Json(json!({
                        "events": [],
                        "next_after": 15,
                        "has_more": false,
                        "turn": { "running": false, "native_status": "done", "status": "completed" },
                        "live": {}
                    }))
                }),
            )
            .route(
                "/api/sessions/{sid}/turns/{tid}",
                get(
                    |State(s): State<MockState>, Path((_sid, tid)): Path<(String, String)>| async move {
                        s.saved_turn_calls.fetch_add(1, Ordering::SeqCst);
                        if tid == "turn_recovered_1" {
                            (
                                axum::http::StatusCode::OK,
                                Json(json!({
                                    "answer": "Recovered application confirmation #APP-902.",
                                    "files": []
                                })),
                            )
                        } else {
                            (
                                axum::http::StatusCode::NOT_FOUND,
                                Json(json!({"error": "Saved turn not found"})),
                            )
                        }
                    },
                ),
            )
            .with_state(st.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let db = db::open_memory().unwrap();
        let cfg = Config::from_env();
        let (req1_id, req2_id) = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 22, 8)
                .unwrap();
            let thread =
                db::create_thread(&conn, "default", "telegram", "77", "sess_rec", "Job app")
                    .unwrap();
            // Simulate crash right after POST /api/chat/stream was sent (status=uncertain, expired lease).
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, raw_text, admission_state, lease_owner,
                    lease_generation, lease_expires_at, next_check_at, attempts, received_at, created_at, updated_at
                 ) VALUES ('req_rec_1','default','telegram','','77','req-crash-after-accept',?1,'sess_rec','apply','uncertain','dead-worker',1,1000,1000,1,?2,?2,?2)",
                rusqlite::params![thread.id, now],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, raw_text, admission_state, lease_owner,
                    lease_generation, lease_expires_at, next_check_at, attempts, received_at, created_at, updated_at
                 ) VALUES ('req_rec_2','default','telegram','','77','req-empty-unverified',?1,'sess_rec','check','uncertain','dead-worker',1,1000,1000,1,?2,?2,?2)",
                rusqlite::params![thread.id, now],
            )
            .unwrap();
            ("req_rec_1".to_string(), "req_rec_2".to_string())
        };

        // Reconcile req1: must NOT resubmit to /api/chat/stream, must recover saved turn text & enqueue outbox once.
        let recovered = turn_runner::reconcile_request_by_id(&db, &cfg, &req1_id)
            .await
            .unwrap();
        assert_eq!(
            recovered.as_deref(),
            Some("Recovered application confirmation #APP-902.")
        );
        assert_eq!(
            st.submit_calls.load(Ordering::SeqCst),
            0,
            "must never duplicate submission when Kageha receipt exists"
        );
        assert_eq!(st.receipt_calls.load(Ordering::SeqCst), 1);
        assert_eq!(st.saved_turn_calls.load(Ordering::SeqCst), 1);

        // Reconcile req2 (no events and 404 saved turn): must NOT emit generic "All done." fallback!
        let empty_outcome = turn_runner::reconcile_request_by_id(&db, &cfg, &req2_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            !empty_outcome.contains("All done."),
            "generic fallback must be removed, got: {empty_outcome}"
        );
        let req2_status: String = db
            .lock()
            .unwrap()
            .query_row(
                "SELECT result_status FROM inbound_requests WHERE id=?1",
                [&req2_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(req2_status, "unconfirmed");
    }

    #[tokio::test]
    async fn m1_ambiguous_approvals_second_unrelated_request_and_stop_cancellation() {
        use axum::{
            extract::State,
            routing::{get, post},
            Json, Router,
        };
        use std::sync::Mutex as StdMutex;

        let approved_ids: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let app_ids = approved_ids.clone();

        let mock = Router::new()
            .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess_video"})) }))
            .route("/api/permissions", post(|| async { Json(json!({"ok": true})) }))
            .route(
                "/api/decide",
                post(|| async {
                    Json(json!({"ok": true, "value": {"action": "new", "title": "Product video"}}))
                }),
            )
            .route(
                "/api/chat/stream",
                post(|| async {
                    Json(json!({"turn_id": "turn_vid", "answer": "Started product video."}))
                }),
            )
            .route("/api/chat/cancel", post(|| async { Json(json!({"ok": true})) }))
            .route(
                "/api/approvals",
                post(
                    |State(ids): State<Arc<StdMutex<Vec<String>>>>, Json(body): Json<Value>| async move {
                        ids.lock()
                            .unwrap()
                            .push(body["approval_id"].as_str().unwrap_or("").to_string());
                        Json(json!({"ok": true}))
                    },
                ),
            )
            .route(
                "/api/sessions/{sid}/events",
                get(|| async {
                    Json(json!({
                        "events": [{"sequence": 2, "kind": "done", "payload": {"message": "Approval executed."}}],
                        "next_after": 2,
                        "has_more": false,
                        "turn": {"running": false, "native_status": "done"},
                        "live": {}
                    }))
                }),
            )
            .with_state(app_ids);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let db = db::open_memory().unwrap();
        let cfg = Arc::new(Config::from_env());
        let queues = Arc::new(ChannelQueues::default());
        let (t1_id, t2_id) = {
            let mut conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 22, 8)
                .unwrap();
            let (code, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, "default", "telegram", "", "99", "private", "owner", 600_000,
            ).unwrap();
            auth::verify_channel_link_from_channel(
                &mut conn, &cfg.auth_secret, "telegram", "", "99", "private", &code, "tg:99",
            ).unwrap();
            let t1 = db::create_thread(&conn, "default", "telegram", "99", "sess_app", "Job app")
                .unwrap();
            let t2 =
                db::create_thread(&conn, "default", "telegram", "99", "sess_hotel", "Hotel")
                    .unwrap();
            db::update_thread_state(&conn, &t1.id, "waiting", Some("browser_handoff"), Some("turn_app"))
                .unwrap();
            db::upsert_pending_decision(
                &conn, "default", None, &t1.id, "sess_app", Some("turn_app"),
                "approval", "apr_job_1", "Submit application", None,
            )
            .unwrap();
            db::upsert_pending_decision(
                &conn, "default", None, &t2.id, "sess_hotel", Some("turn_hotel"),
                "approval", "apr_hotel_2", "Approve $45 fee", None,
            )
            .unwrap();
            (t1.id, t2.id)
        };

        // 1. Bare `approve` with two simultaneous pending approvals MUST be rejected as ambiguous.
        let ambig = router::handle_inbound(
            db.clone(),
            cfg.clone(),
            queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(),
                channel_id: "telegram".into(),
                peer_id: "99".into(),
                text: "approve".into(),
                external_msg_id: Some("m-ambig".into()),
                reply_to_external_id: None,
                media: vec![],
                received_at: db::now_ms(),
                provider_account: String::new(),
                sender_id: Some("99".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert!(ambig.contains("apr_job_1") && ambig.contains("apr_hotel_2"));
        assert!(approved_ids.lock().unwrap().is_empty());

        // 2. Explicit `approve apr_hotel_2` executes ONLY apr_hotel_2, leaving apr_job_1 pending.
        let exact = router::handle_inbound(
            db.clone(),
            cfg.clone(),
            queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(),
                channel_id: "telegram".into(),
                peer_id: "99".into(),
                text: "approve apr_hotel_2".into(),
                external_msg_id: Some("m-exact".into()),
                reply_to_external_id: None,
                media: vec![],
                received_at: db::now_ms(),
                provider_account: String::new(),
                sender_id: Some("99".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert!(exact.contains("Approved"));
        assert_eq!(approved_ids.lock().unwrap().as_slice(), &["apr_hotel_2"]);
        let still_pending = db::list_pending_decisions(&db.lock().unwrap(), "default", Some("approval")).unwrap();
        assert_eq!(still_pending.len(), 1);
        assert_eq!(still_pending[0].decision_id, "apr_job_1");

        // 3. Second unrelated request while t1 waits on browser_handoff opens a fresh topic
        //    and leaves t1 untouched in waiting state.
        let vid = router::handle_inbound(
            db.clone(),
            cfg.clone(),
            queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(),
                channel_id: "telegram".into(),
                peer_id: "99".into(),
                text: "make a product video for Yori".into(),
                external_msg_id: Some("m-vid".into()),
                reply_to_external_id: None,
                media: vec![],
                received_at: db::now_ms(),
                provider_account: String::new(),
                sender_id: Some("99".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(vid, "Started product video.");
        let t1_after = db::get_thread(&db.lock().unwrap(), &t1_id).unwrap().unwrap();
        assert_eq!(t1_after.state, "waiting");
        assert_eq!(t1_after.waiting_for.as_deref(), Some("browser_handoff"));
        let _ = t2_id;
    }

    #[test]
    fn m1_outbox_crash_unconfirmed_and_kageha_notification_epoch_seconds() {
        let db = db::open_memory().unwrap();
        let cfg = Config::from_env();
        let mut conn = db.lock().unwrap();
        let tenant =
            db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 0, 0).unwrap();
        let thread =
            db::create_thread(&conn, "default", "telegram", "55", "sess_orig", "Flight").unwrap();
            let (code, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, "default", "telegram", "", "55", "private", "owner", 600_000,
            ).unwrap();
            auth::verify_channel_link_from_channel(
                &mut conn, &cfg.auth_secret, "telegram", "", "55", "private", &code, "tg:55",
            ).unwrap();

        // 1. Kageha notification uses epoch seconds (due_at vs created_at):
        //    must convert once to ms so a fresh notification is NOT falsely suppressed as >24h expired,
        //    and a 3h-overdue reminder emits an honest "Missed reminder" notice.
        let now_sec = db::now_ms() / 1000;
        let now_ms = now_sec * 1000;
        let items = vec![
            json!({
                "id": "notif_fresh_1",
                "schedule_id": "sched_1",
                "kind": "reminder",
                "title": "Board flight",
                "body": "Gate B12",
                "origin_session_id": "sess_orig",
                "created_at": now_sec - 5,
                "due_at": now_sec - 30,
            }),
            json!({
                "id": "notif_stale_2",
                "schedule_id": "sched_2",
                "kind": "reminder",
                "title": "Take meds",
                "body": "Morning dose",
                "origin_session_id": "sess_orig",
                "created_at": now_sec - 10,
                "due_at": now_sec - 3 * 3600,
            }),
            json!({
                "id": "notif_expired_3",
                "schedule_id": "sched_3",
                "kind": "reminder",
                "title": "Old task",
                "body": "Too late",
                "origin_session_id": "sess_orig",
                "created_at": now_sec - 10,
                "due_at": now_sec - 30 * 3600,
            }),
        ];

        let acked = proactive::ingest_kageha_notifications(
            &mut conn,
            &cfg,
            &tenant,
            &items,
            Some("seconds"),
            now_ms,
        )
        .unwrap();
        assert_eq!(acked.len(), 3);

        // Fresh -> queued (NOT suppressed!), routed to origin thread's peer
        let (st1, peer1, body1, due1, created1): (String, String, String, Option<i64>, Option<i64>) =
            conn.query_row(
                "SELECT delivery_state, peer_id, body, source_due_at, notification_created_at
                 FROM outbox WHERE result_ref='notif_fresh_1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(st1, "queued");
        assert_eq!(peer1, "55");
        assert!(body1.contains("Board flight"));
        assert_eq!(due1, Some((now_sec - 30) * 1000));
        assert_eq!(created1, Some((now_sec - 5) * 1000));

        // 3h overdue -> honest Missed reminder notice
        let body2: String = conn
            .query_row(
                "SELECT body FROM outbox WHERE result_ref='notif_stale_2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(body2.starts_with("Missed reminder"));

        // 30h overdue -> suppressed, and schedule_deliveries records 'suppressed' (NOT delivered!)
        let (st3, sd_state): (String, String) = conn
            .query_row(
                "SELECT o.delivery_state, sd.delivery_state
                 FROM outbox o JOIN schedule_deliveries sd ON sd.outbox_id = o.id
                 WHERE o.result_ref='notif_expired_3'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(st3, "suppressed");
        assert_eq!(sd_state, "suppressed");

        // 2. Crash during external send -> orphaned `sending` becomes `unconfirmed` (never blindly duplicated!)
        let claimed =
            outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 1, 3)
                .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].delivery_state, "sending");
        let crashed_id = claimed[0].id.clone();

        let crash_now = db::now_ms() + 10_000;
        outbound_gate::reconcile_orphaned_sending(&conn, crash_now, crash_now).unwrap();
        let (after_crash, legacy_status): (String, String) = conn
            .query_row(
                "SELECT delivery_state, status FROM outbox WHERE id=?1",
                [&crashed_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(after_crash, "unconfirmed");
        assert_eq!(legacy_status, "unconfirmed");
        let _ = thread;
    }

    #[tokio::test]
    async fn m1_codex_hardening_cross_peer_isolation_otp_redaction_waiting_recovery_and_send_errors() {
        use axum::{
            extract::State,
            routing::{get, post},
            Json, Router,
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        let db = db::open_memory().unwrap();
        let cfg = Arc::new(Config::from_env());
        let queues = Arc::new(ChannelQueues::default());

        // 1. OTP redaction in SQLite storage (raw_text and messages.body never persist plaintext OTP).
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, "http://127.0.0.1:9", "", "UTC", 0, 0).unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "peer_a", "sess_a", "Verify")
                .unwrap();
            let intake = db::record_inbound_request(
                &conn, "default", "telegram", "bot1", "peer_a", Some("otp-ev-1"),
                "482913", &[], None, db::now_ms(),
            )
            .unwrap();
            let req = match intake {
                db::IntakeOutcome::Created(r) => r,
                _ => panic!("expected created"),
            };
            assert_eq!(req.raw_text, "[verification code redacted]");
            let mid = db::record_message(
                &conn, "default", &t.id, "telegram", Some("otp-ev-1"), "in", "482913", &[], None,
            )
            .unwrap();
            let body: String = conn
                .query_row("SELECT body FROM messages WHERE id=?1", [&mid], |r| r.get(0))
                .unwrap();
            assert_eq!(body, "[verification code redacted]");

            // 2. Cross-peer approval & quoted-reply isolation:
            //    peer_b cannot see peer_a's pending approval or bind to peer_a's external message ID.
            db::upsert_pending_decision(
                &conn, "default", None, &t.id, "sess_a", Some("turn_a"),
                "approval", "apr_secret_a", "Send wire transfer", None,
            )
            .unwrap();
            let peer_a_decs = db::list_pending_decisions_for_peer(
                &conn, "default", "telegram", "peer_a", Some("approval"),
            )
            .unwrap();
            assert_eq!(peer_a_decs.len(), 1);
            let peer_b_decs = db::list_pending_decisions_for_peer(
                &conn, "default", "telegram", "peer_b", Some("approval"),
            )
            .unwrap();
            assert!(peer_b_decs.is_empty());
            assert!(db::find_thread_by_external_msg(
                &conn, "default", "telegram", "peer_b", "otp-ev-1"
            )
            .unwrap()
            .is_none());
            assert!(db::find_thread_by_external_msg(
                &conn, "default", "telegram", "peer_a", "otp-ev-1"
            )
            .unwrap()
            .is_some());
        }

        // 3. Typed ChannelSendError classification prevents duplicate sends on 5xx while retrying 429.
        assert!(matches!(
            channels::classify_http_status("Linq", 502, "bad gateway"),
            channels::ChannelSendError::Uncertain(_)
        ));
        assert!(matches!(
            channels::classify_http_status("Linq", 429, "rate limit"),
            channels::ChannelSendError::Retryable(_)
        ));
        assert!(matches!(
            channels::classify_http_status("Linq", 400, "bad request"),
            channels::ChannelSendError::Permanent(_)
        ));

        // 4. Waiting browser_handoff request is reconciled by recovery loop:
        //    while still waiting -> stays waiting with no duplicate notification;
        //    once cleared externally -> resumes and finishes cleanly!
        let cleared = Arc::new(AtomicBool::new(false));
        let cleared_c = cleared.clone();
        let mock = Router::new()
            .route("/api/sessions", post(|| async { Json(json!({"session_id": "s"})) }))
            .route(
                "/api/sessions/{sid}/events",
                get(|State(flag): State<Arc<AtomicBool>>| async move {
                    if !flag.load(Ordering::SeqCst) {
                        Json(json!({
                            "events": [],
                            "next_after": 3,
                            "has_more": false,
                            "turn": {"running": true, "native_status": "running"},
                            "live": {"browser_handoffs": [{"id": "hf-1", "reason": "Sign in"}]}
                        }))
                    } else {
                        // Even if a DIFFERENT unrelated decision exists, original `hf-1` cleared -> must resume!
                        Json(json!({
                            "events": [{"sequence": 4, "kind": "done", "payload": {"message": "Submitted application #77."}}],
                            "next_after": 4,
                            "has_more": false,
                            "turn": {"running": false, "native_status": "done"},
                            "live": {"browser_handoffs": [{"id": "hf-other-99", "reason": "Unrelated tab"}]}
                        }))
                    }
                }),
            )
            .with_state(cleared_c);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let wait_req_id = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0)
                .unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "peer_w", "sess_w", "App")
                .unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state,
                    waiting_for, waiting_id, last_event_seq, next_check_at, received_at, created_at, updated_at
                 ) VALUES ('req_wait_1','default','telegram','','peer_w','cr-wait-1',?1,'sess_w','turn_w','apply','waiting','browser_handoff','hf-1',3,0,?2,?2,?2)",
                rusqlite::params![t.id, now],
            )
            .unwrap();
            "req_wait_1".to_string()
        };

        // Still waiting -> returns None and stays waiting with 0 new outbox rows.
        let r_still = turn_runner::reconcile_request_by_id(&db, &cfg, &wait_req_id)
            .await
            .unwrap();
        assert!(r_still.is_none());
        let st_mid: String = db
            .lock()
            .unwrap()
            .query_row(
                "SELECT admission_state FROM inbound_requests WHERE id=?1",
                [&wait_req_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(st_mid, "waiting");

        // Owner resolves browser handoff externally -> recovery finishes the turn!
        cleared.store(true, Ordering::SeqCst);
        let r_done = turn_runner::reconcile_request_by_id(&db, &cfg, &wait_req_id)
            .await
            .unwrap();
        assert_eq!(r_done.as_deref(), Some("Submitted application #77."));
        let st_final: String = db
            .lock()
            .unwrap()
            .query_row(
                "SELECT admission_state FROM inbound_requests WHERE id=?1",
                [&wait_req_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(st_final, "finished");
        let _ = queues;
    }

    #[tokio::test]
    async fn m2_verified_channel_links_cross_channel_continuity_revocation_and_proactive_hold() {
        use axum::{
            routing::{get, post},
            Json, Router,
        };

        let mock = Router::new()
            .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess_m2_shared"})) }))
            .route("/api/permissions", post(|| async { Json(json!({"ok": true})) }))
            .route(
                "/api/decide",
                post(|| async {
                    Json(json!({"ok": true, "value": {"action": "continue", "thread_id": null}}))
                }),
            )
            .route(
                "/api/chat/stream",
                post(|Json(body): Json<Value>| async move {
                    let msg = body["message"].as_str().unwrap_or("");
                    Json(json!({
                        "turn_id": format!("turn_{}", msg.len()),
                        "answer": format!("Handled: {msg}")
                    }))
                }),
            )
            .route(
                "/api/sessions/{sid}/events",
                get(|| async {
                    Json(json!({"events": [], "next_after": 1, "has_more": false, "turn": {"running": false, "native_status": "done"}, "live": {}}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let db = db::open_memory().unwrap();
        let cfg = Arc::new(Config::from_env());
        let queues = Arc::new(ChannelQueues::default());
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0)
                .unwrap();
        }

        // 1. Issue verification challenges for Telegram & Linq (rejecting group chats!).
        let (tg_code, linq_code) = {
            let conn = db.lock().unwrap();
            assert!(auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, "default", "telegram", "", "-100999", "group", "owner", 600_000
            )
            .is_err());
            let (c1, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, "default", "telegram", "", "tg_owner_1", "private", "owner", 600_000
            )
            .unwrap();
            let (c2, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, "default", "linq", "", "+15550001111", "private", "owner", 600_000
            )
            .unwrap();
            (c1, c2)
        };

        // 2. Verify both channels directly from the channels (`verify <code>`).
        //    First confirm an UNVERIFIED sender cannot run owner commands (`schedules`) or Kageha!
        let unverified = router::handle_inbound(
            db.clone(), cfg.clone(), queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(), channel_id: "telegram".into(), peer_id: "stranger_999".into(),
                text: "schedules".into(), external_msg_id: Some("ev-stranger".into()),
                reply_to_external_id: None, media: vec![], received_at: db::now_ms(),
                provider_account: String::new(), sender_id: Some("stranger_999".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert!(unverified.contains("not verified yet"));

        let v_tg = router::handle_inbound(
            db.clone(), cfg.clone(), queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(), channel_id: "telegram".into(), peer_id: "tg_owner_1".into(),
                text: format!("verify {tg_code}"), external_msg_id: Some("ev-v1".into()),
                reply_to_external_id: None, media: vec![], received_at: db::now_ms(),
                provider_account: String::new(), sender_id: Some("tg_owner_1".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert!(v_tg.contains("Verified!"));

        // Single-use: replaying the same code fails AND records result_status='rejected'!
        let v_tg_replay = router::handle_inbound(
            db.clone(), cfg.clone(), queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(), channel_id: "telegram".into(), peer_id: "tg_owner_1".into(),
                text: format!("verify {tg_code}"), external_msg_id: Some("ev-v1-replay".into()),
                reply_to_external_id: None, media: vec![], received_at: db::now_ms(),
                provider_account: String::new(), sender_id: Some("tg_owner_1".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert!(v_tg_replay.contains("Could not verify"));
        {
            let conn = db.lock().unwrap();
            let rs: String = conn.query_row(
                "SELECT result_status FROM inbound_requests WHERE provider_event_id='ev-v1-replay'",
                [],
                |r| r.get(0),
            ).unwrap();
            assert_eq!(rs, "rejected");
        }

        let v_linq = router::handle_inbound(
            db.clone(), cfg.clone(), queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(), channel_id: "linq".into(), peer_id: "+15550001111".into(),
                text: format!("verify {linq_code}"), external_msg_id: Some("ev-v2".into()),
                reply_to_external_id: None, media: vec![], received_at: db::now_ms(),
                provider_account: String::new(), sender_id: Some("+15550001111".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert!(v_linq.contains("Verified!"));

        // 3. Start a task on Telegram, then continue it from verified Linq ->
        //    must reuse the same Kageha session/thread AND deliver the reply to Linq (initiating channel)!
        let r_tg = router::handle_inbound(
            db.clone(), cfg.clone(), queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(), channel_id: "telegram".into(), peer_id: "tg_owner_1".into(),
                text: "Start job application".into(), external_msg_id: Some("ev-t1".into()),
                reply_to_external_id: None, media: vec![], received_at: db::now_ms(),
                provider_account: String::new(), sender_id: Some("tg_owner_1".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(r_tg, "Handled: Start job application");

        let r_linq = router::handle_inbound(
            db.clone(), cfg.clone(), queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(), channel_id: "linq".into(), peer_id: "+15550001111".into(),
                text: "What is the status of my application?".into(), external_msg_id: Some("ev-t2".into()),
                reply_to_external_id: None, media: vec![], received_at: db::now_ms(),
                provider_account: String::new(), sender_id: Some("+15550001111".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(r_linq, "Handled: What is the status of my application?");

        {
            let conn = db.lock().unwrap();
            let threads = db::list_threads_for_tenant(&conn, "default", 10).unwrap();
            assert_eq!(threads.len(), 1, "cross-channel follow-up should reuse the verified owner's thread");
            // Outbox reply for the Linq follow-up must target Linq (+15550001111), NOT Telegram!
            let (out_ch, out_peer): (String, String) = conn
                .query_row(
                    "SELECT channel_id, peer_id FROM outbox WHERE body LIKE '%status of my application%'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(out_ch, "linq");
            assert_eq!(out_peer, "+15550001111");
        }

        // 4. Preferred proactive destination is Telegram (set automatically on first verified link),
        //    so even though Linq was most recently active, proactive notifications go to Telegram!
        let (tg_link_id, claimed_row) = {
            let mut conn = db.lock().unwrap();
            let tenant = db::get_tenant(&conn, "default").unwrap().unwrap();
            let now_sec = db::now_ms() / 1000;
            proactive::ingest_kageha_notifications(
                &mut conn,
                &cfg,
                &tenant,
                &[
                    json!({"id":"notif-pref-1","kind":"schedule_run","title":"Update","body":"Quote arrived","created_at":now_sec,"due_at":now_sec}),
                    json!({"id":"notif-claimed-race","kind":"schedule_run","title":"Race","body":"Already claimed before revoke","created_at":now_sec,"due_at":now_sec}),
                ],
                Some("seconds"),
                now_sec * 1000,
            )
            .unwrap();
            let (p_ch, p_peer, p_state): (String, String, String) = conn
                .query_row(
                    "SELECT channel_id, peer_id, delivery_state FROM outbox WHERE result_ref='notif-pref-1'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            assert_eq!(p_ch, "telegram");
            assert_eq!(p_peer, "tg_owner_1");
            assert_eq!(p_state, "queued");
            // Simulate dispatcher claiming `notif-claimed-race` right before link revocation!
            let claimed = outbound_gate::claim_due_outbox_with_cap(&conn, Some("telegram"), Some("default"), 20, 10)
                .unwrap();
            let race_row = claimed
                .into_iter()
                .find(|r| r.result_ref.as_deref() == Some("notif-claimed-race"))
                .expect("claimed race row");
            // Re-queue notif-pref-1 so we also test revocation holding queued rows directly.
            conn.execute(
                "UPDATE outbox SET delivery_state='queued', status='queued' WHERE result_ref='notif-pref-1'",
                [],
            ).unwrap();
            let lid = db::get_preferred_link_id(&conn, "default").unwrap().unwrap();
            (lid, race_row)
        };

        // 5. Revoke Telegram link immediately:
        //    - existing queued Telegram outbox rows become `held`
        //    - ALREADY-CLAIMED outbox row (`claimed_row`) is held on dispatch with ZERO external send!
        //    - even after creating a fresh REPLACEMENT link for the same peer, old `claimed_row` stays held!
        //    - new proactive updates are `held` (not routed to another peer by guessing)
        //    - commands from revoked Telegram peer are rejected immediately!
        {
            let mut conn = db.lock().unwrap();
            assert!(auth::revoke_channel_link(&mut conn, "default", &tg_link_id).unwrap());
            let held_existing: String = conn
                .query_row(
                    "SELECT delivery_state FROM outbox WHERE result_ref='notif-pref-1'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(held_existing, "held");

            let tenant = db::get_tenant(&conn, "default").unwrap().unwrap();
            let now_sec = db::now_ms() / 1000;
            proactive::ingest_kageha_notifications(
                &mut conn,
                &cfg,
                &tenant,
                &[json!({"id":"notif-held-2","kind":"schedule_run","title":"Update 2","body":"Hold me","created_at":now_sec,"due_at":now_sec})],
                Some("seconds"),
                now_sec * 1000,
            )
            .unwrap();
            let held_new: String = conn
                .query_row(
                    "SELECT delivery_state FROM outbox WHERE result_ref='notif-held-2'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(held_new, "held");
        }

        // Dispatch the ALREADY-CLAIMED row after revocation -> MUST be held, ZERO external send!
        let http = reqwest::Client::new();
        let outcome = channels::dispatch_claimed_row(&http, &db, &cfg, &claimed_row).await;
        assert!(matches!(outcome, channels::DispatchOutcome::Held(_)));
        {
            let conn = db.lock().unwrap();
            let st: String = conn.query_row(
                "SELECT delivery_state FROM outbox WHERE id=?1",
                [&claimed_row.id],
                |r| r.get(0),
            ).unwrap();
            assert_eq!(st, "held");
        }

        let blocked = router::handle_inbound(
            db.clone(), cfg.clone(), queues.clone(),
            channels::InboundMessage {
                tenant_id: "default".into(), channel_id: "telegram".into(), peer_id: "tg_owner_1".into(),
                text: "status".into(), external_msg_id: Some("ev-revoked".into()),
                reply_to_external_id: None, media: vec![], received_at: db::now_ms(),
                provider_account: String::new(), sender_id: Some("tg_owner_1".into()),
                conversation_kind: "private".into(),
            },
        )
        .await
        .unwrap();
        assert!(blocked.contains("revoked or expired"));

        // Verify a replacement link does NOT automatically authorize the old link's claimed row!
        {
            let mut conn = db.lock().unwrap();
            let (new_code, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, "default", "telegram", "", "tg_owner_1", "private", "owner", 600_000,
            ).unwrap();
            let new_link = auth::verify_channel_link_from_channel(
                &mut conn, &cfg.auth_secret, "telegram", "", "tg_owner_1", "private", &new_code, "tg:replacement",
            ).unwrap();
            assert_ne!(new_link.id, tg_link_id);
            let old_authorized = outbound_gate::is_destination_authorized(&conn, &claimed_row, db::now_ms()).unwrap();
            assert!(!old_authorized, "replacement link must NOT authorize content bound to revoked link");
        }
    }

    #[tokio::test]
    async fn m3_desk_overview_revision_conflict_and_verified_link_test_ping() {
        let kageha_url = spawn_mock_kageha().await;
        let db = db::open_memory().unwrap();
        let cfg = Arc::new(Config::from_env());
        let link_id = {
            let mut conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "America/Toronto", 22, 8).unwrap();
            let (code, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, "default", "telegram", "", "tg_m3_1", "private", "owner", 600_000,
            ).unwrap();
            let link = auth::verify_channel_link_from_channel(
                &mut conn, &cfg.auth_secret, "telegram", "", "tg_m3_1", "private", &code, "tg:m3",
            ).unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "tg_m3_1", "sess_m3", "Hotel booking").unwrap();
            db::upsert_pending_decision(
                &conn, "default", None, &t.id, "sess_m3", Some("turn_1"),
                "approval", "apr_m3_1", "Approve $45 room rate", Some(db::now_ms() + 600_000),
            ).unwrap();
            link.id
        };
        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: Arc::new(ChannelQueues::default()),
            http: reqwest::Client::new(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
            local_bootstrap_token: String::new(),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = reqwest::Client::new();
        let login = client
            .post(format!("http://{addr}/api/auth/local"))
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(login.status(), StatusCode::OK);
        let cookie = login
            .headers()
            .get(axum::http::header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();

        // 1. Overview exposes pending_decisions, deliveries, links, and preferred_link_id cleanly.
        let ov: Value = client
            .get(format!("http://{addr}/api/desk/overview"))
            .header(axum::http::header::COOKIE, &cookie)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ov["pending_decisions"].as_array().unwrap().len(), 1);
        assert_eq!(ov["pending_decisions"][0]["decision_id"], "apr_m3_1");
        assert_eq!(ov["links"].as_array().unwrap().len(), 1);
        assert_eq!(ov["preferred_link_id"], link_id);

        // 2. Optimistic revision check on Owner Profile prevents stale screens from overwriting edits!
        let save1: Value = client
            .put(format!("http://{addr}/api/desk/profile"))
            .header(axum::http::header::COOKIE, &cookie)
            .json(&json!({"name": "Rakesh", "expected_revision": 0}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(save1["profile"]["revision"], 1);

        let stale = client
            .put(format!("http://{addr}/api/desk/profile"))
            .header(axum::http::header::COOKIE, &cookie)
            .json(&json!({"name": "Stale Edit", "expected_revision": 0}))
            .send()
            .await
            .unwrap();
        assert_eq!(stale.status(), StatusCode::CONFLICT);
        let stale_body: Value = stale.json().await.unwrap();
        assert_eq!(stale_body["conflict"], true);
        assert_eq!(stale_body["current_revision"], 1);

        let save2 = client
            .put(format!("http://{addr}/api/desk/profile"))
            .header(axum::http::header::COOKIE, &cookie)
            .json(&json!({"name": "Rakesh P.", "expected_revision": 1}))
            .send()
            .await
            .unwrap();
        assert_eq!(save2.status(), StatusCode::OK);

        // 3. Verified link test ping reports HONEST receipt status (without TELEGRAM_BOT_TOKEN -> failed, NOT ok!).
        let ping: Value = client
            .post(format!("http://{addr}/api/desk/links/{link_id}/test-ping"))
            .header(axum::http::header::COOKIE, &cookie)
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ping["ok"], false, "unconfigured Telegram token must NEVER report delivered");
        assert_eq!(ping["delivery_state"], "failed");
    }

    #[tokio::test]
    async fn m4_managed_provisioning_concurrency_isolation_and_teardown() {
        let kageha_url = spawn_mock_kageha().await;
        let tmp = tempfile::tempdir().unwrap();
        let db = db::open_memory().unwrap();
        let mut cfg_raw = Config::from_env();
        cfg_raw.mode = config::Mode::Hub;
        cfg_raw.admin_token = Some("adm-secret-m4".into());
        cfg_raw.data_dir = tmp.path().to_path_buf();
        let cfg = Arc::new(cfg_raw);
        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: Arc::new(ChannelQueues::default()),
            http: reqwest::Client::new(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
            local_bootstrap_token: String::new(),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();

        // 1. Create two isolated tenants with single-use invites.
        let t_a: Value = client
            .post(format!("http://{addr}/api/hub/tenants"))
            .bearer_auth("adm-secret-m4")
            .json(&json!({"slug": "alice", "kageha_url": kageha_url}))
            .send().await.unwrap().json().await.unwrap();
        let t_b: Value = client
            .post(format!("http://{addr}/api/hub/tenants"))
            .bearer_auth("adm-secret-m4")
            .json(&json!({"slug": "bob", "kageha_url": kageha_url}))
            .send().await.unwrap().json().await.unwrap();
        let invite_a = t_a["invite_code"].as_str().unwrap().to_string();
        let invite_b = t_b["invite_code"].as_str().unwrap().to_string();
        let tid_a = t_a["tenant_id"].as_str().unwrap().to_string();
        let tid_b = t_b["tenant_id"].as_str().unwrap().to_string();

        // 2. Interrupt Alice midway, reject conflicting redeemer on Alice's invite, and retry Alice cleanly!
        let inter = client
            .post(format!("http://{addr}/api/hub/provision/redeem"))
            .json(&json!({"code": invite_a, "redeemer_id": "alice-device-1", "simulate_interrupt": true}))
            .send().await.unwrap();
        assert_eq!(inter.status(), StatusCode::SERVICE_UNAVAILABLE);
        let inter_body: Value = inter.json().await.unwrap();
        let op_a = inter_body["operation"]["id"].as_str().unwrap().to_string();
        let retry_tok_a = inter_body["retry_token"].as_str().unwrap().to_string();
        assert!(inter_body["operation"].get("worker_data_dir").is_none(), "worker_data_dir must never leak publicly");

        // Competing redeemer on same single-use invite MUST be rejected with 409 Conflict!
        let conflict = client
            .post(format!("http://{addr}/api/hub/provision/redeem"))
            .json(&json!({"code": invite_a, "redeemer_id": "attacker-device"}))
            .send().await.unwrap();
        assert_eq!(conflict.status(), StatusCode::CONFLICT);

        assert_eq!(client.post(format!("http://{addr}/api/hub/provision/{op_a}/retry")).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
        let active_a: Value = client.post(format!("http://{addr}/api/hub/provision/{op_a}/retry")).header("x-yori-retry-token", &retry_tok_a).send().await.unwrap().json().await.unwrap();
        assert_eq!(active_a["ok"], true);
        assert!(active_a.get("gateway_token").is_none() && active_a.get("kageha_url").is_none() && active_a["operation"].get("worker_data_dir").is_none());
        let email_a = active_a["assigned_email"].as_str().unwrap().to_string();
        let gw_a = client.post(format!("http://{addr}/api/hub/tenants/{tid_a}/gateway-token")).bearer_auth("adm-secret-m4").send().await.unwrap().json::<Value>().await.unwrap()["gateway_token"].as_str().unwrap().to_string();

        // Provision Bob concurrently / independently.
        let active_b: Value = client
            .post(format!("http://{addr}/api/hub/provision/redeem"))
            .json(&json!({"code": invite_b, "redeemer_id": "bob-device-1"}))
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(active_b["ok"], true);
        assert_ne!(active_a["assigned_email"], active_b["assigned_email"]);

        // 3. Cross-tenant gateway delivery spoofing AND mismatched recipient with a valid link ID MUST both be rejected (403)!
        let spoof = client
            .post(format!("http://{addr}/api/hub/gateway/deliver"))
            .bearer_auth(&gw_a)
            .json(&json!({"tenant_id": tid_b, "channel_id": "telegram", "peer_id": "p1", "body": "hijack"}))
            .send().await.unwrap();
        assert_eq!(spoof.status(), StatusCode::FORBIDDEN);

        // Verify Alice's email sender link; unverified sender to Alice's assigned email is rejected!
        let unverified_email: Value = client
            .post(format!("http://{addr}/api/hub/email/inbound"))
            .bearer_auth("adm-secret-m4")
            .json(&json!({"to": email_a, "from": "stranger@evil.test", "body": "schedules"}))
            .send().await.unwrap().json().await.unwrap();
        assert!(unverified_email["reply"].as_str().unwrap().contains("not verified yet"));

        let link_a = {
            let mut conn = db.lock().unwrap();
            let (code, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, &tid_a, "email", &email_a, "alice@real.test", "private", "owner", 600_000,
            ).unwrap();
            auth::verify_channel_link_from_channel(
                &mut conn, &cfg.auth_secret, "email", &email_a, "alice@real.test", "private", &code, "alice email",
            ).unwrap()
        };
        let verified_email: Value = client
            .post(format!("http://{addr}/api/hub/email/inbound"))
            .bearer_auth("adm-secret-m4")
            .json(&json!({"to": email_a, "from": "alice@real.test", "body": "Hello from email"}))
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(verified_email["reply"], "Echo from Kageha: Hello from email");

        // Using Alice's valid link_id with a DIFFERENT peer_id MUST be rejected (403)!
        let wrong_rcpt = client
            .post(format!("http://{addr}/api/hub/gateway/deliver"))
            .bearer_auth(&gw_a)
            .json(&json!({
                "tenant_id": tid_a,
                "channel_id": "email",
                "provider_account": email_a,
                "peer_id": "wrong-person@evil.test",
                "destination_link_id": link_a.id,
                "body": "wrong recipient test"
            }))
            .send().await.unwrap();
        assert_eq!(wrong_rcpt.status(), StatusCode::FORBIDDEN);

        let gw_proactive: Value = client.post(format!("http://{addr}/api/hub/gateway/deliver")).bearer_auth(&gw_a)
            .json(&json!({"tenant_id": tid_a, "channel_id": "email", "provider_account": email_a, "peer_id": "alice@real.test", "destination_link_id": link_a.id, "body": "unsolicited proactive update"}))
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(gw_proactive["ok"], true);
        let cat: String = db.lock().unwrap().query_row("SELECT category FROM outbox WHERE id=?1", [gw_proactive["outbox_id"].as_str().unwrap()], |r| r.get(0)).unwrap();
        assert_eq!(cat, "event", "gateway_deliver without inbound evidence must be proactive (event)");

        // 4. Teardown revokes Alice's gateway token, verified links, and pauses routing immediately!
        let td: Value = client
            .post(format!("http://{addr}/api/hub/tenants/{tid_a}/teardown"))
            .bearer_auth("adm-secret-m4")
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(td["status"], "teardown");

        let post_td_gw = client
            .post(format!("http://{addr}/api/hub/gateway/deliver"))
            .bearer_auth(&gw_a)
            .json(&json!({"tenant_id": tid_a, "channel_id": "email", "provider_account": email_a, "peer_id": "alice@real.test", "destination_link_id": link_a.id, "body": "after teardown"}))
            .send().await.unwrap();
        assert_eq!(post_td_gw.status(), StatusCode::UNAUTHORIZED);

        let post_td_email = client
            .post(format!("http://{addr}/api/hub/email/inbound"))
            .bearer_auth("adm-secret-m4")
            .json(&json!({"to": email_a, "from": "alice@real.test", "body": "still there?"}))
            .send().await.unwrap();
        assert_eq!(post_td_email.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn m5_voice_outbound_gate_and_verified_messaging_fallback() {
        let db = db::open_memory().unwrap();
        let cfg = Arc::new(Config::from_env());
        let (tenant, voice_row) = {
            let mut conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 22, 8).unwrap();
            let (code, _) = auth::issue_channel_link_challenge(
                &conn, &cfg.auth_secret, "default", "telegram", "", "tg_voice_owner", "private", "owner", 600_000,
            ).unwrap();
            auth::verify_channel_link_from_channel(
                &mut conn, &cfg.auth_secret, "telegram", "", "tg_voice_owner", "private", &code, "tg:owner",
            ).unwrap();

            // 1. Quiet hours (23:00 UTC) defers proactive voice calls through outbound_gate.rs!
            let quiet_ms = "2026-07-15T23:15:00Z".parse::<jiff::Timestamp>().unwrap().as_millisecond();
            let quiet_dec = outbound_gate::authorize_proactive_voice_call(&conn, &tenant, 3, quiet_ms).unwrap();
            assert!(matches!(quiet_dec, outbound_gate::GateDecision::Defer { reason: "quiet_hours", .. }));

            // Daytime (14:00 UTC) allows up to rolling 3/hr cap, then defers!
            let day_ms = "2026-07-15T14:00:00Z".parse::<jiff::Timestamp>().unwrap().as_millisecond();
            for i in 0..3 {
                let d = outbound_gate::authorize_proactive_voice_call(&conn, &tenant, 3, day_ms + i * 1000).unwrap();
                assert_eq!(d, outbound_gate::GateDecision::Allow);
            }
            let capped = outbound_gate::authorize_proactive_voice_call(&conn, &tenant, 3, day_ms + 5000).unwrap();
            assert!(matches!(capped, outbound_gate::GateDecision::Defer { reason: "proactive_hourly_cap", .. }));

            // 2. Delayed `twilio_voice` outbox row MUST reroute to verified messaging destination instead of claiming voice sent!
            let row = outbound_gate::enqueue_gated(
                &conn,
                &outbound_gate::OutboundRequest {
                    tenant: &tenant,
                    channel_id: "twilio_voice",
                    peer_id: "+14165550100",
                    thread_id: None,
                    category: outbound_gate::MessageCategory::Reply,
                    dedupe_key: Some("voice-delayed-1"),
                    body: "Hotel offered $45 for late checkout; reply approve or deny.",
                    media: &[],
                    source_due_at: None,
                    proactive_cap_per_hour: 3,
                },
                day_ms,
            )
            .unwrap()
            .unwrap();
            (tenant, row)
        };
        let _ = tenant;
        let http = reqwest::Client::new();
        let outcome = channels::dispatch_claimed_row(&http, &db, &cfg, &voice_row).await;
        assert!(matches!(outcome, channels::DispatchOutcome::Held("rerouted_to_verified_messaging_destination")));
        let conn = db.lock().unwrap();
        let (fb_ch, fb_peer, fb_state): (String, String, String) = conn
            .query_row(
                "SELECT channel_id, peer_id, delivery_state FROM outbox WHERE result_ref=?1",
                [&voice_row.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(fb_ch, "telegram");
        assert_eq!(fb_peer, "tg_voice_owner");
        assert_eq!(fb_state, "queued");
    }

    #[test]
    fn m6_pre_migration_backup_restore_reconcile_and_compatibility_guidance() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("yori.sqlite");
        // 1. Seed a DB with an in-flight `sending` external outbox row and an active `submitting` lease.
        {
            let db = db::open(&db_path).unwrap();
            let conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "", "UTC", 22, 8).unwrap();
            let row = outbound_gate::enqueue_gated(
                &conn,
                &outbound_gate::OutboundRequest {
                    tenant: &tenant,
                    channel_id: "telegram",
                    peer_id: "peer_restore",
                    thread_id: None,
                    category: outbound_gate::MessageCategory::Reply,
                    dedupe_key: Some("restore-inflight-1"),
                    body: "In flight before backup",
                    media: &[],
                    source_due_at: None,
                    proactive_cap_per_hour: 3,
                },
                db::now_ms(),
            )
            .unwrap()
            .unwrap();
            conn.execute(
                "UPDATE outbox SET delivery_state='sending', status='claimed', next_attempt_at=0 WHERE id=?1",
                [&row.id],
            )
            .unwrap();
            // Also seed a pre-backup `queued` external row -> restore MUST hold it to prevent replaying!
            outbound_gate::enqueue_gated(
                &conn,
                &outbound_gate::OutboundRequest {
                    tenant: &tenant,
                    channel_id: "telegram",
                    peer_id: "peer_restore",
                    thread_id: None,
                    category: outbound_gate::MessageCategory::Reply,
                    dedupe_key: Some("restore-queued-2"),
                    body: "Queued before backup",
                    media: &[],
                    source_due_at: None,
                    proactive_cap_per_hour: 3,
                },
                db::now_ms(),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    raw_text, admission_state, lease_owner, lease_generation, lease_expires_at,
                    next_check_at, received_at, created_at, updated_at
                 ) VALUES ('req_res_1','default','telegram','','peer_restore','cli-1','hi','submitting','worker-old',2,9999999999999,0,1000,1000,1000)",
                [],
            )
            .unwrap();
        }

        // Re-opening existing DB automatically creates a pre-migration backup!
        let _reopened = db::open(&db_path).unwrap();
        let pre_mig = tmp
            .path()
            .join("backups")
            .join(format!("yori-pre-v{}.sqlite", env!("CARGO_PKG_VERSION")));
        assert!(pre_mig.exists(), "opening existing DB must save pre-migration backup");

        // 2. Explicit backup -> restore in isolation reconciles in-flight sending -> unconfirmed & releases leases!
        let manual_bak = tmp.path().join("backups").join("manual.sqlite");
        db::backup_database(&db_path, &manual_bak).unwrap();
        let restored_path = tmp.path().join("isolated-restore").join("yori.sqlite");
        let summary = db::restore_and_reconcile(&manual_bak, &restored_path).unwrap();
        assert_eq!(summary.reconciled_outbox, 2);
        assert_eq!(summary.released_leases, 1);

        let restored = db::open(&restored_path).unwrap();
        let conn = restored.lock().unwrap();
        let out_state: String = conn
            .query_row(
                "SELECT delivery_state FROM outbox WHERE dedupe_key='restore-inflight-1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(out_state, "unconfirmed", "restored in-flight external send must be marked unconfirmed before allowing sends");
        let queued_state: String = conn
            .query_row(
                "SELECT delivery_state FROM outbox WHERE dedupe_key='restore-queued-2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(queued_state, "held", "restored pre-backup queued external send must be held to prevent duplicate replay");
        let (req_state, lease_owner): (String, Option<String>) = conn
            .query_row(
                "SELECT admission_state, lease_owner FROM inbound_requests WHERE id='req_res_1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(req_state, "uncertain");
        assert!(lease_owner.is_none());

        // 3. Compatibility evaluation against an older Kageha instance produces clear feature-specific guidance.
        let old_caps = kageha::KagehaCapabilities::default();
        let old_report = old_caps.evaluate_compatibility();
        assert!(!old_report.recovery_compatible);
        assert!(old_report.upgrade_guidance.iter().any(|g| g.contains("replay_protection")));
        assert!(old_report.upgrade_guidance.iter().any(|g| g.contains("voice_delegation")));

        let full_caps = kageha::KagehaCapabilities {
            request_lookup: true,
            replay_protection: true,
            saved_turns: true,
            chat_resume: true,
            structured_conflicts: true,
            responsibilities: true,
            monitoring: true,
            standing_grants: true,
            disclosure_scoping: true,
            skill_learning: true,
            managed_allowance: true,
            provider_boundary_allowance: true,
            allowance_resume: true,
            voice_delegation: true,
            voice_media_streams: true,
            carrier_verified_takeover: true,
            schedule_time_unit: Some("seconds".into()),
        };
        let full_report = full_caps.evaluate_compatibility();
        assert!(full_report.recovery_compatible);
        assert!(full_report.upgrade_guidance.is_empty());
    }

    #[tokio::test]
    async fn phase2_twilio_voice_telephony_dial_barge_in_hold_takeover_and_hangup() {
        use axum::routing::{get, post};
        use base64::Engine as _;
        use hmac::{Hmac, Mac};
        use sha1::Sha1;
        use std::sync::Mutex;

        let twilio_actions = Arc::new(Mutex::new(Vec::<String>::new()));
        let tw_state = twilio_actions.clone();
        let mock_twilio = axum::Router::new()
            .route(
                "/2010-04-01/Accounts/AC_TEST/Calls.json",
                post({
                    let log = tw_state.clone();
                    move |body: String| {
                        let log = log.clone();
                        async move {
                            log.lock().unwrap().push(format!("DIAL:{body}"));
                            axum::Json(serde_json::json!({ "sid": "CA_live_999", "status": "queued" }))
                        }
                    }
                }),
            )
            .route(
                "/2010-04-01/Accounts/AC_TEST/Calls/CA_live_999.json",
                post({
                    let log = tw_state.clone();
                    move |body: String| {
                        let log = log.clone();
                        async move {
                            log.lock().unwrap().push(format!("UPDATE:{body}"));
                            axum::Json(serde_json::json!({ "sid": "CA_live_999", "status": "in-progress" }))
                        }
                    }
                }),
            );
        let tw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tw_addr = tw_listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(tw_listener, mock_twilio).await.unwrap() });

        let call_state = Arc::new(Mutex::new(serde_json::json!({
            "id": "vcall_live_1",
            "destination": "+15551230000",
            "purpose": "Confirm hotel late checkout",
            "assistant_disclosure": "Hi, I am Yori, an AI assistant calling on behalf of my owner.",
            "call_status": "dialing",
            "call_connected_at": null,
            "carrier_leg_id": "",
            "speaking_authority": "assistant",
            "yori_silenced": false,
            "agreement_status": "none",
        })));
        let events_log = Arc::new(Mutex::new(Vec::<String>::new()));
        let mock_kageha = axum::Router::new()
            .route(
                "/api/voice/calls",
                post({
                    let cs = call_state.clone();
                    move || {
                        let cs = cs.clone();
                        async move {
                            axum::Json(serde_json::json!({ "ok": true, "call": cs.lock().unwrap().clone() }))
                        }
                    }
                }),
            )
            .route(
                "/api/voice/calls/vcall_live_1",
                get({
                    let cs = call_state.clone();
                    move || {
                        let cs = cs.clone();
                        async move {
                            axum::Json(serde_json::json!({ "ok": true, "call": cs.lock().unwrap().clone() }))
                        }
                    }
                }),
            )
            .route(
                "/api/voice/calls/vcall_live_1/event",
                post({
                    let cs = call_state.clone();
                    let evs = events_log.clone();
                    move |axum::Json(body): axum::Json<serde_json::Value>| {
                        let cs = cs.clone();
                        let evs = evs.clone();
                        async move {
                            let kind = body["kind"].as_str().unwrap_or("").to_string();
                            evs.lock().unwrap().push(kind.clone());
                            let mut c = cs.lock().unwrap();
                            if let Some(leg) = body["carrier_leg_id"].as_str().filter(|s| !s.is_empty()) {
                                c["carrier_leg_id"] = serde_json::json!(leg);
                            }
                            if kind == "connected" {
                                c["call_status"] = serde_json::json!("connected");
                                c["call_connected_at"] = serde_json::json!(1700000000);
                            } else if kind == "terminated" {
                                c["call_status"] = serde_json::json!("terminated");
                            }
                            axum::Json(serde_json::json!({ "ok": true, "call": c.clone() }))
                        }
                    }
                }),
            )
            .route(
                "/api/voice/calls/vcall_live_1/speak",
                post({
                    let cs = call_state.clone();
                    move |axum::Json(body): axum::Json<serde_json::Value>| {
                        let cs = cs.clone();
                        async move {
                            let c = cs.lock().unwrap();
                            if c["yori_silenced"] == true {
                                return (axum::http::StatusCode::CONFLICT, axum::Json(serde_json::json!({"error":"silenced"})));
                            }
                            (axum::http::StatusCode::OK, axum::Json(serde_json::json!({"ok":true,"spoken":body["text"]})))
                        }
                    }
                }),
            )
            .route(
                "/api/voice/calls/vcall_live_1/transfer-pending",
                post({
                    let cs = call_state.clone();
                    move || {
                        let cs = cs.clone();
                        async move {
                            let mut c = cs.lock().unwrap();
                            c["call_status"] = serde_json::json!("transfer_pending");
                            c["yori_silenced"] = serde_json::json!(true);
                            c["speaking_authority"] = serde_json::json!("transfer_pending");
                            axum::Json(serde_json::json!({ "ok": true, "transfer_pending": true, "call": c.clone() }))
                        }
                    }
                }),
            )
            .route(
                "/api/voice/calls/vcall_live_1/takeover",
                post({
                    let cs = call_state.clone();
                    move |axum::Json(body): axum::Json<serde_json::Value>| {
                        let cs = cs.clone();
                        async move {
                            let mut c = cs.lock().unwrap();
                            let verified = body["owner_leg_verified"].as_bool().unwrap_or(false);
                            if verified {
                                c["yori_silenced"] = serde_json::json!(true);
                                c["speaking_authority"] = serde_json::json!("owner");
                                c["call_status"] = serde_json::json!("bridged_owner");
                            }
                            axum::Json(serde_json::json!({ "ok": true, "takeover_completed": verified, "call": c.clone() }))
                        }
                    }
                }),
            );
        let kag_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let kag_addr = kag_listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(kag_listener, mock_kageha).await.unwrap() });

        let yori_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let yori_addr = yori_listener.local_addr().unwrap();
        let public_url = format!("http://{yori_addr}");

        let db = db::open_memory().unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{kag_addr}"), "", "UTC", 2, 2).unwrap();
            conn.execute(
                "UPDATE tenants SET public_url=?1 WHERE id='default'",
                [&public_url],
            )
            .unwrap();
        }
        let mut cfg = Config::from_env();
        cfg.mode = config::Mode::Local;
        cfg.public_url = public_url.clone();
        cfg.twilio = config::TwilioConfig {
            account_sid: Some("AC_TEST".into()),
            auth_token: Some("tw-voice-secret".into()),
            sms_from: Some("+12055550100".into()),
            whatsapp_from: None,
            voice_from: Some("+12055550199".into()),
            api_base: format!("http://{tw_addr}"),
        };
        let (events_tx, _) = tokio::sync::broadcast::channel(16);
        let state = api::AppState {
            db: db.clone(),
            cfg: Arc::new(cfg.clone()),
            queues: Arc::new(router::ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "test-local-token".into(),
            events: events_tx,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
        };
        let app = api::build_router(state);
        tokio::spawn(async move { axum::serve(yori_listener, app).await.unwrap() });

        let client = reqwest::Client::new();
        let auth_res = client
            .post(format!("{public_url}/api/auth/local"))
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap();
        let cookie = auth_res
            .headers()
            .get(reqwest::header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();

        let sign_twilio = |full_url: &str, params: &[(&str, &str)]| -> String {
            let mut sorted: Vec<(&str, &str)> = params.to_vec();
            sorted.sort_by(|a, b| a.0.cmp(b.0));
            let mut payload = full_url.to_string();
            for (k, v) in sorted {
                payload.push_str(k);
                payload.push_str(v);
            }
            let mut mac = Hmac::<Sha1>::new_from_slice(b"tw-voice-secret").unwrap();
            mac.update(payload.as_bytes());
            base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
        };

        // 1. Outbound delegated voice call dials Twilio & returns carrier CallSid receipt
        let started: serde_json::Value = client
            .post(format!("{public_url}/api/desk/voice/calls"))
            .header(reqwest::header::COOKIE, &cookie)
            .json(&serde_json::json!({
                "destination": "+15551230000",
                "purpose": "Confirm hotel late checkout",
                "spending_ceiling_cents": 3000,
                "currency": "USD"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(started["dialed"], true);
        assert_eq!(started["carrier_call_sid"], "CA_live_999");

        // 2. Unsigned Twilio webhook is rejected (401)
        let deleg_url = format!("{public_url}/hooks/twilio/voice/delegated/vcall_live_1?tenant=default");
        let unsigned = client
            .post(&deleg_url)
            .form(&[("CallSid", "CA_live_999")])
            .send()
            .await
            .unwrap();
        assert_eq!(unsigned.status(), 401);

        // 3. Signed initial answer returns barge-in TwiML with AI assistant disclosure
        let init_params = [("CallSid", "CA_live_999")];
        let twiml1 = client
            .post(&deleg_url)
            .header("x-twilio-signature", sign_twilio(&deleg_url, &init_params))
            .form(&init_params)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(twiml1.contains("bargeIn=\"true\""));
        assert!(twiml1.contains("AI assistant"));

        // 4. Private hold state returns <Pause> + <Redirect> hold loop
        call_state.lock().unwrap()["call_status"] = serde_json::json!("on_hold_for_owner");
        let hold_twiml = client
            .post(&deleg_url)
            .header("x-twilio-signature", sign_twilio(&deleg_url, &init_params))
            .form(&init_params)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(hold_twiml.contains("<Pause length=\"6\"/>"));
        assert!(hold_twiml.contains("<Redirect"));

        // 5. Unverified owner phone is rejected fail-closed (403); once verified, takeover initiates
        // Twilio <Dial> transfer WITHOUT falsely asserting carrier-confirmed owner join (`owner_leg_verified: false`).
        let unverified_res = client
            .post(format!("{public_url}/api/desk/voice/calls/vcall_live_1/takeover"))
            .header(reqwest::header::COOKIE, &cookie)
            .json(&serde_json::json!({ "owner_phone": "+15550100550", "owner_leg_verified": true }))
            .send()
            .await
            .unwrap();
        assert_eq!(unverified_res.status(), 403);

        // Generic Desk->Kageha proxy must also block direct POST mutations to voice/calls/*.
        let proxy_bypass = client
            .post(format!("{public_url}/api/desk/kageha/voice/calls/vcall_live_1/takeover"))
            .header(reqwest::header::COOKIE, &cookie)
            .json(&serde_json::json!({ "owner_leg_verified": true }))
            .send()
            .await
            .unwrap();
        assert_eq!(proxy_bypass.status(), 403);

        // Register an active, unexpired verified phone link for +15550100550.
        {
            let now = db::now_ms();
            db.lock().unwrap().execute(
                "INSERT INTO verified_channel_links(id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at)
                 VALUES ('lnk_voice_owner', 'default', 'owner', 'linq', '', '+15550100550', 'Owner Phone', 'active', ?1, ?1)",
                rusqlite::params![now],
            ).unwrap();
        }
        let take: serde_json::Value = client
            .post(format!("{public_url}/api/desk/voice/calls/vcall_live_1/takeover"))
            .header(reqwest::header::COOKIE, &cookie)
            .json(&serde_json::json!({ "owner_phone": "+15550100550", "owner_leg_verified": true }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(take["transfer_initiated"], true);
        assert_eq!(take["carrier_join_verified"], false);
        assert_eq!(take["takeover_completed"], false, "TwiML submission alone must never claim verified owner join");
        assert!(twilio_actions
            .lock()
            .unwrap()
            .iter()
            .any(|l| l.contains("UPDATE:") && l.contains("Dial") && l.contains("15550100550")));

        // 6. Once carrier confirms owner join and silences Yori, delegated webhook emits silent TwiML (NO <Say>)
        {
            let mut c = call_state.lock().unwrap();
            c["yori_silenced"] = serde_json::json!(true);
            c["speaking_authority"] = serde_json::json!("owner");
            c["call_status"] = serde_json::json!("bridged_owner");
        }
        let silent_twiml = client
            .post(&deleg_url)
            .header("x-twilio-signature", sign_twilio(&deleg_url, &init_params))
            .form(&init_params)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!silent_twiml.contains("<Say>"));
        assert!(silent_twiml.contains("<Pause length=\"60\"/>"));

        // 7. Signed status callback translates CallStatus=failed -> audio_dropped in Kageha
        let status_url = format!("{public_url}/hooks/twilio/voice/status/vcall_live_1?tenant=default");
        let status_params = [
            ("CallSid", "CA_live_999"),
            ("CallStatus", "failed"),
            ("SequenceNumber", "3"),
        ];
        let st_res = client
            .post(&status_url)
            .header("x-twilio-signature", sign_twilio(&status_url, &status_params))
            .form(&status_params)
            .send()
            .await
            .unwrap();
        assert_eq!(st_res.status(), 200);
        assert!(events_log.lock().unwrap().iter().any(|e| e == "audio_dropped"));

        // 8. Hangup terminates active Twilio call and marks Kageha call terminated
        let h_res = client
            .post(format!("{public_url}/api/desk/voice/calls/vcall_live_1/hangup"))
            .header(reqwest::header::COOKIE, &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(h_res.status(), 200);
        assert!(twilio_actions
            .lock()
            .unwrap()
            .iter()
            .any(|l| l.contains("UPDATE:Status=completed")));
        assert!(events_log.lock().unwrap().iter().any(|e| e == "terminated"));
    }

    #[tokio::test]
    async fn m5_voice_media_streams_ws_barge_in_and_carrier_verified_owner_leg() {
        use axum::routing::{get, post};
        use base64::Engine as _;
        use futures_util::{SinkExt, StreamExt};
        use hmac::{Hmac, Mac};
        use sha1::Sha1;
        use std::sync::Mutex;
        use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message as WsMsg};

        let twilio_updates = Arc::new(Mutex::new(Vec::<String>::new()));
        let tw_log = twilio_updates.clone();
        let mock_twilio = axum::Router::new().route("/2010-04-01/Accounts/AC_WS/Calls/CA_ws_777.json", post(move |body: String| {
            let log = tw_log.clone();
            async move { log.lock().unwrap().push(body); axum::Json(json!({"sid": "CA_ws_777", "status": "in-progress"})) }
        }));
        let tw_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tw_addr = tw_l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(tw_l, mock_twilio).await.unwrap() });

        let (events_log, takeover_log) = (Arc::new(Mutex::new(Vec::<String>::new())), Arc::new(Mutex::new(Vec::<Value>::new())));
        let call_state = Arc::new(Mutex::new(json!({
            "id": "vcall_ws_1", "destination": "+15559990000", "purpose": "Confirm dental visit",
            "assistant_disclosure": "Hi, I am Yori, an AI assistant.", "call_status": "connected",
            "call_connected_at": 1700000000, "carrier_leg_id": "CA_ws_777", "speaking_authority": "assistant",
            "yori_silenced": false, "agreement_status": "none",
        })));
        let (cs1, ev1, cs2, ev2, cs3, tl1) = (call_state.clone(), events_log.clone(), call_state.clone(), events_log.clone(), call_state.clone(), takeover_log.clone());
        let mock_kageha = axum::Router::new()
            .route("/api/voice/calls/vcall_ws_1", get(move || { let cs = cs1.clone(); async move { axum::Json(json!({"ok": true, "call": cs.lock().unwrap().clone()})) } }))
            .route("/api/voice/calls/vcall_ws_1/event", post(move |axum::Json(b): axum::Json<Value>| {
                let evs = ev1.clone();
                async move { evs.lock().unwrap().push(b["kind"].as_str().unwrap_or("").into()); axum::Json(json!({"ok": true})) }
            }))
            .route("/api/voice/calls/vcall_ws_1/speak", post(|| async { axum::Json(json!({"ok": true})) }))
            .route("/api/voice/calls/vcall_ws_1/transfer-pending", post(move || {
                let (cs, evs) = (cs2.clone(), ev2.clone());
                async move {
                    evs.lock().unwrap().push("transfer_pending".into());
                    let mut c = cs.lock().unwrap();
                    (c["call_status"], c["yori_silenced"], c["speaking_authority"]) = (json!("transfer_pending"), json!(true), json!("transfer_pending"));
                    axum::Json(json!({"ok": true, "call": c.clone()}))
                }
            }))
            .route("/api/voice/calls/vcall_ws_1/takeover", post(move |axum::Json(b): axum::Json<Value>| {
                let (cs, tl) = (cs3.clone(), tl1.clone());
                async move {
                    tl.lock().unwrap().push(b.clone());
                    let ver = b["owner_leg_verified"].as_bool().unwrap_or(false);
                    let mut c = cs.lock().unwrap();
                    if ver { (c["call_status"], c["yori_silenced"], c["speaking_authority"]) = (json!("bridged_owner"), json!(true), json!("owner")); }
                    axum::Json(json!({"ok": true, "takeover_completed": ver, "call": c.clone()}))
                }
            }));
        let kag_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let kag_addr = kag_l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(kag_l, mock_kageha).await.unwrap() });

        let yori_l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let yori_addr = yori_l.local_addr().unwrap();
        let public_url = format!("http://{yori_addr}");
        let db = db::open_memory().unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{kag_addr}"), "", "UTC", 2, 2).unwrap();
            conn.execute("UPDATE tenants SET public_url=?1 WHERE id='default'", [&public_url]).unwrap();
            let now = db::now_ms();
            conn.execute("INSERT INTO verified_channel_links(id,tenant_id,owner_id,channel_id,provider_account,peer_id,display_label,status,verified_at,updated_at) VALUES ('lnk_ws_owner','default','owner','linq','','+15550109999','Owner Phone','active',?1,?1)", rusqlite::params![now]).unwrap();
        }
        let mut cfg = Config::from_env();
        cfg.mode = config::Mode::Local;
        cfg.public_url = public_url.clone();
        cfg.twilio = config::TwilioConfig {
            account_sid: Some("AC_WS".into()), auth_token: Some("ws-twilio-secret".into()),
            sms_from: Some("+12055550100".into()), whatsapp_from: None, voice_from: Some("+12055550199".into()), api_base: format!("http://{tw_addr}"),
        };
        let (events_tx, _) = tokio::sync::broadcast::channel(16);
        let state = api::AppState {
            db: db.clone(), cfg: Arc::new(cfg), queues: Arc::new(router::ChannelQueues::default()),
            http: reqwest::Client::new(), local_bootstrap_token: "tok".into(), events: events_tx,
            tunnel: Arc::new(tunnel::TunnelManager::new()), workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
        };
        tokio::spawn(async move { axum::serve(yori_l, api::build_router(state)).await.unwrap() });

        let sign_twilio = |full_url: &str, params: &[(&str, &str)]| -> String {
            let mut sorted = params.to_vec();
            sorted.sort_by(|a, b| a.0.cmp(b.0));
            let mut p = full_url.to_string();
            for (k, v) in sorted { p.push_str(k); p.push_str(v); }
            let mut mac = Hmac::<Sha1>::new_from_slice(b"ws-twilio-secret").unwrap();
            mac.update(p.as_bytes());
            base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
        };
        let client = reqwest::Client::new();
        let cookie = client.post(format!("{public_url}/api/auth/local")).json(&json!({})).send().await.unwrap()
            .headers().get(reqwest::header::SET_COOKIE).unwrap().to_str().unwrap().split(';').next().unwrap().to_string();

        // 1. Stream-mode TwiML omits query params on <Stream url> and passes tenant/token as <Parameter>.
        let stream_hook = format!("{public_url}/hooks/twilio/voice/delegated/vcall_ws_1?tenant=default&mode=stream");
        let init_p = [("CallSid", "CA_ws_777")];
        let twiml = client.post(&stream_hook).header("x-twilio-signature", sign_twilio(&stream_hook, &init_p)).form(&init_p).send().await.unwrap().text().await.unwrap();
        assert!(twiml.contains("<Connect><Stream url=\"ws://") && !twiml.contains("?tenant=") && twiml.contains("<Parameter name=\"tenant\" value=\"default\"/>"));
        let ts = twiml.find("name=\"token\" value=\"").unwrap() + 20;
        let stream_token = twiml[ts..ts + twiml[ts..].find('"').unwrap()].to_string();

        // 2. Forged WS signature rejected; valid sig + single-use token authenticates; replay closes cleanly!
        let ws_url = format!("ws://{yori_addr}/ws/twilio/media/vcall_ws_1");
        let mut bad_req = ws_url.clone().into_client_request().unwrap();
        bad_req.headers_mut().insert("x-twilio-signature", "forged".parse().unwrap());
        assert!(tokio_tungstenite::connect_async(bad_req).await.is_err());

        let connect_signed = || {
            let mut req = ws_url.clone().into_client_request().unwrap();
            req.headers_mut().insert("x-twilio-signature", sign_twilio(&ws_url, &[]).parse().unwrap());
            tokio_tungstenite::connect_async(req)
        };
        let (mut ws, _) = connect_signed().await.unwrap();
        let start_frame = json!({"event": "start", "streamSid": "MZ_stream_1", "start": {"streamSid": "MZ_stream_1", "callSid": "CA_ws_777", "customParameters": {"token": stream_token, "tenant": "default"}}}).to_string();
        ws.send(WsMsg::Text(start_frame.clone().into())).await.unwrap();
        for _ in 0..40 { if events_log.lock().unwrap().iter().any(|e| e == "connected") { break; } tokio::time::sleep(Duration::from_millis(10)).await; }
        assert!(events_log.lock().unwrap().iter().any(|e| e == "connected"));

        let (mut ws_rep, _) = connect_signed().await.unwrap();
        ws_rep.send(WsMsg::Text(start_frame.into())).await.unwrap();
        assert!(matches!(ws_rep.next().await, None | Some(Ok(WsMsg::Close(_))) | Some(Err(_))));

        // 3. Emit media -> caller loud μ-law audio triggers immediate `clear` + Kageha `barge_in`!
        assert!(api::voice_ws::emit_test_media("default", "vcall_ws_1", "fw=="));
        assert!(ws.next().await.unwrap().unwrap().into_text().unwrap().contains("\"event\":\"media\""));
        assert!(ws.next().await.unwrap().unwrap().into_text().unwrap().contains("\"event\":\"mark\""));
        let loud = base64::engine::general_purpose::STANDARD.encode(vec![0x00u8; 32]);
        ws.send(WsMsg::Text(json!({"event": "media", "sequenceNumber": "2", "media": {"payload": loud}}).to_string().into())).await.unwrap();
        let clr = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(clr.contains("\"event\":\"clear\"") && clr.contains("MZ_stream_1"));
        for _ in 0..40 { if events_log.lock().unwrap().iter().any(|e| e == "barge_in") { break; } tokio::time::sleep(Duration::from_millis(10)).await; }
        assert!(events_log.lock().unwrap().iter().any(|e| e == "barge_in"));

        // 4. Takeover #1 -> clears WS, sets transfer_pending, dials canonical peer_id with opaque attempt ID!
        let post_signed = |url: &str, params: &[(&str, &str)]| {
            client.post(url).header("x-twilio-signature", sign_twilio(url, params)).form(params).send()
        };
        assert_eq!(client.post(format!("{public_url}/api/desk/voice/calls/vcall_ws_1/takeover")).header(reqwest::header::COOKIE, &cookie).json(&json!({"owner_phone": "1 (555) 010-9999"})).send().await.unwrap().status(), 202);
        assert!(ws.next().await.unwrap().unwrap().into_text().unwrap().contains("\"event\":\"clear\""));
        assert!(events_log.lock().unwrap().iter().any(|e| e == "transfer_pending"));

        let extract_cb = |tw_body: &str| {
            let dec = reqwest::Url::parse(&format!("http://x?{tw_body}")).unwrap().query_pairs().find(|(k, _)| k == "Twiml").unwrap().1.to_string();
            let s = dec.find("statusCallback=\"").unwrap() + 16;
            (dec.clone(), dec[s..s + dec[s..].find('"').unwrap()].replace("&amp;", "&"))
        };
        let (dec1, cb1) = extract_cb(&twilio_updates.lock().unwrap().last().cloned().unwrap());
        assert!(dec1.contains(">+15550109999</Number>") && !cb1.contains("5550109999") && cb1.contains("attempt=br_"));

        // 5. Attempt #1 `no-answer` -> owner_leg_verified:false + gated fallback notice; replay MUST 409!
        assert_eq!(post_signed(&cb1, &[("ParentCallSid", "CA_ws_777"), ("CallSid", "CA_child_1"), ("CallStatus", "no-answer"), ("SequenceNumber", "1")]).await.unwrap().status(), 200);
        assert_eq!(takeover_log.lock().unwrap().last().unwrap()["owner_leg_verified"], false);
        assert_eq!(db.lock().unwrap().query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox WHERE dedupe_key LIKE 'voice-takeover-fallback:%'", [], |r| r.get(0)).unwrap(), 1);
        assert_eq!(post_signed(&cb1, &[("ParentCallSid", "CA_ws_777"), ("CallSid", "CA_child_2"), ("CallStatus", "answered"), ("SequenceNumber", "2")]).await.unwrap().status(), 409);

        // 6. Fresh takeover #2 -> owner-leg `answered` verifies owner join -> bridged_owner!
        call_state.lock().unwrap()["call_status"] = json!("connected");
        assert_eq!(client.post(format!("{public_url}/api/desk/voice/calls/vcall_ws_1/takeover")).header(reqwest::header::COOKIE, &cookie).json(&json!({"owner_phone": "+15550109999"})).send().await.unwrap().status(), 202);
        let (_, cb2) = extract_cb(&twilio_updates.lock().unwrap().last().cloned().unwrap());
        assert_eq!(post_signed(&cb2, &[("ParentCallSid", "CA_ws_777"), ("CallSid", "CA_child_2"), ("CallStatus", "answered"), ("SequenceNumber", "2")]).await.unwrap().status(), 200);
        assert_eq!(takeover_log.lock().unwrap().last().unwrap()["owner_leg_verified"], true);
        assert_eq!(call_state.lock().unwrap()["call_status"], "bridged_owner");
    }

    #[tokio::test]
    async fn local_tunnel_bootstrap_token_signin_and_persistence() {
        let tmp = tempfile::tempdir().unwrap();
        let (tok, path) = config::load_or_create_bootstrap_token(tmp.path());
        assert_eq!(tok, config::load_or_create_bootstrap_token(tmp.path()).0);
        assert!(path.unwrap().is_file());

        let db = db::open_memory().unwrap();
        db::ensure_default_tenant(&db.lock().unwrap(), "http://127.0.0.1:1", "", "UTC", 22, 8).unwrap();
        let mut cfg = Config::from_env();
        (cfg.mode, cfg.data_dir) = (config::Mode::Local, tmp.path().to_path_buf());
        let (events, _) = tokio::sync::broadcast::channel(16);
        let state = api::AppState {
            db, cfg: Arc::new(cfg), queues: Arc::new(router::ChannelQueues::default()), http: reqwest::Client::new(),
            local_bootstrap_token: tok.clone(), events, tunnel: Arc::new(tunnel::TunnelManager::new()),
            workers: Arc::new(kageha::WorkerPool::new()), whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
        };
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/api/auth/local", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, api::build_router(state).into_make_service_with_connect_info::<std::net::SocketAddr>()).await.unwrap() });
        let c = reqwest::Client::new();
        let via_tunnel = |body: Value| c.post(&url).header("host", "demo.ngrok-free.dev").header("x-forwarded-for", "203.0.113.55").header("x-forwarded-proto", "https").json(&body).send();
        assert_eq!(via_tunnel(json!({})).await.unwrap().status(), StatusCode::FORBIDDEN);
        assert_eq!(via_tunnel(json!({"token": "wrong-token"})).await.unwrap().status(), StatusCode::UNAUTHORIZED);
        let ok_remote = via_tunnel(json!({"token": format!("  {tok}\n")})).await.unwrap();
        assert_eq!(ok_remote.status(), StatusCode::OK);
        let sc = ok_remote.headers().get(reqwest::header::SET_COOKIE).unwrap().to_str().unwrap();
        assert!(sc.contains("yori_session=") && sc.contains("Secure"));
        let ok_local = c.post(&url).json(&json!({})).send().await.unwrap();
        assert!(ok_local.status() == StatusCode::OK && ok_local.headers().contains_key(reqwest::header::SET_COOKIE));
    }

    #[tokio::test]
    async fn phase3_managed_worker_spawn_isolation_suspend_and_teardown() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let mock_bin = tmp.path().join("mock-kageha-loop");
        // Lightweight real child-process worker implementing Kageha's serve contract:
        // binds 127.0.0.1:0, verifies KAGEHA_CREDENTIAL_KEY_FILE (32 bytes, 0600), strict env isolation,
        // writes ready file, and serves /api/meta gated by its tenant-unique KAGEHA_SERVER_TOKEN.
        let script = r#"#!/usr/bin/env python3
import http.server, json, os, socketserver, sys
key_file = os.environ.get("KAGEHA_CREDENTIAL_KEY_FILE", "")
assert key_file and len(open(key_file, "rb").read()) == 32, "missing 32-byte vault.key"
assert (os.stat(key_file).st_mode & 0o077) == 0, "vault.key must be 0600"
assert os.environ.get("KAGEHA_MANAGED_MODE") == "1", "missing KAGEHA_MANAGED_MODE=1"
assert os.environ.get("YORI_ADMIN_TOKEN") is None, "host YORI_ADMIN_TOKEN leaked into worker!"
assert os.environ.get("YORI_AUTH_SECRET") is None, "host YORI_AUTH_SECRET leaked into worker!"
assert os.environ.get("YORI_GATEWAY_TOKEN", "").startswith("yori_gw_"), "missing private YORI_GATEWAY_TOKEN"
token = os.environ.get("KAGEHA_SERVER_TOKEN", "")
ready_file = os.environ["KAGEHA_LOCAL_READY_FILE"]
state_dir = sys.argv[3]
class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def do_GET(self):
        if self.headers.get("Authorization") != f"Bearer {token}":
            self.send_response(401); self.end_headers(); return
        body = json.dumps({"ok": True, "brand": "kageha", "state_dir": state_dir, "home": os.environ.get("HOME")}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)
httpd = socketserver.TCPServer(("127.0.0.1", 0), Handler)
port = httpd.server_address[1]
with open(ready_file, "w") as f:
    f.write(f"http://127.0.0.1:{port}\n")
httpd.serve_forever()
"#;
        std::fs::write(&mock_bin, script).unwrap();
        std::fs::set_permissions(&mock_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let db = db::open_memory().unwrap();
        let (inv_a, inv_b, tid_a, tid_b) = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 22, 8).unwrap();
            let now = db::now_ms();
            // Create two managed tenants without pre-running external URLs so Hub spawns isolated workers!
            conn.execute(
                "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
                 VALUES ('ten_alpha', 'alpha', '', '', 'UTC', 22, 8, ?1),
                        ('ten_beta',  'beta',  '', '', 'UTC', 22, 8, ?1)",
                [now],
            )
            .unwrap();
            let ia = auth::create_invite(&conn, "ten_alpha", 600_000).unwrap();
            let ib = auth::create_invite(&conn, "ten_beta", 600_000).unwrap();
            (ia, ib, "ten_alpha".to_string(), "ten_beta".to_string())
        };

        let mut cfg = Config::from_env();
        cfg.mode = config::Mode::Hub;
        cfg.admin_token = Some("hub-admin-secret".into());
        cfg.data_dir = tmp.path().join("hub-data");
        cfg.kageha_bin = Some(mock_bin);
        cfg.kageha_resource_dir = None;

        let workers = Arc::new(kageha::WorkerPool::new());
        let (events_tx, _) = tokio::sync::broadcast::channel(16);
        let state = api::AppState {
            db: db.clone(),
            cfg: Arc::new(cfg),
            queues: Arc::new(router::ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "hub-tok".into(),
            events: events_tx,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
            workers: workers.clone(),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        tokio::spawn(async move { axum::serve(listener, api::build_router(state)).await.unwrap() });

        let client = reqwest::Client::new();
        // 1. Provision both tenants -> each gets an isolated worker, distinct port, unique token, and 0600 vault.key
        let res_a: serde_json::Value = client
            .post(format!("{base}/api/hub/provision/redeem"))
            .json(&serde_json::json!({ "code": inv_a, "redeemer_id": "alice" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let res_b: serde_json::Value = client
            .post(format!("{base}/api/hub/provision/redeem"))
            .json(&serde_json::json!({ "code": inv_b, "redeemer_id": "bob" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(res_a["ok"], true, "alpha provision failed: {res_a}");
        assert_eq!(res_b["ok"], true, "beta provision failed: {res_b}");
        assert_eq!(res_a["worker_spawned"], true);
        assert_eq!(res_b["worker_spawned"], true);
        assert!(res_a.get("kageha_url").is_none(), "internal worker URL must stay private");
        assert!(res_a.get("gateway_token").is_none(), "gateway_token must stay private");
        let url_a = db::get_tenant(&db.lock().unwrap(), &tid_a).unwrap().unwrap().kageha_url;
        let url_b = db::get_tenant(&db.lock().unwrap(), &tid_b).unwrap().unwrap().kageha_url;
        assert_ne!(url_a, url_b);

        // Verify unified /api/auth/invite provisions a managed 'provisioning' tenant created without kageha_url
        // and issues an owner session cookie ONLY after activation succeeds.
        let t_gamma: serde_json::Value = client
            .post(format!("{base}/api/hub/tenants"))
            .bearer_auth("hub-admin-secret")
            .json(&serde_json::json!({ "slug": "gamma" }))
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(t_gamma["status"], "provisioning");
        let inv_gamma = t_gamma["invite_code"].as_str().unwrap().to_string();
        let auth_res = client.post(format!("{base}/api/auth/invite")).json(&json!({"code": inv_gamma})).send().await.unwrap();
        assert_eq!(auth_res.status(), StatusCode::OK);
        let gamma_cookie = auth_res.headers().get(reqwest::header::SET_COOKIE).unwrap().to_str().unwrap().split(';').next().unwrap().to_string();
        assert_eq!(client.post(format!("{base}/api/auth/invite")).json(&json!({"code": inv_gamma})).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
        let tid_gamma = t_gamma["tenant_id"].as_str().unwrap().to_string();
        assert_eq!(db::get_tenant(&db.lock().unwrap(), &tid_gamma).unwrap().unwrap().status, "active");
        assert_eq!(client.get(format!("{base}/api/desk/overview")).header(reqwest::header::COOKIE, &gamma_cookie).send().await.unwrap().status(), StatusCode::OK);
        let _ = client.post(format!("{base}/api/hub/tenants/{tid_gamma}/teardown")).bearer_auth("hub-admin-secret").send().await.unwrap();
        assert_eq!(client.get(format!("{base}/api/desk/overview")).header(reqwest::header::COOKIE, &gamma_cookie).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);

        // Verify isolated 0600 vault.key files exist in separate per-tenant directories
        let dir_a = tmp.path().join("hub-data/tenants/ten_alpha/vault.key");
        let dir_b = tmp.path().join("hub-data/tenants/ten_beta/vault.key");
        assert_eq!(std::fs::read(&dir_a).unwrap().len(), 32);
        assert_eq!(std::fs::read(&dir_b).unwrap().len(), 32);
        assert_ne!(std::fs::read(&dir_a).unwrap(), std::fs::read(&dir_b).unwrap());

        // 2. Admin GET /api/hub/workers lists both running workers (and rejects unauthorized requests)
        let unauth = client.get(format!("{base}/api/hub/workers")).send().await.unwrap();
        assert_eq!(unauth.status(), 401);
        let list: serde_json::Value = client
            .get(format!("{base}/api/hub/workers"))
            .bearer_auth("hub-admin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list["workers"].as_array().unwrap().len(), 2);

        // 3. Suspend alpha stops alpha's worker while leaving beta's worker running
        let susp: serde_json::Value = client
            .post(format!("{base}/api/hub/tenants/{tid_a}/suspend"))
            .bearer_auth("hub-admin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(susp["worker_stopped"], true);
        let list2: serde_json::Value = client
            .get(format!("{base}/api/hub/workers"))
            .bearer_auth("hub-admin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list2["workers"].as_array().unwrap().len(), 1);
        assert_eq!(list2["workers"][0]["tenant_id"], tid_b);

        // 4. Teardown beta stops beta's worker cleanly
        let td: serde_json::Value = client
            .post(format!("{base}/api/hub/tenants/{tid_b}/teardown"))
            .bearer_auth("hub-admin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(td["worker_stopped"], true);
        assert_eq!(td["status"], "teardown");

        workers.shutdown_all().await;
    }

    #[tokio::test]
    async fn no_model_error_resets_working_thread_and_returns_friendly_hint() {
        let mock_kageha = axum::Router::new()
            .route("/api/sessions", post(|| async { axum::Json(json!({"session_id": "sess_nomodel"})) }))
            .route("/api/permissions", post(|| async { axum::Json(json!({"ok": true})) }))
            .route(
                "/api/chat/stream",
                post(|| async {
                    (
                        StatusCode::BAD_REQUEST,
                        axum::Json(json!({"error": "Configure a ready model or select a default model"})),
                    )
                }),
            );
        let kl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let kurl = format!("http://{}", kl.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(kl, mock_kageha).await;
        });

        let tmp = tempfile::tempdir().unwrap();
        let db = db::open(&tmp.path().join("yori.sqlite")).unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kurl, "", "UTC", 22, 8).unwrap();
        }
        let mut cfg = Config::from_env();
        cfg.data_dir = tmp.path().to_path_buf();
        cfg.kageha_url = Some(kurl);
        let queues = Arc::new(ChannelQueues::default());
        let msg = channels::InboundMessage {
            tenant_id: db::DEFAULT_TENANT.into(),
            channel_id: "desk".into(),
            peer_id: "owner".into(),
            text: "Hello Yori".into(),
            external_msg_id: Some("desk-nomodel-1".into()),
            reply_to_external_id: None,
            media: vec![],
            received_at: db::now_ms(),
            provider_account: String::new(),
            sender_id: Some("owner".into()),
            conversation_kind: "private".into(),
        };

        let err = router::handle_inbound(db.clone(), Arc::new(cfg), queues, msg)
            .await
            .unwrap_err();
        assert!(
            err.contains("Settings -> AI Models"),
            "expected friendly AI model setup hint, got: {err}"
        );
        let conn = db.lock().unwrap();
        let threads = db::list_threads_for_tenant(&conn, db::DEFAULT_TENANT, 5).unwrap();
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].state, "active");
    }

    #[tokio::test]
    async fn continue_forwards_to_kageha_when_no_paginated_text_pending() {
        let mock_kageha = axum::Router::new()
            .route(
                "/api/sessions",
                post(|| async { axum::Json(json!({"session_id": "sess_cont"})) }),
            )
            .route(
                "/api/permissions",
                post(|| async { axum::Json(json!({"ok": true})) }),
            )
            .route(
                "/api/chat/stream",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    let msg = body["message"].as_str().unwrap_or("");
                    axum::Json(json!({"answer": format!("Resumed with: {msg}")}))
                }),
            );
        let kl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let kurl = format!("http://{}", kl.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(kl, mock_kageha).await;
        });

        let tmp = tempfile::tempdir().unwrap();
        let db = db::open(&tmp.path().join("yori.sqlite")).unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kurl, "", "UTC", 22, 8).unwrap();
            db::create_thread(
                &conn,
                db::DEFAULT_TENANT,
                "desk",
                "owner",
                "sess_cont",
                "AMD job",
            )
            .unwrap();
        }
        let mut cfg = Config::from_env();
        cfg.data_dir = tmp.path().to_path_buf();
        cfg.kageha_url = Some(kurl);
        let queues = Arc::new(ChannelQueues::default());

        let mk = |text: &str, id: &str| channels::InboundMessage {
            tenant_id: db::DEFAULT_TENANT.into(),
            channel_id: "desk".into(),
            peer_id: "owner".into(),
            text: text.into(),
            external_msg_id: Some(id.into()),
            reply_to_external_id: None,
            media: vec![],
            received_at: db::now_ms(),
            provider_account: String::new(),
            sender_id: Some("owner".into()),
            conversation_kind: "private".into(),
        };

        let more_reply = router::handle_inbound(
            db.clone(),
            Arc::new(cfg.clone()),
            queues.clone(),
            mk("more", "m-1"),
        )
        .await
        .unwrap();
        assert!(more_reply.contains("no more text pending"));

        let cont_reply =
            router::handle_inbound(db, Arc::new(cfg), queues, mk("Continue", "m-2"))
                .await
                .unwrap();
        assert_eq!(cont_reply, "Resumed with: Continue");
    }

    #[tokio::test]
    async fn dedicated_email_channel_verify_and_threaded_reply() {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};
        use std::sync::Mutex;

        let sent_emails: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let sent_c = sent_emails.clone();
        let mail_app = Router::new().route(
            "/emails",
            post(move |Json(body): Json<Value>| {
                let sent_c = sent_c.clone();
                async move {
                    sent_c.lock().unwrap().push(body);
                    Json(json!({ "id": "re_email_receipt_001" }))
                }
            }),
        );
        let mail_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mail_addr = mail_listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(mail_listener, mail_app).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config::Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.auth_secret = "test-email-secret".into();
        let cfg = Arc::new(cfg);
        let db = db::open(&cfg.db_path()).unwrap();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 22, 8).unwrap();
        }
        let (events, _) = tokio::sync::broadcast::channel(32);
        let state = api::AppState {
            db: db.clone(),
            cfg: cfg.clone(),
            queues: Arc::new(router::ChannelQueues::default()),
            http: reqwest::Client::new(),
            local_bootstrap_token: "boot-email-tok".into(),
            events,
            tunnel: Arc::new(tunnel::TunnelManager::new()),
            workers: Arc::new(kageha::WorkerPool::new()),
            whatsapp: Arc::new(channels::whatsapp_qr::WhatsappSidecarManager::new()),
        };
        let app = api::build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let base = format!("http://{addr}");
        let client = reqwest::Client::new();

        let saved: Value = client
            .put(format!("{base}/api/desk/channels/email"))
            .bearer_auth("boot-email-tok")
            .json(&json!({
                "enabled": true,
                "provider": "resend",
                "agent_email": "yori@myagent.test",
                "api_key": "re_test_key",
                "webhook_secret": "wh_email_sec",
                "api_base": format!("http://{mail_addr}"),
                "poll": false
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(saved["configured"], true);
        assert_eq!(saved["agent_email"], "yori@myagent.test");

        let chal: Value = client
            .post(format!("{base}/api/desk/links/challenge"))
            .bearer_auth("boot-email-tok")
            .json(&json!({
                "channel_id": "email",
                "provider_account": "yori@myagent.test",
                "peer_id": "owner@myagent.test",
                "conversation_kind": "private"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let code = chal["code"].as_str().unwrap();

        let unauth = client
            .post(format!("{base}/hooks/email"))
            .json(&json!({ "from": "owner@myagent.test", "to": "yori@myagent.test", "subject": format!("verify {code}") }))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), 401);

        let ok_hook = client
            .post(format!("{base}/hooks/email"))
            .header("x-yori-email-secret", "wh_email_sec")
            .json(&json!({
                "from": "Owner <owner@myagent.test>",
                "to": "yori@myagent.test",
                "subject": format!("verify {code}"),
                "text": "verifying my email",
                "message_id": "<verify-msg-1@myagent.test>"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(ok_hook.status(), 200);

        tokio::time::sleep(Duration::from_millis(300)).await;
        let outbox_row = {
            let conn = db.lock().unwrap();
            let links = db::list_verified_links(&conn, db::DEFAULT_TENANT).unwrap();
            assert!(links.iter().any(|l| l.channel_id == "email" && l.peer_id == "owner@myagent.test" && l.status == "active"));
            outbound_gate::claim_due_outbox_with_cap(&conn, Some("email"), None, 5, 10)
                .unwrap()
                .into_iter()
                .next()
                .expect("expected email verify_reply outbox row")
        };

        let outcome = channels::dispatch_claimed_row(&client, &db, &cfg, &outbox_row).await;
        assert!(matches!(outcome, channels::DispatchOutcome::Accepted(Some(ref r)) if r == "re_email_receipt_001"));
        let sent = sent_emails.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["from"], "yori@myagent.test");
        assert_eq!(sent[0]["to"][0], "owner@myagent.test");
    }

    #[tokio::test]
    async fn p1_six_channel_adapter_contract_matrix() {
        let db = db::open_memory().unwrap();
        db::ensure_default_tenant(&db.lock().unwrap(), "http://127.0.0.1:1", "tok", "America/Toronto", 22, 8).unwrap();

        let linq_msg = match channels::linq::parse_webhook(&json!({
            "event_type": "message.received",
            "data": { "id": "linq-evt-100", "chat_id": "chat-linq-1", "from": "+15551112222", "to": "+12055550100",
                "reply_to": { "message_id": "linq-prev-99" }, "parts": [{ "type": "text", "value": "status" }] }
        }), "default", &["+15551112222".into()]) {
            channels::linq::LinqWebhookOutcome::Accepted(m) => m,
            other => panic!("expected Linq Accepted, got {other:?}"),
        };
        assert_eq!(linq_msg.reply_to_external_id.as_deref(), Some("linq-prev-99"));

        let tg_msg = channels::telegram::parse_update(&json!({
            "update_id": 5001,
            "message": { "message_id": 55, "from": { "id": 888 }, "chat": { "id": 888, "type": "private" },
                "reply_to_message": { "message_id": 54 }, "voice": { "file_id": "tg_v_1", "mime_type": "audio/ogg", "duration": 7 } }
        }), "default", &[]).unwrap();
        assert_eq!((tg_msg.reply_to_external_id.as_deref(), tg_msg.media[0]["kind"].as_str()), (Some("54"), Some("audio")));

        let tw_form: std::collections::HashMap<String, String> = [("MessageSid", "SM_CONTRACT_1"), ("From", "+15553334444"), ("To", "+15559990000"), ("Body", "reminders")]
            .into_iter().map(|(k, v)| (k.into(), v.into())).collect();
        let tw_msg = channels::twilio::parse_inbound_form(&tw_form, "default", false).unwrap();
        let wa_msg = channels::whatsapp_qr::parse_webhook(&json!({"id": "wa-msg-1", "from": "15557778888@s.whatsapp.net", "text": "status", "reply_to_id": "wa-prev-0"}), "default").unwrap();
        let em_ok = channels::email::parse_webhook(&json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "status", "message_id": "<m1@ex>", "dkim": "pass"}), "default", "yori@example.com").unwrap();
        assert!(channels::email::parse_webhook(&json!({"from": "owner@example.com", "to": "yori@example.com", "subject": "status", "dkim": "fail"}), "default", "yori@example.com").is_none());
        let desk_msg = channels::InboundMessage {
            tenant_id: "default".into(), channel_id: "desk".into(), peer_id: "owner".into(), text: "status".into(),
            external_msg_id: Some("desk-send-contract-1".into()), reply_to_external_id: None, media: vec![],
            received_at: db::now_ms(), provider_account: String::new(), sender_id: Some("owner".into()), conversation_kind: "private".into(),
        };

        let conn = db.lock().unwrap();
        for msg in [&linq_msg, &tg_msg, &tw_msg, &wa_msg, &em_ok, &desk_msg] {
            let rec = || db::record_inbound_request(&conn, &msg.tenant_id, &msg.channel_id, &msg.provider_account, &msg.peer_id, msg.external_msg_id.as_deref(), &msg.text, &msg.media, msg.reply_to_external_id.as_deref(), db::now_ms()).unwrap();
            assert!(matches!(rec(), db::IntakeOutcome::Created(_)), "expected Created for {}", msg.channel_id);
            assert!(matches!(rec(), db::IntakeOutcome::Duplicate(_)), "expected Duplicate for {}", msg.channel_id);
        }
        let long_text = (1..=30).map(|i| format!("Line {i}: Important update for your upcoming trip.")).collect::<Vec<_>>().join("\n");
        let rendered = renderer::render_for_phone(&long_text);
        assert!(!rendered.chunks.is_empty() && rendered.chunks.iter().all(|c| c.len() <= 1450));
    }
}
