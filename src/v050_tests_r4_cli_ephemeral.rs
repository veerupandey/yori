use crate::cli;
use crate::config::Config;
use crate::db::{self, DEFAULT_TENANT};
use crate::integration_tests::{spawn_router, spawn_yori};
use crate::router::ChannelQueues;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Mutex as AsyncMutex;

static ENV_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

struct EnvGuard {
    saved: Vec<(&'static str, Option<std::ffi::OsString>)>,
}

impl EnvGuard {
    fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
        let mut saved = Vec::with_capacity(vars.len());
        for &(key, val) in vars {
            saved.push((key, std::env::var_os(key)));
            match val {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
        Self { saved }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, prev) in self.saved.drain(..).rev() {
            match prev {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }
}

fn seed_import_tree(root: &Path) {
    std::fs::write(
        root.join("SOUL.md"),
        "Concise and direct.\nAPI_KEY: dGhpcyBpcyBhIHNlY3JldA==\n",
    )
    .unwrap();
    std::fs::write(
        root.join("USER.md"),
        "Lives in Seattle.\nToken: `yori_cap_1234567890`\n",
    )
    .unwrap();
    std::fs::write(
        root.join("MEMORY.md"),
        "- Likes espresso.\nAuthorization: Bearer topsecret123456\n",
    )
    .unwrap();
    std::fs::create_dir_all(root.join("skills/demo")).unwrap();
    std::fs::write(
        root.join("skills/demo/SKILL.md"),
        "# Demo Skill\nUse `sk-proj-1234567890abcdef` carefully.\n",
    )
    .unwrap();
    std::fs::create_dir_all(root.join("recipes")).unwrap();
    std::fs::write(
        root.join("recipes/deploy.yaml"),
        "title: Deploy Helper\ndescription: Deploy safely\ninstructions: |\n  Step 1: init\n  API_KEY: dGhpcyBpcyBhIHNlY3JldA==\n  Step 2: done\nprompt: Run deploy\n",
    )
    .unwrap();
    std::fs::write(
        root.join("recipes/triage.json"),
        json!({
            "title": "Triage Helper",
            "description": "Triage inbox",
            "instructions": "Check priority",
            "prompt": "List top 3"
        })
        .to_string(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root, root.join("loop_back")).unwrap();
        std::os::unix::fs::symlink(root.join("SOUL.md"), root.join("USER_SYMLINK.md")).unwrap();
        std::fs::create_dir_all(root.join("memory")).unwrap();
        std::os::unix::fs::symlink(root.join("SOUL.md"), root.join("memory/escape.md")).unwrap();
    }
}

async fn upload_desk_file(
    client: &reqwest::Client,
    addr: std::net::SocketAddr,
    boot: &str,
    ephemeral: bool,
    filename: &str,
    mime: &str,
    bytes: &[u8],
) -> (StatusCode, Value) {
    let url = if ephemeral {
        format!("http://{addr}/api/desk/files?ephemeral=1")
    } else {
        format!("http://{addr}/api/desk/files")
    };
    let part = reqwest::multipart::Part::bytes(bytes.to_vec())
        .file_name(filename.to_string())
        .mime_str(mime)
        .unwrap();
    let form = reqwest::multipart::Form::new().part("file", part);
    let resp = client
        .post(url)
        .bearer_auth(boot)
        .multipart(form)
        .send()
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.json::<Value>().await.unwrap();
    (status, body)
}

#[test]
fn import_secret_redactor_covers_tokens_base64_bearer_pems_and_yaml_indentation() {
    let sample = concat!(
        "Owner notes start.\n",
        "Never commit `sk-proj-1234567890abcdef` or `ghp_1234567890abcdef`.\n",
        "capture=yori_cap_abcdefgh1234\n",
        "gateway: \"yori_gw_abcdefgh1234\"\n",
        "API_KEY: dGhpcyBpcyBhIHNlY3JldA==\n",
        "Authorization: Bearer super_secret_token_99\n",
        "-----BEGIN PRIVATE KEY-----MIIEvQIBADANBgkqhkiG-----END PRIVATE KEY-----\n",
        "-----BEGIN EC PRIVATE KEY-----\n",
        "MHcCAQEEII1234567890abcdef\n",
        "MHcCAQEEIIfedcba0987654321\n",
        "-----END EC PRIVATE KEY-----\n",
        "Safe line after PEM.\n",
        "instructions: |\n",
        "  Step 1: prepare\n",
        "  API_KEY: dGhpcyBpcyBhIHNlY3JldA==\n",
        "    Authorization: Bearer indented_secret_token_123\n",
        "  -----BEGIN PRIVATE KEY-----\n",
        "  MIIEvQIBADANBgkqhkiG\n",
        "  -----END PRIVATE KEY-----\n",
        "  Step 2: verify\n",
        "API_KEY: $OPENAI_API_KEY\n",
        "API_KEY: {{vault_key}}\n",
        "API_KEY: changeme\n",
    );

    let (clean, warns) = cli::strip_secret_lines("recipes/deploy.yaml", sample);

    for secret in [
        "sk-proj-",
        "ghp_123456",
        "yori_cap_abcdefgh",
        "yori_gw_abcdefgh",
        "dGhpcyBpcyBhIHNlY3JldA==",
        "super_secret_token_99",
        "indented_secret_token_123",
        "BEGIN PRIVATE KEY",
        "BEGIN EC PRIVATE KEY",
        "MHcCAQEEII",
        "MIIEvQIBADANBgkqhkiG",
    ] {
        assert!(!clean.contains(secret), "secret leaked in redacted output: {secret}\n{clean}");
    }

    for preserved in [
        "Owner notes start.",
        "Safe line after PEM.",
        "instructions: |",
        "  Step 1: prepare",
        "  [REDACTED by yori import]",
        "    [REDACTED by yori import]",
        "  Step 2: verify",
        "API_KEY: $OPENAI_API_KEY",
        "API_KEY: {{vault_key}}",
        "API_KEY: changeme",
    ] {
        assert!(clean.contains(preserved), "expected preserved content `{preserved}` in:\n{clean}");
    }

    assert_eq!(warns.len(), 10, "warns: {warns:?}");
}

#[tokio::test]
async fn import_dry_run_handles_openclaw_goose_and_symlink_loop_with_zero_http_mutations() {
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_c = hits.clone();
    let mock = Router::new().fallback(move || {
        let h = hits_c.clone();
        async move {
            h.fetch_add(1, Ordering::SeqCst);
            StatusCode::INTERNAL_SERVER_ERROR
        }
    });
    let mock_addr = spawn_router(mock).await;

    let data_dir = tempfile::tempdir().unwrap();
    let src_dir = tempfile::tempdir().unwrap();
    seed_import_tree(src_dir.path());

    let mut cfg = Config::from_env();
    cfg.data_dir = data_dir.path().to_path_buf();
    cfg.kageha_url = Some(format!("http://{mock_addr}"));
    cfg.kageha_token = Some("k-dry-tok".into());

    let src_str = src_dir.path().to_string_lossy().into_owned();
    cli::run_import_with_cfg(&["openclaw".into(), src_str.clone(), "--dry-run".into()], &cfg)
        .await
        .expect("openclaw dry-run must skip symlink loop cleanly");
    cli::run_import_with_cfg(&["goose".into(), src_str, "--dry-run".into()], &cfg)
        .await
        .expect("goose dry-run must skip symlink loop cleanly");

    assert_eq!(hits.load(Ordering::SeqCst), 0, "--dry-run MUST make zero HTTP calls");

    let missing = src_dir.path().join("does-not-exist").to_string_lossy().into_owned();
    assert!(cli::run_import_with_cfg(&["openclaw".into(), missing, "--dry-run".into()], &cfg).await.is_err());
}

#[tokio::test]
async fn import_pure_http_apply_openclaw_and_goose_preserves_profile_uses_cas_and_stages_disabled_skills() {
    let profile_puts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let memory_puts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let skill_posts = Arc::new(Mutex::new(Vec::<Value>::new()));

    let (pp, mp, sp) = (profile_puts.clone(), memory_puts.clone(), skill_posts.clone());
    let mock = Router::new()
        .route(
            "/api/owner-profile",
            get(|| async {
                Json(json!({
                    "profile": {
                        "name": "Alice",
                        "timezone": "America/Los_Angeles",
                        "notes": "Prefers morning briefings.",
                        "revision": 4
                    }
                }))
            })
            .put(move |Json(body): Json<Value>| {
                let pp = pp.clone();
                async move {
                    pp.lock().unwrap().push(body);
                    Json(json!({"ok": true}))
                }
            }),
        )
        .route(
            "/api/continuity/memory",
            get(|| async {
                Json(json!({
                    "global_memory": "- Existing preference\n",
                    "global_revision": "rev_12"
                }))
            })
            .put(move |Json(body): Json<Value>| {
                let mp = mp.clone();
                async move {
                    mp.lock().unwrap().push(body);
                    Json(json!({"ok": true, "global_revision": "rev_13"}))
                }
            }),
        )
        .route(
            "/api/extensions/skills",
            post(move |Json(body): Json<Value>| {
                let sp = sp.clone();
                async move {
                    sp.lock().unwrap().push(body);
                    (StatusCode::CREATED, Json(json!({"ok": true})))
                }
            }),
        );
    let mock_addr = spawn_router(mock).await;

    let data_dir = tempfile::tempdir().unwrap();
    let src_dir = tempfile::tempdir().unwrap();
    seed_import_tree(src_dir.path());

    let mut cfg = Config::from_env();
    cfg.data_dir = data_dir.path().to_path_buf();
    cfg.kageha_url = Some(format!("http://{mock_addr}"));
    cfg.kageha_token = Some("k-apply-tok".into());

    let src_str = src_dir.path().to_string_lossy().into_owned();
    cli::run_import_with_cfg(&["openclaw".into(), src_str.clone()], &cfg).await.unwrap();

    {
        let puts = profile_puts.lock().unwrap();
        assert_eq!(puts.len(), 1);
        assert_eq!(puts[0]["name"], "Alice");
        assert_eq!(puts[0]["timezone"], "America/Los_Angeles");
        assert_eq!(puts[0]["revision"], 5);
        assert_eq!(puts[0]["expected_revision"], 4);
        let notes = puts[0]["notes"].as_str().unwrap();
        assert!(notes.contains("Prefers morning briefings."));
        assert!(notes.contains("Concise and direct."));
        assert!(notes.contains("Lives in Seattle."));
        assert!(notes.contains("[REDACTED by yori import]"));
        assert!(!notes.contains("dGhpcyBpcyBhIHNlY3JldA=="));
        assert!(!notes.contains("yori_cap_1234567890"));
    }

    {
        let mems = memory_puts.lock().unwrap();
        assert_eq!(mems.len(), 1);
        assert_eq!(mems[0]["scope"], "global");
        assert_eq!(mems[0]["expected_revision"], "rev_12");
        let content = mems[0]["content"].as_str().unwrap();
        assert!(content.starts_with("- Existing preference"));
        assert!(content.contains("- Likes espresso."));
        assert!(content.contains("[REDACTED by yori import]"));
        assert!(!content.contains("topsecret123456"));
    }

    cli::run_import_with_cfg(&["goose".into(), src_str], &cfg).await.unwrap();

    let skills = skill_posts.lock().unwrap();
    assert_eq!(skills.len(), 3);
    assert_eq!(skills[0]["name"], "demo");
    assert_eq!(skills[0]["action"], "save");
    assert_eq!(skills[0]["archived"], true);
    assert_eq!(skills[0]["enabled"], false);
    assert_eq!(skills[0]["trust_origin"], "imported:openclaw");
    assert!(!skills[0]["content"].as_str().unwrap().contains("sk-proj-"));

    let deploy = skills.iter().find(|s| s["name"] == "Deploy Helper").expect("yaml recipe staged");
    assert_eq!(deploy["archived"], true);
    assert_eq!(deploy["enabled"], false);
    assert_eq!(deploy["trust_origin"], "imported:goose");
    let deploy_content = deploy["content"].as_str().unwrap();
    assert!(deploy_content.contains("Step 1: init"));
    assert!(deploy_content.contains("[REDACTED by yori import]"));
    assert!(deploy_content.contains("Step 2: done"));
    assert!(!deploy_content.contains("dGhpcyBpcyBhIHNlY3JldA=="));

    let triage = skills.iter().find(|s| s["name"] == "Triage Helper").expect("json recipe staged");
    assert_eq!(triage["archived"], true);
    assert_eq!(triage["enabled"], false);
    assert_eq!(triage["trust_origin"], "imported:goose");
    assert!(triage["content"].as_str().unwrap().contains("Check priority"));
}

#[tokio::test]
async fn import_memory_cas_conflict_and_file_cap_safety() {
    let mem_put_calls = Arc::new(AtomicUsize::new(0));
    let skill_calls = Arc::new(AtomicUsize::new(0));
    let (mpc, sc) = (mem_put_calls.clone(), skill_calls.clone());
    let mock = Router::new()
        .route(
            "/api/continuity/memory",
            get(|| async { Json(json!({"global_memory": "- Base\n", "global_revision": "rev_1"})) }).put(
                move |Json(body): Json<Value>| {
                    let mpc = mpc.clone();
                    async move {
                        assert_eq!(body["expected_revision"], "rev_1");
                        mpc.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::CONFLICT, Json(json!({"error": "revision mismatch"})))
                    }
                },
            ),
        )
        .route(
            "/api/extensions/skills",
            post(move || {
                let sc = sc.clone();
                async move {
                    sc.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"ok": true}))
                }
            }),
        );
    let mock_addr = spawn_router(mock).await;

    let data_dir = tempfile::tempdir().unwrap();
    let dir_conflict = tempfile::tempdir().unwrap();
    std::fs::write(dir_conflict.path().join("MEMORY.md"), "- New note\n").unwrap();

    let dir_cap = tempfile::tempdir().unwrap();
    for i in 0..55 {
        let sk_dir = dir_cap.path().join(format!("skills/sk_{i:02}"));
        std::fs::create_dir_all(&sk_dir).unwrap();
        std::fs::write(sk_dir.join("SKILL.md"), format!("# Skill {i}\nBody {i}\n")).unwrap();
    }

    let mut cfg = Config::from_env();
    cfg.data_dir = data_dir.path().to_path_buf();
    cfg.kageha_url = Some(format!("http://{mock_addr}"));
    cfg.kageha_token = Some("k-cas-tok".into());

    cli::run_import_with_cfg(&["openclaw".into(), dir_conflict.path().to_string_lossy().into_owned()], &cfg)
        .await
        .expect("409 Conflict on memory CAS must be handled cleanly");
    assert_eq!(mem_put_calls.load(Ordering::SeqCst), 1, "must NOT retry blind overwrite on 409");

    cli::run_import_with_cfg(&["openclaw".into(), dir_cap.path().to_string_lossy().into_owned()], &cfg)
        .await
        .unwrap();
    assert_eq!(skill_calls.load(Ordering::SeqCst), 50, "import must enforce 50-file cap");
}

#[tokio::test]
async fn import_aborts_if_owner_profile_read_fails() {
    let put_calls = Arc::new(AtomicUsize::new(0));
    let pc = put_calls.clone();
    let mock = Router::new().route(
        "/api/owner-profile",
        get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "db down"}))) }).put(move || {
            let pc = pc.clone();
            async move {
                pc.fetch_add(1, Ordering::SeqCst);
                Json(json!({"ok": true}))
            }
        }),
    );
    let mock_addr = spawn_router(mock).await;

    let data_dir = tempfile::tempdir().unwrap();
    let src_dir = tempfile::tempdir().unwrap();
    std::fs::write(src_dir.path().join("USER.md"), "Timezone is PST.\n").unwrap();

    let mut cfg = Config::from_env();
    cfg.data_dir = data_dir.path().to_path_buf();
    cfg.kageha_url = Some(format!("http://{mock_addr}"));
    cfg.kageha_token = Some("k-err-tok".into());

    let err = cli::run_import_with_cfg(&["openclaw".into(), src_dir.path().to_string_lossy().into_owned()], &cfg)
        .await
        .unwrap_err();
    assert!(err.contains("aborting to avoid overwrite"), "unexpected error: {err}");
    assert_eq!(put_calls.load(Ordering::SeqCst), 0, "must never PUT owner profile after GET failure");
}

#[tokio::test]
async fn capture_loopback_only_bootstrap_token_guard_and_end_to_end_cli_capture() {
    let _lock = ENV_LOCK.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let boot_secret = "yori-boot-local-9876543210";
    std::fs::write(data_dir.path().join("bootstrap.token"), format!("{boot_secret}\n")).unwrap();

    let data_str = data_dir.path().to_string_lossy().into_owned();
    let _env = EnvGuard::set(&[
        ("YORI_DATA_DIR", Some(&data_str)),
        ("YORI_CAPTURE_TOKEN", None),
        ("YORI_BOOTSTRAP_TOKEN", None),
        ("YORI_CAPTURE_URL", None),
    ]);

    let cfg = Config::from_env();
    assert_eq!(cli::resolve_capture_token(&cfg, "http://127.0.0.1:4141").as_deref(), Some(boot_secret));
    assert_eq!(cli::resolve_capture_token(&cfg, "http://localhost:4141").as_deref(), Some(boot_secret));
    assert_eq!(cli::resolve_capture_token(&cfg, "http://[::1]:4141").as_deref(), Some(boot_secret));
    assert_eq!(
        cli::resolve_capture_token(&cfg, "https://remote.example.com"),
        None,
        "MUST NEVER leak local bootstrap.token to a remote URL"
    );
    assert_eq!(cli::resolve_capture_token(&cfg, "http://10.0.0.5:4141"), None);

    {
        let _boot_env = EnvGuard::set(&[("YORI_BOOTSTRAP_TOKEN", Some("env-boot-secret"))]);
        assert_eq!(cli::resolve_capture_token(&cfg, "https://remote.example.com"), None);
        assert_eq!(cli::resolve_capture_token(&cfg, "http://127.0.0.1:4141").as_deref(), Some("env-boot-secret"));
    }

    let remote_err = cli::run_capture(&[
        "--url".into(),
        "https://remote.example.com".into(),
        "Remote note".into(),
    ])
    .await
    .unwrap_err();
    assert!(remote_err.contains("YORI_CAPTURE_TOKEN"), "unexpected error: {remote_err}");

    {
        let _cap_env = EnvGuard::set(&[("YORI_CAPTURE_TOKEN", Some("yori_cap_remote_explicit"))]);
        assert_eq!(
            cli::resolve_capture_token(&cfg, "https://remote.example.com").as_deref(),
            Some("yori_cap_remote_explicit")
        );
        assert_eq!(
            cli::resolve_capture_token(&cfg, "http://127.0.0.1:4141").as_deref(),
            Some("yori_cap_remote_explicit")
        );
    }

    // End-to-end loopback capture via `run_capture` using bootstrap.token
    let mock = Router::new()
        .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess_cli_cap"})) }))
        .route("/api/permissions", post(|| async { Json(json!({"ok": true})) }))
        .route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "t_cap_1", "answer": "Captured."})) }));
    let mock_addr = spawn_router(mock).await;

    let db = db::open(&data_dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    }
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), boot_secret).await;

    cli::run_capture(&[
        "--url".into(),
        format!("http://{addr}"),
        "--remember".into(),
        "--json".into(),
        "Dentist at 3pm".into(),
    ])
    .await
    .expect("loopback run_capture should succeed with local bootstrap.token");

    let conn = db.lock().unwrap();
    let stored_text: String = conn
        .query_row(
            "SELECT raw_text FROM inbound_requests WHERE channel_id='desk' ORDER BY created_at DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(stored_text.contains("Dentist at 3pm"), "got: {stored_text}");
}

#[tokio::test]
async fn ephemeral_audio_upload_sets_30m_ttl_and_excludes_non_audio() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    }
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.path().to_path_buf();
    cfg.kageha_url = None;
    cfg.kageha_token = None;
    let boot = "boot-eph-upload";
    let addr = spawn_yori(db, Arc::new(cfg), Arc::new(ChannelQueues::default()), boot).await;
    let client = reqwest::Client::new();

    let before = db::now_ms();
    let (st_audio, body_audio) = upload_desk_file(
        &client, addr, boot, true, "voice_note.webm", "audio/webm", b"OggS-audio-bytes",
    )
    .await;
    let after = db::now_ms();
    assert_eq!(st_audio, StatusCode::OK);
    let audio_entry = &body_audio["files"][0];
    assert_eq!(audio_entry["ephemeral"], true);
    assert_eq!(audio_entry["ephemeral_audio"], true);
    assert_eq!(audio_entry["mime_type"], "audio/webm");
    let exp_audio = audio_entry["expires_at"].as_i64().unwrap();
    assert!(exp_audio >= before + 29 * 60_000 && exp_audio <= after + 31 * 60_000, "ttl out of 30m bounds: {exp_audio}");

    let tok_audio = audio_entry["token"].as_str().unwrap();
    let dl = client
        .get(format!("http://{addr}/api/desk/files/{tok_audio}"))
        .bearer_auth(boot)
        .send()
        .await
        .unwrap();
    assert_eq!(dl.status(), StatusCode::OK);
    assert_eq!(dl.bytes().await.unwrap().as_ref(), b"OggS-audio-bytes");

    let (st_txt, body_txt) = upload_desk_file(
        &client, addr, boot, true, "notes.txt", "text/plain", b"Agenda: Q4",
    )
    .await;
    assert_eq!(st_txt, StatusCode::OK);
    let txt_entry = &body_txt["files"][0];
    assert_eq!(txt_entry["ephemeral"], true);
    assert!(txt_entry.get("ephemeral_audio").is_none(), "non-audio MUST NOT get ephemeral_audio: true");
    let exp_txt = txt_entry["expires_at"].as_i64().unwrap();
    assert!(exp_txt <= db::now_ms() + 31 * 60_000);

    let (st_reg, body_reg) = upload_desk_file(
        &client, addr, boot, false, "regular.webm", "audio/webm", b"regular-audio",
    )
    .await;
    assert_eq!(st_reg, StatusCode::OK);
    let reg_entry = &body_reg["files"][0];
    assert!(reg_entry.get("ephemeral").is_none());
    assert!(reg_entry.get("ephemeral_audio").is_none());
    assert!(reg_entry["expires_at"].as_i64().unwrap() > db::now_ms() + 60 * 60_000);
}

#[tokio::test]
async fn ephemeral_audio_survives_409_session_busy_and_burns_on_200_accepted() {
    let stream_calls = Arc::new(AtomicUsize::new(0));
    let sc = stream_calls.clone();
    let mock = Router::new()
        .route("/api/decide", post(|| async { Json(json!({"ok": true, "value": {"action": "new", "title": "Meeting"}})) }))
        .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess_eph_1"})) }))
        .route("/api/permissions", post(|| async { Json(json!({"ok": true})) }))
        .route("/api/sessions/{id}/upload", post(|| async { Json(json!({"path": "uploads/meeting.webm"})) }))
        .route(
            "/api/chat/stream",
            post(move || {
                let sc = sc.clone();
                async move {
                    if sc.fetch_add(1, Ordering::SeqCst) == 0 {
                        (
                            StatusCode::CONFLICT,
                            Json(json!({"code": "session_busy", "error": "session already running"})),
                        )
                    } else {
                        (
                            StatusCode::OK,
                            Json(json!({"turn_id": "turn_eph_2", "answer": "Synthesized meeting notes."})),
                        )
                    }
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
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.path().to_path_buf();
    cfg.kageha_url = None;
    cfg.kageha_token = None;
    let media_dir = cfg.media_dir();
    let boot = "boot-eph-burn";
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), boot).await;
    let client = reqwest::Client::new();

    let (st_up, up_body) = upload_desk_file(
        &client, addr, boot, true, "meeting.webm", "audio/webm", b"ephemeral-audio-bytes-1234",
    )
    .await;
    assert_eq!(st_up, StatusCode::OK);
    let uploaded_entry = up_body["files"][0].clone();
    let token = uploaded_entry["token"].as_str().unwrap().to_string();
    let disk_path = media_dir.join(&token);
    assert!(disk_path.is_file());

    // 1. First submit hits 409 session_busy -> audio blob MUST survive!
    let busy_resp = client
        .post(format!("http://{addr}/api/desk/send"))
        .bearer_auth(boot)
        .json(&json!({
            "text": "Summarize this meeting",
            "ephemeral_audio": true,
            "client_send_id": "eph-busy-1",
            "media": [uploaded_entry.clone()],
        }))
        .send()
        .await
        .unwrap();
    let busy_status = busy_resp.status();
    let busy_text = busy_resp.text().await.unwrap();
    assert_eq!(busy_status, StatusCode::OK, "busy_resp body: {busy_text}");
    assert!(disk_path.is_file(), "409 session_busy must NOT burn ephemeral disk file");
    {
        let conn = db.lock().unwrap();
        let cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM media_blobs WHERE token=?1", [&token], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 1, "409 session_busy must NOT delete media_blobs row");
    }
    let still_ok = client
        .get(format!("http://{addr}/api/desk/files/{token}"))
        .bearer_auth(boot)
        .send()
        .await
        .unwrap();
    assert_eq!(still_ok.status(), StatusCode::OK);
    assert_eq!(still_ok.bytes().await.unwrap().as_ref(), b"ephemeral-audio-bytes-1234");

    // 2. Second submit gets 200 Accepted -> audio blob MUST burn completely!
    let ok_resp = client
        .post(format!("http://{addr}/api/desk/send"))
        .bearer_auth(boot)
        .json(&json!({
            "text": "Summarize this meeting",
            "ephemeral_audio": true,
            "client_send_id": "eph-accept-2",
            "media": [uploaded_entry],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    let ok_json: Value = ok_resp.json().await.unwrap();
    assert_eq!(ok_json["reply"], "Synthesized meeting notes.");

    assert!(!disk_path.exists(), "ephemeral audio file must be deleted from disk after 200 Accepted");
    let gone = client
        .get(format!("http://{addr}/api/desk/files/{token}"))
        .bearer_auth(boot)
        .send()
        .await
        .unwrap();
    assert_eq!(gone.status(), StatusCode::NOT_FOUND);

    let conn = db.lock().unwrap();
    let blob_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM media_blobs WHERE token=?1", [&token], |r| r.get(0))
        .unwrap();
    assert_eq!(blob_cnt, 0, "media_blobs row must be deleted");

    let (req_media_raw, local_msg_id): (String, Option<String>) = conn
        .query_row(
            "SELECT media_json, local_message_id FROM inbound_requests WHERE tenant_id=?1 AND provider_event_id='eph-accept-2'",
            [DEFAULT_TENANT],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let req_media: Value = serde_json::from_str(&req_media_raw).unwrap();
    assert_eq!(req_media[0]["ephemeral_burned"], true);
    assert!(req_media[0]["burned_at"].as_i64().is_some_and(|t| t > 0));
    assert!(req_media[0].get("url").is_none());

    let msg_id = local_msg_id.expect("inbound_requests.local_message_id should be linked");
    let msg_media_raw: String = conn
        .query_row("SELECT media_json FROM messages WHERE id=?1", [&msg_id], |r| r.get(0))
        .unwrap();
    let msg_media: Value = serde_json::from_str(&msg_media_raw).unwrap();
    assert_eq!(msg_media[0]["ephemeral_burned"], true, "messages.media_json must record ephemeral_burned: true");
    assert!(msg_media[0]["burned_at"].as_i64().is_some_and(|t| t > 0), "messages.media_json must record burned_at");
    assert!(msg_media[0].get("url").is_none());
}

#[tokio::test]
async fn ephemeral_audio_burn_preserves_coattached_non_audio_blob() {
    let mock = Router::new()
        .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess_mix"})) }))
        .route("/api/permissions", post(|| async { Json(json!({"ok": true})) }))
        .route("/api/sessions/{id}/upload", post(|| async { Json(json!({"path": "uploads/item.bin"})) }))
        .route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "t_mix", "answer": "Done."})) }));
    let mock_addr = spawn_router(mock).await;

    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    }
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.path().to_path_buf();
    cfg.kageha_url = None;
    cfg.kageha_token = None;
    let media_dir = cfg.media_dir();
    let boot = "boot-eph-mix";
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), boot).await;
    let client = reqwest::Client::new();

    let (_, audio_body) = upload_desk_file(
        &client, addr, boot, true, "meeting.webm", "audio/webm", b"burn-me-audio",
    )
    .await;
    let (_, doc_body) = upload_desk_file(
        &client, addr, boot, true, "agenda.txt", "text/plain", b"keep-me-agenda",
    )
    .await;

    let audio_entry = audio_body["files"][0].clone();
    let doc_entry = doc_body["files"][0].clone();
    let audio_tok = audio_entry["token"].as_str().unwrap().to_string();
    let doc_tok = doc_entry["token"].as_str().unwrap().to_string();

    let send_resp = client
        .post(format!("http://{addr}/api/desk/send"))
        .bearer_auth(boot)
        .json(&json!({
            "text": "Review both attachments",
            "ephemeral_audio": true,
            "client_send_id": "eph-mix-1",
            "media": [audio_entry, doc_entry],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(send_resp.status(), StatusCode::OK);

    assert!(!media_dir.join(&audio_tok).exists());
    assert_eq!(
        client
            .get(format!("http://{addr}/api/desk/files/{audio_tok}"))
            .bearer_auth(boot)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    assert!(media_dir.join(&doc_tok).is_file(), "non-audio file must NOT be burned");
    let doc_dl = client
        .get(format!("http://{addr}/api/desk/files/{doc_tok}"))
        .bearer_auth(boot)
        .send()
        .await
        .unwrap();
    assert_eq!(doc_dl.status(), StatusCode::OK);
    assert_eq!(doc_dl.bytes().await.unwrap().as_ref(), b"keep-me-agenda");

    let conn = db.lock().unwrap();
    let audio_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM media_blobs WHERE token=?1", [&audio_tok], |r| r.get(0))
        .unwrap();
    let doc_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM media_blobs WHERE token=?1", [&doc_tok], |r| r.get(0))
        .unwrap();
    assert_eq!(audio_cnt, 0);
    assert_eq!(doc_cnt, 1);
}
