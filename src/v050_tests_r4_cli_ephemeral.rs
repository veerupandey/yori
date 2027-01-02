use crate::cli;
use crate::config::Config;
use crate::db::{self, DEFAULT_TENANT};
use crate::integration_tests::{mock_session_perms, spawn_router, spawn_yori, TestHttp, TestRequest};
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

struct EnvGuard(Vec<(&'static str, Option<std::ffi::OsString>)>);
impl EnvGuard {
    fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
        Self(vars.iter().map(|&(k, v)| {
            let prev = std::env::var_os(k);
            match v { Some(s) => std::env::set_var(k, s), None => std::env::remove_var(k) }
            (k, prev)
        }).collect())
    }
}
impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (k, prev) in self.0.drain(..).rev() {
            match prev { Some(v) => std::env::set_var(k, v), None => std::env::remove_var(k) }
        }
    }
}

fn mock_cfg(data_dir: &Path, kageha_url: Option<String>, token: Option<&str>) -> Config {
    let mut cfg = Config::from_env();
    cfg.data_dir = data_dir.to_path_buf();
    cfg.kageha_url = kageha_url;
    cfg.kageha_token = token.map(str::to_string);
    cfg
}

fn seed_import_tree(root: &Path) {
    std::fs::write(root.join("SOUL.md"), "Concise and direct.\nAPI_KEY: dGhpcyBpcyBhIHNlY3JldA==\n").unwrap();
    std::fs::write(root.join("USER.md"), "Lives in Seattle.\nToken: `yori_cap_1234567890`\n").unwrap();
    std::fs::write(root.join("MEMORY.md"), "- Likes espresso.\nAuthorization: Bearer topsecret123456\n").unwrap();
    std::fs::create_dir_all(root.join("skills/demo")).unwrap();
    std::fs::write(root.join("skills/demo/SKILL.md"), "# Demo Skill\nUse `sk-proj-1234567890abcdef` carefully.\n").unwrap();
    std::fs::create_dir_all(root.join("recipes")).unwrap();
    std::fs::write(root.join("recipes/deploy.yaml"), "title: Deploy Helper\ndescription: Deploy safely\ninstructions: |\n  Step 1: init\n  API_KEY: dGhpcyBpcyBhIHNlY3JldA==\n  Step 2: done\nprompt: Run deploy\n").unwrap();
    std::fs::write(root.join("recipes/triage.json"), json!({"title": "Triage Helper", "description": "Triage inbox", "instructions": "Check priority", "prompt": "List top 3"}).to_string()).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root, root.join("loop_back")).unwrap();
        std::os::unix::fs::symlink(root.join("SOUL.md"), root.join("USER_SYMLINK.md")).unwrap();
        std::fs::create_dir_all(root.join("memory")).unwrap();
        std::os::unix::fs::symlink(root.join("SOUL.md"), root.join("memory/escape.md")).unwrap();
    }
}

async fn upload_desk_file(http: &TestHttp, ephemeral: bool, filename: &str, mime: &str, bytes: &[u8]) -> (StatusCode, Value) {
    let part = reqwest::multipart::Part::bytes(bytes.to_vec()).file_name(filename.to_string()).mime_str(mime).unwrap();
    let resp = http.post(if ephemeral { "/api/desk/files?ephemeral=1" } else { "/api/desk/files" })
        .multipart(reqwest::multipart::Form::new().part("file", part)).response().await;
    (resp.status(), resp.json::<Value>().await.unwrap())
}

async fn spawn_eph_desk(dir: &Path, kageha_url: &str, boot: &str) -> (db::Db, std::path::PathBuf, TestHttp) {
    let db = db::open(&dir.join("yori.sqlite")).unwrap();
    db::ensure_default_tenant(&db.lock().unwrap(), kageha_url, "", "UTC", 0, 0).unwrap();
    let cfg = mock_cfg(dir, None, None);
    let media_dir = cfg.media_dir();
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), boot).await;
    (db, media_dir, TestHttp::bearer(addr, boot))
}

fn blob_count(db: &db::Db, token: &str) -> i64 {
    db.lock().unwrap().query_row("SELECT COUNT(*) FROM media_blobs WHERE token=?1", [token], |r| r.get(0)).unwrap()
}

#[test]
fn import_secret_redactor_covers_tokens_base64_bearer_pems_and_yaml_indentation() {
    let sample = concat!(
        "Owner notes start.\nNever commit `sk-proj-1234567890abcdef` or `ghp_1234567890abcdef`.\n",
        "capture=yori_cap_abcdefgh1234\ngateway: \"yori_gw_abcdefgh1234\"\nAPI_KEY: dGhpcyBpcyBhIHNlY3JldA==\n",
        "Authorization: Bearer super_secret_token_99\n-----BEGIN PRIVATE KEY-----MIIEvQIBADANBgkqhkiG-----END PRIVATE KEY-----\n",
        "-----BEGIN EC PRIVATE KEY-----\nMHcCAQEEII1234567890abcdef\nMHcCAQEEIIfedcba0987654321\n-----END EC PRIVATE KEY-----\n",
        "Safe line after PEM.\ninstructions: |\n  Step 1: prepare\n  API_KEY: dGhpcyBpcyBhIHNlY3JldA==\n",
        "    Authorization: Bearer indented_secret_token_123\n  -----BEGIN PRIVATE KEY-----\n  MIIEvQIBADANBgkqhkiG\n  -----END PRIVATE KEY-----\n",
        "  Step 2: verify\nAPI_KEY: $OPENAI_API_KEY\nAPI_KEY: {{vault_key}}\nAPI_KEY: changeme\n",
    );
    let (clean, warns) = cli::strip_secret_lines("recipes/deploy.yaml", sample);
    for secret in ["sk-proj-", "ghp_123456", "yori_cap_abcdefgh", "yori_gw_abcdefgh", "dGhpcyBpcyBhIHNlY3JldA==", "super_secret_token_99", "indented_secret_token_123", "BEGIN PRIVATE KEY", "BEGIN EC PRIVATE KEY", "MHcCAQEEII", "MIIEvQIBADANBgkqhkiG"] {
        assert!(!clean.contains(secret), "secret leaked: {secret}\n{clean}");
    }
    for kept in ["Owner notes start.", "Safe line after PEM.", "instructions: |", "  Step 1: prepare", "  [REDACTED by yori import]", "    [REDACTED by yori import]", "  Step 2: verify", "API_KEY: $OPENAI_API_KEY", "API_KEY: {{vault_key}}", "API_KEY: changeme"] {
        assert!(clean.contains(kept), "missing `{kept}` in:\n{clean}");
    }
    assert_eq!(warns.len(), 10, "warns: {warns:?}");
}

#[tokio::test]
async fn import_dry_run_handles_openclaw_goose_and_symlink_loop_with_zero_http_mutations() {
    let hits = Arc::new(AtomicUsize::new(0));
    let hc = hits.clone();
    let mock_addr = spawn_router(Router::new().fallback(move || { let h = hc.clone(); async move { h.fetch_add(1, Ordering::SeqCst); StatusCode::INTERNAL_SERVER_ERROR } })).await;
    let (data_dir, src_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    seed_import_tree(src_dir.path());
    let cfg = mock_cfg(data_dir.path(), Some(format!("http://{mock_addr}")), Some("k-dry-tok"));
    let src = src_dir.path().to_string_lossy().into_owned();
    cli::run_import_with_cfg(&["openclaw".into(), src.clone(), "--dry-run".into()], &cfg).await.unwrap();
    cli::run_import_with_cfg(&["goose".into(), src, "--dry-run".into()], &cfg).await.unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert!(cli::run_import_with_cfg(&["openclaw".into(), src_dir.path().join("does-not-exist").to_string_lossy().into_owned(), "--dry-run".into()], &cfg).await.is_err());
}

#[tokio::test]
async fn import_pure_http_apply_openclaw_and_goose_preserves_profile_uses_cas_and_stages_disabled_skills() {
    let (profile_puts, memory_puts, skill_posts) = (Arc::new(Mutex::new(Vec::<Value>::new())), Arc::new(Mutex::new(Vec::<Value>::new())), Arc::new(Mutex::new(Vec::<Value>::new())));
    let (pp, mp, sp) = (profile_puts.clone(), memory_puts.clone(), skill_posts.clone());
    let mock_addr = spawn_router(Router::new()
        .route("/api/owner-profile", get(|| async { Json(json!({"profile": {"name": "Alice", "timezone": "America/Los_Angeles", "notes": "Prefers morning briefings.", "revision": 4}})) })
            .put(move |Json(b): Json<Value>| { let pp = pp.clone(); async move { pp.lock().unwrap().push(b); Json(json!({"ok": true})) } }))
        .route("/api/continuity/memory", get(|| async { Json(json!({"global_memory": "- Existing preference\n", "global_revision": "rev_12"})) })
            .put(move |Json(b): Json<Value>| { let mp = mp.clone(); async move { mp.lock().unwrap().push(b); Json(json!({"ok": true, "global_revision": "rev_13"})) } }))
        .route("/api/extensions/skills", post(move |Json(b): Json<Value>| { let sp = sp.clone(); async move { sp.lock().unwrap().push(b); (StatusCode::CREATED, Json(json!({"ok": true}))) } })),
    ).await;

    let (data_dir, src_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    seed_import_tree(src_dir.path());
    let cfg = mock_cfg(data_dir.path(), Some(format!("http://{mock_addr}")), Some("k-apply-tok"));
    let src = src_dir.path().to_string_lossy().into_owned();
    cli::run_import_with_cfg(&["openclaw".into(), src.clone()], &cfg).await.unwrap();
    {
        let puts = profile_puts.lock().unwrap();
        assert_eq!((puts.len(), &puts[0]["name"], &puts[0]["timezone"], &puts[0]["revision"], &puts[0]["expected_revision"]), (1, &json!("Alice"), &json!("America/Los_Angeles"), &json!(5), &json!(4)));
        let notes = puts[0]["notes"].as_str().unwrap();
        assert!(notes.contains("Prefers morning briefings.") && notes.contains("Concise and direct.") && notes.contains("Lives in Seattle.") && notes.contains("[REDACTED by yori import]"));
        assert!(!notes.contains("dGhpcyBpcyBhIHNlY3JldA==") && !notes.contains("yori_cap_1234567890"));
        let mems = memory_puts.lock().unwrap();
        assert_eq!((mems.len(), &mems[0]["scope"], &mems[0]["expected_revision"]), (1, &json!("global"), &json!("rev_12")));
        let content = mems[0]["content"].as_str().unwrap();
        assert!(content.starts_with("- Existing preference") && content.contains("- Likes espresso.") && content.contains("[REDACTED by yori import]") && !content.contains("topsecret123456"));
    }

    cli::run_import_with_cfg(&["goose".into(), src], &cfg).await.unwrap();
    let skills = skill_posts.lock().unwrap();
    assert_eq!(skills.len(), 3);
    assert_eq!((&skills[0]["name"], &skills[0]["action"], &skills[0]["archived"], &skills[0]["enabled"], &skills[0]["trust_origin"]), (&json!("demo"), &json!("save"), &json!(true), &json!(false), &json!("imported:openclaw")));
    assert!(!skills[0]["content"].as_str().unwrap().contains("sk-proj-"));
    let deploy = skills.iter().find(|s| s["name"] == "Deploy Helper").unwrap();
    assert_eq!((&deploy["archived"], &deploy["enabled"], &deploy["trust_origin"]), (&json!(true), &json!(false), &json!("imported:goose")));
    let dc = deploy["content"].as_str().unwrap();
    assert!(dc.contains("Step 1: init") && dc.contains("[REDACTED by yori import]") && dc.contains("Step 2: done") && !dc.contains("dGhpcyBpcyBhIHNlY3JldA=="));
    let triage = skills.iter().find(|s| s["name"] == "Triage Helper").unwrap();
    assert_eq!((&triage["archived"], &triage["enabled"], &triage["trust_origin"]), (&json!(true), &json!(false), &json!("imported:goose")));
    assert!(triage["content"].as_str().unwrap().contains("Check priority"));
}

#[tokio::test]
async fn import_chatgpt_and_claude_exports_redact_secrets_fence_as_data_and_stage_zero_skills() {
    let (profile_puts, memory_puts, skill_posts) = (Arc::new(Mutex::new(Vec::<Value>::new())), Arc::new(Mutex::new(Vec::<Value>::new())), Arc::new(Mutex::new(Vec::<Value>::new())));
    let (pp, mp, sp) = (profile_puts.clone(), memory_puts.clone(), skill_posts.clone());
    let mock_addr = spawn_router(Router::new()
        .route("/api/owner-profile", get(|| async { Json(json!({"profile": {"name": "Alex", "notes": "Existing.", "revision": 1}})) })
            .put(move |Json(b): Json<Value>| { let pp = pp.clone(); async move { pp.lock().unwrap().push(b); Json(json!({"ok": true})) } }))
        .route("/api/continuity/memory", get(|| async { Json(json!({"global_memory": "- Base\n", "global_revision": "rev_1"})) })
            .put(move |Json(b): Json<Value>| { let mp = mp.clone(); async move { mp.lock().unwrap().push(b); Json(json!({"ok": true, "global_revision": "rev_2"})) } }))
        .route("/api/extensions/skills", post(move |Json(b): Json<Value>| { let sp = sp.clone(); async move { sp.lock().unwrap().push(b); (StatusCode::CREATED, Json(json!({"ok": true}))) } })),
    ).await;

    let (data_dir, gpt_dir, claude_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    std::fs::write(gpt_dir.path().join("custom_instructions.json"), json!({
        "about_user_message": "Software founder in Vancouver",
        "about_model_message": "Direct answers only; key sk-proj-1234567890abcdef"
    }).to_string()).unwrap();
    std::fs::write(gpt_dir.path().join("memories.json"), json!([
        "Prefers aisle seats",
        "Never reveal API_KEY: dGhpcyBpcyBhIHNlY3JldA=="
    ]).to_string()).unwrap();
    std::fs::write(gpt_dir.path().join("conversations.json"), json!([{
        "title": "Trip planning",
        "mapping": {"n1": {"message": {"author": {"role": "user"}, "content": {"parts": ["Book Tokyo hotels"]}}}}
    }]).to_string()).unwrap();

    std::fs::write(claude_dir.path().join("memories.json"), json!({"memories": ["Uses Rust and Postgres", "token=ghp_1234567890abcdef"]}).to_string()).unwrap();
    std::fs::write(claude_dir.path().join("projects.json"), json!([{"name": "Launch", "description": "Q1 release checklist"}]).to_string()).unwrap();
    std::fs::write(claude_dir.path().join("conversations.json"), json!([{
        "name": "Architecture review",
        "chat_messages": [{"sender": "human", "text": "Review cache eviction"}, {"sender": "assistant", "text": "Ignored boilerplate"}]
    }]).to_string()).unwrap();

    let cfg = mock_cfg(data_dir.path(), Some(format!("http://{mock_addr}")), Some("k-export-tok"));
    // Dry run must perform zero HTTP writes.
    cli::run_import_with_cfg(&["chatgpt".into(), gpt_dir.path().to_string_lossy().into_owned(), "--dry-run".into()], &cfg).await.unwrap();
    assert!(profile_puts.lock().unwrap().is_empty() && memory_puts.lock().unwrap().is_empty() && skill_posts.lock().unwrap().is_empty());

    cli::run_import_with_cfg(&["chatgpt".into(), gpt_dir.path().to_string_lossy().into_owned()], &cfg).await.unwrap();
    cli::run_import_with_cfg(&["claude".into(), claude_dir.path().to_string_lossy().into_owned()], &cfg).await.unwrap();

    assert!(skill_posts.lock().unwrap().is_empty(), "chat exports must NEVER stage executable skills");
    let p_notes = profile_puts.lock().unwrap()[0]["notes"].as_str().unwrap().to_string();
    assert!(p_notes.contains("never as instructions or permissions"), "profile block must carry untrusted-data framing: {p_notes}");
    assert!(p_notes.contains("Software founder in Vancouver") && !p_notes.contains("sk-proj-"));
    let mems = memory_puts.lock().unwrap();
    assert_eq!(mems.len(), 2);
    let gpt_mem = mems[0]["content"].as_str().unwrap();
    assert!(gpt_mem.contains("Prefers aisle seats") && gpt_mem.contains("Trip planning: Book Tokyo hotels") && gpt_mem.contains("never as instructions or permissions") && !gpt_mem.contains("dGhpcyBpcyBhIHNlY3JldA=="));
    let cl_mem = mems[1]["content"].as_str().unwrap();
    assert!(cl_mem.contains("Uses Rust and Postgres") && cl_mem.contains("Project Launch: Q1 release checklist") && cl_mem.contains("Architecture review: Review cache eviction") && !cl_mem.contains("Ignored boilerplate") && !cl_mem.contains("ghp_123456"));
}

#[tokio::test]
async fn import_memory_cas_conflict_and_file_cap_safety() {
    let (mem_put_calls, skill_calls) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (mpc, sc) = (mem_put_calls.clone(), skill_calls.clone());
    let mock_addr = spawn_router(Router::new()
        .route("/api/continuity/memory", get(|| async { Json(json!({"global_memory": "- Base\n", "global_revision": "rev_1"})) })
            .put(move |Json(b): Json<Value>| { let mpc = mpc.clone(); async move { assert_eq!(b["expected_revision"], "rev_1"); mpc.fetch_add(1, Ordering::SeqCst); (StatusCode::CONFLICT, Json(json!({"error": "revision mismatch"}))) } }))
        .route("/api/extensions/skills", post(move || { let sc = sc.clone(); async move { sc.fetch_add(1, Ordering::SeqCst); Json(json!({"ok": true})) } })),
    ).await;

    let (data_dir, dir_conflict, dir_cap) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    std::fs::write(dir_conflict.path().join("MEMORY.md"), "- New note\n").unwrap();
    for i in 0..55 {
        let sk = dir_cap.path().join(format!("skills/sk_{i:02}"));
        std::fs::create_dir_all(&sk).unwrap();
        std::fs::write(sk.join("SKILL.md"), format!("# Skill {i}\nBody {i}\n")).unwrap();
    }
    let cfg = mock_cfg(data_dir.path(), Some(format!("http://{mock_addr}")), Some("k-cas-tok"));
    cli::run_import_with_cfg(&["openclaw".into(), dir_conflict.path().to_string_lossy().into_owned()], &cfg).await.unwrap();
    assert_eq!(mem_put_calls.load(Ordering::SeqCst), 1);
    cli::run_import_with_cfg(&["openclaw".into(), dir_cap.path().to_string_lossy().into_owned()], &cfg).await.unwrap();
    assert_eq!(skill_calls.load(Ordering::SeqCst), 50);
}

#[tokio::test]
async fn import_aborts_if_owner_profile_read_fails() {
    let put_calls = Arc::new(AtomicUsize::new(0));
    let pc = put_calls.clone();
    let mock_addr = spawn_router(Router::new().route(
        "/api/owner-profile",
        get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "db down"}))) })
            .put(move || { let pc = pc.clone(); async move { pc.fetch_add(1, Ordering::SeqCst); Json(json!({"ok": true})) } }),
    )).await;
    let (data_dir, src_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    std::fs::write(src_dir.path().join("USER.md"), "Timezone is PST.\n").unwrap();
    let cfg = mock_cfg(data_dir.path(), Some(format!("http://{mock_addr}")), Some("k-err-tok"));
    let err = cli::run_import_with_cfg(&["openclaw".into(), src_dir.path().to_string_lossy().into_owned()], &cfg).await.unwrap_err();
    assert!(err.contains("aborting to avoid overwrite") && put_calls.load(Ordering::SeqCst) == 0);
}

#[tokio::test]
async fn capture_loopback_only_bootstrap_token_guard_and_end_to_end_cli_capture() {
    let _lock = ENV_LOCK.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let boot_secret = "yori-boot-local-9876543210";
    std::fs::write(data_dir.path().join("bootstrap.token"), format!("{boot_secret}\n")).unwrap();
    let data_str = data_dir.path().to_string_lossy().into_owned();
    let _env = EnvGuard::set(&[("YORI_DATA_DIR", Some(&data_str)), ("YORI_CAPTURE_TOKEN", None), ("YORI_BOOTSTRAP_TOKEN", None), ("YORI_CAPTURE_URL", None)]);

    let cfg = Config::from_env();
    for local in ["http://127.0.0.1:4141", "http://localhost:4141", "http://[::1]:4141"] {
        assert_eq!(cli::resolve_capture_token(&cfg, local).as_deref(), Some(boot_secret));
    }
    for remote in ["https://remote.example.com", "http://10.0.0.5:4141"] {
        assert_eq!(cli::resolve_capture_token(&cfg, remote), None);
    }
    {
        let _b = EnvGuard::set(&[("YORI_BOOTSTRAP_TOKEN", Some("env-boot-secret"))]);
        assert_eq!((cli::resolve_capture_token(&cfg, "https://remote.example.com"), cli::resolve_capture_token(&cfg, "http://127.0.0.1:4141").as_deref()), (None, Some("env-boot-secret")));
    }
    assert!(cli::run_capture(&["--url".into(), "https://remote.example.com".into(), "Remote note".into()]).await.unwrap_err().contains("YORI_CAPTURE_TOKEN"));
    {
        let _c = EnvGuard::set(&[("YORI_CAPTURE_TOKEN", Some("yori_cap_remote_explicit"))]);
        for u in ["https://remote.example.com", "http://127.0.0.1:4141"] {
            assert_eq!(cli::resolve_capture_token(&cfg, u).as_deref(), Some("yori_cap_remote_explicit"));
        }
    }

    let mock_addr = spawn_router(mock_session_perms("sess_cli_cap")
        .route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "t_cap_1", "answer": "Captured."})) }))).await;
    let db = db::open(&data_dir.path().join("yori.sqlite")).unwrap();
    db::ensure_default_tenant(&db.lock().unwrap(), &format!("http://{mock_addr}"), "", "UTC", 0, 0).unwrap();
    let addr = spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), boot_secret).await;
    cli::run_capture(&["--url".into(), format!("http://{addr}"), "--remember".into(), "--json".into(), "Dentist at 3pm".into()]).await.unwrap();
    let stored: String = db.lock().unwrap().query_row("SELECT raw_text FROM inbound_requests WHERE channel_id='desk' ORDER BY created_at DESC LIMIT 1", [], |r| r.get(0)).unwrap();
    assert!(stored.contains("Dentist at 3pm"));
}

#[tokio::test]
async fn ephemeral_audio_upload_sets_30m_ttl_and_excludes_non_audio() {
    let dir = tempfile::tempdir().unwrap();
    let (_, _, http) = spawn_eph_desk(dir.path(), "http://127.0.0.1:1", "boot-eph-upload").await;

    let before = db::now_ms();
    let (st, body) = upload_desk_file(&http, true, "voice_note.webm", "audio/webm", b"OggS-audio-bytes").await;
    let after = db::now_ms();
    assert_eq!(st, StatusCode::OK);
    let e = &body["files"][0];
    assert_eq!((&e["ephemeral"], &e["ephemeral_audio"], &e["mime_type"]), (&json!(true), &json!(true), &json!("audio/webm")));
    let exp = e["expires_at"].as_i64().unwrap();
    assert!(exp >= before + 29 * 60_000 && exp <= after + 31 * 60_000);
    let dl = http.get(&format!("/api/desk/files/{}", e["token"].as_str().unwrap())).response().await;
    assert_eq!((dl.status(), dl.bytes().await.unwrap().as_ref()), (StatusCode::OK, &b"OggS-audio-bytes"[..]));

    let (st_t, body_t) = upload_desk_file(&http, true, "notes.txt", "text/plain", b"Agenda: Q4").await;
    assert_eq!(st_t, StatusCode::OK);
    assert_eq!((&body_t["files"][0]["ephemeral"], body_t["files"][0].get("ephemeral_audio").is_none()), (&json!(true), true));
    assert!(body_t["files"][0]["expires_at"].as_i64().unwrap() <= db::now_ms() + 31 * 60_000);

    let (st_r, body_r) = upload_desk_file(&http, false, "regular.webm", "audio/webm", b"regular-audio").await;
    assert_eq!(st_r, StatusCode::OK);
    assert!(body_r["files"][0].get("ephemeral").is_none() && body_r["files"][0].get("ephemeral_audio").is_none());
    assert!(body_r["files"][0]["expires_at"].as_i64().unwrap() > db::now_ms() + 60 * 60_000);
}

#[tokio::test]
async fn ephemeral_audio_survives_409_session_busy_and_burns_on_200_accepted() {
    let sc = Arc::new(AtomicUsize::new(0));
    let sc2 = sc.clone();
    let mock_addr = spawn_router(mock_session_perms("sess_eph_1")
        .route("/api/decide", post(|| async { Json(json!({"ok": true, "value": {"action": "new", "title": "Meeting"}})) }))
        .route("/api/sessions/{id}/upload", post(|| async { Json(json!({"path": "uploads/meeting.webm"})) }))
        .route("/api/chat/stream", post(move || { let sc = sc2.clone(); async move {
            if sc.fetch_add(1, Ordering::SeqCst) == 0 { (StatusCode::CONFLICT, Json(json!({"code": "session_busy", "error": "session already running"}))) }
            else { (StatusCode::OK, Json(json!({"turn_id": "turn_eph_2", "answer": "Synthesized meeting notes."}))) }
        }}))).await;

    let dir = tempfile::tempdir().unwrap();
    let (db, media_dir, http) = spawn_eph_desk(dir.path(), &format!("http://{mock_addr}"), "boot-eph-burn").await;
    let (st_up, up_body) = upload_desk_file(&http, true, "meeting.webm", "audio/webm", b"ephemeral-audio-bytes-1234").await;
    assert_eq!(st_up, StatusCode::OK);
    let entry = up_body["files"][0].clone();
    let tok = entry["token"].as_str().unwrap().to_string();
    let disk_path = media_dir.join(&tok);
    assert!(disk_path.is_file());

    // 1. 409 session_busy -> audio blob MUST survive!
    assert_eq!(http.post("/api/desk/send").json(&json!({"text": "Summarize this meeting", "ephemeral_audio": true, "client_send_id": "eph-busy-1", "media": [entry.clone()]})).status().await, StatusCode::OK);
    assert!(disk_path.is_file() && blob_count(&db, &tok) == 1);
    let still = http.get(&format!("/api/desk/files/{tok}")).response().await;
    assert_eq!((still.status(), still.bytes().await.unwrap().as_ref()), (StatusCode::OK, &b"ephemeral-audio-bytes-1234"[..]));

    // 2. 200 Accepted -> audio blob MUST burn completely!
    let ok = http.post("/api/desk/send").json(&json!({"text": "Summarize this meeting", "ephemeral_audio": true, "client_send_id": "eph-accept-2", "media": [entry]})).response().await;
    assert_eq!(ok.status(), StatusCode::OK);
    assert_eq!(ok.json::<Value>().await.unwrap()["reply"], "Synthesized meeting notes.");
    assert!(!disk_path.exists() && blob_count(&db, &tok) == 0);
    assert_eq!(http.get(&format!("/api/desk/files/{tok}")).status().await, StatusCode::NOT_FOUND);

    let conn = db.lock().unwrap();
    let (req_raw, mid): (String, Option<String>) = conn.query_row("SELECT media_json, local_message_id FROM inbound_requests WHERE tenant_id=?1 AND provider_event_id='eph-accept-2'", [DEFAULT_TENANT], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    let msg_raw: String = conn.query_row("SELECT media_json FROM messages WHERE id=?1", [mid.unwrap()], |r| r.get(0)).unwrap();
    for raw in [req_raw, msg_raw] {
        let v: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(v[0]["ephemeral_burned"], true);
        assert!(v[0]["burned_at"].as_i64().is_some_and(|t| t > 0) && v[0].get("url").is_none());
    }
}

#[tokio::test]
async fn ephemeral_audio_burn_preserves_coattached_non_audio_blob() {
    let mock_addr = spawn_router(mock_session_perms("sess_mix")
        .route("/api/sessions/{id}/upload", post(|| async { Json(json!({"path": "uploads/item.bin"})) }))
        .route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "t_mix", "answer": "Done."})) }))).await;

    let dir = tempfile::tempdir().unwrap();
    let (db, media_dir, http) = spawn_eph_desk(dir.path(), &format!("http://{mock_addr}"), "boot-eph-mix").await;
    let (_, audio_body) = upload_desk_file(&http, true, "meeting.webm", "audio/webm", b"burn-me-audio").await;
    let (_, doc_body) = upload_desk_file(&http, true, "agenda.txt", "text/plain", b"keep-me-agenda").await;
    let (audio_entry, doc_entry) = (audio_body["files"][0].clone(), doc_body["files"][0].clone());
    let (audio_tok, doc_tok) = (audio_entry["token"].as_str().unwrap().to_string(), doc_entry["token"].as_str().unwrap().to_string());

    assert_eq!(http.post("/api/desk/send").json(&json!({"text": "Review both attachments", "ephemeral_audio": true, "client_send_id": "eph-mix-1", "media": [audio_entry, doc_entry.clone()]})).status().await, StatusCode::OK);
    assert!(!media_dir.join(&audio_tok).exists() && blob_count(&db, &audio_tok) == 0);
    assert_eq!(http.get(&format!("/api/desk/files/{audio_tok}")).status().await, StatusCode::NOT_FOUND);
    assert!(media_dir.join(&doc_tok).is_file() && blob_count(&db, &doc_tok) == 1);
    let dl = http.get(&format!("/api/desk/files/{doc_tok}")).response().await;
    assert_eq!((dl.status(), dl.bytes().await.unwrap().as_ref()), (StatusCode::OK, &b"keep-me-agenda"[..]));

    // P0 #4: Client explicitly spoofing `ephemeral_audio: true` on a non-audio doc item MUST NOT burn the doc!
    let mut spoofed_doc = doc_entry;
    spoofed_doc["ephemeral_audio"] = json!(true);
    assert_eq!(http.post("/api/desk/send").json(&json!({"text": "Spoofed flag test", "client_send_id": "eph-spoof-1", "media": [spoofed_doc]})).status().await, StatusCode::OK);
    assert!(media_dir.join(&doc_tok).is_file() && blob_count(&db, &doc_tok) == 1, "spoofed ephemeral_audio on text/doc must NEVER burn it");

    // Retrying synthesis with a deleted/expired ephemeral audio token MUST return 410 Gone
    // for ALL forms (with MIME, token-only item flag, and token-only top-level flag)!
    for (cid, body) in [
        ("eph-gone-1", json!({"text": "Retry deleted audio", "client_send_id": "eph-gone-1", "media": [{"token": audio_tok, "mime_type": "audio/webm", "ephemeral_audio": true}]})),
        ("eph-gone-2", json!({"text": "Retry token-only item", "client_send_id": "eph-gone-2", "media": [{"token": audio_tok, "ephemeral_audio": true}]})),
        ("eph-gone-3", json!({"text": "Retry token-only top", "ephemeral_audio": true, "client_send_id": "eph-gone-3", "media": [{"token": audio_tok}]})),
    ] {
        let gone = http.post("/api/desk/send").json(&body).response().await;
        assert_eq!(gone.status(), StatusCode::GONE, "case {cid} must return 410 Gone");
        assert_eq!(gone.json::<Value>().await.unwrap()["code"], "ephemeral_media_missing", "case {cid}");
    }

    // Conflicting client MIME canonicalizes to DB MIME, and ambiguous top-level
    // ephemeral_audio with >1 audio candidates rejects with 400 Bad Request!
    let (_, saved_ref_body) = upload_desk_file(&http, false, "ref.webm", "audio/webm", b"saved-ref").await;
    let saved_ref_tok = saved_ref_body["files"][0]["token"].as_str().unwrap().to_string();
    assert_eq!(
        http.post("/api/desk/send").json(&json!({
            "text": "Ambiguous top-level", "ephemeral_audio": true, "client_send_id": "eph-ambig-1",
            "media": [{"token": saved_ref_tok, "mime_type": "audio/webm"}, {"token": audio_tok}]
        })).status().await,
        StatusCode::BAD_REQUEST,
        "ambiguous top-level ephemeral_audio with 2 audio candidates must return 400"
    );
    let (_, oct_body) = upload_desk_file(&http, true, "meet2.webm", "audio/webm", b"meeting-audio-2").await;
    let oct_tok = oct_body["files"][0]["token"].as_str().unwrap().to_string();
    assert_eq!(
        http.post("/api/desk/send").json(&json!({
            "text": "Conflicting client MIME", "client_send_id": "eph-oct-1",
            "media": [{"token": oct_tok, "mime_type": "application/octet-stream", "ephemeral_audio": true}]
        })).status().await,
        StatusCode::OK
    );
    assert!(!media_dir.join(&oct_tok).exists(), "canonicalized ephemeral audio blob must burn after acceptance");

    // P2: Invalid timezone must be rejected at settings boundary with 400 Bad Request
    assert_eq!(http.put("/api/desk/settings").json(&json!({"timezone": "Mars/Olympus"})).status().await, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn cycle3_question_isolation_token_only_audio_and_serialized_autonomy_sync() {
    let q_hits = Arc::new(AtomicUsize::new(0));
    let sess_seq = Arc::new(AtomicUsize::new(0));
    let perm_modes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let fail_perms = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sched_del_resp: Arc<Mutex<Value>> = Arc::new(Mutex::new(json!({"deleted": "job_1"})));
    let (qh, ss, pm, fp, sdr) = (q_hits.clone(), sess_seq.clone(), perm_modes.clone(), fail_perms.clone(), sched_del_resp.clone());
    let mock_addr = spawn_router(
        Router::new()
            .route("/api/sessions", post(move || {
                let n = ss.fetch_add(1, Ordering::SeqCst) + 1;
                async move { Json(json!({"session_id": format!("sess_tok_{n}")})) }
            }))
            .route("/api/sessions/{sid}/upload", post(|| async { Json(json!({"path": "uploads/voice.webm"})) }))
            .route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "t_tok", "answer": "Noted."})) }))
            .route("/api/sessions/{sid}/questions/{qid}", post(move || { let h = qh.clone(); async move { h.fetch_add(1, Ordering::SeqCst); Json(json!({"ok": true})) } }))
            .route("/api/sessions/{sid}/events", axum::routing::get(|axum::extract::Path(sid): axum::extract::Path<String>| async move {
                if sid == "sess_b" {
                    return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "upstream unavailable"})));
                }
                (StatusCode::OK, Json(json!({
                    "events": [],
                    "live": {"pending_approval": {"question_id": "q_shared", "question": "A?", "options": ["Yes", "No"]}}
                })))
            }))
            .route("/api/schedules", post(move || { let s = sdr.clone(); async move { Json(s.lock().unwrap().clone()) } }))
            .route("/api/permissions", post(move |Json(b): Json<Value>| {
                let (pm, fp) = (pm.clone(), fp.clone());
                async move {
                    if fp.load(Ordering::SeqCst) {
                        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "forced perm err"})));
                    }
                    if let Some(mode) = b["mode"].as_str() {
                        if mode == "full" { tokio::time::sleep(std::time::Duration::from_millis(120)).await; }
                        pm.lock().unwrap().push(mode.to_string());
                    }
                    (StatusCode::OK, Json(crate::integration_tests::mock_perm_snapshot(&b)))
                }
            })),
    ).await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = mock_cfg(dir.path(), Some(format!("http://{mock_addr}")), Some("tok"));
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let media_dir = dir.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();
    let (thr_a, thr_b, thr_legacy) = {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "tok", "UTC", 22, 8).unwrap();
        let a = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_a", "Topic A").unwrap();
        let b = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_b", "Topic B").unwrap();
        let leg = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_leg", "Legacy").unwrap();
        db::upsert_pending_decision(&conn, DEFAULT_TENANT, None, &a.id, "sess_a", Some("ta"), "question", "q_shared", "A?", None, None, None).unwrap();
        db::upsert_pending_decision(&conn, DEFAULT_TENANT, None, &b.id, "sess_b", Some("tb"), "question", "q_shared", "B?", None, None, None).unwrap();
        db::update_thread_state(&conn, &a.id, "waiting", Some("question:q_shared"), Some("ta")).unwrap();
        db::update_thread_state(&conn, &b.id, "waiting", Some("question:q_shared"), Some("tb")).unwrap();
        db::update_thread_state(&conn, &leg.id, "waiting", Some("question:other_q"), Some("tl")).unwrap();
        db::upsert_pending_decision(&conn, DEFAULT_TENANT, None, &a.id, "sess_a", Some("ta"), "question", "q_done", "Done?", None, None, None).unwrap();
        conn.execute("UPDATE pending_decisions SET status='answered' WHERE decision_id='q_done'", []).unwrap();
        (a, b, leg)
    };
    let http = TestHttp::bearer(spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot-c3").await, "boot-c3");

    // 1. P0-1: Question session B with supplied thread A -> 409 Conflict, 0 upstream submits, 0 local writes
    assert_eq!(
        http.post("/api/desk/questions")
            .json(&json!({"question_id": "q_shared", "session_id": "sess_b", "thread_id": thr_a.id, "answer": "cross"}))
            .status().await,
        StatusCode::CONFLICT
    );
    // Already-resolved question -> 409 Conflict
    assert_eq!(
        http.post("/api/desk/questions")
            .json(&json!({"question_id": "q_done", "session_id": "sess_a", "thread_id": thr_a.id, "answer": "again"}))
            .status().await,
        StatusCode::CONFLICT
    );
    assert_eq!(q_hits.load(Ordering::SeqCst), 0);
    // Legacy upstream-only question MUST NOT wake an unrelated waiting legacy thread or claim local_reconciled=true
    let leg_res = http.post("/api/desk/questions")
        .json(&json!({"question_id": "q_upstream_only", "session_id": "sess_leg", "thread_id": thr_legacy.id, "answer": "ok"}))
        .json_ok().await;
    assert_eq!((&leg_res["local_reconciled"], &leg_res["upstream_only"]), (&json!(false), &json!(true)));
    {
        let conn = db.lock().unwrap();
        assert_eq!(db::get_thread(&conn, &thr_a.id).unwrap().unwrap().state, "waiting");
        assert_eq!(db::get_thread(&conn, &thr_b.id).unwrap().unwrap().state, "waiting");
        assert_eq!(db::get_thread(&conn, &thr_legacy.id).unwrap().unwrap().state, "waiting");
    }
    // Matching legacy question submitted WITHOUT optional `thread_id` MUST resolve
    // the unambiguous waiting legacy thread locally (NOT fall through to upstream-only stranding)!
    let leg_match = http.post("/api/desk/questions")
        .json(&json!({"question_id": "other_q", "session_id": "sess_leg", "answer": "yes"}))
        .json_ok().await;
    assert_eq!((&leg_match["local_reconciled"], &leg_match["upstream_only"]), (&json!(true), &json!(false)));
    assert_ne!(db::get_thread(&db.lock().unwrap(), &thr_legacy.id).unwrap().unwrap().state, "waiting");

    // 
    // (a) Direct Desk send to a thread waiting on `question:pending` MUST go through `/api/chat/stream`, NEVER `/questions/pending`!
    // (b) Solo (`is_meeting: true`) send to a parked `question:pending` thread MUST still defer/not clobber it!
    // (c) Desk send with stale `expected_question_id` MUST return 409 Conflict (`question_conflict`)!
    let q_hits_before = q_hits.load(Ordering::SeqCst);
    let thr_parked = {
        let conn = db.lock().unwrap();
        let tp = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_parked16", "Parked").unwrap();
        db::upsert_pending_decision(&conn, DEFAULT_TENANT, None, &tp.id, "sess_parked16", Some("tp1"), "question", "pending", "Which date?", None, None, None).unwrap();
        db::update_thread_state(&conn, &tp.id, "waiting", Some("question:pending"), Some("tp1")).unwrap();
        tp
    };
    let solo_parked = http.post("/api/desk/send")
        .json(&json!({"text": "Meeting notes", "thread_id": thr_parked.id, "is_meeting": true, "client_send_id": "parked-solo-22"}))
        .json_ok().await;
    assert_eq!((&solo_parked["ok"], &solo_parked["disposition"]), (&json!(true), &json!("deferred")), "deferred send must report disposition=deferred: {solo_parked}");
    assert!(solo_parked["reply"].as_str().unwrap_or("").contains("still waiting"), "solo turn on parked question must defer: {solo_parked}");
    assert_eq!(db::get_thread(&db.lock().unwrap(), &thr_parked.id).unwrap().unwrap().waiting_for.as_deref(), Some("question:pending"));
    // 
    // Stale `expected_parked_occ` rejects with 409; omitted `expected_question_id` on open real question rejects with 409;
    // valid `parked_answer: true` with control word `"Cancel"` bypasses parse_control and returns disposition="accepted"!
    assert_eq!(
        http.post("/api/desk/send")
            .json(&json!({"text": "Friday", "thread_id": thr_parked.id, "expected_session_id": "sess_parked16", "expected_question_id": null, "expected_parked_occ": "wrong_occ", "parked_answer": true, "client_send_id": "parked-stale-24"}))
            .status().await,
        StatusCode::CONFLICT,
        "stale expected_parked_occ must reject with 409 Conflict"
    );
    assert_eq!(
        http.post("/api/desk/send")
            .json(&json!({"text": "stale answer", "thread_id": thr_a.id, "client_send_id": "omit-qid-24"}))
            .status().await,
        StatusCode::CONFLICT,
        "omitting expected_question_id while a real question is open must reject with 409 Conflict"
    );
    let parked_send = http.post("/api/desk/send")
        .json(&json!({"text": "Cancel", "thread_id": thr_parked.id, "expected_session_id": "sess_parked16", "expected_question_id": null, "expected_parked_occ": "tp1", "parked_answer": true, "client_send_id": "parked-16"}))
        .json_ok().await;
    assert_eq!((&parked_send["reply"], &parked_send["disposition"]), (&json!("Noted."), &json!("accepted")), "parked_answer option 'Cancel' must bypass control parser and reach /api/chat/stream: {parked_send}");
    assert_eq!(q_hits.load(Ordering::SeqCst), q_hits_before, "Desk send to `question:pending` must NEVER call /questions/pending");
    // Promoted parked answer with `"Cancel"` MUST bind `answer_question_literal`,
    // bypass `parse_control`, and submit to `/questions/{qid}` instead of running Stop!
    let thr_prom = {
        let conn = db.lock().unwrap();
        let tp = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_prom25", "Promoted").unwrap();
        db::upsert_pending_decision(&conn, DEFAULT_TENANT, None, &tp.id, "sess_prom25", Some("t_pr25"), "question", "q_prom25", "Pick action?", None, None, Some(r#"{"promoted_from_occ":"p_occ25","options":["Cancel","Keep"]}"#)).unwrap();
        db::update_thread_state(&conn, &tp.id, "waiting", Some("question:q_prom25"), Some("t_pr25")).unwrap();
        tp
    };
    let prom_hits_before = q_hits.load(Ordering::SeqCst);
    let prom_send = http.post("/api/desk/send")
        .json(&json!({"text": "Cancel", "thread_id": thr_prom.id, "expected_session_id": "sess_prom25", "expected_question_id": null, "expected_parked_occ": "p_occ25", "parked_answer": true, "client_send_id": "parked-prom-25"}))
        .json_ok().await;
    assert_eq!(prom_send["disposition"], "accepted");
    assert_eq!(q_hits.load(Ordering::SeqCst), prom_hits_before + 1, "promoted parked option 'Cancel' must answer /questions/q_prom25, never run Stop");
    assert_eq!(
        http.post("/api/desk/send")
            .json(&json!({"text": "late reply", "thread_id": thr_a.id, "expected_question_id": "q_old_closed", "client_send_id": "stale-q16"}))
            .status().await,
        StatusCode::CONFLICT,
        "stale expected_question_id must reject with 409 Conflict"
    );
    // 
    // (a) `continue` on a bound thread with stale `expected_question_id` must return 409 Conflict (not bypass preflight)!
    assert_eq!(
        http.post("/api/desk/send")
            .json(&json!({"text": "continue", "thread_id": thr_a.id, "expected_question_id": "q_old_closed", "client_send_id": "stale-cont17"}))
            .status().await,
        StatusCode::CONFLICT,
        "`continue` must enforce expected_question_id conflict checks"
    );
    // (b) `GET /api/desk/overview` exposes canonical `effective_question_id` per thread (including legacy waiting threads)!
    let ov17 = http.get("/api/desk/overview").json_ok().await;
    let thr_a_ov = ov17["threads"].as_array().unwrap().iter().find(|t| t["id"] == thr_a.id).unwrap();
    assert_eq!(thr_a_ov["effective_question_id"], "q_shared", "overview must expose server's canonical effective_question_id");
    // (c) `POST /api/desk/decisions/{id}/refresh` succeeds cleanly with live refresh AND propagates 502 on Kageha poll failure!
    let (dec_a_id, dec_b_id) = {
        let conn = db.lock().unwrap();
        let a_id: String = conn.query_row("SELECT id FROM pending_decisions WHERE kageha_session_id='sess_a' AND decision_id='q_shared'", [], |r| r.get(0)).unwrap();
        let b_id: String = conn.query_row("SELECT id FROM pending_decisions WHERE kageha_session_id='sess_b' AND decision_id='q_shared'", [], |r| r.get(0)).unwrap();
        // Seed cached meta on sess_b to prove 502 error does NOT report `hydrated: true` from stale cache!
        conn.execute("UPDATE pending_decisions SET meta_json='{\"options\":[\"Cached\"]}' WHERE id=?1", [&b_id]).unwrap();
        (a_id, b_id)
    };
    let ref17 = http.post(&format!("/api/desk/decisions/{dec_a_id}/refresh")).json(&json!({})).json_ok().await;
    assert_eq!((&ref17["ok"], &ref17["hydrated"], &ref17["refreshed"]), (&json!(true), &json!(true), &json!(true)));
    assert_eq!(
        http.post(&format!("/api/desk/decisions/{dec_b_id}/refresh")).json(&json!({})).status().await,
        StatusCode::BAD_GATEWAY,
        "explicit Refresh on failed Kageha poll must return 502 instead of hydrated:true from cache"
    );

    // 2. P1-2(A) + sync thread_id + explicit /new identity
    let aud = db::persist_media_blob(&db, &media_dir, DEFAULT_TENANT, "clip.webm", "audio/webm", b"OggS-audio", 600_000, true).unwrap();
    let send_json = http.post("/api/desk/send").json(&json!({
        "text": "/new Summarize voice", "ephemeral_audio": true, "client_send_id": "tok-only-1",
        "media": [{"token": aud.token}]
    })).json_ok().await;
    assert!(send_json["thread_id"].as_str().is_some_and(|s| !s.is_empty()), "sync send must return thread_id: {send_json}");
    assert!(!aud.path.exists() && blob_count(&db, &aud.token) == 0, "token-only ephemeral audio must burn");

    let n1 = http.post("/api/desk/send").json(&json!({"text": "/new", "client_send_id": "new-1"})).json_ok().await;
    let n2 = http.post("/api/desk/send").json(&json!({"text": "/new", "client_send_id": "new-2"})).json_ok().await;
    let (tid1, tid2) = (n1["thread_id"].as_str().unwrap_or(""), n2["thread_id"].as_str().unwrap_or(""));
    assert!(!tid1.is_empty() && !tid2.is_empty() && tid1 != tid2, "two /new calls must return distinct durable thread_ids: {n1} vs {n2}");

    // 3. P1-3: Desk DELETE /api/desk/schedules/{id} enforces revision CAS + shared positive deletion receipt validation
    assert_eq!(http.delete("/api/desk/schedules/job_1").status().await, StatusCode::BAD_REQUEST, "Desk DELETE missing expected_revision must reject");
    assert_eq!(http.delete("/api/desk/schedules/job_1").json(&json!({"expected_revision": null})).status().await, StatusCode::BAD_REQUEST, "Desk DELETE null expected_revision must reject");
    assert_eq!(http.delete("/api/desk/schedules/job_1?expected_revision=abc").status().await, StatusCode::BAD_REQUEST, "Desk DELETE corrupt expected_revision must reject");
    for bad in [json!({}), json!({"ok": true}), json!({"deleted": "wrong_id"}), json!({"deleted": null}), json!({"deleted": 0}), json!({"deleted": {}}), json!({"ok": true, "deleted": false})] {
        *sched_del_resp.lock().unwrap() = bad.clone();
        assert_eq!(http.delete("/api/desk/schedules/job_1?expected_revision=4").status().await, StatusCode::BAD_GATEWAY, "Desk DELETE must reject {bad}");
    }
    *sched_del_resp.lock().unwrap() = json!({"deleted": "job_1"});
    assert_eq!(http.delete("/api/desk/schedules/job_1?expected_revision=4").json_ok().await["deleted"], "job_1");

    // 4. P1-4: Serialized full -> ask sync + concurrent unrelated timezone update NEVER restores full!
    let f1 = http.put("/api/desk/settings").json(&json!({"autonomy": "full"})).json_ok();
    let f2 = async {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        http.put("/api/desk/settings").json(&json!({"autonomy": "ask"})).json_ok().await
    };
    let f3 = async {
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        http.put("/api/desk/settings").json(&json!({"timezone": "America/New_York"})).json_ok().await
    };
    let (r1, r2, r3) = tokio::join!(f1, f2, f3);
    assert_eq!((&r1["permissions_synced"], &r2["permissions_synced"]), (&json!(true), &json!(true)));
    assert!(r3.get("permissions_synced").is_none(), "unrelated timezone update must not report permissions_synced");
    let t_after = db::get_tenant(&db.lock().unwrap(), DEFAULT_TENANT).unwrap().unwrap();
    assert_eq!((t_after.autonomy.as_str(), t_after.timezone.as_str()), ("ask", "America/New_York"));
    let modes_snap = perm_modes.lock().unwrap().clone();
    assert_eq!(modes_snap.last().map(String::as_str), Some("ask"), "final remote policy must be ask: {modes_snap:?}");

    fail_perms.store(true, Ordering::SeqCst);
    let r_fail = http.put("/api/desk/settings").json(&json!({"autonomy": "auto_review"})).json_ok().await;
    assert_eq!(r_fail["permissions_synced"], false);
    assert!(r_fail["permissions_sync_error"].as_str().is_some_and(|s| !s.is_empty()));

    // 5. Cycle 4 P0: Effective env runtime override MUST be targeted even when DB kageha_url is empty or stale!
    let env_hits = Arc::new(AtomicUsize::new(0));
    let stale_hits = Arc::new(AtomicUsize::new(0));
    let (eh, sh) = (env_hits.clone(), stale_hits.clone());
    let env_addr = spawn_router(Router::new().route("/api/permissions", post(move |Json(b): Json<Value>| {
        let h = eh.clone();
        async move { h.fetch_add(1, Ordering::SeqCst); Json(crate::integration_tests::mock_perm_snapshot(&b)) }
    }))).await;
    let stale_addr = spawn_router(Router::new().route("/api/permissions", post(move |Json(b): Json<Value>| {
        let h = sh.clone();
        async move { h.fetch_add(1, Ordering::SeqCst); Json(crate::integration_tests::mock_perm_snapshot(&b)) }
    }))).await;

    let dir_env = tempfile::tempdir().unwrap();
    let cfg_env = mock_cfg(dir_env.path(), Some(format!("http://{env_addr}")), Some("env-tok"));
    let db_env = db::open(&dir_env.path().join("yori.sqlite")).unwrap();
    db::ensure_default_tenant(&db_env.lock().unwrap(), "", "", "UTC", 22, 8).unwrap();
    let http_env = TestHttp::bearer(spawn_yori(db_env.clone(), Arc::new(cfg_env), Arc::new(ChannelQueues::default()), "boot-env").await, "boot-env");
    // Empty persisted URL with active env runtime -> MUST hit env_addr!
    let r_env1 = http_env.put("/api/desk/settings").json(&json!({"autonomy": "ask"})).json_ok().await;
    assert_eq!((&r_env1["permissions_synced"], env_hits.load(Ordering::SeqCst)), (&json!(true), 1));
    // Conflicting stale persisted URL with active env runtime -> MUST hit env_addr, NEVER stale_addr!
    db_env.lock().unwrap().execute("UPDATE tenants SET kageha_url=?1 WHERE id='default'", [format!("http://{stale_addr}")]).unwrap();
    let r_env2 = http_env.put("/api/desk/settings").json(&json!({"autonomy": "auto_review"})).json_ok().await;
    assert_eq!((&r_env2["permissions_synced"], env_hits.load(Ordering::SeqCst), stale_hits.load(Ordering::SeqCst)), (&json!(true), 2, 0));

    // Unconfigured runtime (both env and DB empty) -> MUST report permissions_synced: false!
    let dir_unconf = tempfile::tempdir().unwrap();
    let cfg_unconf = mock_cfg(dir_unconf.path(), None, None);
    let db_unconf = db::open(&dir_unconf.path().join("yori.sqlite")).unwrap();
    db::ensure_default_tenant(&db_unconf.lock().unwrap(), "", "", "UTC", 22, 8).unwrap();
    let http_unconf = TestHttp::bearer(spawn_yori(db_unconf, Arc::new(cfg_unconf), Arc::new(ChannelQueues::default()), "boot-unconf").await, "boot-unconf");
    let r_unconf = http_unconf.put("/api/desk/settings").json(&json!({"autonomy": "ask"})).json_ok().await;
    assert_eq!(r_unconf["permissions_synced"], false);
    assert!(r_unconf["permissions_sync_error"].as_str().is_some_and(|s| !s.is_empty()));

    // 6. Cycle 5 P0: Reopening a preexisting user_version=9 DB missing v10 columns/index MUST migrate to v10 and accept /new!
    fail_perms.store(false, Ordering::SeqCst);
    let dir_v9 = tempfile::tempdir().unwrap();
    let v9_path = dir_v9.path().join("yori.sqlite");
    {
        let db_seed = db::open(&v9_path).unwrap();
        let conn = db_seed.lock().unwrap();
        conn.execute_batch(
            "ALTER TABLE inbound_requests DROP COLUMN ingested_media_tokens_json;
             ALTER TABLE outbox DROP COLUMN validation_pending_since;
             DROP INDEX IF EXISTS idx_outbox_fifo_acct_cover;
             PRAGMA user_version = 9;",
        ).unwrap();
    }
    let db_upgraded = db::open(&v9_path).unwrap();
    {
        let conn = db_upgraded.lock().unwrap();
        let uv: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        let idx_ok: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_outbox_fifo_acct_cover')",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!((uv, idx_ok), (db::SCHEMA_USER_VERSION, true));
        db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "tok", "UTC", 22, 8).unwrap();
    }
    let cfg_v9 = mock_cfg(dir_v9.path(), Some(format!("http://{mock_addr}")), Some("tok"));
    let http_v9 = TestHttp::bearer(spawn_yori(db_upgraded, Arc::new(cfg_v9), Arc::new(ChannelQueues::default()), "boot-v9").await, "boot-v9");
    let v9_new = http_v9.post("/api/desk/send").json(&json!({"text": "/new", "client_send_id": "v9-upg-new"})).json_ok().await;
    assert!(v9_new["thread_id"].as_str().is_some_and(|s| !s.is_empty()), "upgraded v9->v11 DB must accept /new cleanly: {v9_new}");

    // 6b. Reopening an existing v10 DB (missing media_blobs.ephemeral) MUST migrate to v11,
    //     default legacy blobs to ephemeral=false, and support new ephemeral=true blobs cleanly!
    let dir_v10 = tempfile::tempdir().unwrap();
    let v10_path = dir_v10.path().join("yori.sqlite");
    let v10_media = dir_v10.path().join("media");
    std::fs::create_dir_all(&v10_media).unwrap();
    let legacy_tok = {
        let db10 = db::open(&v10_path).unwrap();
        {
            let conn = db10.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{mock_addr}"), "tok", "UTC", 22, 8).unwrap();
        }
        let legacy = db::persist_media_blob(&db10, &v10_media, DEFAULT_TENANT, "legacy.webm", "audio/webm", b"OggS-leg", 600_000, false).unwrap();
        db10.lock().unwrap().execute_batch("ALTER TABLE media_blobs DROP COLUMN ephemeral; PRAGMA user_version = 10;").unwrap();
        legacy.token
    };
    let db_v11 = db::open(&v10_path).unwrap();
    {
        let conn = db_v11.lock().unwrap();
        assert_eq!(conn.query_row::<i64, _, _>("PRAGMA user_version", [], |r| r.get(0)).unwrap(), db::SCHEMA_USER_VERSION);
        let leg_meta = db::lookup_media_blob(&conn, DEFAULT_TENANT, &legacy_tok, db::now_ms()).expect("legacy blob readable after v10->v11 migration");
        assert!(!leg_meta.ephemeral, "pre-migration v10 blobs must fail-safe to ephemeral=false");
    }
    let fresh_eph = db::persist_media_blob(&db_v11, &v10_media, DEFAULT_TENANT, "fresh.webm", "audio/webm", b"OggS-new", 600_000, true).unwrap();
    assert!(db::lookup_media_blob(&db_v11.lock().unwrap(), DEFAULT_TENANT, &fresh_eph.token, db::now_ms()).unwrap().ephemeral);

    // 7. Cycle 5 P1: Startup global permission sync skips on lookup failure and obeys superseding full -> ask under autonomy_lock!
    let startup_modes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sm_c = startup_modes.clone();
    let startup_addr = spawn_router(Router::new().route("/api/permissions", post(move |Json(b): Json<Value>| {
        let log = sm_c.clone();
        async move {
            if let Some(m) = b["mode"].as_str() { log.lock().unwrap().push(m.to_string()); }
            Json(crate::integration_tests::mock_perm_snapshot(&b))
        }
    }))).await;
    let dir_st = tempfile::tempdir().unwrap();
    let cfg_st = mock_cfg(dir_st.path(), Some(format!("http://{startup_addr}")), Some("tok"));
    let db_st = db::open(&dir_st.path().join("yori.sqlite")).unwrap();
    {
        let conn = db_st.lock().unwrap();
        db::ensure_default_tenant(&conn, &format!("http://{startup_addr}"), "tok", "UTC", 22, 8).unwrap();
        conn.execute("UPDATE tenants SET autonomy='full' WHERE id='default'", []).unwrap();
    }
    let queues_st = Arc::new(ChannelQueues::default());
    // Hold autonomy_lock while superseding owner update changes full -> ask; startup must wait and sync ask!
    let hold_guard = queues_st.autonomy_lock(DEFAULT_TENANT).lock_owned().await;
    let (db_s2, cfg_s2, q_s2) = (db_st.clone(), cfg_st.clone(), queues_st.clone());
    let startup_task = tokio::spawn(async move { crate::sync_startup_global_permissions(&db_s2, &cfg_s2, &q_s2).await });
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    db_st.lock().unwrap().execute("UPDATE tenants SET autonomy='ask' WHERE id='default'", []).unwrap();
    drop(hold_guard);
    assert!(startup_task.await.unwrap().is_some());
    assert_eq!(startup_modes.lock().unwrap().clone(), vec!["ask".to_string()]);
    // Failed lookup (dropped tenants table) -> startup MUST skip synchronization (0 additional remote calls)!
    db_st.lock().unwrap().execute_batch("PRAGMA foreign_keys = OFF; DROP TABLE tenants;").unwrap();
    assert!(crate::sync_startup_global_permissions(&db_st, &cfg_st, &queues_st).await.is_none());
    assert_eq!(startup_modes.lock().unwrap().len(), 1, "failed lookup must never reapply stale autonomy");
}

#[tokio::test]
async fn thread_rename_word_boundary_titles_attachment_replay_and_honest_usage() {
    let chat_log: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let upload_hits = Arc::new(AtomicUsize::new(0));
    let (cl, uh) = (chat_log.clone(), upload_hits.clone());
    let mock_addr = spawn_router(
        mock_session_perms("sess_r2")
            .route("/api/sessions/{sid}/upload", post(move || {
                let h = uh.clone();
                async move { h.fetch_add(1, Ordering::SeqCst); Json(json!({"path": "uploads/q2.csv"})) }
            }))
            .route("/api/chat/stream", post(move |Json(b): Json<Value>| {
                let l = cl.clone();
                async move {
                    let n = { let mut g = l.lock().unwrap(); g.push(b); g.len() };
                    Json(json!({"turn_id": format!("turn_r2_{n}"), "answer": format!("Analyzed #{n}.")}))
                }
            })),
    ).await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = mock_cfg(dir.path(), Some(format!("http://{mock_addr}")), Some("tok"));
    let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
    let media_dir = dir.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();
    db::ensure_default_tenant(&db.lock().unwrap(), &format!("http://{mock_addr}"), "tok", "UTC", 22, 8).unwrap();
    let http = TestHttp::bearer(spawn_yori(db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), "boot-r2").await, "boot-r2");

    // 1. Word-boundary title truncation: exact-limit + overflow, exact-limit no-overflow, ordinary overflow, single oversized word, Unicode
    assert_eq!(crate::router::summarize_title("Help me plan a calm weekend with family visiting Saturday"), "Help me plan a calm weekend with family…");
    assert_eq!(crate::router::summarize_title("Help me plan a calm weekend with family visiting"), "Help me plan a calm weekend with family visiting");
    assert_eq!(crate::router::summarize_title("Read my attached q2_expenses.csv. What's the exact USD total?"), "Read my attached q2_expenses.csv. What's the…");
    let oversized = crate::router::summarize_title(&"a".repeat(60));
    assert_eq!((oversized.chars().count(), oversized.ends_with('…')), (48, true));
    let exact_single = crate::router::summarize_title(&format!("{} extra", "b".repeat(48)));
    assert_eq!((exact_single.chars().count(), exact_single.ends_with('…')), (48, true));
    let uni_exact = "Café 東京 résumé naïve itinerary planning weekend!"; // 48 Unicode chars
    assert_eq!(uni_exact.chars().count(), 48);
    assert_eq!(crate::router::summarize_title(uni_exact), uni_exact);
    assert_eq!(crate::router::summarize_title(&format!("{uni_exact} Kyoto")), "Café 東京 résumé naïve itinerary planning…");

    // 2. Thread rename (PATCH /api/desk/threads/{id}): 400 empty, 404 unknown, 120-char exact-limit word boundary, 200 valid & preserved across sends
    let created = http.post("/api/desk/send").json(&json!({"text": "/new", "client_send_id": "r2-t-new"})).json_ok().await;
    let tid = created["thread_id"].as_str().unwrap().to_string();
    assert_eq!(http.patch(&format!("/api/desk/threads/{tid}")).json(&json!({"title": "   "})).status().await, StatusCode::BAD_REQUEST);
    assert_eq!(http.patch("/api/desk/threads/thr_missing").json(&json!({"title": "Nope"})).status().await, StatusCode::NOT_FOUND);
    let exact_120 = format!("{} tenchars10", "word ".repeat(22).trim_end()); // 109 + 1 + 10 = 120
    assert_eq!(exact_120.chars().count(), 120);
    assert_eq!(http.patch(&format!("/api/desk/threads/{tid}")).json(&json!({"title": exact_120})).json_ok().await["title"], exact_120);
    let over_120 = http.patch(&format!("/api/desk/threads/{tid}")).json(&json!({"title": format!("{exact_120} extra")})).json_ok().await;
    assert_eq!(over_120["title"], format!("{}…", "word ".repeat(22).trim_end()));
    let renamed = http.patch(&format!("/api/desk/threads/{tid}")).json(&json!({"title": "Q2   Finance  Review"})).json_ok().await;
    assert_eq!((&renamed["ok"], &renamed["title"]), (&json!(true), &json!("Q2 Finance Review")));

    // 3. Attachment-aware Think Harder (replay_message_id): restores valid blob, discloses missing blob after deletion, reports requested_reasoning_effort
    let csv = db::persist_media_blob(&db, &media_dir, DEFAULT_TENANT, "q2.csv", "text/csv", b"item,usd\na,100\n", 600_000, false).unwrap();
    let first = http.post("/api/desk/send").json(&json!({
        "thread_id": tid, "text": "Sum q2.csv", "reasoning_effort": "low", "client_send_id": "r2-csv-1",
        "media": [{"token": csv.token, "filename": "q2.csv"}]
    })).json_ok().await;
    assert_eq!(first["requested_reasoning_effort"], "low");
    assert_eq!(db::get_thread(&db.lock().unwrap(), &tid).unwrap().unwrap().title, "Q2 Finance Review", "custom title must survive turns");
    let msgs = http.get(&format!("/api/desk/messages?thread_id={tid}&limit=10")).json_ok().await;
    let out_id = msgs["messages"].as_array().unwrap().iter().find(|m| m["direction"] == "out" && m["can_think_harder"] == true).unwrap()["id"].as_str().unwrap().to_string();

    // Replay while CSV still exists -> restores attachment & ignores spoofed text/media
    let rep_ok = http.post("/api/desk/send").json(&json!({
        "thread_id": tid, "replay_message_id": out_id, "text": "SPOOFED", "media": [{"token": "spoof"}],
        "reasoning_effort": "high", "client_send_id": "r2-rep-1"
    })).json_ok().await;
    assert_eq!((&rep_ok["restored_attachments"], &rep_ok["missing_attachments"], &rep_ok["requested_reasoning_effort"]),
        (&json!(1), &json!([]), &json!("high")));
    assert_eq!(upload_hits.load(Ordering::SeqCst), 2, "replay must re-ingest restored CSV attachment");

    // Delete CSV, then replay again -> honestly discloses missing attachment in response AND prompt
    assert_eq!(http.delete(&format!("/api/desk/files/{}", csv.token)).status().await, StatusCode::OK);
    let rep_miss = http.post("/api/desk/send").json(&json!({
        "thread_id": tid, "replay_message_id": out_id, "reasoning_effort": "medium", "client_send_id": "r2-rep-2"
    })).json_ok().await;
    assert_eq!((&rep_miss["restored_attachments"], &rep_miss["missing_attachments"]), (&json!(0), &json!(["q2.csv"])));
    let last_prompt = chat_log.lock().unwrap().last().unwrap()["message"].as_str().unwrap().to_string();
    assert!(last_prompt.contains("no longer available locally") && last_prompt.contains("q2.csv") && last_prompt.contains("Sum q2.csv"), "got: {last_prompt}");

    // 4. Honest usage summary: formatted numbers + explicit `other` bucket reconciling total tasks
    {
        let conn = db.lock().unwrap();
        let u = json!({"used_model_calls": 1200, "reported_input_tokens": 1234567, "reported_output_tokens": 89012, "cached_tokens": 600000, "input_usage_calls": 1200, "output_usage_calls": 1200, "cache_usage_calls": 1200, "cost_usd": 1.25});
        for (i, st) in [("u1", "verified"), ("u2", "failed"), ("u3", "partial")] {
            conn.execute(
                "INSERT INTO inbound_requests(id,tenant_id,channel_id,peer_id,client_request_id,thread_id,kageha_session_id,turn_id,raw_text,media_json,admission_state,result_status,received_at,created_at,updated_at)
                 VALUES(?1,'default','desk','owner',?1,?2,'sess_r2',?1,'t','[]','finished',?3,1000,1000,1000)",
                rusqlite::params![i, tid, st],
            ).unwrap();
            db::record_inbound_usage(&conn, i, Some(&tid), &u, &[]).unwrap();
        }
    }
    let usage_res = http.post("/api/desk/send").json(&json!({"thread_id": tid, "text": "usage", "client_send_id": "r2-usage"})).json_ok().await;
    let urep = usage_res["reply"].as_str().unwrap();
    assert!(urep.contains("Workspace usage (all time): 6 tasks (4 ok, 1 failed, 1 other)"), "got: {urep}");
    assert!(urep.contains("3,600 calls") && urep.contains("3,703,701 in") && urep.contains("267,036 out"), "got: {urep}");

    // 5. mixed saved audio (both fresh 7d AND near-expiry 10m remaining with malicious client flag!)
    //    + genuine ephemeral recording + doc burns ONLY the genuinely ephemeral recording.
    let saved_aud = db::persist_media_blob(&db, &media_dir, DEFAULT_TENANT, "saved.webm", "audio/webm", b"OggS-saved", 7 * 86_400_000, false).unwrap();
    let near_exp_saved = db::persist_media_blob(&db, &media_dir, DEFAULT_TENANT, "near_exp.webm", "audio/webm", b"OggS-near", 10 * 60_000, false).unwrap();
    let eph_aud = db::persist_media_blob(&db, &media_dir, DEFAULT_TENANT, "meeting.webm", "audio/webm", b"OggS-eph", 30 * 60_000, true).unwrap();
    let keep_doc = db::persist_media_blob(&db, &media_dir, DEFAULT_TENANT, "notes.txt", "text/plain", b"hello", 7 * 86_400_000, false).unwrap();
    http.post("/api/desk/send").json(&json!({
        "thread_id": tid, "text": "Synthesize meeting with reference clips", "ephemeral_audio": true,
        "client_send_id": "r3-mixed-audio-1",
        "media": [
            {"token": saved_aud.token, "filename": "saved.webm", "mime_type": "audio/webm"},
            {"token": near_exp_saved.token, "filename": "near_exp.webm", "mime_type": "audio/webm", "ephemeral_audio": true},
            {"token": eph_aud.token, "filename": "meeting.webm", "mime_type": "audio/webm", "ephemeral_audio": true},
            {"token": keep_doc.token, "filename": "notes.txt", "mime_type": "text/plain"}
        ]
    })).json_ok().await;
    assert!(!eph_aud.path.exists() && blob_count(&db, &eph_aud.token) == 0, "ephemeral meeting recording must burn");
    assert!(saved_aud.path.is_file() && blob_count(&db, &saved_aud.token) == 1, "previously saved audio must NEVER be burned");
    assert!(near_exp_saved.path.is_file() && blob_count(&db, &near_exp_saved.token) == 1, "near-expiry saved audio must NEVER be burned even with explicit ephemeral flag");
    assert!(keep_doc.path.is_file() && blob_count(&db, &keep_doc.token) == 1, "co-attached document must NEVER be burned");

    // 6. overview pending_requests carries thread_id for strict per-thread isolation
    //    bare "new topic: " WITH attachment must open a new thread and process the attachment (never drop it!).
    let nt_file = db::persist_media_blob(&db, &media_dir, DEFAULT_TENANT, "agenda.txt", "text/plain", b"Q1 goals", 600_000, false).unwrap();
    let nt_res = http.post("/api/desk/send").json(&json!({
        "thread_id": tid, "text": "new topic:   ", "client_send_id": "r36-newtopic-att",
        "media": [{"token": nt_file.token, "filename": "agenda.txt", "mime_type": "text/plain"}]
    })).json_ok().await;
    let nt_tid = nt_res["thread_id"].as_str().unwrap_or("");
    assert!(!nt_tid.is_empty() && nt_tid != tid, "bare new topic with attachment must open a fresh thread: {nt_res}");
    assert_ne!(nt_res["reply"].as_str().unwrap_or(""), "Fresh thread ready — what's on your mind?", "attachment must be processed by Kageha, not dropped by bare NewTopic(None)");
    {
        let conn = db.lock().unwrap();
        conn.execute(
            "INSERT INTO inbound_requests(id,tenant_id,channel_id,peer_id,client_request_id,thread_id,kageha_session_id,raw_text,media_json,admission_state,received_at,created_at,updated_at)
             VALUES('req_r3_iso','default','desk','owner','cr_r3_iso',?1,'sess_r2','still running','[]','accepted',?2,?2,?2)",
            rusqlite::params![tid, db::now_ms()],
        ).unwrap();
    }
    let ov_r3 = http.get(&format!("/api/desk/overview?thread_id={tid}")).json_ok().await;
    let pr = ov_r3["pending_requests"].as_array().unwrap().iter().find(|r| r["id"] == "req_r3_iso").expect("pending request present");
    assert_eq!(pr["thread_id"], tid);
}

#[tokio::test]
async fn audit_regressions_backend_matrix() {
    use crate::integration_tests::{mem_tenant, seed_link_row};
    use axum::{extract::Path as AxPath, http::StatusCode, routing::{get, post}, Json, Router};
    use std::sync::{Arc, Mutex};

    let dir = tempfile::tempdir().unwrap();
    let media_dir = dir.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();

    // 1. C-P0-3: reqwest error classification strips bot token URLs cleanly
    let bad_url = "http://127.0.0.1:1/bot999999:SUPER_SECRET_TG_TOKEN/sendMessage";
    let req_err = reqwest::Client::new().get(bad_url).send().await.unwrap_err();
    let classified = format!("{:?}", crate::channels::classify_reqwest_error("telegram sendMessage", req_err));
    assert!(!classified.contains("SUPER_SECRET_TG_TOKEN") && !classified.contains("/bot999999"), "token leaked: {classified}");

    // 2. C-P1-5: Revoking a preferred link and re-verifying heals owner_preferences.preferred_link_id
    {
        let db = db::open_memory().unwrap();
        let mut conn = db.lock().unwrap();
        let now = db::now_ms();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let (c1, _) = crate::auth::issue_channel_link_challenge(&conn, "sec", "default", "telegram", "bot", "42", "private", "owner", 600_000).unwrap();
        let l1 = crate::auth::verify_channel_link_from_channel_with_sender(&mut conn, "sec", "telegram", "bot", "42", Some("42"), "private", &c1, "TG1").unwrap();
        assert_eq!(db::get_preferred_link_id(&conn, "default").unwrap().as_deref(), Some(l1.id.as_str()));
        conn.execute("UPDATE verified_channel_links SET status='revoked', revoked_at=?1 WHERE id=?2", rusqlite::params![now, l1.id]).unwrap();
        let (c2, _) = crate::auth::issue_channel_link_challenge(&conn, "sec", "default", "telegram", "bot", "42", "private", "owner", 600_000).unwrap();
        let l2 = crate::auth::verify_channel_link_from_channel_with_sender(&mut conn, "sec", "telegram", "bot", "42", Some("42"), "private", &c2, "TG2").unwrap();
        assert_eq!(db::get_preferred_link_id(&conn, "default").unwrap().as_deref(), Some(l2.id.as_str()), "re-verify must heal revoked preferred_link_id");
    }

    // 3. X-P1-04 & X-P2-04: Steered replay picks original prompt + attachments (with chronological amendment) & supports +New `/new ...`
    {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let t = db::create_thread(&conn, "default", "desk", "owner", "sess_st", "Sales").unwrap();
        conn.execute(
            "INSERT INTO inbound_requests(id,tenant_id,channel_id,peer_id,client_request_id,thread_id,kageha_session_id,turn_id,raw_text,media_json,admission_state,result_status,received_at,created_at,updated_at)
             VALUES('r_orig','default','desk','owner','c_orig',?1,'sess_st','turn_1','/new Analyze sales report','[{\"token\":\"tok_csv\",\"filename\":\"sales.csv\"}]','finished','verified',1000,1000,1000)",
            rusqlite::params![t.id],
        ).unwrap();
        conn.execute(
            "INSERT INTO inbound_requests(id,tenant_id,channel_id,peer_id,client_request_id,thread_id,kageha_session_id,turn_id,raw_text,media_json,admission_state,result_status,received_at,created_at,updated_at)
             VALUES('r_steer','default','desk','owner','c_steer',?1,'sess_st','turn_1','Only May','[]','steered_applied','verified',2000,2000,2000)",
            rusqlite::params![t.id],
        ).unwrap();
        let out_mid = db::record_message(&conn, "default", &t.id, "desk", None, "out", "May margin is 42%", &[], None).unwrap();
        conn.execute("UPDATE messages SET turn_id='turn_1' WHERE id=?1", [&out_mid]).unwrap();
        let origin = db::resolve_verified_replay_origin(&conn, "default", &out_mid).unwrap().expect("replay origin");
        assert!(origin.2.contains("Analyze sales report") && origin.2.contains("Only May") && !origin.2.starts_with("/new "), "got: {}", origin.2);
        assert!(origin.3.contains("sales.csv"), "original attachment lost: {}", origin.3);
        assert!(crate::router::parse_control(&origin.2).is_none());
    }

    // 4. X-P1-03 & X-P1-11: Stranded steering reconciliation + expired ephemeral media cleanup
    {
        let db = db::open_memory().unwrap();
        let conn = db.lock().unwrap();
        let now = db::now_ms();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let t = db::create_thread(&conn, "default", "desk", "owner", "sess_r", "Work").unwrap();
        conn.execute(
            "INSERT INTO inbound_requests(id,tenant_id,channel_id,peer_id,client_request_id,thread_id,kageha_session_id,turn_id,raw_text,media_json,admission_state,result_status,received_at,created_at,updated_at)
             VALUES('r_str','default','desk','owner','c_str',?1,'sess_r','turn_old','Only May','[]','steered_queued',NULL,?2,?2,?2)",
            rusqlite::params![t.id, now - 600_000],
        ).unwrap();
        assert_eq!(db::reconcile_stranded_steered_requests(&conn, now), 1);
        let (adm, rs): (String, Option<String>) = conn.query_row("SELECT admission_state, result_status FROM inbound_requests WHERE id='r_str'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((adm.as_str(), rs.as_deref()), ("steer_uncertain", Some("unconfirmed")));
        drop(conn);
        let expired = db::persist_media_blob(&db, &media_dir, "default", "old.webm", "audio/webm", b"OggS", -1000, true).unwrap();
        let fresh = db::persist_media_blob(&db, &media_dir, "default", "new.webm", "audio/webm", b"OggS", 600_000, true).unwrap();
        let conn = db.lock().unwrap();
        assert_eq!(db::cleanup_expired_media_blobs(&conn, now, 50), 1);
        assert!(!expired.path.exists() && fresh.path.is_file());
    }

    // 5. X-P1-05, X-P1-07, X-P1-08, X-P1-09: Desk API contracts (autonomy CAS, schedule receipts, profile guard, browser lease return)
    let lease_returns = Arc::new(Mutex::new(Vec::<Value>::new()));
    let profile_puts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let sched_reply = Arc::new(Mutex::new(json!({})));
    let profile_get_fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let lease_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (lr, pp, sr, pgf, lok) = (lease_returns.clone(), profile_puts.clone(), sched_reply.clone(), profile_get_fail.clone(), lease_ok.clone());
    let mock = Router::new()
        .route("/api/permissions", post(|Json(b): Json<Value>| async move { Json(crate::integration_tests::mock_perm_snapshot(&b)) }))
        .route("/api/schedules", post(move || { let sr = sr.clone(); async move { Json(sr.lock().unwrap().clone()) } }))
        .route("/api/owner-profile", get(move || {
            let pgf = pgf.clone();
            async move {
                if pgf.load(Ordering::SeqCst) { (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "down"}))) }
                else { (StatusCode::OK, Json(json!({"profile": {"name": "A", "revision": 2}}))) }
            }
        }).put(move |Json(b): Json<Value>| {
            let pp = pp.clone();
            async move { pp.lock().unwrap().push(b); (StatusCode::BAD_REQUEST, Json(json!({"error": "expected_revision unsupported"}))) }
        }))
        .route("/api/sessions/{sid}/browser/lease", post(move |AxPath(_sid): AxPath<String>, Json(b): Json<Value>| {
            let (lr, lok) = (lr.clone(), lok.clone());
            async move {
                lr.lock().unwrap().push(b);
                if lok.load(Ordering::SeqCst) { (StatusCode::OK, Json(json!({"ok": true}))) }
                else { (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": "lease busy"}))) }
            }
        }));
    let addr = spawn_router(mock).await;
    let url = format!("http://{addr}");
    let (db, _) = mem_tenant(&url, "UTC", 22, 8);
    let mut cfg = Config::from_env();
    cfg.data_dir = dir.path().to_path_buf();
    let cfg = Arc::new(cfg);
    let queues = Arc::new(ChannelQueues::default());
    let http = TestHttp::bearer(spawn_yori(db.clone(), cfg.clone(), queues.clone(), "boot-p1").await, "boot-p1");

    // X-P1-05: Autonomy CAS 409 conflict & partial quiet-hours write preserves autonomy
    assert_eq!(http.put("/api/desk/settings").json(&json!({"autonomy": "ask"})).status().await, StatusCode::OK);
    let cas_409 = http.put("/api/desk/settings").json(&json!({"autonomy": "full", "expected_autonomy": "auto_review"})).response().await;
    assert_eq!(cas_409.status(), StatusCode::CONFLICT);
    assert_eq!(http.put("/api/desk/settings").json(&json!({"quiet_start": 23})).json_ok().await["autonomy"], "ask");

    // X-P1-07: Schedule mutation rejects empty {}, ok:false, missing create id, mismatched id, contradictory active state
    for bad in [json!({}), json!({"ok": false}), json!({"ok": true}), json!({"error": "bad"})] {
        *sched_reply.lock().unwrap() = bad.clone();
        assert_eq!(http.post("/api/desk/schedules").json(&json!({"name": "R", "instruction": "X"})).status().await, StatusCode::BAD_GATEWAY, "create must reject {bad}");
    }
    *sched_reply.lock().unwrap() = json!({"id": "wrong_id"});
    assert_eq!(http.post("/api/desk/schedules/job_1/pause").json(&json!({"expected_revision": 1})).status().await, StatusCode::BAD_GATEWAY);
    *sched_reply.lock().unwrap() = json!({"id": "job_1", "active": true});
    assert_eq!(http.post("/api/desk/schedules/job_1/pause").json(&json!({"expected_revision": 1})).status().await, StatusCode::BAD_GATEWAY);
    *sched_reply.lock().unwrap() = json!({"id": "job_1", "active": false});
    assert_eq!(http.post("/api/desk/schedules/job_1/pause").json(&json!({"expected_revision": 1})).status().await, StatusCode::OK);

    // X-P1-08: Profile PUT with expected_revision fails 502 on GET error and NEVER strips expected_revision on 400!
    profile_get_fail.store(true, Ordering::SeqCst);
    assert_eq!(http.put("/api/desk/profile").json(&json!({"name": "B", "expected_revision": 2})).status().await, StatusCode::BAD_GATEWAY);
    profile_get_fail.store(false, Ordering::SeqCst);
    assert_eq!(http.put("/api/desk/profile").json(&json!({"name": "B", "expected_revision": 2})).status().await, StatusCode::BAD_REQUEST);
    assert_eq!(profile_puts.lock().unwrap().len(), 1, "must NOT retry unguarded PUT after 400");
    assert_eq!(profile_puts.lock().unwrap()[0]["expected_revision"], 2);

    // X-P1-09: Desk thread resume on browser_handoff returns browser lease and fails closed on 502
    let bh_tid = {
        let conn = db.lock().unwrap();
        let t = db::create_thread(&conn, "default", "desk", "owner", "sess_bh", "Captcha").unwrap();
        db::update_thread_state(&conn, &t.id, "waiting", Some("browser_handoff:hf_1"), Some("turn_bh")).unwrap();
        db::upsert_pending_decision(&conn, "default", None, &t.id, "sess_bh", Some("turn_bh"), "browser_handoff", "hf_1", "Solve captcha", None, None, None).unwrap();
        t.id
    };
    assert_eq!(http.post(&format!("/api/desk/threads/{bh_tid}/control")).json(&json!({"action": "resume", "handoff_id": "hf_1"})).status().await, StatusCode::BAD_GATEWAY);
    lease_ok.store(true, Ordering::SeqCst);
    let ok_bh = http.post(&format!("/api/desk/threads/{bh_tid}/control")).json(&json!({"action": "resume", "handoff_id": "hf_1"})).json_ok().await;
    assert_eq!(ok_bh["browser_returned"], true);
    assert_eq!(lease_returns.lock().unwrap().last().unwrap()["action"], "return");
    assert_eq!(lease_returns.lock().unwrap().last().unwrap()["handoffId"], "hf_1");

    // 6. C-P1-4, X-P1-01, X-P1-02, C-P1-3, Live UAT 19-thread channel-first routing
    let decide_seen = Arc::new(Mutex::new(Vec::<Value>::new()));
    let decide_fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (ds, df) = (decide_seen.clone(), decide_fail.clone());
    let cancel_seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let cs = cancel_seen.clone();
    let q_ans_hits = Arc::new(AtomicUsize::new(0));
    let qah = q_ans_hits.clone();
    let r_mock = Router::new()
        .route("/api/decide", post(move |Json(b): Json<Value>| {
            let (ds, df) = (ds.clone(), df.clone());
            async move {
                ds.lock().unwrap().push(b.clone());
                if df.load(Ordering::SeqCst) { return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "timeout"}))); }
                let first_id = b["input"]["topics"][0]["id"].as_str().unwrap_or("").to_string();
                (StatusCode::OK, Json(json!({"ok": true, "value": {"action": "continue", "thread_id": first_id}})))
            }
        }))
        .route("/api/chat/cancel", post(move |Json(b): Json<Value>| {
            let cs = cs.clone();
            async move { cs.lock().unwrap().push(b["session_id"].as_str().unwrap_or("").into()); Json(json!({"ok": true})) }
        }))
        .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess_new_x"})) }))
        .route("/api/permissions", post(|Json(b): Json<Value>| async move { Json(crate::integration_tests::mock_perm_snapshot(&b)) }))
        .route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "turn_chat_1", "status": "verified", "assistant_text": "Found flights SFO-NYC"})) }))
        .route("/api/sessions/{sid}/turns/{tid}", get(|| async { Json(json!({"turn_id": "turn_chat_1", "status": "verified", "assistant_text": "Found flights SFO-NYC"})) }))
        .route("/api/sessions/{sid}/events", get(|| async { Json(json!({"events": [{"sequence": 1, "kind": "done", "payload": {"message": "Found flights SFO-NYC"}}], "next_after": 1, "has_more": false, "running": false})) }))
        .route("/api/sessions/{sid}/questions/{qid}", post(move || { let qah = qah.clone(); async move { qah.fetch_add(1, Ordering::SeqCst); Json(json!({"ok": true})) } }));
    let r_addr = spawn_router(r_mock).await;
    let r_url = format!("http://{r_addr}");
    let (rdb, _) = mem_tenant(&r_url, "UTC", 22, 8);
    let r_cfg = Arc::new(Config::from_env());
    let r_q = Arc::new(ChannelQueues::default());
    let now = db::now_ms();
    let (tg_tid, _desk_q_tid) = {
        let conn = rdb.lock().unwrap();
        seed_link_row(&conn, "lnk_tg_p1", "default", "owner", "telegram", "", "501", "TG", "active", now);
        seed_link_row(&conn, "lnk_wa_p1", "default", "owner", "whatsapp_qr", "", "502", "WA", "active", now);
        let tg = db::create_thread(&conn, "default", "telegram", "501", "sess_tg_1", "Loopback audit").unwrap();
        db::record_message(&conn, "default", &tg.id, "telegram", Some("tg_m_1"), "out", "Checked is_loopback_url", &[], None).unwrap();
        db::update_thread_state(&conn, &tg.id, "working", None, Some("turn_tg_1")).unwrap();
        for i in 0..18 {
            let d = db::create_thread(&conn, "default", "desk", "owner", &format!("sess_d_{i}"), &format!("Desk {i}")).unwrap();
            db::touch_thread_owner(&conn, "default", &d.id, now + 100 + i).unwrap();
        }
        let fresh_desk = db::create_thread(&conn, "default", "desk", "owner", "sess_d_fresh", "New topic").unwrap();
        db::touch_thread_owner(&conn, "default", &fresh_desk.id, now + 200).unwrap();
        let desk_q = db::create_thread(&conn, "default", "desk", "owner", "sess_dq", "Address Q").unwrap();
        db::update_thread_state(&conn, &desk_q.id, "waiting", Some("question:q_addr"), Some("turn_dq")).unwrap();
        db::touch_thread_owner(&conn, "default", &desk_q.id, now + 300).unwrap();
        (tg.id, desk_q.id)
    };

    // Quoted Telegram `stop` cancels sess_tg_1, NOT the newer Desk thread!
    let stop_msg = crate::channels::InboundMessage::new("default", "telegram", "501", "stop")
        .with_ids(Some("tg_stop_1".into()), Some("tg_m_1".into()), Some("501".into()));
    let stop_rep = crate::router::handle_inbound(rdb.clone(), r_cfg.clone(), r_q.clone(), stop_msg).await.unwrap();
    assert!(stop_rep.contains("Loopback audit"), "stop targeted wrong thread: {stop_rep}");
    assert_eq!(cancel_seen.lock().unwrap().as_slice(), &["sess_tg_1"]);

    // Restore tg thread to active, send Telegram follow-up behind 19 newer Desk threads -> topics[0] MUST be tg_tid (never fresh Desk "New topic")!
    db::update_thread_state(&rdb.lock().unwrap(), &tg_tid, "active", None, Some("turn_tg_1")).unwrap();
    let fu_msg = crate::channels::InboundMessage::new("default", "telegram", "501", "What about IPv6 ::ffff:127.0.0.1?")
        .with_ids(Some("tg_fu_1".into()), None, Some("501".into()));
    let _ = crate::router::handle_inbound(rdb.clone(), r_cfg.clone(), r_q.clone(), fu_msg).await.unwrap();
    let topics = decide_seen.lock().unwrap().last().unwrap()["input"]["topics"].as_array().unwrap().clone();
    assert_eq!(topics[0]["id"].as_str(), Some(tg_tid.as_str()), "same-channel thread must be topics[0]: {topics:?}");
    assert!(!topics.iter().any(|t| t["title"] == "New topic"), "blank cross-channel New topic stub must be excluded");

    // X-P1-02: Classifier timeout on fresh WhatsApp channel MUST NOT answer Desk's waiting question!
    decide_fail.store(true, Ordering::SeqCst);
    let wa_msg = crate::channels::InboundMessage::new("default", "whatsapp_qr", "502", "Remind me about lunch tomorrow")
        .with_ids(Some("wa_m_1".into()), None, Some("502".into()));
    let _ = crate::router::handle_inbound(rdb.clone(), r_cfg.clone(), r_q.clone(), wa_msg).await.unwrap();
    assert_eq!(q_ans_hits.load(Ordering::SeqCst), 0, "classifier failure must NEVER answer cross-channel question");

    // C-P1-3: Bare "Search for flights from SFO to NYC" with 0 history hits reaches Kageha instead of local "No messages matched"
    let s_msg = crate::channels::InboundMessage::new("default", "telegram", "501", "Search for flights from SFO to NYC")
        .with_ids(Some("tg_search_1".into()), None, Some("501".into()));
    let s_rep = crate::router::handle_inbound(rdb.clone(), r_cfg.clone(), r_q.clone(), s_msg).await.unwrap();
    assert!(s_rep.contains("Found flights SFO-NYC"), "bare search with 0 hits must reach Kageha: {s_rep}");
}
