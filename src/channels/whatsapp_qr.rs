use crate::channels::{
    classify_http_status_with_retry_after, classify_reqwest_error, extract_retry_after_header,
    pick_str, rate_or_fail_obs, read_body_or_uncertain, ChannelSendError, InboundMessage,
    TransportObservation,
};
use crate::config::WhatsappQrConfig;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

#[derive(Default)]
pub struct WhatsappSidecarManager {
    child: Mutex<Option<Child>>,
}

fn check_alive(guard: &mut Option<Child>) -> bool {
    if let Some(ref mut c) = *guard {
        if c.try_wait().ok().flatten().is_none() { return true; }
        *guard = None;
    }
    false
}

impl WhatsappSidecarManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn start(
        &self,
        data_dir: &Path,
        yori_bind: &str,
        port: u16,
        shared_secret: Option<&str>,
        allow_self: bool,
    ) -> Result<(), String> {
        let mut guard = self.child.lock().await;
        if check_alive(&mut guard) { return Ok(()); }
        let script = discover_sidecar_script(data_dir).ok_or_else(|| {
            format!(
                "WhatsApp sidecar script not found (expected sidecars/whatsapp-qr/server.mjs under repo or {}/sidecars/whatsapp-qr/)",
                data_dir.display()
            )
        })?;
        let sidecar_dir = script.parent().unwrap_or_else(|| Path::new("."));
        if !sidecar_dir.join("node_modules").is_dir() {
            return Err(format!("WhatsApp sidecar dependencies missing — run `npm --prefix {} install`", sidecar_dir.display()));
        }
        let node_bin = find_node_bin().ok_or("Node.js (`node`) not found in PATH")?;
        let auth_dir = data_dir.join("whatsapp-auth");
        let _ = std::fs::create_dir_all(&auth_dir);
        let local_yori = yori_bind.replace("0.0.0.0:", "127.0.0.1:").replace("[::]:", "127.0.0.1:");
        let mut cmd = Command::new(node_bin);
        cmd.arg(&script)
            .current_dir(sidecar_dir)
            .env_clear()
            .env("YORI_WHATSAPP_QR_PORT", port.to_string())
            .env("YORI_URL", format!("http://{local_yori}"))
            .env("YORI_WHATSAPP_AUTH_DIR", auth_dir)
            .env("YORI_WHATSAPP_ALLOW_SELF", if allow_self { "1" } else { "0" })
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        for key in [
            "PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL", "TZ",
            "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_OPTIONS", "NODE_EXTRA_CA_CERTS",
            "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
        ] {
            if let Some(val) = std::env::var_os(key) { cmd.env(key, val); }
        }
        if let Some(sec) = shared_secret { cmd.env("YORI_WHATSAPP_QR_SECRET", sec); }
        *guard = Some(cmd.spawn().map_err(|e| format!("Failed to start WhatsApp sidecar: {e}"))?);
        Ok(())
    }

    pub async fn stop(&self) {
        let child = self.child.lock().await.take();
        if let Some(mut c) = child {
            let _ = c.kill().await;
            let _ = c.wait().await;
        }
    }

    pub async fn is_running(&self) -> bool {
        check_alive(&mut *self.child.lock().await)
    }
}

pub fn probe_sidecar(data_dir: &Path) -> Result<(), String> {
    let script = discover_sidecar_script(data_dir).ok_or_else(|| {
        "WhatsApp QR sidecar isn't bundled in the single-binary install. Clone the repo and run `npm --prefix sidecars/whatsapp-qr install` (or set YORI_WHATSAPP_SIDECAR_SCRIPT).".to_string()
    })?;
    let sidecar_dir = script.parent().unwrap_or_else(|| Path::new("."));
    if !sidecar_dir.join("node_modules").is_dir() {
        return Err(format!("Install sidecar dependencies first: `npm --prefix {} install`", sidecar_dir.display()));
    }
    find_node_bin().ok_or_else(|| "Node.js (`node`) was not found on PATH.".to_string())?;
    Ok(())
}

fn discover_sidecar_script(data_dir: &Path) -> Option<PathBuf> {
    const REL: &str = "sidecars/whatsapp-qr/server.mjs";
    let mut candidates: Vec<PathBuf> = crate::config::env_path("YORI_WHATSAPP_SIDECAR_SCRIPT").into_iter().collect();
    candidates.push(data_dir.join(REL));
    if let Ok(cwd) = std::env::current_dir() { candidates.push(cwd.join(REL)); }
    if let Ok(exe) = std::env::current_exe() {
        candidates.extend(std::iter::successors(exe.parent(), |d| d.parent()).take(4).map(|d| d.join(REL)));
    }
    if let Ok(home) = std::env::var("HOME") { candidates.push(PathBuf::from(home).join(".yori").join(REL)); }
    candidates.into_iter().find(|p| p.is_file())
}

fn find_node_bin() -> Option<PathBuf> {
    let mut dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .into_iter()
        .flat_map(|v| std::env::split_paths(&v).collect::<Vec<_>>())
        .chain(["/opt/homebrew/bin", "/usr/local/bin"].into_iter().map(PathBuf::from))
        .collect();
    if let Ok(home) = std::env::var("HOME") {
        let h = PathBuf::from(&home);
        dirs.extend([".volta/bin", ".asdf/shims", ".local/share/mise/shims", ".local/bin"].map(|r| h.join(r)));
        if let Ok(entries) = std::fs::read_dir(h.join(".nvm/versions/node")) {
            let mut vers: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
            vers.sort_by(|a, b| b.cmp(a));
            dirs.extend(vers.into_iter().map(|d| d.join("bin")));
        }
    }
    dirs.into_iter().map(|d| d.join("node")).find(|p| crate::config::is_executable_file(p))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MediaPathError {
    Unsafe,
    TransientIo(String),
}

/// Validates that a local WhatsApp sidecar media path resolves strictly inside the
/// dedicated `yori-wa-media` temp directory, distinguishing permanent unsafe paths
/// (missing/traversal/symlink escape/non-file) from transient filesystem I/O failures.
pub(crate) fn validate_whatsapp_media_path(raw: &str) -> Result<PathBuf, MediaPathError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() { return Err(MediaPathError::Unsafe); }
    let candidate = std::fs::canonicalize(trimmed).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidInput => MediaPathError::Unsafe,
        _ => MediaPathError::TransientIo(format!("canonicalize attachment failed: {e}")),
    })?;
    let meta = std::fs::metadata(&candidate).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => MediaPathError::Unsafe,
        _ => MediaPathError::TransientIo(format!("stat attachment failed: {e}")),
    })?;
    if !meta.is_file() { return Err(MediaPathError::Unsafe); }
    let mut allowed_dirs = vec![std::env::temp_dir().join("yori-wa-media")];
    let tmp_fallback = PathBuf::from("/tmp/yori-wa-media");
    if !allowed_dirs.contains(&tmp_fallback) { allowed_dirs.push(tmp_fallback); }
    let mut transient_err = None;
    for dir in allowed_dirs {
        match std::fs::canonicalize(&dir) {
            Ok(root) if candidate.starts_with(&root) => return Ok(candidate),
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => transient_err = Some(format!("canonicalize media dir failed: {e}")),
        }
    }
    match transient_err {
        Some(msg) => Err(MediaPathError::TransientIo(msg)),
        None => Err(MediaPathError::Unsafe),
    }
}

fn sanitize_inbound_media(raw_media: Vec<Value>) -> Vec<Value> {
    raw_media
        .into_iter()
        .filter_map(|mut item| {
            let obj = item.as_object_mut()?;
            for forbidden in ["token", "local_path"] {
                obj.remove(forbidden);
            }
            if let Some(raw_path) = obj.get("path").and_then(|v| v.as_str()).map(str::to_string) {
                match validate_whatsapp_media_path(&raw_path) {
                    Ok(canonical) => match canonical.to_str() {
                        Some(s) => { obj.insert("path".into(), json!(s)); }
                        None => {
                            obj.remove("path");
                            obj.insert("download_error".into(), json!("Blocked unsafe WhatsApp attachment path"));
                        }
                    },
                    Err(MediaPathError::Unsafe) => {
                        obj.remove("path");
                        obj.insert("download_error".into(), json!("Blocked unsafe WhatsApp attachment path"));
                    }
                    Err(MediaPathError::TransientIo(_)) => {} // Retain `path` so staging retries with 503.
                }
            }
            Some(item)
        })
        .collect()
}

/// Persists inbound WhatsApp sidecar temp files into durable tenant-scoped `media_blobs`.
/// Permanent file validation issues (missing/empty/oversize/unsafe path) attach `download_error`,
/// whereas transient read/storage failures return `Err((staged_tokens, msg))` so the webhook can
/// roll back intake and return HTTP 503 for retry without losing the attachment.
pub fn stage_inbound_media(
    db: &crate::db::Db,
    cfg: &crate::config::Config,
    tenant_id: &str,
    media: &mut [Value],
) -> Result<Vec<String>, (Vec<String>, String)> {
    if media.is_empty() { return Ok(Vec::new()); }
    let (media_dir, mut dir_ready) = (cfg.media_dir(), false);
    let max_bytes = crate::config::policy::MAX_FILE_BYTES;
    let mut staged_tokens = Vec::new();
    for item in media.iter_mut() {
        let Some(obj) = item.as_object_mut() else { continue };
        let Some(raw_path) = obj.remove("path").and_then(|v| v.as_str().map(str::to_string)) else { continue };
        let canonical = match validate_whatsapp_media_path(&raw_path) {
            Ok(p) => p,
            Err(MediaPathError::Unsafe) => {
                obj.insert("download_error".into(), json!("Blocked unsafe WhatsApp attachment path"));
                continue;
            }
            Err(MediaPathError::TransientIo(msg)) => return Err((staged_tokens, msg)),
        };
        let fallback = canonical.file_name().and_then(|n| n.to_str()).unwrap_or("whatsapp-media.bin");
        let (filename, mime_type) = crate::channels::normalize_inbound_media_meta(obj, fallback);
        let bytes = match std::fs::metadata(&canonical) {
            Ok(m) if m.len() == 0 => { obj.insert("download_error".into(), json!(format!("{filename}: attachment file is empty"))); continue; }
            Ok(m) if m.len() > max_bytes as u64 => {
                obj.insert("download_error".into(), json!(format!("{filename} exceeds the {} MB upload limit", max_bytes / (1024 * 1024))));
                continue;
            }
            Ok(_) => match std::fs::read(&canonical) {
                Ok(b) if !b.is_empty() && b.len() <= max_bytes => b,
                Ok(_) => { obj.insert("download_error".into(), json!(format!("{filename}: attachment size invalid"))); continue; }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    obj.insert("download_error".into(), json!(format!("{filename}: attachment file missing")));
                    continue;
                }
                Err(e) => return Err((staged_tokens, format!("{filename}: transient read error ({e})"))),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                obj.insert("download_error".into(), json!(format!("{filename}: attachment file missing")));
                continue;
            }
            Err(e) => return Err((staged_tokens, format!("{filename}: transient stat error ({e})"))),
        };
        match crate::channels::persist_inbound_media_bytes(
            db, &media_dir, &mut dir_ready, tenant_id, obj, (&filename, &mime_type), &bytes,
        ) {
            Ok(tok) => staged_tokens.push(tok),
            Err(e) => return Err((staged_tokens, e)),
        }
    }
    Ok(staged_tokens)
}

/// Admits an inbound WhatsApp QR webhook message with explicit crash-safe staging:
/// 1. Resolves active verified link & enforces tenant status before touching disk.
/// 2. Unlinked or group messages never write to `media_blobs` and use ordinary deduped intake.
/// 3. Verified non-group media messages insert atomically in `admission_state='staging'` with a
///    fenced lease (`lease_generation`), returning `503` on active concurrent duplicates, reclaiming
///    expired `staging` rows on retry/restart, and fencing BOTH commit and rollback strictly by
///    `(id, tenant_id, admission_state='staging', lease_owner='wa-stage', lease_generation)`.
pub fn admit_inbound_whatsapp(
    db: &crate::db::Db,
    cfg: &crate::config::Config,
    msg: &mut InboundMessage,
    event_id: Option<&str>,
) -> Result<crate::db::IntakeOutcome, axum::http::StatusCode> {
    if msg.provider_account.is_empty() {
        msg.provider_account = "sidecar".to_string();
    }
    let resolve_link = msg.tenant_id == crate::db::DEFAULT_TENANT;
    let is_group = msg.conversation_kind == "group";
    crate::channels::run_staged_inbound(
        db, msg, event_id, "wa-stage", resolve_link, false,
        |verified, raw_media| {
            let has_stageable = raw_media.iter().any(|m| m.get("path").and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty()));
            if verified && !is_group && has_stageable {
                Some(raw_media.clone())
            } else {
                if !verified || is_group { raw_media.clear(); }
                None
            }
        },
        |tid, media| stage_inbound_media(db, cfg, tid, media),
    )
}

pub fn parse_webhook(payload: &Value, tenant_id: &str) -> Option<InboundMessage> {
    let peer_id = pick_str(&[&payload["peer_id"], &payload["from"]])?.to_string();
    let text = payload["text"].as_str().unwrap_or("").trim().to_string();
    let media = sanitize_inbound_media(payload["media"].as_array().cloned().unwrap_or_default());
    if text.is_empty() && media.is_empty() { return None; }
    let is_group = payload["is_group"].as_bool() == Some(true) || peer_id.ends_with("@g.us");
    let is_forwarded = payload["is_forwarded"].as_bool() == Some(true)
        || payload["isForwarded"].as_bool() == Some(true)
        || payload["forwarding_score"].as_u64().unwrap_or(0) > 0
        || payload["forwardingScore"].as_u64().unwrap_or(0) > 0;
    let sender = pick_str(&[&payload["sender"], &payload["from"]]).map(str::to_string).or_else(|| Some(peer_id.clone()));
    Some(
        InboundMessage::new(tenant_id, "whatsapp_qr", peer_id, text)
            .with_ids(payload["id"].as_str().map(str::to_string), payload["reply_to_id"].as_str().map(str::to_string), sender)
            .with_context(payload["account"].as_str().unwrap_or("").trim(), media, is_group)
            .mark_forwarded(is_forwarded),
    )
}

fn sidecar_req(http: &reqwest::Client, method: reqwest::Method, cfg: &WhatsappQrConfig, path: &str) -> reqwest::RequestBuilder {
    let req = http.request(method, format!("{}/{path}", cfg.sidecar_url));
    match cfg.shared_secret.as_deref() {
        Some(secret) => req.header("x-yori-sidecar-secret", secret),
        None => req,
    }
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &WhatsappQrConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    if !cfg.enabled {
        return Err(ChannelSendError::permanent_local("WhatsApp QR sidecar is disabled"));
    }
    let expect_receipt = !body.trim().is_empty() || !media.is_empty();
    let req = sidecar_req(http, reqwest::Method::POST, cfg, "send")
        .json(&json!({ "to": peer_id, "text": body, "media": media }));
    let res = req
        .send()
        .await
        .map_err(|e| classify_reqwest_error("WhatsApp QR sidecar", e))?;
    let status = res.status().as_u16();
    let hdr_ra = extract_retry_after_header(res.headers(), std::time::SystemTime::now());
    let txt = read_body_or_uncertain(res, 65_536, "WhatsApp QR", status, hdr_ra).await?;
    let parsed = serde_json::from_str::<Value>(&txt).ok();
    if !(200..300).contains(&status) {
        if parsed.as_ref().is_some_and(|v| v["partial"].as_bool() == Some(true)) {
            let err_msg = parsed.as_ref().and_then(|v| v["error"].as_str()).filter(|s| !s.trim().is_empty()).unwrap_or(&txt);
            return Err(ChannelSendError::uncertain_transport(
                format!("WhatsApp QR partial delivery (HTTP {status}): {err_msg}"),
                Some(status),
                rate_or_fail_obs(status, hdr_ra),
            ));
        }
        if parsed.as_ref().is_some_and(|v| v["not_sent"].as_bool() == Some(true)) {
            let err_msg = parsed.as_ref().and_then(|v| v["error"].as_str()).filter(|s| !s.trim().is_empty()).unwrap_or(&txt);
            return Err(ChannelSendError::Retryable {
                message: format!("WhatsApp QR not connected (HTTP {status}): {err_msg}"),
                retry_after_ms: hdr_ra,
                status: Some(status),
                transport: rate_or_fail_obs(status, hdr_ra),
            });
        }
        return Err(classify_http_status_with_retry_after("WhatsApp QR", status, &txt, hdr_ra));
    }
    let Some(val) = parsed else {
        return Err(ChannelSendError::uncertain_transport(
            format!("WhatsApp QR HTTP {status}: invalid JSON response"),
            Some(status),
            TransportObservation::Failure,
        ));
    };
    if val["partial"].as_bool() == Some(true) {
        let err_msg = val["error"].as_str().filter(|s| !s.trim().is_empty()).unwrap_or(&txt);
        return Err(ChannelSendError::uncertain_transport(
            format!("WhatsApp QR partial delivery (HTTP {status}): {err_msg}"),
            Some(status),
            TransportObservation::Failure,
        ));
    }
    if val["not_sent"].as_bool() == Some(true) {
        let err_msg = val["error"].as_str().filter(|s| !s.trim().is_empty()).unwrap_or(&txt);
        return Err(ChannelSendError::Retryable {
            message: format!("WhatsApp QR not connected (HTTP {status}): {err_msg}"),
            retry_after_ms: hdr_ra,
            status: Some(status),
            transport: rate_or_fail_obs(status, hdr_ra),
        });
    }
    if val["ok"].as_bool() == Some(false) || !val["error"].is_null() {
        let err_msg = val["error"].as_str().filter(|s| !s.trim().is_empty()).unwrap_or(&txt);
        return Err(ChannelSendError::uncertain_transport(
            format!("WhatsApp QR reported failure on HTTP {status}: {err_msg}"),
            Some(status),
            TransportObservation::Failure,
        ));
    }
    let receipt = pick_str(&[&val["id"], &val["message_id"]])
        .map(str::to_string)
        .or_else(|| {
            val["receipts"]
                .as_array()
                .and_then(|arr| arr.iter().find_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty())))
                .map(str::to_string)
        });
    if expect_receipt && receipt.is_none() {
        return Err(ChannelSendError::uncertain(
            "WhatsApp QR sidecar returned HTTP 200 without a delivery receipt",
        ));
    }
    Ok(receipt)
}

pub async fn probe_running(http: &reqwest::Client, cfg: &WhatsappQrConfig) -> bool {
    matches!(sidecar_req(http, reqwest::Method::GET, cfg, "status").send().await, Ok(r) if r.status().is_success())
}

pub async fn status(http: &reqwest::Client, cfg: &WhatsappQrConfig) -> Value {
    if !cfg.enabled { return json!({ "enabled": false, "connected": false }); }
    match sidecar_req(http, reqwest::Method::GET, cfg, "status").send().await {
        Ok(r) if r.status().is_success() => r.json::<Value>().await.unwrap_or_else(|_| json!({ "enabled": true, "connected": false })),
        _ => json!({ "enabled": true, "connected": false, "error": "sidecar offline" }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_webhook_strips_forbidden_media_fields_and_blocks_paths_outside_temp_dir() {
        let wa_dir = std::env::temp_dir().join("yori-wa-media");
        std::fs::create_dir_all(&wa_dir).unwrap();
        let allowed_file = wa_dir.join(format!("test-{}.txt", uuid::Uuid::new_v4()));
        std::fs::write(&allowed_file, b"hello").unwrap();

        let outside = tempfile::NamedTempFile::new().unwrap();
        let payload = json!({
            "id": "wa-1",
            "from": "15551234567@s.whatsapp.net",
            "text": "check media",
            "media": [
                { "path": outside.path().to_str().unwrap(), "token": "stolen_tok", "local_path": "/etc/passwd" },
                { "path": allowed_file.to_str().unwrap(), "token": "stolen_tok2", "name": "ok.txt" },
                "/etc/passwd"
            ]
        });
        let msg = parse_webhook(&payload, "default").expect("parsed whatsapp webhook");
        let _ = std::fs::remove_file(&allowed_file);
        assert_eq!(msg.media.len(), 2, "raw string media item must be dropped");
        assert!(msg.media[0].get("path").is_none());
        assert!(msg.media[0].get("token").is_none());
        assert!(msg.media[0].get("local_path").is_none());
        assert!(msg.media[0]["download_error"].as_str().is_some_and(|e| e.contains("Blocked")));
        assert!(msg.media[1].get("token").is_none());
        assert!(msg.media[1]["path"].as_str().is_some_and(|p| p.contains("yori-wa-media")));
    }

    #[tokio::test]
    async fn send_maps_partial_delivery_and_missing_receipt_to_uncertain() {
        use axum::http::StatusCode;
        use axum::routing::post;
        use axum::{Json, Router};

        let make_cfg = |addr: std::net::SocketAddr| WhatsappQrConfig {
            enabled: true,
            sidecar_url: format!("http://{addr}"),
            shared_secret: None,
        };
        let http = reqwest::Client::new();

        // 1. Non-2xx with partial: true -> Uncertain (even on 4xx or 502)
        let partial_addr = crate::integration_tests::spawn_router(Router::new().route(
            "/send",
            post(|| async {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({ "error": "media send failed", "partial": true, "receipts": ["msg_1"] })),
                )
            }),
        ))
        .await;
        match send(&http, &make_cfg(partial_addr), "15551234567", "hello", &[]).await {
            Err(ChannelSendError::Uncertain { message: m, .. }) => assert!(m.contains("partial delivery"), "unexpected: {m}"),
            other => panic!("expected Uncertain on partial: true, got {other:?}"),
        }

        // 2. HTTP 200 with missing receipt when parts were sent -> Uncertain
        let no_receipt_addr = crate::integration_tests::spawn_router(Router::new().route(
            "/send",
            post(|| async { (StatusCode::OK, Json(json!({ "ok": true, "id": null, "receipts": [] }))) }),
        ))
        .await;
        match send(&http, &make_cfg(no_receipt_addr), "15551234567", "hello", &[]).await {
            Err(ChannelSendError::Uncertain { message: m, .. }) => assert!(m.contains("without a delivery receipt"), "unexpected: {m}"),
            other => panic!("expected Uncertain on missing receipt, got {other:?}"),
        }

        // 3. HTTP 400 missing media without partial: true -> Permanent
        let missing_addr = crate::integration_tests::spawn_router(Router::new().route(
            "/send",
            post(|| async {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "Missing media file: /tmp/gone.ogg" })),
                )
            }),
        ))
        .await;
        match send(&http, &make_cfg(missing_addr), "15551234567", "hello", &[]).await {
            Err(ChannelSendError::Permanent { message: m, .. }) => assert!(m.contains("Missing media file"), "unexpected: {m}"),
            other => panic!("expected Permanent on 400 missing media, got {other:?}"),
        }

        // 4. HTTP 503 disconnected with not_sent: true -> Retryable (never unconfirmed!)
        let disconn_addr = crate::integration_tests::spawn_router(Router::new().route(
            "/send",
            post(|| async {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({ "error": "WhatsApp not connected", "not_sent": true })),
                )
            }),
        ))
        .await;
        match send(&http, &make_cfg(disconn_addr), "15551234567", "hello", &[]).await {
            Err(ChannelSendError::Retryable { message: m, .. }) => assert!(m.contains("not connected"), "unexpected: {m}"),
            other => panic!("expected Retryable on 503 not_sent, got {other:?}"),
        }

        // 5. HTTP 200 contradictory responses (`ok: false`, `partial: true`, non-null `error`) must NEVER return Ok!
        for body in [
            json!({ "ok": false, "id": "wa_bad_1" }),
            json!({ "partial": true, "id": "wa_bad_2", "error": "second failed" }),
            json!({ "id": "wa_bad_3", "error": "gateway rejected" }),
        ] {
            let b = body.clone();
            let bad_addr = crate::integration_tests::spawn_router(Router::new().route(
                "/send",
                post(move || {
                    let b = b.clone();
                    async move { (StatusCode::OK, Json(b)) }
                }),
            ))
            .await;
            match send(&http, &make_cfg(bad_addr), "15551234567", "hello", &[]).await {
                Err(ChannelSendError::Uncertain { .. }) => {}
                other => panic!("expected Uncertain on contradictory 200 {body}, got {other:?}"),
            }
        }

        // 6. HTTP 200 with real receipt -> Ok(Some(id))
        let ok_addr = crate::integration_tests::spawn_router(Router::new().route(
            "/send",
            post(|| async { (StatusCode::OK, Json(json!({ "ok": true, "id": "wa_rcpt_9", "receipts": ["wa_rcpt_9"] }))) }),
        ))
        .await;
        let ok_res = send(&http, &make_cfg(ok_addr), "15551234567", "hello", &[]).await.unwrap();
        assert_eq!(ok_res.as_deref(), Some("wa_rcpt_9"));
    }

    #[test]
    fn whatsapp_inbound_media_staged_durably_before_ack() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::db::open(&dir.path().join("wa.sqlite")).unwrap();
        let mut cfg = crate::config::Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        crate::db::ensure_default_tenant(&db.lock().unwrap(), "http://127.0.0.1:8787", "t", "UTC", 22, 8).unwrap();

        let wa_dir = std::env::temp_dir().join("yori-wa-media");
        std::fs::create_dir_all(&wa_dir).unwrap();
        let tmp_file = wa_dir.join(format!("wa-stage-{}.txt", uuid::Uuid::new_v4()));
        std::fs::write(&tmp_file, b"durable bytes").unwrap();

        let mut msg = parse_webhook(&json!({
            "id": "wa_m1", "from": "15551234567@s.whatsapp.net", "text": "doc",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "note.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        stage_inbound_media(&db, &cfg, "default", &mut msg.media).unwrap();
        let _ = std::fs::remove_file(&tmp_file); // Sidecar immediately unlinks temp file!

        assert!(msg.media[0].get("path").is_none(), "ephemeral sidecar path must be stripped");
        let tok = msg.media[0]["token"].as_str().expect("durable media token");
        let blob = crate::db::lookup_media_blob(&db.lock().unwrap(), "default", tok, crate::db::now_ms()).expect("blob present");
        assert_eq!(std::fs::read(&blob.path).unwrap(), b"durable bytes");
    }

    #[test]
    fn whatsapp_admit_blocks_unlinked_group_dedupes_and_rolls_back_on_storage_error() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::db::open(&dir.path().join("wa_admit.sqlite")).unwrap();
        let mut cfg = crate::config::Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        crate::db::ensure_default_tenant(&db.lock().unwrap(), "http://127.0.0.1:8787", "t", "UTC", 22, 8).unwrap();

        let wa_dir = std::env::temp_dir().join("yori-wa-media");
        std::fs::create_dir_all(&wa_dir).unwrap();
        let tmp_file = wa_dir.join(format!("wa-admit-{}.txt", uuid::Uuid::new_v4()));
        std::fs::write(&tmp_file, b"wa payload").unwrap();

        let blob_count = || db.lock().unwrap().query_row::<i64, _, _>("SELECT COUNT(*) FROM media_blobs", [], |r| r.get(0)).unwrap();

        // 1. Unlinked sender -> zero blobs stored!
        let mut unlinked = parse_webhook(&json!({
            "id": "wa_u1", "from": "15559990000@s.whatsapp.net", "text": "hi",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "u.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        assert!(matches!(admit_inbound_whatsapp(&db, &cfg, &mut unlinked, None), Ok(crate::db::IntakeOutcome::Created(_))));
        assert_eq!(blob_count(), 0, "unlinked WhatsApp sender must never write to media_blobs");

        // 2. Group message -> zero blobs stored even if a link existed!
        let mut grp = parse_webhook(&json!({
            "id": "wa_g1", "from": "12345@g.us", "is_group": true, "text": "group pic",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "g.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        assert!(matches!(admit_inbound_whatsapp(&db, &cfg, &mut grp, None), Ok(crate::db::IntakeOutcome::Created(_))));
        assert_eq!(blob_count(), 0, "WhatsApp group message must never write to media_blobs");

        // 3. Verified non-group sender + transient storage failure -> 503 AND intake rolled back so retry succeeds!
        let now = crate::db::now_ms();
        db.lock().unwrap().execute(
            "INSERT INTO verified_channel_links(id, tenant_id, channel_id, provider_account, peer_id, status, verified_at, updated_at)
             VALUES ('lnk_wa_p4', 'default', 'whatsapp_qr', 'sidecar', '15551112222@s.whatsapp.net', 'active', ?1, ?1)",
            [now],
        ).unwrap();
        let bad_media_blocker = dir.path().join("media");
        std::fs::write(&bad_media_blocker, b"file blocks dir").unwrap();
        let mut retry_msg = parse_webhook(&json!({
            "id": "wa_v1", "from": "15551112222@s.whatsapp.net", "text": "invoice",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "inv.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        assert_eq!(admit_inbound_whatsapp(&db, &cfg, &mut retry_msg, None).unwrap_err(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(blob_count(), 0);

        // Fix storage obstacle -> retry with SAME id MUST be Created (not Duplicate) and stage 1 blob!
        std::fs::remove_file(&bad_media_blocker).unwrap();
        let mut ok_msg = parse_webhook(&json!({
            "id": "wa_v1", "from": "15551112222@s.whatsapp.net", "text": "invoice",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "inv.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        assert!(matches!(admit_inbound_whatsapp(&db, &cfg, &mut ok_msg, None), Ok(crate::db::IntakeOutcome::Created(_))));
        assert_eq!(blob_count(), 1);

        // Duplicate delivery -> Duplicate outcome and still strictly 1 blob!
        let mut dup_msg = parse_webhook(&json!({
            "id": "wa_v1", "from": "15551112222@s.whatsapp.net", "text": "invoice",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "inv.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        assert!(matches!(admit_inbound_whatsapp(&db, &cfg, &mut dup_msg, None), Ok(crate::db::IntakeOutcome::Duplicate(_))));
        assert_eq!(blob_count(), 1, "duplicate webhook retry must not create duplicate media_blobs");

        // 4. Active `staging` rejects concurrent duplicate with 503,
        // periodic recovery leaves active staging untouched, startup recovery releases prior-process staging
        // lease immediately (without promoting to text-only) so sidecar retry reclaims without waiting 30s,
        // and periodic recovery promotes >20m abandoned staging rows with explicit download_error!
        let mut mid_msg = parse_webhook(&json!({
            "id": "wa_mid_1", "from": "15551112222@s.whatsapp.net", "text": "mid crash",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "mid.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        mid_msg.provider_account = "sidecar".into();
        let mid_id = {
            let conn = db.lock().unwrap();
            let req = crate::db::InboundIntake::from_message(&mid_msg, None, None);
            let crate::db::StagingIntakeOutcome::ClaimedStaging(r) =
                crate::db::record_inbound_staging_intake(&conn, &req, "wa-stage", 30_000, now).unwrap()
            else { panic!("expected ClaimedStaging") };
            // Periodic recovery must NOT touch an active/recent staging lease!
            assert_eq!(crate::db::recover_abandoned_staging_requests(&conn, now + 1000).unwrap(), 0);
            r.id
        };
        let mut concurrent_dup = mid_msg.clone();
        assert_eq!(
            admit_inbound_whatsapp(&db, &cfg, &mut concurrent_dup, None).unwrap_err(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "active staging duplicate must return 503 (never 200)"
        );
        // Simulate process crash + restart: startup recovery clears prior-process inline & staging leases immediately
        // (leaving the staging row in `staging` so media isn't dropped!) allowing immediate sidecar retry to reclaim!
        let _ = crate::db::recover_expired_inbound_leases(&db.lock().unwrap(), now + 1000).unwrap();
        assert_eq!(
            crate::db::get_inbound_request(&db.lock().unwrap(), &mid_id).unwrap().unwrap().admission_state,
            "staging",
            "startup recovery must keep recent staging row in staging rather than promoting it without media"
        );
        let mut resumed = mid_msg.clone();
        assert!(matches!(admit_inbound_whatsapp(&db, &cfg, &mut resumed, None), Ok(crate::db::IntakeOutcome::Created(_))));
        assert_eq!(blob_count(), 2, "resumed staging after restart must stage attachment immediately");

        // Periodic recovery promotes >20m abandoned staging row with explicit download_error (no restart needed!)
        // without touching active ordinary leases!
        let mut old_msg = parse_webhook(&json!({
            "id": "wa_old_1", "from": "15551112222@s.whatsapp.net", "text": "abandoned",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "old.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        old_msg.provider_account = "sidecar".into();
        {
            let conn = db.lock().unwrap();
            let req = crate::db::InboundIntake::from_message(&old_msg, None, None);
            let crate::db::StagingIntakeOutcome::ClaimedStaging(r) =
                crate::db::record_inbound_staging_intake(&conn, &req, "wa-stage", 30_000, now - 25 * 60_000).unwrap()
            else { panic!("expected ClaimedStaging") };
            assert_eq!(crate::db::recover_abandoned_staging_requests(&conn, now).unwrap(), 1);
            let rec = crate::db::get_inbound_request(&conn, &r.id).unwrap().unwrap();
            assert_eq!(rec.admission_state, "received");
            assert!(rec.media_json.contains("Attachment could not be staged before restart"));
        }
        // 5. Persistent storage failure preserves retryable staging row so exhausted
        // retries still recover via recover_abandoned_staging_requests, and download_error-only items admit immediately!
        let mut blocked_cfg = cfg.clone();
        blocked_cfg.data_dir = dir.path().join("blocked_store");
        std::fs::create_dir_all(&blocked_cfg.data_dir).unwrap();
        std::fs::write(blocked_cfg.data_dir.join("media"), b"persistent disk failure").unwrap();
        let mut persist_fail = parse_webhook(&json!({
            "id": "wa_p7_fail", "from": "15551112222@s.whatsapp.net", "text": "caption kept",
            "media": [{"path": tmp_file.to_string_lossy(), "name": "stuck.txt", "mime_type": "text/plain"}]
        }), "default").unwrap();
        assert_eq!(admit_inbound_whatsapp(&db, &blocked_cfg, &mut persist_fail, None).unwrap_err(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
        {
            let conn = db.lock().unwrap();
            assert_eq!(
                conn.execute(
                    "UPDATE inbound_requests SET created_at=?1, updated_at=?1 WHERE provider_event_id='wa_p7_fail'",
                    [now - 25 * 60_000],
                ).unwrap(),
                1,
                "persistent staging failure must preserve durable staging row instead of deleting it"
            );
            assert_eq!(crate::db::recover_abandoned_staging_requests(&conn, now).unwrap(), 1);
            let (st, mjson): (String, String) = conn.query_row(
                "SELECT admission_state, media_json FROM inbound_requests WHERE provider_event_id='wa_p7_fail'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            ).unwrap();
            assert_eq!(st, "received");
            assert!(mjson.contains("Attachment could not be staged before restart"));
        }

        let mut dl_err_msg = parse_webhook(&json!({
            "id": "wa_p7_dlerr", "from": "15551112222@s.whatsapp.net", "text": "",
            "media": [{"name": "photo.jpg", "mime_type": "image/jpeg", "download_error": "WhatsApp attachment could not be downloaded."}]
        }), "default").unwrap();
        let crate::db::IntakeOutcome::Created(dl_row) = admit_inbound_whatsapp(&db, &cfg, &mut dl_err_msg, None).unwrap() else {
            panic!("download_error-only WhatsApp item must admit directly without staging")
        };
        assert_eq!(dl_row.admission_state, "received");
        assert!(dl_row.media_json.contains("WhatsApp attachment could not be downloaded."));
        // Traversal/missing paths classify as Unsafe and are stripped at sanitize time.
        let san = sanitize_inbound_media(vec![json!({"name": "a.txt", "path": "/tmp/nonexistent-yori-escape.txt"})]);
        assert!(san[0].get("path").is_none() && san[0]["download_error"].is_string());
        assert_eq!(validate_whatsapp_media_path("/tmp/nonexistent-yori-escape.txt"), Err(MediaPathError::Unsafe));
        let _ = std::fs::remove_file(&tmp_file);
    }
}
