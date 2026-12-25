use crate::channels::{
    classify_http_status, classify_reqwest_error, pick_str, ChannelSendError, InboundMessage,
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

/// Validates that a local WhatsApp sidecar media path resolves strictly inside the
/// dedicated `yori-wa-media` temp directory, blocking traversal (`..`) and symlink escapes.
pub(crate) fn canonical_whatsapp_media_path(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let candidate = std::fs::canonicalize(trimmed).ok()?;
    if !candidate.is_file() {
        return None;
    }
    let mut allowed_dirs = vec![std::env::temp_dir().join("yori-wa-media")];
    let tmp_fallback = PathBuf::from("/tmp/yori-wa-media");
    if !allowed_dirs.contains(&tmp_fallback) {
        allowed_dirs.push(tmp_fallback);
    }
    allowed_dirs
        .into_iter()
        .filter_map(|d| std::fs::canonicalize(d).ok())
        .any(|root| candidate.starts_with(&root))
        .then_some(candidate)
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
                match canonical_whatsapp_media_path(&raw_path).and_then(|p| p.to_str().map(str::to_string)) {
                    Some(canonical) => {
                        obj.insert("path".into(), json!(canonical));
                    }
                    None => {
                        obj.remove("path");
                        obj.insert(
                            "download_error".into(),
                            json!("Blocked unsafe WhatsApp attachment path"),
                        );
                    }
                }
            }
            Some(item)
        })
        .collect()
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

pub fn prepare_outbound_media(media: &[Value]) -> Vec<Value> {
    media
        .iter()
        .map(|item| {
            let mut next = item.clone();
            if let Some(obj) = next.as_object_mut() {
                if !obj.contains_key("voice_note") {
                    let mime = obj
                        .get("mime_type")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .split(';')
                        .next()
                        .unwrap_or("")
                        .trim()
                        .to_ascii_lowercase();
                    let name = obj
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    let is_voice_ogg = mime == "audio/ogg"
                        || mime == "audio/opus"
                        || (mime.starts_with("audio/") && (name.ends_with(".ogg") || name.ends_with(".opus")));
                    if is_voice_ogg {
                        obj.insert("voice_note".into(), json!(true));
                    }
                }
            }
            next
        })
        .collect()
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &WhatsappQrConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, ChannelSendError> {
    if !cfg.enabled {
        return Err(ChannelSendError::Permanent("WhatsApp QR sidecar is disabled".into()));
    }
    let tagged_media = prepare_outbound_media(media);
    let expect_receipt = !body.trim().is_empty() || !tagged_media.is_empty();
    let req = sidecar_req(http, reqwest::Method::POST, cfg, "send")
        .json(&json!({ "to": peer_id, "text": body, "media": tagged_media }));
    let res = req
        .send()
        .await
        .map_err(|e| classify_reqwest_error("WhatsApp QR sidecar", e))?;
    let status = res.status().as_u16();
    let txt = res.text().await.unwrap_or_default();
    let parsed = serde_json::from_str::<Value>(&txt).ok();
    if !(200..300).contains(&status) {
        if parsed.as_ref().is_some_and(|v| v["partial"].as_bool() == Some(true)) {
            let err_msg = parsed
                .as_ref()
                .and_then(|v| v["error"].as_str())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&txt);
            return Err(ChannelSendError::Uncertain(format!(
                "WhatsApp QR partial delivery (HTTP {status}): {err_msg}"
            )));
        }
        return Err(classify_http_status("WhatsApp QR", status, &txt));
    }
    let val = parsed.unwrap_or(Value::Null);
    let receipt = pick_str(&[&val["id"], &val["message_id"]])
        .map(str::to_string)
        .or_else(|| {
            val["receipts"]
                .as_array()
                .and_then(|arr| arr.iter().find_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty())))
                .map(str::to_string)
        });
    if expect_receipt && receipt.is_none() {
        return Err(ChannelSendError::Uncertain(
            "WhatsApp QR sidecar returned HTTP 200 without a delivery receipt".into(),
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

    #[test]
    fn prepare_outbound_media_tags_ogg_and_opus_as_voice_note() {
        let items = vec![
            json!({"local_path": "/tmp/a.ogg", "name": "a.ogg", "mime_type": "audio/ogg; codecs=opus"}),
            json!({"local_path": "/tmp/b.opus", "name": "b.opus", "mime_type": "audio/opus"}),
            json!({"local_path": "/tmp/c.mp3", "name": "c.mp3", "mime_type": "audio/mpeg"}),
            json!({"local_path": "/tmp/d.ogg", "name": "d.ogg", "mime_type": "audio/ogg", "voice_note": false}),
        ];
        let out = prepare_outbound_media(&items);
        assert_eq!(out[0]["voice_note"], json!(true));
        assert_eq!(out[1]["voice_note"], json!(true));
        assert!(out[2].get("voice_note").is_none());
        assert_eq!(out[3]["voice_note"], json!(false));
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
            Err(ChannelSendError::Uncertain(m)) => assert!(m.contains("partial delivery"), "unexpected: {m}"),
            other => panic!("expected Uncertain on partial: true, got {other:?}"),
        }

        // 2. HTTP 200 with missing receipt when parts were sent -> Uncertain
        let no_receipt_addr = crate::integration_tests::spawn_router(Router::new().route(
            "/send",
            post(|| async { (StatusCode::OK, Json(json!({ "ok": true, "id": null, "receipts": [] }))) }),
        ))
        .await;
        match send(&http, &make_cfg(no_receipt_addr), "15551234567", "hello", &[]).await {
            Err(ChannelSendError::Uncertain(m)) => assert!(m.contains("without a delivery receipt"), "unexpected: {m}"),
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
            Err(ChannelSendError::Permanent(m)) => assert!(m.contains("Missing media file"), "unexpected: {m}"),
            other => panic!("expected Permanent on 400 missing media, got {other:?}"),
        }

        // 4. HTTP 200 with real receipt -> Ok(Some(id))
        let ok_addr = crate::integration_tests::spawn_router(Router::new().route(
            "/send",
            post(|| async { (StatusCode::OK, Json(json!({ "ok": true, "id": "wa_rcpt_9", "receipts": ["wa_rcpt_9"] }))) }),
        ))
        .await;
        let ok_res = send(&http, &make_cfg(ok_addr), "15551234567", "hello", &[]).await.unwrap();
        assert_eq!(ok_res.as_deref(), Some("wa_rcpt_9"));
    }
}
