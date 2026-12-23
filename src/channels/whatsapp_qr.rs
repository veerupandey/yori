use crate::channels::{pick_str, send_json_checked, ChannelSendError, InboundMessage};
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

fn is_exec(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else { return false };
    if !meta.is_file() { return false; }
    #[cfg(unix)]
    { use std::os::unix::fs::PermissionsExt; meta.permissions().mode() & 0o111 != 0 }
    #[cfg(not(unix))]
    { true }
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
    dirs.into_iter().map(|d| d.join("node")).find(|p| is_exec(p))
}

pub fn parse_webhook(payload: &Value, tenant_id: &str) -> Option<InboundMessage> {
    let peer_id = pick_str(&[&payload["peer_id"], &payload["from"]])?.to_string();
    let text = payload["text"].as_str().unwrap_or("").trim().to_string();
    let media = payload["media"].as_array().cloned().unwrap_or_default();
    if text.is_empty() && media.is_empty() { return None; }
    let is_group = payload["is_group"].as_bool() == Some(true) || peer_id.ends_with("@g.us");
    let sender = pick_str(&[&payload["sender"], &payload["from"]]).map(str::to_string).or_else(|| Some(peer_id.clone()));
    Some(
        InboundMessage::new(tenant_id, "whatsapp_qr", peer_id, text)
            .with_ids(payload["id"].as_str().map(str::to_string), payload["reply_to_id"].as_str().map(str::to_string), sender)
            .with_context(payload["account"].as_str().unwrap_or("").trim(), media, is_group),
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
    if !cfg.enabled { return Err(ChannelSendError::Permanent("WhatsApp QR sidecar is disabled".into())); }
    let req = sidecar_req(http, reqwest::Method::POST, cfg, "send").json(&json!({ "to": peer_id, "text": body, "media": media }));
    let val = send_json_checked(req, "WhatsApp QR sidecar", "WhatsApp QR").await?;
    Ok(pick_str(&[&val["id"], &val["message_id"]]).map(str::to_string))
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
