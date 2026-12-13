use crate::channels::{pick_str, send_json_checked, ChannelSendError, InboundMessage};
use crate::config::WhatsappQrConfig;
use crate::db::now_ms;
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
        if c.try_wait().ok().flatten().is_none() {
            return true;
        }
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
        if check_alive(&mut guard) {
            return Ok(());
        }
        let script = discover_sidecar_script().ok_or_else(|| {
            "WhatsApp sidecar script not found (expected sidecars/whatsapp-qr/server.mjs)".to_string()
        })?;
        let sidecar_dir = script.parent().unwrap_or_else(|| Path::new("."));
        if !sidecar_dir.join("node_modules").is_dir() {
            return Err(format!(
                "WhatsApp sidecar dependencies missing — run `npm --prefix {} install`",
                sidecar_dir.display()
            ));
        }
        let node_bin = find_node_bin().ok_or_else(|| "Node.js (`node`) not found in PATH".to_string())?;
        let auth_dir = data_dir.join("whatsapp-auth");
        let _ = std::fs::create_dir_all(&auth_dir);
        let mut cmd = Command::new(node_bin);
        cmd.arg(&script)
            .current_dir(sidecar_dir)
            .env("YORI_WHATSAPP_QR_PORT", port.to_string())
            .env("YORI_URL", format!("http://{yori_bind}"))
            .env("YORI_WHATSAPP_AUTH_DIR", auth_dir)
            .env("YORI_WHATSAPP_ALLOW_SELF", if allow_self { "1" } else { "0" })
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        if let Some(sec) = shared_secret {
            cmd.env("YORI_WHATSAPP_QR_SECRET", sec);
        }
        *guard = Some(cmd.spawn().map_err(|e| format!("Failed to start WhatsApp sidecar: {e}"))?);
        Ok(())
    }

    pub async fn stop(&self) {
        if let Some(mut c) = self.child.lock().await.take() {
            let _ = c.kill().await;
            let _ = c.wait().await;
        }
    }

    pub async fn is_running(&self) -> bool {
        check_alive(&mut *self.child.lock().await)
    }
}

fn discover_sidecar_script() -> Option<PathBuf> {
    let mut candidates: Vec<PathBuf> = std::env::var("YORI_WHATSAPP_SIDECAR_SCRIPT")
        .into_iter()
        .map(PathBuf::from)
        .collect();
    if let Ok(cwd) = std::env::current_dir() {
        candidates.push(cwd.join("sidecars/whatsapp-qr/server.mjs"));
    }
    if let Ok(exe) = std::env::current_exe() {
        candidates.extend(
            std::iter::successors(exe.parent(), |d| d.parent())
                .take(4)
                .map(|d| d.join("sidecars/whatsapp-qr/server.mjs")),
        );
    }
    if let Ok(home) = std::env::var("HOME") {
        candidates.push(PathBuf::from(home).join(".yori/sidecars/whatsapp-qr/server.mjs"));
    }
    candidates.into_iter().find(|p| p.is_file())
}

fn find_node_bin() -> Option<PathBuf> {
    if let Some(found) = std::env::var_os("PATH")
        .into_iter()
        .flat_map(|v| std::env::split_paths(&v).collect::<Vec<_>>())
        .chain(["/opt/homebrew/bin", "/usr/local/bin"].into_iter().map(PathBuf::from))
        .map(|d| d.join("node"))
        .find(|p| p.is_file())
    {
        return Some(found);
    }
    let home = std::env::var("HOME").ok()?;
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(PathBuf::from(home).join(".nvm/versions/node"))
        .ok()?
        .flatten()
        .map(|e| e.path())
        .collect();
    dirs.sort_by(|a, b| b.cmp(a));
    dirs.into_iter().map(|d| d.join("bin/node")).find(|p| p.is_file())
}

pub fn parse_webhook(payload: &Value, tenant_id: &str) -> Option<InboundMessage> {
    let peer_id = pick_str(&[&payload["peer_id"], &payload["from"]])?.to_string();
    let text = payload["text"].as_str().unwrap_or("").trim().to_string();
    let media = payload["media"].as_array().cloned().unwrap_or_default();
    if text.is_empty() && media.is_empty() {
        return None;
    }
    let is_group = payload["is_group"].as_bool() == Some(true) || peer_id.ends_with("@g.us");
    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "whatsapp_qr".into(),
        sender_id: pick_str(&[&payload["sender"], &payload["from"]])
            .map(str::to_string)
            .or_else(|| Some(peer_id.clone())),
        peer_id,
        text,
        external_msg_id: payload["id"].as_str().map(str::to_string),
        reply_to_external_id: payload["reply_to_id"].as_str().map(str::to_string),
        media,
        received_at: now_ms(),
        provider_account: payload["account"].as_str().unwrap_or("").trim().to_string(),
        conversation_kind: if is_group { "group" } else { "private" }.into(),
    })
}

fn sidecar_req(
    http: &reqwest::Client,
    method: reqwest::Method,
    cfg: &WhatsappQrConfig,
    path: &str,
) -> reqwest::RequestBuilder {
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
        return Err(ChannelSendError::Permanent("WhatsApp QR sidecar is disabled".into()));
    }
    let req = sidecar_req(http, reqwest::Method::POST, cfg, "send").json(&json!({
        "to": peer_id,
        "text": body,
        "media": media,
    }));
    let val = send_json_checked(req, "WhatsApp QR sidecar", "WhatsApp QR").await?;
    Ok(pick_str(&[&val["id"], &val["message_id"]]).map(str::to_string))
}

pub async fn status(http: &reqwest::Client, cfg: &WhatsappQrConfig) -> Value {
    if !cfg.enabled {
        return json!({ "enabled": false, "connected": false });
    }
    match sidecar_req(http, reqwest::Method::GET, cfg, "status").send().await {
        Ok(r) if r.status().is_success() => r
            .json::<Value>()
            .await
            .unwrap_or_else(|_| json!({ "enabled": true, "connected": false })),
        _ => json!({ "enabled": true, "connected": false, "error": "sidecar offline" }),
    }
}
