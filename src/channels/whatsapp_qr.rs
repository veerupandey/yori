use crate::channels::InboundMessage;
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
        if let Some(ref mut c) = *guard {
            if c.try_wait().ok().flatten().is_none() {
                return Ok(());
            }
            *guard = None;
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
        let yori_url = format!("http://{yori_bind}");
        let mut cmd = Command::new(node_bin);
        cmd.arg(&script)
            .current_dir(sidecar_dir)
            .env("YORI_WHATSAPP_QR_PORT", port.to_string())
            .env("YORI_URL", yori_url)
            .env("YORI_WHATSAPP_AUTH_DIR", auth_dir)
            .env("YORI_WHATSAPP_ALLOW_SELF", if allow_self { "1" } else { "0" })
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        if let Some(sec) = shared_secret {
            cmd.env("YORI_WHATSAPP_QR_SECRET", sec);
        }
        let child = cmd
            .spawn()
            .map_err(|e| format!("Failed to start WhatsApp sidecar: {e}"))?;
        *guard = Some(child);
        Ok(())
    }

    pub async fn stop(&self) {
        let mut guard = self.child.lock().await;
        if let Some(mut c) = guard.take() {
            let _ = c.kill().await;
            let _ = c.wait().await;
        }
    }

    pub async fn is_running(&self) -> bool {
        let mut guard = self.child.lock().await;
        if let Some(ref mut c) = *guard {
            if c.try_wait().ok().flatten().is_none() {
                return true;
            }
            *guard = None;
        }
        false
    }
}

fn discover_sidecar_script() -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Ok(p) = std::env::var("YORI_WHATSAPP_SIDECAR_SCRIPT") {
        candidates.push(PathBuf::from(p));
    }
    if let Ok(cwd) = std::env::current_dir() {
        candidates.push(cwd.join("sidecars/whatsapp-qr/server.mjs"));
    }
    if let Ok(exe) = std::env::current_exe() {
        let mut cur = exe.parent();
        for _ in 0..4 {
            if let Some(d) = cur {
                candidates.push(d.join("sidecars/whatsapp-qr/server.mjs"));
                cur = d.parent();
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        candidates.push(PathBuf::from(home).join(".yori/sidecars/whatsapp-qr/server.mjs"));
    }
    candidates.into_iter().find(|p| p.is_file())
}

fn find_node_bin() -> Option<PathBuf> {
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let c = dir.join("node");
            if c.is_file() {
                return Some(c);
            }
        }
    }
    for fixed in ["/opt/homebrew/bin/node", "/usr/local/bin/node"] {
        let p = PathBuf::from(fixed);
        if p.is_file() {
            return Some(p);
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let nvm_dir = PathBuf::from(home).join(".nvm/versions/node");
        if let Ok(entries) = std::fs::read_dir(nvm_dir) {
            let mut dirs: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
            dirs.sort();
            dirs.reverse();
            for d in dirs {
                let c = d.join("bin/node");
                if c.is_file() {
                    return Some(c);
                }
            }
        }
    }
    None
}

pub fn parse_webhook(payload: &Value, tenant_id: &str) -> Option<InboundMessage> {
    let peer_id = payload["peer_id"]
        .as_str()
        .or_else(|| payload["from"].as_str())?
        .trim()
        .to_string();
    if peer_id.is_empty() {
        return None;
    }
    let text = payload["text"].as_str().unwrap_or("").trim().to_string();
    let media = payload["media"].as_array().cloned().unwrap_or_default();
    if text.is_empty() && media.is_empty() {
        return None;
    }
    let is_group = payload["is_group"].as_bool() == Some(true) || peer_id.ends_with("@g.us");
    let sender_id = payload["sender"]
        .as_str()
        .or_else(|| payload["from"].as_str())
        .map(str::to_string)
        .or_else(|| Some(peer_id.clone()));
    let provider_account = payload["account"]
        .as_str()
        .unwrap_or("")
        .trim()
        .to_string();
    Some(InboundMessage {
        tenant_id: tenant_id.to_string(),
        channel_id: "whatsapp_qr".into(),
        peer_id,
        text,
        external_msg_id: payload["id"].as_str().map(str::to_string),
        reply_to_external_id: payload["reply_to_id"].as_str().map(str::to_string),
        media,
        received_at: now_ms(),
        provider_account,
        sender_id,
        conversation_kind: if is_group {
            "group".into()
        } else {
            "private".into()
        },
    })
}

pub async fn send(
    http: &reqwest::Client,
    cfg: &WhatsappQrConfig,
    peer_id: &str,
    body: &str,
    media: &[Value],
) -> Result<Option<String>, crate::channels::ChannelSendError> {
    if !cfg.enabled {
        return Err(crate::channels::ChannelSendError::Permanent(
            "WhatsApp QR sidecar is disabled".into(),
        ));
    }
    let mut req = http.post(format!("{}/send", cfg.sidecar_url)).json(&json!({
        "to": peer_id,
        "text": body,
        "media": media,
    }));
    if let Some(secret) = cfg.shared_secret.as_deref() {
        req = req.header("x-yori-sidecar-secret", secret);
    }
    let res = req
        .send()
        .await
        .map_err(|e| crate::channels::classify_reqwest_error("WhatsApp QR sidecar", e))?;
    if !res.status().is_success() {
        let code = res.status().as_u16();
        let txt = res.text().await.unwrap_or_default();
        return Err(crate::channels::classify_http_status(
            "WhatsApp QR",
            code,
            &txt,
        ));
    }
    let receipt = res
        .json::<Value>()
        .await
        .ok()
        .and_then(|v| v["id"].as_str().or_else(|| v["message_id"].as_str()).map(str::to_string));
    Ok(receipt)
}

pub async fn status(http: &reqwest::Client, cfg: &WhatsappQrConfig) -> Value {
    if !cfg.enabled {
        return json!({ "enabled": false, "connected": false });
    }
    let mut req = http.get(format!("{}/status", cfg.sidecar_url));
    if let Some(secret) = cfg.shared_secret.as_deref() {
        req = req.header("x-yori-sidecar-secret", secret);
    }
    match req.send().await {
        Ok(r) if r.status().is_success() => r
            .json::<Value>()
            .await
            .unwrap_or_else(|_| json!({ "enabled": true, "connected": false })),
        _ => json!({ "enabled": true, "connected": false, "error": "sidecar offline" }),
    }
}
