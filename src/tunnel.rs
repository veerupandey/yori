use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

#[derive(Default)]
struct TunnelState {
    child: Option<Child>,
    provider: Option<String>,
    url: Option<String>,
    stable: bool,
    last_error: Option<String>,
}

pub struct TunnelManager {
    state: Mutex<TunnelState>,
}

impl TunnelManager {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(TunnelState::default()),
        }
    }

    pub async fn status(&self) -> Value {
        let mut st = self.state.lock().await;
        if let Some(ref mut child) = st.child {
            if let Ok(Some(exit)) = child.try_wait() {
                st.child = None;
                st.url = None;
                st.provider = None;
                st.stable = false;
                st.last_error = Some(format!("Tunnel exited ({exit})"));
            }
        }
        let active = st.url.is_some();
        json!({
            "available": {
                "cloudflared": find_cloudflared().is_some(),
                "tailscale": find_tailscale().is_some(),
            },
            "active": active,
            "provider": st.provider,
            "url": st.url,
            "stable": st.stable,
            "error": st.last_error,
        })
    }

    pub async fn start_cloudflared_quick(&self, local_bind: &str) -> Result<String, String> {
        let bin = find_cloudflared().ok_or_else(|| {
            "cloudflared not found. Install via `brew install cloudflared` or Cloudflare docs."
                .to_string()
        })?;
        self.stop().await;

        let target = format!("http://{local_bind}");
        let mut child = Command::new(&bin)
            .args(["tunnel", "--no-autoupdate", "--url", &target])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("Failed to start cloudflared: {e}"))?;

        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| "Failed to capture cloudflared output".to_string())?;
        let mut lines = BufReader::new(stderr).lines();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut discovered_url: Option<String> = None;
        let mut recent_err = String::new();

        while tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, lines.next_line()).await {
                Ok(Ok(Some(line))) => {
                    if let Some(url) = extract_trycloudflare_url(&line) {
                        discovered_url = Some(url);
                        break;
                    }
                    if line.contains("ERR") || line.contains("failed") || line.contains("error") {
                        recent_err = line;
                    }
                }
                Ok(Ok(None)) => break,
                Ok(Err(e)) => {
                    recent_err = e.to_string();
                    break;
                }
                Err(_) => break,
            }
        }

        let Some(url) = discovered_url else {
            let _ = child.kill().await;
            let _ = child.wait().await;
            let msg = if recent_err.is_empty() {
                "Timed out waiting for Cloudflare Quick Tunnel URL.".to_string()
            } else {
                format!("Cloudflare Quick Tunnel failed: {recent_err}")
            };
            let mut st = self.state.lock().await;
            st.last_error = Some(msg.clone());
            return Err(msg);
        };

        // Drain remaining stderr in background so cloudflared never blocks on a full pipe.
        tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });

        let mut st = self.state.lock().await;
        st.child = Some(child);
        st.provider = Some("cloudflared_quick".into());
        st.url = Some(url.clone());
        st.stable = false;
        st.last_error = None;
        Ok(url)
    }

    pub async fn start_cloudflared_token(
        &self,
        token: &str,
        public_url: &str,
    ) -> Result<String, String> {
        let token = token.trim();
        let url = public_url.trim().trim_end_matches('/').to_string();
        if token.is_empty() {
            return Err("Cloudflare tunnel token is required.".into());
        }
        if !url.starts_with("https://") {
            return Err("Enter your tunnel's public https:// URL.".into());
        }
        let bin = find_cloudflared().ok_or_else(|| {
            "cloudflared not found. Install via `brew install cloudflared`.".to_string()
        })?;
        self.stop().await;

        let mut child = Command::new(&bin)
            .args(["tunnel", "--no-autoupdate", "run", "--token", token])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("Failed to start cloudflared: {e}"))?;

        tokio::time::sleep(Duration::from_millis(1200)).await;
        if let Ok(Some(exit)) = child.try_wait() {
            let msg = format!("cloudflared exited immediately ({exit}). Verify your tunnel token.");
            let mut st = self.state.lock().await;
            st.last_error = Some(msg.clone());
            return Err(msg);
        }

        let mut st = self.state.lock().await;
        st.child = Some(child);
        st.provider = Some("cloudflared_token".into());
        st.url = Some(url.clone());
        st.stable = true;
        st.last_error = None;
        Ok(url)
    }

    pub async fn start_tailscale_funnel(&self, local_port: u16) -> Result<String, String> {
        let bin = find_tailscale().ok_or_else(|| {
            "tailscale CLI not found. Install Tailscale and sign in first.".to_string()
        })?;
        self.stop().await;

        let out = Command::new(&bin)
            .args(["funnel", "--bg", &local_port.to_string()])
            .output()
            .await
            .map_err(|e| format!("Failed to run tailscale funnel: {e}"))?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
            let msg = if err.is_empty() {
                "tailscale funnel failed. Ensure Funnel is enabled on your tailnet.".to_string()
            } else {
                format!("tailscale funnel failed: {err}")
            };
            let mut st = self.state.lock().await;
            st.last_error = Some(msg.clone());
            return Err(msg);
        }

        let status_out = match Command::new(&bin).args(["status", "--json"]).output().await {
            Ok(out) => out,
            Err(e) => {
                let rollback_ok = Command::new(&bin)
                    .args(["funnel", "--https=443", "off"])
                    .output()
                    .await
                    .is_ok_and(|o| o.status.success());
                let suffix = if rollback_ok {
                    "rolled back Funnel."
                } else {
                    "rollback failed — run `tailscale funnel --https=443 off` manually."
                };
                let msg = format!("Failed to read tailscale status ({e}); {suffix}");
                let mut st = self.state.lock().await;
                st.last_error = Some(msg.clone());
                return Err(msg);
            }
        };
        let val: Value = serde_json::from_slice(&status_out.stdout).unwrap_or_default();
        let Some(dns) = val["Self"]["DNSName"]
            .as_str()
            .map(|s| s.trim_end_matches('.').to_string())
            .filter(|s| !s.is_empty())
        else {
            let rollback_ok = Command::new(&bin)
                .args(["funnel", "--https=443", "off"])
                .output()
                .await
                .is_ok_and(|o| o.status.success());
            let suffix = if rollback_ok {
                "rolled back Funnel."
            } else {
                "rollback failed — run `tailscale funnel --https=443 off` manually."
            };
            let msg = format!(
                "Tailscale Funnel started, but could not determine Self.DNSName from `tailscale status --json`; {suffix}"
            );
            let mut st = self.state.lock().await;
            st.last_error = Some(msg.clone());
            return Err(msg);
        };
        let url = format!("https://{dns}");

        let mut st = self.state.lock().await;
        st.child = None;
        st.provider = Some("tailscale_funnel".into());
        st.url = Some(url.clone());
        st.stable = true;
        st.last_error = None;
        Ok(url)
    }

    pub async fn stop(&self) {
        let mut st = self.state.lock().await;
        if st.provider.as_deref() == Some("tailscale_funnel") {
            if let Some(bin) = find_tailscale() {
                let _ = Command::new(bin)
                    .args(["funnel", "--https=443", "off"])
                    .output()
                    .await;
            }
        }
        if let Some(mut child) = st.child.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        st.provider = None;
        st.url = None;
        st.stable = false;
        st.last_error = None;
    }
}

pub fn extract_trycloudflare_url(line: &str) -> Option<String> {
    let idx = line.find("https://")?;
    let rest = &line[idx..];
    let end = rest
        .find(|c: char| c.is_whitespace() || matches!(c, '|' | '"' | '\'' | ')'))
        .unwrap_or(rest.len());
    let candidate = rest[..end].trim_end_matches('/');
    if candidate.contains(".trycloudflare.com") {
        Some(candidate.to_string())
    } else {
        None
    }
}

fn find_cloudflared() -> Option<PathBuf> {
    find_binary(
        "cloudflared",
        &[
            "/opt/homebrew/bin/cloudflared",
            "/usr/local/bin/cloudflared",
            "/usr/bin/cloudflared",
        ],
    )
}

fn find_tailscale() -> Option<PathBuf> {
    find_binary(
        "tailscale",
        &[
            "/opt/homebrew/bin/tailscale",
            "/usr/local/bin/tailscale",
            "/usr/bin/tailscale",
            "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
        ],
    )
}

fn find_binary(name: &str, extras: &[&str]) -> Option<PathBuf> {
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let p = dir.join(name);
            if is_exec(&p) {
                return Some(p);
            }
        }
    }
    extras.iter().map(PathBuf::from).find(|p| is_exec(p))
}

fn is_exec(p: &std::path::Path) -> bool {
    let Ok(meta) = std::fs::metadata(p) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_trycloudflare_url_from_log_line() {
        let line = "2026-12-07T22:00:00Z INF |  https://calm-meadow-42.trycloudflare.com  |";
        assert_eq!(
            extract_trycloudflare_url(line),
            Some("https://calm-meadow-42.trycloudflare.com".into())
        );
        assert_eq!(extract_trycloudflare_url("no url here"), None);
    }
}
