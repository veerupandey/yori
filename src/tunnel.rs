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
                *st = TunnelState { last_error: Some(format!("Tunnel exited ({exit})")), ..Default::default() };
            }
        }
        json!({
            "available": { "cloudflared": find_cloudflared().is_some(), "tailscale": find_tailscale().is_some() },
            "active": st.url.is_some(),
            "provider": st.provider,
            "url": st.url,
            "stable": st.stable,
            "error": st.last_error,
        })
    }

    async fn fail(&self, msg: String) -> Result<String, String> {
        self.state.lock().await.last_error = Some(msg.clone());
        Err(msg)
    }

    async fn set_active(&self, child: Option<Child>, provider: &str, url: String, stable: bool) -> Result<String, String> {
        *self.state.lock().await = TunnelState {
            child,
            provider: Some(provider.into()),
            url: Some(url.clone()),
            stable,
            last_error: None,
        };
        Ok(url)
    }

    async fn spawn_cloudflared(&self, args: &[&str], token_env: Option<&str>, stderr: Stdio) -> Result<Child, String> {
        let bin = find_cloudflared()
            .ok_or_else(|| "cloudflared not found. Install via `brew install cloudflared`.".to_string())?;
        self.stop().await;
        let mut cmd = Command::new(&bin);
        cmd.args(args).stdout(Stdio::null()).stderr(stderr).kill_on_drop(true);
        if let Some(tok) = token_env {
            cmd.env("TUNNEL_TOKEN", tok);
        }
        cmd.spawn().map_err(|e| format!("Failed to start cloudflared: {e}"))
    }

    async fn rollback_tailscale(&self, bin: &std::path::Path, prefix: String) -> Result<String, String> {
        let suffix = if tailscale_funnel_off(bin).await {
            "rolled back Funnel."
        } else {
            "rollback failed — run `tailscale funnel --https=443 off` manually."
        };
        self.fail(format!("{prefix}; {suffix}")).await
    }

    pub async fn start_cloudflared_quick(&self, local_bind: &str) -> Result<String, String> {
        let target = format!("http://{local_bind}");
        let mut child = self.spawn_cloudflared(&["tunnel", "--no-autoupdate", "--url", &target], None, Stdio::piped()).await?;
        let stderr = child.stderr.take().ok_or_else(|| "Failed to capture cloudflared output".to_string())?;
        match read_quick_url(stderr).await {
            Ok(url) => self.set_active(Some(child), "cloudflared_quick", url, false).await,
            Err(msg) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                self.fail(msg).await
            }
        }
    }

    pub async fn start_cloudflared_token(&self, token: &str, public_url: &str) -> Result<String, String> {
        let token = token.trim();
        let url = public_url.trim().trim_end_matches('/').to_string();
        if token.is_empty() {
            return Err("Cloudflare tunnel token is required.".into());
        }
        if !url.starts_with("https://") {
            return Err("Enter your tunnel's public https:// URL.".into());
        }
        let mut child = self.spawn_cloudflared(&["tunnel", "--no-autoupdate", "run"], Some(token), Stdio::piped()).await?;
        let stderr = child.stderr.take();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        if let Ok(Some(exit)) = child.try_wait() {
            let mut detail = String::new();
            if let Some(s) = stderr {
                let mut lines = BufReader::new(s).lines();
                while let Ok(Ok(Some(l))) = tokio::time::timeout(Duration::from_millis(150), lines.next_line()).await {
                    if !l.trim().is_empty() { detail = l; }
                }
            }
            let suffix = if detail.is_empty() { "Verify your tunnel token.".into() } else { detail };
            return self.fail(format!("cloudflared exited immediately ({exit}): {suffix}")).await;
        }
        if let Some(s) = stderr {
            tokio::spawn(async move {
                let mut lines = BufReader::new(s).lines();
                while let Ok(Some(_)) = lines.next_line().await {}
            });
        }
        self.set_active(Some(child), "cloudflared_token", url, true).await
    }

    pub async fn start_tailscale_funnel(&self, local_port: u16) -> Result<String, String> {
        let bin = find_tailscale()
            .ok_or_else(|| "tailscale CLI not found. Install Tailscale and sign in first.".to_string())?;
        self.stop().await;

        let out = Command::new(&bin)
            .args(["funnel", "--bg", &local_port.to_string()])
            .output()
            .await
            .map_err(|e| format!("Failed to run tailscale funnel: {e}"))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let combined = [stderr, stdout].into_iter().filter(|s| !s.is_empty()).collect::<Vec<_>>().join(" — ");
            let msg = if combined.is_empty() {
                "tailscale funnel failed. Ensure Funnel is enabled on your tailnet.".to_string()
            } else {
                format!("tailscale funnel failed: {combined}")
            };
            return self.fail(msg).await;
        }

        let status_out = match Command::new(&bin).args(["status", "--json"]).output().await {
            Ok(out) => out,
            Err(e) => return self.rollback_tailscale(&bin, format!("Failed to read tailscale status ({e})")).await,
        };
        let val: Value = serde_json::from_slice(&status_out.stdout).unwrap_or_default();
        let Some(dns) = val["Self"]["DNSName"]
            .as_str()
            .map(|s| s.trim_end_matches('.').to_string())
            .filter(|s| !s.is_empty())
        else {
            return self
                .rollback_tailscale(&bin, "Tailscale Funnel started, but could not determine Self.DNSName from `tailscale status --json`".into())
                .await;
        };
        self.set_active(None, "tailscale_funnel", format!("https://{dns}"), true).await
    }

    pub async fn stop(&self) {
        let mut st = self.state.lock().await;
        if st.provider.as_deref() == Some("tailscale_funnel") {
            if let Some(bin) = find_tailscale() {
                let _ = tailscale_funnel_off(&bin).await;
            }
        }
        if let Some(mut child) = st.child.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        *st = TunnelState::default();
    }
}

async fn read_quick_url(stderr: tokio::process::ChildStderr) -> Result<String, String> {
    let mut lines = BufReader::new(stderr).lines();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut recent_err = String::new();
    while let Some(remaining) = deadline.checked_duration_since(tokio::time::Instant::now()).filter(|d| !d.is_zero()) {
        match tokio::time::timeout(remaining, lines.next_line()).await {
            Ok(Ok(Some(line))) => {
                if let Some(url) = extract_trycloudflare_url(&line) {
                    // Drain remaining stderr in background so cloudflared never blocks on a full pipe.
                    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
                    return Ok(url);
                }
                let low = line.to_ascii_lowercase();
                if low.contains("err") || low.contains("fail") || low.contains("fatal") || low.contains("429") {
                    recent_err = line;
                }
            }
            Ok(Err(e)) => { recent_err = e.to_string(); break; }
            Ok(Ok(None)) | Err(_) => break,
        }
    }
    Err(if recent_err.is_empty() {
        "Timed out waiting for Cloudflare Quick Tunnel URL.".into()
    } else {
        format!("Cloudflare Quick Tunnel failed: {recent_err}")
    })
}

async fn tailscale_funnel_off(bin: &std::path::Path) -> bool {
    Command::new(bin).args(["funnel", "--https=443", "off"]).output().await.is_ok_and(|o| o.status.success())
}

pub fn extract_trycloudflare_url(line: &str) -> Option<String> {
    let rest = &line[line.find("https://")?..];
    let end = rest.find(|c: char| c.is_whitespace() || matches!(c, '|' | '"' | '\'' | ')')).unwrap_or(rest.len());
    let candidate = rest[..end].trim_end_matches('/');
    let url = reqwest::Url::parse(candidate).ok()?;
    (url.scheme() == "https" && url.host_str().is_some_and(|h| h.ends_with(".trycloudflare.com") && h.len() > ".trycloudflare.com".len()))
        .then(|| candidate.to_string())
}

fn find_cloudflared() -> Option<PathBuf> {
    find_binary("cloudflared", &["/opt/homebrew/bin/cloudflared", "/usr/local/bin/cloudflared", "/usr/bin/cloudflared"])
}

fn find_tailscale() -> Option<PathBuf> {
    find_binary("tailscale", &[
        "/opt/homebrew/bin/tailscale",
        "/usr/local/bin/tailscale",
        "/usr/bin/tailscale",
        "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
    ])
}

fn find_binary(name: &str, extras: &[&str]) -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("PATH")
        .and_then(|v| std::env::split_paths(&v).map(|d| d.join(name)).find(|p| is_exec(p)))
    {
        return Some(p);
    }
    extras.iter().map(PathBuf::from).find(|p| is_exec(p))
}

fn is_exec(p: &std::path::Path) -> bool {
    let Ok(meta) = std::fs::metadata(p) else { return false };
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
        assert_eq!(
            extract_trycloudflare_url("INF https://abc-123.trycloudflare.com"),
            Some("https://abc-123.trycloudflare.com".into())
        );
        assert_eq!(extract_trycloudflare_url("no url here"), None);
        assert_eq!(
            extract_trycloudflare_url("https://evil.com/.trycloudflare.com"),
            None
        );
        assert_eq!(
            extract_trycloudflare_url("https://evil.com/?x=.trycloudflare.com"),
            None
        );
        assert_eq!(extract_trycloudflare_url("https://.trycloudflare.com"), None);
    }
}
