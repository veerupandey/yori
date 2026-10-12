use crate::config;
use crate::db;
use crate::kageha::KagehaClient;
use serde_json::{json, Value};
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::Command;

pub fn open_in_browser(url: &str) {
    #[cfg(target_os = "macos")]
    let _ = Command::new("open").arg(url).spawn();
    #[cfg(target_os = "linux")]
    let _ = Command::new("xdg-open").arg(url).spawn();
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let _ = url;
}

pub fn run_init() -> Result<(), String> {
    config::load_dotenv_defaults();
    let data_dir = std::env::var("YORI_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| config::default_data_dir());
    std::fs::create_dir_all(&data_dir).map_err(|e| e.to_string())?;

    println!();
    println!("  Yori Setup (powered by Kageha)");
    println!("  ──────────────────────────────");
    println!("  Press Enter to accept any default shown in [brackets].\n");

    let mode = prompt("Deployment mode (local / hub)", "local")?.to_lowercase();
    let mode = if mode == "hub" { "hub" } else { "local" };

    let detected_tz = jiff::tz::TimeZone::try_system()
        .ok()
        .and_then(|tz| tz.iana_name().map(str::to_string))
        .filter(|n| n.contains('/') && !n.starts_with("Etc/"))
        .unwrap_or_else(|| "America/Toronto".to_string());
    let timezone = prompt("Your IANA timezone", &detected_tz)?;
    let quiet_start = prompt("Quiet hours start (0-23)", "22")?;
    let quiet_end = prompt("Quiet hours end (0-23)", "8")?;

    let detected_bin = config::discover_kageha_bin();
    let mut kageha_url = String::new();
    let mut kageha_token = String::new();
    let mut kageha_bin = String::new();
    let mut kageha_res = String::new();

    if let Some(ref bin) = detected_bin {
        println!("\n  Detected local kageha-loop: {}", bin.display());
        let use_local = prompt("Auto-spawn this local kageha-loop? (y/n)", "y")?;
        if use_local.eq_ignore_ascii_case("y") || use_local.eq_ignore_ascii_case("yes") {
            kageha_bin = bin.display().to_string();
            if let Some(res) = config::discover_kageha_resources(bin) {
                kageha_res = res.display().to_string();
            }
        }
    }
    if kageha_bin.is_empty() {
        println!("\n  Kageha Engine (https://github.com/veerupandey/kageha)");
        kageha_url = prompt(
            "Kageha HTTP URL (leave blank to configure in Owner Desk later)",
            "",
        )?;
        if !kageha_url.is_empty() {
            kageha_token = prompt("Kageha bearer token (if enabled)", "")?;
        }
    }

    let mut mac_messages = false;
    let mut mac_handle = String::new();
    if cfg!(target_os = "macos") && mode == "local" {
        let enable_mac = prompt("\nEnable built-in macOS Messages.app bridge? (y/n)", "n")?;
        if enable_mac.eq_ignore_ascii_case("y") || enable_mac.eq_ignore_ascii_case("yes") {
            mac_messages = true;
            mac_handle = prompt("Allowed iMessage phone/email handle (optional)", "")?;
        }
    }

    let tg_token = prompt("\nTelegram Bot token (optional, Enter to skip)", "")?;
    let tg_chat = if !tg_token.is_empty() {
        prompt("Allowed Telegram chat ID (optional)", "")?
    } else {
        String::new()
    };

    let detected_keys: Vec<&str> = [
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "OPENROUTER_API_KEY",
    ]
    .iter()
    .copied()
    .filter(|k| {
        std::env::var(k)
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false)
    })
    .collect();

    println!("\n  AI Model Provider (LLM):");
    if !detected_keys.is_empty() {
        println!("    Detected in environment: {}", detected_keys.join(", "));
    }
    println!("    1. OpenAI (OPENAI_API_KEY)");
    println!("    2. Anthropic (ANTHROPIC_API_KEY)");
    println!("    3. Google Gemini (GEMINI_API_KEY)");
    println!("    4. OpenRouter / Custom OpenAI-compatible (configure in Owner Desk -> Models)");
    println!("    5. Local Ollama (no API key — discover models in Owner Desk -> Models)");
    println!("    6. Skip (use Codex login, existing env vars, or configure in Owner Desk)");
    let llm_default = if detected_keys.is_empty() { "1" } else { "6" };
    let llm_choice = prompt("Choose provider [1-6]", llm_default)?;
    let mut llm_env_pair: Option<(&'static str, String)> = None;
    match llm_choice.trim() {
        "1" => {
            let key = prompt("OpenAI API key (sk-..., Enter to skip)", "")?;
            if !key.is_empty() {
                llm_env_pair = Some(("OPENAI_API_KEY", key));
            }
        }
        "2" => {
            let key = prompt("Anthropic API key (sk-ant-..., Enter to skip)", "")?;
            if !key.is_empty() {
                llm_env_pair = Some(("ANTHROPIC_API_KEY", key));
            }
        }
        "3" => {
            let key = prompt("Google Gemini API key (Enter to skip)", "")?;
            if !key.is_empty() {
                llm_env_pair = Some(("GEMINI_API_KEY", key));
            }
        }
        "4" => {
            let key = prompt(
                "OpenRouter API key (optional, Enter to configure in Owner Desk)",
                "",
            )?;
            if !key.is_empty() {
                llm_env_pair = Some(("OPENROUTER_API_KEY", key));
            }
            println!(
                "    Tip: Open Owner Desk -> Models after starting Yori to pick OpenRouter models."
            );
        }
        "5" => {
            println!("    Tip: Open Owner Desk -> Models -> Custom / Local Endpoint and click Discover (http://127.0.0.1:11434/v1).");
        }
        _ => {}
    }
    let default_model_override = prompt(
        "Default model override (optional, e.g. openai/gpt-4o, Enter for Kageha default)",
        "",
    )?;

    let mut lines = vec![
        "# Generated by `yori init`".to_string(),
        format!("YORI_MODE={mode}"),
        "YORI_BIND=127.0.0.1:4141".to_string(),
        format!("YORI_DATA_DIR={}", data_dir.display()),
        format!("YORI_TIMEZONE={timezone}"),
        format!("YORI_QUIET_START_HOUR={quiet_start}"),
        format!("YORI_QUIET_END_HOUR={quiet_end}"),
        "YORI_PROACTIVE_CAP_PER_HOUR=3".to_string(),
    ];
    if let Some((env_name, val)) = llm_env_pair {
        lines.push(format!("{env_name}={val}"));
    }
    if !default_model_override.is_empty() {
        lines.push(format!("YORI_CHANNEL_MODELS={default_model_override}"));
    }
    if !kageha_bin.is_empty() {
        lines.push(format!("KAGEHA_BIN={kageha_bin}"));
    }
    if !kageha_res.is_empty() {
        lines.push(format!("KAGEHA_RESOURCE_DIR={kageha_res}"));
    }
    if !kageha_url.is_empty() {
        lines.push(format!("KAGEHA_URL={kageha_url}"));
    }
    if !kageha_token.is_empty() {
        lines.push(format!("KAGEHA_TOKEN={kageha_token}"));
    }
    if mac_messages {
        lines.push("YORI_MAC_MESSAGES=1".to_string());
        if !mac_handle.is_empty() {
            lines.push(format!("YORI_MAC_ALLOWED_HANDLE={mac_handle}"));
        }
    }
    if !tg_token.is_empty() {
        lines.push(format!("TELEGRAM_BOT_TOKEN={tg_token}"));
        lines.push("TELEGRAM_POLL=1".to_string());
        if !tg_chat.is_empty() {
            lines.push(format!("TELEGRAM_ALLOWED_CHAT_IDS={tg_chat}"));
        }
    }

    let env_path = data_dir.join(".env");
    if env_path.exists() {
        let _ = std::fs::copy(&env_path, data_dir.join(".env.bak"));
    }
    std::fs::write(&env_path, format!("{}\n", lines.join("\n"))).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&env_path, std::fs::Permissions::from_mode(0o600));
    }

    println!("\n  Saved configuration to {}", env_path.display());
    println!("\n  Next steps:");
    println!("    1. Start Yori and open Owner Desk:  yori serve --open");
    println!("    2. Configure/test AI models:        yori models   (or Owner Desk -> Models)");
    println!("    3. Run automatically on login:      yori service install");
    println!("    4. Check diagnostics anytime:       yori doctor\n");
    Ok(())
}

/// Resolve the active Kageha URL & bearer token from env or the running Yori SQLite state.
pub fn resolve_kageha_connection(cfg: &config::Config) -> (String, String) {
    if let Some(ref url) = cfg.kageha_url {
        return (url.clone(), cfg.kageha_token.clone().unwrap_or_default());
    }
    if cfg.db_path().exists() {
        if let Ok(conn) = db::open(&cfg.db_path()) {
            if let Ok(Some(t)) = db::get_tenant(&conn.lock().unwrap(), db::DEFAULT_TENANT) {
                if !t.kageha_url.trim().is_empty() {
                    return (t.kageha_url, t.kageha_token);
                }
            }
        }
    }
    (
        "http://127.0.0.1:8787".to_string(),
        cfg.kageha_token.clone().unwrap_or_default(),
    )
}

pub async fn run_models(args: &[String]) -> Result<(), String> {
    let cfg = config::Config::from_env();
    let (url, token) = resolve_kageha_connection(&cfg);
    let client = KagehaClient::new(&url, &token);
    let action = args.first().map(String::as_str).unwrap_or("list");

    match action {
        "list" | "status" => {
            let (status, _, _, body) = client
                .proxy_raw(reqwest::Method::GET, "provider-setup", None, Vec::new(), None)
                .await?;
            let val: Value = serde_json::from_slice(&body)
                .map_err(|_| format!("Unexpected response from Kageha (HTTP {status})"))?;
            if status >= 400 {
                return Err(val["error"]
                    .as_str()
                    .unwrap_or("Failed to query Kageha models")
                    .to_string());
            }
            let locked = val["credentials"]["locked"].as_bool().unwrap_or(false);
            let default_model = val["default_model"].as_str().unwrap_or("");
            let ready: Vec<&Value> = val["models"]
                .as_array()
                .map(|a| a.iter().filter(|m| m["ready"] == true).collect())
                .unwrap_or_default();

            println!("Yori AI Models (Kageha at {url})");
            println!(
                "  Default:  {}",
                if default_model.is_empty() {
                    "(none)"
                } else {
                    default_model
                }
            );
            if locked {
                println!("  Vault:    LOCKED — run `yori models unlock` or unlock in Owner Desk -> Models");
            }
            println!("  Ready ({}):", ready.len());
            for m in &ready {
                let id = m["id"].as_str().unwrap_or("");
                let name = m["display_name"].as_str().unwrap_or(id);
                let mark = if id == default_model { "*" } else { " " };
                println!("   {mark} {id:<38} {name}");
            }
            if ready.is_empty() {
                println!("    No models are ready yet. Add a provider key via:");
                println!("      yori models set-key openai <YOUR_API_KEY>");
                println!("      yori models set-key anthropic <YOUR_API_KEY>");
                println!("      yori models set-key gemini <YOUR_API_KEY>");
                println!("    Or open Owner Desk -> Models for OpenRouter, Ollama, and ChatGPT Codex.");
            }
            Ok(())
        }
        "set-default" => {
            let model_id = args
                .get(1)
                .map(String::as_str)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| "Usage: yori models set-default <model_id>".to_string())?;
            let payload = serde_json::to_vec(&json!({ "default": model_id }))
                .map_err(|e| e.to_string())?;
            let (status, _, _, body) = client
                .proxy_raw(
                    reqwest::Method::POST,
                    "provider-setup/roles",
                    None,
                    payload,
                    Some("application/json"),
                )
                .await?;
            let val: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
            if status >= 400 {
                return Err(val["error"]
                    .as_str()
                    .unwrap_or("Failed to set default model")
                    .to_string());
            }
            println!("Default model set to: {model_id}");
            Ok(())
        }
        "set-key" => {
            let provider = args
                .get(1)
                .map(String::as_str)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| "Usage: yori models set-key <openai|anthropic|gemini> [api_key]".to_string())?;
            let key = if let Some(k) = args.get(2).filter(|s| !s.trim().is_empty()) {
                k.clone()
            } else {
                prompt(&format!("API key for {provider}"), "")?
            };
            if key.trim().is_empty() {
                return Err("API key cannot be empty".into());
            }
            let verify = matches!(provider, "openai" | "anthropic");
            let payload = serde_json::to_vec(&json!({
                "provider": provider,
                "api_key": key.trim(),
                "verify": verify,
            }))
            .map_err(|e| e.to_string())?;
            let (status, _, _, body) = client
                .proxy_raw(
                    reqwest::Method::POST,
                    "provider-setup/key",
                    None,
                    payload,
                    Some("application/json"),
                )
                .await?;
            let val: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
            if status >= 400 {
                return Err(val["error"]
                    .as_str()
                    .unwrap_or("Failed to save provider key")
                    .to_string());
            }
            println!("Saved {provider} API key into Kageha's credential vault.");
            Ok(())
        }
        "test" => {
            let model_id = args.get(1).map(String::as_str).unwrap_or("");
            let payload = serde_json::to_vec(&json!({ "model_id": model_id }))
                .map_err(|e| e.to_string())?;
            let (status, _, _, body) = client
                .proxy_raw(
                    reqwest::Method::POST,
                    "provider-setup/test",
                    None,
                    payload,
                    Some("application/json"),
                )
                .await?;
            let val: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
            if status >= 400 {
                return Err(val["error"]
                    .as_str()
                    .unwrap_or("Model test failed")
                    .to_string());
            }
            println!(
                "Model test OK: {} ({})",
                val["model_id"].as_str().unwrap_or("default"),
                val["message"].as_str().unwrap_or("OK")
            );
            Ok(())
        }
        "unlock" => {
            let (status, _, _, body) = client
                .proxy_raw(
                    reqwest::Method::POST,
                    "provider-setup/unlock",
                    None,
                    b"{}".to_vec(),
                    Some("application/json"),
                )
                .await?;
            let val: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
            if status >= 400 {
                return Err(val["error"]
                    .as_str()
                    .unwrap_or("Failed to unlock Kageha vault")
                    .to_string());
            }
            println!("Kageha credential vault unlocked.");
            Ok(())
        }
        _ => Err(
            "Usage: yori models [list | set-default <model_id> | set-key <provider> [api_key] | test [model_id] | unlock]"
                .into(),
        ),
    }
}

pub fn run_service(action: &str) -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let home = std::env::var("HOME").map_err(|_| "HOME is not set".to_string())?;
    let data_dir = std::env::var("YORI_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(&home).join(".yori"));
    let logs_dir = data_dir.join("logs");
    std::fs::create_dir_all(&logs_dir).map_err(|e| e.to_string())?;

    if cfg!(target_os = "macos") {
        let agents_dir = PathBuf::from(&home).join("Library/LaunchAgents");
        let plist_path = agents_dir.join("com.yori.agent.plist");
        match action {
            "install" => {
                std::fs::create_dir_all(&agents_dir).map_err(|e| e.to_string())?;
                let plist = format!(
                    r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.yori.agent</string>
    <key>ProgramArguments</key>
    <array>
        <string>{}</string>
        <string>serve</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>{}</string>
    <key>StandardErrorPath</key>
    <string>{}</string>
</dict>
</plist>
"#,
                    exe.display(),
                    logs_dir.join("yori.out.log").display(),
                    logs_dir.join("yori.err.log").display()
                );
                std::fs::write(&plist_path, plist).map_err(|e| e.to_string())?;
                let _ = Command::new("launchctl")
                    .args(["unload", &plist_path.to_string_lossy()])
                    .output();
                let status = Command::new("launchctl")
                    .args(["load", "-w", &plist_path.to_string_lossy()])
                    .status()
                    .map_err(|e| format!("launchctl load failed: {e}"))?;
                if !status.success() {
                    return Err("launchctl load returned non-zero status".into());
                }
                println!(
                    "Installed and started macOS LaunchAgent: {}",
                    plist_path.display()
                );
                println!("Logs: {}", logs_dir.display());
                Ok(())
            }
            "uninstall" => {
                if plist_path.exists() {
                    let _ = Command::new("launchctl")
                        .args(["unload", "-w", &plist_path.to_string_lossy()])
                        .status();
                    let _ = std::fs::remove_file(&plist_path);
                    println!("Uninstalled LaunchAgent: {}", plist_path.display());
                } else {
                    println!("LaunchAgent is not installed.");
                }
                Ok(())
            }
            "status" => {
                let out = Command::new("launchctl")
                    .args(["list", "com.yori.agent"])
                    .output()
                    .map_err(|e| e.to_string())?;
                if out.status.success() {
                    println!(
                        "com.yori.agent is loaded:\n{}",
                        String::from_utf8_lossy(&out.stdout)
                    );
                } else {
                    println!(
                        "com.yori.agent is not currently loaded (plist exists: {}).",
                        plist_path.exists()
                    );
                }
                Ok(())
            }
            _ => Err("Usage: yori service [install | uninstall | status]".into()),
        }
    } else if cfg!(target_os = "linux") {
        let unit_dir = PathBuf::from(&home).join(".config/systemd/user");
        let unit_path = unit_dir.join("yori.service");
        match action {
            "install" => {
                std::fs::create_dir_all(&unit_dir).map_err(|e| e.to_string())?;
                let unit = format!(
                    "[Unit]\nDescription=Yori Personal Assistant Runtime\nAfter=network-online.target\n\n[Service]\nType=simple\nExecStart={} serve\nRestart=on-failure\nRestartSec=3\n\n[Install]\nWantedBy=default.target\n",
                    exe.display()
                );
                std::fs::write(&unit_path, unit).map_err(|e| e.to_string())?;
                let _ = Command::new("systemctl")
                    .args(["--user", "daemon-reload"])
                    .status();
                let status = Command::new("systemctl")
                    .args(["--user", "enable", "--now", "yori.service"])
                    .status()
                    .map_err(|e| format!("systemctl enable failed: {e}"))?;
                if !status.success() {
                    return Err("systemctl --user enable failed".into());
                }
                println!(
                    "Installed and started user systemd service: {}",
                    unit_path.display()
                );
                Ok(())
            }
            "uninstall" => {
                let _ = Command::new("systemctl")
                    .args(["--user", "disable", "--now", "yori.service"])
                    .status();
                if unit_path.exists() {
                    let _ = std::fs::remove_file(&unit_path);
                    let _ = Command::new("systemctl")
                        .args(["--user", "daemon-reload"])
                        .status();
                }
                println!("Uninstalled user systemd service.");
                Ok(())
            }
            "status" => {
                let out = Command::new("systemctl")
                    .args(["--user", "status", "--no-pager", "yori.service"])
                    .output()
                    .map_err(|e| e.to_string())?;
                println!("{}", String::from_utf8_lossy(&out.stdout));
                Ok(())
            }
            _ => Err("Usage: yori service [install | uninstall | status]".into()),
        }
    } else {
        Err("`yori service` is supported on macOS and Linux.".into())
    }
}

pub fn run_upgrade() -> Result<(), String> {
    println!("Upgrading Yori via official installer (veerupandey/yori)...");
    let status = Command::new("sh")
        .arg("-c")
        .arg("curl -fsSL https://raw.githubusercontent.com/veerupandey/yori/main/install.sh | sh")
        .status()
        .map_err(|e| format!("Failed to launch installer: {e}"))?;
    if !status.success() {
        return Err("Installer exited with non-zero status".into());
    }
    Ok(())
}

fn prompt(label: &str, default: &str) -> Result<String, String> {
    if default.is_empty() {
        print!("  {label}: ");
    } else {
        print!("  {label} [{default}]: ");
    }
    io::stdout().flush().map_err(|e| e.to_string())?;
    let mut buf = String::new();
    io::stdin().read_line(&mut buf).map_err(|e| e.to_string())?;
    let trimmed = buf.trim();
    if trimmed.is_empty() {
        Ok(default.to_string())
    } else {
        Ok(trimmed.to_string())
    }
}
