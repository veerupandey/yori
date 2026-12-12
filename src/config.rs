use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::env;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Local,
    Hub,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub mode: Mode,
    pub bind: String,
    pub data_dir: PathBuf,
    pub public_url: String,
    pub timezone: String,
    pub quiet_start_hour: u8,
    pub quiet_end_hour: u8,
    pub proactive_cap_per_hour: usize,
    pub kageha_url: Option<String>,
    pub kageha_token: Option<String>,
    pub kageha_bin: Option<PathBuf>,
    pub kageha_workspace: PathBuf,
    pub kageha_resource_dir: Option<PathBuf>,
    pub mac_messages_local: bool,
    pub mac_allowed_handle: Option<String>,
    pub channel_models: Vec<String>,
    pub media_model: Option<String>,
    pub autonomy: String,
    pub auth_secret: String,
    pub admin_token: Option<String>,
    pub linq: LinqConfig,
    pub telegram: TelegramConfig,
    pub twilio: TwilioConfig,
    pub whatsapp_qr: WhatsappQrConfig,
    pub oauth_defaults: HashMap<String, OAuthAppDefault>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OAuthAppDefault {
    pub client_id: String,
    pub client_secret: String,
    pub config_id: Option<String>,
    pub webhook_verify_token: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LinqConfig {
    pub api_base: String,
    pub api_token: Option<String>,
    pub webhook_secret: Option<String>,
    pub from_number: Option<String>,
    pub allowed_senders: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TelegramConfig {
    pub bot_token: Option<String>,
    pub webhook_secret: Option<String>,
    pub allowed_chat_ids: Vec<String>,
    pub poll: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TwilioConfig {
    pub account_sid: Option<String>,
    pub auth_token: Option<String>,
    pub sms_from: Option<String>,
    pub whatsapp_from: Option<String>,
    pub voice_from: Option<String>,
    pub api_base: String,
}

impl TwilioConfig {
    pub fn effective_api_base(&self) -> &str {
        let base = self.api_base.trim().trim_end_matches('/');
        if base.is_empty() {
            "https://api.twilio.com"
        } else {
            base
        }
    }

    pub fn effective_voice_from(&self) -> Option<&str> {
        self.voice_from.as_deref().or(self.sms_from.as_deref())
    }

    pub fn voice_configured(&self) -> bool {
        self.account_sid.is_some()
            && self.auth_token.is_some()
            && self.effective_voice_from().is_some()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WhatsappQrConfig {
    pub enabled: bool,
    pub sidecar_url: String,
    pub shared_secret: Option<String>,
}

impl Config {
    pub fn from_env() -> Self {
        load_dotenv_defaults();

        let mode = match env::var("YORI_MODE").as_deref() {
            Ok("hub") | Ok("HUB") => Mode::Hub,
            _ => Mode::Local,
        };
        let bind = env::var("YORI_BIND").unwrap_or_else(|_| "127.0.0.1:4141".into());
        let data_dir = env::var("YORI_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| default_data_dir());
        let public_url = env::var("YORI_PUBLIC_URL")
            .unwrap_or_else(|_| format!("http://{bind}"))
            .trim_end_matches('/')
            .to_string();
        let timezone = env::var("YORI_TIMEZONE").unwrap_or_else(|_| detect_system_tz());
        let quiet_start_hour = env_u8("YORI_QUIET_START_HOUR", 22);
        let quiet_end_hour = env_u8("YORI_QUIET_END_HOUR", 8);
        let proactive_cap_per_hour = env::var("YORI_PROACTIVE_CAP_PER_HOUR")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(3);
        let kageha_url = non_empty_env("KAGEHA_URL").map(|s| s.trim_end_matches('/').to_string());
        let kageha_token = non_empty_env("KAGEHA_TOKEN");
        let kageha_bin = non_empty_env("KAGEHA_BIN")
            .map(PathBuf::from)
            .or_else(discover_kageha_bin);
        let kageha_workspace = non_empty_env("KAGEHA_WORKSPACE")
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("workspace"));
        let kageha_resource_dir = non_empty_env("KAGEHA_RESOURCE_DIR")
            .map(PathBuf::from)
            .or_else(|| kageha_bin.as_deref().and_then(discover_kageha_resources));
        let mac_messages_local = env::var("YORI_MAC_MESSAGES")
            .map(|v| matches!(v.as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        let mac_allowed_handle = non_empty_env("YORI_MAC_ALLOWED_HANDLE");
        let channel_models = env::var("YORI_CHANNEL_MODELS")
            .ok()
            .map(|s| {
                s.split(',')
                    .map(|item| item.trim().to_string())
                    .filter(|item| !item.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let media_model = non_empty_env("YORI_MEDIA_MODEL");
        let autonomy = match env::var("YORI_AUTONOMY")
            .unwrap_or_else(|_| "full".into())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "ask" => "ask".to_string(),
            "auto_review" | "auto" => "auto_review".to_string(),
            _ => "full".to_string(),
        };
        let auth_secret = non_empty_env("YORI_AUTH_SECRET")
            .unwrap_or_else(|| load_or_create_auth_secret(&data_dir));
        let admin_token = non_empty_env("YORI_ADMIN_TOKEN");

        let linq = LinqConfig {
            api_base: env::var("LINQ_API_BASE")
                .unwrap_or_else(|_| "https://api.linqapp.com/api/partner/v3".into())
                .trim_end_matches('/')
                .to_string(),
            api_token: non_empty_env("LINQ_API_TOKEN"),
            webhook_secret: non_empty_env("LINQ_WEBHOOK_SECRET"),
            from_number: non_empty_env("LINQ_FROM_NUMBER"),
            allowed_senders: env::var("LINQ_ALLOWED_SENDERS")
                .ok()
                .map(|s| {
                    s.split(',')
                        .map(|v| v.trim().to_string())
                        .filter(|v| !v.is_empty())
                        .collect()
                })
                .unwrap_or_default(),
        };

        let telegram = TelegramConfig {
            bot_token: non_empty_env("TELEGRAM_BOT_TOKEN"),
            webhook_secret: non_empty_env("TELEGRAM_WEBHOOK_SECRET"),
            allowed_chat_ids: env::var("TELEGRAM_ALLOWED_CHAT_IDS")
                .ok()
                .map(|s| {
                    s.split(',')
                        .map(|v| v.trim().to_string())
                        .filter(|v| !v.is_empty())
                        .collect()
                })
                .unwrap_or_default(),
            poll: env::var("TELEGRAM_POLL")
                .map(|v| matches!(v.as_str(), "1" | "true" | "yes"))
                .unwrap_or(false),
        };

        let twilio = TwilioConfig {
            account_sid: non_empty_env("TWILIO_ACCOUNT_SID"),
            auth_token: non_empty_env("TWILIO_AUTH_TOKEN"),
            sms_from: non_empty_env("TWILIO_SMS_FROM"),
            whatsapp_from: non_empty_env("TWILIO_WHATSAPP_FROM"),
            voice_from: non_empty_env("TWILIO_VOICE_FROM"),
            api_base: env::var("TWILIO_API_BASE")
                .unwrap_or_else(|_| "https://api.twilio.com".into())
                .trim_end_matches('/')
                .to_string(),
        };

        let whatsapp_qr = WhatsappQrConfig {
            enabled: env::var("YORI_WHATSAPP_QR_ENABLED")
                .map(|v| matches!(v.as_str(), "1" | "true" | "yes"))
                .unwrap_or(false),
            sidecar_url: env::var("YORI_WHATSAPP_QR_URL")
                .unwrap_or_else(|_| "http://127.0.0.1:4142".into())
                .trim_end_matches('/')
                .to_string(),
            shared_secret: non_empty_env("YORI_WHATSAPP_QR_SECRET"),
        };

        Self {
            mode,
            bind,
            data_dir,
            public_url,
            timezone,
            quiet_start_hour,
            quiet_end_hour,
            proactive_cap_per_hour,
            kageha_url,
            kageha_token,
            kageha_bin,
            kageha_workspace,
            kageha_resource_dir,
            mac_messages_local,
            mac_allowed_handle,
            channel_models,
            media_model,
            autonomy,
            auth_secret,
            admin_token,
            linq,
            telegram,
            twilio,
            whatsapp_qr,
            oauth_defaults: load_oauth_defaults(),
        }
    }

    pub fn db_path(&self) -> PathBuf {
        self.data_dir.join("yori.sqlite")
    }

    pub fn media_dir(&self) -> PathBuf {
        self.data_dir.join("media")
    }
}

fn non_empty_env(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_u8(name: &str, default: u8) -> u8 {
    env::var(name)
        .ok()
        .and_then(|v| v.parse::<u8>().ok())
        .filter(|&h| h <= 23)
        .unwrap_or(default)
}

fn detect_system_tz() -> String {
    jiff::tz::TimeZone::try_system()
        .ok()
        .and_then(|tz| tz.iana_name().map(str::to_string))
        .filter(|name| name.contains('/') && !name.starts_with("Etc/"))
        .unwrap_or_else(|| "UTC".to_string())
}

pub fn default_data_dir() -> PathBuf {
    env::var("HOME")
        .map(|h| PathBuf::from(h).join(".yori"))
        .unwrap_or_else(|_| PathBuf::from("./data"))
}

pub fn load_dotenv_defaults() {
    // Precedence: explicit shell env > ./.env > $YORI_DATA_DIR/.env (or ~/.yori/.env)
    let cwd_env = PathBuf::from(".env");
    if cwd_env.is_file() {
        load_dotenv_file(&cwd_env);
    }
    let home_env = env::var("YORI_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| default_data_dir())
        .join(".env");
    if home_env.is_file() {
        load_dotenv_file(&home_env);
    }
}

pub fn parse_dotenv_line(line: &str) -> Option<(String, String)> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    let stripped = trimmed.strip_prefix("export ").unwrap_or(trimmed).trim();
    let (raw_key, raw_val) = stripped.split_once('=')?;
    let key = raw_key.trim();
    if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return None;
    }
    let val_trimmed = raw_val.trim();
    let value = if (val_trimmed.starts_with('"')
        && val_trimmed.ends_with('"')
        && val_trimmed.len() >= 2)
        || (val_trimmed.starts_with('\'') && val_trimmed.ends_with('\'') && val_trimmed.len() >= 2)
    {
        val_trimmed[1..val_trimmed.len() - 1].to_string()
    } else {
        val_trimmed
            .split_once(" #")
            .map(|(v, _)| v.trim())
            .unwrap_or(val_trimmed)
            .to_string()
    };
    Some((key.to_string(), value))
}

fn load_dotenv_file(path: &std::path::Path) {
    let Ok(content) = std::fs::read_to_string(path) else {
        return;
    };
    for line in content.lines() {
        if let Some((key, val)) = parse_dotenv_line(line) {
            if env::var_os(&key).is_none() && !val.is_empty() {
                env::set_var(&key, &val);
            }
        }
    }
}

fn load_or_create_auth_secret(data_dir: &std::path::Path) -> String {
    let secret_path = data_dir.join("auth.secret");
    if let Ok(existing) = std::fs::read_to_string(&secret_path) {
        let trimmed = existing.trim();
        if trimmed.len() >= 32 {
            return trimmed.to_string();
        }
    }
    let generated = format!("yori-{}", crate::auth::random_token(32));
    if std::fs::create_dir_all(data_dir).is_ok()
        && std::fs::write(&secret_path, format!("{generated}\n")).is_ok()
    {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&secret_path, std::fs::Permissions::from_mode(0o600));
        }
    }
    generated
}

pub fn discover_kageha_bin() -> Option<PathBuf> {
    if let Some(path_var) = env::var_os("PATH") {
        for dir in env::split_paths(&path_var) {
            let candidate = dir.join("kageha-loop");
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
    }
    let mut candidates = Vec::new();
    if let Ok(home) = env::var("HOME") {
        let h = PathBuf::from(&home);
        candidates.push(h.join(".yori/kageha/bin/kageha-loop"));
        candidates.push(h.join(".yori/bin/kageha-loop"));
        candidates.push(h.join(".local/bin/kageha-loop"));
        candidates.push(h.join(".cargo/bin/kageha-loop"));
        candidates.push(h.join(".kageha/bin/kageha-loop"));
    }
    candidates.push(PathBuf::from("/opt/homebrew/bin/kageha-loop"));
    candidates.push(PathBuf::from("/usr/local/bin/kageha-loop"));
    if let Ok(cwd) = env::current_dir() {
        if let Some(parent) = cwd.parent() {
            candidates.push(parent.join("kageha_rust/target/release/kageha-loop"));
            candidates.push(parent.join("kageha_rust/target/debug/kageha-loop"));
        }
    }
    candidates.into_iter().find(|p| is_executable_file(p))
}

pub fn discover_kageha_resources(bin: &std::path::Path) -> Option<PathBuf> {
    let resolved = std::fs::canonicalize(bin).unwrap_or_else(|_| bin.to_path_buf());
    let mut dir = resolved.parent();
    for _ in 0..4 {
        let Some(d) = dir else { break };
        for rel in ["resources", "share/kageha"] {
            let res = d.join(rel);
            if res.join("skills").is_dir() {
                return Some(res);
            }
        }
        dir = d.parent();
    }
    if let Ok(home) = env::var("HOME") {
        let base = PathBuf::from(home).join(".yori");
        for candidate in [base.join("kageha/share/kageha"), base.join("resources")] {
            if candidate.join("skills").is_dir() {
                return Some(candidate);
            }
        }
    }
    None
}

fn load_oauth_defaults() -> HashMap<String, OAuthAppDefault> {
    let mut map = HashMap::new();
    let shared_google = non_empty_env("YORI_OAUTH_GOOGLE_CLIENT_ID")
        .zip(non_empty_env("YORI_OAUTH_GOOGLE_CLIENT_SECRET"))
        .map(|(client_id, client_secret)| OAuthAppDefault {
            client_id,
            client_secret,
            config_id: None,
            webhook_verify_token: None,
        });
    for (provider, env_prefix) in [
        ("gmail", "YORI_OAUTH_GMAIL"),
        ("google-calendar", "YORI_OAUTH_GOOGLE_CALENDAR"),
        ("google-drive", "YORI_OAUTH_GOOGLE_DRIVE"),
        ("instagram", "YORI_OAUTH_INSTAGRAM"),
        ("meta", "YORI_OAUTH_META"),
        ("shopify", "YORI_OAUTH_SHOPIFY"),
        ("github", "YORI_OAUTH_GITHUB"),
        ("linkedin", "YORI_OAUTH_LINKEDIN"),
        ("twitter", "YORI_OAUTH_TWITTER"),
    ] {
        let cid = non_empty_env(&format!("{env_prefix}_CLIENT_ID"));
        let csec = non_empty_env(&format!("{env_prefix}_CLIENT_SECRET"));
        if let (Some(client_id), Some(client_secret)) = (cid, csec) {
            map.insert(
                provider.to_string(),
                OAuthAppDefault {
                    client_id,
                    client_secret,
                    config_id: non_empty_env(&format!("{env_prefix}_CONFIG_ID")),
                    webhook_verify_token: non_empty_env(&format!("{env_prefix}_VERIFY_TOKEN")),
                },
            );
        } else if matches!(provider, "gmail" | "google-calendar" | "google-drive") {
            if let Some(ref g) = shared_google {
                map.insert(provider.to_string(), g.clone());
            }
        }
    }
    map
}

fn is_executable_file(path: &std::path::Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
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
    fn parses_dotenv_lines_safely() {
        assert_eq!(parse_dotenv_line("# comment"), None);
        assert_eq!(parse_dotenv_line("   "), None);
        assert_eq!(
            parse_dotenv_line("YORI_TIMEZONE=America/Toronto"),
            Some(("YORI_TIMEZONE".into(), "America/Toronto".into()))
        );
        assert_eq!(
            parse_dotenv_line("export YORI_PUBLIC_URL=\"https://yori.example.com\""),
            Some(("YORI_PUBLIC_URL".into(), "https://yori.example.com".into()))
        );
        assert_eq!(
            parse_dotenv_line("YORI_QUIET_START_HOUR=22 # 10pm"),
            Some(("YORI_QUIET_START_HOUR".into(), "22".into()))
        );
    }

    #[test]
    fn persists_local_auth_secret_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let first = load_or_create_auth_secret(dir.path());
        let second = load_or_create_auth_secret(dir.path());
        assert_eq!(first, second);
        assert!(first.starts_with("yori-"));
    }
}
