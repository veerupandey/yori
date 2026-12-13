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
        if base.is_empty() { "https://api.twilio.com" } else { base }
    }

    pub fn effective_voice_from(&self) -> Option<&str> {
        self.voice_from.as_deref().or(self.sms_from.as_deref())
    }

    pub fn voice_configured(&self) -> bool {
        self.account_sid.is_some() && self.auth_token.is_some() && self.effective_voice_from().is_some()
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
            Ok("hub" | "HUB") => Mode::Hub,
            _ => Mode::Local,
        };
        let bind = env::var("YORI_BIND").unwrap_or_else(|_| "127.0.0.1:4141".into());
        let data_dir = env::var("YORI_DATA_DIR").map(PathBuf::from).unwrap_or_else(|_| default_data_dir());
        let kageha_bin = non_empty_env("KAGEHA_BIN").map(PathBuf::from).or_else(discover_kageha_bin);
        let kageha_workspace = non_empty_env("KAGEHA_WORKSPACE").map(PathBuf::from).unwrap_or_else(|| data_dir.join("workspace"));
        let kageha_resource_dir = non_empty_env("KAGEHA_RESOURCE_DIR")
            .map(PathBuf::from)
            .or_else(|| kageha_bin.as_deref().and_then(discover_kageha_resources));
        let autonomy = match env::var("YORI_AUTONOMY").unwrap_or_else(|_| "full".into()).trim().to_ascii_lowercase().as_str() {
            "ask" => "ask",
            "auto_review" | "auto" => "auto_review",
            _ => "full",
        }
        .to_string();
        let auth_secret = non_empty_env("YORI_AUTH_SECRET").unwrap_or_else(|| load_or_create_auth_secret(&data_dir));

        Self {
            mode,
            public_url: env_url("YORI_PUBLIC_URL", &format!("http://{bind}")),
            bind,
            timezone: env::var("YORI_TIMEZONE").unwrap_or_else(|_| detect_system_tz()),
            quiet_start_hour: env_u8("YORI_QUIET_START_HOUR", 22),
            quiet_end_hour: env_u8("YORI_QUIET_END_HOUR", 8),
            proactive_cap_per_hour: env::var("YORI_PROACTIVE_CAP_PER_HOUR").ok().and_then(|v| v.parse().ok()).unwrap_or(3),
            kageha_url: non_empty_env("KAGEHA_URL").map(|s| s.trim_end_matches('/').to_string()),
            kageha_token: non_empty_env("KAGEHA_TOKEN"),
            kageha_bin,
            kageha_workspace,
            kageha_resource_dir,
            mac_messages_local: env_bool("YORI_MAC_MESSAGES"),
            mac_allowed_handle: non_empty_env("YORI_MAC_ALLOWED_HANDLE"),
            channel_models: env_csv("YORI_CHANNEL_MODELS"),
            media_model: non_empty_env("YORI_MEDIA_MODEL"),
            autonomy,
            auth_secret,
            admin_token: non_empty_env("YORI_ADMIN_TOKEN"),
            linq: LinqConfig {
                api_base: env_url("LINQ_API_BASE", "https://api.linqapp.com/api/partner/v3"),
                api_token: non_empty_env("LINQ_API_TOKEN"),
                webhook_secret: non_empty_env("LINQ_WEBHOOK_SECRET"),
                from_number: non_empty_env("LINQ_FROM_NUMBER"),
                allowed_senders: env_csv("LINQ_ALLOWED_SENDERS"),
            },
            telegram: TelegramConfig {
                bot_token: non_empty_env("TELEGRAM_BOT_TOKEN"),
                webhook_secret: non_empty_env("TELEGRAM_WEBHOOK_SECRET"),
                allowed_chat_ids: env_csv("TELEGRAM_ALLOWED_CHAT_IDS"),
                poll: env_bool("TELEGRAM_POLL"),
            },
            twilio: TwilioConfig {
                account_sid: non_empty_env("TWILIO_ACCOUNT_SID"),
                auth_token: non_empty_env("TWILIO_AUTH_TOKEN"),
                sms_from: non_empty_env("TWILIO_SMS_FROM"),
                whatsapp_from: non_empty_env("TWILIO_WHATSAPP_FROM"),
                voice_from: non_empty_env("TWILIO_VOICE_FROM"),
                api_base: env_url("TWILIO_API_BASE", "https://api.twilio.com"),
            },
            whatsapp_qr: WhatsappQrConfig {
                enabled: env_bool("YORI_WHATSAPP_QR_ENABLED"),
                sidecar_url: env_url("YORI_WHATSAPP_QR_URL", "http://127.0.0.1:4143"),
                shared_secret: non_empty_env("YORI_WHATSAPP_QR_SECRET"),
            },
            oauth_defaults: load_oauth_defaults(),
            data_dir,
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
    env::var(name).ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn env_u8(name: &str, default: u8) -> u8 {
    env::var(name).ok().and_then(|v| v.trim().parse::<u8>().ok()).filter(|&h| h < 24).unwrap_or(default)
}

fn detect_system_tz() -> String {
    jiff::tz::TimeZone::try_system()
        .ok()
        .and_then(|tz| tz.iana_name().map(str::to_string))
        .filter(|name| name.contains('/') && !name.starts_with("Etc/"))
        .unwrap_or_else(|| "UTC".to_string())
}

pub fn default_data_dir() -> PathBuf {
    env::var("HOME").map(|h| PathBuf::from(h).join(".yori")).unwrap_or_else(|_| PathBuf::from("./data"))
}

pub fn load_dotenv_defaults() {
    // Precedence: explicit shell env > ./.env > $YORI_DATA_DIR/.env (or ~/.yori/.env)
    let home_env = env::var("YORI_DATA_DIR").map(PathBuf::from).unwrap_or_else(|_| default_data_dir()).join(".env");
    for path in [PathBuf::from(".env"), home_env] {
        if path.is_file() {
            load_dotenv_file(&path);
        }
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
    let val = raw_val.trim();
    let value = match val.chars().next() {
        Some(q @ ('"' | '\'')) => val[1..]
            .find(q)
            .filter(|&end| {
                let after = val[1 + end + 1..].trim();
                after.is_empty() || after.starts_with('#')
            })
            .map_or(val, |end| &val[1..1 + end]),
        _ => val.split_once(" #").map_or(val, |(v, _)| v.trim()),
    };
    Some((key.to_string(), value.to_string()))
}

fn load_dotenv_file(path: &std::path::Path) {
    let Ok(content) = std::fs::read_to_string(path) else { return };
    for (key, val) in content.lines().filter_map(parse_dotenv_line) {
        if env::var_os(&key).is_none() && !val.is_empty() {
            env::set_var(&key, &val);
        }
    }
}

pub fn load_or_create_bootstrap_token(data_dir: &std::path::Path) -> (String, Option<PathBuf>) {
    if let Some(env_tok) = non_empty_env("YORI_BOOTSTRAP_TOKEN") { return (env_tok, None); }
    let path = data_dir.join("bootstrap.token");
    if let Ok(m) = std::fs::symlink_metadata(&path) {
        if !m.file_type().is_symlink() && m.is_file() {
            if let Ok(s) = std::fs::read_to_string(&path) {
                let t = s.trim();
                if t.len() >= 20 {
                    #[cfg(unix)] { use std::os::unix::fs::PermissionsExt; let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)); }
                    return (t.to_string(), Some(path));
                }
            }
        }
    }
    let gen = format!("yori-boot-{}", crate::auth::random_token(20));
    if std::fs::create_dir_all(data_dir).is_ok() {
        let mut opts = std::fs::OpenOptions::new();
        opts.create(true).write(true).truncate(true);
        #[cfg(unix)] { use std::os::unix::fs::OpenOptionsExt; opts.mode(0o600); }
        if let Ok(mut f) = opts.open(&path) {
            use std::io::Write;
            let _ = f.write_all(format!("{gen}\n").as_bytes());
            #[cfg(unix)] { use std::os::unix::fs::PermissionsExt; let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)); }
            return (gen, Some(path));
        }
    }
    (gen, None)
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
    if std::fs::create_dir_all(data_dir).is_ok() && std::fs::write(&secret_path, format!("{generated}\n")).is_ok() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&secret_path, std::fs::Permissions::from_mode(0o600));
        }
    }
    generated
}

pub fn discover_kageha_bin() -> Option<PathBuf> {
    let mut dirs: Vec<PathBuf> = env::var_os("PATH").map(|v| env::split_paths(&v).collect()).unwrap_or_default();
    if let Ok(home) = env::var("HOME") {
        let h = PathBuf::from(home);
        dirs.extend([".yori/kageha/bin", ".yori/bin", ".local/bin", ".cargo/bin", ".kageha/bin"].map(|r| h.join(r)));
    }
    dirs.extend(["/opt/homebrew/bin", "/usr/local/bin"].map(PathBuf::from));
    if let Some(parent) = env::current_dir().ok().and_then(|c| c.parent().map(PathBuf::from)) {
        dirs.extend(["kageha_rust/target/release", "kageha_rust/target/debug"].map(|r| parent.join(r)));
    }
    dirs.into_iter().map(|d| d.join("kageha-loop")).find(|p| is_executable_file(p))
}

pub fn discover_kageha_resources(bin: &std::path::Path) -> Option<PathBuf> {
    let resolved = std::fs::canonicalize(bin).unwrap_or_else(|_| bin.to_path_buf());
    let mut dir = resolved.parent();
    for _ in 0..4 {
        let Some(d) = dir else { break };
        if let Some(res) = ["resources", "share/kageha"].into_iter().map(|r| d.join(r)).find(|r| r.join("skills").is_dir()) {
            return Some(res);
        }
        dir = d.parent();
    }
    env::var("HOME").ok().and_then(|h| {
        let base = PathBuf::from(h).join(".yori");
        [base.join("kageha/share/kageha"), base.join("resources")].into_iter().find(|c| c.join("skills").is_dir())
    })
}

fn load_oauth_defaults() -> HashMap<String, OAuthAppDefault> {
    let mut map = HashMap::new();
    let shared_google = non_empty_env("YORI_OAUTH_GOOGLE_CLIENT_ID")
        .zip(non_empty_env("YORI_OAUTH_GOOGLE_CLIENT_SECRET"))
        .map(|(client_id, client_secret)| OAuthAppDefault { client_id, client_secret, ..Default::default() });
    for (provider, prefix, is_google) in [
        ("gmail", "YORI_OAUTH_GMAIL", true),
        ("google-calendar", "YORI_OAUTH_GOOGLE_CALENDAR", true),
        ("google-drive", "YORI_OAUTH_GOOGLE_DRIVE", true),
        ("instagram", "YORI_OAUTH_INSTAGRAM", false),
        ("meta", "YORI_OAUTH_META", false),
        ("shopify", "YORI_OAUTH_SHOPIFY", false),
        ("github", "YORI_OAUTH_GITHUB", false),
        ("linkedin", "YORI_OAUTH_LINKEDIN", false),
        ("twitter", "YORI_OAUTH_TWITTER", false),
    ] {
        if let Some((client_id, client_secret)) = non_empty_env(&format!("{prefix}_CLIENT_ID")).zip(non_empty_env(&format!("{prefix}_CLIENT_SECRET"))) {
            map.insert(provider.into(), OAuthAppDefault {
                client_id,
                client_secret,
                config_id: non_empty_env(&format!("{prefix}_CONFIG_ID")),
                webhook_verify_token: non_empty_env(&format!("{prefix}_VERIFY_TOKEN")),
            });
        } else if is_google {
            if let Some(ref g) = shared_google {
                map.insert(provider.into(), g.clone());
            }
        }
    }
    map
}

fn env_bool(key: &str) -> bool {
    env::var(key).is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

fn env_csv(key: &str) -> Vec<String> {
    env::var(key)
        .ok()
        .map(|s| s.split(',').map(str::trim).filter(|v| !v.is_empty()).map(str::to_string).collect())
        .unwrap_or_default()
}

fn env_url(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.into()).trim_end_matches('/').to_string()
}

fn is_executable_file(path: &std::path::Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else { return false };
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
        assert_eq!(
            parse_dotenv_line("KEY=\"val\" # comment"),
            Some(("KEY".into(), "val".into()))
        );
        assert_eq!(
            parse_dotenv_line("KEY='val' # comment"),
            Some(("KEY".into(), "val".into()))
        );
        assert_eq!(
            parse_dotenv_line("KEY=\"val # inner\" # outer comment"),
            Some(("KEY".into(), "val # inner".into()))
        );
    }

    #[test]
    fn env_bool_and_quiet_hour_validation() {
        env::set_var("YORI_TEST_BOOL_UPPER", "TRUE");
        env::set_var("YORI_TEST_BOOL_YES", " Yes ");
        env::set_var("YORI_TEST_BOOL_ONE", " 1 ");
        env::set_var("YORI_TEST_BOOL_ZERO", "0");
        env::set_var("YORI_TEST_BOOL_FALSE", "false");
        assert!(env_bool("YORI_TEST_BOOL_UPPER"));
        assert!(env_bool("YORI_TEST_BOOL_YES"));
        assert!(env_bool("YORI_TEST_BOOL_ONE"));
        assert!(!env_bool("YORI_TEST_BOOL_ZERO"));
        assert!(!env_bool("YORI_TEST_BOOL_FALSE"));

        env::set_var("YORI_TEST_HOUR_24", "24");
        env::set_var("YORI_TEST_HOUR_99", "99");
        env::set_var("YORI_TEST_HOUR_23", " 23 ");
        env::set_var("YORI_TEST_HOUR_0", "0");
        assert_eq!(env_u8("YORI_TEST_HOUR_24", 22), 22);
        assert_eq!(env_u8("YORI_TEST_HOUR_99", 8), 8);
        assert_eq!(env_u8("YORI_TEST_HOUR_23", 22), 23);
        assert_eq!(env_u8("YORI_TEST_HOUR_0", 8), 0);
    }

    #[test]
    fn persists_local_auth_secret_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let first = load_or_create_auth_secret(dir.path());
        let second = load_or_create_auth_secret(dir.path());
        assert_eq!(first, second);
        assert!(first.starts_with("yori-"));
    }

    #[test]
    fn persists_local_bootstrap_token_across_restarts_with_0600() {
        let dir = tempfile::tempdir().unwrap();
        let (first, p1) = load_or_create_bootstrap_token(dir.path());
        let (second, p2) = load_or_create_bootstrap_token(dir.path());
        assert_eq!(first, second);
        assert!(first.starts_with("yori-boot-"));
        let path = p1.expect("bootstrap.token path");
        assert_eq!(Some(path.clone()), p2);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o077, 0);
        }
    }
}
