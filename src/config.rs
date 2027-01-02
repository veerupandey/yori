use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::env;
use std::path::PathBuf;

/// Centralized runtime policy defaults & shared limits (single source of truth; no scattered literals).
pub mod policy {
    pub const MAX_FILE_BYTES: usize = 16 * 1024 * 1024;
    pub const MEDIA_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;
    pub const EPHEMERAL_MEDIA_TTL_MS: i64 = 30 * 60 * 1000;
    pub const SESSION_TTL_MS: i64 = 14 * 24 * 60 * 60 * 1000;
    pub const HANDOFF_TTL_MS: i64 = 15 * 60 * 1000;
    pub const INVITE_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;
    pub const MAX_SEND_ATTEMPTS: i64 = 5;
    pub const COALESCE_WINDOW_MS: i64 = 60_000;
    pub const REQUEUE_DELAY_MS: i64 = 15_000;
    pub const DEFAULT_DESK_PORT: u16 = 4141;
    pub const DEFAULT_WA_SIDECAR_PORT: u16 = 4143;
    pub const DEFAULT_QUIET_START_HOUR: u8 = 22;
    pub const DEFAULT_QUIET_END_HOUR: u8 = 8;
    pub const DEFAULT_PROACTIVE_CAP_PER_HOUR: usize = 3;
    pub const MAX_OWNER_NOTES_CHARS: usize = 1400;
    pub const KAGEHA_REPO_URL: &str = "https://github.com/veerupandey/kageha";
    pub const DEFAULT_TELEGRAM_API_BASE: &str = "https://api.telegram.org";
}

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
    pub hub_provisioner_sock: Option<PathBuf>,
    pub hub_default_invite_quota: u32,
    #[serde(default)]
    pub hub_llm_upstream_url: Option<String>,
    #[serde(default)]
    pub hub_llm_api_key: Option<String>,
    #[serde(default)]
    pub hub_llm_models: Vec<String>,
    #[serde(default = "default_hub_llm_daily_limit")]
    pub hub_llm_daily_limit: u32,
    #[serde(default)]
    pub hub_search_backend: Option<String>,
    #[serde(default)]
    pub hub_search_api_key: Option<String>,
    #[serde(default = "default_hub_search_daily_limit")]
    pub hub_search_daily_limit: u32,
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
    pub api_base: String,
    pub bot_token: Option<String>,
    pub webhook_secret: Option<String>,
    pub allowed_chat_ids: Vec<String>,
    pub poll: bool,
}

impl TelegramConfig {
    pub fn effective_api_base(&self) -> &str {
        let base = self.api_base.trim().trim_end_matches('/');
        if base.is_empty() { policy::DEFAULT_TELEGRAM_API_BASE } else { base }
    }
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

impl WhatsappQrConfig {
    pub fn sidecar_port(&self) -> u16 {
        reqwest::Url::parse(&self.sidecar_url)
            .ok()
            .and_then(|u| u.port())
            .unwrap_or(policy::DEFAULT_WA_SIDECAR_PORT)
    }
}

impl Config {
    pub fn from_env() -> Self {
        load_dotenv_defaults();

        let mode = match env::var("YORI_MODE") {
            Err(env::VarError::NotPresent) => Mode::Local,
            Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
                "hub" => Mode::Hub,
                "local" => Mode::Local,
                other => panic!("Unrecognized YORI_MODE={other:?}; expected 'local' or 'hub'"),
            },
            Err(env::VarError::NotUnicode(_)) => panic!("YORI_MODE must be valid UTF-8 ('local' or 'hub')"),
        };
        let bind = non_empty_env("YORI_BIND").unwrap_or_else(|| format!("127.0.0.1:{}", policy::DEFAULT_DESK_PORT));
        let data_dir = data_dir_from_env();
        let kageha_bin = match non_empty_env("KAGEHA_BIN") {
            Some(raw) => Some(expand_tilde(&raw)).filter(|p| is_executable_file(p)),
            None => discover_kageha_bin_in(&data_dir),
        };
        let kageha_workspace = env_path("KAGEHA_WORKSPACE").unwrap_or_else(|| data_dir.join("workspace"));
        let kageha_resource_dir = env_path("KAGEHA_RESOURCE_DIR")
            .filter(|p| p.is_dir())
            .or_else(|| kageha_bin.as_deref().and_then(|b| discover_kageha_resources_in(b, &data_dir)));
        let raw_autonomy = env::var("YORI_AUTONOMY").unwrap_or_default();
        let norm_autonomy = crate::turn_runner::normalized_autonomy(&raw_autonomy);
        let trimmed_autonomy = raw_autonomy.trim();
        if !trimmed_autonomy.is_empty() && norm_autonomy == "ask" && !trimmed_autonomy.eq_ignore_ascii_case("ask") {
            eprintln!("[yori] YORI_AUTONOMY={trimmed_autonomy:?} unrecognized; failing closed to ask");
        }
        let autonomy = norm_autonomy.into();
        let auth_secret = non_empty_env("YORI_AUTH_SECRET").unwrap_or_else(|| load_or_create_auth_secret(&data_dir));
        let hub_llm_upstream_url = non_empty_env("YORI_HUB_LLM_UPSTREAM_URL").and_then(|raw| {
            match validate_hub_upstream_url(&raw) {
                Ok(valid) => Some(valid),
                Err(reason) => {
                    eprintln!("[yori] YORI_HUB_LLM_UPSTREAM_URL rejected ({reason}); Hub LLM proxy disabled");
                    None
                }
            }
        });
        let hub_llm_models = env::var("YORI_HUB_LLM_MODELS")
            .ok()
            .map(|raw| parse_hub_llm_models(&raw))
            .unwrap_or_default();
        let hub_search_backend = non_empty_env("YORI_HUB_SEARCH_BACKEND").and_then(|raw| {
            let lower = raw.to_ascii_lowercase();
            match lower.as_str() {
                "tavily" | "brave" | "exa" => Some(lower),
                _ => {
                    eprintln!("[yori] YORI_HUB_SEARCH_BACKEND={raw:?} unrecognized (expected tavily|brave|exa); Hub search proxy disabled");
                    None
                }
            }
        });

        Self {
            mode,
            public_url: env_url("YORI_PUBLIC_URL", &format!("http://{}", local_authority(&bind))),
            bind,
            timezone: non_empty_env("YORI_TIMEZONE").unwrap_or_else(detect_system_tz),
            quiet_start_hour: env_u8("YORI_QUIET_START_HOUR", policy::DEFAULT_QUIET_START_HOUR),
            quiet_end_hour: env_u8("YORI_QUIET_END_HOUR", policy::DEFAULT_QUIET_END_HOUR),
            proactive_cap_per_hour: env::var("YORI_PROACTIVE_CAP_PER_HOUR").ok().and_then(|v| v.parse().ok()).unwrap_or(policy::DEFAULT_PROACTIVE_CAP_PER_HOUR),
            kageha_url: non_empty_env("KAGEHA_URL").map(|s| s.trim_end_matches('/').to_string()),
            kageha_token: non_empty_env("KAGEHA_TOKEN"),
            kageha_bin, kageha_workspace, kageha_resource_dir,
            mac_messages_local: env_bool("YORI_MAC_MESSAGES"),
            mac_allowed_handle: non_empty_env("YORI_MAC_ALLOWED_HANDLE"),
            channel_models: env_csv("YORI_CHANNEL_MODELS"),
            media_model: non_empty_env("YORI_MEDIA_MODEL"),
            autonomy, auth_secret,
            admin_token: non_empty_env("YORI_ADMIN_TOKEN"),
            hub_provisioner_sock: env_path("YORI_HUB_PROVISIONER_SOCK"),
            hub_default_invite_quota: env_u32_clamped("YORI_HUB_DEFAULT_INVITE_QUOTA", 0, 1000),
            hub_llm_upstream_url, hub_llm_api_key: non_empty_env("YORI_HUB_LLM_API_KEY"), hub_llm_models,
            hub_llm_daily_limit: env_u32_clamped("YORI_HUB_LLM_DAILY_LIMIT", 200, 50_000),
            hub_search_backend, hub_search_api_key: non_empty_env("YORI_HUB_SEARCH_API_KEY"),
            hub_search_daily_limit: env_u32_clamped("YORI_HUB_SEARCH_DAILY_LIMIT", 100, 10_000),
            linq: LinqConfig {
                api_base: env_url("LINQ_API_BASE", "https://api.linqapp.com/api/partner/v3"),
                api_token: non_empty_env("LINQ_API_TOKEN"), webhook_secret: non_empty_env("LINQ_WEBHOOK_SECRET"),
                from_number: non_empty_env("LINQ_FROM_NUMBER"), allowed_senders: env_csv("LINQ_ALLOWED_SENDERS"),
            },
            telegram: TelegramConfig {
                api_base: env_url("YORI_TELEGRAM_API_BASE", policy::DEFAULT_TELEGRAM_API_BASE),
                bot_token: non_empty_env("TELEGRAM_BOT_TOKEN"), webhook_secret: non_empty_env("TELEGRAM_WEBHOOK_SECRET"),
                allowed_chat_ids: env_csv("TELEGRAM_ALLOWED_CHAT_IDS"), poll: env_bool("TELEGRAM_POLL"),
            },
            twilio: TwilioConfig {
                account_sid: non_empty_env("TWILIO_ACCOUNT_SID"), auth_token: non_empty_env("TWILIO_AUTH_TOKEN"),
                sms_from: non_empty_env("TWILIO_SMS_FROM"), whatsapp_from: non_empty_env("TWILIO_WHATSAPP_FROM"),
                voice_from: non_empty_env("TWILIO_VOICE_FROM"), api_base: env_url("TWILIO_API_BASE", "https://api.twilio.com"),
            },
            whatsapp_qr: WhatsappQrConfig {
                enabled: env_bool("YORI_WHATSAPP_QR_ENABLED"),
                sidecar_url: env_url("YORI_WHATSAPP_QR_URL", &format!("http://127.0.0.1:{}", policy::DEFAULT_WA_SIDECAR_PORT)),
                shared_secret: non_empty_env("YORI_WHATSAPP_QR_SECRET"),
            },
            oauth_defaults: load_oauth_defaults(), data_dir,
        }
    }

    pub fn db_path(&self) -> PathBuf { self.data_dir.join("yori.sqlite") }
    pub fn media_dir(&self) -> PathBuf { self.data_dir.join("media") }
}

pub(crate) fn local_authority(bind: &str) -> String {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    match bind.parse::<SocketAddr>() {
        Ok(mut addr) if addr.ip().is_unspecified() => {
            addr.set_ip(match addr.ip() { IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST) });
            addr.to_string()
        }
        _ => bind.to_owned(),
    }
}
pub(crate) fn non_empty_env(name: &str) -> Option<String> { env::var(name).ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) }
pub(crate) fn expand_tilde(raw: &str) -> PathBuf {
    if raw == "~" || raw.starts_with("~/") {
        if let Some(home) = non_empty_env("HOME") {
            return if raw == "~" { PathBuf::from(home) } else { PathBuf::from(home).join(&raw[2..]) };
        }
    }
    PathBuf::from(raw)
}
pub(crate) fn env_path(name: &str) -> Option<PathBuf> { non_empty_env(name).map(|s| expand_tilde(&s)) }

pub(crate) fn is_valid_http_url(raw: &str) -> bool {
    let has_authority = raw
        .strip_prefix("http://")
        .or_else(|| raw.strip_prefix("https://"))
        .is_some_and(|rest| !rest.is_empty() && !rest.starts_with('/'));
    has_authority
        && reqwest::Url::parse(raw).ok().is_some_and(|u| {
            matches!(u.scheme(), "http" | "https") && u.host_str().is_some_and(|h| !h.is_empty())
        })
}

pub(crate) fn url_has_credentials(raw: &str) -> bool {
    reqwest::Url::parse(raw)
        .ok()
        .is_some_and(|u| !u.username().is_empty() || u.password().is_some())
}

fn default_hub_llm_daily_limit() -> u32 {
    200
}

fn default_hub_search_daily_limit() -> u32 {
    100
}

fn env_u32_clamped(name: &str, default: u32, max: u32) -> u32 {
    env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .map_or(default, |v| v.min(max))
}

fn parse_hub_llm_models(raw: &str) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for part in raw.split(',') {
        let model = part.trim();
        if model.is_empty() || model.chars().count() > 64 || model.chars().any(char::is_control) {
            continue;
        }
        if seen.insert(model.to_string()) {
            out.push(model.to_string());
        }
    }
    out
}

pub fn validate_hub_upstream_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 2048 || trimmed.chars().any(char::is_control) {
        return Err("Hub LLM upstream URL is invalid".into());
    }
    let url = reqwest::Url::parse(trimmed)
        .map_err(|_| "Hub LLM upstream URL must be a valid URL".to_string())?;
    if url_has_credentials(trimmed) || !url.username().is_empty() || url.password().is_some() {
        return Err("Hub LLM upstream URL must not include embedded credentials".into());
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err("Hub LLM upstream URL must not include a query string or fragment".into());
    }
    let host_raw = url
        .host_str()
        .ok_or_else(|| "Hub LLM upstream URL must include a host".to_string())?;
    let host = host_raw.trim_start_matches('[').trim_end_matches(']');
    if host.is_empty() {
        return Err("Hub LLM upstream URL must include a host".into());
    }
    #[cfg(test)]
    let test_loopback = url.scheme() == "http" && matches!(host, "127.0.0.1" | "::1");
    #[cfg(not(test))]
    let test_loopback = false;

    if url.scheme() != "https" && !test_loopback {
        return Err("Hub LLM upstream URL must use https://".into());
    }
    if !test_loopback {
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            if crate::channels::web_push::is_disallowed_ip(ip) {
                return Err(
                    "Hub LLM upstream URL cannot target private, loopback, or metadata IP addresses"
                        .into(),
                );
            }
        }
        let lo = host.trim_end_matches('.').to_ascii_lowercase();
        if matches!(lo.as_str(), "localhost" | "metadata" | "metadata.google.internal")
            || lo.ends_with(".localhost")
        {
            return Err("Hub LLM upstream URL cannot target localhost or metadata hostnames".into());
        }
    }
    Ok(trimmed.trim_end_matches('/').to_string())
}

pub(crate) fn redact_url_credentials(raw: &str) -> String {
    if let Ok(mut u) = reqwest::Url::parse(raw) {
        if !u.username().is_empty() || u.password().is_some() {
            let _ = u.set_username("");
            let _ = u.set_password(None);
            return u.to_string().trim_end_matches('/').to_string();
        }
        return raw.to_string();
    }
    if let Some((scheme, rest)) = raw.split_once("://") {
        let auth_end = rest.find('/').unwrap_or(rest.len());
        if let Some(at) = rest[..auth_end].rfind('@') {
            return format!("{scheme}://{}", &rest[at + 1..]);
        }
    }
    raw.to_string()
}

fn env_u8(name: &str, default: u8) -> u8 {
    env::var(name).ok().and_then(|v| v.trim().parse::<u8>().ok()).filter(|&h| h < 24).unwrap_or(default)
}

pub(crate) fn detect_system_tz() -> String {
    jiff::tz::TimeZone::try_system()
        .ok()
        .and_then(|tz| tz.iana_name().map(str::to_string))
        .filter(|name| name.contains('/') && !name.starts_with("Etc/"))
        .unwrap_or_else(|| "UTC".to_string())
}

pub(crate) fn data_dir_from_env() -> PathBuf {
    env_path("YORI_DATA_DIR").unwrap_or_else(default_data_dir)
}

pub fn default_data_dir() -> PathBuf {
    env::var("HOME").map(|h| PathBuf::from(h).join(".yori")).unwrap_or_else(|_| PathBuf::from("./data"))
}

pub fn load_dotenv_defaults() {
    // Precedence: explicit shell env > ./.env > $YORI_DATA_DIR/.env (or ~/.yori/.env)
    let cwd_env = PathBuf::from(".env");
    if cwd_env.is_file() {
        load_dotenv_file(&cwd_env);
    }
    let home_env = data_dir_from_env().join(".env");
    let same = std::fs::canonicalize(&cwd_env).ok().zip(std::fs::canonicalize(&home_env).ok()).is_some_and(|(a, b)| a == b);
    if !same && home_env.is_file() {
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
    let val = raw_val.trim();
    let value = match val.chars().next() {
        Some('"') => {
            let mut out = String::new();
            let mut chars = val[1..].chars().peekable();
            let mut closed = false;
            while let Some(c) = chars.next() {
                if c == '\\' {
                    match chars.next() {
                        Some(esc @ ('"' | '\\')) => out.push(esc),
                        Some('n') => out.push('\n'),
                        Some(other) => { out.push('\\'); out.push(other); }
                        None => out.push('\\'),
                    }
                } else if c == '"' {
                    let rest: String = chars.collect();
                    let after = rest.trim();
                    if after.is_empty() || after.starts_with('#') { closed = true; }
                    break;
                } else {
                    out.push(c);
                }
            }
            if closed { out } else { val.to_string() }
        }
        Some('\'') => val[1..]
            .find('\'')
            .filter(|&end| {
                let after = val[1 + end + 1..].trim();
                after.is_empty() || after.starts_with('#')
            })
            .map_or(val, |end| &val[1..1 + end])
            .to_string(),
        _ => val.split_once(" #").map_or(val, |(v, _)| v.trim()).to_string(),
    };
    Some((key.to_string(), value))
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
    if std::fs::create_dir_all(data_dir).is_ok() && write_private_file(&path, format!("{gen}\n").as_bytes()).is_ok() {
        return (gen, Some(path));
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
    if std::fs::create_dir_all(data_dir).is_ok() {
        let _ = write_private_file(&secret_path, format!("{generated}\n").as_bytes());
    }
    generated
}

pub(crate) fn private_file_open_options() -> std::fs::OpenOptions {
    let mut opts = std::fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts
}

pub(crate) fn write_private_file(path: &std::path::Path, content: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension(format!("tmp.{}.{}", std::process::id(), crate::auth::random_token(8)));
    let opts = private_file_open_options();
    use std::io::Write;
    let res = (|| -> std::io::Result<()> {
        let mut f = opts.open(&tmp)?;
        f.write_all(content)?;
        f.sync_all()?;
        drop(f);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
        }
        std::fs::rename(&tmp, path)?;
        #[cfg(unix)]
        if let Some(parent) = path.parent() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
        Ok(())
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

pub fn discover_kageha_bin() -> Option<PathBuf> {
    discover_kageha_bin_in(&data_dir_from_env())
}

pub fn discover_kageha_bin_in(data_dir: &std::path::Path) -> Option<PathBuf> {
    let mut dirs: Vec<PathBuf> = env::var_os("PATH").map(|v| env::split_paths(&v).collect()).unwrap_or_default();
    dirs.push(data_dir.join("kageha/bin"));
    dirs.push(data_dir.join("bin"));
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

pub fn discover_kageha_resources_in(bin: &std::path::Path, data_dir: &std::path::Path) -> Option<PathBuf> {
    let resolved = std::fs::canonicalize(bin).unwrap_or_else(|_| bin.to_path_buf());
    let mut dir = resolved.parent();
    for _ in 0..4 {
        let Some(d) = dir else { break };
        if let Some(res) = ["resources", "share/kageha"].into_iter().map(|r| d.join(r)).find(|r| r.join("skills").is_dir()) {
            return Some(res);
        }
        dir = d.parent();
    }
    if let Some(found) = [data_dir.join("kageha/share/kageha"), data_dir.join("resources")].into_iter().find(|c| c.join("skills").is_dir()) {
        return Some(found);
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
        .map(|(client_id, client_secret)| OAuthAppDefault { client_id, client_secret });
    for (provider, prefix, is_google) in [
        ("gmail", "YORI_OAUTH_GMAIL", true),
        ("google-calendar", "YORI_OAUTH_GOOGLE_CALENDAR", true),
        ("google-drive", "YORI_OAUTH_GOOGLE_DRIVE", true),
        ("github", "YORI_OAUTH_GITHUB", false),
    ] {
        if let Some((client_id, client_secret)) = non_empty_env(&format!("{prefix}_CLIENT_ID")).zip(non_empty_env(&format!("{prefix}_CLIENT_SECRET"))) {
            map.insert(provider.into(), OAuthAppDefault { client_id, client_secret });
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
    non_empty_env(key).unwrap_or_else(|| default.into()).trim_end_matches('/').to_string()
}

pub(crate) fn is_executable_file(path: &std::path::Path) -> bool {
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

    #[test]
    fn tilde_expansion_url_validation_and_redaction() {
        let home = env::var("HOME").unwrap_or_default();
        if !home.is_empty() {
            assert_eq!(expand_tilde("~"), PathBuf::from(&home));
            assert_eq!(expand_tilde("~/.yori/data"), PathBuf::from(&home).join(".yori/data"));
        }
        assert_eq!(expand_tilde("~other/data"), PathBuf::from("~other/data"));
        assert_eq!(expand_tilde("/tmp/a~b"), PathBuf::from("/tmp/a~b"));

        assert!(is_valid_http_url("http://127.0.0.1:8787"));
        assert!(is_valid_http_url("https://kageha.example.com/api"));
        assert!(!is_valid_http_url("http://foo bar"));
        assert!(!is_valid_http_url("http:///nohost"));
        assert!(!is_valid_http_url("http://127.0.0.1:99999"));
        assert!(!is_valid_http_url("ftp://example.com"));

        assert!(url_has_credentials("http://u:p@127.0.0.1:8787"));
        assert!(!url_has_credentials("http://127.0.0.1:8787"));
        assert_eq!(redact_url_credentials("http://u:secret@127.0.0.1:8787"), "http://127.0.0.1:8787");
        assert_eq!(redact_url_credentials("http://u:secret@bad host:99999/x"), "http://bad host:99999/x");

        assert_eq!(local_authority("0.0.0.0:4141"), "127.0.0.1:4141");
        assert_eq!(local_authority("[::]:4141"), "[::1]:4141");
        assert_eq!(local_authority("192.168.1.10:4141"), "192.168.1.10:4141");
        assert_eq!(local_authority("localhost:4141"), "localhost:4141");
    }

    #[test]
    fn validates_hub_upstream_url_and_models() {
        assert_eq!(
            validate_hub_upstream_url("  https://api.openai.com/v1/  ").unwrap(),
            "https://api.openai.com/v1"
        );
        assert_eq!(
            validate_hub_upstream_url("https://openrouter.ai/api/v1///").unwrap(),
            "https://openrouter.ai/api/v1"
        );
        // Test-only loopback HTTP is allowed for local mock servers.
        assert_eq!(
            validate_hub_upstream_url("http://127.0.0.1:18080/v1/").unwrap(),
            "http://127.0.0.1:18080/v1"
        );
        assert_eq!(
            validate_hub_upstream_url("http://[::1]:18080/v1/").unwrap(),
            "http://[::1]:18080/v1"
        );

        for bad in [
            "",
            "http://api.openai.com/v1",
            "ftp://api.openai.com/v1",
            "https://user:pass@api.openai.com/v1",
            "https://api.openai.com/v1?key=123",
            "https://api.openai.com/v1#frag",
            "https://api.openai.com/v1\x07",
            "https://169.254.169.254/v1",
            "https://10.0.0.5/v1",
            "https://192.168.1.2/v1",
            "https://127.0.0.1/v1",
            "https://[::1]/v1",
            "https://localhost/v1",
            "https://metadata.google.internal/v1",
        ] {
            assert!(
                validate_hub_upstream_url(bad).is_err(),
                "expected invalid hub upstream URL to be rejected: {bad:?}"
            );
        }

        let long_model = "a".repeat(65);
        let max_model = "b".repeat(64);
        let raw = format!(" gpt-4o-mini , claude-3-5-sonnet, gpt-4o-mini , , {long_model}, {max_model}, bad\x01model ");
        assert_eq!(
            parse_hub_llm_models(&raw),
            vec!["gpt-4o-mini".to_string(), "claude-3-5-sonnet".to_string(), max_model]
        );
    }
}
