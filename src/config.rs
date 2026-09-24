use serde::{Deserialize, Serialize};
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
    pub channel_models: Vec<String>,
    pub media_model: Option<String>,
    pub auth_secret: String,
    pub admin_token: Option<String>,
    pub linq: LinqConfig,
    pub telegram: TelegramConfig,
    pub twilio: TwilioConfig,
    pub whatsapp_qr: WhatsappQrConfig,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LinqConfig {
    pub api_base: String,
    pub api_token: Option<String>,
    pub webhook_secret: Option<String>,
    pub from_number: Option<String>,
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
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WhatsappQrConfig {
    pub enabled: bool,
    pub sidecar_url: String,
    pub shared_secret: Option<String>,
}

impl Config {
    pub fn from_env() -> Self {
        let mode = match env::var("YORI_MODE").as_deref() {
            Ok("hub") | Ok("HUB") => Mode::Hub,
            _ => Mode::Local,
        };
        let bind = env::var("YORI_BIND").unwrap_or_else(|_| "127.0.0.1:4141".into());
        let data_dir = env::var("YORI_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                env::var("HOME")
                    .map(|h| PathBuf::from(h).join(".yori"))
                    .unwrap_or_else(|_| PathBuf::from("./data"))
            });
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
        let kageha_bin = non_empty_env("KAGEHA_BIN").map(PathBuf::from);
        let kageha_workspace = non_empty_env("KAGEHA_WORKSPACE")
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("workspace"));
        let kageha_resource_dir = non_empty_env("KAGEHA_RESOURCE_DIR").map(PathBuf::from);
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
        let auth_secret = non_empty_env("YORI_AUTH_SECRET")
            .unwrap_or_else(|| format!("yori-local-{}", uuid::Uuid::new_v4()));
        let admin_token = non_empty_env("YORI_ADMIN_TOKEN");

        let linq = LinqConfig {
            api_base: env::var("LINQ_API_BASE")
                .unwrap_or_else(|_| "https://api.linqapp.com/api/partner/v3".into())
                .trim_end_matches('/')
                .to_string(),
            api_token: non_empty_env("LINQ_API_TOKEN"),
            webhook_secret: non_empty_env("LINQ_WEBHOOK_SECRET"),
            from_number: non_empty_env("LINQ_FROM_NUMBER"),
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
            channel_models,
            media_model,
            auth_secret,
            admin_token,
            linq,
            telegram,
            twilio,
            whatsapp_qr,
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
