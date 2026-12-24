use reqwest::{header, Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

#[derive(Clone, Copy)]
pub(crate) enum NotificationDisposition {
    Valid,
    Superseded,
    Expired,
    Unknown,
}

#[derive(Debug, Clone)]
pub struct KagehaClient {
    base_url: String,
    token: String,
    http: reqwest::Client,
    no_redirect_http: reqwest::Client,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct KagehaCapabilities {
    pub request_lookup: bool,
    pub replay_protection: bool,
    pub saved_turns: bool,
    pub chat_resume: bool,
    pub structured_conflicts: bool,
    pub approval_cas: bool,
    pub responsibilities: bool,
    pub monitoring: bool,
    pub standing_grants: bool,
    pub disclosure_scoping: bool,
    pub skill_learning: bool,
    pub managed_allowance: bool,
    pub provider_boundary_allowance: bool,
    pub allowance_resume: bool,
    pub voice_delegation: bool,
    pub voice_media_streams: bool,
    pub carrier_verified_takeover: bool,
    pub task_plan_live: bool,
    pub continuity_etag: bool,
    pub monitoring_honest_status: bool,
    pub schedule_run_existing: bool,
    pub web_diff_monitoring: bool,
    pub scoped_approvals: bool,
    pub reasoning_effort: bool,
    pub mcp_oauth_paste_back: bool,
    pub calendar_write_opt_in: bool,
    pub activity_ledger: bool,
    pub schedule_time_unit: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct BrowserSessionState {
    pub connected: bool,
    pub tabs: Vec<String>,
    pub has_manual_handoff: bool,
    pub handoff_reason: Option<String>,
}

impl BrowserSessionState {
    pub fn is_viewable(&self) -> bool {
        self.connected || !self.tabs.is_empty() || self.has_manual_handoff
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompatibilityReport {
    pub recovery_compatible: bool,
    pub missing_required: Vec<String>,
    pub upgrade_guidance: Vec<String>,
}

impl KagehaCapabilities {
    #[cfg(test)]
    pub const REQUIRED_CAPABILITIES: &'static [&'static str] = &[
        "request_lookup",
        "replay_protection",
        "saved_turns",
        "structured_conflicts",
        "approval_cas",
    ];
    #[cfg(test)]
    pub const OPTIONAL_CAPABILITIES: &'static [&'static str] = &[
        "responsibilities",
        "monitoring",
        "standing_grants",
        "disclosure_scoping",
        "skill_learning",
        "managed_allowance",
        "provider_boundary_allowance",
        "allowance_resume",
        "voice_delegation",
        "voice_media_streams",
        "carrier_verified_takeover",
        "task_plan_live",
        "continuity_etag",
        "monitoring_honest_status",
        "schedule_run_existing",
        "web_diff_monitoring",
        "scoped_approvals",
        "reasoning_effort",
        "mcp_oauth_paste_back",
        "calendar_write_opt_in",
        "activity_ledger",
    ];

    pub fn evaluate_compatibility(&self) -> CompatibilityReport {
        let mut missing_required = Vec::new();
        let mut upgrade_guidance = Vec::new();
        for (required, ok, name, hint) in [
            (true, self.request_lookup, "request_lookup", "Upgrade Kageha for crash-safe request lookup before replay."),
            (true, self.replay_protection, "replay_protection", "Upgrade Kageha for salted idempotent chat replay protection."),
            (true, self.saved_turns, "saved_turns", "Upgrade Kageha for saved-turn recovery after disconnects."),
            (true, self.structured_conflicts, "structured_conflicts", "Upgrade Kageha for structured conflict codes on concurrent turns."),
            (true, self.approval_cas, "approval_cas", "Upgrade Kageha for revision-safe approval compare-and-swap (expected_revision)."),
            (false, self.responsibilities, "responsibilities", "Upgrade Kageha to enable event-driven follow-up wakeups and silent checks."),
            (false, self.monitoring, "monitoring", "Upgrade Kageha to enable separate email and calendar monitoring opt-in."),
            (false, self.standing_grants, "standing_grants", "Upgrade Kageha to enable scoped standing permissions and spending limits."),
            (false, self.disclosure_scoping, "disclosure_scoping", "Upgrade Kageha to enable private-fact disclosure scoping on external sends."),
            (false, self.skill_learning, "skill_learning", "Upgrade Kageha to enable private versioned learned skills with fixtures."),
            (false, self.managed_allowance, "managed_allowance", "Upgrade Kageha to enable managed allowance reserve/settle metering."),
            (false, self.provider_boundary_allowance, "provider_boundary_allowance", "Upgrade Kageha to enable per-attempt provider-boundary metering and observed-cost settlement."),
            (false, self.allowance_resume, "allowance_resume", "Upgrade Kageha to enable durable auto-resume after allowance top-up or fallback consent."),
            (false, self.voice_delegation, "voice_delegation", "Upgrade Kageha to enable delegated voice calls and verified owner takeover."),
            (false, self.voice_media_streams, "voice_media_streams", "Upgrade Kageha to enable live bidirectional Twilio Media Streams and barge-in."),
            (false, self.carrier_verified_takeover, "carrier_verified_takeover", "Upgrade Kageha to enable transfer-pending silencing and carrier-verified owner leg takeover."),
            (false, self.task_plan_live, "task_plan_live", "Upgrade Kageha to stream live task plan progress snapshots in Owner Desk."),
            (false, self.continuity_etag, "continuity_etag", "Upgrade Kageha to enable revision-safe memory.md editing with conflict detection."),
            (false, self.monitoring_honest_status, "monitoring_honest_status", "Upgrade Kageha to surface honest monitor support status instead of silent empty lists."),
            (false, self.schedule_run_existing, "schedule_run_existing", "Upgrade Kageha to support revision-safe, idempotent run_existing on existing schedules."),
            (false, self.web_diff_monitoring, "web_diff_monitoring", "Upgrade Kageha to enable zero-token conditional HTTP web_diff watchers."),
            (false, self.scoped_approvals, "scoped_approvals", "Upgrade Kageha to enforce engine-declared eligible_scopes on approval decisions."),
            (false, self.reasoning_effort, "reasoning_effort", "Upgrade Kageha to support per-turn reasoning_effort overrides on capable models."),
            (false, self.mcp_oauth_paste_back, "mcp_oauth_paste_back", "Upgrade Kageha to enable remote-safe MCP OAuth redirect relay and paste-back completion."),
            (false, self.calendar_write_opt_in, "calendar_write_opt_in", "Upgrade Kageha to enable opt-in gated Google Calendar event writes with external-attendee approval protection."),
            (false, self.activity_ledger, "activity_ledger", "Upgrade Kageha to enable the redacted Activity & Receipt Ledger with approval-friction guardrails."),
        ] {
            if !ok {
                let tag = if required {
                    missing_required.push(name.to_string());
                    "required"
                } else {
                    "optional"
                };
                upgrade_guidance.push(format!("[{tag}:{name}] {hint}"));
            }
        }
        CompatibilityReport {
            recovery_compatible: missing_required.is_empty(),
            missing_required,
            upgrade_guidance,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ApprovalSubmission<'a> {
    pub approval_id: &'a str,
    pub session_id: &'a str,
    pub approved: bool,
    pub expected_revision: i64,
    pub scope: &'a str,
    pub expected_input_digest: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub enum ApprovalOutcome {
    Decided {
        effective_scope: String,
        receipt: Value,
    },
    Conflict {
        #[allow(dead_code)]
        status: u16,
        message: String,
    },
    Rejected {
        #[allow(dead_code)]
        status: u16,
        message: String,
    },
}

#[derive(Debug, Clone)]
pub enum SendChatOutcome {
    Accepted {
        turn_id: Option<String>,
        after_sequence: Option<i64>,
        answer: Option<String>,
    },
    Conflict {
        code: String,
        message: String,
        pre_effect: Option<String>,
    },
    TransportError(String),
    HttpError {
        status: u16,
        message: String,
    },
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub enum RequestLookupOutcome {
    Found(Value),
    RequestNotFound {
        session_exists: bool,
        session_erased: bool,
    },
    SessionNotFound,
    EndpointMissing,
    Unavailable(String),
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub enum SavedTurnOutcome {
    Found(Value),
    NotFound,
    Unavailable(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecideResponse {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub status: String,
    pub value: Option<Value>,
}

impl DecideResponse {
    pub fn is_ok(&self) -> bool {
        self.ok || self.status == "ok"
    }
}

fn shared_http() -> &'static reqwest::Client {
    static POOL: OnceLock<reqwest::Client> = OnceLock::new();
    POOL.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(45))
            .build()
            .expect("reqwest client")
    })
}

fn shared_no_redirect_http() -> &'static reqwest::Client {
    static POOL: OnceLock<reqwest::Client> = OnceLock::new();
    POOL.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(50))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("reqwest client")
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct ProviderReadiness {
    pub runtime_state: String,
    pub reachable: bool,
    pub error: Option<String>,
    pub vault_state: &'static str,
    pub chat_state: &'static str,
    pub default_model: Option<String>,
    pub ready_count: Option<usize>,
    pub vision_ready: bool,
    pub supported_reasoning_efforts: Vec<String>,
    pub next_action: &'static str,
}

pub(crate) fn extract_supported_reasoning_efforts(models: &[Value], default_model: Option<&str>) -> Vec<String> {
    let Some(def_id) = default_model.map(str::trim).filter(|s| !s.is_empty()) else {
        return Vec::new();
    };
    let Some(entry) = models.iter().find(|m| m["id"].as_str() == Some(def_id)) else {
        return Vec::new();
    };
    let Some(arr) = entry
        .get("supported_reasoning_efforts")
        .or_else(|| entry.get("reasoning_efforts"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        if let Some(s) = item.as_str().map(str::trim) {
            let low = s.to_ascii_lowercase();
            if matches!(low.as_str(), "low" | "medium" | "high" | "xhigh") && !out.contains(&low) {
                out.push(low);
            }
        }
    }
    out
}

impl KagehaClient {
    pub fn for_tenant(cfg: &crate::config::Config, tenant: &crate::db::Tenant) -> Self {
        let (url, token, _) = crate::db::effective_kageha(cfg, tenant);
        Self::new(url, token)
    }

    pub fn new(base_url: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            token: token.into(),
            http: shared_http().clone(),
            no_redirect_http: shared_no_redirect_http().clone(),
        }
    }

    pub(crate) fn ws_base(url: &str) -> String {
        url.strip_prefix("https://").map(|r| format!("wss://{r}"))
            .or_else(|| url.strip_prefix("http://").map(|r| format!("ws://{r}")))
            .unwrap_or_else(|| url.to_owned())
    }

    pub fn ws_url(&self, subpath: &str) -> String {
        let ws_base = Self::ws_base(&self.base_url);
        format!("{ws_base}/api/{}", subpath.trim_start_matches('/'))
    }

    pub fn token(&self) -> &str { &self.token }

    fn auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if self.token.is_empty() { req } else { req.bearer_auth(&self.token) }
    }

    fn req(&self, method: Method, path: &str, timeout_secs: Option<u64>) -> reqwest::RequestBuilder {
        let r = self.auth(self.http.request(method, format!("{}{path}", self.base_url)));
        match timeout_secs {
            Some(secs) => r.timeout(Duration::from_secs(secs)),
            None => r,
        }
    }

    async fn exec_json(&self, req: reqwest::RequestBuilder, label: &str) -> Result<(StatusCode, String, Value), String> {
        let res = req.send().await.map_err(|e| format!("{label} failed: {e}"))?;
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        let val = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
        Ok((status, text, val))
    }

    async fn send_json(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        timeout_secs: Option<u64>,
        label: &str,
    ) -> Result<Value, String> {
        let mut req = self.req(method, path, timeout_secs);
        if let Some(b) = body {
            req = req.json(b);
        }
        let (status, text, parsed) = self.exec_json(req, label).await?;
        if !status.is_success() {
            return Err(http_error_message(label, status, &parsed, &text));
        }
        Ok(parsed)
    }

    async fn post_ok(&self, path: &str, body: &Value, label: &str) -> Result<(), String> {
        self.send_json(Method::POST, path, Some(body), None, label).await.map(|_| ())
    }

    pub async fn health_check(&self) -> Result<Value, String> { self.get_json("/api/meta", 5).await }

    pub async fn health_check_timeout(&self, secs: u64) -> Result<Value, String> {
        if self.base_url.trim().is_empty() {
            return Err("Kageha URL is not configured".into());
        }
        self.get_json("/api/meta", secs).await
    }

    pub async fn probe_provider_setup(&self, secs: u64) -> Result<(u16, Value), String> {
        if self.base_url.trim().is_empty() {
            return Err("Kageha URL is not configured".into());
        }
        let req = self.req(Method::GET, "/api/provider-setup", Some(secs));
        let (status, _, val) = self.exec_json(req, "provider_setup").await?;
        Ok((status.as_u16(), val))
    }

    /// Single shared readiness evaluator used by Desk `/api/desk/readiness`, send preflight, and `yori doctor`.
    /// Never reports `chat_state == "ready"` without positive evidence of at least one ready model.
    pub async fn evaluate_readiness(&self, secs: u64, unconfigured_state: &str, startup_err: Option<String>) -> ProviderReadiness {
        if self.base_url.trim().is_empty() {
            return ProviderReadiness {
                runtime_state: if unconfigured_state.is_empty() { "unconfigured".into() } else { unconfigured_state.into() },
                reachable: false, error: startup_err, vault_state: "unknown", chat_state: "unavailable",
                default_model: None, ready_count: None, vision_ready: false,
                supported_reasoning_efforts: Vec::new(), next_action: "setup_runtime",
            };
        }
        match self.probe_provider_setup(secs).await {
            Err(e) => ProviderReadiness {
                runtime_state: "unreachable".into(), reachable: false, error: Some(e),
                vault_state: "unknown", chat_state: "unavailable", default_model: None,
                ready_count: None, vision_ready: false,
                supported_reasoning_efforts: Vec::new(), next_action: "check_runtime",
            },
            Ok((401 | 403, val)) => ProviderReadiness {
                runtime_state: "auth_rejected".into(), reachable: false,
                error: Some(val["error"].as_str().unwrap_or("Kageha rejected bearer token").into()),
                vault_state: "unknown", chat_state: "unavailable", default_model: None,
                ready_count: None, vision_ready: false,
                supported_reasoning_efforts: Vec::new(), next_action: "update_runtime_credentials",
            },
            Ok((404, _)) => {
                // Legacy or minimal Kageha without `/api/provider-setup`: check `/api/meta` + `/api/models` without guessing ready.
                match self.health_check_timeout(secs).await {
                    Err(e) => ProviderReadiness {
                        runtime_state: "unreachable".into(), reachable: false, error: Some(e),
                        vault_state: "unknown", chat_state: "unavailable", default_model: None,
                        ready_count: None, vision_ready: false,
                        supported_reasoning_efforts: Vec::new(), next_action: "check_runtime",
                    },
                    Ok(_) => {
                        if let Ok(m) = self.list_models().await {
                            if let Some(arr) = m["all"].as_array() {
                                let ready: Vec<&Value> = arr.iter().filter(|x| x["ready"] == true).collect();
                                let default_model = m["default"].as_str().filter(|s| !s.trim().is_empty()).map(str::to_string);
                                let vision_ready = ready.iter().any(|x| x["capabilities"].as_array().is_some_and(|c| c.iter().any(|v| v.as_str() == Some("vision"))));
                                let supported_reasoning_efforts = extract_supported_reasoning_efforts(arr, default_model.as_deref());
                                let (chat_state, next_action) = if ready.is_empty() { ("needs_model", "configure_model") } else { ("ready", "ready") };
                                return ProviderReadiness {
                                    runtime_state: "reachable".into(), reachable: true, error: None,
                                    vault_state: "unknown", chat_state, default_model, ready_count: Some(ready.len()),
                                    vision_ready, supported_reasoning_efforts, next_action,
                                };
                            }
                        }
                        ProviderReadiness {
                            runtime_state: "reachable".into(), reachable: true, error: None,
                            vault_state: "unknown", chat_state: "unknown", default_model: None,
                            ready_count: None, vision_ready: false,
                            supported_reasoning_efforts: Vec::new(), next_action: "unknown",
                        }
                    }
                }
            }
            Ok((status, val)) if status >= 400 => ProviderReadiness {
                runtime_state: "unreachable".into(), reachable: false,
                error: Some(val["error"].as_str().map(str::to_string).unwrap_or_else(|| format!("Kageha returned HTTP {status}"))),
                vault_state: "unknown", chat_state: "unavailable", default_model: None,
                ready_count: None, vision_ready: false,
                supported_reasoning_efforts: Vec::new(), next_action: "check_runtime",
            },
            Ok((_, val)) => {
                let locked = val["credentials"]["locked"].as_bool().unwrap_or(false);
                let default_model = val["default_model"].as_str().filter(|s| !s.trim().is_empty())
                    .or_else(|| val["roles"]["default"].as_str().filter(|s| !s.trim().is_empty()))
                    .map(str::to_string);
                let Some(arr) = val["models"].as_array() else {
                    return ProviderReadiness {
                        runtime_state: "reachable".into(), reachable: true, error: None,
                        vault_state: if locked { "locked" } else { "unlocked" },
                        chat_state: if locked { "vault_locked" } else { "unknown" },
                        default_model, ready_count: None, vision_ready: false,
                        supported_reasoning_efforts: Vec::new(),
                        next_action: if locked { "unlock_vault" } else { "unknown" },
                    };
                };
                let ready: Vec<&Value> = arr.iter().filter(|m| m["ready"] == true).collect();
                let ready_ids: Vec<&str> = ready.iter().filter_map(|m| m["id"].as_str()).collect();
                let vision_ready = ready.iter().any(|m| m["capabilities"].as_array().is_some_and(|c| c.iter().any(|v| v.as_str() == Some("vision"))));
                let (chat_state, next_action) = if locked {
                    ("vault_locked", "unlock_vault")
                } else if ready.is_empty() {
                    ("needs_model", "configure_model")
                } else if let Some(ref def) = default_model {
                    if ready_ids.contains(&def.as_str()) { ("ready", "ready") } else { ("needs_default", "choose_model") }
                } else {
                    ("ready", "ready")
                };
                let mut supported_reasoning_efforts = extract_supported_reasoning_efforts(arr, default_model.as_deref());
                if supported_reasoning_efforts.is_empty() && chat_state == "ready" {
                    if let Ok(m) = self.get_json("/api/models", secs.clamp(1, 4)).await {
                        let eff_def = default_model
                            .as_deref()
                            .or_else(|| m["default"].as_str().filter(|s| !s.trim().is_empty()));
                        if let Some(all) = m["all"].as_array().or_else(|| m["models"].as_array()) {
                            supported_reasoning_efforts = extract_supported_reasoning_efforts(all, eff_def);
                        }
                    }
                }
                ProviderReadiness {
                    runtime_state: "reachable".into(), reachable: true, error: None,
                    vault_state: if locked { "locked" } else { "unlocked" },
                    chat_state, default_model, ready_count: Some(ready.len()), vision_ready,
                    supported_reasoning_efforts, next_action,
                }
            }
        }
    }

    pub async fn capabilities(&self) -> Result<KagehaCapabilities, String> {
        let meta = self.health_check().await?;
        Ok(serde_json::from_value(meta.get("capabilities").cloned().unwrap_or(Value::Null)).unwrap_or_default())
    }

    pub async fn create_session(&self, persona_id: Option<&str>) -> Result<String, String> {
        let body = json!({ "persona_id": persona_id.unwrap_or("main") });
        let v = self.send_json(Method::POST, "/api/sessions", Some(&body), None, "create_session").await?;
        v["session_id"].as_str().map(str::to_string).ok_or_else(|| "Missing session_id in Kageha response".into())
    }

    pub async fn set_session_permissions(&self, session_id: &str, profile: &str) -> Result<(), String> {
        let mut body = json!({ "session_id": session_id, "profile": profile });
        if profile == "full" {
            body["confirm_full"] = json!(true);
        }
        self.post_ok("/api/permissions", &body, "set_session_permissions").await
    }

    pub async fn set_global_permissions(&self, autonomy: &str) -> Result<(), String> {
        let mode = match autonomy.trim().to_ascii_lowercase().as_str() {
            "full" => "full",
            "auto_review" | "session" | "auto" => "session",
            _ => "ask",
        };
        self.post_ok("/api/permissions", &json!({ "mode": mode }), "set_global_permissions").await
    }

    pub async fn connect_gemini_images(&self, api_key: &str) -> Result<Value, String> {
        self.send_json(Method::POST, "/api/provider-setup/gemini-images", Some(&json!({ "api_key": api_key.trim() })), None, "connect_gemini_images").await
    }

    pub async fn media_providers(&self) -> Result<Value, String> { self.get_json("/api/media-providers", 8).await }

    pub async fn download_session_file(&self, session_id: &str, artifact_path: &str) -> Result<(Vec<u8>, String), String> {
        let clean = artifact_path.trim_start_matches('/');
        let res = self
            .req(Method::GET, &format!("/api/sessions/{session_id}/files/{clean}"), Some(60))
            .send()
            .await
            .map_err(|e| format!("download_session_file failed: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("download_session_file HTTP {}", res.status()));
        }
        let mime = res
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.split(';').next().unwrap_or(s).trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "application/octet-stream".into());
        Ok((res.bytes().await.map_err(|e| e.to_string())?.to_vec(), mime))
    }

    pub fn build_chat_payload(
        session_id: &str,
        client_request_id: &str,
        message: &str,
        channel_models: &[String],
        media_model: Option<&str>,
        attachments: &[Value],
        personal_context: Option<Value>,
    ) -> Value {
        // Persistent mode lets Kageha resume interrupted work after restarts and keeps the host awake while working.
        let mut payload = json!({
            "session_id": session_id,
            "client_request_id": client_request_id,
            "message": message,
            "event_stream": "session",
            "execution_mode": "persistent",
        });
        let needs_media_model = attachments.iter().any(is_media_model_attachment);
        if let Some(first) = media_model
            .filter(|_| needs_media_model)
            .or_else(|| channel_models.first().map(String::as_str))
        {
            payload["model"] = json!(first);
        }
        if let Some(mm) = media_model {
            payload["media_model"] = json!(mm);
        }
        let paths: Vec<Value> = attachments
            .iter()
            .filter_map(|a| a.as_str().or_else(|| a["path"].as_str()).map(|s| json!(s)))
            .collect();
        if !paths.is_empty() {
            payload["attachments"] = Value::Array(paths);
        }
        if let Some(ctx) = personal_context {
            payload["personal_context"] = ctx;
        }
        payload
    }

    pub async fn send_chat_payload(&self, payload: &Value) -> SendChatOutcome {
        let (status, text, v) = match self
            .exec_json(self.req(Method::POST, "/api/chat/stream", None).json(payload), "send_chat")
            .await
        {
            Ok(res) => res,
            Err(e) => return SendChatOutcome::TransportError(e),
        };
        if status.is_success() {
            let pick = |keys: &[&str], non_blank: bool| {
                keys.iter()
                    .find_map(|k| v[k].as_str())
                    .filter(|s| if non_blank { !s.trim().is_empty() } else { !s.is_empty() })
                    .map(str::to_string)
            };
            return SendChatOutcome::Accepted {
                turn_id: pick(&["turn_id", "id"], false),
                after_sequence: v["after_sequence"].as_i64(),
                answer: pick(&["answer", "reply"], true),
            };
        }
        let code_u16 = status.as_u16();
        let message = error_snippet(&v, &text, "Kageha chat request failed");
        if code_u16 == 409 {
            let lower = message.to_ascii_lowercase();
            let code = v["code"].as_str().map(str::to_string).unwrap_or_else(|| {
                [
                    ("already running", "session_busy"),
                    ("in progress", "admission_in_progress"),
                    ("interrupted", "admission_interrupted"),
                    ("already used", "payload_conflict"),
                    ("closed", "session_closed"),
                ]
                .into_iter()
                .find(|(needle, _)| lower.contains(needle))
                .map_or("conflict", |(_, c)| c)
                .into()
            });
            return SendChatOutcome::Conflict { code, message, pre_effect: v["pre_effect"].as_str().map(str::to_string) };
        }
        SendChatOutcome::HttpError { status: code_u16, message }
    }

    pub async fn steer_chat(
        &self,
        session_id: &str,
        turn_id: Option<&str>,
        message: &str,
        message_id: &str,
        quoted_ref: Option<&Value>,
    ) -> Result<Option<String>, String> {
        let mut payload = json!({
            "session_id": session_id,
            "message": message,
            "message_id": message_id.chars().take(128).collect::<String>(),
        });
        if let Some(q) = quoted_ref { payload["quoted_ref"] = q.clone(); }
        if let Some(tid) = turn_id.filter(|s| !s.is_empty()) {
            payload["turn_id"] = json!(tid);
        }
        let (status, text, v) = self
            .exec_json(self.req(Method::POST, "/api/chat/steer", Some(10)).json(&payload), "steer_chat")
            .await?;
        if status.is_success() && v["queued"].as_bool() == Some(true) {
            return Ok(Some(v["turn_id"].as_str().unwrap_or(turn_id.unwrap_or("")).to_string()));
        }
        if matches!(status.as_u16(), 400 | 404 | 409) {
            return Ok(None);
        }
        Err(format!("steer_chat HTTP {}: {}", status.as_u16(), error_snippet(&v, &text, "failed")))
    }

    pub async fn get_request_receipt(&self, session_id: &str, request_id: &str) -> RequestLookupOutcome {
        let path = format!("/api/sessions/{session_id}/requests/{request_id}");
        let (status, text, v) = match self.exec_json(self.req(Method::GET, &path, Some(10)), "request lookup").await {
            Ok(res) => res,
            Err(e) => return RequestLookupOutcome::Unavailable(e),
        };
        if status.is_success() {
            return RequestLookupOutcome::Found(v);
        }
        if status.as_u16() == 404 {
            let code = v["code"].as_str().unwrap_or("");
            if code == "session_not_found" {
                return RequestLookupOutcome::SessionNotFound;
            }
            if code == "request_not_found" || v["error"].as_str() == Some("Request not found") {
                return RequestLookupOutcome::RequestNotFound {
                    session_exists: v["session_exists"].as_bool().unwrap_or(false),
                    session_erased: v["session_erased"].as_bool().unwrap_or(false),
                };
            }
            return RequestLookupOutcome::EndpointMissing;
        }
        RequestLookupOutcome::Unavailable(format!("request lookup HTTP {}: {}", status.as_u16(), error_snippet(&v, &text, "unavailable")))
    }

    pub async fn get_saved_turn(&self, session_id: &str, turn_id: &str) -> SavedTurnOutcome {
        let path = format!("/api/sessions/{session_id}/turns/{turn_id}");
        let (status, text, v) = match self.exec_json(self.req(Method::GET, &path, Some(15)), "saved turn lookup").await {
            Ok(res) => res,
            Err(e) => return SavedTurnOutcome::Unavailable(e),
        };
        if status.is_success() {
            return SavedTurnOutcome::Found(v);
        }
        if status.as_u16() == 404 {
            return SavedTurnOutcome::NotFound;
        }
        let snippet = error_snippet(&v, &text, "");
        let code = status.as_u16();
        SavedTurnOutcome::Unavailable(if snippet.is_empty() {
            format!("saved turn HTTP {code}")
        } else {
            format!("saved turn HTTP {code}: {snippet}")
        })
    }

    pub async fn poll_events(&self, session_id: &str, turn_id: Option<&str>, after: i64, limit: usize) -> Result<Value, String> {
        let mut path = format!("/api/sessions/{session_id}/events?after={after}&limit={limit}&include_live=decisions");
        if let Some(turn) = turn_id {
            path.push_str("&turn_id=");
            path.push_str(turn);
        }
        self.send_json(Method::GET, &path, None, None, "poll_events").await
    }

    pub async fn cancel_chat(&self, session_id: &str) -> Result<(), String> {
        let body = json!({ "session_id": session_id });
        let receipt = self.send_json(Method::POST, "/api/chat/cancel", Some(&body), None, "cancel_chat").await?;
        let flags = ["ok", "cancelled", "canceled", "success"].map(|key| receipt[key].as_bool());
        if flags.contains(&Some(true)) && !flags.contains(&Some(false)) && receipt["error"].is_null() {
            Ok(())
        } else {
            Err("Kageha did not confirm cancellation".into())
        }
    }

    pub async fn submit_approval(&self, sub: &ApprovalSubmission<'_>) -> Result<ApprovalOutcome, String> {
        let mut payload = json!({
            "approval_id": sub.approval_id,
            "session_id": sub.session_id,
            "approved": sub.approved,
            "expected_revision": sub.expected_revision,
            "scope": sub.scope,
        });
        if let Some(digest) = sub.expected_input_digest.filter(|s| !s.trim().is_empty()) {
            payload["expected_input_digest"] = json!(digest);
        }
        let (status, text, parsed) = self
            .exec_json(self.req(Method::POST, "/api/approvals", None).json(&payload), "submit_approval")
            .await?;
        if status.is_success() {
            if parsed["ok"].as_bool() != Some(true) {
                return Err("Kageha did not confirm this approval decision (missing or false ok receipt)".into());
            }
            if parsed["approval_id"].as_str() != Some(sub.approval_id) {
                return Err("Kageha approval receipt approval_id did not match the submitted decision".into());
            }
            if parsed["approved"].as_bool() != Some(sub.approved) {
                return Err("Kageha approval receipt approved flag did not match the submitted decision".into());
            }
            let effective_scope = parsed["effective_scope"]
                .as_str()
                .or_else(|| parsed["scope"].as_str())
                .map(str::trim)
                .filter(|s| matches!(*s, "once" | "session" | "full"))
                .ok_or_else(|| "Kageha approval receipt did not include a recognized effective scope".to_string())?
                .to_string();
            return Ok(ApprovalOutcome::Decided { effective_scope, receipt: parsed });
        }
        let code = status.as_u16();
        let message = error_snippet(&parsed, &text, "Approval conflict");
        if matches!(code, 409 | 410) || parsed["conflict"] == true {
            return Ok(ApprovalOutcome::Conflict { status: code, message });
        }
        if code == 400 {
            return Ok(ApprovalOutcome::Rejected { status: code, message });
        }
        Err(http_error_message("submit_approval", status, &parsed, &text))
    }

    pub async fn answer_question(&self, session_id: &str, question_id: &str, answer: Option<&str>, skip: bool) -> Result<Value, String> {
        self.answer_question_structured(session_id, question_id, answer, None, skip).await
    }

    pub async fn answer_question_structured(
        &self,
        session_id: &str,
        question_id: &str,
        answer: Option<&str>,
        answers: Option<&Value>,
        skip: bool,
    ) -> Result<Value, String> {
        let payload = if skip {
            json!({ "skip": true })
        } else if let Some(structured) = answers.filter(|v| v.is_object()) {
            json!({ "answer": answer.unwrap_or(""), "answers": structured })
        } else {
            // Free-text chat replies (Telegram/iMessage/Desk composer) must pass `custom: true`
            // so Kageha accepts them even when the `ask_human` prompt declared structured `fields`.
            json!({ "answer": answer.unwrap_or(""), "custom": true })
        };
        self.send_json(Method::POST, &format!("/api/sessions/{session_id}/questions/{question_id}"), Some(&payload), None, "answer_question").await
    }

    pub async fn upload_session_file(&self, session_id: &str, filename: &str, mime: &str, bytes: Vec<u8>) -> Result<String, String> {
        let part = reqwest::multipart::Part::bytes(bytes)
            .file_name(filename.to_string())
            .mime_str(mime)
            .unwrap_or_else(|_| reqwest::multipart::Part::bytes(Vec::new()).file_name(filename.to_string()));
        let req = self
            .req(Method::POST, &format!("/api/sessions/{session_id}/upload"), None)
            .multipart(reqwest::multipart::Form::new().part("file", part));
        let (status, text, body) = self.exec_json(req, "upload_session_file").await?;
        if !status.is_success() {
            return Err(http_error_message("upload_session_file", status, &body, &text));
        }
        body["path"]
            .as_str()
            .or_else(|| body["file"]["path"].as_str())
            .map(str::to_string)
            .ok_or_else(|| "Missing path in Kageha upload response".into())
    }

    pub async fn decide(
        &self,
        purpose: &str,
        instructions: &str,
        input: Value,
        schema: Value,
        models: &[String],
        timeout_ms: u64,
    ) -> Result<DecideResponse, String> {
        let clamped = timeout_ms.clamp(200, 15_000);
        let mut payload = json!({ "purpose": purpose, "instructions": instructions, "input": input, "schema": schema, "timeout_ms": clamped });
        if !models.is_empty() {
            payload["models"] = json!(models);
        }
        let res = self
            .req(Method::POST, "/api/decide", None)
            .timeout(Duration::from_millis(clamped + 2000))
            .json(&payload)
            .send()
            .await
            .map_err(|e| format!("decide failed: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("decide HTTP {}", res.status()));
        }
        res.json::<DecideResponse>().await.map_err(|e| e.to_string())
    }

    pub async fn get_json(&self, path: &str, timeout_secs: u64) -> Result<Value, String> {
        self.send_json(Method::GET, path, None, Some(timeout_secs), path).await
    }

    pub async fn get_owner_profile(&self) -> Result<Value, String> { self.get_json("/api/owner-profile", 45).await }
    pub async fn put_owner_profile(&self, profile: &Value) -> Result<Value, String> {
        self.send_json(Method::PUT, "/api/owner-profile", Some(profile), None, "put_owner_profile").await
    }
    pub async fn delete_owner_profile(&self) -> Result<(), String> {
        self.send_json(Method::DELETE, "/api/owner-profile", None, None, "delete_owner_profile").await.map(|_| ())
    }
    pub async fn list_schedules(&self) -> Result<Value, String> { self.get_json("/api/schedules", 45).await }

    pub async fn schedule_op(&self, payload: &Value) -> Result<(u16, Value), String> {
        let (status, text, parsed) = self
            .exec_json(self.req(Method::POST, "/api/schedules", None).json(payload), "schedule_op")
            .await?;
        let body = if status.is_success() || (parsed.is_object() && !parsed.as_object().is_none_or(|m| m.is_empty())) {
            parsed
        } else {
            json!({ "ok": false, "error": error_snippet(&parsed, &text, "Schedule operation failed") })
        };
        Ok((status.as_u16(), body))
    }

    pub async fn create_schedule_checked(&self, spec: &Value) -> Result<(u16, Value), String> {
        let payload = if spec.get("op").is_some() {
            spec.clone()
        } else {
            let mut job = spec.clone();
            let crid = job.as_object_mut().and_then(|m| m.remove("client_request_id"));
            let mut req = json!({ "op": "create", "job": job });
            if let Some(id) = crid.filter(|v| v.as_str().is_some_and(|s| !s.trim().is_empty())) {
                req["client_request_id"] = id;
            }
            req
        };
        self.schedule_op(&payload).await
    }

    pub async fn get_schedule_status(&self, id: &str) -> Result<(u16, Value), String> {
        self.schedule_op(&json!({ "op": "status", "id": id })).await
    }

    pub async fn update_schedule(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        client_request_id: Option<&str>,
        job: &Value,
    ) -> Result<(u16, Value), String> {
        let mut payload = json!({ "op": "update", "id": id, "job": job });
        if let Some(rev) = expected_revision {
            payload["expected_revision"] = json!(rev);
        }
        if let Some(crid) = client_request_id.map(str::trim).filter(|s| !s.is_empty()) {
            payload["client_request_id"] = json!(crid);
        }
        self.schedule_op(&payload).await
    }

    pub async fn pause_schedule(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        client_request_id: Option<&str>,
    ) -> Result<(u16, Value), String> {
        let mut payload = json!({ "op": "pause", "id": id });
        if let Some(rev) = expected_revision {
            payload["expected_revision"] = json!(rev);
        }
        if let Some(crid) = client_request_id.map(str::trim).filter(|s| !s.is_empty()) {
            payload["client_request_id"] = json!(crid);
        }
        self.schedule_op(&payload).await
    }

    pub async fn resume_schedule(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        client_request_id: Option<&str>,
    ) -> Result<(u16, Value), String> {
        let mut payload = json!({ "op": "resume", "id": id });
        if let Some(rev) = expected_revision {
            payload["expected_revision"] = json!(rev);
        }
        if let Some(crid) = client_request_id.map(str::trim).filter(|s| !s.is_empty()) {
            payload["client_request_id"] = json!(crid);
        }
        self.schedule_op(&payload).await
    }

    pub async fn run_existing_schedule(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        client_request_id: Option<&str>,
    ) -> Result<(u16, Value), String> {
        let mut payload = json!({ "op": "run_existing", "id": id });
        if let Some(rev) = expected_revision {
            payload["expected_revision"] = json!(rev);
        }
        if let Some(crid) = client_request_id.map(str::trim).filter(|s| !s.is_empty()) {
            payload["client_request_id"] = json!(crid);
        }
        self.schedule_op(&payload).await
    }

    pub async fn delete_schedule_checked(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        client_request_id: Option<&str>,
    ) -> Result<(u16, Value), String> {
        let mut payload = json!({ "op": "delete", "id": id });
        if let Some(rev) = expected_revision {
            payload["expected_revision"] = json!(rev);
        }
        if let Some(crid) = client_request_id.map(str::trim).filter(|s| !s.is_empty()) {
            payload["client_request_id"] = json!(crid);
        }
        self.schedule_op(&payload).await
    }

    pub async fn delete_schedule(&self, id: &str) -> Result<(), String> {
        self.post_ok("/api/schedules", &json!({ "op": "delete", "id": id }), "delete_schedule").await
    }
    // Only explicit "unsupported" responses bypass validation. Missing or malformed
    // entries (including duplicate IDs) cannot authorize a send.
    pub async fn validate_notifications(&self, items: &[Value]) -> Vec<NotificationDisposition> {
        use NotificationDisposition::*;
        let url = format!("{}/api/notifications/validate", self.base_url);
        let res = self.auth(self.no_redirect_http.post(url)).timeout(Duration::from_secs(5))
            .json(&json!({"items": items})).send().await;
        let response = match res {
            Ok(r) if matches!(r.status().as_u16(), 404 | 405 | 501) => return vec![Valid; items.len()],
            Ok(r) if r.status().is_success() => r.json::<Value>().await.unwrap_or_default(),
            _ => Value::Null,
        };
        let results = response["items"].as_array().or_else(|| response["results"].as_array())
            .or_else(|| response["dispositions"].as_array()).or_else(|| response.as_array());
        items.iter().map(|item| {
            let Some(id) = item["id"].as_str() else { return Unknown };
            let mut found = results.into_iter().flatten().filter(|v| {
                v["id"].as_str().or_else(|| v["notification_id"].as_str()) == Some(id)
            });
            let (Some(v), None) = (found.next(), found.next()) else { return Unknown };
            if response["ok"] == false || !response["error"].is_null() || v["ok"] == false || !v["error"].is_null() {
                return Unknown;
            }
            match v["disposition"].as_str() {
                Some("valid") => Valid,
                Some("superseded") => Superseded,
                Some("expired") => Expired,
                _ => Unknown,
            }
        }).collect()
    }

    // Shorter than the handoff claim lease. Never forward a secret through redirects
    // or include an upstream error body in a diagnostic.
    pub async fn secret_handoff(&self, id: &str, payload: Option<Vec<u8>>) -> Option<Value> {
        let url = format!("{}/api/secret-handoffs/{id}", self.base_url);
        let req = match payload {
            Some(bytes) => self.no_redirect_http.post(format!("{url}/redeem")).header(header::CONTENT_TYPE, "application/json").body(bytes),
            None => self.no_redirect_http.get(url),
        };
        let res = self.auth(req).timeout(Duration::from_secs(15)).send().await.ok()?;
        if !res.status().is_success() { return None; }
        res.json().await.ok()
    }

    pub async fn list_notifications(&self) -> Result<Value, String> { self.get_json("/api/notifications", 10).await }
    pub async fn mark_notification_read(&self, id: &str) -> Result<(), String> {
        self.post_ok(&format!("/api/notifications/{id}/read"), &json!({}), "mark_notification_read").await
    }
    pub async fn browser_state(&self, session_id: &str) -> Result<BrowserSessionState, String> {
        let v = self.get_json(&format!("/api/sessions/{session_id}/browser"), 8).await?;
        let non_empty = |obj: &Value, k: &str| obj[k].as_str().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
        let mut tabs: Vec<String> = v["tabs"].as_array().into_iter().flatten()
            .filter_map(|t| non_empty(t, "title").or_else(|| non_empty(t, "url")))
            .collect();
        if tabs.is_empty() {
            if let Some(l) = non_empty(&v, "title").or_else(|| non_empty(&v, "url")) { tabs.push(l); }
        }
        let mh = v.get("manualHandoff").or_else(|| v.get("manual_handoff")).filter(|m| m.is_object());
        let has_manual_handoff = mh.is_some() || v["tabs"].as_array().is_some_and(|a| a.iter().any(|t| t["handoff"].is_object()));
        let handoff_reason = mh.and_then(|m| non_empty(m, "reason").or_else(|| non_empty(m, "summary")));
        Ok(BrowserSessionState { connected: v["connected"].as_bool().unwrap_or(false), tabs, has_manual_handoff, handoff_reason })
    }
    pub async fn list_models(&self) -> Result<Value, String> { self.get_json("/api/models", 8).await }
    pub async fn list_mcp(&self) -> Result<Value, String> { self.get_json("/api/mcp", 8).await }
    pub async fn integration_status(&self, provider: &str) -> Result<Value, String> {
        self.get_json(&format!("/api/integrations/{provider}"), 8).await
    }
    pub async fn allowance_status(&self) -> Result<Value, String> { self.get_json("/api/allowance", 10).await }
    pub async fn configure_allowance(&self, spec: &Value) -> Result<Value, String> {
        self.send_json(Method::POST, "/api/allowance", Some(spec), Some(15), "configure_allowance").await
    }
    pub async fn set_allowance_consent(&self, consent: bool) -> Result<Value, String> {
        self.send_json(Method::POST, "/api/allowance/consent", Some(&json!({ "personal_fallback_consent": consent })), Some(15), "set_allowance_consent").await
    }

    pub async fn proxy_raw(
        &self,
        method: Method,
        subpath: &str,
        query: Option<&str>,
        body: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<(u16, Option<String>, Option<String>, Vec<u8>), String> {
        self.proxy_raw_with_headers(method, subpath, query, body, content_type, &[]).await
    }

    pub async fn proxy_raw_with_headers(
        &self,
        method: Method,
        subpath: &str,
        query: Option<&str>,
        body: Vec<u8>,
        content_type: Option<&str>,
        extra_headers: &[(String, String)],
    ) -> Result<(u16, Option<String>, Option<String>, Vec<u8>), String> {
        let mut url = format!("{}/api/{}", self.base_url, subpath.trim_start_matches('/'));
        if let Some(q) = query.filter(|s| !s.is_empty()) {
            url.push('?');
            url.push_str(q);
        }
        let mut req = self.auth(self.no_redirect_http.request(method, url));
        if let Some(ct) = content_type {
            req = req.header(header::CONTENT_TYPE, ct);
        }
        for (k, v) in extra_headers {
            req = req.header(k.as_str(), v.as_str());
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        let res = req.send().await.map_err(|e| format!("Kageha proxy failed: {e}"))?;
        let status = res.status().as_u16();
        let hdr = |name| res.headers().get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
        let ct = hdr(header::CONTENT_TYPE);
        let location = hdr(header::LOCATION);
        Ok((status, ct, location, res.bytes().await.map_err(|e| e.to_string())?.to_vec()))
    }
}

/// Optional local child-process supervisor for `kageha-loop` (and sibling `kageha-browser`)
/// when running in single-owner local mode.
pub struct KagehaSupervisor {
    child: Child,
    browser_child: Option<Child>,
    pub url: String,
    pub token: String,
    pub browser_state: String,
}

fn first_file(env_var: &str, candidates: impl IntoIterator<Item = PathBuf>) -> Option<PathBuf> {
    std::env::var(env_var)
        .ok()
        .map(|s| PathBuf::from(s.trim()))
        .filter(|p| p.is_file())
        .or_else(|| candidates.into_iter().find(|p| p.is_file()))
}

fn ensure_dir(dir: &Path, restrict_0700: bool) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    if restrict_0700 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("Failed to set 0700 on {}: {e}", dir.display()))?;
    }
    #[cfg(not(unix))]
    let _ = restrict_0700;
    Ok(())
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

fn copy_env_pairs(cmd: &mut Command, pairs: &[(&str, &str)]) {
    for &(src, dst) in pairs {
        if let Some(v) = non_empty_env(src) {
            cmd.env(dst, v);
        }
    }
}

fn apply_managed_base_env(cmd: &mut Command, home: &Path, tmp: &Path) {
    cmd.env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into()))
        .env("HOME", home)
        .env("TMPDIR", tmp);
    copy_env_pairs(cmd, &[("LANG", "LANG"), ("LC_ALL", "LC_ALL"), ("SSL_CERT_FILE", "SSL_CERT_FILE"), ("SSL_CERT_DIR", "SSL_CERT_DIR"), ("TZ", "TZ")]);
}

/// Documented allowlist for local single-owner `kageha-loop` & `kageha-browser` child processes.
/// Prevents Yori signing secrets (`YORI_*`), channel tokens (`TELEGRAM_*`, `LINQ_*`, `TWILIO_*`),
/// tunnel tokens, and unrelated host credentials from leaking into agent shell tools.
fn apply_local_child_env(cmd: &mut Command) {
    cmd.env_clear();
    let extra_allow: Vec<String> = non_empty_env("YORI_KAGEHA_ENV_ALLOW")
        .map(|s| s.split(',').map(str::trim).filter(|k| !k.is_empty()).map(str::to_string).collect())
        .unwrap_or_default();
    const EXACT: &[&str] = &[
        "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "TMP", "TEMP",
        "LANG", "LANGUAGE", "TZ", "TERM", "COLORTERM", "NO_COLOR", "DISPLAY", "WAYLAND_DISPLAY",
        "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
        "http_proxy", "https_proxy", "all_proxy", "no_proxy",
        "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS",
        "OPENAI_API_KEY", "OPENAI_BASE_URL", "ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL",
        "GEMINI_API_KEY", "GOOGLE_API_KEY", "OPENROUTER_API_KEY", "OLLAMA_HOST",
        "BRAVE_API_KEY", "TAVILY_API_KEY", "EXA_API_KEY",
    ];
    for (k, v) in std::env::vars() {
        let allowed = EXACT.contains(&k.as_str())
            || k.starts_with("LC_")
            || k.starts_with("XDG_")
            || (k.starts_with("KAGEHA_") && !matches!(k.as_str(), "KAGEHA_TOKEN" | "KAGEHA_URL"))
            || extra_allow.iter().any(|a| a == &k);
        if allowed {
            cmd.env(&k, &v);
        }
    }
    if non_empty_env("GEMINI_API_KEY").is_none() {
        if let Some(gk) = non_empty_env("GOOGLE_API_KEY") {
            cmd.env("GEMINI_API_KEY", gk.trim());
        }
    }
}

async fn maybe_spawn_browser(loop_bin: &Path, data_dir: &Path, managed_isolated: bool) -> (Option<Child>, Option<PathBuf>, String) {
    if !managed_isolated && std::env::var_os("KAGEHA_BROWSER_STATE_DIR").is_some() {
        return (None, None, "external".into());
    }
    let canon = std::fs::canonicalize(loop_bin).ok();
    let Some(browser_bin) = first_file(
        "KAGEHA_BROWSER_BIN",
        [loop_bin.parent(), canon.as_deref().and_then(|p| p.parent())]
            .into_iter()
            .flatten()
            .map(|d| d.join("kageha-browser")),
    ) else {
        return (None, None, "not_bundled".into());
    };
    let state_dir = data_dir.join("browser-standalone");
    if ensure_dir(&state_dir, true).is_err() {
        return (None, None, "spawn_failed".into());
    }
    let daemon_json = state_dir.join("daemon.json");
    let _ = std::fs::remove_file(&daemon_json);

    let mut bcmd = Command::new(&browser_bin);
    if managed_isolated {
        apply_managed_base_env(&mut bcmd, &data_dir.join("home"), &data_dir.join("tmp"));
    } else {
        apply_local_child_env(&mut bcmd);
    }
    bcmd.arg("--state-dir")
        .arg(&state_dir)
        .args(["--instance-id", "yori", "--application-id", "yori", "--standalone", "on"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let chrome = first_file(
        "KAGEHA_CHROMIUM_BIN",
        [
            "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
            "/Applications/Chromium.app/Contents/MacOS/Chromium",
            "/Applications/Brave Browser.app/Contents/MacOS/Brave Browser",
            "/usr/bin/google-chrome",
            "/usr/bin/chromium",
            "/usr/bin/chromium-browser",
        ]
        .into_iter()
        .map(PathBuf::from),
    );
    let has_chrome = chrome.is_some();
    if let Some(chrome) = chrome {
        bcmd.arg("--chromium").arg(chrome);
    }
    if Path::new("/usr/bin/curl").is_file() {
        bcmd.args(["--curl", "/usr/bin/curl"]);
    }

    let Ok(mut child) = bcmd.spawn() else { return (None, None, "spawn_failed".into()); };
    let last_err = Arc::new(StdMutex::new(None));
    if let Some(stderr) = child.stderr.take() {
        let err_slot = last_err.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let t = line.trim();
                if !t.is_empty() {
                    if let Ok(mut g) = err_slot.lock() { *g = Some(t.to_string()); }
                }
            }
        });
    }
    for _ in 0..40 {
        if daemon_json.is_file() {
            return (Some(child), Some(state_dir), "running".into());
        }
        if let Ok(Some(_)) = child.try_wait() {
            let state = if has_chrome { "spawn_failed" } else { "missing_chromium" };
            let detail = last_err.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
            if !detail.is_empty() {
                eprintln!("[kageha-browser] exited early ({state}): {detail}");
            }
            return (None, None, state.into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!("Warning: kageha-browser ({}) did not write daemon.json in time; continuing without managed browser.", browser_bin.display());
    let _ = child.kill().await;
    (None, None, if has_chrome { "spawn_failed".into() } else { "missing_chromium".into() })
}

/// Ensures a private 32-byte `vault.key` (0600) for Kageha's `KAGEHA_CREDENTIAL_KEY_FILE`
/// (matching Kageha Personal) so macOS Keychain never locks across `kageha-loop` rebuilds.
/// Preserves existing Keychain-backed vaults when `credentials/vault.sqlite` already exists without `vault.key`.
#[cfg(test)]
fn resolve_or_create_vault_key(data_dir: &Path, state_dir: &Path) -> Result<Option<PathBuf>, String> {
    resolve_or_create_vault_key_inner(data_dir, state_dir, false)
}

fn resolve_or_create_vault_key_inner(data_dir: &Path, state_dir: &Path, managed_strict: bool) -> Result<Option<PathBuf>, String> {
    if !managed_strict
        && (std::env::var_os("KAGEHA_CREDENTIAL_KEY_FILE").is_some()
            || std::env::var_os("KAGEHA_CREDENTIAL_BACKENDS").is_some())
    {
        return Ok(None);
    }
    let key_path = data_dir.join("vault.key");
    if key_path.exists() {
        let meta = std::fs::symlink_metadata(&key_path).map_err(|e| format!("Failed to inspect {}: {e}", key_path.display()))?;
        if meta.file_type().is_symlink() || !meta.is_file() || meta.len() != 32 {
            return Err(format!("Refusing unsafe vault key {}", key_path.display()));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                if managed_strict {
                    return Err(format!("Refusing overly permissive managed vault key {}", key_path.display()));
                }
                let _ = std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600));
            }
        }
        return Ok(Some(key_path));
    }
    if !managed_strict && state_dir.join("credentials").join("vault.sqlite").exists() {
        return Ok(None);
    }
    let mut raw = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::rng(), &mut raw);
    let mut opts = std::fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    use std::io::Write;
    let mut f = opts.open(&key_path).map_err(|e| format!("Failed to create {}: {e}", key_path.display()))?;
    f.write_all(&raw).map_err(|e| format!("Failed to write {}: {e}", key_path.display()))?;
    Ok(Some(key_path))
}

fn ensure_http_scheme(addr: &str) -> String {
    if addr.starts_with("http://") || addr.starts_with("https://") { addr.to_string() } else { format!("http://{addr}") }
}

pub(crate) fn parse_listening_addr(line: &str) -> Option<String> {
    let idx = line.to_ascii_lowercase().find("listening on ")?;
    let token = line[idx + "listening on ".len()..]
        .split_whitespace()
        .next()?
        .trim_end_matches(&['.', ',', ';'][..]);
    let host_port = token.strip_prefix("http://").or_else(|| token.strip_prefix("https://")).unwrap_or(token);
    let (host, port) = host_port.rsplit_once(':')?;
    if host.is_empty() || port.parse::<u16>().is_err() {
        return None;
    }
    Some(ensure_http_scheme(token))
}

fn spawn_output_watcher<R>(reader: R, discovered: Arc<StdMutex<Option<String>>>, last_err: Option<Arc<StdMutex<Option<String>>>>)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if let Some(url) = parse_listening_addr(&line) {
                if let Ok(mut g) = discovered.lock() {
                    if g.is_none() {
                        *g = Some(url);
                    }
                }
            }
            if let Some(ref err_slot) = last_err {
                let trimmed = line.trim();
                if !trimmed.is_empty() {
                    if let Ok(mut g) = err_slot.lock() {
                        *g = Some(trimmed.to_string());
                    }
                    eprintln!("[kageha] {line}");
                }
            }
        }
    });
}

async fn kill_opt_child(child: &mut Option<Child>) {
    if let Some(mut c) = child.take() {
        let _ = c.kill().await;
    }
}

impl KagehaSupervisor {
    pub async fn spawn(bin: PathBuf, workspace: PathBuf, data_dir: PathBuf, resource_dir: Option<PathBuf>) -> Result<Self, String> {
        Self::spawn_inner(bin, workspace, data_dir, resource_dir, None, None, false).await
    }

    /// Spawns a strictly isolated managed tenant worker with a cleared environment and
    /// explicit allowlist so host/shared-gateway secrets can NEVER leak into tenant processes.
    pub async fn spawn_managed(
        bin: PathBuf,
        workspace: PathBuf,
        data_dir: PathBuf,
        resource_dir: Option<PathBuf>,
        gateway_url: Option<String>,
        gateway_token: Option<String>,
    ) -> Result<Self, String> {
        Self::spawn_inner(bin, workspace, data_dir, resource_dir, gateway_url, gateway_token, true).await
    }

    async fn spawn_inner(
        bin: PathBuf,
        workspace: PathBuf,
        data_dir: PathBuf,
        resource_dir: Option<PathBuf>,
        gateway_url: Option<String>,
        gateway_token: Option<String>,
        managed_isolated: bool,
    ) -> Result<Self, String> {
        let state_dir = data_dir.join("kageha-state");
        let home_dir = data_dir.join("home");
        let tmp_dir = data_dir.join("tmp");
        for dir in [workspace.as_path(), data_dir.as_path(), state_dir.as_path()] {
            ensure_dir(dir, managed_isolated)?;
        }
        if managed_isolated {
            ensure_dir(&home_dir, true)?;
            ensure_dir(&tmp_dir, true)?;
        }
        let token = crate::auth::random_token(24);
        let ready_file = data_dir.join(format!("kageha-ready-{}.txt", crate::auth::random_token(6)));
        let _ = std::fs::remove_file(&ready_file);

        let (mut browser_child, browser_state_dir, browser_state) = maybe_spawn_browser(&bin, &data_dir, managed_isolated).await;
        let vault_key = resolve_or_create_vault_key_inner(&data_dir, &state_dir, managed_isolated)?;
        let mut cmd = Command::new(&bin);
        if managed_isolated {
            apply_managed_base_env(&mut cmd, &home_dir, &tmp_dir);
            cmd.env("KAGEHA_HOME", &state_dir).env("KAGEHA_WORKSPACE", &workspace).env("KAGEHA_MANAGED_MODE", "1");
            copy_env_pairs(&mut cmd, &[
                ("YORI_MANAGED_GEMINI_API_KEY", "GEMINI_API_KEY"),
                ("YORI_MANAGED_OPENAI_API_KEY", "OPENAI_API_KEY"),
                ("YORI_MANAGED_ANTHROPIC_API_KEY", "ANTHROPIC_API_KEY"),
            ]);
            if let Some(u) = gateway_url.filter(|s| !s.trim().is_empty()) { cmd.env("YORI_GATEWAY_URL", u); }
            if let Some(t) = gateway_token.filter(|s| !s.trim().is_empty()) { cmd.env("YORI_GATEWAY_TOKEN", t); }
        } else {
            apply_local_child_env(&mut cmd);
        }
        cmd.arg("serve")
            .arg(&workspace)
            .arg(&state_dir)
            .arg("127.0.0.1:0")
            .env("KAGEHA_SERVER_TOKEN", &token)
            .env("KAGEHA_LOCAL_READY_FILE", &ready_file)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(key_path) = vault_key { cmd.env("KAGEHA_CREDENTIAL_KEY_FILE", key_path); }
        if let Some(bdir) = browser_state_dir { cmd.env("KAGEHA_BROWSER_STATE_DIR", bdir); }
        if let Some(res_dir) = resource_dir {
            cmd.env("KAGEHA_RESOURCE_DIR", &res_dir).env("KAGEHA_RESOURCE_ROOT", &res_dir);
        }
        let mut child = cmd.spawn().map_err(|e| format!("Failed to spawn kageha-loop ({}): {e}", bin.display()))?;

        let discovered = Arc::new(StdMutex::new(None));
        let last_err = Arc::new(StdMutex::new(None));
        if let Some(stdout) = child.stdout.take() {
            spawn_output_watcher(stdout, discovered.clone(), None);
        }
        if let Some(stderr) = child.stderr.take() {
            spawn_output_watcher(stderr, discovered.clone(), Some(last_err.clone()));
        }

        // Wait up to 30s for KAGEHA_LOCAL_READY_FILE or `listening on <addr>` output (first-run macOS scans can take >10s).
        for _ in 0..300 {
            let ready_url = std::fs::read_to_string(&ready_file)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .map(|addr| {
                    let _ = std::fs::remove_file(&ready_file);
                    ensure_http_scheme(&addr)
                })
                .or_else(|| discovered.lock().ok().and_then(|g| g.clone()));
            if let Some(url) = ready_url {
                let _ = std::fs::remove_file(&ready_file);
                return Ok(Self { child, browser_child, url, token, browser_state });
            }
            if let Ok(Some(status)) = child.try_wait() {
                let _ = std::fs::remove_file(&ready_file);
                kill_opt_child(&mut browser_child).await;
                let detail = last_err.lock().ok().and_then(|g| g.clone()).map(|l| format!(": {l}")).unwrap_or_default();
                return Err(format!("local kageha-loop exited early ({status}){detail}"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = std::fs::remove_file(&ready_file);
        kill_opt_child(&mut browser_child).await;
        Err("Timed out waiting for local kageha-loop to become ready".into())
    }

    fn is_running(&mut self) -> bool { self.child.try_wait().ok().flatten().is_none() }

    pub async fn shutdown(mut self) {
        let _ = self.child.kill().await;
        kill_opt_child(&mut self.browser_child).await;
    }
}

type LockMap = Mutex<HashMap<String, Arc<Mutex<()>>>>;

/// Manages isolated per-tenant `kageha-loop` worker processes in Hub mode.
/// Each tenant gets its own `workspace/`, `kageha-state/`, private `0600` `vault.key`,
/// unique `KAGEHA_SERVER_TOKEN`, and ephemeral localhost port.
#[derive(Default)]
pub struct WorkerPool {
    inner: Mutex<HashMap<String, KagehaSupervisor>>,
    start_locks: LockMap,
    lifecycle_locks: LockMap,
}

impl WorkerPool {
    pub fn new() -> Self { Self::default() }

    async fn lock_from(map: &LockMap, id: &str) -> Arc<Mutex<()>> {
        map.lock().await.entry(id.to_string()).or_insert_with(|| Arc::new(Mutex::new(()))).clone()
    }

    pub async fn lifecycle_lock(&self, tenant_id: &str) -> Arc<Mutex<()>> { Self::lock_from(&self.lifecycle_locks, tenant_id).await }

    pub async fn ensure_worker(
        &self,
        tenant_id: &str,
        worker_data_dir: &Path,
        cfg: &crate::config::Config,
        gateway_token: Option<&str>,
    ) -> Result<(String, String), String> {
        let tlock = Self::lock_from(&self.start_locks, tenant_id).await;
        let _serial = tlock.lock().await;
        let dead = {
            let mut guard = self.inner.lock().await;
            if let Some(sup) = guard.get_mut(tenant_id) {
                if sup.is_running() {
                    return Ok((sup.url.clone(), sup.token.clone()));
                }
                guard.remove(tenant_id)
            } else {
                None
            }
        };
        if let Some(sup) = dead {
            sup.shutdown().await;
        }
        let bin = cfg.kageha_bin.clone().ok_or_else(|| "KAGEHA_BIN is not configured for managed worker spawning".to_string())?;
        let sup = KagehaSupervisor::spawn_managed(
            bin,
            worker_data_dir.join("workspace"),
            worker_data_dir.to_path_buf(),
            cfg.kageha_resource_dir.clone(),
            Some(cfg.public_url.clone()),
            gateway_token.map(str::to_string),
        )
        .await?;
        let pair = (sup.url.clone(), sup.token.clone());
        if let Some(prev) = self.inner.lock().await.insert(tenant_id.to_string(), sup) {
            prev.shutdown().await;
        }
        Ok(pair)
    }

    pub async fn stop_worker(&self, tenant_id: &str) -> bool {
        let tlock = Self::lock_from(&self.start_locks, tenant_id).await;
        let _serial = tlock.lock().await;
        if let Some(sup) = self.inner.lock().await.remove(tenant_id) {
            sup.shutdown().await;
            true
        } else {
            false
        }
    }

    pub async fn list_workers(&self) -> Vec<Value> {
        self.inner
            .lock()
            .await
            .iter_mut()
            .map(|(tenant_id, sup)| json!({ "tenant_id": tenant_id, "url": sup.url, "running": sup.is_running() }))
            .collect()
    }

    pub async fn shutdown_all(&self) {
        let drained: Vec<_> = self.inner.lock().await.drain().map(|(_, v)| v).collect();
        for sup in drained {
            sup.shutdown().await;
        }
    }
}

#[cfg(test)]
mod vault_key_tests {
    use super::{parse_listening_addr, resolve_or_create_vault_key};

    #[test]
    fn parses_kageha_listening_address_from_output() {
        assert_eq!(
            parse_listening_addr("Rust chat service listening on 127.0.0.1:60207"),
            Some("http://127.0.0.1:60207".into())
        );
        assert_eq!(
            parse_listening_addr("Listening on http://127.0.0.1:8787."),
            Some("http://127.0.0.1:8787".into())
        );
        assert_eq!(parse_listening_addr("starting up..."), None);
        assert_eq!(parse_listening_addr("listening on not-a-port"), None);
    }

    #[test]
    fn creates_32_byte_private_vault_key_for_fresh_install_and_preserves_legacy_keychain_vault() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("kageha-state");
        std::fs::create_dir_all(&state).unwrap();

        // Fresh install creates 32-byte 0600 vault.key
        let created = resolve_or_create_vault_key(dir.path(), &state)
            .unwrap()
            .expect("vault.key path");
        let bytes1 = std::fs::read(&created).unwrap();
        assert_eq!(bytes1.len(), 32);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&created).unwrap().permissions().mode() & 0o077, 0);
        }
        // Re-running reuses the exact same key
        let reused = resolve_or_create_vault_key(dir.path(), &state).unwrap().unwrap();
        assert_eq!(std::fs::read(&reused).unwrap(), bytes1);

        // Legacy vault.sqlite without vault.key stays on Keychain safely
        let legacy_dir = tempfile::tempdir().unwrap();
        let legacy_state = legacy_dir.path().join("kageha-state");
        let creds = legacy_state.join("credentials");
        std::fs::create_dir_all(&creds).unwrap();
        std::fs::write(creds.join("vault.sqlite"), b"placeholder").unwrap();
        assert!(resolve_or_create_vault_key(legacy_dir.path(), &legacy_state).unwrap().is_none());
    }
}

fn is_media_model_attachment(attachment: &Value) -> bool {
    let Some(path) = attachment
        .as_str()
        .or_else(|| attachment["path"].as_str())
        .or_else(|| attachment["name"].as_str())
    else {
        return false;
    };
    let clean = path.split(['?', '#']).next().unwrap_or(path);
    let lower = clean.trim().to_ascii_lowercase();
    [
        ".png", ".jpg", ".jpeg", ".webp", ".gif", ".heic", ".bmp",
        ".mp3", ".wav", ".m4a", ".ogg",
        ".mp4", ".mov", ".webm",
        ".pdf",
    ]
    .iter()
    .any(|ext| lower.ends_with(ext))
}

fn http_error_message(label: &str, status: StatusCode, parsed: &Value, text: &str) -> String {
    let snippet = error_snippet(parsed, text, "");
    if snippet.is_empty() {
        format!("{label} HTTP {status}")
    } else if parsed["error"].as_str().filter(|s| !s.trim().is_empty()).is_some() {
        snippet
    } else {
        format!("{label} HTTP {status}: {snippet}")
    }
}

fn error_snippet(v: &Value, raw_text: &str, fallback: &str) -> String {
    if let Some(err) = v["error"].as_str().filter(|s| !s.trim().is_empty()) {
        return err.to_string();
    }
    let trimmed = raw_text.trim();
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.chars().take(200).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_chat_payload_uses_media_model_only_for_media_attachments() {
        let models = vec!["claude-sonnet".to_string()];
        let media_model = Some("gpt-4o-vision");

        let png_payload = KagehaClient::build_chat_payload(
            "sess_1",
            "cr_1",
            "look at this",
            &models,
            media_model,
            &[json!({"path": "uploads/chart.png"})],
            None,
        );
        assert_eq!(png_payload["model"], "gpt-4o-vision");

        for text_file in [
            "uploads/budget.csv",
            "uploads/notes.txt",
            "uploads/data.json",
            "uploads/event.ics",
            "uploads/main.rs",
            "uploads/readme.md",
        ] {
            let p = KagehaClient::build_chat_payload(
                "sess_1",
                "cr_2",
                "summarize",
                &models,
                media_model,
                &[json!({"path": text_file})],
                None,
            );
            assert_eq!(
                p["model"], "claude-sonnet",
                "{text_file} should keep primary channel model"
            );
        }
    }

    #[tokio::test]
    async fn send_chat_payload_preserves_non_json_502_error_body() {
        use axum::{http::StatusCode, routing::post, Router};

        let app = Router::new().route(
            "/api/chat/stream",
            post(|| async {
                (
                    StatusCode::BAD_GATEWAY,
                    "<html>502 Bad Gateway from upstream proxy</html>",
                )
            }),
        );
        let addr = crate::integration_tests::spawn_router(app).await;

        let client = KagehaClient::new(format!("http://{addr}"), "tok");
        let outcome = client.send_chat_payload(&json!({"session_id": "s1"})).await;
        match outcome {
            SendChatOutcome::HttpError { status, message } => {
                assert_eq!(status, 502);
                assert!(
                    message.contains("502 Bad Gateway from upstream proxy"),
                    "expected snippet in error message, got: {message}"
                );
            }
            other => panic!("expected HttpError, got: {other:?}"),
        }
    }
}
