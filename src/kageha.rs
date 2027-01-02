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
pub(crate) enum NotificationDisposition { Valid, Superseded, Expired, Unknown }

#[derive(Debug, Clone)]
pub struct KagehaClient {
    base_url: String,
    token: String,
    http: reqwest::Client,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct KagehaCapabilities {
    pub request_lookup: bool, pub replay_protection: bool, pub saved_turns: bool, pub chat_resume: bool,
    pub structured_conflicts: bool, pub approval_cas: bool, pub responsibilities: bool, pub monitoring: bool,
    pub standing_grants: bool, pub disclosure_scoping: bool, pub skill_learning: bool, pub managed_allowance: bool,
    pub provider_boundary_allowance: bool, pub allowance_resume: bool, pub voice_delegation: bool,
    pub voice_media_streams: bool, pub carrier_verified_takeover: bool, pub task_plan_live: bool,
    pub continuity_etag: bool, pub monitoring_honest_status: bool, pub schedule_run_existing: bool,
    pub web_diff_monitoring: bool, pub scoped_approvals: bool, pub reasoning_effort: bool,
    pub mcp_oauth_paste_back: bool, pub calendar_write_opt_in: bool, pub activity_ledger: bool,
    pub schedule_time_unit: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct BrowserSessionState {
    pub connected: bool, pub tabs: Vec<String>, pub has_manual_handoff: bool, pub handoff_reason: Option<String>,
}
impl BrowserSessionState {
    pub fn is_viewable(&self) -> bool { self.connected || !self.tabs.is_empty() || self.has_manual_handoff }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompatibilityReport {
    pub recovery_compatible: bool, pub missing_required: Vec<String>, pub upgrade_guidance: Vec<String>,
}

impl KagehaCapabilities {
    #[cfg(test)]
    pub const REQUIRED_CAPABILITIES: &'static [&'static str] = crate::manifest::MANIFEST_REQUIRED_CAPABILITIES;
    #[cfg(test)]
    pub const OPTIONAL_CAPABILITIES: &'static [&'static str] = crate::manifest::MANIFEST_OPTIONAL_CAPABILITY_NAMES;

    fn required_guidance(name: &str) -> &'static str {
        match name {
            "request_lookup" => "Upgrade Kageha for crash-safe request lookup before replay.",
            "replay_protection" => "Upgrade Kageha for salted idempotent chat replay protection.",
            "saved_turns" => "Upgrade Kageha for saved-turn recovery after disconnects.",
            "structured_conflicts" => "Upgrade Kageha for structured conflict codes on concurrent turns.",
            "approval_cas" => "Upgrade Kageha for revision-safe approval compare-and-swap (expected_revision).",
            _ => "Upgrade Kageha to satisfy required recovery capabilities.",
        }
    }

    pub fn evaluate_compatibility(&self) -> CompatibilityReport {
        let flags = serde_json::to_value(self).unwrap_or(Value::Null);
        let has_capability = |name: &str| flags[name] == true;
        let mut missing_required = Vec::new();
        let mut upgrade_guidance = Vec::new();
        for &name in crate::manifest::MANIFEST_REQUIRED_CAPABILITIES {
            if !has_capability(name) {
                missing_required.push(name.to_string());
                upgrade_guidance.push(format!("[required:{name}] {}", Self::required_guidance(name)));
            }
        }
        for &(name, hint) in crate::manifest::MANIFEST_OPTIONAL_CAPABILITIES {
            if !has_capability(name) {
                upgrade_guidance.push(format!("[optional:{name}] {hint}"));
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
    pub approval_id: &'a str, pub session_id: &'a str, pub approved: bool,
    pub expected_revision: i64, pub scope: &'a str, pub expected_input_digest: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub enum ApprovalOutcome {
    Decided { effective_scope: String, receipt: Value },
    MalformedScope,
    Conflict { message: String },
    Rejected { message: String },
}

#[derive(Debug, Clone)]
pub enum SendChatOutcome {
    Accepted {
        turn_id: Option<String>,
        after_sequence: Option<i64>,
        answer: Option<String>,
        result_status: Option<String>,
        unconfirmed_action: Option<String>,
        failure_cause: Option<String>,
    },
    Conflict { code: String, message: String, pre_effect: Option<String> },
    TransportError(String),
    HttpError { status: u16, message: String },
}

#[derive(Debug, Clone)]
pub enum RequestLookupOutcome {
    Found(Value),
    RequestNotFound { session_exists: Option<bool>, session_erased: bool },
    SessionNotFound,
    EndpointMissing,
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecideResponse {
    #[serde(default)] pub ok: bool,
    #[serde(default)] pub status: String,
    pub value: Option<Value>,
}
impl DecideResponse { pub fn is_ok(&self) -> bool { self.ok || self.status == "ok" } }

fn shared_http() -> &'static reqwest::Client {
    static POOL: OnceLock<reqwest::Client> = OnceLock::new();
    POOL.get_or_init(|| reqwest::Client::builder().timeout(Duration::from_secs(45)).redirect(reqwest::redirect::Policy::none()).build().expect("reqwest client"))
}

#[derive(Debug, Clone, Serialize)]
pub struct ProviderReadiness {
    pub runtime_state: String, pub reachable: bool, pub error: Option<String>,
    pub vault_state: &'static str, pub chat_state: &'static str, pub default_model: Option<String>,
    pub ready_count: Option<usize>, pub vision_ready: bool,
    pub supported_reasoning_efforts: Vec<String>, pub next_action: &'static str,
}

impl ProviderReadiness {
    fn unavailable(runtime_state: impl Into<String>, error: Option<String>, next_action: &'static str) -> Self {
        Self {
            runtime_state: runtime_state.into(), reachable: false, error, vault_state: "unknown",
            chat_state: "unavailable", default_model: None, ready_count: None, vision_ready: false,
            supported_reasoning_efforts: Vec::new(), next_action,
        }
    }
}

pub(crate) fn extract_supported_reasoning_efforts(models: &[Value], default_model: Option<&str>) -> Vec<String> {
    let Some(def_id) = default_model.map(str::trim).filter(|s| !s.is_empty()) else { return Vec::new() };
    let Some(arr) = models.iter().find(|m| m["id"].as_str() == Some(def_id))
        .and_then(|e| e.get("supported_reasoning_efforts").or_else(|| e.get("reasoning_efforts"))).and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for low in arr.iter().filter_map(|v| v.as_str().map(|s| s.trim().to_ascii_lowercase())) {
        if matches!(low.as_str(), "low" | "medium" | "high" | "xhigh") && !out.contains(&low) { out.push(low); }
    }
    out
}

/// Shared helper returning the first non-empty trimmed string value across `keys`.
pub(crate) fn first_str<'a>(val: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|k| val.get(*k).and_then(Value::as_str).filter(|s| !s.trim().is_empty()))
}

/// Shared helper extracting human-readable negative/unconfirmed evidence from string, bool, object, or array shapes.
pub(crate) fn extract_evidence_note(val: &Value) -> Option<String> {
    match val {
        Value::Bool(true) => Some("an external action could not be confirmed".into()),
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Object(map) => first_str(val, &["cause", "summary", "reason", "message", "detail", "action", "error", "code"])
            .map(str::to_string)
            .or_else(|| {
                map.values()
                    .any(|v| !v.is_null() && v != &Value::Bool(false) && v.as_str().is_none_or(|s| !s.trim().is_empty()))
                    .then(|| "an external action could not be confirmed".into())
            }),
        Value::Array(arr) if !arr.is_empty() => arr
            .first()
            .and_then(extract_evidence_note)
            .or_else(|| Some("one or more external actions could not be confirmed".into())),
        _ => None,
    }
}

impl KagehaClient {
    pub fn for_tenant(cfg: &crate::config::Config, tenant: &crate::db::Tenant) -> Self {
        let (url, token, _) = crate::db::effective_kageha(cfg, tenant);
        Self::new(url, token)
    }

    pub fn new(base_url: impl Into<String>, token: impl Into<String>) -> Self {
        Self { base_url: base_url.into().trim_end_matches('/').to_string(), token: token.into(), http: shared_http().clone() }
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

    async fn checked_json(&self, req: reqwest::RequestBuilder, label: &str, fallback_err: &str) -> Result<(u16, Value), String> {
        let (status, text, parsed) = self.exec_json(req, label).await?;
        let body = if status.is_success() || parsed.as_object().is_some_and(|m| !m.is_empty()) {
            parsed
        } else {
            json!({ "ok": false, "error": error_snippet(&parsed, &text, fallback_err) })
        };
        Ok((status.as_u16(), body))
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

    async fn request_json_object_strict(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        timeout_secs: Option<u64>,
        label: &str,
        malformed_err: &str,
    ) -> Result<Value, String> {
        let mut req = self.req(method, path, timeout_secs);
        if let Some(b) = body {
            req = req.json(b);
        }
        let res = req.send().await.map_err(|e| format!("{label} failed: {e}"))?;
        let status = res.status();
        let text = res.text().await.map_err(|e| format!("{label} unreadable body: {e}"))?;
        let parsed_res = serde_json::from_str::<Value>(&text);
        if !status.is_success() {
            let parsed = parsed_res.unwrap_or(Value::Null);
            return Err(http_error_message(label, status, &parsed, &text));
        }
        let val = parsed_res.map_err(|_| malformed_err.to_string())?;
        if !val.is_object() {
            return Err(malformed_err.to_string());
        }
        Ok(val)
    }

    async fn post_json_strict(&self, path: &str, body: &Value, label: &str) -> Result<Value, String> {
        let val = self
            .request_json_object_strict(
                Method::POST, path, Some(body), None, label, &format!("{label}: malformed JSON object acknowledgement"),
            )
            .await?;
        if !val["error"].is_null() {
            let err = val["error"].as_str().unwrap_or("request rejected");
            return Err(format!("{label}: {err}"));
        }
        Ok(val)
    }

    async fn post_ok(&self, path: &str, body: &Value, label: &str) -> Result<(), String> {
        let v = self.send_json(Method::POST, path, Some(body), None, label).await?;
        if v["ok"].as_bool() == Some(false) {
            let err = v["error"].as_str().or_else(|| v["message"].as_str()).unwrap_or("request rejected");
            return Err(format!("{label}: {err}"));
        }
        Ok(())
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
            return ProviderReadiness::unavailable(if unconfigured_state.is_empty() { "unconfigured" } else { unconfigured_state }, startup_err, "setup_runtime");
        }
        match self.probe_provider_setup(secs).await {
            Err(e) => {
                if self.health_check_timeout(secs.clamp(1, 3)).await.is_ok() {
                    ProviderReadiness {
                        runtime_state: "reachable".into(), reachable: true, error: Some(e), vault_state: "unknown",
                        chat_state: "unknown", default_model: None, ready_count: None, vision_ready: false,
                        supported_reasoning_efforts: Vec::new(), next_action: "unknown",
                    }
                } else {
                    ProviderReadiness::unavailable("unreachable", Some(e), "check_runtime")
                }
            }
            Ok((401 | 403, val)) => ProviderReadiness::unavailable(
                "auth_rejected", Some(val["error"].as_str().unwrap_or("Kageha rejected bearer token").into()), "update_runtime_credentials",
            ),
            Ok((404, _)) => match self.health_check_timeout(secs).await {
                Err(e) => ProviderReadiness::unavailable("unreachable", Some(e), "check_runtime"),
                Ok(_) => {
                    if let Ok(m) = self.list_models().await {
                        if let Some(arr) = m["all"].as_array() {
                            let ready: Vec<&Value> = arr.iter().filter(|x| x["ready"] == true).collect();
                            let default_model = m["default"].as_str().filter(|s| !s.trim().is_empty()).map(str::to_string);
                            let vision_ready = ready.iter().any(|x| x["capabilities"].as_array().is_some_and(|c| c.iter().any(|v| v.as_str() == Some("vision"))));
                            let supported_reasoning_efforts = extract_supported_reasoning_efforts(arr, default_model.as_deref());
                            let (chat_state, next_action) = if ready.is_empty() { ("needs_model", "configure_model") } else { ("ready", "ready") };
                            return ProviderReadiness {
                                runtime_state: "reachable".into(), reachable: true, error: None, vault_state: "unknown",
                                chat_state, default_model, ready_count: Some(ready.len()), vision_ready, supported_reasoning_efforts, next_action,
                            };
                        }
                    }
                    ProviderReadiness {
                        runtime_state: "reachable".into(), reachable: true, error: None, vault_state: "unknown",
                        chat_state: "unknown", default_model: None, ready_count: None, vision_ready: false,
                        supported_reasoning_efforts: Vec::new(), next_action: "unknown",
                    }
                }
            },
            Ok((status, val)) if status >= 400 => ProviderReadiness::unavailable(
                "unreachable", Some(val["error"].as_str().map(str::to_string).unwrap_or_else(|| format!("Kageha returned HTTP {status}"))), "check_runtime",
            ),
            Ok((_, val)) => {
                let locked = val["credentials"]["locked"].as_bool().unwrap_or(false);
                let vault_state = if locked { "locked" } else { "unlocked" };
                let default_model = val["default_model"].as_str().filter(|s| !s.trim().is_empty())
                    .or_else(|| val["roles"]["default"].as_str().filter(|s| !s.trim().is_empty())).map(str::to_string);
                let Some(arr) = val["models"].as_array() else {
                    return ProviderReadiness {
                        runtime_state: "reachable".into(), reachable: true, error: None, vault_state,
                        chat_state: if locked { "vault_locked" } else { "unknown" }, default_model, ready_count: None,
                        vision_ready: false, supported_reasoning_efforts: Vec::new(),
                        next_action: if locked { "unlock_vault" } else { "unknown" },
                    };
                };
                let ready: Vec<&Value> = arr.iter().filter(|m| m["ready"] == true).collect();
                let vision_ready = ready.iter().any(|m| m["capabilities"].as_array().is_some_and(|c| c.iter().any(|v| v.as_str() == Some("vision"))));
                let (chat_state, next_action) = if locked { ("vault_locked", "unlock_vault") }
                    else if ready.is_empty() { ("needs_model", "configure_model") }
                    else if default_model.as_deref().is_some_and(|d| !ready.iter().any(|m| m["id"].as_str() == Some(d))) { ("needs_default", "choose_model") }
                    else { ("ready", "ready") };
                let mut supported_reasoning_efforts = extract_supported_reasoning_efforts(arr, default_model.as_deref());
                if supported_reasoning_efforts.is_empty() && chat_state == "ready" {
                    if let Ok(m) = self.get_json("/api/models", secs.clamp(1, 4)).await {
                        let eff_def = default_model.as_deref().or_else(|| m["default"].as_str().filter(|s| !s.trim().is_empty()));
                        if let Some(all) = m["all"].as_array().or_else(|| m["models"].as_array()) {
                            supported_reasoning_efforts = extract_supported_reasoning_efforts(all, eff_def);
                        }
                    }
                }
                ProviderReadiness {
                    runtime_state: "reachable".into(), reachable: true, error: None, vault_state, chat_state,
                    default_model, ready_count: Some(ready.len()), vision_ready, supported_reasoning_efforts, next_action,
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

    fn permission_rank(p: &str) -> Option<u8> {
        match p.trim().to_ascii_lowercase().as_str() {
            "ask" => Some(0),
            "auto_review" | "session" | "auto" => Some(1),
            "full" => Some(2),
            _ => None,
        }
    }

    fn verify_restrictive_field(op: &str, val: &Value, key: &str, req_rank: u8, requested: &str, required: bool) -> Result<(), String> {
        match val.get(key).filter(|v| !v.is_null()) {
            None if required => Err(format!("{op}: missing string {key} in restrictive permission receipt")),
            None => Ok(()),
            Some(v) => {
                let Some(s) = v.as_str() else {
                    return Err(format!("{op}: non-string {key} in receipt"));
                };
                if Self::permission_rank(s).is_none_or(|r| r > req_rank) {
                    return Err(format!("{op}: {key} '{s}' is broader than requested '{requested}'"));
                }
                Ok(())
            }
        }
    }

    pub async fn set_session_permissions(&self, session_id: &str, profile: &str) -> Result<(), String> {
        let mut body = json!({ "session_id": session_id, "profile": profile });
        if profile == "full" { body["confirm_full"] = json!(true); }
        let val = self.post_json_strict("/api/permissions", &body, "set_session_permissions").await?;
        if val["ok"].as_bool() != Some(true) {
            return Err(format!("set_session_permissions: {}", val["message"].as_str().unwrap_or("missing positive permission acknowledgement")));
        }
        let req_rank = Self::permission_rank(profile)
            .ok_or_else(|| format!("set_session_permissions: unknown requested profile '{profile}'"))?;
        if profile != "full" {
            Self::verify_restrictive_field("set_session_permissions", &val, "effective_profile", req_rank, profile, true)?;
            if val["session_id"].as_str() != Some(session_id) {
                return Err(format!("set_session_permissions: receipt session_id {:?} did not match '{session_id}'", val["session_id"]));
            }
        } else if let Some(eff_v) = val.get("effective_profile").filter(|v| !v.is_null()) {
            if eff_v.as_str().and_then(Self::permission_rank).is_none() {
                return Err("set_session_permissions: invalid effective_profile in receipt".into());
            }
        }
        Ok(())
    }

    pub async fn set_global_permissions(&self, autonomy: &str) -> Result<(), String> {
        let mode = match autonomy.trim().to_ascii_lowercase().as_str() {
            "full" => "full",
            "auto_review" | "session" | "auto" => "session",
            _ => "ask",
        };
        let val = self.post_json_strict("/api/permissions", &json!({ "mode": mode }), "set_global_permissions").await?;
        if val["ok"].as_bool() != Some(true) {
            return Err(format!("set_global_permissions: {}", val["message"].as_str().unwrap_or("missing positive global permission acknowledgement")));
        }
        if mode != "full" {
            let req_rank = Self::permission_rank(mode).unwrap_or(0);
            Self::verify_restrictive_field("set_global_permissions", &val, "scope", req_rank, mode, true)?;
            Self::verify_restrictive_field("set_global_permissions", &val, "effective_profile", req_rank, mode, false)?;
        }
        Ok(())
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
            if v["ok"].as_bool() == Some(false) {
                return SendChatOutcome::HttpError {
                    status: status.as_u16(),
                    message: error_snippet(&v, &text, "Kageha rejected chat request"),
                };
            }
            let pick = |keys: &[&str]| {
                keys.iter()
                    .find_map(|k| v[k].as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            };
            let turn_id = pick(&["turn_id", "id"]);
            let answer = pick(&["answer", "reply"]);
            if turn_id.is_none() && answer.is_none() {
                return SendChatOutcome::TransportError(
                    "Kageha returned HTTP 200 without turn_id or answer".into(),
                );
            }
            let is_neg_status = |s: &str| {
                matches!(
                    s.to_ascii_lowercase().as_str(),
                    "failed" | "error" | "cancelled" | "interrupted" | "partial"
                        | "unverified" | "unconfirmed" | "blocked" | "rejected" | "denied"
                )
            };
            let neg_status = match v.get("status") {
                Some(Value::String(s)) => {
                    let st = s.trim().to_ascii_lowercase();
                    is_neg_status(&st).then_some(st)
                }
                Some(Value::Null) | None => None,
                Some(_) => Some("unconfirmed".to_string()),
            };
            let res_status = match v.get("result_status") {
                Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_ascii_lowercase()),
                Some(Value::String(_)) | Some(Value::Null) | None => None,
                Some(_) => Some("unconfirmed".to_string()),
            };
            // Let a negative or malformed `status` override ANY `result_status` that is not itself terminal negative
            // (so transient `waiting_for_unlock` never erases `status: "failed"`).
            let result_status = match (res_status, neg_status) {
                (Some(rs), Some(ns)) if !is_neg_status(&rs) => Some(ns),
                (Some(rs), _) => Some(rs),
                (None, ns) => ns,
            };
            return SendChatOutcome::Accepted {
                turn_id,
                after_sequence: v["after_sequence"].as_i64(),
                answer,
                result_status,
                unconfirmed_action: extract_evidence_note(&v["unconfirmed_action"]),
                failure_cause: extract_evidence_note(&v["failure_cause"])
                    .or_else(|| extract_evidence_note(&v["failure"]))
                    .or_else(|| extract_evidence_note(&v["error"])),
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
        let res = match self.req(Method::GET, &path, Some(10)).send().await {
            Ok(r) => r,
            Err(_) => return RequestLookupOutcome::Unavailable,
        };
        let status = res.status();
        let Ok(text) = res.text().await else {
            return RequestLookupOutcome::Unavailable;
        };
        if status.is_success() {
            let Ok(v) = serde_json::from_str::<Value>(&text) else {
                return RequestLookupOutcome::Unavailable;
            };
            let has_valid_receipt = v.get("receipt")
                .and_then(Value::as_object)
                .and_then(|r| r.get("state"))
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
            if !has_valid_receipt {
                return RequestLookupOutcome::Unavailable;
            }
            // Preserve enclosing `ok: false` inside `Found(v)` so receipt classifiers reject contradictory envelopes.
            return RequestLookupOutcome::Found(v);
        }
        let v = serde_json::from_str::<Value>(&text).unwrap_or_else(|_| json!({}));
        if status.as_u16() == 404 {
            let code = v["code"].as_str().unwrap_or("");
            if code == "session_not_found" {
                return RequestLookupOutcome::SessionNotFound;
            }
            if code == "request_not_found" || v["error"].as_str() == Some("Request not found") {
                return RequestLookupOutcome::RequestNotFound {
                    session_exists: v["session_exists"].as_bool(),
                    session_erased: v["session_erased"].as_bool().unwrap_or(false),
                };
            }
            return RequestLookupOutcome::EndpointMissing;
        }
        RequestLookupOutcome::Unavailable
    }

    pub async fn get_saved_turn(&self, session_id: &str, turn_id: &str) -> Option<Value> {
        let path = format!("/api/sessions/{session_id}/turns/{turn_id}");
        let (status, _, v) = self.exec_json(self.req(Method::GET, &path, Some(15)), "saved turn lookup").await.ok()?;
        status.is_success().then_some(v)
    }

    pub async fn poll_events(&self, session_id: &str, turn_id: Option<&str>, after: i64, limit: usize) -> Result<Value, String> {
        let mut path = format!("/api/sessions/{session_id}/events?after={after}&limit={limit}&include_live=decisions");
        if let Some(turn) = turn_id {
            path.push_str("&turn_id=");
            path.push_str(turn);
        }
        let val = self.request_json_object_strict(Method::GET, &path, None, None, "poll_events", "Malformed Kageha events response").await?;
        let valid = val.get("events").is_some_and(Value::is_array)
            || val.get("live").is_some_and(Value::is_object)
            || val.get("turn").is_some_and(Value::is_object);
        if !valid {
            return Err("Malformed Kageha events envelope".into());
        }
        Ok(val)
    }

    pub async fn cancel_chat(&self, session_id: &str) -> Result<(), String> {
        let body = json!({ "session_id": session_id });
        let receipt = self.send_json(Method::POST, "/api/chat/cancel", Some(&body), None, "cancel_chat").await?;
        let ok = receipt["ok"].as_bool();
        let success = receipt["success"].as_bool();
        let cancelled = receipt["cancelled"].as_bool().or_else(|| receipt["canceled"].as_bool());
        let superseded = receipt["superseded"].as_bool();
        if ok == Some(false) || success == Some(false) || !receipt["error"].is_null() {
            return Err("Kageha did not confirm cancellation".into());
        }
        // Real kageha-loop returns `{"ok": true, "cancelled": false, "superseded": true}` when
        // stopping/pausing an idle session; reject `cancelled: false` unless `superseded: true` also holds.
        let confirmed = match cancelled {
            Some(true) => true,
            Some(false) => superseded == Some(true) && (ok == Some(true) || success == Some(true)),
            None => ok == Some(true) || success == Some(true),
        };
        if confirmed {
            Ok(())
        } else {
            Err("Kageha did not confirm cancellation".into())
        }
    }

    pub async fn submit_approval(&self, sub: &ApprovalSubmission<'_>) -> Result<ApprovalOutcome, String> {
        let mut payload = json!({
            "approval_id": sub.approval_id, "session_id": sub.session_id,
            "approved": sub.approved, "expected_revision": sub.expected_revision, "scope": sub.scope,
        });
        if let Some(digest) = sub.expected_input_digest.filter(|s| !s.trim().is_empty()) {
            payload["expected_input_digest"] = json!(digest);
        }
        let (status, text, parsed) = self
            .exec_json(self.req(Method::POST, "/api/approvals", None).json(&payload), "submit_approval").await?;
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
            // Never fall back from an explicit null or malformed `effective_scope` to echoed `scope`.
            let raw_scope = match parsed.get("effective_scope") {
                Some(v) => v.as_str(),
                None => parsed.get("scope").and_then(Value::as_str),
            };
            let Some(effective_scope) = raw_scope
                .map(str::trim)
                .filter(|s| matches!(*s, "once" | "session" | "full"))
                .map(str::to_string)
            else {
                // Typed outcome so callers know Kageha already decided the approval without matching error text.
                return Ok(ApprovalOutcome::MalformedScope);
            };
            return Ok(ApprovalOutcome::Decided { effective_scope, receipt: parsed });
        }
        let (code, message) = (status.as_u16(), error_snippet(&parsed, &text, "Approval conflict"));
        if matches!(code, 409 | 410) || parsed["conflict"] == true { return Ok(ApprovalOutcome::Conflict { message }); }
        if code == 400 { return Ok(ApprovalOutcome::Rejected { message }); }
        Err(http_error_message("submit_approval", status, &parsed, &text))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn answer_question_with_request_id(
        &self,
        session_id: &str,
        question_id: &str,
        answer: Option<&str>,
        answers: Option<&Value>,
        skip: bool,
        use_custom: bool,
        client_request_id: Option<&str>,
    ) -> Result<Value, String> {
        let mut payload = if skip {
            json!({ "skip": true })
        } else if let Some(structured) = answers.filter(|v| v.is_object()) {
            json!({ "answer": answer.unwrap_or(""), "answers": structured })
        } else if use_custom {
            json!({ "answer": answer.unwrap_or(""), "custom": true })
        } else {
            json!({ "answer": answer.unwrap_or("") })
        };
        if let Some(cid) = client_request_id.map(str::trim).filter(|s| !s.is_empty()) {
            payload["client_request_id"] = json!(cid);
        }
        let val = self.post_json_strict(&format!("/api/sessions/{session_id}/questions/{question_id}"), &payload, "answer_question").await?;
        if val["ok"].as_bool() != Some(true) {
            let msg = val["message"].as_str().unwrap_or("Kageha did not confirm question answer");
            return Err(format!("answer_question: {msg}"));
        }
        Ok(val)
    }

    pub async fn upload_session_file(&self, session_id: &str, filename: &str, mime: &str, bytes: Vec<u8>) -> Result<String, String> {
        let safe_mime = mime.split(';').next().unwrap_or("").trim();
        let valid_mime = if !safe_mime.is_empty() && reqwest::multipart::Part::bytes(Vec::new()).mime_str(safe_mime).is_ok() {
            safe_mime
        } else {
            "application/octet-stream"
        };
        let part = reqwest::multipart::Part::bytes(bytes)
            .file_name(filename.to_string())
            .mime_str(valid_mime)
            .map_err(|e| format!("upload_session_file: invalid multipart content-type ({e})"))?;
        let req = self
            .req(Method::POST, &format!("/api/sessions/{session_id}/upload"), None)
            .multipart(reqwest::multipart::Form::new().part("file", part));
        let (status, text, body) = self.exec_json(req, "upload_session_file").await?;
        if !status.is_success() {
            return Err(http_error_message("upload_session_file", status, &body, &text));
        }
        if body["ok"].as_bool() == Some(false) || !body["error"].is_null() {
            return Err(http_error_message("upload_session_file", status, &body, &text));
        }
        body["path"]
            .as_str()
            .or_else(|| body["file"]["path"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| "Missing non-empty path in Kageha upload response".into())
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

    fn has_negative_profile_envelope(obj: &serde_json::Map<String, Value>, strict_status: bool) -> bool {
        let status_lower = obj.get("status").and_then(Value::as_str).map(|s| s.trim().to_ascii_lowercase());
        let bad_status = if strict_status {
            obj.get("status").is_some_and(|v| !v.is_null())
                && !status_lower.as_deref().is_some_and(|s| matches!(s, "ok" | "saved" | "updated" | "success" | "completed"))
        } else {
            status_lower.as_deref().is_some_and(|s| matches!(s, "failed" | "error" | "rejected" | "denied" | "invalid" | "unavailable"))
        };
        obj.get("ok") == Some(&Value::Bool(false))
            || obj.get("success") == Some(&Value::Bool(false))
            || obj.get("saved") == Some(&Value::Bool(false))
            || obj.get("updated") == Some(&Value::Bool(false))
            || bad_status
            || obj.get("error").is_some_and(|e| !e.is_null())
    }

    /// Validates that a nested/flat owner-profile object contains at least one recognized Kageha
    /// profile field (or integer `revision`) and that recognized fields have valid JSON types
    /// (preventing e.g. `{"name": {}}` from crashing UI `.trim()` or unknown metadata like
    /// `{"message": "unavailable"}` from impersonating a saved profile).
    fn validate_profile_object(pobj: &serde_json::Map<String, Value>) -> bool {
        if pobj.is_empty() { return false; }
        let mut has_recognized = false;
        for (k, v) in pobj {
            if v.is_null() { continue; }
            match k.as_str() {
                "revision" => {
                    if v.as_i64().is_none() { return false; }
                    has_recognized = true;
                }
                "name" | "timezone" | "communication" | "notes" => {
                    if !v.is_string() { return false; }
                    has_recognized = true;
                }
                "preferences" | "private_facts" => {
                    if !(v.is_object() || v.is_array() || v.is_string()) { return false; }
                    has_recognized = true;
                }
                "contacts" => {
                    if !(v.is_array() || v.is_string()) { return false; }
                    has_recognized = true;
                }
                _ => {}
            }
        }
        has_recognized
    }

    pub fn validate_profile_get_envelope(val: &Value) -> Result<(), String> {
        let Some(obj) = val.as_object() else {
            return Err("Malformed owner profile response from Kageha".into());
        };
        if Self::has_negative_profile_envelope(obj, false) {
            return Err("Malformed owner profile response from Kageha".into());
        }
        if let Some(prof) = obj.get("profile") {
            if !prof.is_null() {
                let Some(pobj) = prof.as_object() else {
                    return Err("Malformed owner profile response from Kageha".into());
                };
                if Self::has_negative_profile_envelope(pobj, false) || !Self::validate_profile_object(pobj) {
                    return Err("Malformed owner profile response from Kageha".into());
                }
            }
        } else if !Self::validate_profile_object(obj) {
            return Err("Malformed owner profile response from Kageha".into());
        }
        if let Some(rev) = obj.get("revision").filter(|v| !v.is_null()) {
            if rev.as_i64().is_none() {
                return Err("Malformed owner profile response from Kageha".into());
            }
        }
        Ok(())
    }

    pub fn validate_profile_put_receipt(val: &Value, expected_next_rev: Option<i64>) -> Result<(), String> {
        let Some(obj) = val.as_object() else {
            return Err("Kageha did not confirm owner profile save".into());
        };
        if obj.is_empty() || Self::has_negative_profile_envelope(obj, true) {
            return Err("Kageha did not confirm owner profile save".into());
        }
        let mut nested_profile_confirms = false;
        if let Some(prof) = obj.get("profile") {
            let Some(pobj) = prof.as_object() else {
                return Err("Kageha did not confirm owner profile save".into());
            };
            if Self::has_negative_profile_envelope(pobj, true) || !Self::validate_profile_object(pobj) {
                return Err("Kageha did not confirm owner profile save".into());
            }
            nested_profile_confirms = true;
        }
        let parse_checked_rev = |rv: Option<&Value>| -> Result<Option<i64>, String> {
            let Some(v) = rv.filter(|v| !v.is_null()) else { return Ok(None); };
            let Some(n) = v.as_i64() else {
                return Err("Kageha did not confirm owner profile save".into());
            };
            if expected_next_rev.is_some_and(|exp| n < exp) {
                return Err("Kageha returned a stale owner profile revision after save".into());
            }
            Ok(Some(n))
        };
        let outer_rev = parse_checked_rev(obj.get("revision"))?;
        let inner_rev = parse_checked_rev(obj.get("profile").and_then(|p| p.get("revision")))?;
        if let (Some(o), Some(i)) = (outer_rev, inner_rev) {
            if o != i {
                return Err("Kageha returned contradictory owner profile revisions after save".into());
            }
        }
        let status_lower = obj.get("status").and_then(Value::as_str).map(|s| s.trim().to_ascii_lowercase());
        let positive_status = status_lower.as_deref().is_some_and(|s| matches!(s, "ok" | "saved" | "updated" | "success" | "completed"));
        let confirmed = obj.get("ok") == Some(&Value::Bool(true))
            || obj.get("success") == Some(&Value::Bool(true))
            || obj.get("saved") == Some(&Value::Bool(true))
            || obj.get("updated") == Some(&Value::Bool(true))
            || positive_status
            || nested_profile_confirms;
        if !confirmed {
            return Err("Kageha did not confirm owner profile save".into());
        }
        Ok(())
    }

    pub async fn get_owner_profile(&self) -> Result<Value, String> {
        let val = self.request_json_object_strict(
            Method::GET, "/api/owner-profile", None, Some(45), "get_owner_profile",
            "Malformed owner profile response from Kageha",
        ).await?;
        Self::validate_profile_get_envelope(&val)?;
        Ok(val)
    }

    pub async fn put_owner_profile(&self, profile: &Value) -> Result<Value, String> {
        let expected_next_rev = profile.get("revision").and_then(Value::as_i64);
        let val = self.request_json_object_strict(
            Method::PUT, "/api/owner-profile", Some(profile), None, "put_owner_profile",
            "Kageha did not confirm owner profile save",
        ).await?;
        Self::validate_profile_put_receipt(&val, expected_next_rev)?;
        Ok(val)
    }
    pub async fn delete_owner_profile(&self) -> Result<(), String> {
        let val = self.request_json_object_strict(
            Method::DELETE, "/api/owner-profile", None, None, "delete_owner_profile",
            "Kageha did not confirm owner profile deletion",
        ).await?;
        let Some(obj) = val.as_object() else {
            return Err("Kageha did not confirm owner profile deletion".into());
        };
        if Self::has_negative_profile_envelope(obj, true) || obj.get("deleted") != Some(&Value::Bool(true)) {
            return Err("Kageha did not confirm owner profile deletion (deleted!=true)".into());
        }
        Ok(())
    }
    pub async fn get_continuity_memory(&self) -> Result<(u16, Value), String> {
        self.checked_json(self.req(Method::GET, "/api/continuity/memory", Some(20)), "get_continuity_memory", "Failed to read memory").await
    }
    pub async fn put_continuity_memory(&self, payload: &Value) -> Result<(u16, Value), String> {
        self.checked_json(self.req(Method::PUT, "/api/continuity/memory", Some(20)).json(payload), "put_continuity_memory", "Failed to save memory").await
    }
    pub async fn post_extension_skill(&self, payload: &Value) -> Result<(u16, Value), String> {
        self.checked_json(self.req(Method::POST, "/api/extensions/skills", Some(20)).json(payload), "post_extension_skill", "Failed to stage skill").await
    }
    pub async fn list_schedules(&self) -> Result<Value, String> { self.get_json("/api/schedules", 45).await }

    pub async fn schedule_op(&self, payload: &Value) -> Result<(u16, Value), String> {
        self.checked_json(self.req(Method::POST, "/api/schedules", None).json(payload), "schedule_op", "Schedule operation failed").await
    }

    pub async fn create_schedule_checked(&self, spec: &Value) -> Result<(u16, Value), String> {
        // Always enforce op="create" from a clean job payload; never let callers smuggle arbitrary ops here.
        let mut job = if let Some(j) = spec.get("job").filter(|v| v.is_object()) { j.clone() } else { spec.clone() };
        let crid = spec.get("client_request_id").cloned()
            .or_else(|| job.as_object_mut().and_then(|m| m.remove("client_request_id")));
        if let Some(m) = job.as_object_mut() {
            m.remove("op");
            m.remove("client_request_id");
        }
        let mut req = json!({ "op": "create", "job": job });
        if let Some(id) = crid.filter(|v| v.as_str().is_some_and(|s| !s.trim().is_empty())) { req["client_request_id"] = id; }
        self.schedule_op(&req).await
    }

    pub async fn get_schedule_status(&self, id: &str) -> Result<(u16, Value), String> {
        self.schedule_op(&json!({ "op": "status", "id": id })).await
    }

    pub async fn schedule_mutation(
        &self, op: &str, id: &str, expected_revision: Option<i64>, client_request_id: Option<&str>, job: Option<&Value>,
    ) -> Result<(u16, Value), String> {
        let mut payload = json!({ "op": op, "id": id });
        if let Some(j) = job { payload["job"] = j.clone(); }
        if let Some(rev) = expected_revision { payload["expected_revision"] = json!(rev); }
        if let Some(crid) = client_request_id.map(str::trim).filter(|s| !s.is_empty()) { payload["client_request_id"] = json!(crid); }
        self.schedule_op(&payload).await
    }

    /// Validates non-delete schedule mutation receipts (`create`, `update`, `pause`, `resume`, `run_existing`).
    /// Rejects non-object bodies, empty `{}`, explicit `ok: false`, non-null `error`, missing create ID,
    /// mismatched target ID, or contradictory pause/resume active state on HTTP 2xx.
    pub(crate) fn validate_schedule_mutation_receipt(op: &str, expected_id: Option<&str>, val: &Value) -> Result<(), String> {
        let Some(obj) = val.as_object() else {
            return Err(format!("schedule_{op}: expected JSON object receipt"));
        };
        if !val["error"].is_null() {
            let msg = val["error"].as_str().unwrap_or("Kageha rejected schedule operation");
            return Err(format!("schedule_{op}: {msg}"));
        }
        if val["ok"].as_bool() == Some(false)
            || ["updated", "paused", "resumed", "created", "scheduled", "ran"].iter().any(|k| val[*k].as_bool() == Some(false))
        {
            return Err(format!("schedule_{op}: Kageha reported negative mutation outcome"));
        }
        if obj.is_empty() {
            return Err(format!("schedule_{op}: Kageha returned an empty unconfirmed receipt"));
        }
        let returned_id = val["id"].as_str()
            .or_else(|| val["job"]["id"].as_str())
            .or_else(|| val["schedule"]["id"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if op == "create" {
            if returned_id.is_none() {
                return Err("schedule_create: missing schedule id in Kageha receipt".into());
            }
            return Ok(());
        }
        if let (Some(exp), Some(got)) = (expected_id, returned_id) {
            if exp != got {
                return Err(format!("schedule_{op}: receipt id '{got}' did not match target '{exp}'"));
            }
        }
        let active_flag = val["active"].as_bool()
            .or_else(|| val["job"]["active"].as_bool())
            .or_else(|| val["schedule"]["active"].as_bool());
        if op == "pause" && active_flag == Some(true) {
            return Err("schedule_pause: Kageha receipt still reports schedule active".into());
        }
        if op == "resume" && active_flag == Some(false) {
            return Err("schedule_resume: Kageha receipt still reports schedule paused".into());
        }
        let positive_marker = returned_id.is_some()
            || val["ok"].as_bool() == Some(true)
            || val["run_id"].as_str().is_some_and(|s| !s.trim().is_empty())
            || val["turn_id"].as_str().is_some_and(|s| !s.trim().is_empty());
        if !positive_marker {
            return Err(format!("schedule_{op}: missing positive confirmation in Kageha receipt"));
        }
        Ok(())
    }

    /// Single shared schedule deletion receipt validator for both chat controls and Desk DELETE.
    /// Accepts Kageha's `{"deleted": "<id>"}` or `{"deleted": true}` (with no mismatched `id`),
    /// rejecting empty objects, bare `{"ok": true}`, wrong IDs, nulls, malformed values, or errors.
    pub(crate) fn validate_schedule_delete_receipt(id: &str, val: &Value) -> Result<(), String> {
        if !val.is_object() {
            return Err("delete_schedule: expected JSON object receipt".into());
        }
        if !val["error"].is_null() {
            let msg = val["error"].as_str().unwrap_or("Kageha rejected schedule deletion");
            return Err(format!("delete_schedule: {msg}"));
        }
        if val["ok"].as_bool() == Some(false) || val["deleted"].as_bool() == Some(false) {
            let msg = val["message"].as_str().unwrap_or("Kageha reported schedule was not deleted");
            return Err(format!("delete_schedule: {msg}"));
        }
        let confirmed = match val.get("deleted") {
            Some(Value::String(deleted_id)) => deleted_id == id && val.get("id").is_none_or(|v| v.as_str() == Some(id)),
            Some(Value::Bool(true)) => val.get("id").is_none_or(|v| v.as_str() == Some(id)),
            _ => false,
        };
        if !confirmed {
            return Err("delete_schedule: Kageha did not return a positive deletion receipt matching schedule id".into());
        }
        Ok(())
    }

    pub async fn delete_schedule_checked(&self, id: &str, expected_revision: Option<i64>) -> Result<(), String> {
        let mut payload = json!({ "op": "delete", "id": id });
        if let Some(rev) = expected_revision {
            payload["expected_revision"] = json!(rev);
        }
        let val = self.post_json_strict("/api/schedules", &payload, "delete_schedule").await?;
        Self::validate_schedule_delete_receipt(id, &val)
    }
    // Only explicit "unsupported" responses bypass validation. Missing or malformed
    // entries (including duplicate IDs) cannot authorize a send.
    pub async fn validate_notifications(&self, items: &[Value]) -> Vec<NotificationDisposition> {
        use NotificationDisposition::*;
        let url = format!("{}/api/notifications/validate", self.base_url);
        let res = self.auth(self.http.post(url)).timeout(Duration::from_secs(5))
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
            Some(bytes) => self.http.post(format!("{url}/redeem")).header(header::CONTENT_TYPE, "application/json").body(bytes),
            None => self.http.get(url),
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
    pub async fn list_project_files(&self, limit: usize) -> Result<Value, String> {
        self.get_json(&format!("/api/project/files?limit={}", limit.clamp(1, 200)), 3).await
    }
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

    // ── Chief of Staff & Specialist Staff (strictly typed, scoped HTTP boundary) ──

    pub async fn list_agents(&self) -> Result<Value, String> { self.get_json("/api/agents", 10).await }
    pub async fn draft_agent(&self, description: &str) -> Result<(u16, Value), String> {
        self.checked_json(self.req(Method::POST, "/api/agents/draft", Some(30)).json(&json!({ "prompt": description, "request": description })), "draft_agent", "Failed to draft specialist instructions").await
    }
    pub async fn upsert_agent(&self, id: &str, body: &Value, update: bool) -> Result<(u16, Value), String> {
        let (method, path) = if update { (Method::PUT, format!("/api/agents/{id}")) } else { (Method::POST, "/api/agents".into()) };
        self.checked_json(self.req(method, &path, Some(15)).json(body), "upsert_agent", "Failed to save staff member").await
    }
    pub async fn delete_agent(&self, id: &str, expected_revision: Option<i64>) -> Result<(u16, Value), String> {
        let mut req = self.req(Method::DELETE, &format!("/api/agents/{id}"), Some(15));
        if let Some(rev) = expected_revision { req = req.json(&json!({ "expected_revision": rev })); }
        self.checked_json(req, "delete_agent", "Failed to remove staff member").await
    }
    /// Always requires a non-empty `session_id` so Yori never enumerates unscoped runtime jobs.
    pub async fn list_session_jobs(&self, session_id: &str) -> Result<Value, String> {
        let sid = session_id.trim();
        if sid.is_empty() { return Err("session_id is required for scoped staff lookup".into()); }
        let (status, text, val) = self.exec_json(self.req(Method::GET, "/api/jobs", Some(8)).query(&[("session_id", sid)]), "list_session_jobs").await?;
        if !status.is_success() { return Err(http_error_message("list_session_jobs", status, &val, &text)); }
        Ok(val)
    }
    pub async fn cancel_job(&self, job_id: &str, root_session_id: &str, expected_revision: Option<i64>, expected_turn_id: Option<&str>) -> Result<(u16, Value), String> {
        let jid = job_id.trim();
        if jid.is_empty() || jid.contains(['/', '\\', '?', '#']) { return Err("Invalid staff job id".into()); }
        let mut body = json!({ "expected_root_session_id": root_session_id });
        if let Some(rev) = expected_revision { body["expected_revision"] = json!(rev); }
        if let Some(tid) = expected_turn_id.filter(|s| !s.trim().is_empty()) { body["expected_turn_id"] = json!(tid); }
        self.checked_json(self.req(Method::POST, &format!("/api/jobs/{jid}/cancel"), Some(15)).json(&body), "cancel_job", "Failed to stop staff worker").await
    }
    pub async fn proxy_raw(&self, method: Method, subpath: &str, query: Option<&str>, body: Vec<u8>, content_type: Option<&str>) -> Result<(u16, Option<String>, Option<String>, Vec<u8>), String> {
        self.proxy_raw_with_headers(method, subpath, query, body, content_type, &[]).await
    }
    pub async fn proxy_raw_with_headers(&self, method: Method, subpath: &str, query: Option<&str>, body: Vec<u8>, content_type: Option<&str>, extra_headers: &[(String, String)]) -> Result<(u16, Option<String>, Option<String>, Vec<u8>), String> {
        let mut url = format!("{}/api/{}", self.base_url, subpath.trim_start_matches('/'));
        if let Some(q) = query.filter(|s| !s.is_empty()) { url.push('?'); url.push_str(q); }
        let mut req = self.auth(self.http.request(method, url)).timeout(Duration::from_secs(50));
        if let Some(ct) = content_type { req = req.header(header::CONTENT_TYPE, ct); }
        for (k, v) in extra_headers { req = req.header(k.as_str(), v.as_str()); }
        if !body.is_empty() { req = req.body(body); }
        let res = req.send().await.map_err(|e| format!("Kageha proxy failed: {e}"))?;
        let status = res.status().as_u16();
        let hdr = |name| res.headers().get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
        Ok((status, hdr(header::CONTENT_TYPE), hdr(header::LOCATION), res.bytes().await.map_err(|e| e.to_string())?.to_vec()))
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

fn copy_env_pairs(cmd: &mut Command, pairs: &[(&str, &str)]) {
    for &(src, dst) in pairs {
        if let Some(v) = crate::config::non_empty_env(src) {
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

fn local_child_env_allowed(k: &str, extra_allow: &[String]) -> bool {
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
    EXACT.contains(&k)
        || k.starts_with("LC_")
        || k.starts_with("XDG_")
        || (k.starts_with("KAGEHA_") && !matches!(k, "KAGEHA_TOKEN" | "KAGEHA_URL"))
        || extra_allow.iter().any(|a| a == k)
}

/// Documented allowlist for local single-owner `kageha-loop` & `kageha-browser` child processes.
/// Prevents Yori signing secrets (`YORI_*`), channel tokens (`TELEGRAM_*`, `LINQ_*`, `TWILIO_*`),
/// tunnel tokens, and unrelated host credentials from leaking into agent shell tools.
fn apply_local_child_env(cmd: &mut Command) {
    cmd.env_clear();
    let extra_allow: Vec<String> = crate::config::non_empty_env("YORI_KAGEHA_ENV_ALLOW")
        .map(|s| s.split(',').map(str::trim).filter(|k| !k.is_empty()).map(str::to_string).collect())
        .unwrap_or_default();
    for (k, v) in std::env::vars() {
        if local_child_env_allowed(&k, &extra_allow) {
            cmd.env(&k, &v);
        }
    }
    if crate::config::non_empty_env("GEMINI_API_KEY").is_none() {
        if let Some(gk) = crate::config::non_empty_env("GOOGLE_API_KEY") {
            cmd.env("GEMINI_API_KEY", gk);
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
    let opts = crate::config::private_file_open_options();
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
            cmd.env("KAGEHA_HOME", &state_dir)
                .env("KAGEHA_WORKSPACE", &workspace)
                .env("KAGEHA_MANAGED_MODE", "1");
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
        mint_gateway_token: impl FnOnce() -> Result<Option<String>, String>,
    ) -> Result<(String, String, bool), String> {
        let tlock = Self::lock_from(&self.start_locks, tenant_id).await;
        let _serial = tlock.lock().await;
        let dead = {
            let mut guard = self.inner.lock().await;
            if let Some(sup) = guard.get_mut(tenant_id) {
                if sup.is_running() { return Ok((sup.url.clone(), sup.token.clone(), false)); }
                guard.remove(tenant_id)
            } else { None }
        };
        if let Some(sup) = dead { sup.shutdown().await; }
        let bin = cfg.kageha_bin.clone().ok_or_else(|| "KAGEHA_BIN is not configured for managed worker spawning".to_string())?;
        let gateway_token = mint_gateway_token()?;
        let sup = KagehaSupervisor::spawn_managed(bin, worker_data_dir.join("workspace"), worker_data_dir.to_path_buf(), cfg.kageha_resource_dir.clone(), Some(cfg.public_url.clone()), gateway_token).await?;
        let pair = (sup.url.clone(), sup.token.clone(), true);
        if let Some(prev) = self.inner.lock().await.insert(tenant_id.to_string(), sup) { prev.shutdown().await; }
        Ok(pair)
    }
    pub async fn stop_worker(&self, tenant_id: &str) -> bool {
        let tlock = Self::lock_from(&self.start_locks, tenant_id).await;
        let _serial = tlock.lock().await;
        if let Some(sup) = self.inner.lock().await.remove(tenant_id) { sup.shutdown().await; true } else { false }
    }
    pub async fn list_workers(&self) -> Vec<Value> {
        self.inner.lock().await.iter_mut().map(|(tid, sup)| json!({ "tenant_id": tid, "url": sup.url, "running": sup.is_running() })).collect()
    }
    pub async fn shutdown_all(&self) {
        let drained: Vec<_> = self.inner.lock().await.drain().collect();
        for (_, sup) in drained { sup.shutdown().await; }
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
    let Some(path) = attachment.as_str().or_else(|| attachment["path"].as_str()).or_else(|| attachment["name"].as_str()) else {
        return false;
    };
    let lower = path.split(['?', '#']).next().unwrap_or(path).trim().to_ascii_lowercase();
    [".png", ".jpg", ".jpeg", ".webp", ".gif", ".heic", ".bmp", ".mp3", ".wav", ".m4a", ".ogg", ".mp4", ".mov", ".webm", ".pdf"]
        .iter().any(|ext| lower.ends_with(ext))
}

fn http_error_message(label: &str, status: StatusCode, parsed: &Value, text: &str) -> String {
    let snippet = error_snippet(parsed, text, "");
    if snippet.is_empty() { format!("{label} HTTP {status}") }
    else if parsed["error"].as_str().is_some_and(|s| !s.trim().is_empty()) { snippet }
    else { format!("{label} HTTP {status}: {snippet}") }
}

fn error_snippet(v: &Value, raw_text: &str, fallback: &str) -> String {
    if let Some(err) = v["error"].as_str().filter(|s| !s.trim().is_empty()) { return err.to_string(); }
    let t = raw_text.trim();
    if t.is_empty() { fallback.to_string() } else { t.chars().take(200).collect() }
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

    #[test]
    fn local_child_env_forwards_allowlist_and_blocks_yori_secrets() {
        assert!(local_child_env_allowed("PATH", &[]));
        assert!(local_child_env_allowed("XDG_CONFIG_HOME", &[]));
        assert!(local_child_env_allowed("KAGEHA_MODELS_FILE", &[]));
        assert!(local_child_env_allowed("CUSTOM_VAR", &["CUSTOM_VAR".into()]));
        assert!(!local_child_env_allowed("YORI_AUTH_SECRET", &[]));
        assert!(!local_child_env_allowed("TELEGRAM_BOT_TOKEN", &[]));
        assert!(!local_child_env_allowed("KAGEHA_TOKEN", &[]));
    }

    #[tokio::test]
    async fn evaluate_readiness_supports_custom_provider_vision_and_efforts() {
        use axum::{routing::get, Json, Router};
        let app = Router::new().route(
            "/api/provider-setup",
            get(|| async {
                Json(json!({
                    "ok": true,
                    "credentials": { "locked": false },
                    "default_model": "custom/reasoning-pro",
                    "models": [{
                        "id": "custom/reasoning-pro",
                        "provider": "custom",
                        "ready": true,
                        "capabilities": ["tool_calling", "vision", "reasoning"],
                        "reasoning_efforts": ["low", "medium", "high", "xhigh"]
                    }]
                }))
            }),
        );
        let addr = crate::integration_tests::spawn_router(app).await;
        let pr = KagehaClient::new(format!("http://{addr}"), "tok").evaluate_readiness(3, "stopped", None).await;
        assert_eq!(pr.chat_state, "ready");
        assert_eq!(pr.default_model.as_deref(), Some("custom/reasoning-pro"));
        assert!(pr.vision_ready);
        assert_eq!(pr.supported_reasoning_efforts, vec!["low", "medium", "high", "xhigh"]);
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

    #[tokio::test]
    async fn p1_post_ok_empty_chat_and_warming_up_readiness() {
        use axum::{http::StatusCode, routing::{get, post}, Json, Router};

        let app = Router::new()
            .route("/api/permissions", post(|| async { Json(json!({"ok": false, "error": "full_disabled"})) }))
            .route("/api/chat/stream", post(|| async { Json(json!({})) }))
            .route("/api/provider-setup", get(|| async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                (StatusCode::OK, Json(json!({})))
            }))
            .route("/api/meta", get(|| async { Json(json!({"brand": "Kageha"})) }));
        let addr = crate::integration_tests::spawn_router(app).await;
        let client = KagehaClient::new(format!("http://{addr}"), "tok");

        // P1 #6: HTTP 200 {"ok": false} must fail post_ok / set_session_permissions
        let perm_err = client.set_session_permissions("s1", "full").await.unwrap_err();
        assert!(perm_err.contains("full_disabled"), "got: {perm_err}");

        // HTTP 200 {} or whitespace-only turn_id with no answer must NOT become Accepted!
        assert!(matches!(client.send_chat_payload(&json!({"session_id": "s1"})).await, SendChatOutcome::TransportError(_)));
        let ws_app = Router::new().route("/api/chat/stream", post(|| async { Json(json!({"turn_id": "   "})) }));
        let ws_addr = crate::integration_tests::spawn_router(ws_app).await;
        let ws_client = KagehaClient::new(format!("http://{ws_addr}"), "tok");
        assert!(matches!(ws_client.send_chat_payload(&json!({"session_id": "s1"})).await, SendChatOutcome::TransportError(_)));

        // Readiness: slow /api/provider-setup + fast 200 /api/meta -> reachable (not "unreachable")
        let pr = client.evaluate_readiness(1, "stopped", None).await;
        assert!(pr.reachable && pr.runtime_state == "reachable", "got: {pr:?}");
        assert_eq!(pr.chat_state, "unknown");
    }

    #[tokio::test]
    async fn cycle3_strict_permission_and_schedule_delete_receipts() {
        use axum::{routing::post, Json, Router};
        use std::sync::{Arc, Mutex};
        let perm_resp: Arc<Mutex<String>> = Arc::new(Mutex::new("{}".into()));
        let sched_resp: Arc<Mutex<String>> = Arc::new(Mutex::new("{}".into()));
        let (pr_c, sr_c) = (perm_resp.clone(), sched_resp.clone());
        let app = Router::new()
            .route("/api/permissions", post(move || { let p = pr_c.clone(); async move { p.lock().unwrap().clone() } }))
            .route("/api/schedules", post(move || { let s = sr_c.clone(); async move { s.lock().unwrap().clone() } }));
        let addr = crate::integration_tests::spawn_router(app).await;
        let client = KagehaClient::new(format!("http://{addr}"), "tok");

        for bad in [
            "{}", "", "not-json", r#"{"error":"permission denied"}"#, r#"{"ok":true}"#,
            r#"{"ok":true,"effective_profile":null,"session_id":"s1"}"#,
            r#"{"ok":true,"effective_profile":42,"session_id":"s1"}"#,
            r#"{"ok":true,"effective_profile":"full","session_id":"s1"}"#,
            r#"{"ok":true,"effective_profile":"auto_review","session_id":"other"}"#,
        ] {
            *perm_resp.lock().unwrap() = bad.into();
            assert!(client.set_session_permissions("s1", "auto_review").await.is_err(), "must reject perm body: {bad}");
        }
        *perm_resp.lock().unwrap() = r#"{"ok":true,"effective_profile":"auto_review","session_id":"s1"}"#.into();
        assert!(client.set_session_permissions("s1", "auto_review").await.is_ok());

        for bad in [
            r#"{"ok":true}"#, r#"{"ok":true,"scope":"full"}"#,
            r#"{"ok":true,"scope":"ask","effective_profile":"full"}"#,
            r#"{"ok":true,"scope":"ask","effective_profile":42}"#,
        ] {
            *perm_resp.lock().unwrap() = bad.into();
            assert!(client.set_global_permissions("ask").await.is_err(), "must reject global perm body: {bad}");
        }
        *perm_resp.lock().unwrap() = r#"{"ok":true,"scope":"ask","effective_profile":"ask"}"#.into();
        assert!(client.set_global_permissions("ask").await.is_ok());

        for bad in [
            "{}", "", "not-json", r#"{"ok":true}"#, r#"{"ok":true,"deleted":false}"#,
            r#"{"deleted":"wrong_id"}"#, r#"{"deleted":null}"#, r#"{"deleted":0}"#,
            r#"{"deleted":{}}"#, r#"{"error":"boom"}"#,
        ] {
            *sched_resp.lock().unwrap() = bad.into();
            assert!(client.delete_schedule_checked("rem_1", Some(1)).await.is_err(), "must reject delete body: {bad}");
        }
        for good in [r#"{"deleted":"rem_1"}"#, r#"{"ok":true,"deleted":true}"#, r#"{"deleted":true,"id":"rem_1"}"#] {
            *sched_resp.lock().unwrap() = good.into();
            assert!(client.delete_schedule_checked("rem_1", Some(1)).await.is_ok(), "must accept delete body: {good}");
        }

        // Profile GET/PUT envelope strictness + cancel_chat idle-session compatibility
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"ok": false, "error": "unavailable"})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"success": false})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": "bad"})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": {}})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": {"status": "ok"}})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": {"revision": null}})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": {"error": "unavailable"}})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": {"status": "failed"}})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": {"name": {}}})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": {"message": "unavailable"}})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({})).is_err());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": null})).is_ok());
        assert!(KagehaClient::validate_profile_get_envelope(&json!({"profile": {"revision": 2}})).is_ok());

        assert!(KagehaClient::validate_profile_put_receipt(&json!({"status": "failed", "revision": 4}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"success": false, "profile": {"revision": 4}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"profile": {"saved": false, "error": "Profile write failed"}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"profile": {"status": "failed"}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"profile": {"name": {}}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"profile": {"message": "unavailable"}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"profile": {}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"ok": true, "profile": {}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"ok": true, "profile": null}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"profile": {"revision": null}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"ok": true, "revision": 3, "profile": {"revision": null}}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"revision": 4}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"ok": true, "revision": 3}), Some(4)).is_err());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"ok": true, "revision": 4}), Some(4)).is_ok());
        assert!(KagehaClient::validate_profile_put_receipt(&json!({"ok": true, "profile": {"revision": 4}}), Some(4)).is_ok());

        let cancel_resp = Arc::new(std::sync::Mutex::new(String::new()));
        let cr = cancel_resp.clone();
        let cancel_app = Router::new().route("/api/chat/cancel", post(move || {
            let cr = cr.clone();
            async move { (StatusCode::OK, cr.lock().unwrap().clone()) }
        }));
        let caddr = crate::integration_tests::spawn_router(cancel_app).await;
        let cclient = KagehaClient::new(format!("http://{caddr}"), "tok");
        for good in [
            r#"{"ok":true,"cancelled":true,"cancelled_workers":0,"superseded":false}"#,
            r#"{"ok":true,"cancelled":false,"cancelled_workers":0,"superseded":true}"#,
            r#"{"cancelled":true}"#,
        ] {
            *cancel_resp.lock().unwrap() = good.into();
            assert!(cclient.cancel_chat("s1").await.is_ok(), "cancel_chat must accept: {good}");
        }
        for bad in [
            r#"{}"#,
            r#"{"cancelled":false}"#,
            r#"{"ok":true,"cancelled":false,"superseded":false,"cancelled_workers":0}"#,
            r#"{"ok":true,"cancelled":false}"#,
            r#"{"ok":false,"cancelled":true}"#,
            r#"{"ok":true,"error":"busy"}"#,
        ] {
            *cancel_resp.lock().unwrap() = bad.into();
            assert!(cclient.cancel_chat("s1").await.is_err(), "cancel_chat must reject: {bad}");
        }

        // get_request_receipt malformed/empty 200 -> Unavailable; delete_owner_profile strict!
        let p14_resp = Arc::new(std::sync::Mutex::new(String::new()));
        let p14r1 = p14_resp.clone();
        let p14r2 = p14_resp.clone();
        let p14_app = Router::new()
            .route("/api/sessions/{sid}/requests/{cid}", axum::routing::get(move || {
                let r = p14r1.clone();
                async move { (StatusCode::OK, r.lock().unwrap().clone()) }
            }))
            .route("/api/owner-profile", axum::routing::delete(move || {
                let r = p14r2.clone();
                async move { (StatusCode::OK, r.lock().unwrap().clone()) }
            }));
        let p14_addr = crate::integration_tests::spawn_router(p14_app).await;
        let p14_client = KagehaClient::new(format!("http://{p14_addr}"), "tok");
        for bad in ["", "not-json", "{}", r#"{"ok":true}"#, r#"{"receipt":{}}"#, r#"{"receipt":{"state":""}}"#] {
            *p14_resp.lock().unwrap() = bad.into();
            assert!(matches!(p14_client.get_request_receipt("s1", "c1").await, RequestLookupOutcome::Unavailable), "must treat malformed 200 receipt as Unavailable: {bad}");
        }
        *p14_resp.lock().unwrap() = r#"{"ok":true,"receipt":{"state":"accepted"}}"#.into();
        assert!(matches!(p14_client.get_request_receipt("s1", "c1").await, RequestLookupOutcome::Found(_)));

        for bad in ["", "not-json", "{}", r#"{"ok":true}"#, r#"{"deleted":false}"#, r#"{"deleted":true,"error":"fail"}"#] {
            *p14_resp.lock().unwrap() = bad.into();
            assert!(p14_client.delete_owner_profile().await.is_err(), "delete_owner_profile must reject: {bad}");
        }
        *p14_resp.lock().unwrap() = r#"{"deleted":true}"#.into();
        assert!(p14_client.delete_owner_profile().await.is_ok());

        // send_chat_payload preserves negative `status` and malformed `result_status`.
        let sc_resp = Arc::new(std::sync::Mutex::new(String::new()));
        let scr = sc_resp.clone();
        let sc_app = Router::new().route("/api/chat/stream", axum::routing::post(move || {
            let r = scr.clone();
            async move { (StatusCode::OK, r.lock().unwrap().clone()) }
        }));
        let sc_addr = crate::integration_tests::spawn_router(sc_app).await;
        let sc_client = KagehaClient::new(format!("http://{sc_addr}"), "tok");
        *sc_resp.lock().unwrap() = r#"{"answer":"Done","status":"failed"}"#.into();
        let SendChatOutcome::Accepted { result_status: rs_fail, .. } = sc_client.send_chat_payload(&json!({})).await else { panic!() };
        assert_eq!(rs_fail.as_deref(), Some("failed"));
        *sc_resp.lock().unwrap() = r#"{"answer":"Done","result_status":false}"#.into();
        let SendChatOutcome::Accepted { result_status: rs_bad, .. } = sc_client.send_chat_payload(&json!({})).await else { panic!() };
        assert_eq!(rs_bad.as_deref(), Some("unconfirmed"));
        *sc_resp.lock().unwrap() = r#"{"answer":"Done","status":"accepted"}"#.into();
        let SendChatOutcome::Accepted { result_status: rs_acc, .. } = sc_client.send_chat_payload(&json!({})).await else { panic!() };
        assert_eq!(rs_acc, None);
        *sc_resp.lock().unwrap() = r#"{"answer":"Done","result_status":"ok","status":"failed"}"#.into();
        let SendChatOutcome::Accepted { result_status: rs_contra, .. } = sc_client.send_chat_payload(&json!({})).await else { panic!() };
        assert_eq!(rs_contra.as_deref(), Some("failed"), "negative status must override positive result_status");
        *sc_resp.lock().unwrap() = r#"{"answer":"x","result_status":"custom_unknown","status":"failed"}"#.into();
        let SendChatOutcome::Accepted { result_status: rs_unk_neg, .. } = sc_client.send_chat_payload(&json!({})).await else { panic!() };
        assert_eq!(rs_unk_neg.as_deref(), Some("failed"), "negative status must override unknown non-negative result_status");
        *sc_resp.lock().unwrap() = r#"{"answer":"x","result_status":"waiting_for_unlock","status":"failed"}"#.into();
        let SendChatOutcome::Accepted { result_status: rs_wfu, .. } = sc_client.send_chat_payload(&json!({})).await else { panic!() };
        assert_eq!(rs_wfu.as_deref(), Some("failed"), "transient waiting_for_unlock must NOT erase status=failed");
        // Malformed or explicit null `effective_scope` returns typed `MalformedScope`.
        let ap_resp = Arc::new(std::sync::Mutex::new(json!({"ok": true, "approval_id": "a1", "approved": true, "effective_scope": false, "scope": "once"})));
        let apr = ap_resp.clone();
        let ap_app = Router::new().route("/api/approvals", axum::routing::post(move || {
            let v = apr.lock().unwrap().clone();
            async move { (StatusCode::OK, Json(v)) }
        }));
        let ap_addr = crate::integration_tests::spawn_router(ap_app).await;
        let ap_client = KagehaClient::new(format!("http://{ap_addr}"), "tok");
        assert!(matches!(ap_client.submit_approval(&ApprovalSubmission {
            approval_id: "a1", session_id: "s1", approved: true, expected_revision: 1, scope: "once", expected_input_digest: None,
        }).await, Ok(ApprovalOutcome::MalformedScope)));
        *ap_resp.lock().unwrap() = json!({"ok": true, "approval_id": "a1", "approved": true, "effective_scope": null, "scope": "once"});
        assert!(matches!(ap_client.submit_approval(&ApprovalSubmission {
            approval_id: "a1", session_id: "s1", approved: true, expected_revision: 1, scope: "once", expected_input_digest: None,
        }).await, Ok(ApprovalOutcome::MalformedScope)), "explicit effective_scope: null must return MalformedScope");
        let _ = Json(json!({}));
    }
}
