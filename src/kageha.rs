use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[derive(Debug, Clone)]
pub struct KagehaClient {
    base_url: String,
    token: String,
    http: reqwest::Client,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct KagehaCapabilities {
    #[serde(default)]
    pub request_lookup: bool,
    #[serde(default)]
    pub replay_protection: bool,
    #[serde(default)]
    pub saved_turns: bool,
    #[serde(default)]
    pub chat_resume: bool,
    #[serde(default)]
    pub structured_conflicts: bool,
    #[serde(default)]
    pub responsibilities: bool,
    #[serde(default)]
    pub monitoring: bool,
    #[serde(default)]
    pub standing_grants: bool,
    #[serde(default)]
    pub disclosure_scoping: bool,
    #[serde(default)]
    pub skill_learning: bool,
    #[serde(default)]
    pub managed_allowance: bool,
    #[serde(default)]
    pub voice_delegation: bool,
    #[serde(default)]
    pub schedule_time_unit: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompatibilityReport {
    pub recovery_compatible: bool,
    pub missing_required: Vec<String>,
    pub upgrade_guidance: Vec<String>,
}

impl KagehaCapabilities {
    pub fn evaluate_compatibility(&self) -> CompatibilityReport {
        let mut missing_required = Vec::new();
        let mut upgrade_guidance = Vec::new();
        for (ok, name, hint) in [
            (
                self.request_lookup,
                "request_lookup",
                "Upgrade Kageha for crash-safe request lookup before replay.",
            ),
            (
                self.replay_protection,
                "replay_protection",
                "Upgrade Kageha for salted idempotent chat replay protection.",
            ),
            (
                self.saved_turns,
                "saved_turns",
                "Upgrade Kageha for saved-turn recovery after disconnects.",
            ),
            (
                self.structured_conflicts,
                "structured_conflicts",
                "Upgrade Kageha for structured conflict codes on concurrent turns.",
            ),
        ] {
            if !ok {
                missing_required.push(name.to_string());
                upgrade_guidance.push(format!("[required:{name}] {hint}"));
            }
        }
        for (ok, name, hint) in [
            (
                self.responsibilities,
                "responsibilities",
                "Upgrade Kageha to enable event-driven follow-up wakeups and silent checks.",
            ),
            (
                self.monitoring,
                "monitoring",
                "Upgrade Kageha to enable separate email and calendar monitoring opt-in.",
            ),
            (
                self.standing_grants,
                "standing_grants",
                "Upgrade Kageha to enable scoped standing permissions and spending limits.",
            ),
            (
                self.disclosure_scoping,
                "disclosure_scoping",
                "Upgrade Kageha to enable private-fact disclosure scoping on external sends.",
            ),
            (
                self.skill_learning,
                "skill_learning",
                "Upgrade Kageha to enable private versioned learned skills with fixtures.",
            ),
            (
                self.managed_allowance,
                "managed_allowance",
                "Upgrade Kageha to enable managed allowance reserve/settle metering.",
            ),
            (
                self.voice_delegation,
                "voice_delegation",
                "Upgrade Kageha to enable delegated voice calls and verified owner takeover.",
            ),
        ] {
            if !ok {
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

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub enum SendChatOutcome {
    Accepted {
        turn_id: Option<String>,
        after_sequence: Option<i64>,
        answer: Option<String>,
        replayed: bool,
        raw: Value,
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

impl KagehaClient {
    pub fn new(base_url: impl Into<String>, token: impl Into<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(45))
            .build()
            .expect("reqwest client");
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            token: token.into(),
            http,
        }
    }

    fn auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if self.token.is_empty() {
            req
        } else {
            req.bearer_auth(&self.token)
        }
    }

    async fn send_json(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
        timeout_secs: Option<u64>,
        label: &str,
    ) -> Result<Value, String> {
        let mut req = self.auth(self.http.request(method, format!("{}{path}", self.base_url)));
        if let Some(secs) = timeout_secs {
            req = req.timeout(Duration::from_secs(secs));
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let res = req.send().await.map_err(|e| format!("{label} failed: {e}"))?;
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
        if !status.is_success() {
            return Err(parsed["error"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| {
                    if text.trim().is_empty() {
                        format!("{label} HTTP {status}")
                    } else {
                        format!("{label} HTTP {status}: {}", text.trim())
                    }
                }));
        }
        Ok(parsed)
    }

    pub async fn health_check(&self) -> Result<Value, String> {
        self.send_json(reqwest::Method::GET, "/api/meta", None, Some(5), "Kageha")
            .await
    }

    pub async fn capabilities(&self) -> Result<KagehaCapabilities, String> {
        let meta = self.health_check().await?;
        let caps = meta.get("capabilities").cloned().unwrap_or(Value::Null);
        Ok(serde_json::from_value(caps).unwrap_or_default())
    }

    pub async fn create_session(&self, persona_id: Option<&str>) -> Result<String, String> {
        let body = json!({ "persona_id": persona_id.unwrap_or("main") });
        let v = self
            .send_json(reqwest::Method::POST, "/api/sessions", Some(&body), None, "create_session")
            .await?;
        v["session_id"]
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| "Missing session_id in Kageha response".into())
    }

    pub async fn set_session_permissions(&self, session_id: &str, profile: &str) -> Result<(), String> {
        let mut body = json!({ "session_id": session_id, "profile": profile });
        if profile == "full" {
            body["confirm_full"] = json!(true);
        }
        self.send_json(reqwest::Method::POST, "/api/permissions", Some(&body), None, "set_session_permissions")
            .await
            .map(|_| ())
    }

    pub async fn connect_gemini_images(&self, api_key: &str) -> Result<Value, String> {
        self.send_json(
            reqwest::Method::POST,
            "/api/provider-setup/gemini-images",
            Some(&json!({ "api_key": api_key.trim() })),
            None,
            "connect_gemini_images",
        )
        .await
    }

    pub async fn media_providers(&self) -> Result<Value, String> {
        self.get_json("/api/media-providers", 8).await
    }

    pub async fn download_session_file(
        &self,
        session_id: &str,
        artifact_path: &str,
    ) -> Result<(Vec<u8>, String), String> {
        let clean = artifact_path.trim_start_matches('/');
        let url = format!("{}/api/sessions/{session_id}/files/{clean}", self.base_url);
        let res = self
            .auth(self.http.get(url))
            .timeout(Duration::from_secs(60))
            .send()
            .await
            .map_err(|e| format!("download_session_file failed: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("download_session_file HTTP {}", res.status()));
        }
        let mime = res
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.split(';').next().unwrap_or(s).trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "application/octet-stream".into());
        let bytes = res.bytes().await.map_err(|e| e.to_string())?.to_vec();
        Ok((bytes, mime))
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
        let mut payload = json!({
            "session_id": session_id,
            "client_request_id": client_request_id,
            "message": message,
            "event_stream": "session",
        });
        if let Some(first) = media_model
            .filter(|_| !attachments.is_empty())
            .or_else(|| channel_models.first().map(String::as_str))
        {
            payload["model"] = json!(first);
        }
        if let Some(mm) = media_model {
            payload["media_model"] = json!(mm);
        }
        if !attachments.is_empty() {
            let paths: Vec<Value> = attachments
                .iter()
                .filter_map(|a| a.as_str().or_else(|| a["path"].as_str()).map(|s| json!(s)))
                .collect();
            if !paths.is_empty() {
                payload["attachments"] = Value::Array(paths);
            }
        }
        if let Some(ctx) = personal_context {
            payload["personal_context"] = ctx;
        }
        payload
    }

    pub async fn send_chat_payload(&self, payload: &Value) -> SendChatOutcome {
        let res = match self
            .auth(self.http.post(format!("{}/api/chat/stream", self.base_url)))
            .json(payload)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return SendChatOutcome::TransportError(format!("send_chat failed: {e}")),
        };
        let status = res.status().as_u16();
        let v: Value = res.json().await.unwrap_or_else(|_| json!({}));
        if (200..300).contains(&status) {
            let turn_id = v["turn_id"]
                .as_str()
                .or_else(|| v["id"].as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let after_sequence = v["after_sequence"].as_i64();
            let answer = v["answer"]
                .as_str()
                .or_else(|| v["reply"].as_str())
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string);
            let replayed = v["replayed"].as_bool().unwrap_or(false);
            return SendChatOutcome::Accepted {
                turn_id,
                after_sequence,
                answer,
                replayed,
                raw: v,
            };
        }
        let message = v["error"]
            .as_str()
            .unwrap_or("Kageha chat request failed")
            .to_string();
        if status == 409 {
            let code = v["code"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| {
                    let lower = message.to_ascii_lowercase();
                    if lower.contains("already running") {
                        "session_busy".into()
                    } else if lower.contains("in progress") {
                        "admission_in_progress".into()
                    } else if lower.contains("interrupted") {
                        "admission_interrupted".into()
                    } else if lower.contains("already used") {
                        "payload_conflict".into()
                    } else if lower.contains("closed") {
                        "session_closed".into()
                    } else {
                        "conflict".into()
                    }
                });
            let pre_effect = v["pre_effect"].as_str().map(str::to_string);
            return SendChatOutcome::Conflict {
                code,
                message,
                pre_effect,
            };
        }
        SendChatOutcome::HttpError { status, message }
    }

    pub async fn get_request_receipt(
        &self,
        session_id: &str,
        request_id: &str,
    ) -> RequestLookupOutcome {
        let url = format!(
            "{}/api/sessions/{session_id}/requests/{request_id}",
            self.base_url
        );
        let res = match self
            .auth(self.http.get(url))
            .timeout(Duration::from_secs(10))
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return RequestLookupOutcome::Unavailable(format!("request lookup failed: {e}")),
        };
        let status = res.status().as_u16();
        let v: Value = res.json().await.unwrap_or_else(|_| json!({}));
        if (200..300).contains(&status) {
            return RequestLookupOutcome::Found(v);
        }
        if status == 404 {
            let code = v["code"].as_str().unwrap_or("");
            let err = v["error"].as_str().unwrap_or("");
            if code == "session_not_found" {
                return RequestLookupOutcome::SessionNotFound;
            }
            if code == "request_not_found" || err == "Request not found" {
                let session_exists = v["session_exists"].as_bool().unwrap_or(false);
                let session_erased = v["session_erased"].as_bool().unwrap_or(false);
                return RequestLookupOutcome::RequestNotFound {
                    session_exists,
                    session_erased,
                };
            }
            return RequestLookupOutcome::EndpointMissing;
        }
        RequestLookupOutcome::Unavailable(format!(
            "request lookup HTTP {status}: {}",
            v["error"].as_str().unwrap_or("unavailable")
        ))
    }

    pub async fn get_saved_turn(&self, session_id: &str, turn_id: &str) -> SavedTurnOutcome {
        let url = format!(
            "{}/api/sessions/{session_id}/turns/{turn_id}",
            self.base_url
        );
        let res = match self
            .auth(self.http.get(url))
            .timeout(Duration::from_secs(15))
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return SavedTurnOutcome::Unavailable(format!("saved turn lookup failed: {e}")),
        };
        let status = res.status().as_u16();
        let v: Value = res.json().await.unwrap_or_else(|_| json!({}));
        if (200..300).contains(&status) {
            return SavedTurnOutcome::Found(v);
        }
        if status == 404 {
            return SavedTurnOutcome::NotFound;
        }
        SavedTurnOutcome::Unavailable(format!("saved turn HTTP {status}"))
    }

    pub async fn poll_events(
        &self,
        session_id: &str,
        turn_id: Option<&str>,
        after: i64,
        limit: usize,
    ) -> Result<Value, String> {
        let mut path = format!("/api/sessions/{session_id}/events?after={after}&limit={limit}&include_live=decisions");
        if let Some(turn) = turn_id {
            path.push_str("&turn_id=");
            path.push_str(turn);
        }
        self.send_json(reqwest::Method::GET, &path, None, None, "poll_events").await
    }

    pub async fn cancel_chat(&self, session_id: &str) -> Result<(), String> {
        self.send_json(reqwest::Method::POST, "/api/chat/cancel", Some(&json!({ "session_id": session_id })), None, "cancel_chat")
            .await
            .map(|_| ())
    }

    pub async fn submit_approval(
        &self,
        approval_id: &str,
        decision: &str,
        session_id: Option<&str>,
    ) -> Result<Value, String> {
        let mut payload = json!({
            "approval_id": approval_id,
            "approved": decision == "approve",
            "scope": "once",
        });
        if let Some(sid) = session_id {
            payload["session_id"] = json!(sid);
        }
        self.send_json(reqwest::Method::POST, "/api/approvals", Some(&payload), None, "submit_approval")
            .await
    }

    pub async fn answer_question(
        &self,
        session_id: &str,
        question_id: &str,
        answer: Option<&str>,
        skip: bool,
    ) -> Result<Value, String> {
        let payload = if skip { json!({ "skip": true }) } else { json!({ "answer": answer.unwrap_or("") }) };
        self.send_json(
            reqwest::Method::POST,
            &format!("/api/sessions/{session_id}/questions/{question_id}"),
            Some(&payload),
            None,
            "answer_question",
        )
        .await
    }

    pub async fn upload_session_file(
        &self,
        session_id: &str,
        filename: &str,
        mime: &str,
        bytes: Vec<u8>,
    ) -> Result<String, String> {
        let part = reqwest::multipart::Part::bytes(bytes)
            .file_name(filename.to_string())
            .mime_str(mime)
            .unwrap_or_else(|_| {
                reqwest::multipart::Part::bytes(Vec::new()).file_name(filename.to_string())
            });
        let form = reqwest::multipart::Form::new().part("file", part);
        let res = self
            .auth(self.http.post(format!(
                "{}/api/sessions/{session_id}/upload",
                self.base_url
            )))
            .multipart(form)
            .send()
            .await
            .map_err(|e| format!("upload_session_file failed: {e}"))?;
        let status = res.status();
        let body: Value = res.json().await.unwrap_or_else(|_| json!({}));
        if !status.is_success() {
            return Err(body["error"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| format!("upload_session_file HTTP {status}")));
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
        let mut payload = json!({
            "purpose": purpose,
            "instructions": instructions,
            "input": input,
            "schema": schema,
            "timeout_ms": timeout_ms.clamp(200, 15_000),
        });
        if !models.is_empty() {
            payload["models"] = json!(models);
        }
        let res = self
            .auth(self.http.post(format!("{}/api/decide", self.base_url)))
            .timeout(Duration::from_millis(timeout_ms.clamp(200, 15_000) + 2000))
            .json(&payload)
            .send()
            .await
            .map_err(|e| format!("decide failed: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("decide HTTP {}", res.status()));
        }
        res.json::<DecideResponse>()
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn get_json(&self, path: &str, timeout_secs: u64) -> Result<Value, String> {
        self.send_json(reqwest::Method::GET, path, None, Some(timeout_secs), path)
            .await
    }

    pub async fn get_owner_profile(&self) -> Result<Value, String> {
        self.get_json("/api/owner-profile", 45).await
    }

    pub async fn put_owner_profile(&self, profile: &Value) -> Result<Value, String> {
        self.send_json(reqwest::Method::PUT, "/api/owner-profile", Some(profile), None, "put_owner_profile")
            .await
    }

    pub async fn delete_owner_profile(&self) -> Result<(), String> {
        self.send_json(reqwest::Method::DELETE, "/api/owner-profile", None, None, "delete_owner_profile")
            .await
            .map(|_| ())
    }

    pub async fn list_schedules(&self) -> Result<Value, String> {
        self.get_json("/api/schedules", 45).await
    }

    pub async fn create_schedule(&self, spec: &Value) -> Result<Value, String> {
        let payload = if spec.get("op").is_some() { spec.clone() } else { json!({ "op": "create", "job": spec }) };
        self.send_json(reqwest::Method::POST, "/api/schedules", Some(&payload), None, "create_schedule")
            .await
    }

    pub async fn delete_schedule(&self, id: &str) -> Result<(), String> {
        self.send_json(reqwest::Method::POST, "/api/schedules", Some(&json!({ "op": "delete", "id": id })), None, "delete_schedule")
            .await
            .map(|_| ())
    }

    pub async fn list_notifications(&self) -> Result<Value, String> {
        self.get_json("/api/notifications", 10).await
    }

    pub async fn mark_notification_read(&self, id: &str) -> Result<(), String> {
        self.send_json(reqwest::Method::POST, &format!("/api/notifications/{id}/read"), Some(&json!({})), None, "mark_notification_read")
            .await
            .map(|_| ())
    }

    pub async fn list_models(&self) -> Result<Value, String> {
        self.get_json("/api/models", 8).await
    }

    pub async fn list_mcp(&self) -> Result<Value, String> {
        self.get_json("/api/mcp", 8).await
    }

    pub async fn integration_status(&self, provider: &str) -> Result<Value, String> {
        self.get_json(&format!("/api/integrations/{provider}"), 8)
            .await
    }

    pub async fn proxy_raw(
        &self,
        method: reqwest::Method,
        subpath: &str,
        query: Option<&str>,
        body: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<(u16, Option<String>, Option<String>, Vec<u8>), String> {
        self.proxy_raw_with_headers(method, subpath, query, body, content_type, &[])
            .await
    }

    pub async fn proxy_raw_with_headers(
        &self,
        method: reqwest::Method,
        subpath: &str,
        query: Option<&str>,
        body: Vec<u8>,
        content_type: Option<&str>,
        extra_headers: &[(String, String)],
    ) -> Result<(u16, Option<String>, Option<String>, Vec<u8>), String> {
        let no_redirect = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(50))
            .build()
            .map_err(|e| e.to_string())?;
        let mut url = format!("{}/api/{}", self.base_url, subpath.trim_start_matches('/'));
        if let Some(q) = query.filter(|s| !s.is_empty()) {
            url.push('?');
            url.push_str(q);
        }
        let mut req = no_redirect.request(method, url);
        if !self.token.is_empty() {
            req = req.bearer_auth(&self.token);
        }
        if let Some(ct) = content_type {
            req = req.header(reqwest::header::CONTENT_TYPE, ct);
        }
        for (k, v) in extra_headers {
            req = req.header(k.as_str(), v.as_str());
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        let res = req
            .send()
            .await
            .map_err(|e| format!("Kageha proxy failed: {e}"))?;
        let status = res.status().as_u16();
        let ct = res
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let location = res
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let bytes = res.bytes().await.map_err(|e| e.to_string())?.to_vec();
        Ok((status, ct, location, bytes))
    }
}

/// Optional local child-process supervisor for `kageha-loop` (and sibling `kageha-browser`)
/// when running in single-owner local mode.
pub struct KagehaSupervisor {
    child: Child,
    browser_child: Option<Child>,
    pub url: String,
    pub token: String,
}

fn discover_sibling_browser_bin(loop_bin: &std::path::Path) -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("KAGEHA_BROWSER_BIN") {
        let p = PathBuf::from(explicit.trim());
        if p.is_file() {
            return Some(p);
        }
    }
    let canon = std::fs::canonicalize(loop_bin).ok();
    let found = [loop_bin.parent(), canon.as_deref().and_then(|p| p.parent())]
        .into_iter()
        .flatten()
        .map(|dir| dir.join("kageha-browser"))
        .find(|p| p.is_file());
    found
}

fn discover_chromium_bin() -> Option<PathBuf> {
    std::env::var("KAGEHA_CHROMIUM_BIN")
        .ok()
        .map(|s| PathBuf::from(s.trim()))
        .filter(|p| p.is_file())
        .or_else(|| {
            [
                "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
                "/Applications/Chromium.app/Contents/MacOS/Chromium",
                "/Applications/Brave Browser.app/Contents/MacOS/Brave Browser",
                "/usr/bin/google-chrome",
                "/usr/bin/chromium",
                "/usr/bin/chromium-browser",
            ]
            .into_iter()
            .map(PathBuf::from)
            .find(|p| p.is_file())
        })
}

async fn maybe_spawn_browser(
    loop_bin: &std::path::Path,
    data_dir: &std::path::Path,
) -> (Option<Child>, Option<PathBuf>) {
    if std::env::var_os("KAGEHA_BROWSER_STATE_DIR").is_some() {
        return (None, None);
    }
    let Some(browser_bin) = discover_sibling_browser_bin(loop_bin) else {
        return (None, None);
    };
    let state_dir = data_dir.join("browser-standalone");
    if std::fs::create_dir_all(&state_dir).is_err() {
        return (None, None);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700));
    }
    let daemon_json = state_dir.join("daemon.json");
    let _ = std::fs::remove_file(&daemon_json);

    let mut bcmd = Command::new(&browser_bin);
    bcmd.arg("--state-dir")
        .arg(&state_dir)
        .arg("--instance-id")
        .arg("yori")
        .arg("--application-id")
        .arg("yori")
        .arg("--standalone")
        .arg("on")
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true);
    if let Some(chrome) = discover_chromium_bin() {
        bcmd.arg("--chromium").arg(chrome);
    }
    if std::path::Path::new("/usr/bin/curl").is_file() {
        bcmd.arg("--curl").arg("/usr/bin/curl");
    }

    let Ok(mut child) = bcmd.spawn() else {
        return (None, None);
    };
    for _ in 0..40 {
        if daemon_json.is_file() {
            return (Some(child), Some(state_dir));
        }
        if let Ok(Some(_)) = child.try_wait() {
            return (None, None);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!(
        "Warning: kageha-browser ({}) did not write daemon.json in time; continuing without managed browser.",
        browser_bin.display()
    );
    let _ = child.kill().await;
    (None, None)
}

/// Ensures a private 32-byte `vault.key` (0600) for Kageha's `KAGEHA_CREDENTIAL_KEY_FILE`
/// (matching Kageha Personal) so macOS Keychain never locks across `kageha-loop` rebuilds.
/// Preserves existing Keychain-backed vaults when `credentials/vault.sqlite` already exists without `vault.key`.
fn resolve_or_create_vault_key(
    data_dir: &std::path::Path,
    state_dir: &std::path::Path,
) -> Result<Option<PathBuf>, String> {
    if std::env::var_os("KAGEHA_CREDENTIAL_KEY_FILE").is_some()
        || std::env::var_os("KAGEHA_CREDENTIAL_BACKENDS").is_some()
    {
        return Ok(None);
    }
    let key_path = data_dir.join("vault.key");
    if key_path.exists() {
        return Ok(Some(key_path));
    }
    let legacy_vault = state_dir.join("credentials").join("vault.sqlite");
    if legacy_vault.exists() {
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
    let mut f = opts
        .open(&key_path)
        .map_err(|e| format!("Failed to create {}: {e}", key_path.display()))?;
    f.write_all(&raw)
        .map_err(|e| format!("Failed to write {}: {e}", key_path.display()))?;
    Ok(Some(key_path))
}

pub(crate) fn parse_listening_addr(line: &str) -> Option<String> {
    let lower = line.to_ascii_lowercase();
    let idx = lower.find("listening on ")?;
    let token = line[idx + "listening on ".len()..]
        .split_whitespace()
        .next()?
        .trim_end_matches(&['.', ',', ';'][..]);
    let host_port = token
        .strip_prefix("http://")
        .or_else(|| token.strip_prefix("https://"))
        .unwrap_or(token);
    let (host, port) = host_port.rsplit_once(':')?;
    if host.is_empty() || port.parse::<u16>().is_err() {
        return None;
    }
    Some(if token.starts_with("http://") || token.starts_with("https://") {
        token.to_string()
    } else {
        format!("http://{token}")
    })
}

fn spawn_output_watcher<R>(
    reader: R,
    discovered: Arc<StdMutex<Option<String>>>,
    last_err: Option<Arc<StdMutex<Option<String>>>>,
) where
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
                    eprintln!("{line}");
                }
            }
        }
    });
}

impl KagehaSupervisor {
    pub async fn spawn(
        bin: PathBuf,
        workspace: PathBuf,
        data_dir: PathBuf,
        resource_dir: Option<PathBuf>,
    ) -> Result<Self, String> {
        std::fs::create_dir_all(&workspace).map_err(|e| e.to_string())?;
        std::fs::create_dir_all(&data_dir).map_err(|e| e.to_string())?;
        let token = crate::auth::random_token(24);
        let ready_file = data_dir.join(format!("kageha-ready-{}.txt", std::process::id()));
        let _ = std::fs::remove_file(&ready_file);

        let (browser_child, browser_state_dir) = maybe_spawn_browser(&bin, &data_dir).await;

        let state_dir = data_dir.join("kageha-state");
        std::fs::create_dir_all(&state_dir).map_err(|e| e.to_string())?;
        let vault_key = resolve_or_create_vault_key(&data_dir, &state_dir)?;
        let mut cmd = Command::new(&bin);
        cmd.arg("serve")
            .arg(&workspace)
            .arg(&state_dir)
            .arg("127.0.0.1:0")
            .env("KAGEHA_SERVER_TOKEN", &token)
            .env("KAGEHA_LOCAL_READY_FILE", &ready_file)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(key_path) = vault_key {
            cmd.env("KAGEHA_CREDENTIAL_KEY_FILE", key_path);
        }
        if let Some(bdir) = browser_state_dir {
            cmd.env("KAGEHA_BROWSER_STATE_DIR", bdir);
        }
        if let Some(res_dir) = resource_dir {
            cmd.env("KAGEHA_RESOURCE_DIR", &res_dir)
                .env("KAGEHA_RESOURCE_ROOT", &res_dir);
        }
        if std::env::var("GEMINI_API_KEY")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .is_none()
        {
            if let Ok(google_key) = std::env::var("GOOGLE_API_KEY") {
                if !google_key.trim().is_empty() {
                    cmd.env("GEMINI_API_KEY", google_key.trim());
                }
            }
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("Failed to spawn kageha-loop ({}): {e}", bin.display()))?;

        let discovered = Arc::new(StdMutex::new(None));
        let last_err = Arc::new(StdMutex::new(None));
        if let Some(stdout) = child.stdout.take() {
            spawn_output_watcher(stdout, discovered.clone(), None);
        }
        if let Some(stderr) = child.stderr.take() {
            spawn_output_watcher(stderr, discovered.clone(), Some(last_err.clone()));
        }

        // Wait up to 15s for KAGEHA_LOCAL_READY_FILE or `listening on <addr>` output
        for _ in 0..150 {
            let ready_url = std::fs::read_to_string(&ready_file)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .map(|addr| {
                    let _ = std::fs::remove_file(&ready_file);
                    if addr.starts_with("http://") || addr.starts_with("https://") {
                        addr
                    } else {
                        format!("http://{addr}")
                    }
                })
                .or_else(|| discovered.lock().ok().and_then(|g| g.clone()));
            if let Some(url) = ready_url {
                return Ok(Self {
                    child,
                    browser_child,
                    url,
                    token,
                });
            }
            if let Ok(Some(status)) = child.try_wait() {
                if let Some(mut b) = browser_child {
                    let _ = b.kill().await;
                }
                let detail = last_err
                    .lock()
                    .ok()
                    .and_then(|g| g.clone())
                    .map(|l| format!(": {l}"))
                    .unwrap_or_default();
                return Err(format!("local kageha-loop exited early ({status}){detail}"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if let Some(mut b) = browser_child {
            let _ = b.kill().await;
        }
        Err("Timed out waiting for local kageha-loop to become ready".into())
    }

    pub async fn shutdown(mut self) {
        let _ = self.child.kill().await;
        if let Some(mut b) = self.browser_child.take() {
            let _ = b.kill().await;
        }
    }
}

/// Manages isolated per-tenant `kageha-loop` worker processes in Hub mode.
/// Each tenant gets its own `workspace/`, `kageha-state/`, private `0600` `vault.key`,
/// unique `KAGEHA_SERVER_TOKEN`, and ephemeral localhost port.
#[derive(Default)]
pub struct WorkerPool {
    inner: tokio::sync::Mutex<std::collections::HashMap<String, KagehaSupervisor>>,
}

impl WorkerPool {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn ensure_worker(
        &self,
        tenant_id: &str,
        worker_data_dir: &std::path::Path,
        cfg: &crate::config::Config,
    ) -> Result<(String, String), String> {
        {
            let mut guard = self.inner.lock().await;
            if let Some(sup) = guard.get_mut(tenant_id) {
                if sup.child.try_wait().ok().flatten().is_none() {
                    return Ok((sup.url.clone(), sup.token.clone()));
                }
                if let Some(dead) = guard.remove(tenant_id) {
                    dead.shutdown().await;
                }
            }
        }
        let bin = cfg
            .kageha_bin
            .clone()
            .ok_or_else(|| "KAGEHA_BIN is not configured for managed worker spawning".to_string())?;
        let workspace = worker_data_dir.join("workspace");
        let sup = KagehaSupervisor::spawn(
            bin,
            workspace,
            worker_data_dir.to_path_buf(),
            cfg.kageha_resource_dir.clone(),
        )
        .await?;
        let pair = (sup.url.clone(), sup.token.clone());
        let mut guard = self.inner.lock().await;
        if let Some(prev) = guard.insert(tenant_id.to_string(), sup) {
            prev.shutdown().await;
        }
        Ok(pair)
    }

    pub async fn stop_worker(&self, tenant_id: &str) -> bool {
        let removed = self.inner.lock().await.remove(tenant_id);
        match removed {
            Some(sup) => {
                sup.shutdown().await;
                true
            }
            None => false,
        }
    }

    pub async fn list_workers(&self) -> Vec<Value> {
        let mut guard = self.inner.lock().await;
        let mut out = Vec::with_capacity(guard.len());
        for (tenant_id, sup) in guard.iter_mut() {
            let running = sup.child.try_wait().ok().flatten().is_none();
            out.push(json!({
                "tenant_id": tenant_id,
                "url": sup.url,
                "running": running,
            }));
        }
        out
    }

    pub async fn shutdown_all(&self) {
        let drained: Vec<KagehaSupervisor> =
            self.inner.lock().await.drain().map(|(_, v)| v).collect();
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
