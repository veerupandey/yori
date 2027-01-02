use crate::auth;
use crate::db;
use axum::http::StatusCode;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

#[derive(Debug, Clone)]
pub struct BridgeAttempt {
    pub tenant_id: String,
    pub call_id: String,
    pub parent_call_sid: String,
    pub owner_phone: String,
    pub bound_child_sid: Option<String>,
    pub finalized: bool,
    pub expires_at: i64,
}

static BRIDGE_ATTEMPTS: OnceLock<Mutex<HashMap<String, BridgeAttempt>>> = OnceLock::new();
fn bridge_map() -> &'static Mutex<HashMap<String, BridgeAttempt>> {
    BRIDGE_ATTEMPTS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn register_bridge_attempt(tenant_id: &str, call_id: &str, parent_call_sid: &str, owner_phone: &str) -> String {
    let (id, now) = (format!("br_{}", auth::random_token(16)), db::now_ms());
    if let Ok(mut map) = bridge_map().lock() {
        map.retain(|_, v| v.expires_at > now);
        map.insert(id.clone(), BridgeAttempt {
            tenant_id: tenant_id.into(),
            call_id: call_id.into(),
            parent_call_sid: parent_call_sid.into(),
            owner_phone: owner_phone.into(),
            bound_child_sid: None,
            finalized: false,
            expires_at: now + 1_800_000,
        });
    }
    id
}

pub fn validate_bridge_callback(
    attempt_id: &str, tenant_id: &str, call_id: &str, parent_call_sid: &str, child_call_sid: &str, terminal_outcome: bool,
) -> Result<BridgeAttempt, (StatusCode, &'static str)> {
    let now = db::now_ms();
    let mut map = bridge_map().lock().map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Bridge state unavailable"))?;
    map.retain(|_, v| v.expires_at > now);
    let entry = map.get_mut(attempt_id).ok_or((StatusCode::UNAUTHORIZED, "Invalid or expired voice bridge attempt"))?;
    if entry.tenant_id != tenant_id || entry.call_id != call_id {
        return Err((StatusCode::FORBIDDEN, "Voice bridge attempt scope mismatch"));
    }
    if parent_call_sid.is_empty() || parent_call_sid != entry.parent_call_sid {
        return Err((StatusCode::FORBIDDEN, "Parent CallSid does not match active bridged call"));
    }
    if entry.finalized {
        return Err((StatusCode::CONFLICT, "Voice bridge attempt is already finalized"));
    }
    if !child_call_sid.is_empty() {
        match entry.bound_child_sid.as_deref() {
            Some(bound) if bound != child_call_sid => {
                return Err((StatusCode::CONFLICT, "Callback child CallSid does not match active bridge attempt"));
            }
            None => entry.bound_child_sid = Some(child_call_sid.into()),
            _ => {}
        }
    }
    if terminal_outcome {
        entry.finalized = true;
    }
    Ok(entry.clone())
}
