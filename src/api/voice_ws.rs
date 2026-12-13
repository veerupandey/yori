use crate::api::{desk, AppState};
use crate::auth;
use crate::db;
use crate::kageha::KagehaClient;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{atomic::{AtomicU64, Ordering}, Mutex, OnceLock};
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub enum StreamControl {
    ClearPlayback,
    #[cfg(test)]
    EmitMedia(String),
    Close,
}

type StreamRegistry = HashMap<(String, String), (u64, mpsc::Sender<StreamControl>)>;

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

static ACTIVE_STREAMS: OnceLock<Mutex<StreamRegistry>> = OnceLock::new();
static BRIDGE_ATTEMPTS: OnceLock<Mutex<HashMap<String, BridgeAttempt>>> = OnceLock::new();
static CONN_SEQ: AtomicU64 = AtomicU64::new(1);

fn streams_map() -> &'static Mutex<StreamRegistry> { ACTIVE_STREAMS.get_or_init(|| Mutex::new(HashMap::new())) }
fn bridge_map() -> &'static Mutex<HashMap<String, BridgeAttempt>> { BRIDGE_ATTEMPTS.get_or_init(|| Mutex::new(HashMap::new())) }

pub fn register_bridge_attempt(tenant_id: &str, call_id: &str, parent_call_sid: &str, owner_phone: &str) -> String {
    let id = format!("br_{}", auth::random_token(16));
    let now = db::now_ms();
    if let Ok(mut map) = bridge_map().lock() {
        map.retain(|_, v| v.expires_at > now);
        map.insert(id.clone(), BridgeAttempt {
            tenant_id: tenant_id.into(), call_id: call_id.into(), parent_call_sid: parent_call_sid.into(),
            owner_phone: owner_phone.into(), bound_child_sid: None, finalized: false, expires_at: now + 1_800_000,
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
    if entry.finalized { return Err((StatusCode::CONFLICT, "Voice bridge attempt is already finalized")); }
    if !child_call_sid.is_empty() {
        match entry.bound_child_sid.as_deref() {
            Some(bound) if bound != child_call_sid => return Err((StatusCode::CONFLICT, "Callback child CallSid does not match active bridge attempt")),
            None => entry.bound_child_sid = Some(child_call_sid.into()),
            _ => {}
        }
    }
    if terminal_outcome { entry.finalized = true; }
    Ok(entry.clone())
}

fn send_stream_ctrl(tenant_id: &str, call_id: &str, remove: bool, ctrl: StreamControl) -> bool {
    let key = (tenant_id.to_string(), call_id.to_string());
    let tx = streams_map().lock().ok().and_then(|mut m| {
        if remove { m.remove(&key).map(|(_, t)| t) } else { m.get(&key).map(|(_, t)| t.clone()) }
    });
    tx.is_some_and(|t| t.try_send(ctrl).is_ok())
}

pub fn clear_active_stream(tenant_id: &str, call_id: &str) -> bool { send_stream_ctrl(tenant_id, call_id, false, StreamControl::ClearPlayback) }
#[cfg(test)]
pub fn emit_test_media(tenant_id: &str, call_id: &str, payload_b64: &str) -> bool { send_stream_ctrl(tenant_id, call_id, false, StreamControl::EmitMedia(payload_b64.into())) }
pub fn close_active_stream(tenant_id: &str, call_id: &str) -> bool { send_stream_ctrl(tenant_id, call_id, true, StreamControl::Close) }

pub fn close_tenant_streams(tenant_id: &str) {
    let txs: Vec<_> = streams_map().lock().ok().map(|mut map| {
        let keys: Vec<_> = map.keys().filter(|(tid, _)| tid == tenant_id).cloned().collect();
        keys.into_iter().filter_map(|k| map.remove(&k).map(|(_, tx)| tx)).collect()
    }).unwrap_or_default();
    for tx in txs { let _ = tx.try_send(StreamControl::Close); }
}

fn mulaw_has_voice_energy(payload_b64: &str) -> bool {
    let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(payload_b64.trim()) else { return false; };
    !bytes.is_empty() && bytes.iter().filter(|&&b| ((!b) >> 4) & 0x07 >= 4).count() * 4 >= bytes.len()
}

pub async fn twilio_media_ws(
    State(st): State<AppState>, Path(call_id): Path<String>, headers: HeaderMap, uri: Uri, ws: WebSocketUpgrade,
) -> Response {
    let Some(auth_tok) = st.cfg.twilio.auth_token.as_deref().filter(|s| !s.trim().is_empty()) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let sig = headers.get("x-twilio-signature").and_then(|v| v.to_str().ok()).unwrap_or("");
    let http_base = st.cfg.public_url.trim_end_matches('/');
    let ws_base = http_base.strip_prefix("https://").map(|r| format!("wss://{r}"))
        .or_else(|| http_base.strip_prefix("http://").map(|r| format!("ws://{r}")))
        .unwrap_or_else(|| http_base.to_string());
    let pq = uri.path_and_query().map(|p| p.as_str()).unwrap_or(uri.path());
    if !auth::verify_twilio_signature(auth_tok, &format!("{ws_base}{pq}"), &[], sig)
        && !auth::verify_twilio_signature(auth_tok, &format!("{http_base}{pq}"), &[], sig)
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.on_upgrade(move |socket| handle_twilio_media_socket(st, call_id, socket))
}

async fn send_clear(socket: &mut WebSocket, stream_sid: &str) {
    if !stream_sid.is_empty() {
        let _ = socket.send(Message::Text(json!({"event": "clear", "streamSid": stream_sid}).to_string().into())).await;
    }
}

async fn handle_twilio_media_socket(st: AppState, call_id: String, mut socket: WebSocket) {
    let conn_id = CONN_SEQ.fetch_add(1, Ordering::Relaxed);
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<StreamControl>(32);
    let (mut authed, mut tenant_id, mut stream_sid) = (false, String::new(), String::new());
    let (mut kageha, mut playback_active, mut generation) = (None::<KagehaClient>, false, 0u64);

    loop {
        tokio::select! {
            biased;
            ctrl = ctrl_rx.recv() => match ctrl {
                Some(StreamControl::ClearPlayback) => {
                    generation = generation.saturating_add(1);
                    playback_active = false;
                    send_clear(&mut socket, &stream_sid).await;
                }
                #[cfg(test)]
                Some(StreamControl::EmitMedia(payload_b64)) if authed && !stream_sid.is_empty() => {
                    generation = generation.saturating_add(1);
                    playback_active = true;
                    let _ = socket.send(Message::Text(json!({"event": "media", "streamSid": stream_sid, "media": {"payload": payload_b64}}).to_string().into())).await;
                    let _ = socket.send(Message::Text(json!({"event": "mark", "streamSid": stream_sid, "mark": {"name": format!("gen-{generation}")}}).to_string().into())).await;
                }
                #[cfg(test)]
                Some(StreamControl::EmitMedia(_)) => {}
                Some(StreamControl::Close) | None => {
                    send_clear(&mut socket, &stream_sid).await;
                    let _ = socket.send(Message::Close(None)).await;
                    break;
                }
            },
            incoming = socket.recv() => {
                let Some(Ok(msg)) = incoming else { break; };
                let text = match msg {
                    Message::Text(t) => t.to_string(),
                    Message::Close(_) => break,
                    Message::Ping(p) => { let _ = socket.send(Message::Pong(p)).await; continue; }
                    _ => continue,
                };
                if text.len() > 65_536 { let _ = socket.send(Message::Close(None)).await; break; }
                let Ok(frame) = serde_json::from_str::<Value>(&text) else { continue; };
                match frame["event"].as_str().unwrap_or("") {
                    "connected" => {}
                    "start" if !authed => {
                        let start = &frame["start"];
                        let token = start["customParameters"]["token"].as_str().unwrap_or("");
                        let param_tenant = start["customParameters"]["tenant"].as_str().unwrap_or("");
                        let frame_sid = start["callSid"].as_str().unwrap_or("").trim();
                        let s_sid = start["streamSid"].as_str().or_else(|| frame["streamSid"].as_str()).unwrap_or("").trim();
                        let Some((tok_tid, tok_cid, tok_sid, nonce, exp)) = auth::verify_voice_stream_token(&st.cfg.auth_secret, token) else {
                            let _ = socket.send(Message::Close(None)).await; break;
                        };
                        let burned = st.db.lock().ok().and_then(|c| db::burn_voice_stream_nonce(&c, &tok_tid, &nonce, exp, db::now_ms()).ok()).unwrap_or(false);
                        let tenant = st.db.lock().ok().and_then(|c| db::get_tenant(&c, &tok_tid).ok().flatten()).filter(|t| t.status == "active");
                        if frame_sid.is_empty() || s_sid.is_empty() || tok_cid != call_id || tok_sid.is_empty() || tok_sid != frame_sid
                            || (!param_tenant.is_empty() && param_tenant != tok_tid) || !burned
                        {
                            let _ = socket.send(Message::Close(None)).await; break;
                        }
                        let Some(tenant) = tenant else { let _ = socket.send(Message::Close(None)).await; break; };
                        let kc = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
                        let conn_ok = matches!(desk::post_voice_event(&kc, &call_id, &json!({
                            "event_id": format!("ws-start:{s_sid}"), "kind": "connected", "carrier_leg_id": frame_sid, "stream_sid": s_sid,
                        })).await, Ok((200..=299, _, _)));
                        if !conn_ok { let _ = socket.send(Message::Close(None)).await; break; }
                        (stream_sid, tenant_id, kageha, authed) = (s_sid.into(), tok_tid, Some(kc), true);
                        if let Some((_, old_tx)) = streams_map().lock().ok().and_then(|mut m| m.insert((tenant_id.clone(), call_id.clone()), (conn_id, ctrl_tx.clone()))) {
                            let _ = old_tx.try_send(StreamControl::Close);
                        }
                        st.notify(&tenant_id, "update");
                    }
                    "media" if authed => if playback_active && mulaw_has_voice_energy(frame["media"]["payload"].as_str().unwrap_or("")) {
                        generation = generation.saturating_add(1);
                        playback_active = false;
                        send_clear(&mut socket, &stream_sid).await;
                        if let Some(kc) = kageha.clone() {
                            let (cid, ev_id) = (call_id.clone(), format!("ws-barge:{stream_sid}:{generation}:{}", frame["sequenceNumber"].as_str().unwrap_or("0")));
                            tokio::spawn(async move { let _ = desk::post_voice_event(&kc, &cid, &json!({"event_id": ev_id, "kind": "barge_in"})).await; });
                        }
                        st.notify(&tenant_id, "update");
                    },
                    "mark" if authed => if frame["mark"]["name"].as_str() == Some(format!("gen-{generation}").as_str()) { playback_active = false; },
                    "stop" => break,
                    _ if !authed => { let _ = socket.send(Message::Close(None)).await; break; }
                    _ => {}
                }
            }
        }
    }
    if authed {
        if let Ok(mut map) = streams_map().lock() {
            let key = (tenant_id, call_id);
            if map.get(&key).is_some_and(|(id, _)| *id == conn_id) { map.remove(&key); }
        }
    }
}
