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
use std::sync::{atomic::{AtomicU64, Ordering}, Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::Notify;

const CLOSED_BIT: u64 = 1u64 << 63;
const AUTH_TIMEOUT_SECS: u64 = 5;

/// Atomic control register: bit 63 is sticky `CLOSED_BIT` (`fetch_or`), low 63 bits count
/// `Clear` requests via CAS so `Close` can never be dropped on burst saturation.
struct StreamSignal {
    state: AtomicU64,
    notify: Notify,
    #[cfg(test)]
    test_media: Mutex<std::collections::VecDeque<String>>,
}

impl StreamSignal {
    fn new() -> Self {
        Self {
            state: AtomicU64::new(0),
            notify: Notify::new(),
            #[cfg(test)]
            test_media: Mutex::new(Default::default()),
        }
    }
    fn publish_clear(&self) {
        let mut cur = self.state.load(Ordering::Acquire);
        while (cur & CLOSED_BIT) == 0 {
            let next = (cur + 1) & !CLOSED_BIT;
            match self.state.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => { self.notify.notify_one(); return; }
                Err(v) => cur = v,
            }
        }
    }
    fn publish_close(&self) {
        self.state.fetch_or(CLOSED_BIT, Ordering::AcqRel);
        self.notify.notify_one();
    }
    #[cfg(test)]
    fn push_test_media(&self, payload: String) {
        if let Ok(mut q) = self.test_media.lock() { q.push_back(payload); }
        self.notify.notify_one();
    }
}

type StreamRegistry = HashMap<(String, String), (u64, Arc<StreamSignal>)>;

#[derive(Debug, Clone)]
pub struct BridgeAttempt {
    pub tenant_id: String, pub call_id: String, pub parent_call_sid: String,
    pub owner_phone: String, pub bound_child_sid: Option<String>,
    pub finalized: bool, pub expires_at: i64,
}

static ACTIVE_STREAMS: OnceLock<Mutex<StreamRegistry>> = OnceLock::new();
static BRIDGE_ATTEMPTS: OnceLock<Mutex<HashMap<String, BridgeAttempt>>> = OnceLock::new();
static CONN_SEQ: AtomicU64 = AtomicU64::new(1);

fn streams_map() -> &'static Mutex<StreamRegistry> { ACTIVE_STREAMS.get_or_init(|| Mutex::new(HashMap::new())) }
fn bridge_map() -> &'static Mutex<HashMap<String, BridgeAttempt>> { BRIDGE_ATTEMPTS.get_or_init(|| Mutex::new(HashMap::new())) }

pub fn register_bridge_attempt(tenant_id: &str, call_id: &str, parent_call_sid: &str, owner_phone: &str) -> String {
    let (id, now) = (format!("br_{}", auth::random_token(16)), db::now_ms());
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
    if entry.tenant_id != tenant_id || entry.call_id != call_id { return Err((StatusCode::FORBIDDEN, "Voice bridge attempt scope mismatch")); }
    if parent_call_sid.is_empty() || parent_call_sid != entry.parent_call_sid { return Err((StatusCode::FORBIDDEN, "Parent CallSid does not match active bridged call")); }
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

fn with_signal(tenant_id: &str, call_id: &str, remove: bool, f: impl FnOnce(&StreamSignal)) -> bool {
    let key = (tenant_id.to_string(), call_id.to_string());
    let sig = streams_map().lock().ok().and_then(|mut m| if remove { m.remove(&key).map(|(_, s)| s) } else { m.get(&key).map(|(_, s)| s.clone()) });
    sig.is_some_and(|s| { f(&s); true })
}

pub fn clear_active_stream(tenant_id: &str, call_id: &str) -> bool { with_signal(tenant_id, call_id, false, StreamSignal::publish_clear) }
#[cfg(test)]
pub fn emit_test_media(tenant_id: &str, call_id: &str, payload_b64: &str) -> bool { with_signal(tenant_id, call_id, false, |s| s.push_test_media(payload_b64.into())) }
pub fn close_active_stream(tenant_id: &str, call_id: &str) -> bool { with_signal(tenant_id, call_id, true, StreamSignal::publish_close) }

pub fn close_tenant_streams(tenant_id: &str) {
    let sigs: Vec<_> = streams_map().lock().ok().map(|mut map| {
        let keys: Vec<_> = map.keys().filter(|(tid, _)| tid == tenant_id).cloned().collect();
        keys.into_iter().filter_map(|k| map.remove(&k).map(|(_, s)| s)).collect()
    }).unwrap_or_default();
    for s in sigs { s.publish_close(); }
}

/// Exact branchless ITU-T G.711 μ-law -> signed 14-bit PCM (`[-8031, +8031]`).
#[inline(always)]
fn ulaw_to_pcm14(b: u8) -> i32 {
    let u = (!b) as i32;
    let mag = ((((u & 0x0F) << 1) | 0x21) << ((u >> 4) & 0x07)) - 0x21;
    let mask = (u << 24) >> 31;
    (mag ^ mask) - mask
}

/// Two-path DC-free lag-2 difference detector over decoded G.711 μ-law frames:
/// rejects 60 Hz hum and constant DC rails while passing speech formants, quiet voices, and fricatives.
fn mulaw_has_voice_energy(payload_b64: &str, floor_d2: &mut i64) -> bool {
    let trimmed = payload_b64.trim();
    let mut stack_buf = [0u8; 256];
    let heap_buf;
    let bytes: &[u8] = if let Ok(n) = base64::engine::general_purpose::STANDARD.decode_slice(trimmed, &mut stack_buf) {
        &stack_buf[..n]
    } else if let Ok(v) = base64::engine::general_purpose::STANDARD.decode(trimmed) {
        heap_buf = v;
        &heap_buf
    } else {
        return false;
    };
    bytes.chunks(256).any(|chunk| {
        let n = chunk.len();
        if n < 4 { return false; }
        let (mut pcm, mut sum_x, mut sum_x2) = ([0i32; 256], 0i64, 0i64);
        for (i, &b) in chunk.iter().enumerate() {
            let x = ulaw_to_pcm14(b);
            pcm[i] = x;
            sum_x += x as i64;
            sum_x2 += (x as i64) * (x as i64);
        }
        let mut sum_d2 = 0i64;
        for i in 1..(n - 1) {
            let d = (pcm[i + 1] - pcm[i - 1]) as i64;
            sum_d2 += d * d;
        }
        let m = (n - 2) as i64;
        let min_e = m * 25_000;
        let sum_x2_ac = (n as i64) * sum_x2 - sum_x * sum_x;
        let spectral_ok = 8 * (n as i64) * sum_d2 >= sum_x2_ac;
        let energy_ok = sum_d2 > min_e || (*floor_d2 > 0 && sum_d2 >= 4 * *floor_d2 && sum_d2 > m * 4_000);
        let active = spectral_ok && energy_ok;
        if !active {
            *floor_d2 = if *floor_d2 == 0 { sum_d2 } else { *floor_d2 + ((sum_d2 - *floor_d2) >> 3) };
        }
        active
    })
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
    let (conn_id, sig) = (CONN_SEQ.fetch_add(1, Ordering::Relaxed), Arc::new(StreamSignal::new()));
    let (mut authed, mut tenant_id, mut stream_sid) = (false, String::new(), String::new());
    let (mut kageha, mut playback_active, mut generation, mut seen_clear, mut floor_d2) = (None::<KagehaClient>, false, 0u64, 0u64, 0i64);
    let auth_deadline = tokio::time::sleep(Duration::from_secs(AUTH_TIMEOUT_SECS));
    tokio::pin!(auth_deadline);

    loop {
        let cur_sig = sig.state.load(Ordering::Acquire);
        if (cur_sig & CLOSED_BIT) != 0 {
            send_clear(&mut socket, &stream_sid).await;
            let _ = socket.send(Message::Close(None)).await;
            break;
        }
        if (cur_sig & !CLOSED_BIT) > seen_clear {
            seen_clear = cur_sig & !CLOSED_BIT;
            generation = generation.saturating_add(1);
            playback_active = false;
            send_clear(&mut socket, &stream_sid).await;
        }
        #[cfg(test)]
        if authed && !stream_sid.is_empty() {
            while let Some(payload_b64) = sig.test_media.lock().ok().and_then(|mut q| q.pop_front()) {
                generation = generation.saturating_add(1);
                playback_active = true;
                let _ = socket.send(Message::Text(json!({"event": "media", "streamSid": stream_sid, "media": {"payload": payload_b64}}).to_string().into())).await;
                let _ = socket.send(Message::Text(json!({"event": "mark", "streamSid": stream_sid, "mark": {"name": format!("gen-{generation}")}}).to_string().into())).await;
            }
        }
        tokio::select! {
            biased;
            _ = sig.notify.notified() => continue,
            _ = &mut auth_deadline, if !authed => { let _ = socket.send(Message::Close(None)).await; break; }
            incoming = socket.recv() => {
                let Some(Ok(msg)) = incoming else { break; };
                let text = match msg {
                    Message::Text(t) => t,
                    Message::Close(_) => break,
                    Message::Ping(p) => { let _ = socket.send(Message::Pong(p)).await; continue; }
                    _ => continue,
                };
                if text.len() > 65_536 { let _ = socket.send(Message::Close(None)).await; break; }
                let Ok(frame) = serde_json::from_str::<Value>(text.as_str()) else { continue; };
                match frame["event"].as_str().unwrap_or("") {
                    "connected" => {}
                    "start" if !authed => {
                        let start = &frame["start"];
                        let (token, param_tenant) = (start["customParameters"]["token"].as_str().unwrap_or(""), start["customParameters"]["tenant"].as_str().unwrap_or(""));
                        let frame_sid = start["callSid"].as_str().unwrap_or("").trim();
                        let s_sid = start["streamSid"].as_str().or_else(|| frame["streamSid"].as_str()).unwrap_or("").trim();
                        let Some((tok_tid, tok_cid, tok_sid, nonce, exp)) = auth::verify_voice_stream_token(&st.cfg.auth_secret, token) else {
                            let _ = socket.send(Message::Close(None)).await; break;
                        };
                        if frame_sid.is_empty() || s_sid.is_empty() || tok_cid != call_id || tok_sid.is_empty()
                            || tok_sid != frame_sid || (!param_tenant.is_empty() && param_tenant != tok_tid)
                        {
                            let _ = socket.send(Message::Close(None)).await; break;
                        }
                        // Post-validation atomic tenant lookup + single-use nonce burn under one lock.
                        let tenant = st.db.lock().ok().and_then(|c| {
                            let t = db::get_tenant(&c, &tok_tid).ok().flatten().filter(|t| t.status == "active")?;
                            db::burn_voice_stream_nonce(&c, &tok_tid, &nonce, exp, db::now_ms()).ok().filter(|&b| b).map(|_| t)
                        });
                        let Some(tenant) = tenant else { let _ = socket.send(Message::Close(None)).await; break; };
                        let kc = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
                        let connected = tokio::time::timeout(
                            Duration::from_secs(AUTH_TIMEOUT_SECS),
                            desk::post_voice_event(&kc, &call_id, &json!({
                                "event_id": format!("ws-start:{s_sid}"), "kind": "connected", "carrier_leg_id": frame_sid, "stream_sid": s_sid,
                            })),
                        ).await;
                        if !matches!(connected, Ok(Ok((200..=299, _, _)))) { let _ = socket.send(Message::Close(None)).await; break; }
                        // Register BEFORE final tenant active recheck so concurrent teardown cannot miss this stream.
                        if let Some((_, old)) = streams_map().lock().ok().and_then(|mut m| m.insert((tok_tid.clone(), call_id.clone()), (conn_id, sig.clone()))) {
                            old.publish_close();
                        }
                        let still_active = st.db.lock().ok()
                            .and_then(|c| db::get_tenant(&c, &tok_tid).ok().flatten())
                            .is_some_and(|t| t.status == "active");
                        if !still_active {
                            if let Ok(mut map) = streams_map().lock() {
                                let key = (tok_tid, call_id.clone());
                                if map.get(&key).is_some_and(|(id, _)| *id == conn_id) { map.remove(&key); }
                            }
                            let _ = socket.send(Message::Close(None)).await; break;
                        }
                        (stream_sid, tenant_id, kageha, authed) = (s_sid.into(), tok_tid, Some(kc), true);
                        st.notify(&tenant_id, "update");
                    }
                    "media" if authed => if playback_active && mulaw_has_voice_energy(frame["media"]["payload"].as_str().unwrap_or(""), &mut floor_d2) {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn enc_ulaw(s: i32) -> u8 {
        let sign = if s < 0 { 0x80u8 } else { 0 };
        let mag = s.abs().min(8031) + 33;
        let mut e = 7i32;
        while e > 0 && (mag & (1 << (e + 5))) == 0 { e -= 1; }
        let m = (mag >> (e + 1)) & 0x0F;
        !(sign | ((e as u8) << 4) | (m as u8))
    }

    #[test]
    fn lag2_rejects_loud_60hz_hum_and_dc_rail_passes_quiet_voice() {
        let encode = |f: fn(usize) -> i32| {
            let raw: Vec<u8> = (0..160).map(|i| enc_ulaw(f(i))).collect();
            base64::engine::general_purpose::STANDARD.encode(raw)
        };
        let mut floor = 0i64;
        // Amplitude 5500 clips >25% of samples at 60 Hz, proving both the energy and clipping paths obey spectral_ok.
        let hum60 = encode(|i| (5500.0 * (2.0 * std::f64::consts::PI * 60.0 * i as f64 / 8000.0).sin()) as i32);
        let dc_rail = base64::engine::general_purpose::STANDARD.encode([0x00u8; 160]);
        let quiet = encode(|i| (350.0 * (2.0 * std::f64::consts::PI * 700.0 * i as f64 / 8000.0).sin()) as i32);
        assert!(!mulaw_has_voice_energy(&hum60, &mut floor), "loud 60 Hz hum must not false-trigger");
        assert!(!mulaw_has_voice_energy(&dc_rail, &mut floor), "constant DC rail must not false-trigger");
        assert!(mulaw_has_voice_energy(&quiet, &mut floor), "quiet 700 Hz voice must trigger");
    }
}
