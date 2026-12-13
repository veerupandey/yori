use crate::auth;
use crate::config::Config;
use crate::db::{self, Db, InboundRequestRow, Tenant, ThreadRow};
use crate::kageha::{
    KagehaClient, RequestLookupOutcome, SavedTurnOutcome, SendChatOutcome,
};
use crate::outbound_gate::{self, DeliveryMeta, MessageCategory, OutboundRequest};
use crate::renderer;
use rusqlite::params;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const POLL_INTERVAL_MS: u64 = 450;
const MAX_POLL_DURATION_SECS: u64 = 180;
const RECOVERY_SLICE_SECS: u64 = 6;
const INLINE_LEASE_TTL_MS: i64 = 240_000;
const RECOVERY_LEASE_TTL_MS: i64 = 60_000;
const MAX_INBOUND_REMOTE_BYTES: usize = 16 * 1024 * 1024;
const MAX_OUTBOUND_ARTIFACTS: usize = 10;
const MEDIA_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Debug, Clone)]
pub struct RequestLease {
    pub request_id: String,
    pub lease_generation: i64,
}

#[derive(Clone, Copy)]
pub(crate) struct TurnCtx<'a> {
    pub(crate) db: &'a Db,
    pub(crate) cfg: &'a Config,
    pub(crate) tenant: &'a Tenant,
    pub(crate) kageha: &'a KagehaClient,
    pub(crate) thread: &'a ThreadRow,
}

fn lock_db(db: &Db) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, String> {
    db.lock().map_err(|_| "db poisoned".to_string())
}

fn is_http_url(s: &str) -> bool {
    s.starts_with("https://") || s.starts_with("http://")
}

fn event_kind(ev: &Value) -> &str {
    ev["kind"].as_str().or_else(|| ev["type"].as_str()).unwrap_or("")
}

fn is_live_running(page: &Value, default: bool) -> bool {
    page["turn"]["running"]
        .as_bool()
        .or_else(|| page["running"].as_bool())
        .unwrap_or(default)
}

fn track_event_meta<'a>(
    ev: &'a Value,
    after: &mut i64,
    models: &mut Vec<String>,
    budget: &mut Option<Value>,
) -> (&'a str, &'a Value) {
    if let Some(seq) = ev["sequence"].as_i64().or_else(|| ev["seq"].as_i64()) {
        *after = (*after).max(seq);
    }
    let kind = event_kind(ev);
    let payload = ev.get("payload").unwrap_or(ev);
    if let Some(m) = payload["model"].as_str().filter(|s| !s.is_empty()) {
        if !models.iter().any(|x| x == m) {
            models.push(m.to_string());
        }
    }
    if kind == "request_budget" && payload.is_object() {
        *budget = Some(payload.clone());
    }
    (kind, payload)
}

pub(crate) fn is_otp_like(text: &str) -> bool {
    let t = text.trim();
    let compact: String = t.chars().filter(|c| !matches!(c, ' ' | '-')).collect();
    (4..=8).contains(&compact.len()) && compact.bytes().all(|b| b.is_ascii_digit())
}

fn mark_request_accepted(db: &Db, lease: &RequestLease, turn_id: Option<&str>, after: Option<i64>) {
    if let Ok(conn) = db.lock() {
        let _ = conn.execute(
            "UPDATE inbound_requests
             SET admission_state='accepted', turn_id=COALESCE(?1, turn_id),
                 last_event_seq=MAX(last_event_seq, COALESCE(?2, last_event_seq)),
                 error_detail=NULL, updated_at=?3
             WHERE id=?4 AND lease_generation=?5",
            params![turn_id, after, db::now_ms(), lease.request_id, lease.lease_generation],
        );
    }
}

#[derive(Default)]
struct SavedTurnEvidence {
    budget: Option<Value>,
    unconfirmed_action: Option<String>,
    failure: Option<String>,
}

fn extract_evidence_note(val: &Value) -> Option<String> {
    match val {
        Value::Bool(true) => Some("an external action could not be confirmed".into()),
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Object(map) => {
            first_str(val, &["cause", "summary", "reason", "message", "detail", "action", "error", "code"])
                .map(str::to_string)
                .or_else(|| {
                    map.values()
                        .any(|v| !v.is_null() && v != &Value::Bool(false) && v.as_str().is_none_or(|s| !s.trim().is_empty()))
                        .then(|| "an external action could not be confirmed".into())
                })
        }
        Value::Array(arr) if !arr.is_empty() => arr
            .first()
            .and_then(extract_evidence_note)
            .or_else(|| Some("one or more external actions could not be confirmed".into())),
        _ => None,
    }
}

/// Enforces tenant autonomy on Kageha's session before chat submission. Fails closed whenever
/// a restrictive profile (`ask` / `auto_review`) cannot be acknowledged by Kageha.
async fn ensure_session_permissions(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    autonomy: &str,
    force_sync: bool,
) -> Result<(), String> {
    if autonomy == "full" && !force_sync {
        return Ok(());
    }
    if let Err(err) = ctx.kageha.set_session_permissions(&ctx.thread.kageha_session_id, autonomy).await {
        if autonomy != "full" {
            if let Some(l) = lease {
                update_request_admission(
                    ctx.db,
                    l,
                    Some("rejected"),
                    Some("blocked"),
                    Some(&format!("Could not enforce {autonomy} permission profile: {err}")),
                    None,
                );
            }
            return Err(format!(
                "Could not enforce your {autonomy} permission mode in Kageha ({err}); refusing to run with broader permissions."
            ));
        }
    }
    Ok(())
}

async fn recover_saved_turn(
    kageha: &KagehaClient,
    session_id: &str,
    turn_id: &str,
    text: &mut String,
    attachments: &mut Vec<Value>,
) -> SavedTurnEvidence {
    let SavedTurnOutcome::Found(saved) = kageha.get_saved_turn(session_id, turn_id).await else {
        return SavedTurnEvidence::default();
    };
    if text.is_empty() {
        if let Some(txt) = first_str(&saved, &["answer", "summary", "message", "response"]) {
            *text = txt.to_string();
        }
    }
    collect_artifacts(attachments, &saved, &["files", "artifacts", "turn_artifacts"]);
    SavedTurnEvidence {
        budget: saved.get("request_budget").filter(|v| v.is_object()).cloned(),
        unconfirmed_action: saved.get("unconfirmed_action").and_then(extract_evidence_note),
        failure: saved.get("failure").and_then(extract_evidence_note),
    }
}

fn persist_turn_usage_on_conn(
    conn: &rusqlite::Connection,
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    turn_id: Option<&str>,
    budget: Option<&Value>,
    models: &[String],
) {
    let Some(b) = budget.filter(|v| v.is_object()) else { return };
    let req_id = if let Some(l) = lease {
        let valid = conn
            .query_row(
                "SELECT 1 FROM inbound_requests WHERE id=?1 AND lease_generation=?2",
                params![l.request_id, l.lease_generation],
                |_| Ok(true),
            )
            .unwrap_or(false);
        if !valid {
            return;
        }
        Some(l.request_id.clone())
    } else if let Some(tid) = turn_id.or(ctx.thread.last_turn_id.as_deref()) {
        conn.query_row::<String, _, _>(
            "SELECT id FROM inbound_requests WHERE tenant_id=?1 AND turn_id=?2 ORDER BY created_at DESC LIMIT 1",
            params![ctx.tenant.id, tid],
            |r| r.get(0),
        )
        .ok()
    } else {
        None
    };
    if let Some(rid) = req_id {
        let _ = db::record_inbound_usage(conn, &rid, Some(&ctx.thread.id), b, models);
    }
}

fn persist_turn_usage(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    turn_id: Option<&str>,
    budget: Option<&Value>,
    models: &[String],
) {
    let Some(b) = budget.filter(|v| v.is_object()) else { return };
    if let Ok(conn) = ctx.db.lock() {
        persist_turn_usage_on_conn(&conn, ctx, lease, turn_id, Some(b), models);
    }
}

pub async fn sync_usage_from_kageha(db: &Db, tenant: &Tenant, limit: usize) -> usize {
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    let rows: Vec<(String, Option<String>, String, String)> = db
        .lock()
        .ok()
        .and_then(|conn| {
            let mut s = conn
                .prepare("SELECT id, thread_id, kageha_session_id, turn_id FROM inbound_requests WHERE tenant_id=?1 AND kageha_session_id!='' AND turn_id!='' AND (usage_json IS NULL OR usage_json = '') ORDER BY created_at DESC LIMIT ?2")
                .ok()?;
            s.query_map(params![tenant.id, limit.clamp(1, 200) as i64], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                .ok()
                .map(|it| it.flatten().collect())
        })
        .unwrap_or_default();
    let mut synced = 0;
    for (req_id, thread_id, sid, tid) in rows {
        let (mut after, mut budget, mut models) = (0i64, None, Vec::<String>::new());
        for _ in 0..20 {
            let Ok(page) = kageha.poll_events(&sid, Some(&tid), after, 500).await else { break };
            let prev_after = after;
            if let Some(next_after) = page["next_after"].as_i64() {
                after = after.max(next_after);
            }
            let Some(evs) = page["events"].as_array().filter(|a| !a.is_empty()) else {
                if page["has_more"].as_bool().unwrap_or(false) && after > prev_after { continue; }
                break;
            };
            for ev in evs {
                track_event_meta(ev, &mut after, &mut models, &mut budget);
            }
            if !page["has_more"].as_bool().unwrap_or(false) { break; }
        }
        if let Some(b) = budget {
            if let Ok(conn) = db.lock() {
                if db::record_inbound_usage(&conn, &req_id, thread_id.as_deref(), &b, &models).is_ok() {
                    synced += 1;
                }
            }
        }
    }
    synced
}

async fn ingest_media_item(
    ctx: &TurnCtx<'_>,
    item: &Value,
    http: Option<&reqwest::Client>,
    linq_token: Option<&str>,
    attachments: &mut Vec<Value>,
    warnings: &mut Vec<String>,
) {
    let TurnCtx { db, tenant, kageha, thread, .. } = *ctx;
    if let Some(err) = item["download_error"].as_str().filter(|s| !s.trim().is_empty()) {
        warnings.push(err.trim().to_string());
        return;
    }
    let upload = if let Some(token) = item["token"].as_str().filter(|s| !s.is_empty()) {
        let meta: Option<(String, String, String)> = db.lock().ok().and_then(|conn| {
            conn.query_row(
                "SELECT filename, mime_type, path FROM media_blobs WHERE token=?1 AND tenant_id=?2",
                params![token, tenant.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .ok()
        });
        let Some((filename, mime, path)) = meta else {
            warnings.push("attached file could not be found".into());
            return;
        };
        match tokio::fs::read(&path).await {
            Ok(bytes) => (bytes, infer_mime_for_filename(&filename, &mime), filename),
            Err(_) => {
                warnings.push(format!("{filename}: file could not be read from disk"));
                return;
            }
        }
    } else if let Some(url) = item["url"].as_str().filter(|u| is_http_url(u)) {
        let Some(client) = http else { return };
        match download_inbound_media(client, url, item, linq_token).await {
            Ok(v) => v,
            Err(e) => {
                warnings.push(e);
                return;
            }
        }
    } else {
        if let Some(path) = item["path"].as_str().or_else(|| item.as_str()) {
            attachments.push(json!(path));
        }
        return;
    };
    let (bytes, mime, filename) = upload;
    match kageha.upload_session_file(&thread.kageha_session_id, &filename, &mime, bytes).await {
        Ok(pinned) => attachments.push(json!(pinned)),
        Err(e) => warnings.push(format!("{filename}: {e}")),
    }
}

pub(crate) async fn ingest_inbound_media_for_thread(
    ctx: &TurnCtx<'_>,
    media: &[Value],
) -> (Vec<Value>, Vec<String>) {
    let mut kageha_attachments: Vec<Value> = Vec::new();
    let mut inbound_warnings: Vec<String> = Vec::new();
    if media.is_empty() {
        return (kageha_attachments, inbound_warnings);
    }
    let has_remote_url = media.iter().any(|item| item["url"].as_str().is_some_and(is_http_url));
    let http = has_remote_url.then(|| {
        reqwest::Client::builder().timeout(Duration::from_secs(60)).build().unwrap_or_default()
    });
    let linq_token = if has_remote_url && ctx.thread.channel_id == "linq" {
        ctx.db.lock().ok().and_then(|c| db::resolve_linq_config(&c, &ctx.tenant.id, &ctx.cfg.linq).0.api_token)
    } else {
        None
    };
    for item in media {
        ingest_media_item(ctx, item, http.as_ref(), linq_token.as_deref(), &mut kageha_attachments, &mut inbound_warnings).await;
    }
    (kageha_attachments, inbound_warnings)
}

#[allow(clippy::too_many_arguments)]
pub async fn run_durable_turn(
    db: Db,
    cfg: Arc<Config>,
    tenant: Tenant,
    kageha: KagehaClient,
    thread: ThreadRow,
    req: InboundRequestRow,
    prompt: String,
    media: Vec<Value>,
    preclaimed_lease: Option<RequestLease>,
    queues: Option<Arc<crate::router::ChannelQueues>>,
) -> Result<String, String> {
    let lease = match preclaimed_lease {
        Some(l) => l,
        None => {
            let leased = db::claim_inbound_request_lease(
                &*lock_db(&db)?,
                &req.id,
                "inline",
                INLINE_LEASE_TTL_MS,
                db::now_ms(),
            )
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "Request is already leased by another worker".to_string())?;
            RequestLease { request_id: leased.id, lease_generation: leased.lease_generation }
        }
    };

    let ctx = TurnCtx { db: &db, cfg: &cfg, tenant: &tenant, kageha: &kageha, thread: &thread };
    let autonomy = normalized_autonomy(&tenant.autonomy);
    ensure_session_permissions(&ctx, Some(&lease), autonomy, thread.last_turn_id.is_none()).await?;

    let (kageha_attachments, inbound_warnings) = ingest_inbound_media_for_thread(&ctx, &media).await;

    // Never silently drop failed/oversized inbound attachments.
    if !inbound_warnings.is_empty() && kageha_attachments.is_empty() && prompt.trim().is_empty() {
        let honest_reply = format!(
            "I couldn't ingest that attachment: {}. Please resend a file under 16 MB or upload it in Owner Desk -> Files.",
            inbound_warnings.join("; ")
        );
        return finish_turn(&ctx, Some(&lease), thread.last_event_seq, "failed", &honest_reply, &[]).await;
    }

    let has_voice_note = media.iter().any(|item| {
        item["kind"].as_str() == Some("audio")
            || item["mime_type"].as_str().is_some_and(|m| m.starts_with("audio/"))
    });
    let base_prompt = if prompt.trim().is_empty() && has_voice_note && !kageha_attachments.is_empty() {
        "[Voice note attached — listen/transcribe and respond to the owner's request.]".to_string()
    } else {
        prompt.clone()
    };
    let effective_prompt = if inbound_warnings.is_empty() {
        base_prompt
    } else {
        format!("[Attachment ingestion notice: {}]\n\n{}", inbound_warnings.join("; "), base_prompt)
    };

    let personal_context = build_personal_context(&db, &cfg, &tenant, &thread, &req.channel_id, &req.peer_id, autonomy);
    let payload = KagehaClient::build_chat_payload(
        &thread.kageha_session_id,
        &req.client_request_id,
        &effective_prompt,
        &cfg.channel_models,
        cfg.media_model.as_deref(),
        &kageha_attachments,
        Some(personal_context),
    );
    // Exclude one-time codes from persisted replay envelopes so OTPs are never replayed blindly or stored as replayable secrets.
    let persisted_payload = (!is_otp_like(&prompt)).then(|| payload.to_string());

    // Serialize ONLY the fast admission step per session (never hold across 180s polling!).
    let sess_lock = queues.as_ref().map(|q| q.session_lock(&tenant.id, &thread.kageha_session_id));
    let sess_guard = match sess_lock.as_ref() { Some(l) => Some(l.lock().await), None => None };

    // In-flight steering: ONLY when the single active running request on this thread matches the
    // exact `(channel_id, peer_id)` AND has a known `turn_id` matching `thread.last_turn_id`
    // (never steal cross-channel replies or steer into a stale/different turn!).
    let steer_target_tid: Option<String> = if thread.state == "working"
        && kageha_attachments.is_empty()
        && !effective_prompt.trim().is_empty()
        && effective_prompt.len() <= 16_384
    {
        db.lock().ok().and_then(|conn| {
            conn.query_row::<(Option<String>, String, String), _, _>(
                "SELECT turn_id, channel_id, peer_id FROM inbound_requests
                 WHERE tenant_id=?1 AND thread_id=?2 AND id!=?3
                   AND admission_state IN ('submitting','accepted')
                 ORDER BY updated_at DESC LIMIT 1",
                params![tenant.id, thread.id, req.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .ok()
            .and_then(|(tid, ch, peer)| {
                let tid = tid.filter(|s| !s.is_empty())?;
                let matches_thread_turn = thread.last_turn_id.as_deref().is_none_or(|t| t == tid);
                (ch == req.channel_id && peer == req.peer_id && matches_thread_turn).then_some(tid)
            })
        })
    } else {
        None
    };
    if let Some(target_tid) = steer_target_tid {
        match kageha
            .steer_chat(
                &thread.kageha_session_id,
                Some(&target_tid),
                &effective_prompt,
                &req.client_request_id,
            )
            .await
        {
            Ok(Some(steered_tid)) => {
                if let Ok(conn) = db.lock() {
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET thread_id=?1, kageha_session_id=?2, turn_id=NULLIF(?3,''),
                             admission_state='finished', result_status='accepted',
                             result_summary='Queued into active turn (steering)',
                             lease_owner=NULL, lease_expires_at=0, updated_at=?4
                         WHERE id=?5 AND lease_generation=?6",
                        params![thread.id, thread.kageha_session_id, steered_tid, db::now_ms(), lease.request_id, lease.lease_generation],
                    );
                }
                drop(sess_guard);
                return Ok("Got it — queued that into my current run.".into());
            }
            Ok(None) => {
                // Active turn already finished or not steerable (404/409); safe to submit normally.
            }
            Err(err) => {
                // Transport/5xx ambiguity after POST /api/chat/steer: do NOT fall through to
                // send_chat_payload (separate dedupe store could execute the instruction twice!).
                update_request_admission(&db, &lease, Some("uncertain"), Some("unconfirmed"), Some(&err), None);
                drop(sess_guard);
                return Ok("Connection hiccup while adding that to my current run — check Personal Desk before repeating so nothing runs twice.".into());
            }
        }
    }

    // Persist chosen session, request ID, and frozen payload BEFORE network I/O.
    {
        let conn = lock_db(&db)?;
        let changed = conn
            .execute(
                "UPDATE inbound_requests
                 SET thread_id=?1, kageha_session_id=?2, payload_json=?3,
                     admission_state='submitting', attempts=attempts+1, updated_at=?4
                 WHERE id=?5 AND lease_generation=?6",
                params![
                    thread.id,
                    thread.kageha_session_id,
                    persisted_payload,
                    db::now_ms(),
                    lease.request_id,
                    lease.lease_generation
                ],
            )
            .map_err(|e| e.to_string())?;
        if changed == 0 {
            return Err("Request lease superseded before submission".into());
        }
    }

    let send_outcome = kageha.send_chat_payload(&payload).await;
    drop(sess_guard);
    match send_outcome {
        SendChatOutcome::Accepted { turn_id, after_sequence, answer, .. } => {
            let after = after_sequence.unwrap_or(thread.last_event_seq);
            mark_request_accepted(&db, &lease, turn_id.as_deref(), Some(after));
            db::update_thread_state(&*lock_db(&db)?, &thread.id, "working", None, turn_id.as_deref())
                .map_err(|e| e.to_string())?;
            if let Some(ans) = answer {
                let out = finish_turn(&ctx, Some(&lease), after, "verified", &ans, &[]).await;
                wake_next_queued_for_session(&db, &cfg, queues.as_ref(), &tenant.id, &thread.kageha_session_id);
                return out;
            }
            let out = poll_until_settled(db.clone(), cfg.clone(), tenant.clone(), kageha, thread.clone(), Some(lease), turn_id, after).await;
            wake_next_queued_for_session(&db, &cfg, queues.as_ref(), &tenant.id, &thread.kageha_session_id);
            out
        }
        SendChatOutcome::Conflict { code, message, pre_effect } => match code.as_str() {
            "session_busy" => {
                // Busy deferral MUST return to `received` and NOT consume replay attempts!
                defer_busy_request(&db, &lease, &message, 2_000);
                Ok("Working on an earlier step in this chat — I'll pick this up automatically as soon as it's free.".into())
            }
            "admission_in_progress" => {
                update_request_admission(&db, &lease, Some("submitting"), None, Some(&message), Some(2_000));
                Ok("Working on an earlier step in this chat — I'll pick this up automatically as soon as it's free.".into())
            }
            "admission_interrupted" => {
                let detail = match pre_effect {
                    Some(eff) => format!("That request was interrupted during admission ({eff}). Check Personal Desk before repeating it so nothing runs twice."),
                    None => format!("That request was interrupted before running ({message}). Check Personal Desk to retry cleanly."),
                };
                finish_turn(&ctx, Some(&lease), thread.last_event_seq, "interrupted", &detail, &[]).await
            }
            _ => {
                update_request_admission(&db, &lease, Some("rejected"), Some("rejected"), Some(&message), None);
                Err(format!("send_chat HTTP 409 ({code}): {message}"))
            }
        },
        SendChatOutcome::TransportError(err) => {
            update_request_admission(&db, &lease, Some("uncertain"), None, Some(&err), Some(1_500));
            let reconcile_res = match queues.as_ref() {
                Some(q) => reconcile_request_by_id_with_queues(&db, &cfg, q, &lease.request_id).await,
                None => reconcile_request_by_id(&db, &cfg, &lease.request_id).await,
            };
            if let Ok(Some(reply)) = reconcile_res {
                return Ok(reply);
            }
            Ok("Connection hiccup while submitting to Kageha — I saved your request and will automatically reconcile it without repeating any actions.".into())
        }
        SendChatOutcome::HttpError { status, message } => {
            let err = format!("HTTP {status}: {message}");
            if status >= 500 {
                update_request_admission(&db, &lease, Some("uncertain"), None, Some(&err), Some(3_000));
                Ok("Kageha hit a temporary server error — I saved your request and will check whether it started before taking any next step.".into())
            } else {
                update_request_admission(&db, &lease, Some("rejected"), Some("rejected"), Some(&err), None);
                let lower = message.to_ascii_lowercase();
                if status == 400 && (lower.contains("ready model") || lower.contains("default model")) {
                    return Err("No AI model is configured yet. Open Settings -> AI Models to add an API key, sign in with ChatGPT Codex, or connect Ollama.".into());
                }
                Err(format!("send_chat {err}"))
            }
        }
    }
}

pub(crate) fn normalized_autonomy(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "ask" => "ask",
        "auto_review" | "auto" => "auto_review",
        _ => "full",
    }
}

fn build_personal_context(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    thread: &ThreadRow,
    active_channel: &str,
    active_peer: &str,
    autonomy: &str,
) -> Value {
    let style_guide = if active_channel != "desk" {
        "Be warm, concise plain text (no markdown/hashes). Lead with the outcome; files attach automatically."
    } else {
        "Be warm, clear, concise. Lead with the outcome; files render inline."
    };

    let autonomy_guide = if autonomy == "full" {
        "Full autonomy: complete tasks end-to-end (native tools, mcp_manage, skill_author). Use desk.links for setup; involve owner only for OAuth or secrets. Yori handles scheduled_jobs notifications via the owner's preferred eligible verified channel or Desk; Kageha's internal channel flags do not indicate Yori pairing (trust verified_channels and require a receipt before claiming delivery)."
    } else {
        "Verify with tools; ask before external sends/mutations or mcp_manage changes. Use desk.links for setup. Yori handles scheduled_jobs notifications via the owner's preferred eligible verified channel or Desk; Kageha's internal channel flags do not indicate Yori pairing (trust verified_channels and require a receipt before claiming delivery)."
    };

    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let recent_artifacts = load_recent_thread_artifacts(db, &tenant.id, &thread.id);
    let verified_channels = load_verified_channels_summary(db, tenant);
    let configured_gateways = configured_gateways_list(cfg);
    let is_first_turn = thread.last_turn_id.is_none();

    // Keep core desk links and autonomy guidance identical across every turn so follow-up
    // turns preserve Full Agent Autonomy and never mutate early KV-cache prefixes.
    let desk = json!({
        "url": format!("{public_url}/desk/"),
        "links": {
            "messaging": format!("{public_url}/desk/#connections/messaging"),
            "apps": format!("{public_url}/desk/#connections/apps"),
            "mcp_keys_template": format!("{public_url}/desk/#connections/mcp/<name>"),
            "monitoring": format!("{public_url}/desk/#connections/monitoring"),
            "memory": format!("{public_url}/desk/#memory"),
            "models": format!("{public_url}/desk/#settings/models"),
        }
    });

    let mut ctx = json!({
        "channel": active_channel,
        "peer_id": active_peer,
        "thread_id": thread.id,
        "timezone": tenant.timezone,
        "autonomy": autonomy,
        "desk": desk,
        "communication_style": style_guide,
        "execution_guidance": autonomy_guide,
    });

    if !verified_channels.is_empty() {
        ctx["verified_channels"] = json!(verified_channels);
    }
    if !configured_gateways.is_empty() {
        ctx["configured_gateways"] = json!(configured_gateways);
    }
    if !recent_artifacts.is_empty() {
        ctx["recent_artifacts"] = json!(recent_artifacts);
    }
    if is_first_turn {
        let recent_topics = load_recent_sibling_topics(db, &tenant.id, &thread.id);
        if !recent_topics.is_empty() {
            ctx["recent_topics"] = json!(recent_topics);
        }
    }

    if autonomy == "full" && !tenant.kageha_token.trim().is_empty() {
        ctx["scene_video"] = json!("generate");
    }
    ctx
}

fn load_recent_sibling_topics(db: &Db, tenant_id: &str, current_thread_id: &str) -> Vec<Value> {
    let Ok(conn) = db.lock() else { return Vec::new() };
    let Ok(mut stmt) = conn.prepare(
        "SELECT t.title, t.state,
                (SELECT substr(m.body, 1, 140) FROM messages m WHERE m.thread_id=t.id ORDER BY m.created_at DESC LIMIT 1)
         FROM threads t
         WHERE t.tenant_id=?1 AND t.id!=?2 AND t.peer_id != 'system' AND t.state!='archived'
         ORDER BY t.last_owner_at DESC, t.id DESC LIMIT 3",
    ) else {
        return Vec::new();
    };
    stmt.query_map(params![tenant_id, current_thread_id], |r| {
        Ok(json!({
            "title": r.get::<_, String>(0)?,
            "state": r.get::<_, String>(1)?,
            "last": r.get::<_, Option<String>>(2)?.unwrap_or_default(),
        }))
    })
    .ok()
    .map(|rows| rows.flatten().collect())
    .unwrap_or_default()
}

fn first_str<'a>(val: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|k| val.get(*k).and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()))
}

fn collect_artifacts(attachments: &mut Vec<Value>, source: &Value, keys: &[&str]) {
    for key in keys {
        if let Some(arr) = source.get(*key).and_then(|v| v.as_array()) {
            for item in arr {
                if item.get("available").and_then(|v| v.as_bool()) == Some(false) {
                    continue;
                }
                if let Some(p) = item.as_str().or_else(|| item["path"].as_str()) {
                    push_unique_artifact(attachments, p, item);
                }
            }
        }
    }
}

fn release_lease_after(db: &Db, req_id: &str, lease_gen: i64, delay_ms: i64) {
    if let Ok(conn) = db.lock() {
        let _ = db::release_inbound_request_lease(&conn, req_id, lease_gen, db::now_ms() + delay_ms);
    }
}

fn update_request_admission(
    db: &Db,
    lease: &RequestLease,
    admission_state: Option<&str>,
    result_status: Option<&str>,
    error_detail: Option<&str>,
    next_delay_ms: Option<i64>,
) {
    if let Ok(conn) = db.lock() {
        let now = db::now_ms();
        let changed = conn
            .execute(
                "UPDATE inbound_requests
                 SET admission_state=COALESCE(?1, admission_state), result_status=COALESCE(?2, result_status),
                     error_detail=?3, lease_owner=NULL, lease_expires_at=0,
                     next_check_at=COALESCE(?4, next_check_at), updated_at=?5
                 WHERE id=?6 AND lease_generation=?7",
                params![
                    admission_state,
                    result_status,
                    error_detail,
                    next_delay_ms.map(|d| now + d),
                    now,
                    lease.request_id,
                    lease.lease_generation
                ],
            )
            .unwrap_or(0);
        // Never leave a thread stuck in `working` after its only in-flight request is rejected.
        if changed == 1 && admission_state == Some("rejected") {
            let _ = conn.execute(
                "UPDATE threads SET state='active', waiting_for=NULL, updated_at=?1
                 WHERE id=(SELECT thread_id FROM inbound_requests WHERE id=?2)
                   AND state='working'
                   AND NOT EXISTS (
                       SELECT 1 FROM inbound_requests
                       WHERE thread_id=threads.id
                         AND admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')
                   )",
                params![now, lease.request_id],
            );
        }
    }
}

fn load_verified_channels_summary(db: &Db, tenant: &Tenant) -> Vec<Value> {
    let Ok(conn) = db.lock() else { return Vec::new() };
    let pref = db::get_preferred_link_id(&conn, &tenant.id).ok().flatten();
    let now = db::now_ms();
    db::list_verified_links(&conn, &tenant.id)
        .unwrap_or_default()
        .into_iter()
        .filter(|l| l.status == "active" && l.expires_at.is_none_or(|exp| exp > now))
        .map(|l| json!({ "channel": l.channel_id, "label": l.display_label, "preferred": pref.as_deref() == Some(l.id.as_str()) }))
        .collect()
}

fn configured_gateways_list(cfg: &Config) -> Vec<&'static str> {
    let mut out = Vec::new();
    if cfg.linq.api_token.is_some() { out.push("linq"); }
    if cfg.telegram.bot_token.is_some() { out.push("telegram"); }
    if cfg.twilio.account_sid.is_some() && cfg.twilio.auth_token.is_some() {
        if cfg.twilio.sms_from.is_some() { out.push("twilio_sms"); }
        if cfg.twilio.voice_configured() { out.push("twilio_voice"); }
    }
    if cfg.whatsapp_qr.enabled { out.push("whatsapp_qr"); }
    if cfg.mac_messages_local { out.push("mac_imessage"); }
    out
}

fn load_recent_thread_artifacts(db: &Db, tenant_id: &str, thread_id: &str) -> Vec<Value> {
    let Ok(conn) = db.lock() else { return Vec::new() };
    let Ok(mut stmt) = conn.prepare(
        "SELECT media_json FROM messages WHERE tenant_id=?1 AND thread_id=?2 AND direction='out' AND media_json != '[]' ORDER BY created_at DESC LIMIT 3",
    ) else { return Vec::new() };
    let rows: Vec<String> = stmt.query_map(params![tenant_id, thread_id], |r| r.get(0)).ok().map(|it| it.flatten().collect()).unwrap_or_default();
    let mut out = Vec::new();
    for raw in rows {
        if let Ok(Value::Array(items)) = serde_json::from_str::<Value>(&raw) {
            for item in items {
                let Some(kpath) = item["kageha_path"].as_str().filter(|s| !s.is_empty()) else { continue };
                if out.iter().any(|x: &Value| x["path"].as_str() == Some(kpath)) { continue; }
                out.push(json!({ "name": item["name"].as_str().unwrap_or("file"), "path": kpath }));
                if out.len() >= 3 { return out; }
            }
        }
    }
    out
}

async fn download_inbound_media(
    http: &reqwest::Client,
    url: &str,
    item: &Value,
    bearer_token: Option<&str>,
) -> Result<(Vec<u8>, String, String), String> {
    let url_leaf = url.split('?').next().and_then(|p| p.rsplit('/').next()).filter(|s| !s.is_empty());
    let item_name = item["name"].as_str().filter(|s| !s.is_empty() && *s != "attachment");
    let label = item_name.or(url_leaf).unwrap_or("attachment");

    let mut req = http.get(url);
    if let Some(tok) = bearer_token.filter(|_| url.contains("linqapp.com")) {
        req = req.bearer_auth(tok);
    }
    let res = req.send().await.map_err(|e| format!("{label}: download failed ({e})"))?;
    if !res.status().is_success() {
        return Err(format!("{label}: download HTTP {}", res.status()));
    }
    if res.content_length().is_some_and(|cl| cl as usize > MAX_INBOUND_REMOTE_BYTES) {
        return Err(format!("{label} exceeds the 16 MB upload limit"));
    }
    let header_mime = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s).trim().to_string());
    let bytes = res.bytes().await.map_err(|e| format!("{label}: failed reading body ({e})"))?;
    if bytes.is_empty() {
        return Err(format!("{label}: file is empty"));
    }
    if bytes.len() > MAX_INBOUND_REMOTE_BYTES {
        return Err(format!("{label} exceeds the 16 MB upload limit"));
    }
    let raw_mime = item["mime_type"]
        .as_str()
        .filter(|s| !s.is_empty() && *s != "application/octet-stream")
        .map(str::to_string)
        .or(header_mime)
        .unwrap_or_else(|| "application/octet-stream".into());
    let raw_name = item_name
        .or_else(|| url_leaf.filter(|s| s.contains('.')))
        .map(str::to_string)
        .unwrap_or_else(|| format!("attachment.{}", ext_for_mime(&raw_mime)));
    let clean_name = sanitize_filename(&raw_name);
    let mime = infer_mime_for_filename(&clean_name, &raw_mime);
    Ok((bytes.to_vec(), mime, clean_name))
}

fn release_lease_progress(
    conn: &rusqlite::Connection,
    thread_id: &str,
    lease: Option<&RequestLease>,
    last_seq: i64,
    delay_ms: i64,
    now: i64,
) {
    if let Some(l) = lease {
        let _ = conn.execute(
            "UPDATE inbound_requests
             SET last_event_seq=MAX(last_event_seq, ?1), lease_owner=NULL,
                 lease_expires_at=0, next_check_at=?2, updated_at=?3
             WHERE id=?4 AND lease_generation=?5",
            params![last_seq, now + delay_ms, now, l.request_id, l.lease_generation],
        );
    }
    let _ = conn.execute(
        "UPDATE threads SET last_event_seq=MAX(last_event_seq, ?1) WHERE id=?2",
        params![last_seq, thread_id],
    );
}

/// Polls Kageha session events with `include_live=decisions` until a turn finishes or pauses
/// for approval, question (`ask_human`), or browser handoff. Reused after approval/question replies
/// and by the durable startup recovery worker.
#[allow(clippy::too_many_arguments)]
pub async fn poll_until_settled(
    db: Db,
    cfg: Arc<Config>,
    tenant: Tenant,
    kageha: KagehaClient,
    thread: ThreadRow,
    lease: Option<RequestLease>,
    turn_id: Option<String>,
    after: i64,
) -> Result<String, String> {
    let ctx = TurnCtx { db: &db, cfg: &cfg, tenant: &tenant, kageha: &kageha, thread: &thread };
    match poll_with_budget(&ctx, lease.as_ref(), turn_id.as_deref(), after, MAX_POLL_DURATION_SECS).await? {
        PollOutcome::Settled(reply) => Ok(reply),
        PollOutcome::TimedOut(last_seq) => {
            let timeout_msg = "Still working on this — I'll text you as soon as it's ready, or you can watch live in Personal Desk.";
            let mut conn = lock_db(&db)?;
            let tx = conn.transaction().map_err(|e| e.to_string())?;
            let now = db::now_ms();
            let (reply_ch, reply_acct, reply_peer, origin_link_id) = resolve_reply_origin(&tx, &thread, lease.as_ref());
            let (dest_link_id, revoked) = resolve_in_flight_dest_link(&tx, &tenant.id, &reply_ch, &reply_acct, &reply_peer, origin_link_id.as_deref(), now);
            release_lease_progress(&tx, &thread.id, lease.as_ref(), last_seq, 2_000, now);
            let dedupe_key = lease.as_ref().map(|l| format!("working:{}:{}", tenant.id, l.request_id));
            let _ = db::record_message(&tx, &tenant.id, &thread.id, &reply_ch, None, "out", timeout_msg, &[], None);
            let _ = enqueue_origin_gated(
                &tx,
                &OutboundRequest {
                    tenant: &tenant,
                    channel_id: &reply_ch,
                    peer_id: &reply_peer,
                    thread_id: Some(&thread.id),
                    category: MessageCategory::Reply,
                    dedupe_key: dedupe_key.as_deref(),
                    body: timeout_msg,
                    media: &[],
                    source_due_at: None,
                    proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                },
                &DeliveryMeta {
                    result_ref: lease.as_ref().map(|l| l.request_id.as_str()),
                    part_index: 0,
                    notification_created_at: None,
                    destination_link_id: dest_link_id.as_deref(),
                    provider_account: &reply_acct,
                },
                revoked,
                now,
            );
            tx.commit().map_err(|e| e.to_string())?;
            Ok(timeout_msg.into())
        }
    }
}

enum PollOutcome {
    Settled(String),
    TimedOut(i64),
}

async fn poll_with_budget(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    turn_id: Option<&str>,
    mut after: i64,
    max_secs: u64,
) -> Result<PollOutcome, String> {
    let TurnCtx { db, tenant, kageha, thread, .. } = *ctx;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(max_secs);
    let public_url = db::effective_public_url(tenant, &ctx.cfg.public_url);
    let mut active_turn_id: Option<String> = turn_id.map(str::to_string);
    let mut final_text = String::new();
    let mut narrative_chunks: Vec<String> = Vec::new();
    let mut terminal_failure: Option<String> = None;
    let mut last_diagnostic: Option<String> = None;
    let mut attachments: Vec<Value> = Vec::new();
    let mut saw_done_event = false;
    let mut saw_manual_handoff = false;
    let mut latest_budget: Option<Value> = None;
    let mut models: Vec<String> = Vec::new();

    while tokio::time::Instant::now() < deadline {
        let cur_tid = active_turn_id.as_deref();
        let page = kageha.poll_events(&thread.kageha_session_id, cur_tid, after, 100).await?;
        if let Some(next_after) = page["next_after"].as_i64() {
            after = after.max(next_after);
        }

        // Authoritative Kageha `turn.input_wait` projection (`webui/mod.rs:161-183,436-439`):
        // - `{"state":"continued","turn_id":"..."}` -> follow successor turn under same request.
        // - `{"state":"waiting"}` -> parked on owner input even if Kageha emitted a `done` event.
        // - `{"state":"cancelled"}` / `{"state":"blocked","reason":"..."}` -> terminal status override.
        let mut input_wait_terminal: Option<&'static str> = None;
        if let Some(wait) = page["turn"].get("input_wait").filter(|v| v.is_object()) {
            match wait["state"].as_str().unwrap_or("") {
                "continued" => {
                    if let Some(next_tid) = first_str(wait, &["turn_id", "continued_turn_id"])
                        .filter(|s| active_turn_id.as_deref() != Some(*s))
                    {
                        active_turn_id = Some(next_tid.to_string());
                        saw_done_event = false;
                        if let Ok(conn) = db.lock() {
                            let now = db::now_ms();
                            if let Some(l) = lease {
                                let _ = conn.execute(
                                    "UPDATE inbound_requests SET turn_id=?1, updated_at=?2 WHERE id=?3 AND lease_generation=?4",
                                    params![next_tid, now, l.request_id, l.lease_generation],
                                );
                            }
                            let _ = db::update_thread_state(&conn, &thread.id, "working", None, Some(next_tid));
                        }
                        continue;
                    }
                }
                "cancelled" => input_wait_terminal = Some("cancelled"),
                "blocked" => {
                    input_wait_terminal = Some("blocked");
                    if terminal_failure.is_none() {
                        if let Some(reason) = first_str(wait, &["reason", "message"]) {
                            terminal_failure = Some(reason.to_string());
                        }
                    }
                }
                _ => {}
            }
        }

        if let Some(events) = page["events"].as_array() {
            for ev in events {
                let (kind, payload) = track_event_meta(ev, &mut after, &mut models, &mut latest_budget);
                match kind {
                    "done" | "assistant_message" | "answer" | "final" | "turn_completed" => {
                        if kind == "done" {
                            saw_done_event = true;
                            if let Some(cause) = first_str(payload, &["failure_cause"]) {
                                terminal_failure = Some(cause.to_string());
                            }
                            collect_artifacts(&mut attachments, payload, &["turn_artifacts", "artifacts"]);
                        }
                        if let Some(text) = first_str(payload, &["message", "answer", "content", "text"])
                            .or_else(|| first_str(ev, &["answer", "content", "text"]))
                        {
                            final_text = text.to_string();
                        }
                    }
                    "assistant_narrative" => {
                        if let Some(text) = payload["text"].as_str().filter(|s| !s.trim().is_empty()) {
                            narrative_chunks.push(text.to_string());
                        }
                    }
                    "error" => {
                        if let Some(msg) = first_str(payload, &["error", "message"]).or_else(|| first_str(ev, &["error"])) {
                            last_diagnostic = Some(msg.to_string());
                        }
                    }
                    "ask_human" | "question" => {
                        let qid = first_str(payload, &["approval_id", "question_id", "id"]).unwrap_or("pending");
                        let q = first_str(payload, &["question", "prompt", "content"])
                            .or_else(|| first_str(ev, &["question"]))
                            .unwrap_or("Quick question before I keep going:");
                        let body = format_question_body(q, "", payload, &public_url, &thread.kageha_session_id, active_turn_id.as_deref());
                        return emit_waiting(ctx, lease, WaitingSpec {
                            turn_id: active_turn_id.as_deref(), after, kind: "question", id: qid, detail: q, expires_at: None,
                            category: MessageCategory::Question, dedupe: &format!("q:{}:{qid}", tenant.id), body: &body,
                        }).map(PollOutcome::Settled);
                    }
                    "browser_manual_handoff" => saw_manual_handoff = true,
                    "deliverable" | "attachment" => {
                        if let Some(path) = first_str(payload, &["path", "url"]).or_else(|| first_str(ev, &["path", "url"])) {
                            push_unique_artifact(&mut attachments, path, payload);
                        }
                    }
                    _ => {}
                }
            }
        }

        // Authoritative parked `input_wait` takes precedence over `done` and `live_turn_running`:
        // Kageha emits `done` with `task_completion_status="waiting_input"` and projects
        // `turn.input_wait = {"state":"waiting"}` without repeating question_id/prompt.
        if let Some(wait) = page["turn"].get("input_wait").filter(|v| v.is_object() && v["state"].as_str() == Some("waiting")) {
            let live_pending = page["live"].get("pending_approval").filter(|v| v.is_object());
            let (stored_qid, stored_prompt) = db
                .lock()
                .ok()
                .and_then(|conn| {
                    let rid_filter = lease.map(|l| l.request_id.as_str()).unwrap_or("");
                    let tid_filter = active_turn_id.as_deref().unwrap_or("");
                    conn.query_row::<(String, String), _, _>(
                        "SELECT decision_id, detail FROM pending_decisions
                         WHERE tenant_id=?1 AND thread_id=?2 AND kind='question' AND status='pending'
                           AND ((?3 != '' AND request_id=?3) OR (?4 != '' AND turn_id=?4))
                         ORDER BY updated_at DESC LIMIT 1",
                        params![tenant.id, thread.id, rid_filter, tid_filter],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .ok()
                })
                .map(|(id, d)| (Some(id), (!d.is_empty()).then_some(d)))
                .unwrap_or((None, None));
            let wait_id = first_str(wait, &["question_id", "id"])
                .or_else(|| live_pending.and_then(|p| first_str(p, &["question_id", "approval_id", "id"])))
                .or(stored_qid.as_deref())
                .unwrap_or("pending");
            let q = first_str(wait, &["question", "prompt"])
                .or_else(|| live_pending.and_then(|p| first_str(p, &["question", "detail"])))
                .or(stored_prompt.as_deref())
                .or_else(|| (!final_text.trim().is_empty()).then_some(final_text.as_str()))
                .unwrap_or("Quick question before I keep going:");
            let body = format_question_body(q, "", live_pending.unwrap_or(wait), &public_url, &thread.kageha_session_id, active_turn_id.as_deref());
            return emit_waiting(ctx, lease, WaitingSpec {
                turn_id: active_turn_id.as_deref(), after, kind: "question", id: wait_id, detail: q, expires_at: None,
                category: MessageCategory::Question, dedupe: &format!("wait:{}:{}:{wait_id}", tenant.id, thread.id), body: &body,
            }).map(PollOutcome::Settled);
        }

        // Inspect live decisions ONLY when the turn has not emitted `done` and is still running.
        let live_turn_running = is_live_running(&page, true);
        let live = &page["live"];
        if live_turn_running && !saw_done_event {
            if let Some(pending) = live.get("pending_approval").filter(|v| v.is_object()) {
                let aid = first_str(pending, &["approval_id", "id"]).unwrap_or("pending");
                if pending["action"].as_str() == Some("ask_human") || aid.starts_with("question-") {
                    let q = first_str(pending, &["question", "detail"]).unwrap_or("Quick question before I keep going:");
                    let opts = pending["options"]
                        .as_array()
                        .map(|arr| arr.iter().filter_map(|o| o.as_str().or_else(|| o["label"].as_str())).collect::<Vec<_>>())
                        .filter(|v| !v.is_empty())
                        .map(|v| format!("\nOptions: {}", v.join(" · ")))
                        .unwrap_or_default();
                    let body = format_question_body(q, &opts, pending, &public_url, &thread.kageha_session_id, active_turn_id.as_deref());
                    return emit_waiting(ctx, lease, WaitingSpec {
                        turn_id: active_turn_id.as_deref(), after, kind: "question", id: aid, detail: q,
                        expires_at: pending["expires_at"].as_i64(), category: MessageCategory::Question,
                        dedupe: &format!("q:{}:{aid}", tenant.id), body: &body,
                    }).map(PollOutcome::Settled);
                }
                let detail = first_str(pending, &["detail", "action"]).unwrap_or("This step needs your OK before I go ahead");
                let link = desk_link(&public_url, &thread.kageha_session_id, active_turn_id.as_deref(), "approval", None);
                let body = format!("Approval needed: {detail}\nReply \"approve\" or \"deny\" (ID: {aid}), or review in Personal Desk: {link}");
                return emit_waiting(ctx, lease, WaitingSpec {
                    turn_id: active_turn_id.as_deref(), after, kind: "approval", id: aid, detail,
                    expires_at: pending["expires_at"].as_i64(), category: MessageCategory::Approval,
                    dedupe: &format!("approval:{}:{aid}", tenant.id), body: &body,
                }).map(PollOutcome::Settled);
            }

            if let Some(first) = live.get("browser_handoffs").and_then(|v| v.as_array()).and_then(|a| a.first()) {
                let handoff_id = first_str(first, &["id", "handoff_id"]).unwrap_or("active");
                let reason = first_str(first, &["reason", "summary"]).unwrap_or("I need a quick sign-in or verification in the browser.");
                let link = auth::handoff_url(&public_url, &ctx.cfg.auth_secret, &tenant.id, &thread.kageha_session_id, &thread.id);
                let body = format!("Quick browser step needed: {reason}\nOpen live browser: {link}");
                return emit_waiting(ctx, lease, WaitingSpec {
                    turn_id: active_turn_id.as_deref(), after, kind: "browser_handoff", id: handoff_id, detail: reason, expires_at: None,
                    category: MessageCategory::Question, dedupe: &format!("handoff:{}:{}:{handoff_id}", tenant.id, thread.id), body: &body,
                }).map(PollOutcome::Settled);
            }
        }

        let running = is_live_running(&page, false);
        let native_status = page["turn"]["native_status"].as_str().unwrap_or("");
        let status = page["turn"]["status"].as_str().or_else(|| page["status"].as_str()).unwrap_or("");
        let terminal_status = saw_done_event
            || matches!(native_status, "done" | "completed" | "interrupted" | "cancelled" | "failed" | "error" | "waiting_for_unlock" | "unverified")
            || matches!(status, "success" | "completed" | "done" | "interrupted" | "cancelled" | "failed" | "error" | "waiting_for_unlock");
        let has_more = page["has_more"].as_bool().unwrap_or(false);

        if (!running || terminal_status) && !has_more {
            if final_text.is_empty() {
                if let Some(ans) = page["turn"]["answer"].as_str().or_else(|| page["answer"].as_str()).filter(|s| !s.trim().is_empty()) {
                    final_text = ans.to_string();
                }
            }
            let saved_ev = if let Some(tid) = active_turn_id.as_deref() {
                recover_saved_turn(kageha, &thread.kageha_session_id, tid, &mut final_text, &mut attachments).await
            } else {
                SavedTurnEvidence::default()
            };
            if final_text.is_empty() && !narrative_chunks.is_empty() {
                final_text = narrative_chunks.join("\n\n");
            }
            if latest_budget.is_none() {
                latest_budget = saved_ev.budget;
            }
            if terminal_failure.is_none() {
                terminal_failure = saved_ev.failure;
            }
            let has_terminal_error = terminal_failure.is_some()
                || (last_diagnostic.is_some() && !matches!(native_status, "done" | "completed" | "success"));

            let mut result_status = input_wait_terminal.unwrap_or_else(|| {
                classify_terminal_status(
                    native_status,
                    status,
                    has_terminal_error,
                    !final_text.trim().is_empty() || !attachments.is_empty(),
                )
            });
            if let Some(unconf) = saved_ev.unconfirmed_action.as_deref() {
                if result_status == "verified" {
                    result_status = "unconfirmed";
                }
                if !final_text.trim().is_empty() && !final_text.to_ascii_lowercase().contains("unconfirmed") {
                    final_text.push_str(&format!("\n\nNote (unconfirmed external action): {unconf}"));
                }
            }
            if final_text.trim().is_empty() {
                final_text = terminal_failure
                    .or(last_diagnostic)
                    .unwrap_or_else(|| honest_empty_result_message(result_status).to_string());
            }
            if saw_manual_handoff && !final_text.contains("/handoff/") && !thread.kageha_session_id.is_empty() {
                let link = auth::handoff_url(&public_url, &ctx.cfg.auth_secret, &tenant.id, &thread.kageha_session_id, &thread.id);
                final_text.push_str(&format!("\n\nOpen live browser: {link}"));
            }
            return finish_turn_with_usage(
                ctx, lease, after, result_status, &final_text, &attachments, active_turn_id.as_deref(), latest_budget.as_ref(), &models,
            )
            .await
            .map(PollOutcome::Settled);
        }

        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    persist_turn_usage(ctx, lease, active_turn_id.as_deref(), latest_budget.as_ref(), &models);
    Ok(PollOutcome::TimedOut(after))
}

fn push_unique_artifact(attachments: &mut Vec<Value>, path: &str, item: &Value) {
    let clean = path.trim();
    if clean.is_empty()
        || attachments.iter().any(|e| e["path"].as_str() == Some(clean) || e["url"].as_str() == Some(clean))
    {
        return;
    }
    let name = item["name"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| clean_artifact_filename(clean));
    let key = if is_http_url(clean) { "url" } else { "path" };
    attachments.push(json!({ key: clean, "name": name }));
}

fn clean_artifact_filename(path: &str) -> String {
    let base = path.rsplit('/').next().unwrap_or("file");
    // Strip Kageha's 32-char hex prefix (`<32hex>-slide-01.png` -> `slide-01.png`).
    if let Some((prefix, rest)) = base.split_once('-') {
        if prefix.len() == 32 && prefix.bytes().all(|b| b.is_ascii_hexdigit()) && !rest.is_empty() {
            return sanitize_filename(rest);
        }
    }
    sanitize_filename(base)
}

fn sanitize_filename(raw: &str) -> String {
    let cleaned: String = raw.chars().filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')).take(96).collect();
    if cleaned.is_empty() { "file.bin".into() } else { cleaned }
}

const MEDIA_EXT_MIME: &[(&str, &str)] = &[
    (".tar.gz", "application/gzip"), (".tgz", "application/gzip"), (".gz", "application/gzip"),
    (".tar", "application/x-tar"), (".zip", "application/zip"), (".7z", "application/x-7z-compressed"),
    (".bz2", "application/x-bzip2"), (".xz", "application/x-xz"),
    (".png", "image/png"), (".jpg", "image/jpeg"), (".jpeg", "image/jpeg"), (".webp", "image/webp"),
    (".gif", "image/gif"), (".svg", "image/svg+xml"), (".heic", "image/heic"), (".heif", "image/heic"),
    (".mp4", "video/mp4"), (".mov", "video/quicktime"), (".webm", "video/webm"), (".mkv", "video/x-matroska"),
    (".avi", "video/x-msvideo"), (".pdf", "application/pdf"), (".csv", "text/csv"), (".ics", "text/calendar"),
    (".vcf", "text/vcard"), (".json", "application/json"), (".md", "text/markdown"), (".html", "text/html"),
    (".htm", "text/html"), (".txt", "text/plain"), (".xml", "application/xml"), (".yaml", "application/yaml"),
    (".yml", "application/yaml"),
    (".xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    (".docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    (".pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation"),
    (".mp3", "audio/mpeg"), (".wav", "audio/wav"), (".m4a", "audio/mp4"), (".aac", "audio/aac"), (".ogg", "audio/ogg"),
];

fn is_visual_or_deliverable(name: &str, mime: &str) -> bool {
    if mime.starts_with("image/") || mime.starts_with("video/") || mime.starts_with("audio/") {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    MEDIA_EXT_MIME.iter().any(|(ext, m)| {
        lower.ends_with(ext) || (!mime.is_empty() && (*m == mime || mime == "application/x-gzip"))
    })
}

pub(crate) fn infer_mime_for_filename(filename: &str, reported_mime: &str) -> String {
    let lower = filename.to_ascii_lowercase();
    let by_ext = MEDIA_EXT_MIME.iter().find(|(ext, _)| lower.ends_with(ext)).map(|(_, m)| *m);
    let clean_reported = reported_mime.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    if let Some(ext_mime) = by_ext {
        if clean_reported.is_empty()
            || clean_reported == "application/octet-stream"
            || (clean_reported == "text/plain" && ext_mime != "text/plain")
        {
            return ext_mime.to_string();
        }
    }
    if clean_reported.is_empty() { "application/octet-stream".into() } else { clean_reported }
}

/// Extracts relative session artifact/workspace paths linked in markdown (`[label](workspace/outputs/foo.ics)`).
fn extract_linked_session_paths(answer: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(rel) = answer[i..].find('[') {
        let open = i + rel;
        if let Some(rc) = answer[open + 1..].find(']') {
            let close = open + 1 + rc;
            if answer.as_bytes().get(close + 1) == Some(&b'(') {
                if let Some(rp) = answer[close + 2..].find(')') {
                    let target = answer[close + 2..close + 2 + rp].trim();
                    if !target.contains("..")
                        && ["workspace/", "artifacts/", "outputs/"].iter().any(|p| target.starts_with(p))
                        && !out.iter().any(|p| p == target)
                    {
                        out.push(target.to_string());
                    }
                    i = close + 2 + rp + 1;
                    continue;
                }
            }
        }
        i = open + 1;
    }
    out
}

fn ext_for_mime(mime: &str) -> &'static str {
    let normalized = match mime {
        "application/x-gzip" => "application/gzip",
        "image/heif" => "image/heic",
        other => other,
    };
    MEDIA_EXT_MIME
        .iter()
        .find(|(_, m)| *m == normalized)
        .map(|(ext, _)| ext.trim_start_matches('.'))
        .unwrap_or("bin")
}

/// Downloads Kageha-generated session artifacts over HTTP, persists them into Yori's tenant-scoped
/// `media_blobs` Files Shelf, and returns `(staged_items, failed_artifact_names)` so missing parts
/// are reported honestly instead of silently omitted.
async fn stage_turn_artifacts(ctx: &TurnCtx<'_>, raw_media: &[Value]) -> (Vec<Value>, Vec<String>) {
    if raw_media.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let TurnCtx { db, cfg, tenant, kageha, thread } = *ctx;
    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let media_dir = cfg.media_dir();
    let _ = tokio::fs::create_dir_all(&media_dir).await;

    let mut ordered: Vec<&Value> = raw_media.iter().collect();
    ordered.sort_by_key(|item| {
        let name = item["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(sanitize_filename)
            .unwrap_or_else(|| clean_artifact_filename(item["path"].as_str().unwrap_or("")));
        (i32::from(!is_visual_or_deliverable(&name, "")), name.to_ascii_lowercase())
    });

    let mut staged = Vec::new();
    let mut missing = Vec::new();
    let mut seen_hashes = std::collections::HashSet::<(String, String)>::new();
    for item in ordered.into_iter().take(MAX_OUTBOUND_ARTIFACTS) {
        if item["url"].as_str().is_some_and(is_http_url) {
            staged.push(item.clone());
            continue;
        }
        let Some(kpath) = item["path"].as_str().filter(|s| !s.is_empty()) else { continue };
        let filename = item["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(sanitize_filename)
            .unwrap_or_else(|| clean_artifact_filename(kpath));
        let Ok((bytes, mime)) = kageha.download_session_file(&thread.kageha_session_id, kpath).await else {
            missing.push(filename);
            continue;
        };
        if bytes.is_empty() {
            missing.push(filename);
            continue;
        }
        use sha2::{Digest, Sha256};
        if !seen_hashes.insert((filename.to_ascii_lowercase(), hex::encode(Sha256::digest(&bytes)))) {
            continue;
        }
        let mime = infer_mime_for_filename(&filename, &mime);
        let token = format!("fil_{}", auth::random_token(16));
        let disk_path = media_dir.join(&token);
        if tokio::fs::write(&disk_path, &bytes).await.is_err() {
            missing.push(filename);
            continue;
        }
        let size_bytes = bytes.len() as i64;
        if let Ok(conn) = db.lock() {
            let _ = conn.execute(
                "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![token, tenant.id, filename, mime, disk_path.to_string_lossy().to_string(), size_bytes, db::now_ms() + MEDIA_TTL_MS],
            );
        }
        let sig = auth::sign_media_token(&cfg.auth_secret, &token);
        staged.push(json!({
            "token": token,
            "url": format!("{public_url}/api/media/{token}/{sig}/{filename}"),
            "desk_url": format!("/api/desk/files/{token}"),
            "local_path": disk_path.to_string_lossy().to_string(),
            "kageha_path": kpath,
            "mime_type": mime,
            "name": filename,
            "size_bytes": size_bytes,
        }));
    }
    (staged, missing)
}

fn map_terminal_status(raw: &str, has_error: bool, has_evidence: bool) -> Option<&'static str> {
    Some(match raw {
        "cancelled" => "cancelled",
        "interrupted" => "interrupted",
        "waiting_for_unlock" => "blocked",
        "failed" | "error" => "failed",
        "unverified" => "unconfirmed",
        "partial" => "partial",
        "done" | "completed" | "success" => {
            if has_error { "failed" } else if has_evidence { "verified" } else { "unconfirmed" }
        }
        _ => return None,
    })
}

fn classify_terminal_status(
    native_status: &str,
    status: &str,
    has_error: bool,
    has_evidence: bool,
) -> &'static str {
    map_terminal_status(native_status, has_error, has_evidence)
        .or_else(|| map_terminal_status(status, has_error, has_evidence))
        .unwrap_or(if has_error { "failed" } else { "unconfirmed" })
}

fn honest_empty_result_message(result_status: &str) -> &'static str {
    match result_status {
        "cancelled" => "Stopped that for you.",
        "interrupted" => "This run was interrupted before finishing — check Owner Desk to review what completed or continue.",
        "blocked" => "Kageha needs its credential vault unlocked in Owner Desk -> Models before I can finish.",
        "failed" => "Hit a snag on that run — check Owner Desk for the full error details.",
        "partial" => "Finished partway through — check Owner Desk to review the partial result and next steps.",
        _ => "Run finished without a confirmed result summary — check Owner Desk to inspect the details.",
    }
}

/// Resolves the initiating request's channel, provider account, peer, and pinned `origin_link_id`.
fn resolve_reply_origin(
    conn: &rusqlite::Connection,
    thread: &ThreadRow,
    lease: Option<&RequestLease>,
) -> (String, String, String, Option<String>) {
    lease
        .and_then(|l| db::get_inbound_request(conn, &l.request_id).ok().flatten())
        .map(|r| {
            if let Some(target) = r
                .reply_target_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
            {
                if let (Some(ch), Some(peer)) = (target["channel_id"].as_str(), target["peer_id"].as_str()) {
                    let acct = target["provider_account"].as_str().unwrap_or("").to_string();
                    let link_id = target["origin_link_id"].as_str().map(str::to_string);
                    return (ch.to_string(), acct, peer.to_string(), link_id);
                }
            }
            (r.channel_id, r.provider_account, r.peer_id, r.origin_link_id)
        })
        .unwrap_or_else(|| (thread.channel_id.clone(), String::new(), thread.peer_id.clone(), None))
}

/// Preserves exact `origin_link_id` from intake so a replacement link NEVER inherits in-flight results.
/// Returns `(destination_link_id, link_revoked_in_flight)`.
fn resolve_in_flight_dest_link(
    conn: &rusqlite::Connection,
    tenant_id: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    origin_link_id: Option<&str>,
    now: i64,
) -> (Option<String>, bool) {
    if channel_id == "desk" {
        return (None, false);
    }
    if let Some(orig_id) = origin_link_id {
        let still_active = db::is_verified_link_active_by_id(conn, tenant_id, orig_id, now)
            .unwrap_or(false);
        return (Some(orig_id.to_string()), !still_active);
    }
    let active = db::find_active_verified_link(conn, channel_id, provider_account, peer_id, now)
        .ok()
        .flatten()
        .filter(|l| l.tenant_id == tenant_id)
        .map(|l| l.id);
    let revoked = active.is_none();
    (active, revoked)
}

struct WaitingSpec<'a> {
    turn_id: Option<&'a str>,
    after: i64,
    kind: &'a str,
    id: &'a str,
    detail: &'a str,
    expires_at: Option<i64>,
    category: MessageCategory,
    dedupe: &'a str,
    body: &'a str,
}

fn enqueue_origin_gated(
    tx: &rusqlite::Connection,
    req: &OutboundRequest<'_>,
    meta: &DeliveryMeta<'_>,
    link_revoked: bool,
    now: i64,
) -> Result<(), String> {
    if link_revoked {
        outbound_gate::enqueue_held(tx, req, meta, "origin_link_revoked_in_flight", now)
    } else {
        outbound_gate::enqueue_gated_with_meta(tx, req, meta, now)
    }
    .map(|_| ())
    .map_err(|e| e.to_string())
}

fn emit_waiting(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    spec: WaitingSpec<'_>,
) -> Result<String, String> {
    let TurnCtx { db, cfg, tenant, thread, .. } = *ctx;
    let WaitingSpec {
        turn_id, after, kind: decision_kind, id: decision_id, detail: decision_detail,
        expires_at, category, dedupe: dedupe_key, body,
    } = spec;
    let waiting_for = if decision_kind == "browser_handoff" {
        "browser_handoff".to_string()
    } else {
        format!("{decision_kind}:{decision_id}")
    };
    let clean_body = renderer::normalize_phone_text(body);
    let mut conn = lock_db(db)?;
    let (reply_channel_id, reply_provider_account, reply_peer_id, origin_link_id) =
        resolve_reply_origin(&conn, thread, lease);
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let now = db::now_ms();
    let (dest_link_id, link_revoked_in_flight) = resolve_in_flight_dest_link(
        &tx, &tenant.id, &reply_channel_id, &reply_provider_account, &reply_peer_id, origin_link_id.as_deref(), now,
    );
    if let Some(l) = lease {
        let updated = tx
            .execute(
                "UPDATE inbound_requests
                 SET admission_state='waiting', waiting_for=?1, waiting_id=?2,
                     turn_id=COALESCE(?3, turn_id), last_event_seq=MAX(last_event_seq, ?4),
                     lease_owner=NULL, lease_expires_at=0, next_check_at=?5, updated_at=?6
                 WHERE id=?7 AND lease_generation=?8",
                params![waiting_for, decision_id, turn_id, after, now + 10_000, now, l.request_id, l.lease_generation],
            )
            .map_err(|e| e.to_string())?;
        if updated == 0 {
            return Ok(clean_body);
        }
    }
    let _ = db::upsert_pending_decision(
        &tx, &tenant.id, lease.map(|l| l.request_id.as_str()),
        &thread.id, &thread.kageha_session_id, turn_id,
        decision_kind, decision_id, decision_detail, expires_at,
    );
    db::update_thread_state(&tx, &thread.id, "waiting", Some(&waiting_for), turn_id).map_err(|e| e.to_string())?;
    let _ = tx.execute("UPDATE threads SET last_event_seq=MAX(last_event_seq, ?1) WHERE id=?2", params![after, thread.id]);
    let _ = db::record_message(&tx, &tenant.id, &thread.id, &reply_channel_id, None, "out", &clean_body, &[], None);
    let out_req = OutboundRequest {
        tenant,
        channel_id: &reply_channel_id,
        peer_id: &reply_peer_id,
        thread_id: Some(&thread.id),
        category,
        dedupe_key: Some(dedupe_key),
        body: &clean_body,
        media: &[],
        source_due_at: None,
        proactive_cap_per_hour: cfg.proactive_cap_per_hour,
    };
    let out_meta = DeliveryMeta {
        result_ref: lease.map(|l| l.request_id.as_str()),
        part_index: 0,
        notification_created_at: None,
        destination_link_id: dest_link_id.as_deref(),
        provider_account: &reply_provider_account,
    };
    let _ = enqueue_origin_gated(&tx, &out_req, &out_meta, link_revoked_in_flight, now);
    tx.commit().map_err(|e| e.to_string())?;
    Ok(clean_body)
}

async fn finish_turn(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    after: i64,
    result_status: &str,
    answer: &str,
    raw_media: &[Value],
) -> Result<String, String> {
    finish_turn_with_usage(ctx, lease, after, result_status, answer, raw_media, None, None, &[]).await
}

#[allow(clippy::too_many_arguments)]
async fn finish_turn_with_usage(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    after: i64,
    result_status: &str,
    answer: &str,
    raw_media: &[Value],
    turn_id: Option<&str>,
    budget: Option<&Value>,
    models: &[String],
) -> Result<String, String> {
    let TurnCtx { db, cfg, tenant, thread, .. } = *ctx;
    // Merge explicit turn artifacts with any session paths linked in the answer text (handles resends).
    let mut combined_raw: Vec<Value> = raw_media.to_vec();
    let linked_paths = extract_linked_session_paths(answer);
    for linked_path in &linked_paths {
        push_unique_artifact(&mut combined_raw, linked_path, &Value::Null);
    }
    let (staged_media, missing_artifacts) = stage_turn_artifacts(ctx, &combined_raw).await;
    let effective_status = if !missing_artifacts.is_empty() && result_status == "verified" {
        "partial"
    } else {
        result_status
    };

    // Reply ALWAYS routes back to the initiating request's channel, peer & EXACT authenticated origin_link_id.
    let (reply_channel_id, reply_provider_account, reply_peer_id, origin_link_id) =
        resolve_reply_origin(&*lock_db(db)?, thread, lease);

    let mut channel_media = Vec::new();
    let mut skipped_names = Vec::new();
    for m in &staged_media {
        let name = m["name"].as_str().unwrap_or("");
        let kpath = m["kageha_path"].as_str().unwrap_or("");
        // Avoid spamming phone chats with internal browser step captures unless explicitly linked in the reply.
        let is_internal_browser_shot = (kpath.starts_with("artifacts/browser/")
            || kpath.starts_with("workspace/artifacts/browser/"))
            && !linked_paths.iter().any(|p| p == kpath);
        if reply_channel_id != "desk" && is_internal_browser_shot {
            continue;
        }
        if is_visual_or_deliverable(name, m["mime_type"].as_str().unwrap_or("")) {
            channel_media.push(m.clone());
        } else if !name.is_empty() {
            skipped_names.push(name.to_string());
        }
    }

    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let linq_is_local_test = reply_channel_id == "linq"
        && db.lock().ok().is_some_and(|conn| {
            let base = db::resolve_linq_config(&conn, &tenant.id, &cfg.linq).0.api_base;
            base.starts_with("http://127.0.0.1") || base.starts_with("http://localhost")
        });

    let mut reply_text = answer.to_string();
    if !missing_artifacts.is_empty() {
        reply_text.push_str(&format!(
            "\n\nNote: could not attach {} ({} file(s) failed to stage from Kageha — check Personal Desk or ask me to resend).",
            missing_artifacts.join(", "),
            missing_artifacts.len()
        ));
    }
    let outbound_media: Vec<Value> = if reply_channel_id == "linq"
        && !channel_media.is_empty()
        && !public_url.starts_with("https://")
        && !linq_is_local_test
    {
        reply_text.push_str(&format!(
            "\n\nSaved {} file(s) to Owner Desk -> Files (start an HTTPS tunnel in Channels to receive images & videos directly in iMessage).",
            channel_media.len()
        ));
        Vec::new()
    } else {
        if !skipped_names.is_empty() && reply_channel_id != "desk" {
            reply_text.push_str(&format!("\n\nSaved {} to Owner Desk -> Files.", skipped_names.join(", ")));
        }
        channel_media
    };

    let clean_text = renderer::normalize_phone_text(&reply_text);
    let rendered = renderer::render_for_phone(&clean_text);

    let mut conn = lock_db(db)?;
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let now = db::now_ms();
    let final_admission_state = match effective_status {
        "cancelled" => "cancelled",
        "interrupted" => "interrupted",
        _ => "finished",
    };
    if let Some(l) = lease {
        let updated = tx
            .execute(
                "UPDATE inbound_requests
                 SET admission_state=?1, result_status=?2, result_summary=?3,
                     waiting_for=NULL, waiting_id=NULL,
                     last_event_seq=MAX(last_event_seq, ?4),
                     lease_owner=NULL, lease_expires_at=0, updated_at=?5
                 WHERE id=?6 AND lease_generation=?7",
                params![final_admission_state, effective_status, clean_text, after, now, l.request_id, l.lease_generation],
            )
            .map_err(|e| e.to_string())?;
        if updated == 0 {
            return Ok(clean_text);
        }
    }
    persist_turn_usage_on_conn(&tx, ctx, lease, turn_id, budget, models);
    db::update_thread_state(&tx, &thread.id, "active", None, None).map_err(|e| e.to_string())?;
    tx.execute(
        "UPDATE threads SET pending_rest=?1, last_event_seq=MAX(last_event_seq, ?2) WHERE id=?3",
        params![rendered.remainder, after, thread.id],
    )
    .map_err(|e| e.to_string())?;
    db::record_message(&tx, &tenant.id, &thread.id, &reply_channel_id, None, "out", &clean_text, &staged_media, None)
        .map_err(|e| e.to_string())?;

    let result_ref = lease.map(|l| l.request_id.as_str());
    let (dest_link_id, link_revoked_in_flight) = resolve_in_flight_dest_link(
        &tx, &tenant.id, &reply_channel_id, &reply_provider_account, &reply_peer_id, origin_link_id.as_deref(), now,
    );
    let mut part_idx: i64 = 0;
    let mut push_part = |body: &str, media: &[Value]| -> Result<(), String> {
        let dedupe_key = result_ref.map(|r| format!("res:{}:{}:{}:{}:part:{}", tenant.id, r, reply_channel_id, reply_peer_id, part_idx));
        let req = OutboundRequest {
            tenant,
            channel_id: &reply_channel_id,
            peer_id: &reply_peer_id,
            thread_id: Some(&thread.id),
            category: MessageCategory::Reply,
            dedupe_key: dedupe_key.as_deref(),
            body,
            media,
            source_due_at: None,
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        };
        let meta = DeliveryMeta {
            result_ref,
            part_index: part_idx,
            notification_created_at: None,
            destination_link_id: dest_link_id.as_deref(),
            provider_account: &reply_provider_account,
        };
        part_idx += 1;
        enqueue_origin_gated(&tx, &req, &meta, link_revoked_in_flight, now)
    };

    if rendered.chunks.is_empty() && !outbound_media.is_empty() {
        for media_item in &outbound_media {
            push_part("", std::slice::from_ref(media_item))?;
        }
    } else {
        // Channels where text and media are separate provider API calls must never combine them
        // into one outbox row so a media retry cannot duplicate accepted text.
        let atomic_text_and_media = matches!(reply_channel_id.as_str(), "linq" | "twilio_sms" | "twilio_whatsapp" | "desk");
        let single_media_attached_to_last = atomic_text_and_media && outbound_media.len() == 1;
        for (idx, chunk) in rendered.chunks.iter().enumerate() {
            let chunk_media = if single_media_attached_to_last && idx == rendered.chunks.len() - 1 {
                outbound_media.as_slice()
            } else {
                &[]
            };
            push_part(chunk, chunk_media)?;
        }
        if !single_media_attached_to_last && !outbound_media.is_empty() {
            for media_item in &outbound_media {
                push_part("", std::slice::from_ref(media_item))?;
            }
        }
    }
    tx.commit().map_err(|e| e.to_string())?;
    Ok(clean_text)
}

/// Durable background recovery loop: recovers expired leases on startup and reconciles
/// in-flight, uncertain, and accepted requests against Kageha without repeating actions.
pub fn spawn_recovery_loop(db: Db, cfg: Arc<Config>, queues: Arc<crate::router::ChannelQueues>) {
    tokio::spawn(async move {
        if let Ok(conn) = db.lock() {
            let _ = db::recover_expired_inbound_leases(&conn, db::now_ms());
        }
        loop {
            let due = db
                .lock()
                .ok()
                .and_then(|c| db::claim_due_inbound_requests(&c, "recovery", RECOVERY_LEASE_TTL_MS, 10, db::now_ms()).ok())
                .unwrap_or_default();
            for req in due {
                let (db_c, cfg_c, q_c) = (db.clone(), cfg.clone(), queues.clone());
                tokio::spawn(async move {
                    if let Err(e) = reconcile_leased_request(&db_c, &cfg_c, &q_c, req).await {
                        eprintln!("Recovery reconcile error: {e}");
                    }
                });
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

fn defer_busy_request(db: &Db, lease: &RequestLease, detail: &str, retry_ms: i64) {
    if let Ok(conn) = db.lock() {
        let now = db::now_ms();
        let _ = conn.execute(
            "UPDATE inbound_requests
             SET admission_state='received', attempts=MAX(0, attempts-1),
                 error_detail=?1, lease_owner=NULL, lease_expires_at=0,
                 next_check_at=?2, updated_at=?3
             WHERE id=?4 AND lease_generation=?5",
            params![detail, now + retry_ms, now, lease.request_id, lease.lease_generation],
        );
    }
}

fn wake_next_queued_for_session(
    db: &Db,
    cfg: &Config,
    queues: Option<&Arc<crate::router::ChannelQueues>>,
    tenant_id: &str,
    session_id: &str,
) {
    if session_id.is_empty() {
        return;
    }
    let next_id: Option<String> = db.lock().ok().and_then(|conn| {
        conn.query_row(
            "SELECT id FROM inbound_requests
             WHERE tenant_id=?1 AND kageha_session_id=?2 AND admission_state='received'
               AND payload_json IS NOT NULL AND lease_owner IS NULL
             ORDER BY created_at ASC LIMIT 1",
            params![tenant_id, session_id],
            |r| r.get(0),
        )
        .ok()
    });
    if let Some(rid) = next_id {
        let (db_c, cfg_c) = (db.clone(), Arc::new(cfg.clone()));
        let q_c = queues.cloned().unwrap_or_else(|| Arc::new(crate::router::ChannelQueues::default()));
        tokio::spawn(async move {
            let _ = reconcile_request_by_id_with_queues(&db_c, &cfg_c, &q_c, &rid).await;
        });
    }
}

pub fn reconcile_request_by_id<'a>(
    db: &'a Db,
    cfg: &'a Config,
    request_id: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<String>, String>> + Send + 'a>> {
    Box::pin(async move {
        let queues = Arc::new(crate::router::ChannelQueues::default());
        reconcile_request_by_id_with_queues(db, cfg, &queues, request_id).await
    })
}

pub fn reconcile_request_by_id_with_queues<'a>(
    db: &'a Db,
    cfg: &'a Config,
    queues: &'a Arc<crate::router::ChannelQueues>,
    request_id: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<String>, String>> + Send + 'a>> {
    Box::pin(async move {
        let claimed = db::claim_inbound_request_lease(
            &*lock_db(db)?,
            request_id,
            "reconcile-inline",
            RECOVERY_LEASE_TTL_MS,
            db::now_ms(),
        )
        .map_err(|e| e.to_string())?;
        let Some(req) = claimed else { return Ok(None) };
        reconcile_leased_request(db, cfg, queues, req).await
    })
}

async fn reconcile_leased_request(
    db: &Db,
    cfg: &Config,
    queues: &Arc<crate::router::ChannelQueues>,
    req: InboundRequestRow,
) -> Result<Option<String>, String> {
    let lease = RequestLease { request_id: req.id.clone(), lease_generation: req.lease_generation };
    let Some(tenant) = db::get_tenant(&*lock_db(db)?, &req.tenant_id).map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    if tenant.status != "active" {
        release_lease_after(db, &req.id, req.lease_generation, 30_000);
        return Ok(None);
    }
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);

    // Case 1: crashed right after durable intake before thread/session assignment
    if matches!(req.admission_state.as_str(), "received" | "routing") {
        if let (Some(tid), Some(sid), Some(payload)) = (
            req.thread_id.as_deref(),
            req.kageha_session_id.as_deref(),
            req.payload_json.as_deref().and_then(|s| serde_json::from_str::<Value>(s).ok()),
        ) {
            let thread = db::get_thread(&*lock_db(db)?, tid).map_err(|e| e.to_string())?;
            if let Some(thread) = thread {
                // Fail closed if the originating external channel link was revoked while this
                // request was queued/deferred — never execute on Kageha for a revoked link!
                if req.channel_id != "desk" {
                    let revoked = {
                        let conn = lock_db(db)?;
                        resolve_in_flight_dest_link(
                            &conn,
                            &tenant.id,
                            &req.channel_id,
                            &req.provider_account,
                            &req.peer_id,
                            req.origin_link_id.as_deref(),
                            db::now_ms(),
                        )
                        .1
                    };
                    if revoked {
                        update_request_admission(
                            db,
                            &lease,
                            Some("rejected"),
                            Some("blocked"),
                            Some("origin_link_revoked_before_replay"),
                            None,
                        );
                        return Ok(None);
                    }
                }
                // Never replay a deferred queued prompt while the thread is waiting on an
                // `ask_human` question/approval (Kageha `/api/chat/stream` would consume it as
                // the answer to that unrelated question!).
                if thread.state == "waiting" {
                    release_lease_after(db, &req.id, req.lease_generation, 3_000);
                    return Ok(None);
                }
                let _session_guard = queues.session_lock(&tenant.id, sid);
                let _g = _session_guard.lock().await;
                let ctx = TurnCtx { db, cfg, tenant: &tenant, kageha: &kageha, thread: &thread };
                return submit_or_reconcile_payload(&ctx, &req, &lease, &payload).await;
            }
        }
        let msg = crate::channels::InboundMessage {
            tenant_id: req.tenant_id.clone(),
            channel_id: req.channel_id.clone(),
            peer_id: req.peer_id.clone(),
            text: req.raw_text.clone(),
            external_msg_id: req.provider_event_id.clone(),
            reply_to_external_id: req.reply_to_external_id.clone(),
            media: serde_json::from_str(&req.media_json).unwrap_or_default(),
            received_at: req.received_at,
            provider_account: req.provider_account.clone(),
            sender_id: (!req.sender_id.is_empty()).then(|| req.sender_id.clone()),
            conversation_kind: req.conversation_kind.clone(),
        };
        release_lease_after(db, &req.id, req.lease_generation, 0);
        let reply = Box::pin(crate::router::handle_durable_inbound(
            db.clone(), Arc::new(cfg.clone()), queues.clone(), req, msg,
        ))
        .await?;
        return Ok(Some(reply));
    }

    let (Some(tid), Some(sid)) = (req.thread_id.as_deref(), req.kageha_session_id.as_deref()) else {
        release_lease_after(db, &req.id, req.lease_generation, 10_000);
        return Ok(None);
    };
    let Some(thread) = db::get_thread(&*lock_db(db)?, tid).map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    let ctx = TurnCtx { db, cfg, tenant: &tenant, kageha: &kageha, thread: &thread };

    // Case 2: waiting -> check if resolved externally without re-notifying while still waiting.
    if req.admission_state == "waiting" {
        let id_matches = |obj: &Value, keys: &[&str], fallback: Option<&str>| match req.waiting_id.as_deref() {
            Some(eid) => {
                keys.iter().any(|k| obj[*k].as_str() == Some(eid))
                    || (fallback == Some(eid) && keys.iter().all(|k| obj.get(*k).is_none()))
            }
            None => true,
        };
        match kageha.poll_events(sid, req.turn_id.as_deref(), req.last_event_seq, 100).await {
            Ok(page) => {
                let saw_done_event = page["events"]
                    .as_array()
                    .is_some_and(|evs| evs.iter().any(|ev| event_kind(ev) == "done"));
                // Authoritative `turn.input_wait` in Kageha has `{"state":"waiting"}` without an ID
                // even after emitting a `done` event, so it keeps a waiting question parked cleanly.
                let input_wait = page["turn"].get("input_wait").filter(|v| v.is_object());
                let parked_input_wait = input_wait.is_some_and(|v| {
                    v["state"].as_str() == Some("waiting")
                        && (id_matches(v, &["question_id", "id"], Some("pending"))
                            || (first_str(v, &["question_id", "id"]).is_none()
                                && req.waiting_for.as_deref().is_some_and(|wf| wf.starts_with("question:"))))
                });
                let live = &page["live"];
                let still_waiting = parked_input_wait
                    || (is_live_running(&page, true)
                        && !saw_done_event
                        && (live.get("pending_approval")
                            .is_some_and(|v| v.is_object() && id_matches(v, &["approval_id", "id"], None))
                            || live.get("browser_handoffs").and_then(|v| v.as_array())
                                .is_some_and(|arr| arr.iter().any(|h| id_matches(h, &["id", "handoff_id"], Some("active"))))));
                if still_waiting {
                    release_lease_after(db, &req.id, req.lease_generation, 10_000);
                    return Ok(None);
                }
                let continued_tid = input_wait
                    .filter(|v| v["state"].as_str() == Some("continued"))
                    .and_then(|v| first_str(v, &["turn_id", "continued_turn_id"]))
                    .map(str::to_string);
                if let Ok(conn) = db.lock() {
                    let now = db::now_ms();
                    let changed = conn
                        .execute(
                            "UPDATE inbound_requests
                             SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL,
                                 turn_id=COALESCE(?4, turn_id), updated_at=?1
                             WHERE id=?2 AND lease_generation=?3",
                            params![now, req.id, req.lease_generation, continued_tid.as_deref()],
                        )
                        .unwrap_or(0);
                    if changed == 0 {
                        return Ok(None);
                    }
                    if let Some(ref wid) = req.waiting_id {
                        let _ = conn.execute(
                            "UPDATE pending_decisions SET status='resolved', updated_at=?1
                             WHERE tenant_id=?2 AND thread_id=?3 AND decision_id=?4 AND status='pending'",
                            params![now, tenant.id, thread.id, wid],
                        );
                    }
                    let _ = db::update_thread_state(
                        &conn,
                        &thread.id,
                        "working",
                        None,
                        continued_tid.as_deref().or(req.turn_id.as_deref()),
                    );
                }
                let mut next_req = req.clone();
                if continued_tid.is_some() {
                    next_req.turn_id = continued_tid;
                }
                return poll_recovery_slice(&ctx, &next_req, &lease).await;
            }
            Err(_) => {
                release_lease_after(db, &req.id, req.lease_generation, 10_000);
                return Ok(None);
            }
        }
    }

    // Case 2b: interrupted without a persisted summary -> inspect saved turn/receipt evidence
    if req.admission_state == "interrupted" && req.result_summary.is_none() {
        let mut recovered_text = String::new();
        let mut recovered_files: Vec<Value> = Vec::new();
        if let Some(tid) = req.turn_id.as_deref() {
            recover_saved_turn(&kageha, sid, tid, &mut recovered_text, &mut recovered_files).await;
        }
        if recovered_text.trim().is_empty() {
            recovered_text = honest_empty_result_message("interrupted").to_string();
        }
        return finish_turn(&ctx, Some(&lease), req.last_event_seq, "interrupted", &recovered_text, &recovered_files)
            .await
            .map(Some);
    }

    // Case 3: submitting or uncertain -> reconcile via GET /api/sessions/{s}/requests/{r} before ANY resubmit!
    if matches!(req.admission_state.as_str(), "submitting" | "uncertain") {
        let backoff = (5_000i64 * (1i64 << req.attempts.clamp(0, 5))).min(60_000);
        match kageha.get_request_receipt(sid, &req.client_request_id).await {
            RequestLookupOutcome::Found(val) => {
                let receipt = &val["receipt"];
                let state = receipt["state"].as_str().unwrap_or("");
                let turn_id = first_str(receipt, &["turn_id"]).map(str::to_string).or_else(|| req.turn_id.clone());
                let result_status = receipt["result_status"].as_str().unwrap_or("");
                let pre_effect = receipt["pre_effect"].as_str();
                match state {
                    "received" => {
                        release_lease_after(db, &req.id, req.lease_generation, 2_000);
                        return Ok(None);
                    }
                    "rejected" => {
                        let reason = first_str(receipt, &["message", "error"]).unwrap_or("Request was rejected by Kageha");
                        update_request_admission(db, &lease, Some("rejected"), Some("rejected"), Some(reason), None);
                        return Ok(None);
                    }
                    "accepted" | "finished" if !(state == "finished" && turn_id.is_none() && result_status == "interrupted") => {
                        if turn_id.is_none() {
                            release_lease_after(db, &req.id, req.lease_generation, backoff);
                            return Ok(None);
                        }
                        mark_request_accepted(db, &lease, turn_id.as_deref(), None);
                    }
                    "interrupted" => {
                        let msg = match pre_effect {
                            Some(eff) => format!("This task was interrupted ({eff}) before confirmation. Check Owner Desk before retrying."),
                            None => "This task was interrupted before finishing — check Owner Desk to review what completed or continue.".into(),
                        };
                        return finish_turn(&ctx, Some(&lease), req.last_event_seq, "interrupted", &msg, &[]).await.map(Some);
                    }
                    "finished" => {
                        let msg = match pre_effect {
                            Some(eff) => format!("Admission was interrupted after {eff}. Check Owner Desk before repeating this action."),
                            None => "Admission was interrupted before execution — check Owner Desk to retry safely.".into(),
                        };
                        return finish_turn(&ctx, Some(&lease), req.last_event_seq, "interrupted", &msg, &[]).await.map(Some);
                    }
                    _ if result_status == "rejected" || receipt["admission"].as_str() == Some("rejected") => {
                        let reason = first_str(receipt, &["message", "error"]).unwrap_or("Request was rejected by Kageha");
                        update_request_admission(db, &lease, Some("rejected"), Some("rejected"), Some(reason), None);
                        return Ok(None);
                    }
                    _ => {
                        // Never poll unfiltered session events on an unknown receipt shape.
                        release_lease_after(db, &req.id, req.lease_generation, backoff);
                        return Ok(None);
                    }
                }
                let mut updated_req = req.clone();
                updated_req.turn_id = turn_id;
                return poll_recovery_slice(&ctx, &updated_req, &lease).await;
            }
            RequestLookupOutcome::RequestNotFound { session_exists, session_erased } => {
                // Only resubmit when Kageha explicitly confirms replay safety + existing session + frozen payload.
                let caps = kageha.capabilities().await.unwrap_or_default();
                if caps.request_lookup && caps.replay_protection && session_exists && !session_erased && req.attempts < 2 {
                    if let Some(payload) = req.payload_json.as_deref().and_then(|s| serde_json::from_str::<Value>(s).ok()) {
                        let _session_guard = queues.session_lock(&tenant.id, sid);
                        let _g = _session_guard.lock().await;
                        return submit_or_reconcile_payload(&ctx, &req, &lease, &payload).await;
                    }
                }
                release_lease_after(db, &req.id, req.lease_generation, backoff);
                return Ok(None);
            }
            RequestLookupOutcome::SessionNotFound => {
                update_request_admission(
                    db, &lease, Some("rejected"), Some("unconfirmed"),
                    Some("Kageha session not found or erased during recovery"), None,
                );
                return Ok(None);
            }
            RequestLookupOutcome::EndpointMissing | RequestLookupOutcome::Unavailable(_) => {
                release_lease_after(db, &req.id, req.lease_generation, backoff);
                return Ok(None);
            }
        }
    }

    // Case 3: accepted -> poll a bounded slice and persist progress
    let out = poll_recovery_slice(&ctx, &req, &lease).await;
    if matches!(out, Ok(Some(_))) {
        wake_next_queued_for_session(db, cfg, Some(queues), &tenant.id, sid);
    }
    out
}

async fn submit_or_reconcile_payload(
    ctx: &TurnCtx<'_>,
    req: &InboundRequestRow,
    lease: &RequestLease,
    payload: &Value,
) -> Result<Option<String>, String> {
    let TurnCtx { db, tenant, kageha, .. } = *ctx;
    let autonomy = normalized_autonomy(&tenant.autonomy);
    ensure_session_permissions(ctx, Some(lease), autonomy, false).await?;
    {
        let conn = lock_db(db)?;
        let changed = conn
            .execute(
                "UPDATE inbound_requests SET admission_state='submitting', attempts=attempts+1, updated_at=?1
                 WHERE id=?2 AND lease_generation=?3",
                params![db::now_ms(), req.id, req.lease_generation],
            )
            .map_err(|e| e.to_string())?;
        if changed == 0 {
            return Ok(None);
        }
    }
    match kageha.send_chat_payload(payload).await {
        SendChatOutcome::Accepted { turn_id, after_sequence, answer, .. } => {
            let after = after_sequence.unwrap_or(req.last_event_seq);
            mark_request_accepted(db, lease, turn_id.as_deref(), Some(after));
            if let Some(ans) = answer {
                return finish_turn(ctx, Some(lease), after, "verified", &ans, &[]).await.map(Some);
            }
            let mut next_req = req.clone();
            next_req.turn_id = turn_id;
            next_req.last_event_seq = after;
            poll_recovery_slice(ctx, &next_req, lease).await
        }
        SendChatOutcome::Conflict { code, message, .. } if code == "session_busy" => {
            defer_busy_request(db, lease, &message, 2_000);
            Ok(None)
        }
        SendChatOutcome::Conflict { code, .. } if code == "admission_in_progress" => {
            release_lease_after(db, &req.id, req.lease_generation, 3_000);
            Ok(None)
        }
        SendChatOutcome::Conflict { message, .. } => {
            update_request_admission(db, lease, Some("rejected"), Some("rejected"), Some(&message), None);
            Ok(None)
        }
        SendChatOutcome::TransportError(err) | SendChatOutcome::HttpError { message: err, .. } => {
            update_request_admission(db, lease, Some("uncertain"), None, Some(&err), Some(5_000));
            Ok(None)
        }
    }
}

async fn poll_recovery_slice(
    ctx: &TurnCtx<'_>,
    req: &InboundRequestRow,
    lease: &RequestLease,
) -> Result<Option<String>, String> {
    let TurnCtx { db, thread, .. } = *ctx;
    // Use this request's own event cursor so a concurrent newer request in the same thread
    // never advances past unconsumed events belonging to this request.
    let start_seq = req.last_event_seq;
    match poll_with_budget(ctx, Some(lease), req.turn_id.as_deref(), start_seq, RECOVERY_SLICE_SECS).await {
        Ok(PollOutcome::Settled(reply)) => Ok(Some(reply)),
        Ok(PollOutcome::TimedOut(last_seq)) => {
            if let Ok(conn) = db.lock() {
                release_lease_progress(&conn, &thread.id, Some(lease), last_seq, 2_000, db::now_ms());
            }
            Ok(None)
        }
        Err(e) => {
            update_request_admission(db, lease, None, None, Some(&e), Some(5_000));
            Ok(None)
        }
    }
}

fn format_question_body(
    q: &str,
    opts: &str,
    payload: &Value,
    public_url: &str,
    session_id: &str,
    turn_id: Option<&str>,
) -> String {
    let has_form_fields = payload["fields"].as_array().is_some_and(|a| !a.is_empty());
    if has_form_fields {
        let link = desk_link(public_url, session_id, turn_id, "question", None);
        format!("{q}{opts}\n\nOr fill out in Personal Desk: {link}")
    } else {
        format!("{q}{opts}")
    }
}

pub fn desk_link(
    public_url: &str,
    session_id: &str,
    turn_id: Option<&str>,
    focus: &str,
    surface: Option<&str>,
) -> String {
    let mut link = format!("{public_url}/desk/#workspace&session={session_id}&focus={focus}");
    if let Some(t) = turn_id {
        link.push_str("&turn=");
        link.push_str(t);
    }
    if let Some(s) = surface {
        link.push_str("&surface=");
        link.push_str(s);
    }
    link
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deliverable_formats_and_mime_inference_cover_office_calendar_and_data_files() {
        for name in [
            "uji-tea-day.ics",
            "kyoto-itinerary.json",
            "kyoto-budget.csv",
            "kyoto-budget.xlsx",
            "card.docx",
            "deck.pptx",
            "notes.md",
            "bundle.zip",
            "archive.tar.gz",
            "backup.tgz",
            "raw.tar",
            "clip.mp4",
            "photo.heic",
        ] {
            assert!(
                is_visual_or_deliverable(name, "application/octet-stream"),
                "{name} should be deliverable"
            );
        }
        assert_eq!(
            infer_mime_for_filename("budget.csv", "text/plain"),
            "text/csv"
        );
        assert_eq!(
            infer_mime_for_filename("archive.tar.gz", "application/octet-stream"),
            "application/gzip"
        );
        assert_eq!(
            infer_mime_for_filename("bundle.zip", "application/octet-stream"),
            "application/zip"
        );
        assert_eq!(
            infer_mime_for_filename("raw.tar", "application/octet-stream"),
            "application/x-tar"
        );
        assert_eq!(
            infer_mime_for_filename("photo.heic", "application/octet-stream"),
            "image/heic"
        );
        assert_eq!(ext_for_mime("application/zip"), "zip");
        assert_eq!(ext_for_mime("application/gzip"), "tar.gz");
        assert_eq!(ext_for_mime("video/mp4"), "mp4");
        assert_eq!(
            infer_mime_for_filename("uji.ics", "application/octet-stream"),
            "text/calendar"
        );
        assert_eq!(
            infer_mime_for_filename("budget.xlsx", "application/octet-stream"),
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        );
        assert_eq!(
            infer_mime_for_filename("card.docx", "application/octet-stream"),
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        );
        assert_eq!(
            infer_mime_for_filename("deck.pptx", "application/octet-stream"),
            "application/vnd.openxmlformats-officedocument.presentationml.presentation"
        );
    }

    #[test]
    fn extracts_markdown_linked_session_paths_for_resends() {
        let answer = "Here are the two missing files again:\n\n\
            1. [Uji Tea Day calendar event](workspace/outputs/uji-tea-day.ics)\n\
            2. [Three-day Kyoto itinerary](workspace/outputs/kyoto-itinerary.json)\n\
            See also [Site](https://kageha.ca) and [Escape](../secret.txt).";
        let paths = extract_linked_session_paths(answer);
        assert_eq!(
            paths,
            vec![
                "workspace/outputs/uji-tea-day.ics".to_string(),
                "workspace/outputs/kyoto-itinerary.json".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn inbound_media_download_reports_http_and_size_errors_honestly() {
        use axum::{http::StatusCode, routing::get, Router};

        let app = Router::new()
            .route("/missing.pdf", get(|| async { StatusCode::NOT_FOUND }))
            .route(
                "/huge.mp4",
                get(|| async {
                    (
                        StatusCode::OK,
                        [("content-type", "video/mp4")],
                        vec![0u8; MAX_INBOUND_REMOTE_BYTES + 1],
                    )
                }),
            )
            .route(
                "/sample.tar.gz",
                get(|| async {
                    (
                        StatusCode::OK,
                        [("content-type", "application/octet-stream")],
                        vec![0x1fu8, 0x8b, 0x08, 0x00],
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let http = reqwest::Client::new();
        let err_404 = download_inbound_media(
            &http,
            &format!("http://{addr}/missing.pdf"),
            &json!({"name": "missing.pdf"}),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err_404.contains("404"),
            "expected 404 error, got: {err_404}"
        );

        let err_big = download_inbound_media(
            &http,
            &format!("http://{addr}/huge.mp4"),
            &json!({"name": "huge.mp4"}),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err_big.contains("16 MB"),
            "expected 16 MB limit error, got: {err_big}"
        );

        let (bytes, mime, name) = download_inbound_media(
            &http,
            &format!("http://{addr}/sample.tar.gz"),
            &json!({"name": "sample.tar.gz", "mime_type": "application/octet-stream"}),
            None,
        )
        .await
        .unwrap();
        assert_eq!(bytes.len(), 4);
        assert_eq!(mime, "application/gzip");
        assert_eq!(name, "sample.tar.gz");
    }

    #[test]
    fn personal_context_exposes_live_desk_links_channels_and_self_extension_guidance() {
        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let mut cfg = Config::from_env();
        cfg.public_url = "https://yori.example.com".into();
        cfg.mac_messages_local = false;
        cfg.linq.api_token = None;
        cfg.telegram.bot_token = None;
        cfg.twilio.account_sid = None;
        cfg.twilio.auth_token = None;
        cfg.whatsapp_qr.enabled = false;
        cfg.linq.api_token = Some("tok".into());
        cfg.twilio.account_sid = Some("AC123".into());
        cfg.twilio.auth_token = Some("sec".into());
        cfg.twilio.voice_from = Some("+15550001111".into());

        let tenant = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap()
        };
        let thread = ThreadRow {
            id: "thr_1".into(),
            tenant_id: tenant.id.clone(),
            channel_id: "linq".into(),
            peer_id: "chat-1".into(),
            kageha_session_id: "sess_1".into(),
            title: "Test".into(),
            state: "active".into(),
            waiting_for: None,
            last_turn_id: None,
            last_event_seq: 0,
            pending_rest: None,
            updated_at: 0,
            last_context_tokens: None,
            last_owner_at: 0,
        };
        let ctx = build_personal_context(&db, &cfg, &tenant, &thread, &thread.channel_id, &thread.peer_id, "full");
        assert_eq!(ctx["desk"]["url"], "https://yori.example.com/desk/");
        assert_eq!(
            ctx["desk"]["links"]["apps"],
            "https://yori.example.com/desk/#connections/apps"
        );
        let gateways = ctx["configured_gateways"].as_array().unwrap();
        assert!(gateways.contains(&json!("linq")));
        assert!(gateways.contains(&json!("twilio_voice")));
        let guide = ctx["execution_guidance"].as_str().unwrap();
        assert!(guide.contains("mcp_manage") && guide.contains("skill_author"));
    }

    #[test]
    fn personal_context_follow_up_is_compact_stable_and_omits_links_and_topics() {
        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let mut cfg = Config::from_env();
        cfg.public_url = "https://yori.example.com".into();
        cfg.mac_messages_local = false;
        cfg.linq.api_token = None;
        cfg.telegram.bot_token = None;
        cfg.twilio.account_sid = None;
        cfg.twilio.auth_token = None;
        cfg.whatsapp_qr.enabled = false;

        let (tenant, thread_t1, thread_followup) = {
            let conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
            let sibling = db::create_thread(&conn, &tenant.id, "linq", "chat-1", "sess_sib", "Grocery list").unwrap();
            db::record_message(&conn, &tenant.id, &sibling.id, "linq", None, "in", "Buy matcha and oat milk", &[], None).unwrap();

            let main_thr = db::create_thread(&conn, &tenant.id, "linq", "chat-1", "sess_1", "Itinerary").unwrap();
            for batch in 0..2 {
                let media = vec![
                    json!({"name": format!("a{batch}_1.pdf"), "kageha_path": format!("outputs/a{batch}_1.pdf"), "mime_type": "application/pdf"}),
                    json!({"name": format!("a{batch}_2.png"), "kageha_path": format!("outputs/a{batch}_2.png"), "mime_type": "image/png"}),
                ];
                db::record_message(&conn, &tenant.id, &main_thr.id, "linq", None, "out", "here", &media, None).unwrap();
            }
            let mut followup = main_thr.clone();
            followup.last_turn_id = Some("turn_1".into());
            (tenant, main_thr, followup)
        };

        let ctx1 = build_personal_context(&db, &cfg, &tenant, &thread_t1, &thread_t1.channel_id, &thread_t1.peer_id, "full");
        let ctx2 = build_personal_context(&db, &cfg, &tenant, &thread_followup, &thread_followup.channel_id, &thread_followup.peer_id, "full");

        assert!(ctx1["desk"]["links"].is_object());
        assert!(ctx1["recent_topics"].as_array().is_some_and(|a| !a.is_empty()));
        assert_eq!(ctx1["recent_artifacts"].as_array().unwrap().len(), 3);
        assert!(ctx1["communication_style"].as_str().unwrap().contains("warm"));
        assert!(ctx1.get("verified_channels").is_none());
        assert!(ctx1.get("configured_gateways").is_none());

        assert_eq!(ctx2["desk"]["url"], "https://yori.example.com/desk/");
        // Prefix-stable across turns: desk.links and Full Autonomy execution_guidance stay identical
        assert_eq!(ctx2["desk"]["links"], ctx1["desk"]["links"]);
        assert_eq!(ctx2["execution_guidance"], ctx1["execution_guidance"]);
        assert!(ctx2["execution_guidance"].as_str().unwrap().contains("Full autonomy"));
        assert!(ctx2.get("recent_topics").is_none());
        assert_eq!(ctx2["recent_artifacts"].as_array().unwrap().len(), 3);
        assert!(ctx2["recent_artifacts"][0].get("mime_type").is_none());

        let len1 = ctx1.to_string().len();
        let len2 = ctx2.to_string().len();
        assert!(
            len2 < len1,
            "expected follow-up context ({len2}) to omit sibling topics and be smaller than turn-1 ({len1})"
        );
    }

    #[tokio::test]
    async fn stale_lease_generation_cannot_persist_usage_or_outbox() {
        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let cfg = Config::from_env();
        let (tenant, thread) = {
            let conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
            let thread = db::create_thread(&conn, &tenant.id, "linq", "chat-1", "sess_1", "T").unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state,
                    lease_generation, received_at, created_at, updated_at
                 ) VALUES ('req_stale', 'default', 'linq', '', 'chat-1', 'cr-stale', ?1, 'sess_1', 'turn_1', 'hi', 'accepted', 2, ?2, ?2, ?2)",
                params![thread.id, now],
            ).unwrap();
            (tenant, thread)
        };
        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
        let ctx = TurnCtx { db: &db, cfg: &cfg, tenant: &tenant, kageha: &kageha, thread: &thread };
        let stale_lease = RequestLease { request_id: "req_stale".into(), lease_generation: 1 };
        let budget = json!({"used_model_calls": 1, "reported_input_tokens": 900});

        persist_turn_usage(&ctx, Some(&stale_lease), Some("turn_1"), Some(&budget), &["gpt-4o".into()]);
        finish_turn(&ctx, Some(&stale_lease), 4, "verified", "stale reply", &[]).await.unwrap();

        let conn = db.lock().unwrap();
        let (state, usage): (String, Option<String>) = conn
            .query_row(
                "SELECT admission_state, usage_json FROM inbound_requests WHERE id='req_stale'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, "accepted");
        assert!(usage.is_none());
        let outbox_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0))
            .unwrap();
        assert_eq!(outbox_cnt, 0);
    }

    #[tokio::test]
    async fn reconcile_leased_request_clears_waiting_when_turn_not_running_even_with_stale_approval() {
        use axum::{routing::get, Json, Router};

        let mock = Router::new().route(
            "/api/sessions/{sid}/events",
            get(|| async {
                Json(json!({
                    "events": [{"sequence": 7, "kind": "done", "payload": {"message": "Done despite stale approval."}}],
                    "next_after": 7,
                    "has_more": false,
                    "turn": {"running": false, "native_status": "done"},
                    "live": {"pending_approval": {"approval_id": "appr-1", "detail": "stale"}}
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let cfg = Config::from_env();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "peer-w", "sess_w", "Wait").unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state,
                    waiting_for, waiting_id, last_event_seq, next_check_at, received_at, created_at, updated_at
                 ) VALUES ('req_wait_stale', 'default', 'telegram', '', 'peer-w', 'cr-w', ?1, 'sess_w', 'turn_w', 'go', 'waiting', 'approval', 'appr-1', 2, 0, ?2, ?2, ?2)",
                params![t.id, now],
            ).unwrap();
        }
        let outcome = reconcile_request_by_id(&db, &cfg, "req_wait_stale").await.unwrap();
        assert_eq!(outcome.as_deref(), Some("Done despite stale approval."));
        let state: String = db
            .lock()
            .unwrap()
            .query_row("SELECT admission_state FROM inbound_requests WHERE id='req_wait_stale'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(state, "finished");
    }

    #[tokio::test]
    async fn sync_usage_from_kageha_skips_already_synced_and_advances_next_after() {
        use axum::{extract::{Query, State}, routing::get, Json, Router};
        use std::collections::HashMap;
        use std::sync::Mutex;

        type PollCallLog = Arc<Mutex<Vec<(Option<String>, i64)>>>;
        let calls: PollCallLog = Arc::new(Mutex::new(Vec::new()));
        let calls_c = calls.clone();
        let mock = Router::new()
            .route(
                "/api/sessions/{sid}/events",
                get(|State(log): State<PollCallLog>, Query(q): Query<HashMap<String, String>>| async move {
                    let tid = q.get("turn_id").cloned();
                    let after: i64 = q.get("after").and_then(|s| s.parse().ok()).unwrap_or(0);
                    log.lock().unwrap().push((tid, after));
                    if after == 0 {
                        Json(json!({
                            "events": [{"kind": "assistant_narrative", "payload": {"model": "claude-3-5"}}],
                            "next_after": 10,
                            "has_more": true
                        }))
                    } else {
                        Json(json!({
                            "events": [{"sequence": 11, "kind": "request_budget", "payload": {"used_model_calls": 2, "last_call_input_tokens": 1200}}],
                            "next_after": 11,
                            "has_more": false
                        }))
                    }
                }),
            )
            .with_state(calls_c);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let tenant = {
            let conn = db.lock().unwrap();
            let t = db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            let thr = db::create_thread(&conn, &t.id, "linq", "peer-u", "sess_u", "Usage").unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state, usage_json,
                    received_at, created_at, updated_at
                 ) VALUES ('req_synced', 'default', 'linq', '', 'peer-u', 'cr-s1', ?1, 'sess_u', 't_old', 'old', 'finished', '{\"used_model_calls\":1}', ?2, ?2, ?2)",
                params![thr.id, now],
            ).unwrap();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state,
                    received_at, created_at, updated_at
                 ) VALUES ('req_unsynced', 'default', 'linq', '', 'peer-u', 'cr-s2', ?1, 'sess_u', 't_new', 'new', 'finished', ?2, ?2, ?2)",
                params![thr.id, now],
            ).unwrap();
            t
        };

        let synced = sync_usage_from_kageha(&db, &tenant, 10).await;
        assert_eq!(synced, 1);

        let recorded = calls.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec![(Some("t_new".into()), 0), (Some("t_new".into()), 10)]
        );
        let usage: Option<String> = db
            .lock()
            .unwrap()
            .query_row("SELECT usage_json FROM inbound_requests WHERE id='req_unsynced'", [], |r| r.get(0))
            .unwrap();
        assert!(usage.as_deref().is_some_and(|u| u.contains("1200")));
    }

    #[tokio::test]
    async fn p0_rejected_admission_never_polls_unrelated_session_events() {
        use axum::{routing::get, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let events_hits = Arc::new(AtomicUsize::new(0));
        let hits_c = events_hits.clone();
        let mock = Router::new()
            .route(
                "/api/sessions/{sid}/requests/{rid}",
                get(|| async {
                    Json(json!({
                        "receipt": {
                            "state": "rejected",
                            "turn_id": "",
                            "result_status": "error",
                            "message": "policy rejected"
                        }
                    }))
                }),
            )
            .route(
                "/api/sessions/{sid}/events",
                get(move || {
                    let h = hits_c.clone();
                    async move {
                        h.fetch_add(1, Ordering::SeqCst);
                        Json(json!({
                            "events": [{"sequence": 1, "kind": "done", "payload": {"message": "Unrelated older turn"}}],
                            "next_after": 1,
                            "has_more": false,
                            "turn": {"running": false, "native_status": "done"}
                        }))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let cfg = Config::from_env();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "peer-r", "sess_r", "Rej").unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, raw_text, admission_state, next_check_at,
                    received_at, created_at, updated_at
                 ) VALUES ('req_rej', 'default', 'telegram', '', 'peer-r', 'cr-rej', ?1, 'sess_r', 'run', 'uncertain', 0, ?2, ?2, ?2)",
                params![t.id, now],
            ).unwrap();
        }
        let outcome = reconcile_request_by_id(&db, &cfg, "req_rej").await.unwrap();
        assert!(outcome.is_none());
        assert_eq!(events_hits.load(Ordering::SeqCst), 0, "rejected receipt must never poll session events");
        let conn = db.lock().unwrap();
        let (adm, res): (String, Option<String>) = conn
            .query_row("SELECT admission_state, result_status FROM inbound_requests WHERE id='req_rej'", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(adm, "rejected");
        assert_eq!(res.as_deref(), Some("rejected"));
        let outbox_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap();
        assert_eq!(outbox_cnt, 0);
    }

    #[tokio::test]
    async fn p0_parked_input_wait_stays_waiting_and_follows_continuation_turn() {
        use axum::{extract::{Query, State}, routing::get, Json, Router};
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicBool, Ordering};

        // Reproduce Kageha's exact `webui/mod.rs:161-183,436-439` projection:
        // - Parked waiting: `done` event emitted + `native_status: "unverified"` + `input_wait: {"state":"waiting"}` (no id/prompt inside `input_wait`)
        // - Continued: `native_status: "unverified"` + `input_wait: {"state":"continued","turn_id":"turn_cont_2"}`
        let answered = Arc::new(AtomicBool::new(false));
        let mock = Router::new()
            .route(
                "/api/sessions/{sid}/events",
                get(|State(ans): State<Arc<AtomicBool>>, Query(q): Query<HashMap<String, String>>| async move {
                    let tid = q.get("turn_id").map(String::as_str).unwrap_or("");
                    if !ans.load(Ordering::SeqCst) {
                        Json(json!({
                            "events": [{"sequence": 3, "kind": "done", "payload": {"message": "Which date works?"}}],
                            "next_after": 3,
                            "has_more": false,
                            "turn": {
                                "running": false,
                                "native_status": "unverified",
                                "input_wait": { "state": "waiting" }
                            },
                            "live": {}
                        }))
                    } else if tid == "turn_cont_2" {
                        Json(json!({
                            "events": [{"sequence": 8, "kind": "done", "payload": {"message": "Booked for Friday."}}],
                            "next_after": 8,
                            "has_more": false,
                            "turn": {"running": false, "native_status": "done"},
                            "live": {}
                        }))
                    } else {
                        Json(json!({
                            "events": [],
                            "next_after": 4,
                            "has_more": false,
                            "turn": {
                                "running": false,
                                "native_status": "unverified",
                                "input_wait": {
                                    "state": "continued",
                                    "turn_id": "turn_cont_2"
                                }
                            },
                            "live": {}
                        }))
                    }
                }),
            )
            .with_state(answered.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let cfg = Config::from_env();
        let thread_id = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "peer-p", "sess_p", "Parked").unwrap();
            let now = db::now_ms();
            // Seed existing pending question evidence so ID recovery pulls `q_parked_1` even when `input_wait` omits it.
            let _ = db::upsert_pending_decision(&conn, "default", Some("req_park"), &t.id, "sess_p", Some("turn_p1"), "question", "q_parked_1", "Which date works?", None);
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state, last_event_seq,
                    next_check_at, received_at, created_at, updated_at
                 ) VALUES ('req_park', 'default', 'telegram', '', 'peer-p', 'cr-p', ?1, 'sess_p', 'turn_p1', 'book it', 'accepted', 0, 0, ?2, ?2, ?2)",
                params![t.id, now],
            ).unwrap();
            t.id
        };

        // 1. Parked input_wait (even with a `done` event emitted!) transitions to waiting, NOT terminal.
        let prompt = reconcile_request_by_id(&db, &cfg, "req_park").await.unwrap().unwrap();
        assert!(prompt.contains("Which date works?"));
        let (adm, wid): (String, Option<String>) = db
            .lock()
            .unwrap()
            .query_row("SELECT admission_state, waiting_id FROM inbound_requests WHERE id='req_park'", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(adm, "waiting");
        assert_eq!(wid.as_deref(), Some("q_parked_1"));

        // 2. While still parked (`input_wait: {"state":"waiting"}` without ID), recovery keeps it waiting.
        assert!(reconcile_request_by_id(&db, &cfg, "req_park").await.unwrap().is_none());

        // 3. Once answered and Kageha emits `input_wait: {"state":"continued","turn_id":"turn_cont_2"}`, recovery follows turn_cont_2.
        answered.store(true, Ordering::SeqCst);
        let woken = db::wake_waiting_inbound_request(&db.lock().unwrap(), "default", &thread_id, "question", Some("q_parked_1"), db::now_ms()).unwrap();
        assert_eq!(woken.as_deref(), Some("req_park"));
        let done_msg = reconcile_request_by_id(&db, &cfg, "req_park").await.unwrap().unwrap();
        assert_eq!(done_msg, "Booked for Friday.");
        let (final_adm, final_tid): (String, Option<String>) = db
            .lock()
            .unwrap()
            .query_row("SELECT admission_state, turn_id FROM inbound_requests WHERE id='req_park'", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(final_adm, "finished");
        assert_eq!(final_tid.as_deref(), Some("turn_cont_2"));
    }

    #[tokio::test]
    async fn p0_two_waiting_approvals_stale_duplicate_and_recovery_permission_downgrade() {
        use axum::{http::StatusCode, routing::{get, post}, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let chat_hits = Arc::new(AtomicUsize::new(0));
        let hits_c = chat_hits.clone();
        let mock = Router::new()
            .route("/api/permissions", post(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "denied") }))
            .route(
                "/api/meta",
                get(|| async { Json(json!({ "capabilities": { "request_lookup": true, "replay_protection": true } })) }),
            )
            .route(
                "/api/sessions/{sid}/requests/{rid}",
                get(|| async { (StatusCode::NOT_FOUND, Json(json!({ "code": "request_not_found", "session_exists": true, "session_erased": false }))) }),
            )
            .route(
                "/api/chat/stream",
                post(move || {
                    let h = hits_c.clone();
                    async move {
                        h.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::OK, "{}")
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let cfg = Config::from_env();
        let tid = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "peer-2", "sess_2", "Two").unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state,
                    waiting_for, waiting_id, lease_generation, next_check_at, received_at, created_at, updated_at
                 ) VALUES
                  ('req_ap1', 'default', 'telegram', '', 'peer-2', 'cr-ap1', ?1, 'sess_2', 't1', 'one', 'waiting', 'approval:appr_1', 'appr_1', 3, 0, ?2, ?2, ?2),
                  ('req_ap2', 'default', 'telegram', '', 'peer-2', 'cr-ap2', ?1, 'sess_2', 't2', 'two', 'waiting', 'approval:appr_2', 'appr_2', 5, 0, ?2, ?2, ?2)",
                params![t.id, now],
            ).unwrap();
            t.id
        };

        // 1. Stale/unknown decision ID wakes NEITHER waiting approval; ID-less wakeup is also rejected when ambiguous (2 candidates).
        {
            let conn = db.lock().unwrap();
            assert!(db::wake_waiting_inbound_request(&conn, "default", &tid, "approval", Some("appr_stale"), db::now_ms()).unwrap().is_none());
            assert!(db::wake_waiting_inbound_request(&conn, "default", &tid, "approval", None, db::now_ms()).unwrap().is_none());
            // Exact ID wakes ONLY req_ap1 and increments its lease_generation (3 -> 4).
            let woken = db::wake_waiting_inbound_request(&conn, "default", &tid, "approval", Some("appr_1"), db::now_ms()).unwrap();
            assert_eq!(woken.as_deref(), Some("req_ap1"));
            let (st1, gen1): (String, i64) = conn.query_row("SELECT admission_state, lease_generation FROM inbound_requests WHERE id='req_ap1'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            let (st2, gen2): (String, i64) = conn.query_row("SELECT admission_state, lease_generation FROM inbound_requests WHERE id='req_ap2'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            assert_eq!((st1.as_str(), gen1), ("accepted", 4));
            assert_eq!((st2.as_str(), gen2), ("waiting", 5));
        }

        // 2. Recovery resubmission after permission downgrade (`full` -> `ask`) fails closed without calling /api/chat/stream.
        {
            let conn = db.lock().unwrap();
            conn.execute("UPDATE tenants SET autonomy='ask' WHERE id='default'", []).unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, raw_text, payload_json, admission_state,
                    next_check_at, received_at, created_at, updated_at
                 ) VALUES ('req_rec_perm', 'default', 'telegram', '', 'peer-2', 'cr-rp', ?1, 'sess_2', 'retry', '{\"session_id\":\"sess_2\",\"message\":\"retry\"}', 'uncertain', 0, ?2, ?2, ?2)",
                params![tid, now],
            ).unwrap();
        }
        let err = reconcile_request_by_id(&db, &cfg, "req_rec_perm").await.unwrap_err();
        assert!(err.contains("refusing to run with broader permissions"), "err={err}");
        assert_eq!(chat_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn p0_wake_waiting_request_is_scoped_and_preserves_per_request_cursor() {
        use axum::{extract::{Query, State}, routing::get, Json, Router};
        use std::collections::HashMap;
        use std::sync::Mutex;

        let seen_after: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
        let mock = Router::new()
            .route(
                "/api/sessions/{sid}/events",
                get(|State(log): State<Arc<Mutex<Vec<i64>>>>, Query(q): Query<HashMap<String, String>>| async move {
                    let after: i64 = q.get("after").and_then(|s| s.parse().ok()).unwrap_or(-1);
                    log.lock().unwrap().push(after);
                    Json(json!({
                        "events": [{"sequence": 6, "kind": "done", "payload": {"message": "Approval finished."}}],
                        "next_after": 6,
                        "has_more": false,
                        "turn": {"running": false, "native_status": "done"}
                    }))
                }),
            )
            .with_state(seen_after.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let cfg = Config::from_env();
        let tid = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            let t = db::create_thread(&conn, "default", "telegram", "peer-c", "sess_c", "Scoped").unwrap();
            conn.execute("UPDATE threads SET last_event_seq=25 WHERE id=?1", params![t.id]).unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state,
                    waiting_for, waiting_id, last_event_seq, next_check_at, received_at, created_at, updated_at
                 ) VALUES
                  ('req_a', 'default', 'telegram', '', 'peer-c', 'cr-a', ?1, 'sess_c', 't_a', 'a', 'waiting', 'approval:appr_1', 'appr_1', 5, 0, ?2, ?2, ?2),
                  ('req_b', 'default', 'telegram', '', 'peer-c', 'cr-b', ?1, 'sess_c', 't_b', 'b', 'waiting', 'question:q_2', 'q_2', 20, 0, ?2, ?2, ?2)",
                params![t.id, now],
            ).unwrap();
            t.id
        };

        let woken = db::wake_waiting_inbound_request(&db.lock().unwrap(), "default", &tid, "approval", Some("appr_1"), db::now_ms()).unwrap();
        assert_eq!(woken.as_deref(), Some("req_a"));
        // Unrelated req_b MUST remain waiting!
        let state_b: String = db.lock().unwrap().query_row("SELECT admission_state FROM inbound_requests WHERE id='req_b'", [], |r| r.get(0)).unwrap();
        assert_eq!(state_b, "waiting");

        let reply = reconcile_request_by_id(&db, &cfg, "req_a").await.unwrap().unwrap();
        assert_eq!(reply, "Approval finished.");
        // Must poll from req_a's own cursor (5), NOT thread's higher cursor (25)!
        assert_eq!(seen_after.lock().unwrap().first().copied(), Some(5));
    }

    #[tokio::test]
    async fn p0_fail_closed_permissions_and_suspended_tenant_recovery_guard() {
        use axum::{http::StatusCode, routing::{get, post}, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let chat_hits = Arc::new(AtomicUsize::new(0));
        let hits_c = chat_hits.clone();
        let mock = Router::new()
            .route("/api/permissions", post(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }))
            .route(
                "/api/chat/stream",
                post(move || {
                    let h = hits_c.clone();
                    async move {
                        h.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::OK, "{}")
                    }
                }),
            )
            .route("/api/sessions/{sid}/events", get(|| async { (StatusCode::OK, "{}") }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let cfg = Arc::new(Config::from_env());
        let (tenant, thread, req) = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            conn.execute("UPDATE tenants SET autonomy='ask' WHERE id='default'", []).unwrap();
            let t = db::get_tenant(&conn, "default").unwrap().unwrap();
            let thr = db::create_thread(&conn, "default", "desk", "owner", "sess_perm", "Perm").unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, raw_text, admission_state, next_check_at,
                    received_at, created_at, updated_at
                 ) VALUES ('req_perm', 'default', 'desk', '', 'owner', 'cr-perm', ?1, 'sess_perm', 'send email', 'received', 0, ?2, ?2, ?2)",
                params![thr.id, now],
            ).unwrap();
            let r = db::get_inbound_request(&conn, "req_perm").unwrap().unwrap();
            (t, thr, r)
        };

        let err = run_durable_turn(
            db.clone(), cfg.clone(), tenant, KagehaClient::new(format!("http://{addr}"), "tok"),
            thread, req, "send email".into(), vec![], None, None,
        ).await.unwrap_err();
        assert!(err.contains("refusing to run with broader permissions"), "got {err}");
        assert_eq!(chat_hits.load(Ordering::SeqCst), 0, "must fail closed without submitting chat");

        // Suspended tenant must never be claimed by due-recovery polling or reconciled.
        {
            let conn = db.lock().unwrap();
            conn.execute("UPDATE tenants SET status='suspended' WHERE id='default'", []).unwrap();
            conn.execute("UPDATE inbound_requests SET admission_state='accepted', next_check_at=0, lease_owner=NULL, lease_expires_at=0 WHERE id='req_perm'", []).unwrap();
            let due = db::claim_due_inbound_requests(&conn, "worker", 10_000, 10, db::now_ms()).unwrap();
            assert!(due.is_empty(), "suspended tenant requests must not be claimed");
        }
        assert!(reconcile_request_by_id(&db, &cfg, "req_perm").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn p0_saved_turn_unconfirmed_action_and_missing_artifact_honesty() {
        use axum::{http::StatusCode, routing::get, Json, Router};

        let mock = Router::new()
            .route(
                "/api/sessions/{sid}/events",
                get(|| async {
                    Json(json!({
                        "events": [{
                            "sequence": 4,
                            "kind": "done",
                            "payload": {
                                "message": "Submitted form.",
                                "turn_artifacts": [
                                    {"path": "workspace/ok.png", "name": "ok.png"},
                                    {"path": "workspace/missing.pdf", "name": "missing.pdf"}
                                ]
                            }
                        }],
                        "next_after": 4,
                        "has_more": false,
                        "turn": {"running": false, "native_status": "done"}
                    }))
                }),
            )
            .route(
                "/api/sessions/{sid}/turns/{tid}",
                get(|| async {
                    Json(json!({
                        "answer": "Submitted form.",
                        "unconfirmed_action": "Employer confirmation page did not load"
                    }))
                }),
            )
            .route(
                "/api/sessions/{sid}/files/workspace/ok.png",
                get(|| async { (StatusCode::OK, [("content-type", "image/png")], b"PNGDATA".to_vec()) }),
            )
            .route(
                "/api/sessions/{sid}/files/workspace/missing.pdf",
                get(|| async { (StatusCode::NOT_FOUND, "not found") }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            let t = db::create_thread(&conn, "default", "desk", "owner", "sess_ev", "Ev").unwrap();
            let now = db::now_ms();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, turn_id, raw_text, admission_state,
                    next_check_at, received_at, created_at, updated_at
                 ) VALUES ('req_ev', 'default', 'desk', '', 'owner', 'cr-ev', ?1, 'sess_ev', 'turn_ev', 'apply', 'accepted', 0, ?2, ?2, ?2)",
                params![t.id, now],
            ).unwrap();
        }

        let reply = reconcile_request_by_id(&db, &cfg, "req_ev").await.unwrap().unwrap();
        assert!(reply.contains("unconfirmed external action"), "reply={reply}");
        assert!(reply.contains("missing.pdf"), "reply={reply}");
        let res_status: String = db
            .lock()
            .unwrap()
            .query_row("SELECT result_status FROM inbound_requests WHERE id='req_ev'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(res_status, "unconfirmed");
    }

    #[test]
    fn extract_evidence_note_ignores_all_null_failure_object() {
        assert_eq!(extract_evidence_note(&json!({"cause": null, "code": null})), None);
        assert_eq!(extract_evidence_note(&json!({"cause": "", "ok": false})), None);
        assert_eq!(
            extract_evidence_note(&json!({"cause": "upstream_timeout", "code": 504})).as_deref(),
            Some("upstream_timeout")
        );
    }

    #[test]
    fn defer_busy_request_preserves_replay_budget() {
        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let now = db::now_ms();
        {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, "http://127.0.0.1:9", "tok", "UTC", 22, 8).unwrap();
            let t = db::create_thread(&conn, "default", "desk", "owner", "sess_busy", "Busy").unwrap();
            conn.execute(
                "INSERT INTO inbound_requests(
                    id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                    thread_id, kageha_session_id, raw_text, admission_state, attempts, lease_generation,
                    next_check_at, received_at, created_at, updated_at
                 ) VALUES ('req_b', 'default', 'linq', '', 'p1', 'cr-b', ?1, 'sess_busy', 'hi', 'submitting', 1, 3, 0, ?2, ?2, ?2)",
                params![t.id, now],
            ).unwrap();
        }
        let lease = RequestLease { request_id: "req_b".into(), lease_generation: 3 };
        defer_busy_request(&db, &lease, "session_busy", 1_000);
        let (state, attempts): (String, i64) = db
            .lock()
            .unwrap()
            .query_row("SELECT admission_state, attempts FROM inbound_requests WHERE id='req_b'", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(state, "received");
        assert_eq!(attempts, 0);
    }

    #[test]
    fn find_thread_by_external_msg_matches_cross_channel_quoted_reply() {
        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:9", "tok", "UTC", 22, 8).unwrap();
        let t = db::create_thread(&conn, "default", "desk", "owner", "sess_q", "Quoted").unwrap();
        db::record_message(&conn, "default", &t.id, "telegram", Some("9005"), "out", "Recommended: Option A", &[], None).unwrap();
        let now = db::now_ms();
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, body, media_json, status, provider_receipt, next_attempt_at, created_at)
             VALUES ('ob_1', 'default', 'telegram', '991001', ?1, 'reply', 'Recommended: Option A', '[]', 'sent', '9005', ?2, ?2)",
            params![t.id, now],
        ).unwrap();
        let found = db::find_thread_by_external_msg(&conn, "default", "telegram", "991001", "9005").unwrap();
        assert_eq!(found.map(|r| r.id), Some(t.id.clone()));
        // Another peer on the same channel must NOT bind to or read 991001's message.
        assert!(db::find_thread_by_external_msg(&conn, "default", "telegram", "999999", "9005").unwrap().is_none());
        assert_eq!(
            db::find_quoted_message_snippet(&conn, "default", &t.id, "telegram", "991001", "9005").as_deref(),
            Some("Recommended: Option A")
        );
        assert_eq!(
            db::find_quoted_message_snippet(&conn, "default", &t.id, "telegram", "999999", "9005"),
            None
        );
    }
}
