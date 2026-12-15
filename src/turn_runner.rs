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

const POLL_BACKOFF_MS: &[u64] = &[350, 600, 1000, 1500];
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

struct TurnUsage<'a> {
    turn_id: Option<&'a str>,
    budget: &'a Value,
    models: &'a [String],
}

fn is_desk_target(ctx: &TurnCtx<'_>, lease: Option<&RequestLease>) -> bool {
    let ch = lease
        .and_then(|l| ctx.db.lock().ok().and_then(|c| db::get_inbound_request(&c, &l.request_id).ok().flatten()))
        .map(|r| r.channel_id);
    ch.as_deref().unwrap_or(&ctx.thread.channel_id) == "desk"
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
    page["turn"]["running"].as_bool().or_else(|| page["running"].as_bool()).unwrap_or(default)
}

fn next_poll_delay_ms(backoff_idx: &mut usize, saw_new_events: bool) -> u64 {
    if saw_new_events {
        *backoff_idx = 0;
        return POLL_BACKOFF_MS[0];
    }
    let delay = POLL_BACKOFF_MS[*backoff_idx];
    *backoff_idx = (*backoff_idx + 1).min(POLL_BACKOFF_MS.len() - 1);
    delay
}

fn track_event_meta<'a>(ev: &'a Value, after: &mut i64, models: &mut Vec<String>, budget: &mut Option<Value>) -> (&'a str, &'a Value) {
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

pub(crate) fn is_otp_like(text: &str) -> bool { db::is_otp_like(text) }

/// Atomically marks a leased inbound request `accepted` AND synchronizes the thread to `working` + `last_turn_id`.
fn mark_request_accepted(db: &Db, thread_id: &str, lease: &RequestLease, turn_id: Option<&str>, after: Option<i64>) {
    if let Ok(mut conn) = db.lock() {
        if let Ok(tx) = conn.transaction() {
            let changed = tx.execute(
                "UPDATE inbound_requests
                 SET admission_state='accepted', turn_id=COALESCE(?1, turn_id),
                     last_event_seq=MAX(last_event_seq, COALESCE(?2, last_event_seq)),
                     error_detail=NULL, updated_at=?3
                 WHERE id=?4 AND lease_generation=?5",
                params![turn_id, after, db::now_ms(), lease.request_id, lease.lease_generation],
            ).unwrap_or(0);
            if changed == 1 {
                let _ = db::update_thread_state(&tx, thread_id, "working", None, turn_id);
            }
            let _ = tx.commit();
        }
    }
}

fn mark_request_submitting(
    db: &Db,
    lease: &RequestLease,
    thread_meta: Option<(&str, &str, Option<&str>)>,
) -> Result<bool, String> {
    let conn = lock_db(db)?;
    let now = db::now_ms();
    let changed = if let Some((tid, sid, payload_json)) = thread_meta {
        conn.execute(
            "UPDATE inbound_requests
             SET thread_id=?1, kageha_session_id=?2, payload_json=?3,
                 admission_state='submitting', attempts=attempts+1, updated_at=?4
             WHERE id=?5 AND lease_generation=?6",
            params![tid, sid, payload_json, now, lease.request_id, lease.lease_generation],
        )
    } else {
        conn.execute(
            "UPDATE inbound_requests SET admission_state='submitting', attempts=attempts+1, updated_at=?1
             WHERE id=?2 AND lease_generation=?3",
            params![now, lease.request_id, lease.lease_generation],
        )
    }
    .map_err(|e| e.to_string())?;
    Ok(changed > 0)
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

/// Enforces tenant autonomy on Kageha's session before chat submission. Fails closed whenever
/// a restrictive profile (`ask` / `auto_review`) cannot be acknowledged by Kageha.
async fn ensure_session_permissions(ctx: &TurnCtx<'_>, lease: Option<&RequestLease>, autonomy: &str, force_sync: bool) -> Result<(), String> {
    if autonomy == "full" && !force_sync {
        return Ok(());
    }
    if let Err(err) = ctx.kageha.set_session_permissions(&ctx.thread.kageha_session_id, autonomy).await {
        if autonomy != "full" {
            if let Some(l) = lease {
                let msg = format!("Could not enforce {autonomy} permission profile: {err}");
                update_request_admission(ctx.db, l, Some("rejected"), Some("blocked"), Some(&msg), None);
            }
            return Err(format!("Could not enforce your {autonomy} permission mode in Kageha ({err}); refusing to run with broader permissions."));
        }
    }
    Ok(())
}

async fn recover_saved_turn(kageha: &KagehaClient, session_id: &str, turn_id: &str, text: &mut String, attachments: &mut Vec<Value>) -> SavedTurnEvidence {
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
    usage: TurnUsage<'_>,
) {
    if !usage.budget.is_object() {
        return;
    }
    let req_id = if let Some(l) = lease {
        let valid = conn
            .query_row("SELECT 1 FROM inbound_requests WHERE id=?1 AND lease_generation=?2", params![l.request_id, l.lease_generation], |_| Ok(true))
            .unwrap_or(false);
        if !valid {
            return;
        }
        Some(l.request_id.clone())
    } else if let Some(tid) = usage.turn_id.or(ctx.thread.last_turn_id.as_deref()) {
        conn.query_row(
            "SELECT id FROM inbound_requests WHERE tenant_id=?1 AND turn_id=?2 ORDER BY created_at DESC LIMIT 1",
            params![ctx.tenant.id, tid],
            |r| r.get(0),
        )
        .ok()
    } else {
        None
    };
    if let Some(rid) = req_id {
        let _ = db::record_inbound_usage(conn, &rid, Some(&ctx.thread.id), usage.budget, usage.models);
    }
}

fn persist_turn_usage(ctx: &TurnCtx<'_>, lease: Option<&RequestLease>, turn_id: Option<&str>, budget: Option<&Value>, models: &[String]) {
    let Some(budget) = budget.filter(|v| v.is_object()) else { return };
    if let Ok(conn) = ctx.db.lock() {
        persist_turn_usage_on_conn(&conn, ctx, lease, TurnUsage { turn_id, budget, models });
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
            let has_more = page["has_more"].as_bool().unwrap_or(false);
            let Some(evs) = page["events"].as_array().filter(|a| !a.is_empty()) else {
                if has_more && after > prev_after { continue; }
                break;
            };
            for ev in evs {
                track_event_meta(ev, &mut after, &mut models, &mut budget);
            }
            if !has_more { break; }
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
    if let Some(err) = item["download_error"].as_str().filter(|s| !s.trim().is_empty()) {
        warnings.push(err.trim().to_string());
        return;
    }
    let (bytes, mime, filename) = if let Some(token) = item["token"].as_str().filter(|s| !s.is_empty()) {
        let meta: Option<(String, String, String)> = ctx.db.lock().ok().and_then(|conn| {
            conn.query_row(
                "SELECT filename, mime_type, path FROM media_blobs WHERE token=?1 AND tenant_id=?2",
                params![token, ctx.tenant.id],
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
    match ctx.kageha.upload_session_file(&ctx.thread.kageha_session_id, &filename, &mime, bytes).await {
        Ok(pinned) => attachments.push(json!(pinned)),
        Err(e) => warnings.push(format!("{filename}: {e}")),
    }
}

pub(crate) async fn ingest_inbound_media_for_thread(ctx: &TurnCtx<'_>, media: &[Value]) -> (Vec<Value>, Vec<String>) {
    let (mut attachments, mut warnings) = (Vec::new(), Vec::new());
    if media.is_empty() {
        return (attachments, warnings);
    }
    let has_tg_file = media.iter().any(|item| item["telegram_file_id"].as_str().is_some_and(|s| !s.is_empty()) && item["url"].as_str().is_none());
    let has_remote_url = has_tg_file || media.iter().any(|item| item["url"].as_str().is_some_and(is_http_url));
    let http = has_remote_url.then(|| reqwest::Client::builder().timeout(Duration::from_secs(60)).build().unwrap_or_default());
    // Resolve Telegram file URLs ephemerally in memory so raw bot tokens are never persisted in SQLite.
    let mut resolved_buf: Option<Vec<Value>> = None;
    if has_tg_file {
        if let (Some(client), Some(tg_tok)) = (
            http.as_ref(),
            ctx.db.lock().ok().and_then(|c| db::resolve_telegram_config(&c, &ctx.tenant.id, &ctx.cfg.telegram).0.bot_token),
        ) {
            let mut cloned = media.to_vec();
            crate::channels::telegram::resolve_media_urls(client, &tg_tok, &mut cloned).await;
            resolved_buf = Some(cloned);
        }
    }
    let effective_media = resolved_buf.as_deref().unwrap_or(media);
    let linq_token = (has_remote_url && ctx.thread.channel_id == "linq")
        .then(|| ctx.db.lock().ok().and_then(|c| db::resolve_linq_config(&c, &ctx.tenant.id, &ctx.cfg.linq).0.api_token))
        .flatten();
    for item in effective_media {
        ingest_media_item(ctx, item, http.as_ref(), linq_token.as_deref(), &mut attachments, &mut warnings).await;
    }
    (attachments, warnings)
}

/// Attempts in-flight steering ONLY when the single active running request on this thread matches
/// `(channel_id, peer_id)` and `thread.last_turn_id` (never steals cross-channel replies).
async fn try_steer_active_turn(
    ctx: &TurnCtx<'_>,
    req: &InboundRequestRow,
    lease: &RequestLease,
    effective_prompt: &str,
    has_attachments: bool,
) -> Option<Result<String, String>> {
    if ctx.thread.state != "working" || has_attachments || effective_prompt.trim().is_empty() || effective_prompt.len() > 16_384 {
        return None;
    }
    let target_tid = ctx.db.lock().ok().and_then(|conn| {
        conn.query_row::<(Option<String>, String, String), _, _>(
            "SELECT turn_id, channel_id, peer_id FROM inbound_requests
             WHERE tenant_id=?1 AND thread_id=?2 AND id!=?3 AND admission_state IN ('submitting','accepted')
             ORDER BY updated_at DESC LIMIT 1",
            params![ctx.tenant.id, ctx.thread.id, req.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .ok()
        .and_then(|(tid, ch, peer)| {
            let tid = tid.filter(|s| !s.is_empty())?;
            let same_turn = ctx.thread.last_turn_id.as_deref().is_none_or(|t| t == tid);
            (ch == req.channel_id && peer == req.peer_id && same_turn).then_some(tid)
        })
    })?;
    match ctx.kageha.steer_chat(&ctx.thread.kageha_session_id, Some(&target_tid), effective_prompt, &req.client_request_id).await {
        Ok(Some(steered_tid)) => {
            if let Ok(conn) = ctx.db.lock() {
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET thread_id=?1, kageha_session_id=?2, turn_id=NULLIF(?3,''),
                         admission_state='finished', result_status='accepted',
                         result_summary='Queued into active turn (steering)',
                         lease_owner=NULL, lease_expires_at=0, updated_at=?4
                     WHERE id=?5 AND lease_generation=?6",
                    params![ctx.thread.id, ctx.thread.kageha_session_id, steered_tid, db::now_ms(), lease.request_id, lease.lease_generation],
                );
            }
            Some(Ok("Got it — queued that into my current run.".into()))
        }
        Ok(None) => None, // Active turn already finished or not steerable (404/409); submit normally.
        Err(err) => {
            // Transport/5xx ambiguity: never fall through to send_chat_payload (separate dedupe store).
            update_request_admission(ctx.db, lease, Some("uncertain"), Some("unconfirmed"), Some(&err), None);
            Some(Ok("Connection hiccup while adding that to my current run — check Personal Desk before repeating so nothing runs twice.".into()))
        }
    }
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
            let leased = db::claim_inbound_request_lease(&*lock_db(&db)?, &req.id, "inline", INLINE_LEASE_TTL_MS, db::now_ms())
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "Request is already leased by another worker".to_string())?;
            RequestLease { request_id: leased.id, lease_generation: leased.lease_generation }
        }
    };

    let ctx = TurnCtx { db: &db, cfg: &cfg, tenant: &tenant, kageha: &kageha, thread: &thread };
    let autonomy = normalized_autonomy(&tenant.autonomy);
    ensure_session_permissions(&ctx, Some(&lease), autonomy, thread.last_turn_id.is_none()).await?;

    let (kageha_attachments, inbound_warnings) = ingest_inbound_media_for_thread(&ctx, &media).await;
    if !inbound_warnings.is_empty() && kageha_attachments.is_empty() && prompt.trim().is_empty() {
        let honest_reply = format!(
            "I couldn't ingest that attachment: {}. Please resend a file under 16 MB or upload it in Owner Desk -> Files.",
            inbound_warnings.join("; ")
        );
        return finish_turn(&ctx, Some(&lease), thread.last_event_seq, "failed", &honest_reply, &[], None).await;
    }

    let has_voice_note = media.iter().any(|item| {
        item["kind"].as_str() == Some("audio") || item["mime_type"].as_str().is_some_and(|m| m.starts_with("audio/"))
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
    // Exclude one-time codes from persisted replay envelopes so OTPs are never replayed or stored as secrets.
    let persisted_payload = (!is_otp_like(&prompt)).then(|| payload.to_string());

    // Serialize ONLY the fast admission step per session (never hold across polling!).
    let sess_lock = queues.as_ref().map(|q| q.session_lock(&tenant.id, &thread.kageha_session_id));
    let sess_guard = match sess_lock.as_ref() { Some(l) => Some(l.lock().await), None => None };

    if let Some(res) = try_steer_active_turn(&ctx, &req, &lease, &effective_prompt, !kageha_attachments.is_empty()).await {
        drop(sess_guard);
        return res;
    }
    if !mark_request_submitting(&db, &lease, Some((&thread.id, &thread.kageha_session_id, persisted_payload.as_deref())))? {
        return Err("Request lease superseded before submission".into());
    }

    let send_outcome = kageha.send_chat_payload(&payload).await;
    drop(sess_guard);
    match send_outcome {
        SendChatOutcome::Accepted { turn_id, after_sequence, answer, .. } => {
            let after = after_sequence.unwrap_or(thread.last_event_seq);
            mark_request_accepted(&db, &thread.id, &lease, turn_id.as_deref(), Some(after));
            let out = if let Some(ans) = answer {
                finish_turn(&ctx, Some(&lease), after, "verified", &ans, &[], None).await
            } else {
                poll_until_settled(db.clone(), cfg.clone(), tenant.clone(), kageha, thread.clone(), Some(lease), turn_id, after).await
            };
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
                finish_turn(&ctx, Some(&lease), thread.last_event_seq, "interrupted", &detail, &[], None).await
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
        "Be warm, concise plain text (no markdown). Lead with the outcome; link only final files the owner should receive."
    } else {
        "Be warm, clear, concise. Lead with the outcome; files render inline."
    };
    let autonomy_guide = if autonomy == "full" {
        "Full autonomy: finish end-to-end (native tools, mcp_manage, skill_author). Use desk.links for setup; involve owner only for OAuth/secrets. Trust verified_channels and require receipts before claiming delivery."
    } else {
        "Verify with tools; ask before external sends/mutations or mcp_manage changes. Use desk.links for setup. Trust verified_channels and require receipts before claiming delivery."
    };

    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let recent_artifacts = load_recent_thread_artifacts(db, &tenant.id, &thread.id);
    let verified_channels = load_verified_channels_summary(db, tenant);
    let configured_gateways = configured_gateways_list(cfg);

    // Keep core desk links and autonomy guidance identical across turns for KV-cache prefix stability.
    let mut ctx = json!({
        "channel": active_channel,
        "peer_id": active_peer,
        "thread_id": thread.id,
        "timezone": tenant.timezone,
        "autonomy": autonomy,
        "desk": {
            "url": format!("{public_url}/desk/"),
            "links": {
                "messaging": format!("{public_url}/desk/#connections/messaging"),
                "apps": format!("{public_url}/desk/#connections/apps"),
                "mcp_keys_template": format!("{public_url}/desk/#connections/mcp/<name>"),
                "monitoring": format!("{public_url}/desk/#connections/monitoring"),
                "memory": format!("{public_url}/desk/#memory"),
                "models": format!("{public_url}/desk/#settings/models"),
            }
        },
        "communication_style": style_guide,
        "execution_guidance": autonomy_guide,
    });
    if !verified_channels.is_empty() { ctx["verified_channels"] = json!(verified_channels); }
    if !configured_gateways.is_empty() { ctx["configured_gateways"] = json!(configured_gateways); }
    if !recent_artifacts.is_empty() { ctx["recent_artifacts"] = json!(recent_artifacts); }
    if thread.last_turn_id.is_none() {
        let recent_topics = load_recent_sibling_topics(db, &tenant.id, &thread.id);
        if !recent_topics.is_empty() { ctx["recent_topics"] = json!(recent_topics); }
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
    ) else { return Vec::new() };
    stmt.query_map(params![tenant_id, current_thread_id], |r| {
        Ok(json!({ "title": r.get::<_, String>(0)?, "state": r.get::<_, String>(1)?, "last": r.get::<_, Option<String>>(2)?.unwrap_or_default() }))
    })
    .ok()
    .map(|rows| rows.flatten().collect())
    .unwrap_or_default()
}

fn first_str<'a>(val: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|k| val.get(*k).and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()))
}

fn collect_artifacts(attachments: &mut Vec<Value>, source: &Value, keys: &[&str]) {
    for key in keys {
        if let Some(arr) = source.get(*key).and_then(|v| v.as_array()) {
            for item in arr {
                if item.get("available").and_then(|v| v.as_bool()) == Some(false) { continue; }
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
                params![admission_state, result_status, error_detail, next_delay_ms.map(|d| now + d), now, lease.request_id, lease.lease_generation],
            )
            .unwrap_or(0);
        // Never leave a thread stuck in `working` after its only in-flight request is rejected.
        if changed == 1 && admission_state == Some("rejected") {
            let _ = conn.execute(
                "UPDATE threads SET state='active', waiting_for=NULL, updated_at=?1
                 WHERE id=(SELECT thread_id FROM inbound_requests WHERE id=?2) AND state='working'
                   AND NOT EXISTS (
                       SELECT 1 FROM inbound_requests
                       WHERE thread_id=threads.id AND admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')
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
    let header_mime = res.headers().get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s).trim().to_string());
    let bytes = res.bytes().await.map_err(|e| format!("{label}: failed reading body ({e})"))?;
    if bytes.is_empty() {
        return Err(format!("{label}: file is empty"));
    }
    if bytes.len() > MAX_INBOUND_REMOTE_BYTES {
        return Err(format!("{label} exceeds the 16 MB upload limit"));
    }
    let raw_mime = item["mime_type"].as_str()
        .filter(|s| !s.is_empty() && *s != "application/octet-stream")
        .map(str::to_string)
        .or(header_mime)
        .unwrap_or_else(|| "application/octet-stream".into());
    let raw_name = item_name
        .or_else(|| url_leaf.filter(|s| s.contains('.')))
        .map(str::to_string)
        .unwrap_or_else(|| format!("attachment.{}", ext_for_mime(&raw_mime)));
    let clean_name = sanitize_filename(&raw_name);
    Ok((bytes.to_vec(), infer_mime_for_filename(&clean_name, &raw_mime), clean_name))
}

fn release_lease_progress(conn: &rusqlite::Connection, thread_id: &str, lease: Option<&RequestLease>, last_seq: i64, delay_ms: i64, now: i64) {
    if let Some(l) = lease {
        let _ = conn.execute(
            "UPDATE inbound_requests
             SET last_event_seq=MAX(last_event_seq, ?1), lease_owner=NULL, lease_expires_at=0, next_check_at=?2, updated_at=?3
             WHERE id=?4 AND lease_generation=?5",
            params![last_seq, now + delay_ms, now, l.request_id, l.lease_generation],
        );
    }
    let _ = conn.execute("UPDATE threads SET last_event_seq=MAX(last_event_seq, ?1) WHERE id=?2", params![last_seq, thread_id]);
}

fn poll_until_settled_timeout_reply(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    last_seq: i64,
    timeout_msg: &str,
) -> Result<(), String> {
    let mut conn = lock_db(ctx.db)?;
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let now = db::now_ms();
    let origin = resolve_reply_origin(&tx, ctx.thread, lease);
    release_lease_progress(&tx, &ctx.thread.id, lease, last_seq, 2_000, now);
    let dedupe = lease.map(|l| format!("working:{}:{}", ctx.tenant.id, l.request_id));
    let _ = record_and_enqueue_reply(
        &tx,
        ctx,
        lease,
        &origin,
        OutboundReply {
            category: MessageCategory::Reply,
            recorded_body: timeout_msg,
            recorded_media: &[],
            parts: &[(dedupe, timeout_msg, &[])],
        },
        now,
    );
    tx.commit().map_err(|e| e.to_string())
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
            poll_until_settled_timeout_reply(&ctx, lease.as_ref(), last_seq, timeout_msg)?;
            Ok(timeout_msg.into())
        }
    }
}

enum PollOutcome {
    Settled(String),
    TimedOut(i64),
}

enum LiveDecision<'a> {
    ContinuedTurn(&'a str),
    TerminalInputWait { status: &'static str, reason: Option<&'a str> },
    ParkedInputWait { wait: &'a Value, id: Option<&'a str>, question: Option<&'a str>, live_pending: Option<&'a Value> },
    PendingQuestion { id: Option<&'a str>, question: &'a str, payload: &'a Value, expires_at: Option<i64> },
    PendingApproval { id: Option<&'a str>, detail: &'a str, expires_at: Option<i64> },
    BrowserHandoff { handoffs: &'a [Value] },
}

impl<'a> LiveDecision<'a> {
    fn matches_waiting(&self, waiting_id: Option<&str>, waiting_for: Option<&str>) -> bool {
        let id_match = |found: Option<&str>, fallback: Option<&str>| match waiting_id {
            Some(eid) => found.or(fallback) == Some(eid),
            None => true,
        };
        match self {
            Self::ParkedInputWait { id, .. } => {
                id_match(*id, Some("pending")) || (id.is_none() && waiting_for.is_some_and(|wf| wf.starts_with("question:")))
            }
            Self::PendingQuestion { id, .. } | Self::PendingApproval { id, .. } => id_match(*id, None),
            Self::BrowserHandoff { handoffs } => {
                handoffs.iter().any(|h| id_match(first_str(h, &["id", "handoff_id"]), Some("active")))
            }
            Self::ContinuedTurn(_) | Self::TerminalInputWait { .. } => false,
        }
    }
}

/// Single source of truth for inspecting Kageha's `turn.input_wait` and `live` decisions across
/// both inline polling and background recovery.
fn detect_live_decision(page: &Value, saw_done_event: bool) -> Option<LiveDecision<'_>> {
    if let Some(wait) = page["turn"].get("input_wait").filter(|v| v.is_object()) {
        match wait["state"].as_str().unwrap_or("") {
            "continued" => {
                if let Some(tid) = first_str(wait, &["turn_id", "continued_turn_id"]) {
                    return Some(LiveDecision::ContinuedTurn(tid));
                }
            }
            "waiting" => {
                return Some(LiveDecision::ParkedInputWait {
                    wait,
                    id: first_str(wait, &["question_id", "id"]),
                    question: first_str(wait, &["question", "prompt"]),
                    live_pending: page["live"].get("pending_approval").filter(|v| v.is_object()),
                });
            }
            "cancelled" => return Some(LiveDecision::TerminalInputWait { status: "cancelled", reason: None }),
            "blocked" => {
                return Some(LiveDecision::TerminalInputWait { status: "blocked", reason: first_str(wait, &["reason", "message"]) });
            }
            _ => {}
        }
    }
    if is_live_running(page, true) && !saw_done_event {
        let live = &page["live"];
        if let Some(pending) = live.get("pending_approval").filter(|v| v.is_object()) {
            let explicit_id = first_str(pending, &["approval_id", "id"]);
            if pending["action"].as_str() == Some("ask_human") || explicit_id.is_some_and(|id| id.starts_with("question-")) {
                return Some(LiveDecision::PendingQuestion {
                    id: explicit_id,
                    question: first_str(pending, &["question", "detail"]).unwrap_or("Quick question before I keep going:"),
                    payload: pending,
                    expires_at: pending["expires_at"].as_i64(),
                });
            }
            return Some(LiveDecision::PendingApproval {
                id: explicit_id,
                detail: first_str(pending, &["detail", "action"]).unwrap_or("This step needs your OK before I go ahead"),
                expires_at: pending["expires_at"].as_i64(),
            });
        }
        if let Some(handoffs) = live.get("browser_handoffs").and_then(|v| v.as_array()).filter(|a| !a.is_empty()) {
            return Some(LiveDecision::BrowserHandoff { handoffs });
        }
    }
    None
}

fn emit_live_decision(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    active_turn_id: Option<&str>,
    after: i64,
    public_url: &str,
    final_text: &str,
    decision: LiveDecision<'_>,
) -> Result<String, String> {
    let tid_filter = active_turn_id.unwrap_or("");
    match decision {
        LiveDecision::ParkedInputWait { wait, id, question, live_pending } => {
            let (stored_qid, stored_prompt) = ctx.db.lock().ok().and_then(|conn| {
                let rid_filter = lease.map(|l| l.request_id.as_str()).unwrap_or("");
                conn.query_row::<(String, String), _, _>(
                    "SELECT decision_id, detail FROM pending_decisions
                     WHERE tenant_id=?1 AND thread_id=?2 AND kind='question' AND status='pending'
                       AND ((?3 != '' AND request_id=?3) OR (?4 != '' AND turn_id=?4))
                     ORDER BY updated_at DESC LIMIT 1",
                    params![ctx.tenant.id, ctx.thread.id, rid_filter, tid_filter],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                ).ok()
            })
            .map(|(did, d)| (Some(did), (!d.is_empty()).then_some(d)))
            .unwrap_or((None, None));
            let wait_id = id
                .or_else(|| live_pending.and_then(|p| first_str(p, &["question_id", "approval_id", "id"])))
                .or(stored_qid.as_deref())
                .unwrap_or("pending");
            let q = question
                .or_else(|| live_pending.and_then(|p| first_str(p, &["question", "detail"])))
                .or(stored_prompt.as_deref())
                .or_else(|| (!final_text.trim().is_empty()).then_some(final_text))
                .unwrap_or("Quick question before I keep going:");
            let body = format_question_body(q, "", live_pending.unwrap_or(wait), public_url, &ctx.thread.kageha_session_id, active_turn_id);
            emit_waiting(ctx, lease, WaitingSpec {
                turn_id: active_turn_id, after, kind: "question", id: wait_id, detail: q, expires_at: None,
                category: MessageCategory::Question, dedupe: &format!("wait:{}:{}:{wait_id}", ctx.tenant.id, ctx.thread.id), body: &body,
            })
        }
        LiveDecision::PendingQuestion { id, question, payload, expires_at } => {
            let qid = id.unwrap_or("pending");
            let opts = payload["options"].as_array()
                .map(|arr| arr.iter().filter_map(|o| o.as_str().or_else(|| o["label"].as_str())).collect::<Vec<_>>())
                .filter(|v| !v.is_empty())
                .map(|v| format!("\nOptions: {}", v.join(" · ")))
                .unwrap_or_default();
            let body = format_question_body(question, &opts, payload, public_url, &ctx.thread.kageha_session_id, active_turn_id);
            emit_waiting(ctx, lease, WaitingSpec {
                turn_id: active_turn_id, after, kind: "question", id: qid, detail: question, expires_at,
                category: MessageCategory::Question, dedupe: &format!("q:{}:{qid}", ctx.tenant.id), body: &body,
            })
        }
        LiveDecision::PendingApproval { id, detail, expires_at } => {
            let aid = id.unwrap_or("pending");
            let link = desk_link(public_url, &ctx.thread.kageha_session_id, active_turn_id, "approval", None);
            let body = format!("Approval needed: {detail}\nReply \"approve\" or \"deny\" (ID: {aid}), or review in Personal Desk: {link}");
            emit_waiting(ctx, lease, WaitingSpec {
                turn_id: active_turn_id, after, kind: "approval", id: aid, detail, expires_at,
                category: MessageCategory::Approval, dedupe: &format!("approval:{}:{aid}", ctx.tenant.id), body: &body,
            })
        }
        LiveDecision::BrowserHandoff { handoffs } => {
            let first = &handoffs[0];
            let handoff_id = first_str(first, &["id", "handoff_id"]).unwrap_or("active");
            let reason = first_str(first, &["reason", "summary"]).unwrap_or("I need a quick sign-in or verification in the browser.");
            let cta = crate::api::handoff::format_handoff_cta(
                public_url, is_desk_target(ctx, lease), &ctx.cfg.auth_secret, &ctx.tenant.id, &ctx.thread.kageha_session_id, &ctx.thread.id,
            );
            let body = format!("Quick browser step needed: {reason}\n{cta}");
            emit_waiting(ctx, lease, WaitingSpec {
                turn_id: active_turn_id, after, kind: "browser_handoff", id: handoff_id, detail: reason, expires_at: None,
                category: MessageCategory::Question, dedupe: &format!("handoff:{}:{}:{handoff_id}", ctx.tenant.id, ctx.thread.id), body: &body,
            })
        }
        LiveDecision::ContinuedTurn(_) | LiveDecision::TerminalInputWait { .. } => unreachable!(),
    }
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
    let (mut final_text, mut narrative_chunks) = (String::new(), Vec::<String>::new());
    let (mut terminal_failure, mut last_diagnostic) = (None::<String>, None::<String>);
    let (mut attachments, mut latest_budget, mut models) = (Vec::<Value>::new(), None::<Value>, Vec::<String>::new());
    let (mut saw_done_event, mut saw_manual_handoff) = (false, false);
    let mut backoff_idx = 0usize;

    while tokio::time::Instant::now() < deadline {
        let page = kageha.poll_events(&thread.kageha_session_id, active_turn_id.as_deref(), after, 100).await?;
        if let Some(next_after) = page["next_after"].as_i64() {
            after = after.max(next_after);
        }

        if let Some(LiveDecision::ContinuedTurn(next_tid)) = detect_live_decision(&page, false) {
            if active_turn_id.as_deref() != Some(next_tid) {
                active_turn_id = Some(next_tid.to_string());
                saw_done_event = false;
                backoff_idx = 0;
                if let Ok(conn) = db.lock() {
                    if let Some(l) = lease {
                        let _ = conn.execute(
                            "UPDATE inbound_requests SET turn_id=?1, updated_at=?2 WHERE id=?3 AND lease_generation=?4",
                            params![next_tid, db::now_ms(), l.request_id, l.lease_generation],
                        );
                    }
                    let _ = db::update_thread_state(&conn, &thread.id, "working", None, Some(next_tid));
                }
                continue;
            }
        }

        let mut saw_new_events = false;
        if let Some(events) = page["events"].as_array() {
            saw_new_events = !events.is_empty();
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
                            let mut marked = payload.clone();
                            if kind == "deliverable" {
                                if let Some(obj) = marked.as_object_mut() { obj.insert("explicit".into(), json!(true)); }
                            }
                            push_unique_artifact(&mut attachments, path, &marked);
                        }
                    }
                    _ => {}
                }
            }
        }

        let mut input_wait_terminal: Option<&'static str> = None;
        match detect_live_decision(&page, saw_done_event) {
            Some(LiveDecision::TerminalInputWait { status, reason }) => {
                input_wait_terminal = Some(status);
                if terminal_failure.is_none() {
                    terminal_failure = reason.map(str::to_string);
                }
            }
            Some(d @ (LiveDecision::ParkedInputWait { .. } | LiveDecision::PendingQuestion { .. } | LiveDecision::PendingApproval { .. } | LiveDecision::BrowserHandoff { .. })) => {
                return emit_live_decision(ctx, lease, active_turn_id.as_deref(), after, &public_url, &final_text, d)
                    .map(PollOutcome::Settled);
            }
            Some(LiveDecision::ContinuedTurn(_)) | None => {}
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
            latest_budget = latest_budget.or(saved_ev.budget);
            terminal_failure = terminal_failure.or(saved_ev.failure);
            let has_terminal_error = terminal_failure.is_some()
                || (last_diagnostic.is_some() && !matches!(native_status, "done" | "completed" | "success"));
            let mut result_status = input_wait_terminal.unwrap_or_else(|| {
                classify_terminal_status(native_status, status, has_terminal_error, !final_text.trim().is_empty() || !attachments.is_empty())
            });
            if let Some(unconf) = saved_ev.unconfirmed_action.as_deref() {
                if result_status == "verified" { result_status = "unconfirmed"; }
                if !final_text.trim().is_empty() && !final_text.to_ascii_lowercase().contains("unconfirmed") {
                    final_text.push_str(&format!("\n\nNote (unconfirmed external action): {unconf}"));
                }
            }
            if final_text.trim().is_empty() {
                final_text = terminal_failure.or(last_diagnostic).unwrap_or_else(|| honest_empty_result_message(result_status).to_string());
            }
            if saw_manual_handoff && !final_text.contains("/handoff/") && !thread.kageha_session_id.is_empty() {
                let cta = crate::api::handoff::format_handoff_cta(
                    &public_url, is_desk_target(ctx, lease), &ctx.cfg.auth_secret, &tenant.id, &thread.kageha_session_id, &thread.id,
                );
                final_text.push_str(&format!("\n\n{cta}"));
            }
            let usage = latest_budget.as_ref().map(|b| TurnUsage { turn_id: active_turn_id.as_deref(), budget: b, models: &models });
            return finish_turn(ctx, lease, after, result_status, &final_text, &attachments, usage)
                .await
                .map(PollOutcome::Settled);
        }

        let delay_ms = next_poll_delay_ms(&mut backoff_idx, saw_new_events);
        if !(has_more && saw_new_events) {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }

    persist_turn_usage(ctx, lease, active_turn_id.as_deref(), latest_budget.as_ref(), &models);
    Ok(PollOutcome::TimedOut(after))
}

fn push_unique_artifact(attachments: &mut Vec<Value>, path: &str, item: &Value) {
    let clean = path.trim();
    if clean.is_empty() { return; }
    let explicit = item.get("explicit").and_then(|v| v.as_bool()).unwrap_or(false);
    if let Some(existing) = attachments.iter_mut().find(|e| e["path"].as_str() == Some(clean) || e["url"].as_str() == Some(clean)) {
        if explicit { existing["explicit"] = json!(true); }
        return;
    }
    let name = item["name"].as_str().filter(|s| !s.trim().is_empty()).map(str::to_string).unwrap_or_else(|| clean_artifact_filename(clean));
    let mut entry = json!({ if is_http_url(clean) { "url" } else { "path" }: clean, "name": name });
    if explicit { entry["explicit"] = json!(true); }
    attachments.push(entry);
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
    (".htm", "text/html"), (".txt", "text/plain"), (".xml", "application/xml"), (".yaml", "application/yaml"), (".yml", "application/yaml"),
    (".xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    (".docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    (".pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation"),
    (".mp3", "audio/mpeg"), (".wav", "audio/wav"), (".m4a", "audio/mp4"), (".aac", "audio/aac"), (".ogg", "audio/ogg"),
];

fn is_visual_or_deliverable(name: &str, mime: &str) -> bool {
    if mime.starts_with("image/") || mime.starts_with("video/") || mime.starts_with("audio/") { return true; }
    let lower = name.to_ascii_lowercase();
    if MEDIA_EXT_MIME.iter().any(|(ext, _)| lower.ends_with(ext)) { return true; }
    let clean = mime.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    !clean.is_empty()
        && !matches!(clean.as_str(), "text/plain" | "text/html" | "application/octet-stream")
        && MEDIA_EXT_MIME.iter().any(|(_, m)| *m == clean || clean == "application/x-gzip")
}

/// Chat channels deliver ONLY explicit deliverables (explicit `deliverable` events, markdown links, or filenames mentioned in the reply).
fn select_chat_channel_media(staged: &[Value], explicit_paths: &[String], answer: &str) -> Vec<Value> {
    let ans_lo = answer.to_ascii_lowercase();
    staged.iter().filter(|m| {
        let (kp, name, mime) = (m["kageha_path"].as_str().unwrap_or(""), m["name"].as_str().unwrap_or(""), m["mime_type"].as_str().unwrap_or(""));
        let explicit = m["explicit"].as_bool() == Some(true)
            || (!kp.is_empty() && explicit_paths.iter().any(|p| p == kp))
            || (name.len() >= 5 && ans_lo.contains(&name.to_ascii_lowercase()));
        explicit && is_visual_or_deliverable(name, mime)
    }).cloned().collect()
}

pub(crate) fn infer_mime_for_filename(filename: &str, reported_mime: &str) -> String {
    let lower = filename.to_ascii_lowercase();
    let by_ext = MEDIA_EXT_MIME.iter().find(|(ext, _)| lower.ends_with(ext)).map(|(_, m)| *m);
    let clean_reported = reported_mime.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    if let Some(ext_mime) = by_ext {
        if clean_reported.is_empty() || clean_reported == "application/octet-stream" || (clean_reported == "text/plain" && ext_mime != "text/plain") {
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
    MEDIA_EXT_MIME.iter().find(|(_, m)| *m == normalized).map(|(ext, _)| ext.trim_start_matches('.')).unwrap_or("bin")
}

fn artifact_filename(item: &Value, kpath: &str) -> String {
    item["name"].as_str().filter(|s| !s.is_empty()).map(sanitize_filename).unwrap_or_else(|| clean_artifact_filename(kpath))
}

/// Downloads Kageha-generated session artifacts over HTTP into `media_blobs`, returning
/// `(staged_items, failed_artifact_names)` so missing parts are reported honestly.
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
        let name = artifact_filename(item, item["path"].as_str().unwrap_or(""));
        (item["explicit"].as_bool() != Some(true), !is_visual_or_deliverable(&name, ""), name.to_ascii_lowercase())
    });

    let (mut staged, mut missing) = (Vec::new(), Vec::new());
    let mut seen_hashes = std::collections::HashSet::<(String, String)>::new();
    for item in ordered.into_iter().take(MAX_OUTBOUND_ARTIFACTS) {
        if item["url"].as_str().is_some_and(is_http_url) {
            staged.push(item.clone());
            continue;
        }
        let Some(kpath) = item["path"].as_str().filter(|s| !s.is_empty()) else { continue };
        let filename = artifact_filename(item, kpath);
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
        let local_path = disk_path.to_string_lossy().to_string();
        if let Ok(conn) = db.lock() {
            let _ = conn.execute(
                "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![token, tenant.id, filename, mime, local_path, size_bytes, db::now_ms() + MEDIA_TTL_MS],
            );
        }
        let sig = auth::sign_media_token(&cfg.auth_secret, &token);
        let mut entry = json!({
            "token": token,
            "url": format!("{public_url}/api/media/{token}/{sig}/{filename}"),
            "desk_url": format!("/api/desk/files/{token}"),
            "local_path": local_path,
            "kageha_path": kpath,
            "mime_type": mime,
            "name": filename,
            "size_bytes": size_bytes,
        });
        if item["explicit"].as_bool() == Some(true) {
            entry["explicit"] = json!(true);
        }
        staged.push(entry);
    }
    (staged, missing)
}

async fn reconcile_media_attachments(
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    answer: &str,
    raw_media: &[Value],
) -> Result<(ReplyOrigin, Vec<Value>, Vec<Value>, String, bool), String> {
    let mut combined_raw: Vec<Value> = raw_media.to_vec();
    let linked_paths = extract_linked_session_paths(answer);
    for linked_path in &linked_paths {
        push_unique_artifact(&mut combined_raw, linked_path, &json!({ "explicit": true }));
    }
    let (staged_media, missing_artifacts) = stage_turn_artifacts(ctx, &combined_raw).await;
    let origin = resolve_reply_origin(&*lock_db(ctx.db)?, ctx.thread, lease);

    let channel_media = if origin.channel_id == "desk" {
        staged_media.iter().filter(|m| is_visual_or_deliverable(m["name"].as_str().unwrap_or(""), m["mime_type"].as_str().unwrap_or(""))).cloned().collect()
    } else {
        select_chat_channel_media(&staged_media, &linked_paths, answer)
    };

    let public_url = db::effective_public_url(ctx.tenant, &ctx.cfg.public_url);
    let linq_is_local_test = origin.channel_id == "linq"
        && ctx.db.lock().ok().is_some_and(|conn| {
            let base = db::resolve_linq_config(&conn, &ctx.tenant.id, &ctx.cfg.linq).0.api_base;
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
    let outbound_media = if origin.channel_id == "linq" && !channel_media.is_empty() && !public_url.starts_with("https://") && !linq_is_local_test {
        reply_text.push_str(&format!(
            "\n\nSaved {} file(s) to Owner Desk -> Files (start an HTTPS tunnel in Channels to receive images & videos directly in iMessage).",
            channel_media.len()
        ));
        Vec::new()
    } else {
        channel_media
    };
    Ok((origin, staged_media, outbound_media, reply_text, !missing_artifacts.is_empty()))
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

fn classify_terminal_status(native_status: &str, status: &str, has_error: bool, has_evidence: bool) -> &'static str {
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

struct ReplyOrigin {
    channel_id: String,
    provider_account: String,
    peer_id: String,
    origin_link_id: Option<String>,
}

/// Resolves the initiating request's channel, provider account, peer, and pinned `origin_link_id`.
fn resolve_reply_origin(conn: &rusqlite::Connection, thread: &ThreadRow, lease: Option<&RequestLease>) -> ReplyOrigin {
    if let Some(r) = lease.and_then(|l| db::get_inbound_request(conn, &l.request_id).ok().flatten()) {
        if let Some(target) = r.reply_target_json.as_deref().and_then(|s| serde_json::from_str::<Value>(s).ok()) {
            if let (Some(ch), Some(peer)) = (target["channel_id"].as_str(), target["peer_id"].as_str()) {
                return ReplyOrigin {
                    channel_id: ch.to_string(),
                    provider_account: target["provider_account"].as_str().unwrap_or("").to_string(),
                    peer_id: peer.to_string(),
                    origin_link_id: target["origin_link_id"].as_str().map(str::to_string),
                };
            }
        }
        return ReplyOrigin {
            channel_id: r.channel_id,
            provider_account: r.provider_account,
            peer_id: r.peer_id,
            origin_link_id: r.origin_link_id,
        };
    }
    ReplyOrigin {
        channel_id: thread.channel_id.clone(),
        provider_account: String::new(),
        peer_id: thread.peer_id.clone(),
        origin_link_id: None,
    }
}

/// Preserves exact `origin_link_id` from intake so a replacement link NEVER inherits in-flight results.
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
        let active = db::is_verified_link_active_by_id(conn, tenant_id, orig_id, now).unwrap_or(false);
        return (Some(orig_id.to_string()), !active);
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

fn enqueue_origin_gated(tx: &rusqlite::Connection, req: &OutboundRequest<'_>, meta: &DeliveryMeta<'_>, link_revoked: bool, now: i64) -> Result<(), String> {
    if link_revoked {
        outbound_gate::enqueue_held(tx, req, meta, "origin_link_revoked_in_flight", now)
    } else {
        outbound_gate::enqueue_gated_with_meta(tx, req, meta, now)
    }
    .map(|_| ())
    .map_err(|e| e.to_string())
}

struct OutboundReply<'a> {
    category: MessageCategory,
    recorded_body: &'a str,
    recorded_media: &'a [Value],
    parts: &'a [(Option<String>, &'a str, &'a [Value])],
}

fn record_and_enqueue_reply(
    tx: &rusqlite::Connection,
    ctx: &TurnCtx<'_>,
    lease: Option<&RequestLease>,
    origin: &ReplyOrigin,
    reply: OutboundReply<'_>,
    now: i64,
) -> Result<(), String> {
    let (dest_link_id, link_revoked) = resolve_in_flight_dest_link(
        tx, &ctx.tenant.id, &origin.channel_id, &origin.provider_account, &origin.peer_id, origin.origin_link_id.as_deref(), now,
    );
    db::record_message(
        tx, &ctx.tenant.id, &ctx.thread.id, &origin.channel_id, None, "out", reply.recorded_body, reply.recorded_media, None,
    )
    .map_err(|e| e.to_string())?;
    let result_ref = lease.map(|l| l.request_id.as_str());
    for (part_idx, (dedupe_key, body, media)) in reply.parts.iter().enumerate() {
        let out_req = OutboundRequest {
            tenant: ctx.tenant,
            channel_id: &origin.channel_id,
            peer_id: &origin.peer_id,
            thread_id: Some(&ctx.thread.id),
            category: reply.category,
            dedupe_key: dedupe_key.as_deref(),
            body,
            media,
            source_due_at: None,
            proactive_cap_per_hour: ctx.cfg.proactive_cap_per_hour,
        };
        let meta = DeliveryMeta {
            result_ref,
            part_index: part_idx as i64,
            notification_created_at: None,
            destination_link_id: dest_link_id.as_deref(),
            provider_account: &origin.provider_account,
        };
        enqueue_origin_gated(tx, &out_req, &meta, link_revoked, now)?;
    }
    Ok(())
}

fn emit_waiting(ctx: &TurnCtx<'_>, lease: Option<&RequestLease>, spec: WaitingSpec<'_>) -> Result<String, String> {
    let waiting_for = if spec.kind == "browser_handoff" {
        "browser_handoff".to_string()
    } else {
        format!("{}:{}", spec.kind, spec.id)
    };
    let clean_body = renderer::normalize_phone_text(spec.body);
    let mut conn = lock_db(ctx.db)?;
    let origin = resolve_reply_origin(&conn, ctx.thread, lease);
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let now = db::now_ms();
    if let Some(l) = lease {
        let updated = tx
            .execute(
                "UPDATE inbound_requests
                 SET admission_state='waiting', waiting_for=?1, waiting_id=?2, turn_id=COALESCE(?3, turn_id),
                     last_event_seq=MAX(last_event_seq, ?4), lease_owner=NULL, lease_expires_at=0, next_check_at=?5, updated_at=?6
                 WHERE id=?7 AND lease_generation=?8",
                params![waiting_for, spec.id, spec.turn_id, spec.after, now + 10_000, now, l.request_id, l.lease_generation],
            )
            .map_err(|e| e.to_string())?;
        if updated == 0 {
            return Ok(clean_body);
        }
    }
    let _ = db::upsert_pending_decision(
        &tx, &ctx.tenant.id, lease.map(|l| l.request_id.as_str()),
        &ctx.thread.id, &ctx.thread.kageha_session_id, spec.turn_id, spec.kind, spec.id, spec.detail, spec.expires_at,
    );
    db::update_thread_state(&tx, &ctx.thread.id, "waiting", Some(&waiting_for), spec.turn_id).map_err(|e| e.to_string())?;
    let _ = tx.execute("UPDATE threads SET last_event_seq=MAX(last_event_seq, ?1) WHERE id=?2", params![spec.after, ctx.thread.id]);
    let _ = record_and_enqueue_reply(
        &tx,
        ctx,
        lease,
        &origin,
        OutboundReply {
            category: spec.category,
            recorded_body: &clean_body,
            recorded_media: &[],
            parts: &[(Some(spec.dedupe.to_string()), &clean_body, &[])],
        },
        now,
    );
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
    usage: Option<TurnUsage<'_>>,
) -> Result<String, String> {
    let (origin, staged_media, outbound_media, reply_text, had_missing) =
        reconcile_media_attachments(ctx, lease, answer, raw_media).await?;
    let effective_status = if had_missing && result_status == "verified" { "partial" } else { result_status };
    let clean_text = renderer::normalize_phone_text(&reply_text);
    let rendered = renderer::render_for_phone(&clean_text);

    let mut conn = lock_db(ctx.db)?;
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let now = db::now_ms();
    let final_admission = match effective_status {
        "cancelled" => "cancelled",
        "interrupted" => "interrupted",
        _ => "finished",
    };
    if let Some(l) = lease {
        let updated = tx
            .execute(
                "UPDATE inbound_requests
                 SET admission_state=?1, result_status=?2, result_summary=?3, waiting_for=NULL, waiting_id=NULL,
                     last_event_seq=MAX(last_event_seq, ?4), lease_owner=NULL, lease_expires_at=0, updated_at=?5
                 WHERE id=?6 AND lease_generation=?7",
                params![final_admission, effective_status, clean_text, after, now, l.request_id, l.lease_generation],
            )
            .map_err(|e| e.to_string())?;
        if updated == 0 {
            return Ok(clean_text);
        }
    }
    if let Some(u) = usage {
        persist_turn_usage_on_conn(&tx, ctx, lease, u);
    }
    let has_other_active: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbound_requests WHERE thread_id=?1 AND id!=COALESCE(?2,'') AND admission_state IN ('submitting','accepted','waiting'))",
        params![ctx.thread.id, lease.map(|l| l.request_id.as_str())],
        |r| r.get(0),
    ).unwrap_or(false);
    if !has_other_active {
        db::update_thread_state(&tx, &ctx.thread.id, "active", None, None).map_err(|e| e.to_string())?;
    }
    tx.execute(
        "UPDATE threads SET pending_rest=?1, last_event_seq=MAX(last_event_seq, ?2) WHERE id=?3",
        params![rendered.remainder, after, ctx.thread.id],
    )
    .map_err(|e| e.to_string())?;

    let result_ref = lease.map(|l| l.request_id.as_str());
    let mut parts: Vec<(Option<String>, &str, &[Value])> = Vec::new();
    let next_dedupe = |idx: usize| {
        result_ref.map(|r| format!("res:{}:{r}:{}:{}:part:{idx}", ctx.tenant.id, origin.channel_id, origin.peer_id))
    };
    if rendered.chunks.is_empty() && !outbound_media.is_empty() {
        for (idx, media_item) in outbound_media.iter().enumerate() {
            parts.push((next_dedupe(idx), "", std::slice::from_ref(media_item)));
        }
    } else {
        // Channels where text and media are separate provider API calls must never combine them
        // into one outbox row so a media retry cannot duplicate accepted text.
        let atomic_text_and_media = matches!(origin.channel_id.as_str(), "linq" | "twilio_sms" | "twilio_whatsapp" | "desk");
        let single_attached = atomic_text_and_media && outbound_media.len() == 1;
        for (idx, chunk) in rendered.chunks.iter().enumerate() {
            let media = if single_attached && idx == rendered.chunks.len() - 1 { outbound_media.as_slice() } else { &[] };
            parts.push((next_dedupe(idx), chunk.as_str(), media));
        }
        if !single_attached && !outbound_media.is_empty() {
            for media_item in &outbound_media {
                let idx = parts.len();
                parts.push((next_dedupe(idx), "", std::slice::from_ref(media_item)));
            }
        }
    }
    record_and_enqueue_reply(
        &tx,
        ctx,
        lease,
        &origin,
        OutboundReply {
            category: MessageCategory::Reply,
            recorded_body: &clean_text,
            recorded_media: &staged_media,
            parts: &parts,
        },
        now,
    )?;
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
            let due = db.lock().ok()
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
                 error_detail=?1, lease_owner=NULL, lease_expires_at=0, next_check_at=?2, updated_at=?3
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
        let claimed = db::claim_inbound_request_lease(&*lock_db(db)?, request_id, "reconcile-inline", RECOVERY_LEASE_TTL_MS, db::now_ms())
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
                // Fail closed if the originating external channel link was revoked while queued/deferred.
                if req.channel_id != "desk"
                    && resolve_in_flight_dest_link(&*lock_db(db)?, &tenant.id, &req.channel_id, &req.provider_account, &req.peer_id, req.origin_link_id.as_deref(), db::now_ms()).1
                {
                    update_request_admission(db, &lease, Some("rejected"), Some("blocked"), Some("origin_link_revoked_before_replay"), None);
                    return Ok(None);
                }
                // Never replay a deferred prompt while the thread is waiting on `ask_human`/approval.
                if thread.state == "waiting" {
                    release_lease_after(db, &req.id, req.lease_generation, 3_000);
                    return Ok(None);
                }
                let ctx = TurnCtx { db, cfg, tenant: &tenant, kageha: &kageha, thread: &thread };
                let out = submit_or_reconcile_payload(&ctx, &req, &lease, &payload, queues.session_lock(&tenant.id, sid)).await;
                if matches!(out, Ok(Some(_))) { wake_next_queued_for_session(db, cfg, Some(queues), &tenant.id, sid); }
                return out;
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
        let reply = Box::pin(crate::router::handle_durable_inbound(db.clone(), Arc::new(cfg.clone()), queues.clone(), req, msg)).await?;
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
        let Ok(page) = kageha.poll_events(sid, req.turn_id.as_deref(), req.last_event_seq, 100).await else {
            release_lease_after(db, &req.id, req.lease_generation, 10_000);
            return Ok(None);
        };
        let saw_done_event = page["events"].as_array().is_some_and(|evs| evs.iter().any(|ev| event_kind(ev) == "done"));
        let decision = detect_live_decision(&page, saw_done_event);
        if decision.as_ref().is_some_and(|d| d.matches_waiting(req.waiting_id.as_deref(), req.waiting_for.as_deref())) {
            release_lease_after(db, &req.id, req.lease_generation, 10_000);
            return Ok(None);
        }
        let continued_tid = match decision {
            Some(LiveDecision::ContinuedTurn(next_tid)) => Some(next_tid.to_string()),
            _ => None,
        };
        if let Ok(conn) = db.lock() {
            let now = db::now_ms();
            let changed = conn
                .execute(
                    "UPDATE inbound_requests SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL, turn_id=COALESCE(?4, turn_id), updated_at=?1
                     WHERE id=?2 AND lease_generation=?3",
                    params![now, req.id, req.lease_generation, continued_tid.as_deref()],
                )
                .unwrap_or(0);
            if changed == 0 {
                return Ok(None);
            }
            if let Some(ref wid) = req.waiting_id {
                let _ = conn.execute(
                    "UPDATE pending_decisions SET status='resolved', updated_at=?1 WHERE tenant_id=?2 AND thread_id=?3 AND decision_id=?4 AND status='pending'",
                    params![now, tenant.id, thread.id, wid],
                );
            }
            let _ = db::update_thread_state(&conn, &thread.id, "working", None, continued_tid.as_deref().or(req.turn_id.as_deref()));
        }
        let mut next_req = req.clone();
        if continued_tid.is_some() { next_req.turn_id = continued_tid; }
        return poll_recovery_slice(&ctx, &next_req, &lease).await;
    }

    // Case 2b: interrupted without a persisted summary -> inspect saved turn/receipt evidence
    if req.admission_state == "interrupted" && req.result_summary.is_none() {
        let (mut recovered_text, mut recovered_files) = (String::new(), Vec::new());
        if let Some(tid) = req.turn_id.as_deref() {
            recover_saved_turn(&kageha, sid, tid, &mut recovered_text, &mut recovered_files).await;
        }
        if recovered_text.trim().is_empty() {
            recovered_text = honest_empty_result_message("interrupted").to_string();
        }
        return finish_turn(&ctx, Some(&lease), req.last_event_seq, "interrupted", &recovered_text, &recovered_files, None)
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
                        mark_request_accepted(db, &thread.id, &lease, turn_id.as_deref(), None);
                        let mut updated_req = req.clone();
                        updated_req.turn_id = turn_id;
                        return poll_recovery_slice(&ctx, &updated_req, &lease).await;
                    }
                    "interrupted" | "finished" => {
                        let msg = if state == "interrupted" {
                            match pre_effect {
                                Some(eff) => format!("This task was interrupted ({eff}) before confirmation. Check Owner Desk before retrying."),
                                None => "This task was interrupted before finishing — check Owner Desk to review what completed or continue.".into(),
                            }
                        } else {
                            match pre_effect {
                                Some(eff) => format!("Admission was interrupted after {eff}. Check Owner Desk before repeating this action."),
                                None => "Admission was interrupted before execution — check Owner Desk to retry safely.".into(),
                            }
                        };
                        return finish_turn(&ctx, Some(&lease), req.last_event_seq, "interrupted", &msg, &[], None).await.map(Some);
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
            }
            RequestLookupOutcome::RequestNotFound { session_exists, session_erased } => {
                // Only resubmit when Kageha explicitly confirms replay safety + existing session + frozen payload.
                let caps = kageha.capabilities().await.unwrap_or_default();
                if caps.request_lookup && caps.replay_protection && session_exists && !session_erased && req.attempts < 2 {
                    if let Some(payload) = req.payload_json.as_deref().and_then(|s| serde_json::from_str::<Value>(s).ok()) {
                        let out = submit_or_reconcile_payload(&ctx, &req, &lease, &payload, queues.session_lock(&tenant.id, sid)).await;
                        if matches!(out, Ok(Some(_))) { wake_next_queued_for_session(db, cfg, Some(queues), &tenant.id, sid); }
                        return out;
                    }
                }
                release_lease_after(db, &req.id, req.lease_generation, backoff);
                return Ok(None);
            }
            RequestLookupOutcome::SessionNotFound => {
                update_request_admission(db, &lease, Some("rejected"), Some("unconfirmed"), Some("Kageha session not found or erased during recovery"), None);
                return Ok(None);
            }
            RequestLookupOutcome::EndpointMissing | RequestLookupOutcome::Unavailable(_) => {
                release_lease_after(db, &req.id, req.lease_generation, backoff);
                return Ok(None);
            }
        }
    }

    // Case 4: accepted -> poll a bounded slice and persist progress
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
    sess_lock: Arc<tokio::sync::Mutex<()>>,
) -> Result<Option<String>, String> {
    let autonomy = normalized_autonomy(&ctx.tenant.autonomy);
    ensure_session_permissions(ctx, Some(lease), autonomy, false).await?;
    let send_outcome = {
        let _guard = sess_lock.lock().await;
        let has_att = payload["attachments"].as_array().is_some_and(|a| !a.is_empty());
        if let Some(prompt) = payload["message"].as_str() {
            if let Some(res) = try_steer_active_turn(ctx, req, lease, prompt, has_att).await {
                return res.map(Some);
            }
        }
        if !mark_request_submitting(ctx.db, lease, None)? {
            return Ok(None);
        }
        ctx.kageha.send_chat_payload(payload).await
    };
    match send_outcome {
        SendChatOutcome::Accepted { turn_id, after_sequence, answer, .. } => {
            let after = after_sequence.unwrap_or(req.last_event_seq);
            mark_request_accepted(ctx.db, &ctx.thread.id, lease, turn_id.as_deref(), Some(after));
            if let Some(ans) = answer {
                return finish_turn(ctx, Some(lease), after, "verified", &ans, &[], None).await.map(Some);
            }
            let mut next_req = req.clone();
            next_req.turn_id = turn_id;
            next_req.last_event_seq = after;
            poll_recovery_slice(ctx, &next_req, lease).await
        }
        SendChatOutcome::Conflict { code, message, .. } if code == "session_busy" => {
            let delay = (3_000i64 * (1i64 << req.lease_generation.clamp(0, 3))).min(15_000);
            defer_busy_request(ctx.db, lease, &message, delay);
            Ok(None)
        }
        SendChatOutcome::Conflict { code, .. } if code == "admission_in_progress" => {
            release_lease_after(ctx.db, &req.id, req.lease_generation, 3_000);
            Ok(None)
        }
        SendChatOutcome::Conflict { message, .. } => {
            update_request_admission(ctx.db, lease, Some("rejected"), Some("rejected"), Some(&message), None);
            Ok(None)
        }
        SendChatOutcome::TransportError(err) | SendChatOutcome::HttpError { message: err, .. } => {
            update_request_admission(ctx.db, lease, Some("uncertain"), None, Some(&err), Some(5_000));
            Ok(None)
        }
    }
}

async fn poll_recovery_slice(ctx: &TurnCtx<'_>, req: &InboundRequestRow, lease: &RequestLease) -> Result<Option<String>, String> {
    // Use this request's own event cursor so a concurrent newer request never skips its events.
    match poll_with_budget(ctx, Some(lease), req.turn_id.as_deref(), req.last_event_seq, RECOVERY_SLICE_SECS).await {
        Ok(PollOutcome::Settled(reply)) => Ok(Some(reply)),
        Ok(PollOutcome::TimedOut(last_seq)) => {
            if let Ok(conn) = ctx.db.lock() {
                release_lease_progress(&conn, &ctx.thread.id, Some(lease), last_seq, 2_000, db::now_ms());
            }
            Ok(None)
        }
        Err(e) => {
            update_request_admission(ctx.db, lease, None, None, Some(&e), Some(5_000));
            Ok(None)
        }
    }
}

fn format_question_body(q: &str, opts: &str, payload: &Value, public_url: &str, session_id: &str, turn_id: Option<&str>) -> String {
    if payload["fields"].as_array().is_some_and(|a| !a.is_empty()) {
        let link = desk_link(public_url, session_id, turn_id, "question", None);
        format!("{q}{opts}\n\nOr fill out in Personal Desk: {link}")
    } else {
        format!("{q}{opts}")
    }
}

pub fn desk_link(public_url: &str, session_id: &str, turn_id: Option<&str>, focus: &str, surface: Option<&str>) -> String {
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

    async fn spawn_mock(app: axum::Router) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        addr
    }

    fn test_env(kageha_url: &str, channel: &str, peer: &str, sess: &str, title: &str) -> (tempfile::TempDir, Db, Config, Tenant, ThreadRow) {
        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        let (tenant, thread) = {
            let conn = db.lock().unwrap();
            let t = db::ensure_default_tenant(&conn, kageha_url, "tok", "UTC", 22, 8).unwrap();
            let thr = db::create_thread(&conn, &t.id, channel, peer, sess, title).unwrap();
            (t, thr)
        };
        (dir, db, cfg, tenant, thread)
    }

    #[allow(clippy::too_many_arguments)]
    fn seed_req(
        conn: &rusqlite::Connection,
        id: &str,
        thr: &ThreadRow,
        cr_id: &str,
        adm: &str,
        turn_id: Option<&str>,
        waiting_for: Option<&str>,
        waiting_id: Option<&str>,
        lease_gen: i64,
    ) {
        let now = db::now_ms();
        conn.execute(
            "INSERT INTO inbound_requests(
                id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                thread_id, kageha_session_id, turn_id, raw_text, admission_state,
                waiting_for, waiting_id, lease_generation, next_check_at, received_at, created_at, updated_at
             ) VALUES (?1, 'default', ?2, '', ?3, ?4, ?5, ?6, ?7, 'go', ?8, ?9, ?10, ?11, 0, ?12, ?12, ?12)",
            params![id, thr.channel_id, thr.peer_id, cr_id, thr.id, thr.kageha_session_id, turn_id, adm, waiting_for, waiting_id, lease_gen, now],
        )
        .unwrap();
    }

    #[test]
    fn adaptive_poll_backoff_steps_and_resets_on_events() {
        let mut idx = 0usize;
        assert_eq!(next_poll_delay_ms(&mut idx, false), 350);
        assert_eq!(next_poll_delay_ms(&mut idx, false), 600);
        assert_eq!(next_poll_delay_ms(&mut idx, false), 1000);
        assert_eq!(next_poll_delay_ms(&mut idx, false), 1500);
        assert_eq!(next_poll_delay_ms(&mut idx, false), 1500);
        assert_eq!(next_poll_delay_ms(&mut idx, true), 350);
        assert_eq!(next_poll_delay_ms(&mut idx, false), 350);
        assert_eq!(next_poll_delay_ms(&mut idx, false), 600);
    }

    #[test]
    fn detect_live_decision_unifies_input_wait_approval_and_handoff() {
        let parked = json!({"turn": {"running": false, "input_wait": {"state": "waiting"}}, "live": {}});
        let d_parked = detect_live_decision(&parked, true).expect("parked input_wait overrides done");
        assert!(d_parked.matches_waiting(Some("q1"), Some("question:q1")));
        assert!(!d_parked.matches_waiting(Some("appr1"), Some("approval:appr1")));

        let continued = json!({"turn": {"running": false, "input_wait": {"state": "continued", "turn_id": "t_next"}}});
        assert!(matches!(detect_live_decision(&continued, true), Some(LiveDecision::ContinuedTurn("t_next"))));

        let blocked = json!({"turn": {"running": false, "input_wait": {"state": "blocked", "reason": "vault locked"}}});
        assert!(matches!(
            detect_live_decision(&blocked, false),
            Some(LiveDecision::TerminalInputWait { status: "blocked", reason: Some("vault locked") })
        ));

        let stale_appr = json!({"turn": {"running": false}, "live": {"pending_approval": {"approval_id": "appr-1"}}});
        assert!(detect_live_decision(&stale_appr, true).is_none());

        let live_appr = json!({"turn": {"running": true}, "live": {"pending_approval": {"approval_id": "appr-1", "detail": "send"}}});
        let d_appr = detect_live_decision(&live_appr, false).expect("live approval");
        assert!(d_appr.matches_waiting(Some("appr-1"), Some("approval:appr-1")));
        assert!(!d_appr.matches_waiting(Some("appr-other"), Some("approval:appr-other")));

        let live_q = json!({"turn": {"running": true}, "live": {"pending_approval": {"approval_id": "question-7", "action": "ask_human", "question": "Which time?"}}});
        let d_q = detect_live_decision(&live_q, false).expect("live question");
        assert!(matches!(d_q, LiveDecision::PendingQuestion { id: Some("question-7"), question: "Which time?", .. }));
        assert!(d_q.matches_waiting(Some("question-7"), Some("question:question-7")));

        let handoff = json!({"turn": {"running": true}, "live": {"browser_handoffs": [{"id": "h_1", "reason": "2FA"}]}});
        let d_h = detect_live_decision(&handoff, false).expect("live handoff");
        assert!(d_h.matches_waiting(Some("h_1"), Some("browser_handoff")));
        assert!(!d_h.matches_waiting(Some("h_other"), Some("browser_handoff")));
    }

    #[test]
    fn deliverable_formats_and_mime_inference_cover_office_calendar_and_data_files() {
        for name in [
            "uji-tea-day.ics", "kyoto-itinerary.json", "kyoto-budget.csv", "kyoto-budget.xlsx",
            "card.docx", "deck.pptx", "notes.md", "bundle.zip", "archive.tar.gz", "backup.tgz",
            "raw.tar", "clip.mp4", "photo.heic",
        ] {
            assert!(is_visual_or_deliverable(name, "application/octet-stream"), "{name} should be deliverable");
        }
        assert_eq!(infer_mime_for_filename("budget.csv", "text/plain"), "text/csv");
        assert_eq!(infer_mime_for_filename("archive.tar.gz", "application/octet-stream"), "application/gzip");
        assert_eq!(infer_mime_for_filename("bundle.zip", "application/octet-stream"), "application/zip");
        assert_eq!(infer_mime_for_filename("raw.tar", "application/octet-stream"), "application/x-tar");
        assert_eq!(infer_mime_for_filename("photo.heic", "application/octet-stream"), "image/heic");
        assert_eq!(ext_for_mime("application/zip"), "zip");
        assert_eq!(ext_for_mime("application/gzip"), "tar.gz");
        assert_eq!(ext_for_mime("video/mp4"), "mp4");
        assert_eq!(infer_mime_for_filename("uji.ics", "application/octet-stream"), "text/calendar");
        assert_eq!(infer_mime_for_filename("budget.xlsx", "application/octet-stream"), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet");
        assert_eq!(infer_mime_for_filename("card.docx", "application/octet-stream"), "application/vnd.openxmlformats-officedocument.wordprocessingml.document");
        assert_eq!(infer_mime_for_filename("deck.pptx", "application/octet-stream"), "application/vnd.openxmlformats-officedocument.presentationml.presentation");
        // Dev scripts & logs served as text/plain must NEVER pass as deliverables.
        for noise in ["patch_v3.py", "test_v3.py", "server-8433.log", "run.sh", "app.ts"] {
            assert!(!is_visual_or_deliverable(noise, "text/plain"), "{noise} must not be deliverable");
        }
    }

    #[test]
    fn chat_media_delivers_only_explicit_linked_or_named_deliverables() {
        let staged = vec![
            json!({"name": "20-net-pre-submit.png", "kageha_path": "workspace/outputs/applications/rippling/20-net-pre-submit.png", "mime_type": "image/png"}),
            json!({"name": "v3-play.png", "kageha_path": "workspace/outputs/kids-game-studio/screenshots/v3-play.png", "mime_type": "image/png"}),
            json!({"name": "patch_v3.py", "kageha_path": "workspace/outputs/kids-game-studio/patch_v3.py", "mime_type": "text/plain"}),
            json!({"name": "report.pdf", "kageha_path": "workspace/outputs/report.pdf", "mime_type": "application/pdf", "explicit": true}),
        ];
        // Unlinked/unmentioned workspace artifacts & debug screenshots never attach automatically.
        let unlinked = select_chat_channel_media(&staged[..3], &[], "Confirmed submitted to Okta and Nubank.");
        assert!(unlinked.is_empty());

        // Explicit `deliverable` event or linked/mentioned file attaches cleanly.
        let linked = vec!["workspace/outputs/kids-game-studio/screenshots/v3-play.png".to_string()];
        let chosen = select_chat_channel_media(&staged, &linked, "Preview: [play](workspace/outputs/kids-game-studio/screenshots/v3-play.png)");
        assert_eq!(chosen.len(), 2);
        assert!(chosen.iter().any(|m| m["name"] == "v3-play.png"));
        assert!(chosen.iter().any(|m| m["name"] == "report.pdf"));
    }

    #[test]
    fn extracts_markdown_linked_session_paths_for_resends() {
        let answer = "Here are the two missing files again:\n\n\
            1. [Uji Tea Day calendar event](workspace/outputs/uji-tea-day.ics)\n\
            2. [Three-day Kyoto itinerary](workspace/outputs/kyoto-itinerary.json)\n\
            See also [Site](https://kageha.ca) and [Escape](../secret.txt).";
        assert_eq!(
            extract_linked_session_paths(answer),
            vec!["workspace/outputs/uji-tea-day.ics".to_string(), "workspace/outputs/kyoto-itinerary.json".to_string()]
        );
    }

    #[tokio::test]
    async fn inbound_media_download_reports_http_and_size_errors_honestly() {
        use axum::{http::StatusCode, routing::get, Router};

        let addr = spawn_mock(
            Router::new()
                .route("/missing.pdf", get(|| async { StatusCode::NOT_FOUND }))
                .route("/huge.mp4", get(|| async { (StatusCode::OK, [("content-type", "video/mp4")], vec![0u8; MAX_INBOUND_REMOTE_BYTES + 1]) }))
                .route("/sample.tar.gz", get(|| async { (StatusCode::OK, [("content-type", "application/octet-stream")], vec![0x1fu8, 0x8b, 0x08, 0x00]) })),
        ).await;

        let http = reqwest::Client::new();
        let err_404 = download_inbound_media(&http, &format!("http://{addr}/missing.pdf"), &json!({"name": "missing.pdf"}), None).await.unwrap_err();
        assert!(err_404.contains("404"), "expected 404 error, got: {err_404}");

        let err_big = download_inbound_media(&http, &format!("http://{addr}/huge.mp4"), &json!({"name": "huge.mp4"}), None).await.unwrap_err();
        assert!(err_big.contains("16 MB"), "expected 16 MB limit error, got: {err_big}");

        let (bytes, mime, name) = download_inbound_media(
            &http, &format!("http://{addr}/sample.tar.gz"), &json!({"name": "sample.tar.gz", "mime_type": "application/octet-stream"}), None,
        ).await.unwrap();
        assert_eq!((bytes.len(), mime.as_str(), name.as_str()), (4, "application/gzip", "sample.tar.gz"));
    }

    #[test]
    fn personal_context_exposes_live_desk_links_channels_and_self_extension_guidance() {
        let (_dir, db, mut cfg, tenant, thread) = test_env("http://127.0.0.1:8787", "linq", "chat-1", "sess_1", "Test");
        cfg.public_url = "https://yori.example.com".into();
        cfg.mac_messages_local = false;
        cfg.telegram.bot_token = None;
        cfg.whatsapp_qr.enabled = false;
        cfg.linq.api_token = Some("tok".into());
        cfg.twilio.account_sid = Some("AC123".into());
        cfg.twilio.auth_token = Some("sec".into());
        cfg.twilio.voice_from = Some("+15550001111".into());

        let ctx = build_personal_context(&db, &cfg, &tenant, &thread, &thread.channel_id, &thread.peer_id, "full");
        assert_eq!(ctx["desk"]["url"], "https://yori.example.com/desk/");
        assert_eq!(ctx["desk"]["links"]["apps"], "https://yori.example.com/desk/#connections/apps");
        let gateways = ctx["configured_gateways"].as_array().unwrap();
        assert!(gateways.contains(&json!("linq")) && gateways.contains(&json!("twilio_voice")));
        let guide = ctx["execution_guidance"].as_str().unwrap();
        assert!(guide.contains("mcp_manage") && guide.contains("skill_author"));
    }

    #[test]
    fn personal_context_follow_up_is_compact_stable_and_omits_links_and_topics() {
        let (_dir, db, mut cfg, tenant, thread_t1) = test_env("http://127.0.0.1:8787", "linq", "chat-1", "sess_1", "Itinerary");
        cfg.public_url = "https://yori.example.com".into();
        cfg.mac_messages_local = false;
        cfg.linq.api_token = None;
        cfg.telegram.bot_token = None;
        cfg.twilio.account_sid = None;
        cfg.twilio.auth_token = None;
        cfg.whatsapp_qr.enabled = false;

        let thread_followup = {
            let conn = db.lock().unwrap();
            let sibling = db::create_thread(&conn, &tenant.id, "linq", "chat-1", "sess_sib", "Grocery list").unwrap();
            db::record_message(&conn, &tenant.id, &sibling.id, "linq", None, "in", "Buy matcha and oat milk", &[], None).unwrap();
            for batch in 0..2 {
                let media = vec![
                    json!({"name": format!("a{batch}_1.pdf"), "kageha_path": format!("outputs/a{batch}_1.pdf"), "mime_type": "application/pdf"}),
                    json!({"name": format!("a{batch}_2.png"), "kageha_path": format!("outputs/a{batch}_2.png"), "mime_type": "image/png"}),
                ];
                db::record_message(&conn, &tenant.id, &thread_t1.id, "linq", None, "out", "here", &media, None).unwrap();
            }
            let mut followup = thread_t1.clone();
            followup.last_turn_id = Some("turn_1".into());
            followup
        };

        let ctx1 = build_personal_context(&db, &cfg, &tenant, &thread_t1, &thread_t1.channel_id, &thread_t1.peer_id, "full");
        let ctx2 = build_personal_context(&db, &cfg, &tenant, &thread_followup, &thread_followup.channel_id, &thread_followup.peer_id, "full");

        assert!(ctx1["desk"]["links"].is_object());
        assert!(ctx1["recent_topics"].as_array().is_some_and(|a| !a.is_empty()));
        assert_eq!(ctx1["recent_artifacts"].as_array().unwrap().len(), 3);
        assert!(ctx1["communication_style"].as_str().unwrap().contains("warm"));
        assert!(ctx1.get("verified_channels").is_none() && ctx1.get("configured_gateways").is_none());

        assert_eq!(ctx2["desk"]["url"], "https://yori.example.com/desk/");
        assert_eq!(ctx2["desk"]["links"], ctx1["desk"]["links"]);
        assert_eq!(ctx2["execution_guidance"], ctx1["execution_guidance"]);
        assert!(ctx2["execution_guidance"].as_str().unwrap().contains("Full autonomy"));
        assert!(ctx2.get("recent_topics").is_none());
        assert_eq!(ctx2["recent_artifacts"].as_array().unwrap().len(), 3);
        assert!(ctx2["recent_artifacts"][0].get("mime_type").is_none());
        assert!(ctx2.to_string().len() < ctx1.to_string().len());
    }

    #[tokio::test]
    async fn stale_lease_generation_cannot_persist_usage_or_outbox() {
        let (_dir, db, cfg, tenant, thread) = test_env("http://127.0.0.1:8787", "linq", "chat-1", "sess_1", "T");
        seed_req(&db.lock().unwrap(), "req_stale", &thread, "cr-stale", "accepted", Some("turn_1"), None, None, 2);
        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
        let ctx = TurnCtx { db: &db, cfg: &cfg, tenant: &tenant, kageha: &kageha, thread: &thread };
        let stale_lease = RequestLease { request_id: "req_stale".into(), lease_generation: 1 };
        let budget = json!({"used_model_calls": 1, "reported_input_tokens": 900});

        persist_turn_usage(&ctx, Some(&stale_lease), Some("turn_1"), Some(&budget), &["gpt-4o".into()]);
        finish_turn(&ctx, Some(&stale_lease), 4, "verified", "stale reply", &[], None).await.unwrap();

        let conn = db.lock().unwrap();
        let (state, usage): (String, Option<String>) = conn
            .query_row("SELECT admission_state, usage_json FROM inbound_requests WHERE id='req_stale'", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(state, "accepted");
        assert!(usage.is_none());
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap(), 0);
    }

    #[tokio::test]
    async fn reconcile_leased_request_clears_waiting_when_turn_not_running_even_with_stale_approval() {
        use axum::{routing::get, Json, Router};

        let addr = spawn_mock(Router::new().route(
            "/api/sessions/{sid}/events",
            get(|| async {
                Json(json!({
                    "events": [{"sequence": 7, "kind": "done", "payload": {"message": "Done despite stale approval."}}],
                    "next_after": 7, "has_more": false,
                    "turn": {"running": false, "native_status": "done"},
                    "live": {"pending_approval": {"approval_id": "appr-1", "detail": "stale"}}
                }))
            }),
        )).await;

        let (_dir, db, cfg, _t, thr) = test_env(&format!("http://{addr}"), "telegram", "peer-w", "sess_w", "Wait");
        seed_req(&db.lock().unwrap(), "req_wait_stale", &thr, "cr-w", "waiting", Some("turn_w"), Some("approval"), Some("appr-1"), 1);
        let outcome = reconcile_request_by_id(&db, &cfg, "req_wait_stale").await.unwrap();
        assert_eq!(outcome.as_deref(), Some("Done despite stale approval."));
        let state: String = db.lock().unwrap().query_row("SELECT admission_state FROM inbound_requests WHERE id='req_wait_stale'", [], |r| r.get(0)).unwrap();
        assert_eq!(state, "finished");
    }

    #[tokio::test]
    async fn sync_usage_from_kageha_skips_already_synced_and_advances_next_after() {
        use axum::{extract::{Query, State}, routing::get, Json, Router};
        use std::collections::HashMap;
        use std::sync::Mutex;

        type PollCallLog = Arc<Mutex<Vec<(Option<String>, i64)>>>;
        let calls: PollCallLog = Arc::new(Mutex::new(Vec::new()));
        let addr = spawn_mock(
            Router::new()
                .route("/api/sessions/{sid}/events", get(|State(log): State<PollCallLog>, Query(q): Query<HashMap<String, String>>| async move {
                    let tid = q.get("turn_id").cloned();
                    let after: i64 = q.get("after").and_then(|s| s.parse().ok()).unwrap_or(0);
                    log.lock().unwrap().push((tid, after));
                    if after == 0 {
                        Json(json!({ "events": [{"kind": "assistant_narrative", "payload": {"model": "claude-3-5"}}], "next_after": 10, "has_more": true }))
                    } else {
                        Json(json!({ "events": [{"sequence": 11, "kind": "request_budget", "payload": {"used_model_calls": 2, "last_call_input_tokens": 1200}}], "next_after": 11, "has_more": false }))
                    }
                }))
                .with_state(calls.clone()),
        ).await;

        let (_dir, db, _cfg, tenant, thr) = test_env(&format!("http://{addr}"), "linq", "peer-u", "sess_u", "Usage");
        {
            let conn = db.lock().unwrap();
            seed_req(&conn, "req_synced", &thr, "cr-s1", "finished", Some("t_old"), None, None, 1);
            conn.execute("UPDATE inbound_requests SET usage_json='{\"used_model_calls\":1}' WHERE id='req_synced'", []).unwrap();
            seed_req(&conn, "req_unsynced", &thr, "cr-s2", "finished", Some("t_new"), None, None, 1);
        }
        assert_eq!(sync_usage_from_kageha(&db, &tenant, 10).await, 1);
        assert_eq!(calls.lock().unwrap().clone(), vec![(Some("t_new".into()), 0), (Some("t_new".into()), 10)]);
        let usage: Option<String> = db.lock().unwrap().query_row("SELECT usage_json FROM inbound_requests WHERE id='req_unsynced'", [], |r| r.get(0)).unwrap();
        assert!(usage.as_deref().is_some_and(|u| u.contains("1200")));
    }

    #[tokio::test]
    async fn p0_rejected_admission_never_polls_unrelated_session_events() {
        use axum::{routing::get, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let events_hits = Arc::new(AtomicUsize::new(0));
        let hits_c = events_hits.clone();
        let addr = spawn_mock(
            Router::new()
                .route("/api/sessions/{sid}/requests/{rid}", get(|| async {
                    Json(json!({"receipt": {"state": "rejected", "turn_id": "", "result_status": "error", "message": "policy rejected"}}))
                }))
                .route("/api/sessions/{sid}/events", get(move || {
                    let h = hits_c.clone();
                    async move {
                        h.fetch_add(1, Ordering::SeqCst);
                        Json(json!({"events": [{"sequence": 1, "kind": "done", "payload": {"message": "Unrelated older turn"}}], "next_after": 1, "has_more": false, "turn": {"running": false, "native_status": "done"}}))
                    }
                })),
        ).await;

        let (_dir, db, cfg, _t, thr) = test_env(&format!("http://{addr}"), "telegram", "peer-r", "sess_r", "Rej");
        seed_req(&db.lock().unwrap(), "req_rej", &thr, "cr-rej", "uncertain", None, None, None, 1);
        assert!(reconcile_request_by_id(&db, &cfg, "req_rej").await.unwrap().is_none());
        assert_eq!(events_hits.load(Ordering::SeqCst), 0, "rejected receipt must never poll session events");
        let conn = db.lock().unwrap();
        let (adm, res): (String, Option<String>) = conn.query_row("SELECT admission_state, result_status FROM inbound_requests WHERE id='req_rej'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((adm.as_str(), res.as_deref()), ("rejected", Some("rejected")));
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM outbox", [], |r| r.get(0)).unwrap(), 0);
    }

    #[tokio::test]
    async fn p0_parked_input_wait_stays_waiting_and_follows_continuation_turn() {
        use axum::{extract::{Query, State}, routing::get, Json, Router};
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicBool, Ordering};

        let answered = Arc::new(AtomicBool::new(false));
        let addr = spawn_mock(
            Router::new()
                .route("/api/sessions/{sid}/events", get(|State(ans): State<Arc<AtomicBool>>, Query(q): Query<HashMap<String, String>>| async move {
                    let tid = q.get("turn_id").map(String::as_str).unwrap_or("");
                    if !ans.load(Ordering::SeqCst) {
                        Json(json!({"events": [{"sequence": 3, "kind": "done", "payload": {"message": "Which date works?"}}], "next_after": 3, "has_more": false, "turn": {"running": false, "native_status": "unverified", "input_wait": {"state": "waiting"}}, "live": {}}))
                    } else if tid == "turn_cont_2" {
                        Json(json!({"events": [{"sequence": 8, "kind": "done", "payload": {"message": "Booked for Friday."}}], "next_after": 8, "has_more": false, "turn": {"running": false, "native_status": "done"}, "live": {}}))
                    } else {
                        Json(json!({"events": [], "next_after": 4, "has_more": false, "turn": {"running": false, "native_status": "unverified", "input_wait": {"state": "continued", "turn_id": "turn_cont_2"}}, "live": {}}))
                    }
                }))
                .with_state(answered.clone()),
        ).await;

        let (_dir, db, cfg, _t, thr) = test_env(&format!("http://{addr}"), "telegram", "peer-p", "sess_p", "Parked");
        {
            let conn = db.lock().unwrap();
            let _ = db::upsert_pending_decision(&conn, "default", Some("req_park"), &thr.id, "sess_p", Some("turn_p1"), "question", "q_parked_1", "Which date works?", None);
            seed_req(&conn, "req_park", &thr, "cr-p", "accepted", Some("turn_p1"), None, None, 1);
        }

        let prompt = reconcile_request_by_id(&db, &cfg, "req_park").await.unwrap().unwrap();
        assert!(prompt.contains("Which date works?"));
        let (adm, wid): (String, Option<String>) = db.lock().unwrap().query_row("SELECT admission_state, waiting_id FROM inbound_requests WHERE id='req_park'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((adm.as_str(), wid.as_deref()), ("waiting", Some("q_parked_1")));

        assert!(reconcile_request_by_id(&db, &cfg, "req_park").await.unwrap().is_none());

        answered.store(true, Ordering::SeqCst);
        let woken = db::wake_waiting_inbound_request(&db.lock().unwrap(), "default", &thr.id, "question", Some("q_parked_1"), db::now_ms()).unwrap();
        assert_eq!(woken.as_deref(), Some("req_park"));
        assert_eq!(reconcile_request_by_id(&db, &cfg, "req_park").await.unwrap().unwrap(), "Booked for Friday.");
        let (final_adm, final_tid): (String, Option<String>) = db.lock().unwrap().query_row("SELECT admission_state, turn_id FROM inbound_requests WHERE id='req_park'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((final_adm.as_str(), final_tid.as_deref()), ("finished", Some("turn_cont_2")));
    }

    #[tokio::test]
    async fn p0_two_waiting_approvals_stale_duplicate_and_recovery_permission_downgrade() {
        use axum::{http::StatusCode, routing::{get, post}, Json, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let chat_hits = Arc::new(AtomicUsize::new(0));
        let hits_c = chat_hits.clone();
        let addr = spawn_mock(
            Router::new()
                .route("/api/permissions", post(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "denied") }))
                .route("/api/meta", get(|| async { Json(json!({ "capabilities": { "request_lookup": true, "replay_protection": true } })) }))
                .route("/api/sessions/{sid}/requests/{rid}", get(|| async { (StatusCode::NOT_FOUND, Json(json!({ "code": "request_not_found", "session_exists": true, "session_erased": false }))) }))
                .route("/api/chat/stream", post(move || { let h = hits_c.clone(); async move { h.fetch_add(1, Ordering::SeqCst); (StatusCode::OK, "{}") } })),
        ).await;

        let (_dir, db, cfg, _t, thr) = test_env(&format!("http://{addr}"), "telegram", "peer-2", "sess_2", "Two");
        {
            let conn = db.lock().unwrap();
            seed_req(&conn, "req_ap1", &thr, "cr-ap1", "waiting", Some("t1"), Some("approval:appr_1"), Some("appr_1"), 3);
            seed_req(&conn, "req_ap2", &thr, "cr-ap2", "waiting", Some("t2"), Some("approval:appr_2"), Some("appr_2"), 5);
            assert!(db::wake_waiting_inbound_request(&conn, "default", &thr.id, "approval", Some("appr_stale"), db::now_ms()).unwrap().is_none());
            assert!(db::wake_waiting_inbound_request(&conn, "default", &thr.id, "approval", None, db::now_ms()).unwrap().is_none());
            assert_eq!(db::wake_waiting_inbound_request(&conn, "default", &thr.id, "approval", Some("appr_1"), db::now_ms()).unwrap().as_deref(), Some("req_ap1"));
            let (st1, gen1): (String, i64) = conn.query_row("SELECT admission_state, lease_generation FROM inbound_requests WHERE id='req_ap1'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            let (st2, gen2): (String, i64) = conn.query_row("SELECT admission_state, lease_generation FROM inbound_requests WHERE id='req_ap2'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            assert_eq!((st1.as_str(), gen1, st2.as_str(), gen2), ("accepted", 4, "waiting", 5));

            conn.execute("UPDATE tenants SET autonomy='ask' WHERE id='default'", []).unwrap();
            seed_req(&conn, "req_rec_perm", &thr, "cr-rp", "uncertain", None, None, None, 1);
            conn.execute("UPDATE inbound_requests SET payload_json='{\"session_id\":\"sess_2\",\"message\":\"retry\"}' WHERE id='req_rec_perm'", []).unwrap();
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
        let addr = spawn_mock(
            Router::new()
                .route("/api/sessions/{sid}/events", get(|State(log): State<Arc<Mutex<Vec<i64>>>>, Query(q): Query<HashMap<String, String>>| async move {
                    let after: i64 = q.get("after").and_then(|s| s.parse().ok()).unwrap_or(-1);
                    log.lock().unwrap().push(after);
                    Json(json!({"events": [{"sequence": 6, "kind": "done", "payload": {"message": "Approval finished."}}], "next_after": 6, "has_more": false, "turn": {"running": false, "native_status": "done"}}))
                }))
                .with_state(seen_after.clone()),
        ).await;

        let (_dir, db, cfg, _t, thr) = test_env(&format!("http://{addr}"), "telegram", "peer-c", "sess_c", "Scoped");
        {
            let conn = db.lock().unwrap();
            conn.execute("UPDATE threads SET last_event_seq=25 WHERE id=?1", params![thr.id]).unwrap();
            seed_req(&conn, "req_a", &thr, "cr-a", "waiting", Some("t_a"), Some("approval:appr_1"), Some("appr_1"), 1);
            seed_req(&conn, "req_b", &thr, "cr-b", "waiting", Some("t_b"), Some("question:q_2"), Some("q_2"), 1);
            conn.execute("UPDATE inbound_requests SET last_event_seq=5 WHERE id='req_a'", []).unwrap();
            conn.execute("UPDATE inbound_requests SET last_event_seq=20 WHERE id='req_b'", []).unwrap();
            assert_eq!(db::wake_waiting_inbound_request(&conn, "default", &thr.id, "approval", Some("appr_1"), db::now_ms()).unwrap().as_deref(), Some("req_a"));
            let state_b: String = conn.query_row("SELECT admission_state FROM inbound_requests WHERE id='req_b'", [], |r| r.get(0)).unwrap();
            assert_eq!(state_b, "waiting");
        }
        assert_eq!(reconcile_request_by_id(&db, &cfg, "req_a").await.unwrap().unwrap(), "Approval finished.");
        assert_eq!(seen_after.lock().unwrap().first().copied(), Some(5));
    }

    #[tokio::test]
    async fn p0_fail_closed_permissions_and_suspended_tenant_recovery_guard() {
        use axum::{http::StatusCode, routing::{get, post}, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let chat_hits = Arc::new(AtomicUsize::new(0));
        let hits_c = chat_hits.clone();
        let addr = spawn_mock(
            Router::new()
                .route("/api/permissions", post(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }))
                .route("/api/chat/stream", post(move || { let h = hits_c.clone(); async move { h.fetch_add(1, Ordering::SeqCst); (StatusCode::OK, "{}") } }))
                .route("/api/sessions/{sid}/events", get(|| async { (StatusCode::OK, "{}") })),
        ).await;

        let (_dir, db, cfg, _t, thr) = test_env(&format!("http://{addr}"), "desk", "owner", "sess_perm", "Perm");
        let cfg = Arc::new(cfg);
        let (tenant, req) = {
            let conn = db.lock().unwrap();
            conn.execute("UPDATE tenants SET autonomy='ask' WHERE id='default'", []).unwrap();
            seed_req(&conn, "req_perm", &thr, "cr-perm", "received", None, None, None, 1);
            (db::get_tenant(&conn, "default").unwrap().unwrap(), db::get_inbound_request(&conn, "req_perm").unwrap().unwrap())
        };

        let err = run_durable_turn(
            db.clone(), cfg.clone(), tenant, KagehaClient::new(format!("http://{addr}"), "tok"),
            thr, req, "send email".into(), vec![], None, None,
        ).await.unwrap_err();
        assert!(err.contains("refusing to run with broader permissions"), "got {err}");
        assert_eq!(chat_hits.load(Ordering::SeqCst), 0, "must fail closed without submitting chat");

        {
            let conn = db.lock().unwrap();
            conn.execute("UPDATE tenants SET status='suspended' WHERE id='default'", []).unwrap();
            conn.execute("UPDATE inbound_requests SET admission_state='accepted', next_check_at=0, lease_owner=NULL, lease_expires_at=0 WHERE id='req_perm'", []).unwrap();
            assert!(db::claim_due_inbound_requests(&conn, "worker", 10_000, 10, db::now_ms()).unwrap().is_empty());
        }
        assert!(reconcile_request_by_id(&db, &cfg, "req_perm").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn p0_saved_turn_unconfirmed_action_and_missing_artifact_honesty() {
        use axum::{http::StatusCode, routing::get, Json, Router};

        let addr = spawn_mock(
            Router::new()
                .route("/api/sessions/{sid}/events", get(|| async {
                    Json(json!({
                        "events": [{"sequence": 4, "kind": "done", "payload": {"message": "Submitted form.", "turn_artifacts": [{"path": "workspace/ok.png", "name": "ok.png"}, {"path": "workspace/missing.pdf", "name": "missing.pdf"}]}}],
                        "next_after": 4, "has_more": false, "turn": {"running": false, "native_status": "done"}
                    }))
                }))
                .route("/api/sessions/{sid}/turns/{tid}", get(|| async {
                    Json(json!({"answer": "Submitted form.", "unconfirmed_action": "Employer confirmation page did not load"}))
                }))
                .route("/api/sessions/{sid}/files/workspace/ok.png", get(|| async { (StatusCode::OK, [("content-type", "image/png")], b"PNGDATA".to_vec()) }))
                .route("/api/sessions/{sid}/files/workspace/missing.pdf", get(|| async { (StatusCode::NOT_FOUND, "not found") })),
        ).await;

        let (_dir, db, cfg, _t, thr) = test_env(&format!("http://{addr}"), "desk", "owner", "sess_ev", "Ev");
        seed_req(&db.lock().unwrap(), "req_ev", &thr, "cr-ev", "accepted", Some("turn_ev"), None, None, 1);

        let reply = reconcile_request_by_id(&db, &cfg, "req_ev").await.unwrap().unwrap();
        assert!(reply.contains("unconfirmed external action"), "reply={reply}");
        assert!(reply.contains("missing.pdf"), "reply={reply}");
        let res_status: String = db.lock().unwrap().query_row("SELECT result_status FROM inbound_requests WHERE id='req_ev'", [], |r| r.get(0)).unwrap();
        assert_eq!(res_status, "unconfirmed");
    }

    #[test]
    fn extract_evidence_note_ignores_all_null_failure_object() {
        assert_eq!(extract_evidence_note(&json!({"cause": null, "code": null})), None);
        assert_eq!(extract_evidence_note(&json!({"cause": "", "ok": false})), None);
        assert_eq!(extract_evidence_note(&json!({"cause": "upstream_timeout", "code": 504})).as_deref(), Some("upstream_timeout"));
    }

    #[test]
    fn defer_busy_request_preserves_replay_budget() {
        let (_dir, db, _cfg, _t, thr) = test_env("http://127.0.0.1:9", "desk", "owner", "sess_busy", "Busy");
        {
            let conn = db.lock().unwrap();
            seed_req(&conn, "req_b", &thr, "cr-b", "submitting", None, None, None, 3);
            conn.execute("UPDATE inbound_requests SET attempts=1 WHERE id='req_b'", []).unwrap();
        }
        let lease = RequestLease { request_id: "req_b".into(), lease_generation: 3 };
        defer_busy_request(&db, &lease, "session_busy", 1_000);
        let (state, attempts): (String, i64) = db.lock().unwrap().query_row("SELECT admission_state, attempts FROM inbound_requests WHERE id='req_b'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((state.as_str(), attempts), ("received", 0));
    }

    #[test]
    fn find_thread_by_external_msg_matches_cross_channel_quoted_reply() {
        let (_dir, db, _cfg, _t, t) = test_env("http://127.0.0.1:9", "desk", "owner", "sess_q", "Quoted");
        let conn = db.lock().unwrap();
        db::record_message(&conn, "default", &t.id, "telegram", Some("9005"), "out", "Recommended: Option A", &[], None).unwrap();
        let now = db::now_ms();
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, body, media_json, status, provider_receipt, next_attempt_at, created_at)
             VALUES ('ob_1', 'default', 'telegram', '991001', ?1, 'reply', 'Recommended: Option A', '[]', 'sent', '9005', ?2, ?2)",
            params![t.id, now],
        ).unwrap();
        assert_eq!(db::find_thread_by_external_msg(&conn, "default", "telegram", "991001", "9005").unwrap().map(|r| r.id), Some(t.id.clone()));
        assert!(db::find_thread_by_external_msg(&conn, "default", "telegram", "999999", "9005").unwrap().is_none());
        assert_eq!(db::find_quoted_message_snippet(&conn, "default", &t.id, "telegram", "991001", "9005").as_deref(), Some("Recommended: Option A"));
        assert_eq!(db::find_quoted_message_snippet(&conn, "default", &t.id, "telegram", "999999", "9005"), None);
    }

    #[tokio::test]
    async fn atomic_recovery_syncs_thread_state_and_finish_turn_guards_newer_request() {
        let (_dir, db, cfg, tenant, thr) = test_env("http://127.0.0.1:9", "telegram", "p1", "sess_atom", "Jobs");
        {
            let conn = db.lock().unwrap();
            seed_req(&conn, "req_old", &thr, "cr-old", "submitting", None, None, None, 2);
            seed_req(&conn, "req_new", &thr, "cr-new", "submitting", None, None, None, 1);
        }
        let lease_old = RequestLease { request_id: "req_old".into(), lease_generation: 2 };
        mark_request_accepted(&db, &thr.id, &lease_old, Some("turn_recovered"), Some(0));
        {
            let conn = db.lock().unwrap();
            let updated = db::get_thread(&conn, &thr.id).unwrap().unwrap();
            assert_eq!(updated.state, "working");
            assert_eq!(updated.last_turn_id.as_deref(), Some("turn_recovered"));
        }
        // Completing req_old while req_new is still submitting/accepted must NOT reset thread state to active.
        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
        let ctx = TurnCtx { db: &db, cfg: &cfg, tenant: &tenant, kageha: &kageha, thread: &thr };
        let _ = finish_turn(&ctx, Some(&lease_old), 1, "verified", "Old done", &[], None).await.unwrap();
        let after = db::get_thread(&db.lock().unwrap(), &thr.id).unwrap().unwrap();
        assert_eq!(after.state, "working", "finish_turn must not clobber newer active request on same thread");
    }
}
