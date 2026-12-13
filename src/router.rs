use crate::channels::InboundMessage;
use crate::config::Config;
use crate::db::{self, Db, Tenant, ThreadRow};
use crate::kageha::KagehaClient;
use crate::outbound_gate::{self, MessageCategory, OutboundRequest};
use crate::proactive;
use crate::renderer;
use crate::turn_runner;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::Mutex as AsyncMutex;

fn kageha_schedule_items(v: &Value) -> Vec<Value> {
    v["jobs"]
        .as_array()
        .or_else(|| v["schedules"].as_array())
        .or_else(|| v.as_array())
        .cloned()
        .unwrap_or_default()
}

fn lock_db(db: &Db) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, String> {
    db.lock().map_err(|_| "db poisoned".to_string())
}

/// Per-(tenant, channel, peer) routing lock (released before Kageha polling)
/// plus per-(tenant, session) submission lock so concurrent writes serialize cleanly.
#[derive(Default)]
pub struct ChannelQueues {
    locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
}

impl ChannelQueues {
    fn get_or_create(&self, key: String) -> Arc<AsyncMutex<()>> {
        self.locks
            .lock()
            .unwrap()
            .entry(key)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    pub fn lock_for(&self, tenant_id: &str, channel_id: &str, peer_id: &str) -> Arc<AsyncMutex<()>> {
        self.get_or_create(format!("peer:{tenant_id}:{channel_id}:{peer_id}"))
    }

    pub fn session_lock(&self, tenant_id: &str, session_id: &str) -> Arc<AsyncMutex<()>> {
        self.get_or_create(format!("sess:{tenant_id}:{session_id}"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlCommand {
    Stop,
    Pause,
    Resume,
    Status,
    NewTopic(Option<String>),
    More,
    ListReminders,
    CancelReminder(String),
    ListSchedules,
    Approve(Option<String>),
    Deny(Option<String>),
    VerifyLink(String),
    Usage,
    Handoff,
}

pub fn parse_control(text: &str) -> Option<ControlCommand> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_lowercase();
    match lower.as_str() {
        "stop" | "cancel" | "abort" | "/stop" => return Some(ControlCommand::Stop),
        "pause" | "hold on" | "/pause" => return Some(ControlCommand::Pause),
        "resume" | "unpause" | "/resume" => return Some(ControlCommand::Resume),
        "status" | "/status" | "what's running" | "whats running" | "what is running" => {
            return Some(ControlCommand::Status)
        }
        "more" | "continue" | "rest" | "yes more" => return Some(ControlCommand::More),
        "/new" | "new topic" | "fresh topic" | "start fresh" => {
            return Some(ControlCommand::NewTopic(None))
        }
        "reminders" | "list reminders" | "/reminders" => {
            return Some(ControlCommand::ListReminders)
        }
        "schedules" | "list schedules" | "/schedules" => {
            return Some(ControlCommand::ListSchedules)
        }
        "approve" | "yes approve" => return Some(ControlCommand::Approve(None)),
        "deny" | "reject" => return Some(ControlCommand::Deny(None)),
        "usage" | "/usage" | "cost" | "/cost" => return Some(ControlCommand::Usage),
        "/handoff" | "/handoff browser" | "handoff browser" | "handoff browser to me"
        | "hand off browser" | "hand off browser to me" | "take over browser" => {
            return Some(ControlCommand::Handoff)
        }
        _ => {}
    }

    if let Some(rest) = strip_prefix_ci(trimmed, &lower, &["/new ", "new topic:", "new topic "]) {
        return Some(ControlCommand::NewTopic((!rest.is_empty()).then(|| rest.to_string())));
    }
    if let Some(query) =
        strip_prefix_ci(trimmed, &lower, &["cancel reminder ", "delete reminder ", "remove reminder "])
            .filter(|q| !q.is_empty())
    {
        return Some(ControlCommand::CancelReminder(query.to_string()));
    }
    if let Some(id) = single_arg_after(trimmed, &lower, &["approve "]) {
        return Some(ControlCommand::Approve(Some(id)));
    }
    if let Some(id) = single_arg_after(trimmed, &lower, &["deny "]) {
        return Some(ControlCommand::Deny(Some(id)));
    }
    if let Some(code) = single_arg_after(trimmed, &lower, &["verify ", "/verify ", "/start verify_"]) {
        return Some(ControlCommand::VerifyLink(code));
    }
    None
}

#[derive(Debug, Clone)]
pub enum RouteChoice {
    Existing(Box<ThreadRow>),
    New { title: String, message: String },
}

fn strip_prefix_ci<'a>(trimmed: &'a str, lower: &str, prefixes: &[&str]) -> Option<&'a str> {
    prefixes
        .iter()
        .find_map(|p| lower.starts_with(p).then(|| trimmed[p.len()..].trim()))
}

fn single_arg_after(trimmed: &str, lower: &str, prefixes: &[&str]) -> Option<String> {
    strip_prefix_ci(trimmed, lower, prefixes)
        .filter(|a| !a.is_empty() && !a.contains(' '))
        .map(str::to_string)
}

fn is_group_peer(req: &db::InboundRequestRow, msg: &InboundMessage) -> bool {
    req.conversation_kind != "private"
        || msg.conversation_kind != "private"
        || msg.peer_id.starts_with('-')
        || msg.peer_id.contains("@g.us")
}

fn effective_sender<'a>(req: &'a db::InboundRequestRow, msg: &'a InboundMessage) -> Option<&'a str> {
    msg.sender_id
        .as_deref()
        .filter(|s| !s.is_empty())
        .or_else(|| (!req.sender_id.is_empty()).then_some(req.sender_id.as_str()))
}

struct ControlCtx<'a> {
    db: &'a Db,
    cfg: &'a Arc<Config>,
    tenant: &'a Tenant,
    kageha: &'a KagehaClient,
    msg: &'a InboundMessage,
    threads: &'a [ThreadRow],
    is_verified_owner: bool,
    active_link_id: Option<&'a str>,
}

pub async fn handle_inbound(
    db: Db,
    cfg: Arc<Config>,
    queues: Arc<ChannelQueues>,
    mut msg: InboundMessage,
) -> Result<String, String> {
    let intake = {
        let conn = lock_db(&db)?;
        // Resolve authoritative tenant BEFORE durable intake so crash recovery loads the exact owner.
        if msg.channel_id != "desk" {
            let now = db::now_ms();
            if let Ok(Some(link)) = db::find_active_verified_link(
                &conn,
                &msg.channel_id,
                &msg.provider_account,
                &msg.peer_id,
                now,
            ) {
                msg.tenant_id = link.tenant_id;
            }
        }
        db::record_inbound_request_with_meta(
            &conn,
            &msg.tenant_id,
            &msg.channel_id,
            &msg.provider_account,
            &msg.peer_id,
            msg.sender_id.as_deref().unwrap_or(""),
            &msg.conversation_kind,
            msg.external_msg_id.as_deref(),
            &msg.text,
            &msg.media,
            msg.reply_to_external_id.as_deref(),
            msg.received_at,
        )
        .map_err(|e| e.to_string())?
    };
    match intake {
        db::IntakeOutcome::Duplicate(existing) => {
            Ok(existing.result_summary.filter(|s| !s.is_empty()).unwrap_or_default())
        }
        db::IntakeOutcome::Created(req) => {
            handle_durable_inbound(db, cfg, queues, req, msg).await
        }
    }
}

fn finish_inbound(
    conn: &rusqlite::Connection,
    req_id: &str,
    tenant_id: Option<&str>,
    admission_state: &str,
    result_status: &str,
    summary: &str,
    now: i64,
) {
    if let Err(err) = conn.execute(
        "UPDATE inbound_requests
         SET tenant_id=COALESCE(?1, tenant_id), admission_state=?2, result_status=?3,
             result_summary=?4, lease_owner=NULL, lease_expires_at=0, updated_at=?5
         WHERE id=?6",
        rusqlite::params![tenant_id, admission_state, result_status, summary, now, req_id],
    ) {
        eprintln!("[yori] finish_inbound({req_id}) failed: {err}");
    }
}

fn reject_inbound(conn: &rusqlite::Connection, req_id: &str, reply: &str, now: i64) -> String {
    finish_inbound(conn, req_id, None, "rejected", "rejected", reply, now);
    reply.to_string()
}

async fn open_new_thread(
    db: &Db,
    tenant: &Tenant,
    kageha: &KagehaClient,
    msg: &InboundMessage,
    title: &str,
) -> Result<ThreadRow, String> {
    let session_id = kageha.create_session(None).await?;
    let autonomy = turn_runner::normalized_autonomy(&tenant.autonomy);
    if let Err(err) = kageha.set_session_permissions(&session_id, autonomy).await {
        if autonomy != "full" {
            return Err(format!(
                "Could not enforce your {autonomy} permission mode in Kageha ({err}); refusing to start session with broader permissions."
            ));
        }
    }
    let conn = lock_db(db)?;
    let thread = db::create_thread(
        &conn,
        &tenant.id,
        &msg.channel_id,
        &msg.peer_id,
        &session_id,
        title,
    )
    .map_err(|e| e.to_string())?;
    let _ = db::touch_thread_owner(&conn, &tenant.id, &thread.id, msg.received_at);
    Ok(thread)
}

pub async fn handle_durable_inbound(
    db: Db,
    cfg: Arc<Config>,
    queues: Arc<ChannelQueues>,
    req: db::InboundRequestRow,
    msg: InboundMessage,
) -> Result<String, String> {
    // Claim the `"inline"` lease BEFORE thread routing so the background recovery loop never
    // races against `choose_thread` while an inbound message is actively being routed.
    let initial_gen = {
        let conn = lock_db(&db)?;
        match db::claim_inbound_request_lease(&conn, &req.id, "inline", 120_000, db::now_ms())
            .map_err(|e| e.to_string())?
        {
            Some(leased) => leased.lease_generation,
            None => return Ok(String::new()),
        }
    };
    let req_id = req.id.clone();
    let res = handle_durable_inbound_leased(db.clone(), cfg, queues, req, msg, initial_gen).await;
    if res.is_err() {
        if let Ok(conn) = db.lock() {
            let _ = db::release_inbound_request_lease(
                &conn,
                &req_id,
                initial_gen,
                db::now_ms() + 3_000,
            );
        }
    }
    res
}

async fn handle_durable_inbound_leased(
    db: Db,
    cfg: Arc<Config>,
    queues: Arc<ChannelQueues>,
    req: db::InboundRequestRow,
    msg: InboundMessage,
    initial_gen: i64,
) -> Result<String, String> {
    // Hold the per-peer lock ONLY during fast control handling and thread routing,
    // then release it before Kageha polling so stop/pause/approve and unrelated tasks stay fast.
    let (tenant, kageha, thread, prompt_text, answer_question_id, active_link_id) = {
        let peer_lock = queues.lock_for(&msg.tenant_id, &msg.channel_id, &msg.peer_id);
        let _guard = peer_lock.lock().await;

        // 0. Channel verification challenge (`verify <code>`) must run directly from the
        //    private channel before any owner-scoped history or command access.
        if let Some(ControlCommand::VerifyLink(code)) = parse_control(&msg.text) {
            let conv_kind = if is_group_peer(&req, &msg) { "group" } else { "private" };
            let mut conn = lock_db(&db)?;
            let verify_res = crate::auth::verify_channel_link_from_channel_with_sender(
                &mut conn,
                &cfg.auth_secret,
                &msg.channel_id,
                &req.provider_account,
                &msg.peer_id,
                effective_sender(&req, &msg),
                conv_kind,
                &code,
                &format!("{}:{}", msg.channel_id, msg.peer_id),
            );
            let (reply, result_status, resolved_tid, link_id_opt) = match verify_res {
                Ok(link) => (
                    format!(
                        "Verified! This {} conversation is now linked to your Yori assistant (link {}).",
                        link.channel_id, link.id
                    ),
                    "verified",
                    link.tenant_id,
                    Some(link.id),
                ),
                Err(err) => (
                    format!("Could not verify this channel: {err}"),
                    "rejected",
                    msg.tenant_id.clone(),
                    None,
                ),
            };
            let tenant = db::get_tenant(&conn, &resolved_tid)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("Unknown tenant {resolved_tid}"))?;
            finish_inbound(&conn, &req.id, Some(&tenant.id), "finished", result_status, &reply, db::now_ms());
            let dedupe = format!("verify:{}:{}", tenant.id, req.id);
            enqueue_gated_chunks(
                &conn, &cfg, &tenant, &msg,
                (&req.provider_account, link_id_opt.as_deref(), Some(&dedupe)),
                (None, MessageCategory::VerifyReply),
                std::slice::from_ref(&reply),
            )?;
            return Ok(reply);
        }

        // Resolve verified owner binding BEFORE tenant/thread selection so unverified/revoked/group
        // senders NEVER access owner commands, history, or Kageha.
        let now = db::now_ms();
        let (tenant, threads, is_verified_owner, active_link_id) = {
            let conn = lock_db(&db)?;
            let (effective_tenant_id, is_verified_owner, active_link_id) = if msg.channel_id == "desk" {
                (msg.tenant_id.clone(), true, None)
            } else {
                if is_group_peer(&req, &msg) {
                    return Ok(reject_inbound(
                        &conn,
                        &req.id,
                        "Group conversations cannot control your personal assistant. Message me directly in a verified private chat.",
                        now,
                    ));
                }
                if let Some(link) = db::find_active_verified_link(
                    &conn, &msg.channel_id, &req.provider_account, &msg.peer_id, now,
                )
                .map_err(|e| e.to_string())?
                {
                    if !link.sender_id.is_empty()
                        && effective_sender(&req, &msg).is_some_and(|s| !s.eq_ignore_ascii_case(&link.sender_id))
                    {
                        return Ok(reject_inbound(
                            &conn,
                            &req.id,
                            "Sender identity does not match the verified owner for this conversation.",
                            now,
                        ));
                    }
                    // Pin `origin_link_id` & authoritative tenant so in-flight turns never transfer if revoked mid-turn.
                    let _ = conn.execute(
                        "UPDATE inbound_requests SET tenant_id=?1, origin_link_id=COALESCE(origin_link_id, ?2), updated_at=?3 WHERE id=?4",
                        rusqlite::params![link.tenant_id, link.id, now, req.id],
                    );
                    (link.tenant_id, true, Some(link.id))
                } else {
                    let was_revoked = db::is_channel_peer_revoked_or_expired(
                        &conn, &msg.tenant_id, &msg.channel_id, &req.provider_account, &msg.peer_id, now,
                    )
                    .unwrap_or(false);
                    let reply = if was_revoked {
                        "This channel link was revoked or expired. Generate a fresh verification code in Owner Desk and reply `verify <code>` here to reconnect."
                    } else {
                        "This channel is not verified yet. Generate a verification code in Owner Desk and reply `verify <code>` here to link it."
                    };
                    return Ok(reject_inbound(&conn, &req.id, reply, now));
                }
            };
            let tenant = db::get_tenant(&conn, &effective_tenant_id)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("Unknown tenant {effective_tenant_id}"))?;
            if tenant.status != "active" {
                return Ok(reject_inbound(
                    &conn,
                    &req.id,
                    "This assistant environment is currently paused or torn down.",
                    now,
                ));
            }
            let threads = db::list_threads_for_tenant(&conn, &tenant.id, 16).map_err(|e| e.to_string())?;
            (tenant, threads, is_verified_owner, active_link_id)
        };

        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);

        // 1. Deterministic controls (no model call needed)
        if let Some(cmd) = parse_control(&msg.text) {
            let cctx = ControlCtx {
                db: &db,
                cfg: &cfg,
                tenant: &tenant,
                kageha: &kageha,
                msg: &msg,
                threads: &threads,
                is_verified_owner,
                active_link_id: active_link_id.as_deref(),
            };
            if let Some(reply) = execute_control(&cctx, cmd).await? {
                let dedupe = format!("ctrl:{}:{}", tenant.id, req.id);
                let conn = lock_db(&db)?;
                let desk_thread = db::list_threads_for_tenant(&conn, &tenant.id, 1)
                    .ok()
                    .and_then(|mut v| v.pop());
                finish_inbound(&conn, &req.id, Some(&tenant.id), "finished", "verified", &reply, db::now_ms());
                record_desk_exchange(&conn, &tenant, &msg, desk_thread.as_ref().or_else(|| threads.first()), &reply);
                enqueue_reply_with_conn(&conn, &cfg, &tenant, &msg, None, Some(&dedupe), &reply)?;
                return Ok(reply);
            }
        }

        // 2. Choose thread: quoted reply -> active question -> warm burst or `/api/decide`
        let (mut thread, raw_prompt_text) = match choose_thread(&db, &tenant, &kageha, &msg, &threads).await? {
            RouteChoice::Existing(t) => (*t, msg.text.clone()),
            RouteChoice::New { title, message } => {
                (open_new_thread(&db, &tenant, &kageha, &msg, &title).await?, message)
            }
        };

        let answer_question_id = thread
            .waiting_for
            .as_deref()
            .and_then(|w| w.strip_prefix("question:"))
            .filter(|id| !id.is_empty() && *id != "pending")
            .map(str::to_string);

        // Never wrap OTP / numeric verification replies with quoted-snippet headers so OTP
        // redaction and Kageha's first-line verification-code parser keep working cleanly.
        let quoted_snippet = (!turn_runner::is_otp_like(&raw_prompt_text))
            .then_some(msg.reply_to_external_id.as_deref())
            .flatten()
            .and_then(|rid| {
                lock_db(&db).ok().and_then(|conn| {
                    db::find_quoted_message_snippet(
                        &conn, &tenant.id, &thread.id, &msg.channel_id, &msg.peer_id, rid,
                    )
                })
            });
        let prompt_text = match quoted_snippet {
            Some(snip) => format!("[Replying to: \"{snip}\"]\n{raw_prompt_text}"),
            None => raw_prompt_text.clone(),
        };

        {
            let conn = lock_db(&db)?;
            let local_msg_id = match req.local_message_id.as_deref().filter(|s| !s.is_empty()) {
                Some(existing) => existing.to_string(),
                None => db::record_message(
                    &conn,
                    &tenant.id,
                    &thread.id,
                    &msg.channel_id,
                    msg.external_msg_id.as_deref(),
                    "in",
                    &raw_prompt_text,
                    &msg.media,
                    msg.reply_to_external_id.as_deref(),
                )
                .map_err(|e| e.to_string())?,
            };
            let bind_now = db::now_ms();
            let _ = conn.execute(
                "UPDATE inbound_requests
                 SET local_message_id=?1, thread_id=?2, kageha_session_id=?3,
                     admission_state='routing', updated_at=?4
                 WHERE id=?5",
                rusqlite::params![local_msg_id, thread.id, thread.kageha_session_id, bind_now, req.id],
            );
            // Only owner-originated inbound binding advances routing focus (`last_owner_at`).
            let _ = db::touch_thread_owner(&conn, &tenant.id, &thread.id, msg.received_at.max(bind_now));
            // Replace placeholder `"New topic"` title on first substantive non-OTP prompt so
            // Desk and `/api/decide` distinguish recent threads cleanly.
            let trimmed_prompt = raw_prompt_text.trim();
            if thread.title == "New topic"
                && thread.last_turn_id.is_none()
                && !trimmed_prompt.is_empty()
                && !turn_runner::is_otp_like(trimmed_prompt)
            {
                let next_title = summarize_title(trimmed_prompt);
                if conn
                    .execute(
                        "UPDATE threads SET title=?1 WHERE tenant_id=?2 AND id=?3 AND title='New topic' AND last_turn_id IS NULL",
                        rusqlite::params![next_title, tenant.id, thread.id],
                    )
                    .unwrap_or(0)
                    > 0
                {
                    thread.title = next_title;
                }
            }
            if answer_question_id.is_none() && thread.state != "working" {
                db::update_thread_state(&conn, &thread.id, "working", None, thread.last_turn_id.as_deref())
                    .map_err(|e| e.to_string())?;
            }
        }

        (tenant, kageha, thread, prompt_text, answer_question_id, active_link_id)
    };

    // 2b. Answer pending `ask_human` question directly and resume polling; else dispatch durable turn.
    //     Per-session lock is held ONLY during fast admission inside `run_durable_turn` (never across polling!).
    let preclaimed_lease = turn_runner::RequestLease {
        request_id: req.id.clone(),
        lease_generation: initial_gen,
    };
    let res = if let Some(ref qid) = answer_question_id {
        let skip = matches!(prompt_text.trim().to_ascii_lowercase().as_str(), "skip" | "/skip");
        let mut answer_text = prompt_text.clone();
        if !skip && !msg.media.is_empty() {
            let tctx = turn_runner::TurnCtx { db: &db, cfg: &cfg, tenant: &tenant, kageha: &kageha, thread: &thread };
            let (uploaded, warnings) = turn_runner::ingest_inbound_media_for_thread(&tctx, &msg.media).await;
            let paths: Vec<&str> = uploaded.iter().filter_map(|v| v.as_str()).collect();
            if !paths.is_empty() {
                answer_text.push_str(&format!("\n[Attached files uploaded to workspace: {}]", paths.join(", ")));
            }
            if !warnings.is_empty() {
                answer_text.push_str(&format!("\n[Attachment notice: {}]", warnings.join("; ")));
            }
        }
        match kageha
            .answer_question(
                &thread.kageha_session_id,
                qid,
                (!skip).then_some(answer_text.as_str()),
                skip,
            )
            .await
        {
            Err(e) => Err(e),
            Ok(_) => {
                // Mark the inbound answer message itself finished and wake ONLY the original waiting
                // request so there is a single authoritative leased worker & outbox dedupe key.
                let woken_req = {
                    let conn = lock_db(&db)?;
                    let now = db::now_ms();
                    let _ = db::resolve_pending_decision(
                        &conn, &tenant.id, &thread.kageha_session_id, "question", qid, "resolved",
                    );
                    conn.execute(
                        "UPDATE inbound_requests
                         SET tenant_id=?1, admission_state='finished', result_status='verified',
                             result_summary='Answer forwarded', lease_owner=NULL, lease_expires_at=0, updated_at=?2
                         WHERE id=?3",
                        rusqlite::params![tenant.id, now, req.id],
                    )
                    .map_err(|e| format!("Failed to mark question answer request finished: {e}"))?;
                    let woken = db::wake_waiting_inbound_request(&conn, &tenant.id, &thread.id, "question", Some(qid), now)
                        .ok()
                        .flatten();
                    if let Some(ref orig_rid) = woken {
                        // Deliver the resumed turn's final answer to the verified channel where the
                        // owner just answered the question without mutating the intake dedupe key.
                        let _ = db::set_inbound_reply_target(
                            &conn,
                            &tenant.id,
                            orig_rid,
                            &msg.channel_id,
                            &msg.provider_account,
                            &msg.peer_id,
                            active_link_id.as_deref(),
                            now,
                        );
                    }
                    let _ = db::update_thread_state(&conn, &thread.id, "working", None, thread.last_turn_id.as_deref());
                    woken
                };
                if let Some(orig_rid) = woken_req {
                    match turn_runner::reconcile_request_by_id_with_queues(&db, &cfg, &queues, &orig_rid).await {
                        Ok(Some(reply)) => Ok(reply),
                        Ok(None) => Ok("Got it — continuing now.".into()),
                        Err(e) => Err(e),
                    }
                } else {
                    Ok("Got it — sent your answer to Kageha.".into())
                }
            }
        }
    } else {
        turn_runner::run_durable_turn(
            db.clone(),
            cfg.clone(),
            tenant.clone(),
            kageha,
            thread.clone(),
            req,
            prompt_text,
            msg.media.clone(),
            Some(preclaimed_lease),
            Some(queues.clone()),
        )
        .await
    };
    if res.is_err() && answer_question_id.is_none() {
        if let Ok(conn) = db.lock() {
            let _ = db::update_thread_state(&conn, &thread.id, "active", None, thread.last_turn_id.as_deref());
        }
    }
    res
}

fn record_desk_exchange(
    conn: &rusqlite::Connection,
    tenant: &Tenant,
    msg: &InboundMessage,
    existing_thread: Option<&ThreadRow>,
    reply: &str,
) {
    if msg.channel_id != "desk" {
        return;
    }
    let Ok(tid) = existing_thread.map_or_else(
        || db::ensure_desk_system_thread(conn, &tenant.id),
        |t| Ok(t.id.clone()),
    ) else {
        return;
    };
    for (dir, body) in [("in", msg.text.as_str()), ("out", reply)] {
        let _ = db::record_message(conn, &tenant.id, &tid, "desk", None, dir, body, &[], None);
    }
}

async fn execute_control(ctx: &ControlCtx<'_>, cmd: ControlCommand) -> Result<Option<String>, String> {
    let ControlCtx { db, cfg, tenant, kageha, msg, threads, .. } = *ctx;
    let focused = threads.first();
    match cmd {
        ControlCommand::Stop => {
            let Some(t) = focused else {
                return Ok(Some("Nothing is running right now.".into()));
            };
            let _ = kageha.cancel_chat(&t.kageha_session_id).await;
            let conn = lock_db(db)?;
            db::update_thread_state(&conn, &t.id, "done", None, None).map_err(|e| e.to_string())?;
            let now = db::now_ms();
            let _ = conn.execute(
                "UPDATE inbound_requests
                 SET admission_state='cancelled', result_status='cancelled',
                     waiting_for=NULL, waiting_id=NULL,
                     lease_owner=NULL, lease_expires_at=0, updated_at=?1
                 WHERE tenant_id=?2 AND thread_id=?3
                   AND admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')",
                rusqlite::params![now, tenant.id, t.id],
            );
            let _ = conn.execute(
                "UPDATE pending_decisions SET status='cancelled', updated_at=?1
                 WHERE tenant_id=?2 AND thread_id=?3 AND status='pending'",
                rusqlite::params![now, tenant.id, t.id],
            );
            Ok(Some(format!("Stopped \"{}\".", display_title(t))))
        }
        ControlCommand::Pause => {
            let Some(t) = focused else {
                return Ok(Some("Nothing active to pause.".into()));
            };
            let _ = kageha.cancel_chat(&t.kageha_session_id).await;
            let conn = lock_db(db)?;
            db::update_thread_state(&conn, &t.id, "paused", None, None)
                .map_err(|e| e.to_string())?;
            Ok(Some(format!(
                "Paused \"{}\". Say \"resume\" whenever you want to continue.",
                display_title(t)
            )))
        }
        ControlCommand::Resume => {
            let target = threads.iter().find(|t| t.state == "paused").or(focused);
            let Some(t) = target else {
                return Ok(Some("No paused topic to resume.".into()));
            };
            {
                let conn = lock_db(db)?;
                db::update_thread_state(&conn, &t.id, "active", None, None)
                    .map_err(|e| e.to_string())?;
                let _ = db::touch_thread_owner(&conn, &tenant.id, &t.id, msg.received_at.max(db::now_ms()));
            }
            Ok(Some(format!("Resumed \"{}\". Send your next instruction or ask me to pick up where we left off.", display_title(t))))
        }
        ControlCommand::Status => {
            let active: Vec<&ThreadRow> = threads
                .iter()
                .filter(|t| matches!(t.state.as_str(), "working" | "waiting" | "paused"))
                .collect();
            if active.is_empty() {
                return Ok(Some(
                    "All clear — nothing is running or waiting right now.".into(),
                ));
            }
            let lines: Vec<String> = active
                .iter()
                .map(|t| match t.waiting_for.as_deref() {
                    Some(w) if !w.is_empty() => {
                        format!("• {} ({}, waiting: {})", display_title(t), t.state, w)
                    }
                    _ => format!("• {} ({})", display_title(t), t.state),
                })
                .collect();
            Ok(Some(format!("Active topics:\n{}", lines.join("\n"))))
        }
        ControlCommand::More => {
            let is_continue = ctx.msg.text.trim().eq_ignore_ascii_case("continue");
            let empty_msg = if focused.is_none() {
                "No additional text queued."
            } else {
                "That was everything — no more text pending."
            };
            let Some((t, remainder)) = focused.and_then(|t| {
                t.pending_rest
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(|r| (t, r))
            }) else {
                return Ok((!is_continue).then(|| empty_msg.into()));
            };
            let rendered = renderer::render_for_phone(remainder);
            lock_db(db)?
                .execute(
                    "UPDATE threads SET pending_rest=?1, updated_at=?2 WHERE id=?3",
                    rusqlite::params![rendered.remainder, db::now_ms(), t.id],
                )
                .map_err(|e| e.to_string())?;
            Ok(Some(rendered.chunks.join("\n\n")))
        }
        ControlCommand::NewTopic(None) => {
            open_new_thread(db, tenant, kageha, msg, "New topic").await?;
            Ok(Some("Fresh thread ready — what's on your mind?".into()))
        }
        ControlCommand::NewTopic(Some(_)) => {
            // Let choose_thread create the fresh topic and forward the message to Kageha
            Ok(None)
        }
        ControlCommand::ListReminders => {
            let local_rows: Vec<(String, String, i64)> = {
                let conn = lock_db(db)?;
                let mut stmt = conn
                    .prepare(
                        "SELECT id, title, due_at FROM reminders
                         WHERE tenant_id=?1 AND status='pending'
                         ORDER BY due_at ASC LIMIT 20",
                    )
                    .map_err(|e| e.to_string())?;
                let rows = stmt
                    .query_map([&tenant.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .map_err(|e| e.to_string())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| e.to_string())?;
                rows
            };

            let mut lines: Vec<String> = local_rows
                .iter()
                .map(|(id, title, due)| {
                    format!(
                        "• [local {id}] {} — {}",
                        title,
                        format_local_time(*due, &tenant.timezone)
                    )
                })
                .collect();

            // Also include active Kageha-managed reminders (`kind == "reminder"`) so reminders created
            // conversationally via Kageha `/api/schedules` never vanish from `reminders`.
            if let Ok(v) = kageha.list_schedules().await {
                for s in kageha_schedule_items(&v).iter().take(20) {
                    let active = s["active"].as_bool().unwrap_or(true);
                    let is_reminder = s["kind"]
                        .as_str()
                        .is_some_and(|k| k.eq_ignore_ascii_case("reminder"));
                    if !active || !is_reminder {
                        continue;
                    }
                    let sid = s["id"].as_str().unwrap_or("sched");
                    let name = s["name"]
                        .as_str()
                        .or_else(|| s["instruction"].as_str())
                        .or_else(|| s["id"].as_str())
                        .unwrap_or("reminder");
                    let when = s["next_run"]
                        .as_str()
                        .and_then(|raw| raw.parse::<jiff::Timestamp>().ok())
                        .map(|ts| format_local_time(ts.as_millisecond(), &tenant.timezone))
                        .or_else(|| s["next_run"].as_str().map(str::to_string));
                    let entry = match when {
                        Some(w) if !w.is_empty() => format!("• [kageha {sid}] {name} — {w}"),
                        _ => format!("• [kageha {sid}] {name}"),
                    };
                    lines.push(entry);
                }
            }

            if lines.is_empty() {
                return Ok(Some("You have no pending reminders.".into()));
            }
            Ok(Some(format!("Pending reminders:\n{}", lines.join("\n"))))
        }
        ControlCommand::CancelReminder(query) => {
            let trimmed_q = query.trim();
            let lower_q = trimmed_q.to_lowercase();
            let local_matches: Vec<(String, String)> = {
                let conn = lock_db(db)?;
                let mut stmt = conn
                    .prepare(
                        "SELECT id, title FROM reminders
                         WHERE tenant_id=?1 AND status='pending'
                           AND (id=?2 OR lower(title) LIKE ?3)
                         ORDER BY due_at ASC",
                    )
                    .map_err(|e| e.to_string())?;
                let pattern = format!("%{lower_q}%");
                let rows = stmt
                    .query_map(rusqlite::params![tenant.id, trimmed_q, pattern], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })
                    .map_err(|e| e.to_string())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| e.to_string())?;
                rows
            };

            let mut kageha_matches: Vec<(String, String)> = Vec::new();
            if let Ok(v) = kageha.list_schedules().await {
                for s in kageha_schedule_items(&v) {
                    if !s["active"].as_bool().unwrap_or(true) {
                        continue;
                    }
                    let id = s["id"].as_str().unwrap_or("");
                    let name = s["name"].as_str().or_else(|| s["instruction"].as_str()).unwrap_or(id);
                    if id == trimmed_q || name.to_lowercase().contains(&lower_q) {
                        kageha_matches.push((id.to_string(), name.to_string()));
                    }
                }
            }

            let exact = local_matches
                .iter()
                .map(|(id, t)| (true, id, t))
                .chain(kageha_matches.iter().map(|(id, n)| (false, id, n)))
                .find(|(_, id, _)| *id == trimmed_q);
            let (is_local, id, label) = match exact {
                Some(m) => m,
                None => match local_matches.len() + kageha_matches.len() {
                    0 => return Ok(Some(format!("No pending reminder matched \"{query}\"."))),
                    1 => local_matches.first().map_or_else(
                        || (false, &kageha_matches[0].0, &kageha_matches[0].1),
                        |(id, t)| (true, id, t),
                    ),
                    _ => {
                        let opts: Vec<String> = local_matches
                            .iter()
                            .map(|(id, t)| format!("• [local] {id}: {t}"))
                            .chain(kageha_matches.iter().map(|(id, n)| format!("• [kageha] {id}: {n}")))
                            .collect();
                        return Ok(Some(format!(
                            "Multiple reminders matched \"{query}\" — reply with `cancel reminder <id>` so I cancel the exact one:\n{}",
                            opts.join("\n")
                        )));
                    }
                },
            };
            if is_local {
                lock_db(db)?
                    .execute(
                        "UPDATE reminders SET status='cancelled' WHERE tenant_id=?1 AND id=?2",
                        rusqlite::params![tenant.id, id],
                    )
                    .map_err(|e| e.to_string())?;
                Ok(Some(format!("Cancelled legacy local reminder \"{label}\" ({id}).")))
            } else {
                kageha.delete_schedule(id).await?;
                Ok(Some(format!("Cancelled Kageha schedule \"{label}\" ({id}).")))
            }
        }
        ControlCommand::ListSchedules => match kageha.list_schedules().await {
            Ok(v) => {
                let items = kageha_schedule_items(&v);
                if items.is_empty() {
                    Ok(Some("No recurring Kageha schedules are active.".into()))
                } else {
                    let lines: Vec<String> = items
                        .iter()
                        .take(15)
                        .map(|s| {
                            let name = s["name"]
                                .as_str()
                                .or_else(|| s["id"].as_str())
                                .unwrap_or("schedule");
                            let active = s["active"].as_bool().unwrap_or(true);
                            format!("• {} ({})", name, if active { "active" } else { "paused" })
                        })
                        .collect();
                    Ok(Some(format!("Schedules:\n{}", lines.join("\n"))))
                }
            }
            Err(e) => Ok(Some(format!("Couldn't fetch schedules from Kageha: {e}"))),
        },
        ControlCommand::Approve(explicit_id) => handle_approval_control(ctx, true, explicit_id).await,
        ControlCommand::Deny(explicit_id) => handle_approval_control(ctx, false, explicit_id).await,
        ControlCommand::VerifyLink(_) => Ok(None),
        ControlCommand::Usage => {
            let conn = lock_db(db)?;
            let report = db::query_usage_report(&conn, &tenant.id, "all", None, 1).map_err(|e| e.to_string())?;
            let s = &report["summary"];
            if s["task_count"].as_i64().unwrap_or(0) == 0 {
                return Ok(Some("No Kageha tasks recorded yet.".into()));
            }
            let cache = s["cache_hit_rate_pct"].as_f64().map(|p| format!("{p:.1}% cached")).unwrap_or_else(|| "cache n/a".into());
            let cost = s["total_cost_usd"].as_f64().map(|c| match s["unpriced_task_count"].as_i64().unwrap_or(0) {
                u if u > 0 => format!("${c:.4} (+{u} unpriced)"),
                _ => format!("${c:.4}"),
            }).unwrap_or_else(|| "free/unpriced".into());
            Ok(Some(format!(
                "Usage: {} task(s) ({} ok, {} failed) · {} calls\nTokens: {} in ({cache}) · {} out\nCost: {cost}",
                s["task_count"], s["verified_count"], s["failed_count"], s["total_model_calls"],
                s["total_input_tokens"], s["total_output_tokens"]
            )))
        }
        ControlCommand::Handoff => {
            let Some(t) = threads.iter().find(|t| !t.kageha_session_id.is_empty()) else {
                return Ok(Some("No active browser session yet — start a task first.".into()));
            };
            let public_url = db::effective_public_url(tenant, &cfg.public_url);
            let link = crate::auth::handoff_url(&public_url, &cfg.auth_secret, &tenant.id, &t.kageha_session_id, &t.id);
            Ok(Some(format!("Open live browser (15m one-time link):\n{link}\n\nClick \"Done — Hand Back\" when finished.")))
        }
    }
}

async fn handle_approval_control(
    ctx: &ControlCtx<'_>,
    is_approve: bool,
    explicit_id: Option<String>,
) -> Result<Option<String>, String> {
    let ControlCtx { db, cfg, tenant, msg, threads, is_verified_owner, active_link_id, kageha } = *ctx;
    let now = db::now_ms();
    let pending_list = {
        let conn = lock_db(db)?;
        if is_verified_owner {
            db::list_pending_decisions(&conn, &tenant.id, Some("approval"))
        } else {
            db::list_pending_decisions_for_peer(&conn, &tenant.id, &msg.channel_id, &msg.peer_id, Some("approval"))
        }
        .map_err(|e| e.to_string())?
    };

    struct ApprovalCandidate {
        id: String,
        label: String,
        request_id: Option<String>,
        expires_at: Option<i64>,
        thread_id: String,
        thread: Option<ThreadRow>,
    }

    let candidates: Vec<ApprovalCandidate> = if !pending_list.is_empty() {
        pending_list
            .into_iter()
            .map(|d| ApprovalCandidate {
                id: d.decision_id,
                label: d.detail,
                request_id: d.request_id,
                expires_at: d.expires_at,
                thread_id: d.thread_id,
                thread: None,
            })
            .collect()
    } else {
        // Legacy fallback for threads created before `pending_decisions` existed.
        threads
            .iter()
            .filter_map(|t| {
                t.waiting_for
                    .as_deref()
                    .and_then(|w| w.strip_prefix("approval:"))
                    .map(|id| ApprovalCandidate {
                        id: id.to_string(),
                        label: display_title(t).to_string(),
                        request_id: None,
                        expires_at: None,
                        thread_id: t.id.clone(),
                        thread: Some(t.clone()),
                    })
            })
            .collect()
    };

    let chosen = if let Some(ref eid) = explicit_id {
        match candidates.into_iter().find(|c| c.id == *eid) {
            Some(c) => c,
            None => return Ok(Some(format!("No pending approval matched ID \"{eid}\"."))),
        }
    } else if candidates.len() > 1 {
        let lines: Vec<String> = candidates
            .iter()
            .map(|c| format!("• {} — {}", c.id, c.label))
            .collect();
        return Ok(Some(format!(
            "You have {} pending approvals — reply with `approve <id>` or `deny <id>` so I apply it to the right one:\n{}",
            candidates.len(),
            lines.join("\n")
        )));
    } else if let Some(c) = candidates.into_iter().next() {
        c
    } else {
        return Ok(Some("There is no pending approval right now.".into()));
    };
    if chosen.id.is_empty() {
        return Ok(Some("No pending approval ID found on the current topic.".into()));
    }
    let target_thread = match chosen.thread {
        Some(t) => t,
        None => {
            let conn = lock_db(db)?;
            match db::get_thread(&conn, &chosen.thread_id).map_err(|e| e.to_string())? {
                Some(t) => t,
                None => return Ok(Some("The thread for that pending approval no longer exists.".into())),
            }
        }
    };
    let (approval_id, request_id, expires_at) = (chosen.id, chosen.request_id, chosen.expires_at);

    if let Some(exp) = expires_at {
        let exp_ms = proactive::normalize_epoch_ms(exp, None);
        if exp_ms > 0 && now > exp_ms {
            let conn = lock_db(db)?;
            let _ = db::resolve_pending_decision(
                &conn,
                &tenant.id,
                &target_thread.kageha_session_id,
                "approval",
                &approval_id,
                "expired",
            );
            return Ok(Some(format!(
                "Approval {approval_id} has expired and was not executed."
            )));
        }
    }

    // Revalidate the initiating external channel link IMMEDIATELY before submitting to Kageha.
    if msg.channel_id != "desk" {
        let still_active = {
            let conn = lock_db(db)?;
            match active_link_id {
                Some(lid) => db::is_verified_link_active_by_id(&conn, &tenant.id, lid, db::now_ms())
                    .map_err(|e| e.to_string())?,
                None => false,
            }
        };
        if !still_active {
            return Ok(Some(
                "This channel link was revoked or expired before approval submission; the action was not approved."
                    .into(),
            ));
        }
    }

    let decision = if is_approve { "approve" } else { "deny" };
    kageha
        .submit_approval(&approval_id, decision, Some(&target_thread.kageha_session_id))
        .await?;
    let woken_rid = {
        let conn = lock_db(db)?;
        let _ = db::resolve_pending_decision(
            &conn,
            &tenant.id,
            &target_thread.kageha_session_id,
            "approval",
            &approval_id,
            if is_approve { "approved" } else { "denied" },
        );
        db::update_thread_state(
            &conn,
            &target_thread.id,
            "working",
            None,
            target_thread.last_turn_id.as_deref(),
        )
        .map_err(|e| e.to_string())?;
        let _ = db::touch_thread_owner(&conn, &tenant.id, &target_thread.id, msg.received_at.max(db::now_ms()));
        let woken = if let Some(ref rid) = request_id {
            let now = db::now_ms();
            let exact_wf = format!("approval:{approval_id}");
            let changed = conn.execute(
                "UPDATE inbound_requests
                 SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL,
                     lease_owner=NULL, lease_expires_at=0, lease_generation=lease_generation+1,
                     next_check_at=?1, updated_at=?1
                 WHERE id=?2 AND tenant_id=?3 AND admission_state='waiting'
                   AND (waiting_for=?4 OR (waiting_id=?5 AND (waiting_for LIKE 'approval:%' OR waiting_for='approval')))",
                rusqlite::params![now, rid, tenant.id, exact_wf, approval_id],
            ).unwrap_or(0);
            (changed == 1).then(|| rid.clone())
        } else {
            db::wake_waiting_inbound_request(&conn, &tenant.id, &target_thread.id, "approval", Some(&approval_id), db::now_ms())
                .ok()
                .flatten()
        };
        if let Some(ref rid) = woken {
            let _ = db::set_inbound_reply_target(
                &conn,
                &tenant.id,
                rid,
                &msg.channel_id,
                &msg.provider_account,
                &msg.peer_id,
                ctx.active_link_id,
                db::now_ms(),
            );
        }
        woken
    };
    if let Some(rid) = woken_rid {
        let db_c = db.clone();
        let cfg_c = cfg.clone();
        tokio::spawn(async move {
            let _ = Box::pin(turn_runner::reconcile_request_by_id(&db_c, &cfg_c, &rid)).await;
        });
    }
    Ok(Some(if is_approve {
        "Approved — continuing now.".into()
    } else {
        "Declined — I won't go ahead with that.".into()
    }))
}

async fn choose_thread(
    db: &Db,
    tenant: &Tenant,
    kageha: &KagehaClient,
    msg: &InboundMessage,
    threads: &[ThreadRow],
) -> Result<RouteChoice, String> {
    let new_topic = |text: &str| RouteChoice::New {
        title: summarize_title(text),
        message: text.to_string(),
    };
    // Explicit "new topic: ..." prefix
    if let Some(ControlCommand::NewTopic(Some(prompt))) = parse_control(&msg.text) {
        return Ok(new_topic(&prompt));
    }

    // 1. Quoted reply always binds directly to the quoted message's thread (scoped to same peer)
    if let Some(ref reply_to) = msg.reply_to_external_id {
        let conn = lock_db(db)?;
        if let Some(found) = db::find_thread_by_external_msg(
            &conn,
            &tenant.id,
            &msg.channel_id,
            &msg.peer_id,
            reply_to,
        )
        .map_err(|e| e.to_string())?
        {
            return Ok(RouteChoice::Existing(Box::new(found)));
        }
    }

    // 2. No prior threads -> open a new one cleanly
    if threads.is_empty() {
        return Ok(new_topic(&msg.text));
    }

    // 3. Collect active/waiting candidates. Do NOT blindly hijack a waiting question, approval,
    //    or browser handoff with arbitrary subsequent text — let `/api/decide` disambiguate
    //    whether the owner is answering the pending question or starting a new unrelated task.
    let candidates: Vec<&ThreadRow> = threads
        .iter()
        .filter(|t| matches!(t.state.as_str(), "active" | "working" | "waiting" | "paused"))
        .take(6)
        .collect();

    if candidates.is_empty() {
        return Ok(new_topic(&msg.text));
    }

    // Warm-cache burst window: stay in the active or currently-working same-conversation thread
    // with 0 `/api/decide` calls for recent replies ONLY when no competing recent in-flight/waiting
    // thread exists across channels, and using owner-focus timestamp (`last_owner_at`) so background
    // completions on an older thread never hijack focus. Freshly opened empty "New topic" binds immediately.
    const ACTIVE_BURST_MS: i64 = 10 * 60 * 1000;
    const WARM_CONTEXT_LIMIT: i64 = 120_000;
    let head = candidates[0];
    let recent = |t: &ThreadRow| msg.received_at - t.last_owner_at <= ACTIVE_BURST_MS;
    let since_ms = msg.received_at.saturating_sub(ACTIVE_BURST_MS);
    let competing = threads.iter().any(|t| {
        t.id != head.id && matches!(t.state.as_str(), "working" | "waiting") && recent(t)
    }) || lock_db(db)
        .ok()
        .and_then(|conn| db::has_competing_recent_thread(&conn, &tenant.id, &head.id, since_ms).ok())
        .unwrap_or(false);
    let fresh_new_topic = head.state == "active"
        && head.last_turn_id.is_none()
        && head.title == "New topic"
        && recent(head);
    if fresh_new_topic
        || (!competing
            && matches!(head.state.as_str(), "active" | "working")
            && head.channel_id == msg.channel_id
            && head.peer_id == msg.peer_id
            && recent(head)
            && head.last_context_tokens.unwrap_or(0) < WARM_CONTEXT_LIMIT)
    {
        return Ok(RouteChoice::Existing(Box::new(head.clone())));
    }

    // 5. Model-assisted `/api/decide` topic routing with head+tail last-message context
    //    (questions and calls-to-action live at the end of assistant messages).
    let topic_rows: Vec<Value> = {
        let conn = lock_db(db)?;
        candidates
            .iter()
            .take(4)
            .enumerate()
            .map(|(idx, t)| {
                let sanitize_preview = |s: String, h: usize, tail: usize| {
                    if turn_runner::is_otp_like(&s) {
                        "[verification code redacted]".into()
                    } else {
                        excerpt_head_tail(&s, h, tail)
                    }
                };
                let last_msg: Option<String> = conn
                    .query_row(
                        "SELECT body FROM messages WHERE tenant_id=?1 AND thread_id=?2 ORDER BY created_at DESC LIMIT 1",
                        rusqlite::params![tenant.id, t.id],
                        |r| r.get(0),
                    )
                    .ok()
                    .map(|s: String| sanitize_preview(s, 80, 240));
                let last_user_msg: Option<String> = conn
                    .query_row(
                        "SELECT body FROM messages WHERE tenant_id=?1 AND thread_id=?2 AND direction='in' ORDER BY created_at DESC LIMIT 1",
                        rusqlite::params![tenant.id, t.id],
                        |r| r.get(0),
                    )
                    .ok()
                    .map(|s: String| sanitize_preview(s, 60, 140))
                    .filter(|u| last_msg.as_deref() != Some(u.as_str()));
                let idle_secs = (msg.received_at - t.last_owner_at).max(0) / 1000;
                let idle_mins = idle_secs / 60;
                let mut row = json!({
                    "id": t.id,
                    "is_current_focus": idx == 0,
                    "title": display_title(t),
                    "state": t.state,
                    "waiting_for": t.waiting_for,
                    "idle_secs": idle_secs,
                    "idle_mins": idle_mins,
                    "context_tokens": t.last_context_tokens,
                    "last_message": last_msg,
                });
                if let Some(u) = last_user_msg {
                    row["last_user_message"] = json!(u);
                }
                row
            })
            .collect()
    };

    let schema = json!({
        "type": "object",
        "properties": {
            "action": { "type": "string", "enum": ["continue", "new"] },
            "thread_id": { "type": ["string", "null"] },
            "title": { "type": ["string", "null"] }
        },
        "required": ["action"],
        "additionalProperties": false
    });
    let instructions = "Continue topic 0 (is_current_focus=true) by default for short follow-ups, clarifications, choices, confirmations, and answers — especially when it has a pending question. Choose another topic only when the message clearly references it or answers its pending question, and choose 'new' only for a clearly unrelated task (or an unrelated ask while a topic is paused or waiting on approval/browser handoff).";
    let message_preview: String = msg.text.chars().take(300).collect();
    let input = json!({
        "message": message_preview,
        "has_attachments": !msg.media.is_empty(),
        "topics": topic_rows,
    });

    if let Some(val) = kageha
        .decide("route", instructions, input, schema, &[], 5000)
        .await
        .ok()
        .filter(|r| r.is_ok())
        .and_then(|r| r.value)
    {
        match val["action"].as_str() {
            Some("new") => {
                let title = val["title"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| summarize_title(&msg.text));
                return Ok(RouteChoice::New {
                    title,
                    message: msg.text.clone(),
                });
            }
            Some("continue") => {
                if let Some(tid) = val["thread_id"].as_str() {
                    if let Some(found) = candidates.iter().find(|t| t.id == tid) {
                        return Ok(RouteChoice::Existing(Box::new((*found).clone())));
                    }
                }
            }
            _ => {}
        }
    }

    // Safe fallback if classifier is unavailable: never hijack paused threads or pending
    // approval/browser-handoff waits; otherwise preserve continuity (including active heavy
    // threads and pending `question:` waits) so replies never drop into an empty session.
    let waiting_non_question = candidates[0].state == "waiting"
        && !candidates[0]
            .waiting_for
            .as_deref()
            .is_some_and(|w| w.starts_with("question:"));
    if candidates[0].state == "paused" || waiting_non_question {
        return Ok(new_topic(&msg.text));
    }
    Ok(RouteChoice::Existing(Box::new(candidates[0].clone())))
}

fn excerpt_head_tail(s: &str, head: usize, tail: usize) -> String {
    let chars: Vec<char> = s.trim().chars().collect();
    if chars.len() <= head + tail + 5 {
        return chars.into_iter().collect();
    }
    let h: String = chars[..head].iter().collect();
    let t: String = chars[chars.len() - tail..].iter().collect();
    format!("{h} ... {t}")
}

fn enqueue_gated_chunks(
    conn: &rusqlite::Connection,
    cfg: &Config,
    tenant: &Tenant,
    msg: &InboundMessage,
    meta: (&str, Option<&str>, Option<&str>),
    thread_and_cat: (Option<&str>, MessageCategory),
    chunks: &[String],
) -> Result<(), String> {
    let (provider_account, destination_link_id, dedupe_prefix) = meta;
    let (thread_id, category) = thread_and_cat;
    let now = db::now_ms();
    for (idx, chunk) in chunks.iter().enumerate() {
        let dedupe_key = dedupe_prefix.map(|p| format!("{p}:part:{idx}"));
        outbound_gate::enqueue_gated_with_meta(
            conn,
            &OutboundRequest {
                tenant,
                channel_id: &msg.channel_id,
                peer_id: &msg.peer_id,
                thread_id,
                category,
                dedupe_key: dedupe_key.as_deref(),
                body: chunk,
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: cfg.proactive_cap_per_hour,
            },
            &crate::outbound_gate::DeliveryMeta {
                result_ref: None,
                part_index: idx as i64,
                notification_created_at: None,
                destination_link_id,
                provider_account,
            },
            now,
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn enqueue_reply_with_conn(
    conn: &rusqlite::Connection,
    cfg: &Config,
    tenant: &Tenant,
    msg: &InboundMessage,
    thread_id: Option<&str>,
    dedupe_prefix: Option<&str>,
    text: &str,
) -> Result<(), String> {
    let rendered = renderer::render_for_phone(text);
    let now = db::now_ms();
    if let Some(tid) = thread_id {
        conn.execute(
            "UPDATE threads SET pending_rest=?1, updated_at=?2 WHERE id=?3",
            rusqlite::params![rendered.remainder, now, tid],
        )
        .map_err(|e| e.to_string())?;
    }
    let dest_link_id = (msg.channel_id != "desk")
        .then(|| {
            db::find_active_verified_link(conn, &msg.channel_id, &msg.provider_account, &msg.peer_id, now)
                .ok()
                .flatten()
                .filter(|l| l.tenant_id == tenant.id)
                .map(|l| l.id)
        })
        .flatten();
    enqueue_gated_chunks(
        conn,
        cfg,
        tenant,
        msg,
        (&msg.provider_account, dest_link_id.as_deref(), dedupe_prefix),
        (thread_id, MessageCategory::Reply),
        &rendered.chunks,
    )
}

pub fn summarize_title(text: &str) -> String {
    let cleaned: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let title: String = cleaned.chars().take(48).collect();
    if title.is_empty() {
        "Conversation".into()
    } else {
        title
    }
}

fn display_title(t: &ThreadRow) -> &str {
    if t.title.trim().is_empty() {
        "current topic"
    } else {
        t.title.trim()
    }
}

pub fn format_local_time(millis: i64, timezone: &str) -> String {
    let ts = jiff::Timestamp::from_millisecond(millis).unwrap_or_else(|_| jiff::Timestamp::now());
    let tz = jiff::tz::TimeZone::get(timezone).unwrap_or(jiff::tz::TimeZone::UTC);
    let z = tz.to_datetime(ts);
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02} ({})",
        z.year(),
        z.month(),
        z.day(),
        z.hour(),
        z.minute(),
        timezone
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_deterministic_controls_cleanly() {
        assert_eq!(parse_control("stop"), Some(ControlCommand::Stop));
        assert_eq!(parse_control("Pause"), Some(ControlCommand::Pause));
        assert_eq!(parse_control("resume"), Some(ControlCommand::Resume));
        assert_eq!(
            parse_control("what's running"),
            Some(ControlCommand::Status)
        );
        assert_eq!(parse_control("more"), Some(ControlCommand::More));
        assert_eq!(
            parse_control("new topic: plan Tokyo trip"),
            Some(ControlCommand::NewTopic(Some("plan Tokyo trip".into())))
        );
        assert_eq!(
            parse_control("cancel reminder dentist"),
            Some(ControlCommand::CancelReminder("dentist".into()))
        );
        assert_eq!(
            parse_control("approve"),
            Some(ControlCommand::Approve(None))
        );
        assert_eq!(
            parse_control("verify ABCD-1234"),
            Some(ControlCommand::VerifyLink("ABCD-1234".into()))
        );
        assert_eq!(
            parse_control("/start verify_ABCD-1234"),
            Some(ControlCommand::VerifyLink("ABCD-1234".into()))
        );
        assert_eq!(parse_control("usage"), Some(ControlCommand::Usage));
        assert_eq!(parse_control("book dinner at 7pm"), None);
    }

    fn make_inbound(channel_id: &str, text: &str, received_at: i64) -> InboundMessage {
        InboundMessage {
            tenant_id: "default".into(),
            channel_id: channel_id.into(),
            peer_id: "peer-1".into(),
            text: text.into(),
            external_msg_id: None,
            reply_to_external_id: None,
            media: Vec::new(),
            received_at,
            provider_account: String::new(),
            sender_id: None,
            conversation_kind: "private".into(),
        }
    }

    #[tokio::test]
    async fn decide_payload_truncates_large_message_and_caps_topic_previews() {
        use axum::{extract::State, routing::post, Json, Router};
        use std::sync::Mutex;

        let captured: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_c = captured.clone();
        let mock = Router::new()
            .route(
                "/api/decide",
                post(|State(log): State<Arc<Mutex<Vec<Value>>>>, Json(body): Json<Value>| async move {
                    log.lock().unwrap().push(body);
                    Json(json!({"ok": true, "value": {"action": "new", "title": "Long note"}}))
                }),
            )
            .with_state(captured_c);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let now = db::now_ms();
        let old_ts = now - 20 * 60 * 1000;
        let (tenant, threads) = {
            let conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            let mut list = Vec::new();
            let long_body = format!("Paused here so we resume cleanly. {} Reply 'go with recommended' to proceed.", "m".repeat(450));
            for i in 0..6 {
                let mut t = db::create_thread(&conn, &tenant.id, "linq", "peer-1", &format!("sess_{i}"), &format!("Topic {i}")).unwrap();
                db::record_message(&conn, &tenant.id, &t.id, "linq", None, "out", &long_body, &[], None).unwrap();
                conn.execute("UPDATE threads SET updated_at=?1, last_owner_at=?1 WHERE id=?2", rusqlite::params![old_ts, t.id]).unwrap();
                t.updated_at = old_ts;
                t.last_owner_at = old_ts;
                t.last_context_tokens = Some((i as i64 + 1) * 10_000);
                list.push(t);
            }
            (tenant, list)
        };
        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
        let big_text = "x".repeat(10_240);
        let msg = make_inbound("linq", &big_text, now);
        let choice = choose_thread(&db, &tenant, &kageha, &msg, &threads).await.unwrap();
        match choice {
            RouteChoice::New { message, .. } => assert_eq!(message.len(), 10_240),
            RouteChoice::Existing(_) => panic!("expected RouteChoice::New"),
        }

        let reqs = captured.lock().unwrap().clone();
        assert_eq!(reqs.len(), 1);
        let body = &reqs[0];
        assert!(body.get("models").is_none());
        assert_eq!(body["input"]["message"].as_str().unwrap().chars().count(), 300);
        let topics = body["input"]["topics"].as_array().unwrap();
        assert_eq!(topics.len(), 4);
        for (idx, t) in topics.iter().enumerate() {
            let preview = t["last_message"].as_str().unwrap();
            assert!(preview.chars().count() <= 325);
            assert!(preview.contains("reply 'go with recommended'") || preview.contains("Reply 'go with recommended'"));
            assert_eq!(t["context_tokens"], ((idx as i64) + 1) * 10_000);
            assert_eq!(t["is_current_focus"], idx == 0);
            assert!(t["idle_secs"].as_i64().unwrap() >= 1190);
        }
    }

    #[tokio::test]
    async fn warm_cache_burst_routing_and_waiting_thread_fallback() {
        use axum::{extract::State, http::StatusCode, routing::post, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let decide_calls = Arc::new(AtomicUsize::new(0));
        let decide_calls_c = decide_calls.clone();
        let mock = Router::new()
            .route(
                "/api/decide",
                post(|State(cnt): State<Arc<AtomicUsize>>| async move {
                    cnt.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::INTERNAL_SERVER_ERROR, "decide unavailable")
                }),
            )
            .with_state(decide_calls_c);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let now = db::now_ms();
        let tenant = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap()
        };
        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);

        let base_thread = |id: &str, channel: &str, state: &str, wf: Option<&str>, ctx: Option<i64>| db::ThreadRow {
            id: id.into(),
            tenant_id: tenant.id.clone(),
            channel_id: channel.into(),
            peer_id: "peer-1".into(),
            kageha_session_id: format!("sess_{id}"),
            title: "Topic".into(),
            state: state.into(),
            waiting_for: wf.map(str::to_string),
            last_turn_id: None,
            last_event_seq: 0,
            pending_rest: None,
            updated_at: now - 60_000,
            last_context_tokens: ctx,
            last_owner_at: now - 60_000,
        };

        // 1. Warm-cache burst hits for active, same-channel, recent, even with 45K context (0 /api/decide calls).
        let msg = make_inbound("telegram", "Go with recommended", now);
        let active_ok = base_thread("t_ok", "telegram", "active", None, Some(45_000));
        match choose_thread(&db, &tenant, &kageha, &msg, &[active_ok]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_ok"),
            RouteChoice::New { .. } => panic!("expected warm-cache hit"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 0);

        // 2. Paused thread -> invokes /api/decide; fallback opens new topic (never hijacks paused).
        let paused = base_thread("t_paused", "telegram", "paused", None, Some(5_000));
        assert!(matches!(choose_thread(&db, &tenant, &kageha, &msg, &[paused]).await.unwrap(), RouteChoice::New { .. }));
        assert_eq!(decide_calls.load(Ordering::SeqCst), 1);

        // 3. Cross-channel active thread -> invokes /api/decide; fallback preserves continuity even at 45K.
        let cross_ch = base_thread("t_desk", "desk", "active", None, Some(45_000));
        match choose_thread(&db, &tenant, &kageha, &msg, &[cross_ch]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_desk"),
            RouteChoice::New { .. } => panic!("expected cross-channel continuity on fallback"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 2);

        // 4. Very heavy (>120K) active thread -> invokes /api/decide; fallback STILL preserves continuity.
        let heavy = base_thread("t_heavy", "telegram", "active", None, Some(150_000));
        match choose_thread(&db, &tenant, &kageha, &msg, &[heavy]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_heavy"),
            RouteChoice::New { .. } => panic!("expected continuity on heavy active thread fallback"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 3);

        // 5. Waiting on non-question (approval/handoff) -> invokes /api/decide; fallback opens new topic.
        let wait_handoff = base_thread("t_wait_h", "telegram", "waiting", Some("browser_handoff"), Some(5_000));
        assert!(matches!(choose_thread(&db, &tenant, &kageha, &msg, &[wait_handoff]).await.unwrap(), RouteChoice::New { .. }));
        assert_eq!(decide_calls.load(Ordering::SeqCst), 4);

        // 6. Waiting on pending `question:` -> invokes /api/decide; fallback CONTINUES so answer reaches question.
        let wait_q = base_thread("t_wait_q", "telegram", "waiting", Some("question:q-1"), Some(45_000));
        match choose_thread(&db, &tenant, &kageha, &msg, &[wait_q]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_wait_q"),
            RouteChoice::New { .. } => panic!("expected fallback to continue waiting question thread"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 5);

        // 7. Older idle `active` sibling does NOT break same-channel warm burst (0 /api/decide calls),
        //    whereas a recent `working` or `waiting` sibling DOES trigger `/api/decide`.
        let t_b = base_thread("t_b", "telegram", "active", None, Some(10_000));
        let t_old_idle = base_thread("t_idle", "desk", "active", None, Some(10_000));
        match choose_thread(&db, &tenant, &kageha, &msg, &[t_b.clone(), t_old_idle]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_b"),
            RouteChoice::New { .. } => panic!("older idle active sibling must not break warm burst"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 5);

        let t_a = base_thread("t_a", "desk", "working", None, Some(10_000));
        let _ = choose_thread(&db, &tenant, &kageha, &msg, &[t_b, t_a.clone()]).await.unwrap();
        assert_eq!(decide_calls.load(Ordering::SeqCst), 6);

        let mut fresh = base_thread("t_fresh", "desk", "active", None, None);
        fresh.title = "New topic".into();
        match choose_thread(&db, &tenant, &kageha, &msg, &[fresh, t_a]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_fresh"),
            RouteChoice::New { .. } => panic!("expected fresh New topic to bind directly across channels"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn background_turn_completion_never_steals_owner_focus() {
        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let conn = db.lock().unwrap();
        let tenant = db::ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let t_a = db::create_thread(&conn, &tenant.id, "desk", "owner", "sess_a", "Order bug").unwrap();
        db::touch_thread_owner(&conn, &tenant.id, &t_a.id, 1_000).unwrap();
        let t_b = db::create_thread(&conn, &tenant.id, "desk", "owner", "sess_b", "Month-end report").unwrap();
        db::touch_thread_owner(&conn, &tenant.id, &t_b.id, 2_000).unwrap();
        // Force Thread A's last_owner_at earlier than B's (create_thread used now_ms()).
        conn.execute("UPDATE threads SET last_owner_at=1000 WHERE id=?1", rusqlite::params![t_a.id]).unwrap();
        conn.execute("UPDATE threads SET last_owner_at=2000 WHERE id=?1", rusqlite::params![t_b.id]).unwrap();

        // Thread A finishes a slow background/deferred turn -> bumps updated_at to now_ms() >> 2000!
        db::update_thread_state(&conn, &t_a.id, "active", None, Some("turn_a2")).unwrap();

        let listed = db::list_threads_for_tenant(&conn, &tenant.id, 10).unwrap();
        assert_eq!(listed[0].id, t_b.id, "Background completion on A must NEVER steal focus from owner's newer thread B");
        assert_eq!(listed[1].id, t_a.id);
    }

    #[tokio::test]
    async fn new_topic_finishes_inbound_request_and_cross_channel_question_replies_on_answering_channel() {
        use axum::{routing::{get, post}, Json, Router};
        let mock = Router::new()
            .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess_new_1"})) }))
            .route("/api/sessions/{id}/permissions", post(|| async { Json(json!({"ok": true})) }))
            .route("/api/sessions/{id}/questions/{qid}", post(|| async { Json(json!({"ok": true})) }))
            .route("/api/sessions/{id}/events", get(|| async {
                Json(json!({
                    "events": [{
                        "sequence": 2,
                        "kind": "done",
                        "payload": {"message": "Vendor C is $302.84 CAD all-in."}
                    }],
                    "next_after": 2,
                    "has_more": false,
                    "running": false
                }))
            }))
            .route("/api/sessions/{id}/turns/{tid}", get(|| async {
                Json(json!({"turn_id": "turn_q1", "status": "verified", "assistant_text": "Vendor C is $302.84 CAD all-in.", "final_text": "Vendor C is $302.84 CAD all-in."}))
            }))
            .route("/api/sessions/{id}/status", get(|| async { Json(json!({"running": false})) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let mut cfg = Config::from_env();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.public_url = "http://127.0.0.1:4190".into();
        let cfg = Arc::new(cfg);
        let queues = Arc::new(ChannelQueues::default());
        let now = db::now_ms();

        {
            let conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap();
            // Seed an older thread A and an active verified Telegram link
            db::create_thread(&conn, &tenant.id, "desk", "owner", "sess_old", "Old topic").unwrap();
            conn.execute(
                "INSERT INTO verified_channel_links(id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label, status, verified_at, updated_at, sender_id)
                 VALUES ('lnk_tg_test', ?1, 'owner', 'telegram', '', '991001', 'tg', 'active', ?2, ?2, '991001')",
                rusqlite::params![tenant.id, now],
            ).unwrap();
        }

        // 1. Bare `new topic` on Desk must mark its inbound_request finished (NOT received!) and log on new thread B
        let new_msg = InboundMessage {
            tenant_id: "default".into(),
            channel_id: "desk".into(),
            peer_id: "owner".into(),
            external_msg_id: None,
            reply_to_external_id: None,
            text: "new topic".into(),
            media: vec![],
            received_at: now + 1000,
            provider_account: String::new(),
            sender_id: Some("owner".into()),
            conversation_kind: "private".into(),
        };
        let reply = handle_inbound(db.clone(), cfg.clone(), queues.clone(), new_msg).await.unwrap();
        assert!(reply.contains("Fresh thread ready"));
        let new_tid = {
            let conn = db.lock().unwrap();
            let pending_received: i64 = conn
                .query_row("SELECT COUNT(*) FROM inbound_requests WHERE admission_state='received'", [], |r| r.get(0))
                .unwrap();
            assert_eq!(pending_received, 0, "new topic inbound_request must be finished, not stuck in received");
            let threads = db::list_threads_for_tenant(&conn, "default", 5).unwrap();
            assert_eq!(threads[0].title, "New topic");
            threads[0].id.clone()
        };

        // 2. Seed a waiting Desk question on that thread, then answer it from verified Telegram -> reply MUST route to Telegram!
        {
            let conn = db.lock().unwrap();
            db::update_thread_state(&conn, &new_tid, "waiting", Some("question:q_t48"), Some("turn_q1")).unwrap();
            let orig = db::record_inbound_request_with_meta(
                &conn, "default", "desk", "", "owner", "owner", "private",
                Some("desk_q1"), "need them by friday", &[], None, now + 2000,
            ).unwrap();
            let orig_id = match orig { db::IntakeOutcome::Created(r) => r.id, db::IntakeOutcome::Duplicate(r) => r.id };
            conn.execute(
                "UPDATE inbound_requests SET thread_id=?1, kageha_session_id='sess_new_1', turn_id='turn_q1',
                 admission_state='waiting', waiting_for='question:q_t48', waiting_id='q_t48' WHERE id=?2",
                rusqlite::params![new_tid, orig_id],
            ).unwrap();
        }
        let tg_ans = InboundMessage {
            tenant_id: "default".into(),
            channel_id: "telegram".into(),
            peer_id: "991001".into(),
            external_msg_id: Some("tg_ans_1".into()),
            reply_to_external_id: None,
            text: "ok what will we actually pay all in".into(),
            media: vec![],
            received_at: now + 3000,
            provider_account: String::new(),
            sender_id: Some("991001".into()),
            conversation_kind: "private".into(),
        };
        let resumed = handle_inbound(db.clone(), cfg.clone(), queues.clone(), tg_ans).await.unwrap();
        assert!(resumed.contains("302.84"), "got: {resumed}");
        let conn = db.lock().unwrap();
        let tg_out: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM outbox WHERE channel_id='telegram' AND peer_id='991001' AND body LIKE '%302.84%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tg_out, 1, "Cross-channel question answer from Telegram must deliver resumed reply to Telegram outbox");
        let orig_ch: String = conn
            .query_row("SELECT channel_id FROM inbound_requests WHERE provider_event_id='desk_q1'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(orig_ch, "desk", "Redirecting reply target must NEVER mutate original intake dedupe key");
    }
}
