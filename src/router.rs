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

/// Per-(tenant, channel, peer) routing lock (released before Kageha polling)
/// plus per-(tenant, session) submission lock so concurrent writes to one Kageha
/// session serialize cleanly without blocking controls or unrelated tasks.
fn kageha_schedule_items(v: &Value) -> Vec<Value> {
    v["jobs"]
        .as_array()
        .or_else(|| v["schedules"].as_array())
        .or_else(|| v.as_array())
        .cloned()
        .unwrap_or_default()
}

fn cancel_local_reminder_row(db: &Db, tenant_id: &str, id: &str, title: &str) -> Result<Option<String>, String> {
    let conn = lock_db(db)?;
    conn.execute(
        "UPDATE reminders SET status='cancelled' WHERE tenant_id=?1 AND id=?2",
        rusqlite::params![tenant_id, id],
    )
    .map_err(|e| e.to_string())?;
    Ok(Some(format!("Cancelled legacy local reminder \"{title}\" ({id}).")))
}

fn lock_db(db: &Db) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, String> {
    db.lock().map_err(|_| "db poisoned".to_string())
}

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
        _ => {}
    }

    for prefix in ["/new ", "new topic:", "new topic "] {
        if lower.starts_with(prefix) {
            let rest = trimmed[prefix.len()..].trim();
            return Some(ControlCommand::NewTopic(
                (!rest.is_empty()).then(|| rest.to_string()),
            ));
        }
    }
    for prefix in ["cancel reminder ", "delete reminder ", "remove reminder "] {
        if lower.starts_with(prefix) {
            let query = trimmed[prefix.len()..].trim();
            if !query.is_empty() {
                return Some(ControlCommand::CancelReminder(query.to_string()));
            }
        }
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

fn single_arg_after(trimmed: &str, lower: &str, prefixes: &[&str]) -> Option<String> {
    for prefix in prefixes {
        if lower.starts_with(prefix) {
            let arg = trimmed[prefix.len()..].trim();
            if !arg.is_empty() && !arg.contains(' ') {
                return Some(arg.to_string());
            }
        }
    }
    None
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
    cfg: &'a Config,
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
            if let Some(summary) = existing.result_summary.filter(|s| !s.is_empty()) {
                return Ok(summary);
            }
            Ok(String::new())
        }
        db::IntakeOutcome::Created(req) => {
            handle_durable_inbound(db, cfg, queues, req, msg).await
        }
    }
}

fn reject_inbound(conn: &rusqlite::Connection, req_id: &str, reply: &str, now: i64) -> String {
    let _ = conn.execute(
        "UPDATE inbound_requests
         SET admission_state='rejected', result_status='rejected', result_summary=?1,
             lease_owner=NULL, lease_expires_at=0, updated_at=?2
         WHERE id=?3",
        rusqlite::params![reply, now, req_id],
    );
    reply.to_string()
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
    let res = handle_durable_inbound_leased(db.clone(), cfg, queues, req, msg).await;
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
) -> Result<String, String> {
    // Hold the per-peer lock ONLY during fast control handling and thread routing,
    // then release it before Kageha polling so stop/pause/approve and unrelated tasks stay fast.
    let (tenant, kageha, thread, prompt_text, answer_question_id) = {
        let peer_lock = queues.lock_for(&msg.tenant_id, &msg.channel_id, &msg.peer_id);
        let _guard = peer_lock.lock().await;

        // 0. Channel verification challenge (`verify <code>`) must be processed directly from
        //    the actual private channel before any owner-scoped history or command access.
        if let Some(ControlCommand::VerifyLink(code)) = parse_control(&msg.text) {
            let conv_kind = if is_group_peer(&req, &msg) { "group" } else { "private" };
            let actual_sender = effective_sender(&req, &msg);
            let verify_res = {
                let mut conn = lock_db(&db)?;
                crate::auth::verify_channel_link_from_channel_with_sender(
                    &mut conn,
                    &cfg.auth_secret,
                    &msg.channel_id,
                    &req.provider_account,
                    &msg.peer_id,
                    actual_sender,
                    conv_kind,
                    &code,
                    &format!("{}:{}", msg.channel_id, msg.peer_id),
                )
            };
            let (reply, result_status, resolved_tenant_id, link_id_opt) = match verify_res {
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
            let tenant_for_reply = {
                let conn = lock_db(&db)?;
                db::get_tenant(&conn, &resolved_tenant_id)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("Unknown tenant {resolved_tenant_id}"))?
            };
            {
                let conn = lock_db(&db)?;
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET tenant_id=?1, admission_state='finished', result_status=?2, result_summary=?3,
                         lease_owner=NULL, lease_expires_at=0, updated_at=?4
                     WHERE id=?5",
                    rusqlite::params![tenant_for_reply.id, result_status, reply, db::now_ms(), req.id],
                );
            }
            let dedupe = format!("verify:{}:{}", tenant_for_reply.id, req.id);
            enqueue_gated_parts(
                &db, &cfg, &tenant_for_reply, &msg, None, MessageCategory::VerifyReply,
                &req.provider_account, link_id_opt.as_deref(), Some(&dedupe), std::slice::from_ref(&reply),
            )?;
            return Ok(reply);
        }

        // Resolve verified owner binding BEFORE tenant/thread selection so shared numbers/bots
        // route cleanly and unverified/revoked/group senders NEVER access owner commands, history, or Kageha.
        let now = db::now_ms();
        let (effective_tenant_id, is_verified_owner, active_link_id) = {
            let conn = lock_db(&db)?;
            if msg.channel_id == "desk" {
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
                    &conn,
                    &msg.channel_id,
                    &req.provider_account,
                    &msg.peer_id,
                    now,
                )
                .map_err(|e| e.to_string())?
                {
                    // Enforce authenticated sender identity against the verified link's bound sender_id!
                    let actual_sender = effective_sender(&req, &msg);
                    if !link.sender_id.is_empty()
                        && actual_sender.is_some_and(|s| !s.eq_ignore_ascii_case(&link.sender_id))
                    {
                        return Ok(reject_inbound(
                            &conn,
                            &req.id,
                            "Sender identity does not match the verified owner for this conversation.",
                            now,
                        ));
                    }
                    // Pin `origin_link_id` & authoritative tenant onto the durable inbound request so
                    // in-flight turns NEVER transfer to a replacement link if this link is revoked mid-turn!
                    let _ = conn.execute(
                        "UPDATE inbound_requests SET tenant_id=?1, origin_link_id=COALESCE(origin_link_id, ?2), updated_at=?3 WHERE id=?4",
                        rusqlite::params![link.tenant_id, link.id, now, req.id],
                    );
                    (link.tenant_id, true, Some(link.id))
                } else {
                    let was_revoked = db::is_channel_peer_revoked_or_expired(
                        &conn,
                        &msg.tenant_id,
                        &msg.channel_id,
                        &req.provider_account,
                        &msg.peer_id,
                        now,
                    )
                    .unwrap_or(false);
                    let reply = if was_revoked {
                        "This channel link was revoked or expired. Generate a fresh verification code in Owner Desk and reply `verify <code>` here to reconnect."
                    } else {
                        "This channel is not verified yet. Generate a verification code in Owner Desk and reply `verify <code>` here to link it."
                    };
                    return Ok(reject_inbound(&conn, &req.id, reply, now));
                }
            }
        };

        let tenant = {
            let conn = lock_db(&db)?;
            db::get_tenant(&conn, &effective_tenant_id)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("Unknown tenant {effective_tenant_id}"))?
        };
        if tenant.status != "active" {
            let reply = "This assistant environment is currently paused or torn down.";
            if let Ok(conn) = db.lock() {
                return Ok(reject_inbound(&conn, &req.id, reply, now));
            }
            return Ok(reply.to_string());
        }

        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
        // Verified owners carry responsibilities across all their verified channels.
        let threads = {
            let conn = lock_db(&db)?;
            db::list_threads_for_tenant(&conn, &tenant.id, 16).map_err(|e| e.to_string())?
        };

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
                {
                    let conn = lock_db(&db)?;
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET admission_state='finished', result_status='verified', result_summary=?1,
                             lease_owner=NULL, lease_expires_at=0, updated_at=?2
                         WHERE id=?3",
                        rusqlite::params![reply, db::now_ms(), req.id],
                    );
                }
                record_desk_exchange(&db, &tenant, &msg, threads.first(), &reply);
                let dedupe = format!("ctrl:{}:{}", tenant.id, req.id);
                enqueue_reply_deduped(&db, &cfg, &tenant, &msg, None, Some(&dedupe), &reply)?;
                return Ok(reply);
            }
        }

        // Natural requests (including conditional reminders) flow intact to Kageha so the
        // agent retains full Yohaku-style autonomy without brittle regex interception.

        // 2. Choose thread: quoted reply -> active question -> single recent or `/api/decide`
        let (thread, prompt_text) =
            match choose_thread(&db, &cfg, &tenant, &kageha, &msg, &threads).await? {
                RouteChoice::Existing(t) => (*t, msg.text.clone()),
                RouteChoice::New { title, message } => {
                    let session_id = kageha.create_session(None).await?;
                    let _ = kageha
                        .set_session_permissions(&session_id, &tenant.autonomy)
                        .await;
                    let conn = lock_db(&db)?;
                    let created = db::create_thread(
                        &conn,
                        &tenant.id,
                        &msg.channel_id,
                        &msg.peer_id,
                        &session_id,
                        &title,
                    )
                    .map_err(|e| e.to_string())?;
                    (created, message)
                }
            };

        let answer_question_id = thread
            .waiting_for
            .as_deref()
            .and_then(|w| w.strip_prefix("question:"))
            .filter(|id| !id.is_empty() && *id != "pending")
            .map(str::to_string);

        let local_msg_id = if let Some(existing_id) = req
            .local_message_id
            .as_deref()
            .filter(|s| !s.is_empty())
        {
            existing_id.to_string()
        } else {
            let conn = lock_db(&db)?;
            db::record_message(
                &conn,
                &tenant.id,
                &thread.id,
                &msg.channel_id,
                msg.external_msg_id.as_deref(),
                "in",
                &prompt_text,
                &msg.media,
                msg.reply_to_external_id.as_deref(),
            )
            .map_err(|e| e.to_string())?
        };
        {
            let conn = lock_db(&db)?;
            let _ = conn.execute(
                "UPDATE inbound_requests
                 SET local_message_id=?1, thread_id=?2, kageha_session_id=?3,
                     admission_state='routing', updated_at=?4
                 WHERE id=?5",
                rusqlite::params![
                    local_msg_id,
                    thread.id,
                    thread.kageha_session_id,
                    db::now_ms(),
                    req.id
                ],
            );
            db::update_thread_state(&conn, &thread.id, "working", None, None)
                .map_err(|e| e.to_string())?;
        }

        (tenant, kageha, thread, prompt_text, answer_question_id)
    };

    // 2b. If the chosen thread is waiting on a Kageha `ask_human` question, answer it directly
    // via POST /api/sessions/{sid}/questions/{qid} and resume polling the turn.
    let reset_working = |db: &Db, tid: &str| {
        if let Ok(conn) = db.lock() {
            let _ = db::update_thread_state(&conn, tid, "active", None, None);
        }
    };
    if let Some(qid) = answer_question_id {
        let skip = matches!(
            prompt_text.trim().to_ascii_lowercase().as_str(),
            "skip" | "/skip"
        );
        if let Err(e) = kageha
            .answer_question(
                &thread.kageha_session_id,
                &qid,
                if skip { None } else { Some(&prompt_text) },
                skip,
            )
            .await
        {
            reset_working(&db, &thread.id);
            return Err(e);
        }
        let lease = {
            let conn = lock_db(&db)?;
            let _ = db::resolve_pending_decision(
                &conn,
                &tenant.id,
                &thread.kageha_session_id,
                "question",
                &qid,
                "resolved",
            );
            let _ = conn.execute(
                "UPDATE inbound_requests
                 SET admission_state='accepted', turn_id=COALESCE(?1, turn_id),
                     last_event_seq=MAX(last_event_seq, ?2), updated_at=?3
                 WHERE id=?4",
                rusqlite::params![
                    thread.last_turn_id.as_deref(),
                    thread.last_event_seq,
                    db::now_ms(),
                    req.id
                ],
            );
            db::claim_inbound_request_lease(&conn, &req.id, "inline", 240_000, db::now_ms())
                .ok()
                .flatten()
                .map(|r| turn_runner::RequestLease {
                    request_id: r.id,
                    lease_generation: r.lease_generation,
                })
        };
        let res = turn_runner::poll_until_settled(
            db.clone(),
            cfg.clone(),
            tenant.clone(),
            kageha,
            thread.clone(),
            lease,
            thread.last_turn_id.clone(),
            thread.last_event_seq,
        )
        .await;
        if res.is_err() {
            reset_working(&db, &thread.id);
        }
        return res;
    }

    // 3. Serialize admission per Kageha session while dispatching durable turn
    let _sess_lock = queues.session_lock(&tenant.id, &thread.kageha_session_id);
    let _sess_guard = _sess_lock.lock().await;
    let res = turn_runner::run_durable_turn(
        db.clone(),
        cfg.clone(),
        tenant.clone(),
        kageha,
        thread.clone(),
        req,
        prompt_text,
        msg.media.clone(),
    )
    .await;
    if res.is_err() {
        reset_working(&db, &thread.id);
    }
    res
}

fn record_desk_exchange(
    db: &Db,
    tenant: &Tenant,
    msg: &InboundMessage,
    existing_thread: Option<&ThreadRow>,
    reply: &str,
) {
    if msg.channel_id != "desk" {
        return;
    }
    if let Ok(conn) = db.lock() {
        let tid = match existing_thread {
            Some(t) => t.id.clone(),
            None => match db::ensure_desk_system_thread(&conn, &tenant.id) {
                Ok(id) => id,
                Err(_) => return,
            },
        };
        let _ = db::record_message(
            &conn,
            &tenant.id,
            &tid,
            "desk",
            None,
            "in",
            &msg.text,
            &[],
            None,
        );
        let _ = db::record_message(
            &conn,
            &tenant.id,
            &tid,
            "desk",
            None,
            "out",
            reply,
            &[],
            None,
        );
    }
}

async fn execute_control(ctx: &ControlCtx<'_>, cmd: ControlCommand) -> Result<Option<String>, String> {
    let ControlCtx { db, tenant, kageha, msg, threads, .. } = *ctx;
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
            let Some(t) = focused else {
                return Ok(if is_continue {
                    None
                } else {
                    Some("No additional text queued.".into())
                });
            };
            let rest = t.pending_rest.clone();
            let Some(remainder) = rest.filter(|s| !s.is_empty()) else {
                return Ok(if is_continue {
                    None
                } else {
                    Some("That was everything — no more text pending.".into())
                });
            };
            let rendered = renderer::render_for_phone(&remainder);
            {
                let conn = lock_db(db)?;
                conn.execute(
                    "UPDATE threads SET pending_rest=?1, updated_at=?2 WHERE id=?3",
                    rusqlite::params![rendered.remainder, db::now_ms(), t.id],
                )
                .map_err(|e| e.to_string())?;
            }
            Ok(Some(rendered.chunks.join("\n\n")))
        }
        ControlCommand::NewTopic(None) => {
            let session_id = kageha.create_session(None).await?;
            let _ = kageha
                .set_session_permissions(&session_id, &tenant.autonomy)
                .await;
            let conn = lock_db(db)?;
            db::create_thread(
                &conn,
                &tenant.id,
                &msg.channel_id,
                &msg.peer_id,
                &session_id,
                "New topic",
            )
            .map_err(|e| e.to_string())?;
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

            if let Some((id, title)) = local_matches.iter().find(|(id, _)| id == trimmed_q) {
                return cancel_local_reminder_row(db, &tenant.id, id, title);
            }
            if let Some((id, name)) = kageha_matches.iter().find(|(id, _)| id == trimmed_q) {
                kageha.delete_schedule(id).await?;
                return Ok(Some(format!("Cancelled Kageha schedule \"{name}\" ({id}).")));
            }

            let total = local_matches.len() + kageha_matches.len();
            if total == 0 {
                return Ok(Some(format!("No pending reminder matched \"{query}\".")));
            }
            if total > 1 {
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

            if let Some((id, title)) = local_matches.first() {
                cancel_local_reminder_row(db, &tenant.id, id, title)
            } else {
                let (id, name) = &kageha_matches[0];
                kageha.delete_schedule(id).await?;
                Ok(Some(format!("Cancelled Kageha schedule \"{name}\" ({id}).")))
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
                .map_err(|e| e.to_string())?
        } else {
            db::list_pending_decisions_for_peer(
                &conn,
                &tenant.id,
                &msg.channel_id,
                &msg.peer_id,
                Some("approval"),
            )
            .map_err(|e| e.to_string())?
        }
    };

    // Resolve the single verified pending approval (strict binding; never guess when >1 pending).
    let (target_thread, approval_id, request_id, expires_at) = if !pending_list.is_empty() {
        let chosen = if let Some(ref eid) = explicit_id {
            match pending_list.iter().find(|d| d.decision_id == *eid) {
                Some(d) => d.clone(),
                None => {
                    return Ok(Some(format!(
                        "No pending approval matched ID \"{eid}\"."
                    )));
                }
            }
        } else if pending_list.len() > 1 {
            let lines: Vec<String> = pending_list
                .iter()
                .map(|d| format!("• {} — {}", d.decision_id, d.detail))
                .collect();
            return Ok(Some(format!(
                "You have {} pending approvals — reply with `approve <id>` or `deny <id>` so I apply it to the right one:\n{}",
                pending_list.len(),
                lines.join("\n")
            )));
        } else {
            pending_list[0].clone()
        };

        let thread = {
            let conn = lock_db(db)?;
            db::get_thread(&conn, &chosen.thread_id)
                .map_err(|e| e.to_string())?
        };
        let Some(thread) = thread else {
            return Ok(Some("The thread for that pending approval no longer exists.".into()));
        };
        (thread, chosen.decision_id, chosen.request_id, chosen.expires_at)
    } else {
        // Legacy fallback for threads created before `pending_decisions` existed.
        let legacy_waiting: Vec<&ThreadRow> = threads
            .iter()
            .filter(|t| {
                t.waiting_for
                    .as_deref()
                    .map(|w| w.starts_with("approval:"))
                    .unwrap_or(false)
            })
            .collect();
        if explicit_id.is_none() && legacy_waiting.len() > 1 {
            let lines: Vec<String> = legacy_waiting
                .iter()
                .filter_map(|t| {
                    t.waiting_for
                        .as_deref()
                        .and_then(|w| w.strip_prefix("approval:"))
                        .map(|id| format!("• {id} — {}", display_title(t)))
                })
                .collect();
            return Ok(Some(format!(
                "You have multiple pending approvals — reply with `approve <id>` or `deny <id>`:\n{}",
                lines.join("\n")
            )));
        }
        let target = if let Some(ref eid) = explicit_id {
            let needle = format!("approval:{eid}");
            let matched = legacy_waiting
                .into_iter()
                .find(|t| t.waiting_for.as_deref() == Some(needle.as_str()));
            if matched.is_none() {
                return Ok(Some(format!(
                    "No pending approval matched ID \"{eid}\"."
                )));
            }
            matched
        } else {
            legacy_waiting.first().copied()
        };
        let Some(t) = target else {
            return Ok(Some("There is no pending approval right now.".into()));
        };
        let id = explicit_id.or_else(|| {
            t.waiting_for
                .as_deref()
                .and_then(|w| w.strip_prefix("approval:"))
                .map(str::to_string)
        });
        let Some(id) = id else {
            return Ok(Some(
                "No pending approval ID found on the current topic.".into(),
            ));
        };
        (t.clone(), id, None, None)
    };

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
    {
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
        if let Some(ref rid) = request_id {
            let _ = conn.execute(
                "UPDATE inbound_requests
                 SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL,
                     lease_owner=NULL, lease_expires_at=0, next_check_at=?1, updated_at=?1
                 WHERE id=?2",
                rusqlite::params![db::now_ms(), rid],
            );
        }
    }

    // Kick off immediate polling while durable `inbound_requests` guarantees recovery across restarts.
    let db_c = db.clone();
    let cfg_c = Arc::new(cfg.clone());
    let tenant_c = tenant.clone();
    let kageha_c = kageha.clone();
    let thread_c = target_thread.clone();
    let rid_c = request_id.clone();
    tokio::spawn(async move {
        let lease = rid_c.and_then(|rid| {
            db_c.lock().ok().and_then(|conn| {
                db::claim_inbound_request_lease(&conn, &rid, "post-approval", 240_000, db::now_ms())
                    .ok()
                    .flatten()
                    .map(|r| turn_runner::RequestLease {
                        request_id: r.id,
                        lease_generation: r.lease_generation,
                    })
            })
        });
        let _ = turn_runner::poll_until_settled(
            db_c,
            cfg_c,
            tenant_c,
            kageha_c,
            thread_c.clone(),
            lease,
            thread_c.last_turn_id.clone(),
            thread_c.last_event_seq,
        )
        .await;
    });
    Ok(Some(if is_approve {
        "Approved — continuing now.".into()
    } else {
        "Declined — I won't go ahead with that.".into()
    }))
}

async fn choose_thread(
    db: &Db,
    cfg: &Config,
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

    // Warm-cache burst window: stay in the most recent active thread with zero `/api/decide`
    // call when idle < 30 min and not `working`/`waiting`. When idle >= 30 min (cache cold)
    // or busy (`working`/`waiting`), use `/api/decide` with recent message context so follow-ups
    // stay continuous while unrelated tasks rotate cleanly or run in parallel.
    const ACTIVE_BURST_MS: i64 = 30 * 60 * 1000;
    if !matches!(candidates[0].state.as_str(), "waiting" | "working")
        && msg.received_at.saturating_sub(candidates[0].updated_at) <= ACTIVE_BURST_MS
    {
        return Ok(RouteChoice::Existing(Box::new(candidates[0].clone())));
    }

    // 5. Model-assisted `/api/decide` topic routing with last-message context
    let topic_rows: Vec<Value> = {
        let conn = lock_db(db)?;
        candidates
            .iter()
            .map(|t| {
                let last_msg: Option<String> = conn
                    .query_row(
                        "SELECT body FROM messages WHERE thread_id=?1 ORDER BY created_at DESC LIMIT 1",
                        rusqlite::params![t.id],
                        |r| r.get(0),
                    )
                    .ok()
                    .map(|s: String| s.chars().take(160).collect());
                let idle_mins = msg.received_at.saturating_sub(t.updated_at) / 60_000;
                json!({
                    "id": t.id,
                    "title": display_title(t),
                    "state": t.state,
                    "waiting_for": t.waiting_for,
                    "idle_mins": idle_mins,
                    "last_message": last_msg,
                })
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
    let instructions = "Decide whether the new message continues an existing topic or starts a fresh topic. Continue an existing topic if it is a follow-up, answer, retry, or refinement. Start a new topic when the subject shifts—especially if the prior topic is idle (>=30m) or currently working/waiting so unrelated work runs cleanly in parallel without bloating context.";
    let input = json!({
        "message": msg.text,
        "has_attachments": !msg.media.is_empty(),
        "topics": topic_rows,
    });

    if let Ok(resp) = kageha
        .decide(
            "route",
            instructions,
            input,
            schema,
            &cfg.channel_models,
            3000,
        )
        .await
    {
        if resp.is_ok() {
            if let Some(val) = resp.value {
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
        }
    }

    // Safe fallback if classifier is unavailable: never blindly hijack ANY waiting thread
    // (question, approval, or browser handoff) with unquoted text — open a fresh topic so the
    // waiting task stays intact and recoverable via quoted reply or explicit control.
    if candidates[0].state == "waiting" {
        return Ok(new_topic(&msg.text));
    }
    Ok(RouteChoice::Existing(Box::new(candidates[0].clone())))
}

#[allow(clippy::too_many_arguments)]
fn enqueue_gated_parts(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    msg: &InboundMessage,
    thread_id: Option<&str>,
    category: MessageCategory,
    provider_account: &str,
    destination_link_id: Option<&str>,
    dedupe_prefix: Option<&str>,
    chunks: &[String],
) -> Result<(), String> {
    let conn = lock_db(db)?;
    let now = db::now_ms();
    for (idx, chunk) in chunks.iter().enumerate() {
        let dedupe_key = dedupe_prefix.map(|p| format!("{p}:part:{idx}"));
        outbound_gate::enqueue_gated_with_meta(
            &conn,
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

pub fn enqueue_reply_deduped(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    msg: &InboundMessage,
    thread_id: Option<&str>,
    dedupe_prefix: Option<&str>,
    text: &str,
) -> Result<(), String> {
    let rendered = renderer::render_for_phone(text);
    let dest_link_id = {
        let conn = lock_db(db)?;
        let now = db::now_ms();
        if let Some(tid) = thread_id {
            conn.execute(
                "UPDATE threads SET pending_rest=?1, updated_at=?2 WHERE id=?3",
                rusqlite::params![rendered.remainder, now, tid],
            )
            .map_err(|e| e.to_string())?;
        }
        (msg.channel_id != "desk")
            .then(|| {
                db::find_active_verified_link(&conn, &msg.channel_id, &msg.provider_account, &msg.peer_id, now)
                    .ok()
                    .flatten()
                    .filter(|l| l.tenant_id == tenant.id)
                    .map(|l| l.id)
            })
            .flatten()
    };
    enqueue_gated_parts(
        db, cfg, tenant, msg, thread_id, MessageCategory::Reply,
        &msg.provider_account, dest_link_id.as_deref(), dedupe_prefix, &rendered.chunks,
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
        assert_eq!(parse_control("book dinner at 7pm"), None);
    }
}
