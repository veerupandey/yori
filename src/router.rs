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
#[derive(Default)]
pub struct ChannelQueues {
    locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
}

impl ChannelQueues {
    pub fn lock_for(
        &self,
        tenant_id: &str,
        channel_id: &str,
        peer_id: &str,
    ) -> Arc<AsyncMutex<()>> {
        let key = format!("peer:{tenant_id}:{channel_id}:{peer_id}");
        let mut map = self.locks.lock().unwrap();
        map.entry(key)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    pub fn session_lock(&self, tenant_id: &str, session_id: &str) -> Arc<AsyncMutex<()>> {
        let key = format!("sess:{tenant_id}:{session_id}");
        let mut map = self.locks.lock().unwrap();
        map.entry(key)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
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
    if let Some(id) = trimmed
        .strip_prefix("approve ")
        .or_else(|| trimmed.strip_prefix("Approve "))
    {
        let id = id.trim();
        if !id.is_empty() && !id.contains(' ') {
            return Some(ControlCommand::Approve(Some(id.to_string())));
        }
    }
    if let Some(id) = trimmed
        .strip_prefix("deny ")
        .or_else(|| trimmed.strip_prefix("Deny "))
    {
        let id = id.trim();
        if !id.is_empty() && !id.contains(' ') {
            return Some(ControlCommand::Deny(Some(id.to_string())));
        }
    }
    if let Some(code) = trimmed
        .strip_prefix("verify ")
        .or_else(|| trimmed.strip_prefix("Verify "))
        .or_else(|| trimmed.strip_prefix("/verify "))
    {
        let code = code.trim();
        if !code.is_empty() && !code.contains(' ') {
            return Some(ControlCommand::VerifyLink(code.to_string()));
        }
    }
    None
}

#[derive(Debug, Clone)]
pub enum RouteChoice {
    Existing(Box<ThreadRow>),
    New { title: String, message: String },
}

pub async fn handle_inbound(
    db: Db,
    cfg: Arc<Config>,
    queues: Arc<ChannelQueues>,
    mut msg: InboundMessage,
) -> Result<String, String> {
    let intake = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
            return Ok(String::new());
        }
        db::IntakeOutcome::Created(req) => {
            handle_durable_inbound(db, cfg, queues, req, msg).await
        }
    }
}

pub async fn handle_durable_inbound(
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
            let is_group_peer = req.conversation_kind != "private"
                || msg.conversation_kind != "private"
                || msg.peer_id.starts_with('-')
                || msg.peer_id.contains("@g.us");
            let conv_kind = if is_group_peer { "group" } else { "private" };
            let verify_res = {
                let mut conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                crate::auth::verify_channel_link_from_channel(
                    &mut conn,
                    &cfg.auth_secret,
                    &msg.channel_id,
                    &req.provider_account,
                    &msg.peer_id,
                    conv_kind,
                    &code,
                    &format!("{}:{}", msg.channel_id, msg.peer_id),
                )
            };
            let (reply, result_status, resolved_tenant_id, link_id_opt) = match verify_res {
                Ok(link) => {
                    // Bind the verified sender_id from the channel adapter onto the verified link!
                    let actual_sender = msg
                        .sender_id
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .or_else(|| (!req.sender_id.is_empty()).then_some(req.sender_id.as_str()))
                        .unwrap_or(&msg.peer_id);
                    if let Ok(conn) = db.lock() {
                        let _ = conn.execute(
                            "UPDATE verified_channel_links SET sender_id=?1 WHERE id=?2",
                            rusqlite::params![actual_sender, link.id],
                        );
                    }
                    (
                        format!(
                            "Verified! This {} conversation is now linked to your Yori assistant (link {}).",
                            link.channel_id, link.id
                        ),
                        "verified",
                        link.tenant_id,
                        Some(link.id),
                    )
                }
                Err(err) => (
                    format!("Could not verify this channel: {err}"),
                    "rejected",
                    msg.tenant_id.clone(),
                    None,
                ),
            };
            let tenant_for_reply = {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                db::get_tenant(&conn, &resolved_tenant_id)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("Unknown tenant {resolved_tenant_id}"))?
            };
            {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET tenant_id=?1, admission_state='finished', result_status=?2, result_summary=?3,
                         lease_owner=NULL, lease_expires_at=0, updated_at=?4
                     WHERE id=?5",
                    rusqlite::params![
                        tenant_for_reply.id,
                        result_status,
                        reply,
                        db::now_ms(),
                        req.id
                    ],
                );
            }
            let dedupe = format!("verify:{}:{}", tenant_for_reply.id, req.id);
            enqueue_verify_reply_deduped(
                &db,
                &cfg,
                &tenant_for_reply,
                &msg,
                &req.provider_account,
                link_id_opt.as_deref(),
                Some(&dedupe),
                &reply,
            )?;
            return Ok(reply);
        }

        // Resolve verified owner binding BEFORE tenant/thread selection so shared numbers/bots
        // route cleanly and unverified/revoked/group senders NEVER access owner commands, history, or Kageha.
        let now = db::now_ms();
        let (effective_tenant_id, is_verified_owner, active_link_id) = {
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
            if msg.channel_id == "desk" {
                (msg.tenant_id.clone(), true, None)
            } else {
                let is_group = req.conversation_kind != "private"
                    || msg.conversation_kind != "private"
                    || msg.peer_id.starts_with('-')
                    || msg.peer_id.contains("@g.us");
                if is_group {
                    let reply = "Group conversations cannot control your personal assistant. Message me directly in a verified private chat.".to_string();
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET admission_state='rejected', result_status='rejected', result_summary=?1,
                             lease_owner=NULL, lease_expires_at=0, updated_at=?2
                         WHERE id=?3",
                        rusqlite::params![reply, now, req.id],
                    );
                    return Ok(reply);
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
                    let actual_sender = msg
                        .sender_id
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .or_else(|| (!req.sender_id.is_empty()).then_some(req.sender_id.as_str()));
                    if !link.sender_id.is_empty()
                        && actual_sender.is_some_and(|s| !s.eq_ignore_ascii_case(&link.sender_id))
                    {
                        let reply = "Sender identity does not match the verified owner for this conversation.".to_string();
                        let _ = conn.execute(
                            "UPDATE inbound_requests
                             SET admission_state='rejected', result_status='rejected', result_summary=?1,
                                 lease_owner=NULL, lease_expires_at=0, updated_at=?2
                             WHERE id=?3",
                            rusqlite::params![reply, now, req.id],
                        );
                        return Ok(reply);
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
                        "This channel link was revoked or expired. Generate a fresh verification code in Owner Desk and reply `verify <code>` here to reconnect.".to_string()
                    } else {
                        "This channel is not verified yet. Generate a verification code in Owner Desk and reply `verify <code>` here to link it.".to_string()
                    };
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET admission_state='rejected', result_status='rejected', result_summary=?1,
                             lease_owner=NULL, lease_expires_at=0, updated_at=?2
                         WHERE id=?3",
                        rusqlite::params![reply, now, req.id],
                    );
                    return Ok(reply);
                }
            }
        };

        let tenant = {
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
            db::get_tenant(&conn, &effective_tenant_id)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("Unknown tenant {effective_tenant_id}"))?
        };
        if tenant.status != "active" {
            let reply = "This assistant environment is currently paused or torn down.".to_string();
            if let Ok(conn) = db.lock() {
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET admission_state='rejected', result_status='rejected', result_summary=?1,
                         lease_owner=NULL, lease_expires_at=0, updated_at=?2
                     WHERE id=?3",
                    rusqlite::params![reply, now, req.id],
                );
            }
            return Ok(reply);
        }

        let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
        // Verified owners carry responsibilities across all their verified channels.
        let threads = {
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
            db::list_threads_for_tenant(&conn, &tenant.id, 16).map_err(|e| e.to_string())?
        };

        // 1. Deterministic controls (no model call needed)
        if let Some(cmd) = parse_control(&msg.text) {
            if let Some(reply) = execute_control(
                &db,
                &cfg,
                &tenant,
                &kageha,
                &msg,
                &threads,
                is_verified_owner,
                active_link_id.as_deref(),
                cmd,
            )
            .await?
            {
                {
                    let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
                    let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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

        {
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
            let local_msg_id = db::record_message(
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
            .map_err(|e| e.to_string())?;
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
    if let Some(qid) = answer_question_id {
        let skip = matches!(
            prompt_text.trim().to_ascii_lowercase().as_str(),
            "skip" | "/skip"
        );
        kageha
            .answer_question(
                &thread.kageha_session_id,
                &qid,
                if skip { None } else { Some(&prompt_text) },
                skip,
            )
            .await?;
        let lease = {
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
            db::claim_inbound_request_lease(&conn, &req.id, "inline-question", 240_000, db::now_ms())
                .ok()
                .flatten()
                .map(|r| turn_runner::RequestLease {
                    request_id: r.id,
                    lease_generation: r.lease_generation,
                })
        };
        let outcome = turn_runner::poll_until_settled(
            db.clone(),
            cfg.clone(),
            tenant.clone(),
            kageha,
            thread.clone(),
            lease,
            thread.last_turn_id.clone(),
            thread.last_event_seq,
        )
        .await?;
        return Ok(outcome);
    }

    // 3. Serialize admission per Kageha session while dispatching durable turn
    let _sess_lock = queues.session_lock(&tenant.id, &thread.kageha_session_id);
    let _sess_guard = _sess_lock.lock().await;
    let outcome = turn_runner::run_durable_turn(
        db.clone(),
        cfg.clone(),
        tenant.clone(),
        kageha,
        thread.clone(),
        req,
        prompt_text,
        msg.media.clone(),
    )
    .await?;

    Ok(outcome)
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

#[allow(clippy::too_many_arguments)]
async fn execute_control(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    msg: &InboundMessage,
    threads: &[ThreadRow],
    is_verified_owner: bool,
    active_link_id: Option<&str>,
    cmd: ControlCommand,
) -> Result<Option<String>, String> {
    let focused = threads.first();
    match cmd {
        ControlCommand::Stop => {
            let Some(t) = focused else {
                return Ok(Some("Nothing is running right now.".into()));
            };
            let _ = kageha.cancel_chat(&t.kageha_session_id).await;
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
            let Some(t) = focused else {
                return Ok(Some("No additional text queued.".into()));
            };
            let rest = t.pending_rest.clone();
            let Some(remainder) = rest.filter(|s| !s.is_empty()) else {
                return Ok(Some("That was everything — no more text pending.".into()));
            };
            let rendered = renderer::render_for_phone(&remainder);
            {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
                let items = v["jobs"]
                    .as_array()
                    .or_else(|| v["schedules"].as_array())
                    .or_else(|| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                for s in items.iter().take(20) {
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
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
                let items = v["jobs"]
                    .as_array()
                    .or_else(|| v["schedules"].as_array())
                    .or_else(|| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                for s in items {
                    if !s["active"].as_bool().unwrap_or(true) {
                        continue;
                    }
                    let id = s["id"].as_str().unwrap_or("");
                    let name = s["name"]
                        .as_str()
                        .or_else(|| s["instruction"].as_str())
                        .unwrap_or(id);
                    if id == trimmed_q || name.to_lowercase().contains(&lower_q) {
                        kageha_matches.push((id.to_string(), name.to_string()));
                    }
                }
            }

            // Exact ID match always takes precedence and is unambiguous.
            if let Some((id, title)) = local_matches.iter().find(|(id, _)| id == trimmed_q) {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                conn.execute(
                    "UPDATE reminders SET status='cancelled' WHERE tenant_id=?1 AND id=?2",
                    rusqlite::params![tenant.id, id],
                )
                .map_err(|e| e.to_string())?;
                return Ok(Some(format!(
                    "Cancelled legacy local reminder \"{title}\" ({id})."
                )));
            }
            if let Some((id, name)) = kageha_matches.iter().find(|(id, _)| id == trimmed_q) {
                kageha.delete_schedule(id).await?;
                return Ok(Some(format!(
                    "Cancelled Kageha schedule \"{name}\" ({id})."
                )));
            }

            let total = local_matches.len() + kageha_matches.len();
            if total == 0 {
                return Ok(Some(format!("No pending reminder matched \"{query}\".")));
            }
            if total > 1 {
                let mut opts = Vec::new();
                for (id, title) in &local_matches {
                    opts.push(format!("• [local] {id}: {title}"));
                }
                for (id, name) in &kageha_matches {
                    opts.push(format!("• [kageha] {id}: {name}"));
                }
                return Ok(Some(format!(
                    "Multiple reminders matched \"{query}\" — reply with `cancel reminder <id>` so I cancel the exact one:\n{}",
                    opts.join("\n")
                )));
            }

            if let Some((id, title)) = local_matches.first() {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                conn.execute(
                    "UPDATE reminders SET status='cancelled' WHERE tenant_id=?1 AND id=?2",
                    rusqlite::params![tenant.id, id],
                )
                .map_err(|e| e.to_string())?;
                Ok(Some(format!(
                    "Cancelled legacy local reminder \"{title}\" ({id})."
                )))
            } else {
                let (id, name) = &kageha_matches[0];
                kageha.delete_schedule(id).await?;
                Ok(Some(format!(
                    "Cancelled Kageha schedule \"{name}\" ({id})."
                )))
            }
        }
        ControlCommand::ListSchedules => match kageha.list_schedules().await {
            Ok(v) => {
                let items = v["jobs"]
                    .as_array()
                    .or_else(|| v["schedules"].as_array())
                    .or_else(|| v.as_array())
                    .cloned()
                    .unwrap_or_default();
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
        ControlCommand::Approve(explicit_id) => {
            handle_approval_control(
                db,
                cfg,
                tenant,
                msg,
                threads,
                is_verified_owner,
                active_link_id,
                kageha,
                true,
                explicit_id,
            )
            .await
        }
        ControlCommand::Deny(explicit_id) => {
            handle_approval_control(
                db,
                cfg,
                tenant,
                msg,
                threads,
                is_verified_owner,
                active_link_id,
                kageha,
                false,
                explicit_id,
            )
            .await
        }
        ControlCommand::VerifyLink(_) => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_approval_control(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    msg: &InboundMessage,
    threads: &[ThreadRow],
    is_verified_owner: bool,
    active_link_id: Option<&str>,
    kageha: &KagehaClient,
    is_approve: bool,
    explicit_id: Option<String>,
) -> Result<Option<String>, String> {
    let now = db::now_ms();
    let pending_list = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
    // Explicit "new topic: ..." prefix
    if let Some(ControlCommand::NewTopic(Some(prompt))) = parse_control(&msg.text) {
        return Ok(RouteChoice::New {
            title: summarize_title(&prompt),
            message: prompt,
        });
    }

    // 1. Quoted reply always binds directly to the quoted message's thread (scoped to same peer)
    if let Some(ref reply_to) = msg.reply_to_external_id {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
        return Ok(RouteChoice::New {
            title: summarize_title(&msg.text),
            message: msg.text.clone(),
        });
    }

    // 3. Collect active/waiting candidates. Do NOT blindly hijack a waiting question, approval,
    //    or browser handoff with arbitrary subsequent text — let `/api/decide` disambiguate
    //    whether the owner is answering the pending question or starting a new unrelated task.
    let candidates: Vec<&ThreadRow> = threads
        .iter()
        .filter(|t| {
            matches!(
                t.state.as_str(),
                "active" | "working" | "waiting" | "paused"
            )
        })
        .take(6)
        .collect();

    if candidates.is_empty() {
        return Ok(RouteChoice::New {
            title: summarize_title(&msg.text),
            message: msg.text.clone(),
        });
    }

    // Fast path: a single recently active non-waiting thread (< 10 min) continues directly without an extra
    // `/api/decide` round-trip (avoids unnecessary multi-second latency on back-and-forth chats).
    if candidates.len() == 1 && candidates[0].state != "waiting" {
        let recent_window_ms = 10 * 60 * 1000;
        if msg.received_at.saturating_sub(candidates[0].updated_at) <= recent_window_ms {
            return Ok(RouteChoice::Existing(Box::new(candidates[0].clone())));
        }
    }

    // 5. Model-assisted `/api/decide` topic routing with configured `channel_models` fallback
    let topic_rows: Vec<Value> = candidates
        .iter()
        .map(|t| {
            json!({
                "id": t.id,
                "title": display_title(t),
                "state": t.state,
                "waiting_for": t.waiting_for,
            })
        })
        .collect();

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
    let instructions = "Decide if the owner's new message continues one of the existing topics or starts a new unrelated topic. Prefer continuing an active/waiting topic when the message is a follow-up, answer, or refinement. Start a new topic when the subject clearly shifts.";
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
        return Ok(RouteChoice::New {
            title: summarize_title(&msg.text),
            message: msg.text.clone(),
        });
    }
    Ok(RouteChoice::Existing(Box::new(candidates[0].clone())))
}

#[allow(dead_code)]
pub fn enqueue_reply(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    msg: &InboundMessage,
    thread_id: Option<&str>,
    text: &str,
) -> Result<(), String> {
    enqueue_reply_deduped(db, cfg, tenant, msg, thread_id, None, text)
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
    let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
    if let Some(tid) = thread_id {
        conn.execute(
            "UPDATE threads SET pending_rest=?1, updated_at=?2 WHERE id=?3",
            rusqlite::params![rendered.remainder, db::now_ms(), tid],
        )
        .map_err(|e| e.to_string())?;
    }
    let now = db::now_ms();
    let dest_link_id = if msg.channel_id == "desk" {
        None
    } else {
        db::find_active_verified_link(
            &conn,
            &msg.channel_id,
            &msg.provider_account,
            &msg.peer_id,
            now,
        )
        .ok()
        .flatten()
        .filter(|l| l.tenant_id == tenant.id)
        .map(|l| l.id)
    };
    for (idx, chunk) in rendered.chunks.iter().enumerate() {
        let dedupe_key = dedupe_prefix.map(|p| format!("{p}:part:{idx}"));
        outbound_gate::enqueue_gated_with_meta(
            &conn,
            &OutboundRequest {
                tenant,
                channel_id: &msg.channel_id,
                peer_id: &msg.peer_id,
                thread_id,
                category: MessageCategory::Reply,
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
                destination_link_id: dest_link_id.as_deref(),
                provider_account: &msg.provider_account,
            },
            now,
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn enqueue_verify_reply_deduped(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    msg: &InboundMessage,
    provider_account: &str,
    destination_link_id: Option<&str>,
    dedupe_prefix: Option<&str>,
    text: &str,
) -> Result<(), String> {
    let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
    let now = db::now_ms();
    let dedupe_key = dedupe_prefix.map(|p| format!("{p}:part:0"));
    outbound_gate::enqueue_gated_with_meta(
        &conn,
        &OutboundRequest {
            tenant,
            channel_id: &msg.channel_id,
            peer_id: &msg.peer_id,
            thread_id: None,
            category: MessageCategory::VerifyReply,
            dedupe_key: dedupe_key.as_deref(),
            body: text,
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        },
        &crate::outbound_gate::DeliveryMeta {
            result_ref: None,
            part_index: 0,
            notification_created_at: None,
            destination_link_id,
            provider_account,
        },
        now,
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

#[allow(dead_code)]
pub fn looks_like_reminder_ask(text: &str) -> bool {
    let lower = text.trim().to_lowercase();
    lower.starts_with("remind me ")
        || lower.starts_with("set a reminder ")
        || lower.starts_with("set reminder ")
        || lower.starts_with("ping me in ")
}

/// Fast deterministic parser for relative reminders like "remind me in 20 minutes to call Alex".
#[allow(dead_code)]
pub fn parse_relative_reminder(text: &str, now_millis: i64) -> Option<(String, i64)> {
    let trimmed = text.trim();
    let lower = trimmed.to_lowercase();
    let rest_offset = [
        "remind me in ",
        "ping me in ",
        "set a reminder in ",
        "set reminder in ",
    ]
    .iter()
    .find_map(|p| lower.starts_with(p).then_some(p.len()))?;
    let rest = trimmed[rest_offset..].trim();
    let mut parts = rest.split_whitespace();
    let qty_raw = parts.next()?;
    let (qty, unit, consumed_tokens) = if let Some(num) = qty_raw.strip_suffix('m') {
        (num.parse::<i64>().ok()?, "m", 1)
    } else if let Some(num) = qty_raw.strip_suffix('h') {
        (num.parse::<i64>().ok()?, "h", 1)
    } else if let Some(num) = qty_raw.strip_suffix('d') {
        (num.parse::<i64>().ok()?, "d", 1)
    } else {
        let num = qty_raw.parse::<i64>().ok()?;
        let u = parts.next()?;
        (num, u, 2)
    };
    if qty <= 0 || qty > 365 * 24 {
        return None;
    }
    let unit_ms: i64 = match unit
        .to_lowercase()
        .trim_end_matches(|c: char| !c.is_ascii_alphabetic())
    {
        "m" | "min" | "mins" | "minute" | "minutes" => 60_000,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000,
        "d" | "day" | "days" => 86_400_000,
        _ => return None,
    };
    let remaining: Vec<&str> = rest.split_whitespace().skip(consumed_tokens).collect();
    let mut title = remaining.join(" ");
    for lead in ["to ", "about ", "that ", "- ", ": "] {
        if title.to_lowercase().starts_with(lead) {
            title = title[lead.len()..].trim().to_string();
            break;
        }
    }
    if title.is_empty() {
        return None;
    }
    Some((title, now_millis + qty * unit_ms))
}

#[allow(dead_code)]
async fn try_schedule_nl_reminder(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    msg: &InboundMessage,
) -> Result<Option<String>, String> {
    let now = db::now_ms();
    let parsed = if let Some(rel) = parse_relative_reminder(&msg.text, now) {
        Some(rel)
    } else {
        let schema = json!({
            "type": "object",
            "properties": {
                "is_reminder": { "type": "boolean" },
                "title": { "type": ["string", "null"] },
                "due_iso": { "type": ["string", "null"] }
            },
            "required": ["is_reminder"],
            "additionalProperties": false
        });
        let instructions = "Extract a one-time reminder from the owner's message. Compute `due_iso` as an exact RFC3339 timestamp with offset or Z using the owner's timezone and current_local_time. Set is_reminder=false if no specific time can be determined.";
        let input = json!({
            "message": msg.text,
            "timezone": tenant.timezone,
            "current_local_time": format_local_time(now, &tenant.timezone),
            "current_utc_ms": now,
        });
        match kageha
            .decide(
                "remind",
                instructions,
                input,
                schema,
                &cfg.channel_models,
                4000,
            )
            .await
        {
            Ok(resp) if resp.is_ok() => resp.value.and_then(|v| {
                if v["is_reminder"] != true {
                    return None;
                }
                let title = v["title"].as_str()?.trim().to_string();
                let due_iso = v["due_iso"].as_str()?.trim();
                let ts = due_iso.parse::<jiff::Timestamp>().ok()?;
                if title.is_empty() || ts.as_millisecond() <= now - 60_000 {
                    return None;
                }
                Some((title, ts.as_millisecond()))
            }),
            _ => None,
        }
    };

    let Some((title, due_at)) = parsed else {
        return Ok(None);
    };
    let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
    proactive::create_reminder(
        &conn,
        &tenant.id,
        &msg.channel_id,
        &msg.peer_id,
        None,
        &title,
        due_at,
    )
    .map_err(|e| e.to_string())?;
    Ok(Some(format!(
        "Reminder set: \"{title}\" for {}.",
        format_local_time(due_at, &tenant.timezone)
    )))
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
        assert_eq!(parse_control("book dinner at 7pm"), None);
    }

    #[test]
    fn parses_relative_nl_reminders() {
        let now = 1_700_000_000_000i64;
        assert_eq!(
            parse_relative_reminder("remind me in 20m to call Alex", now),
            Some(("call Alex".into(), now + 20 * 60_000))
        );
        assert_eq!(
            parse_relative_reminder("Remind me in 2 hours about flight check-in", now),
            Some(("flight check-in".into(), now + 2 * 3_600_000))
        );
        assert_eq!(
            parse_relative_reminder("ping me in 1 day to pay rent", now),
            Some(("pay rent".into(), now + 86_400_000))
        );
        assert_eq!(
            parse_relative_reminder("remind me in 0m to nothing", now),
            None
        );
        assert_eq!(parse_relative_reminder("remind me in 20m", now), None);
    }
}
