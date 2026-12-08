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

/// Per-(tenant, channel, peer) serialized FIFO queue preventing concurrent routing races.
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
        let key = format!("{tenant_id}:{channel_id}:{peer_id}");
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
    msg: InboundMessage,
) -> Result<String, String> {
    let lock = queues.lock_for(&msg.tenant_id, &msg.channel_id, &msg.peer_id);
    let _guard = lock.lock().await;

    let tenant = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        db::get_tenant(&conn, &msg.tenant_id)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("Unknown tenant {}", msg.tenant_id))?
    };

    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);
    let threads = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        db::list_threads_for_peer(&conn, &tenant.id, &msg.channel_id, &msg.peer_id, 12)
            .map_err(|e| e.to_string())?
    };

    // 1. Deterministic controls (no model call needed)
    if let Some(cmd) = parse_control(&msg.text) {
        if let Some(reply) =
            execute_control(&db, &cfg, &tenant, &kageha, &msg, &threads, cmd).await?
        {
            record_desk_exchange(&db, &tenant, &msg, threads.first(), &reply);
            enqueue_reply(&db, &cfg, &tenant, &msg, None, &reply)?;
            return Ok(reply);
        }
    }

    // 1b. Natural-language reminder creation ("remind me in 20m to..." or via Kageha /api/decide)
    if looks_like_reminder_ask(&msg.text) {
        if let Some(reply) = try_schedule_nl_reminder(&db, &cfg, &tenant, &kageha, &msg).await? {
            record_desk_exchange(&db, &tenant, &msg, threads.first(), &reply);
            enqueue_reply(&db, &cfg, &tenant, &msg, None, &reply)?;
            return Ok(reply);
        }
    }

    // 2. Choose thread: quoted reply -> active approval/question -> single active or `/api/decide`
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

    {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
        .map_err(|e| e.to_string())?;
        db::update_thread_state(&conn, &thread.id, "working", None, None)
            .map_err(|e| e.to_string())?;
    }

    // 2b. If the chosen thread is waiting on a Kageha `ask_human` question, answer it directly
    // via POST /api/sessions/{sid}/questions/{qid} and resume polling the turn.
    if let Some(qid) = thread
        .waiting_for
        .as_deref()
        .and_then(|w| w.strip_prefix("question:"))
        .filter(|id| !id.is_empty() && *id != "pending")
    {
        let skip = matches!(
            prompt_text.trim().to_ascii_lowercase().as_str(),
            "skip" | "/skip"
        );
        kageha
            .answer_question(
                &thread.kageha_session_id,
                qid,
                if skip { None } else { Some(&prompt_text) },
                skip,
            )
            .await?;
        let outcome = turn_runner::poll_until_settled(
            db.clone(),
            cfg.clone(),
            tenant.clone(),
            kageha,
            thread.clone(),
            thread.last_turn_id.clone(),
            thread.last_event_seq,
        )
        .await?;
        return Ok(outcome);
    }

    // 3. Dispatch turn on Kageha and deliver outcome cleanly
    let outcome = turn_runner::run_turn(
        db.clone(),
        cfg.clone(),
        tenant.clone(),
        kageha,
        thread.clone(),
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

async fn execute_control(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    msg: &InboundMessage,
    threads: &[ThreadRow],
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
                .map(|(_, title, due)| {
                    format!(
                        "• {} — {}",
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
                        Some(w) if !w.is_empty() => format!("• {name} — {w}"),
                        _ => format!("• {name}"),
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
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
            let pattern = format!("%{}%", query.to_lowercase());
            let changed = conn
                .execute(
                    "UPDATE reminders SET status='cancelled'
                     WHERE tenant_id=?1 AND status='pending' AND lower(title) LIKE ?2",
                    rusqlite::params![tenant.id, pattern],
                )
                .map_err(|e| e.to_string())?;
            if changed == 0 {
                Ok(Some(format!("No pending reminder matched \"{query}\".")))
            } else {
                Ok(Some(format!(
                    "Cancelled {changed} reminder(s) matching \"{query}\"."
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
            handle_approval_control(db, cfg, tenant, threads, kageha, true, explicit_id).await
        }
        ControlCommand::Deny(explicit_id) => {
            handle_approval_control(db, cfg, tenant, threads, kageha, false, explicit_id).await
        }
    }
}

async fn handle_approval_control(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    threads: &[ThreadRow],
    kageha: &KagehaClient,
    is_approve: bool,
    explicit_id: Option<String>,
) -> Result<Option<String>, String> {
    let focused = threads.first();
    let Some(t) = threads
        .iter()
        .find(|t| {
            t.waiting_for
                .as_deref()
                .map(|w| w.starts_with("approval:"))
                .unwrap_or(false)
        })
        .or(focused)
    else {
        return Ok(Some("There is no pending approval right now.".into()));
    };
    let approval_id = explicit_id.or_else(|| {
        t.waiting_for
            .as_deref()
            .and_then(|w| w.strip_prefix("approval:"))
            .map(str::to_string)
    });
    let Some(id) = approval_id else {
        return Ok(Some(
            "No pending approval ID found on the current topic.".into(),
        ));
    };
    let decision = if is_approve { "approve" } else { "deny" };
    kageha
        .submit_approval(&id, decision, Some(&t.kageha_session_id))
        .await?;
    {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        db::update_thread_state(&conn, &t.id, "working", None, t.last_turn_id.as_deref())
            .map_err(|e| e.to_string())?;
    }
    // Resume polling in background so the post-approval final reply is delivered cleanly
    let db_c = db.clone();
    let cfg_c = Arc::new(cfg.clone());
    let tenant_c = tenant.clone();
    let kageha_c = kageha.clone();
    let thread_c = t.clone();
    tokio::spawn(async move {
        let _ = turn_runner::poll_until_settled(
            db_c,
            cfg_c,
            tenant_c,
            kageha_c,
            thread_c.clone(),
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

    // 1. Quoted reply always binds directly to the quoted message's thread
    if let Some(ref reply_to) = msg.reply_to_external_id {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        if let Some(found) =
            db::find_thread_by_external_msg(&conn, &tenant.id, &msg.channel_id, reply_to)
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

    // 3. Focused waiting question/approval binding (only when no unquoted attachment tries to hijack it)
    let waiting: Vec<&ThreadRow> = threads
        .iter()
        .filter(|t| t.state == "waiting" && t.waiting_for.is_some())
        .collect();
    if waiting.len() == 1 && msg.media.is_empty() {
        let target = waiting[0];
        // 5-second clock-skew tolerance so a message sent before the question arrived isn't misbound
        if msg.received_at + 5_000 >= target.updated_at {
            return Ok(RouteChoice::Existing(Box::new(target.clone())));
        }
    }

    // 4. Single active/recent thread -> keep it simple unless classifier is useful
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

    // Fast path: a single recently active thread (< 10 min) continues directly without an extra
    // `/api/decide` round-trip (avoids unnecessary multi-second latency on back-and-forth chats).
    if candidates.len() == 1 {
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

    // Safe fallback if classifier is unavailable: continue most recent active topic
    Ok(RouteChoice::Existing(Box::new(candidates[0].clone())))
}

pub fn enqueue_reply(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    msg: &InboundMessage,
    thread_id: Option<&str>,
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
    for chunk in &rendered.chunks {
        outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant,
                channel_id: &msg.channel_id,
                peer_id: &msg.peer_id,
                thread_id,
                category: MessageCategory::Reply,
                dedupe_key: None,
                body: chunk,
                media: &[],
                source_due_at: None,
                proactive_cap_per_hour: cfg.proactive_cap_per_hour,
            },
            now,
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub fn looks_like_reminder_ask(text: &str) -> bool {
    let lower = text.trim().to_lowercase();
    lower.starts_with("remind me ")
        || lower.starts_with("set a reminder ")
        || lower.starts_with("set reminder ")
        || lower.starts_with("ping me in ")
}

/// Fast deterministic parser for relative reminders like "remind me in 20 minutes to call Alex".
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
