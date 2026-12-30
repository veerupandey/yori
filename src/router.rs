use crate::channels::InboundMessage;
use crate::config::Config;
use crate::db::{self, Db, Tenant, ThreadRow};
use crate::kageha::{ApprovalOutcome, ApprovalSubmission, KagehaClient};
use crate::outbound_gate::{self, DeliveryMeta, MessageCategory};
use crate::proactive;
use crate::renderer;
use crate::turn_runner;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LivePlanStep { pub title: String, pub status: String }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LivePlan {
    pub thread_id: String, pub session_id: String, pub turn_id: String, pub revision: i64,
    #[serde(skip_serializing_if = "Option::is_none")] pub focus: Option<String>,
    pub done: usize, pub total: usize, pub steps: Vec<LivePlanStep>,
    #[serde(skip_serializing_if = "Option::is_none")] pub updated_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")] pub finished_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActiveStaffWorker {
    pub id: String,
    pub title: String,
    pub state: String,
    pub read_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_tool: Option<String>,
    pub elapsed_s: u64,
    pub can_cancel: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

type StaffWorkerMap = HashMap<(String, String), Vec<ActiveStaffWorker>>;

/// Per-(tenant, channel, peer) routing lock (released before Kageha polling),
/// per-(tenant, session) submission lock, ephemeral live-plan & staff caches, and SSE event sender.
#[derive(Default)]
pub struct ChannelQueues {
    locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    events: OnceLock<tokio::sync::broadcast::Sender<crate::api::DeskEvent>>,
    live_plans: Mutex<HashMap<(String, String), LivePlan>>,
    staff_state: Mutex<(StaffWorkerMap, u64)>,
}

impl ChannelQueues {
    fn get_or_create(&self, key: String) -> Arc<AsyncMutex<()>> {
        let mut map = self.locks.lock().unwrap();
        if map.len() >= 64 {
            // Reclaim idle lock entries with no active holders to keep Hub memory bounded.
            map.retain(|_, v| Arc::strong_count(v) > 1);
        }
        map.entry(key).or_insert_with(|| Arc::new(AsyncMutex::new(()))).clone()
    }
    pub fn lock_for(&self, tenant_id: &str, channel_id: &str, peer_id: &str) -> Arc<AsyncMutex<()>> {
        self.get_or_create(format!("peer:{tenant_id}:{channel_id}:{peer_id}"))
    }
    pub fn session_lock(&self, tenant_id: &str, session_id: &str) -> Arc<AsyncMutex<()>> {
        self.get_or_create(format!("sess:{tenant_id}:{session_id}"))
    }
    pub fn attach_events(&self, tx: tokio::sync::broadcast::Sender<crate::api::DeskEvent>) { let _ = self.events.set(tx); }
    pub fn emit_event(&self, ev: crate::api::DeskEvent) {
        if crate::api::SSE_EVENT_ALLOWLIST.contains(&ev.kind) {
            if let Some(tx) = self.events.get() { let _ = tx.send(ev); }
        }
    }
    pub fn notify(&self, tenant_id: &str, kind: &'static str) { self.emit_event(crate::api::DeskEvent::simple(tenant_id, kind)); }

    pub fn update_live_plan(&self, tenant_id: &str, plan: LivePlan) -> bool {
        let key = (tenant_id.to_string(), plan.thread_id.clone());
        let mut map = self.live_plans.lock().unwrap();
        if let Some(ex) = map.get(&key) {
            let same_turn = ex.turn_id == plan.turn_id || ex.turn_id.is_empty() || plan.turn_id.is_empty();
            if same_turn && plan.revision <= ex.revision { return false; }
        }
        let payload = json!(plan);
        map.insert(key, plan);
        drop(map);
        self.emit_event(crate::api::DeskEvent::with_json(tenant_id, "task_plan", &payload));
        true
    }

    pub fn clear_live_plan(&self, tenant_id: &str, thread_id: &str) {
        if self.live_plans.lock().unwrap().remove(&(tenant_id.to_string(), thread_id.to_string())).is_some() {
            self.emit_event(crate::api::DeskEvent::with_json(tenant_id, "task_plan", &json!({ "thread_id": thread_id, "cleared": true })));
        }
        self.clear_staff_workers(tenant_id, thread_id);
    }

    pub fn clear_live_plans_for_tenant(&self, tenant_id: &str) {
        let cleared: Vec<String> = {
            let mut map = self.live_plans.lock().unwrap();
            let keys: Vec<_> = map.keys().filter(|(t, _)| t == tenant_id).cloned().collect();
            keys.into_iter().filter_map(|k| map.remove(&k).map(|_| k.1)).collect()
        };
        for tid in cleared {
            self.emit_event(crate::api::DeskEvent::with_json(tenant_id, "task_plan", &json!({ "thread_id": tid, "cleared": true })));
        }
        self.clear_staff_workers_for_tenant(tenant_id);
    }

    pub fn live_plans_for_tenant(&self, tenant_id: &str) -> HashMap<String, LivePlan> {
        self.live_plans.lock().unwrap().iter().filter(|((t, _), _)| t == tenant_id).map(|((_, tid), p)| (tid.clone(), p.clone())).collect()
    }

    fn emit_staff_event(&self, tenant_id: &str, thread_id: &str, workers: &[ActiveStaffWorker], gen: u64) {
        self.emit_event(crate::api::DeskEvent::with_json(
            tenant_id, "staff_workers", &json!({ "thread_id": thread_id, "workers": workers, "gen": gen }),
        ));
    }

    pub fn update_staff_workers(&self, tenant_id: &str, thread_id: &str, workers: Vec<ActiveStaffWorker>) {
        let key = (tenant_id.to_string(), thread_id.to_string());
        let mut guard = self.staff_state.lock().unwrap();
        let (map, gen) = &mut *guard;
        let changed = if workers.is_empty() {
            map.remove(&key).is_some()
        } else if map.get(&key) == Some(&workers) {
            false
        } else {
            map.insert(key, workers.clone());
            true
        };
        if !changed { return; }
        *gen += 1;
        let next_gen = *gen;
        self.emit_staff_event(tenant_id, thread_id, &workers, next_gen);
    }

    pub fn clear_staff_workers(&self, tenant_id: &str, thread_id: &str) {
        self.update_staff_workers(tenant_id, thread_id, Vec::new());
    }

    pub fn clear_staff_workers_for_tenant(&self, tenant_id: &str) {
        let mut guard = self.staff_state.lock().unwrap();
        let (map, gen) = &mut *guard;
        let keys: Vec<_> = map.keys().filter(|(t, _)| t == tenant_id).cloned().collect();
        for k in keys {
            if map.remove(&k).is_some() {
                *gen += 1;
                self.emit_staff_event(tenant_id, &k.1, &[], *gen);
            }
        }
    }

    pub fn staff_snapshot_for_tenant(&self, tenant_id: &str) -> (HashMap<String, Vec<ActiveStaffWorker>>, u64) {
        let guard = self.staff_state.lock().unwrap();
        let workers = guard.0.iter()
            .filter(|((t, _), _)| t == tenant_id)
            .map(|((_, tid), w)| (tid.clone(), w.clone()))
            .collect();
        (workers, guard.1)
    }

    pub fn staff_workers_for_tenant(&self, tenant_id: &str) -> HashMap<String, Vec<ActiveStaffWorker>> {
        self.staff_snapshot_for_tenant(tenant_id).0
    }

    pub fn staff_workers_for_thread(&self, tenant_id: &str, thread_id: &str) -> Vec<ActiveStaffWorker> {
        self.staff_state.lock().unwrap().0.get(&(tenant_id.to_string(), thread_id.to_string())).cloned().unwrap_or_default()
    }

    pub fn emit_steering(&self, tenant_id: &str, thread_id: &str, request_id: &str, state: &str) {
        self.emit_event(crate::api::DeskEvent::with_json(
            tenant_id, "steering", &json!({ "thread_id": thread_id, "request_id": request_id, "state": state }),
        ));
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
    Search(String),
    Undo,
    DeskLink,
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
        "/new" | "new topic" | "fresh topic" | "start fresh" => return Some(ControlCommand::NewTopic(None)),
        "reminders" | "list reminders" | "/reminders" => return Some(ControlCommand::ListReminders),
        "schedules" | "list schedules" | "/schedules" => return Some(ControlCommand::ListSchedules),
        "approve" | "yes approve" => return Some(ControlCommand::Approve(None)),
        "deny" | "reject" => return Some(ControlCommand::Deny(None)),
        "undo" | "/undo" => return Some(ControlCommand::Undo),
        "usage" | "/usage" | "cost" | "/cost" => return Some(ControlCommand::Usage),
        "desk" | "/desk" | "open desk" | "desk link" => return Some(ControlCommand::DeskLink),
        "/handoff" | "/handoff browser" | "handoff browser" | "handoff browser to me"
        | "hand off browser" | "hand off browser to me" | "take over browser" => {
            return Some(ControlCommand::Handoff)
        }
        _ => {}
    }

    if let Some(rest) = strip_prefix_ci(trimmed, &lower, &["/new ", "new topic:", "new topic "]) {
        return Some(ControlCommand::NewTopic((!rest.is_empty()).then(|| rest.to_string())));
    }
    if let Some(q) = strip_prefix_ci(trimmed, &lower, &["cancel reminder ", "delete reminder ", "remove reminder "])
        .filter(|q| !q.is_empty())
    {
        return Some(ControlCommand::CancelReminder(q.to_string()));
    }
    if let Some(id) = single_arg_after(trimmed, &lower, &["approve "]) {
        return Some(ControlCommand::Approve(Some(id)));
    }
    if let Some(id) = single_arg_after(trimmed, &lower, &["deny "]) {
        return Some(ControlCommand::Deny(Some(id)));
    }
    if let Some(q) = strip_prefix_ci(trimmed, &lower, &["search ", "/search "])
        .filter(|q| !q.is_empty())
    {
        return Some(ControlCommand::Search(q.to_string()));
    }
    single_arg_after(trimmed, &lower, &["verify ", "/verify ", "/start verify_"]).map(ControlCommand::VerifyLink)
}

#[derive(Debug, Clone)]
pub enum RouteChoice {
    Existing(Box<ThreadRow>),
    New { title: String, message: String },
    BrowserHandoff { thread_id: Option<String> },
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

fn is_owner_forwarded(req: &db::InboundRequestRow, msg: &InboundMessage) -> bool {
    (crate::channels::is_untrusted_kind(&req.conversation_kind)
        || crate::channels::is_untrusted_kind(&msg.conversation_kind))
        && !matches!(req.conversation_kind.as_str(), "group" | "spoof")
        && !matches!(msg.conversation_kind.as_str(), "group" | "spoof")
}

fn is_rejected_conversation(req: &db::InboundRequestRow, msg: &InboundMessage) -> bool {
    let allowed = |k: &str| k == "private" || crate::channels::is_untrusted_kind(k);
    !allowed(&req.conversation_kind)
        || !allowed(&msg.conversation_kind)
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
    queues: &'a Arc<ChannelQueues>,
    cfg: &'a Arc<Config>,
    tenant: &'a Tenant,
    kageha: &'a KagehaClient,
    msg: &'a InboundMessage,
    threads: &'a [ThreadRow],
    active_link_id: Option<&'a str>,
}

#[cfg(test)]
pub async fn handle_inbound(
    db: Db,
    cfg: Arc<Config>,
    queues: Arc<ChannelQueues>,
    mut msg: InboundMessage,
) -> Result<String, String> {
    let req = {
        let conn = lock_db(&db)?;
        if msg.channel_id != "desk" {
            if let Some(link) = db::find_active_verified_link(
                &conn, &msg.channel_id, &msg.provider_account, &msg.peer_id, db::now_ms(),
            ).map_err(|e| e.to_string())? {
                msg.tenant_id = link.tenant_id;
            }
        }
        match crate::api::record_inbound(&conn, &msg).map_err(|e| e.to_string())? {
            db::IntakeOutcome::Duplicate(row) => return Ok(row.result_summary.unwrap_or_default()),
            db::IntakeOutcome::Created(row) => claim_inline(&conn, &row.id)?,
        }
    };
    run_inline(db, cfg, queues, req, msg).await
}

fn claim_inline(conn: &rusqlite::Connection, id: &str) -> Result<Option<db::InboundRequestRow>, String> {
    db::claim_inbound_request_lease(conn, id, "inline", turn_runner::LEASE_TTL_MS, db::now_ms())
        .map_err(|e| e.to_string())
}

fn finish_inbound(
    conn: &rusqlite::Connection, req: &db::InboundRequestRow, tenant_id: Option<&str>,
    admission_state: &str, result_status: &str, summary: &str, now: i64,
) -> Result<(), String> {
    let changed = conn.execute(
        "UPDATE inbound_requests
         SET tenant_id=COALESCE(?1, tenant_id), admission_state=?2, result_status=?3,
             result_summary=?4, lease_owner=NULL, lease_expires_at=0, updated_at=?5
         WHERE id=?6 AND lease_generation=?7 AND admission_state!='cancelled'",
        rusqlite::params![tenant_id, admission_state, result_status, summary, now, req.id, req.lease_generation],
    ).map_err(|e| e.to_string())?;
    if changed != 1 { return Err("Inbound request lease lost".into()); }
    Ok(())
}

async fn create_kageha_session(tenant: &Tenant, kageha: &KagehaClient) -> Result<String, String> {
    let session_id = kageha.create_session(None).await?;
    let autonomy = turn_runner::normalized_autonomy(&tenant.autonomy);
    if let Err(err) = kageha.set_session_permissions(&session_id, autonomy).await {
        if autonomy != "full" {
            return Err(format!(
                "Could not enforce your {autonomy} permission mode in Kageha ({err}); refusing to start session with broader permissions."
            ));
        }
    }
    Ok(session_id)
}

async fn open_new_thread(
    db: &Db,
    tenant: &Tenant,
    kageha: &KagehaClient,
    msg: &InboundMessage,
    title: &str,
) -> Result<ThreadRow, String> {
    let session_id = create_kageha_session(tenant, kageha).await?;
    let conn = lock_db(db)?;
    let thread = db::create_thread(
        &conn, &tenant.id, &msg.channel_id, &msg.peer_id, &session_id, title,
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
    let claimed = claim_inline(&*lock_db(&db)?, &req.id)?;
    run_inline(db, cfg, queues, claimed, msg).await
}

async fn run_inline(
    db: Db, cfg: Arc<Config>, queues: Arc<ChannelQueues>, claimed: Option<db::InboundRequestRow>, msg: InboundMessage,
) -> Result<String, String> {
    let Some(req) = claimed else { return Ok(String::new()) };
    let initial_gen = req.lease_generation;
    let req_id = req.id.clone();
    let work = handle_durable_inbound_leased(db.clone(), cfg, queues, req, msg);
    let res = turn_runner::with_renewal(&db, &req_id, initial_gen, work).await;
    if let Err(ref e) = res {
        turn_runner::record_pre_submit_failure(&db, &req_id, initial_gen, e);
    }
    res
}

fn handle_verify_link(
    conn: &mut rusqlite::Connection,
    cfg: &Config,
    req: &db::InboundRequestRow,
    msg: &InboundMessage,
    code: &str,
) -> Result<String, String> {
    let conv_kind = if is_group_peer(req, msg) { "group" } else { "private" };
    let (reply, result_status, resolved_tid, link_id_opt) = match crate::auth::verify_channel_link_from_channel_with_sender(
        conn, &cfg.auth_secret, &msg.channel_id, &req.provider_account, &msg.peer_id,
        effective_sender(req, msg), conv_kind, code, &format!("{}:{}", msg.channel_id, msg.peer_id),
    ) {
        Ok(link) => (
            format!("Verified! This {} conversation is now linked to your Yori assistant (link {}).", link.channel_id, link.id),
            "verified",
            link.tenant_id,
            Some(link.id),
        ),
        Err(err) => (format!("Could not verify this channel: {err}"), "rejected", msg.tenant_id.clone(), None),
    };
    let tenant = db::get_tenant(conn, &resolved_tid)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Unknown tenant {resolved_tid}"))?;
    finish_inbound(conn, req, Some(&tenant.id), "finished", result_status, &reply, db::now_ms())?;
    let dedupe = format!("verify:{}:{}", tenant.id, req.id);
    let meta = DeliveryMeta {
        destination_link_id: link_id_opt.as_deref(), provider_account: &req.provider_account, ..Default::default()
    };
    outbound_gate::enqueue_parts(conn, cfg, &tenant, (&msg.channel_id, &msg.peer_id, None), meta,
        MessageCategory::VerifyReply, &[(Some(format!("{dedupe}:part:0")), &reply, &[])])?;
    Ok(reply)
}

type InboundAdmission = Result<(Tenant, Vec<ThreadRow>, Option<String>), String>;

fn admit_verified_inbound(
    conn: &rusqlite::Connection,
    req: &db::InboundRequestRow,
    msg: &InboundMessage,
    now: i64,
) -> Result<InboundAdmission, String> {
    let reject = |reply: &str| -> Result<InboundAdmission, String> {
        finish_inbound(conn, req, None, "rejected", "rejected", reply, now)?;
        Ok(Err(reply.to_string()))
    };
    let (effective_tenant_id, active_link_id) = if msg.channel_id == "desk" {
        (msg.tenant_id.clone(), None)
    } else if req.conversation_kind == "spoof" || msg.conversation_kind == "spoof" {
        return reject("This email failed sender/Reply-To consistency checks and was rejected.");
    } else if is_rejected_conversation(req, msg) {
        return reject("Group conversations cannot control your personal assistant. Message me directly in a verified private chat.");
    } else if let Some(link) = db::find_active_verified_link(
        conn, &msg.channel_id, &req.provider_account, &msg.peer_id, now,
    )
    .map_err(|e| e.to_string())?
    {
        if req.tenant_id != db::DEFAULT_TENANT && link.tenant_id != req.tenant_id {
            return reject("Verified channel binding does not belong to this workspace.");
        }
        if !link.sender_id.is_empty()
            && !effective_sender(req, msg).is_some_and(|s| s.eq_ignore_ascii_case(&link.sender_id))
        {
            return reject("Sender identity does not match the verified owner for this conversation.");
        }
        conn.execute(
            "UPDATE inbound_requests SET tenant_id=?1, origin_link_id=COALESCE(origin_link_id, ?2), updated_at=?3 WHERE id=?4",
            rusqlite::params![link.tenant_id, link.id, now, req.id],
        ).map_err(|e| e.to_string())?;
        (link.tenant_id, Some(link.id))
    } else {
        let revoked = db::is_channel_peer_revoked_or_expired(
            conn, &msg.tenant_id, &msg.channel_id, &req.provider_account, &msg.peer_id, now,
        )
        .unwrap_or(false);
        let reply = if revoked {
            "This channel link was revoked or expired. Generate a fresh verification code in Owner Desk and reply `verify <code>` here to reconnect."
        } else {
            "This channel is not verified yet. Generate a verification code in Owner Desk and reply `verify <code>` here to link it."
        };
        return reject(reply);
    };
    let tenant = db::get_tenant(conn, &effective_tenant_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Unknown tenant {effective_tenant_id}"))?;
    if tenant.status != "active" {
        return reject("This assistant environment is currently paused or torn down.");
    }
    let threads = db::list_threads_for_tenant(conn, &tenant.id, 16).map_err(|e| e.to_string())?;
    Ok(Ok((tenant, threads, active_link_id)))
}

pub(crate) async fn handle_durable_inbound_leased(
    db: Db,
    cfg: Arc<Config>,
    queues: Arc<ChannelQueues>,
    mut req: db::InboundRequestRow,
    msg: InboundMessage,
) -> Result<String, String> {
    let initial_gen = req.lease_generation;
    let _typing;
    // Hold the per-peer lock ONLY during fast control handling and thread routing,
    // then release it before Kageha polling so stop/pause/approve and unrelated tasks stay fast.
    let (tenant, kageha, thread, prompt_text, quote, answer_question_id, active_link_id) = {
        let peer_lock = queues.lock_for(&msg.tenant_id, &msg.channel_id, &msg.peer_id);
        let _guard = peer_lock.lock().await;
        let owner_forwarded = is_owner_forwarded(&req, &msg);
        let parsed_cmd = if owner_forwarded { None } else { parse_control(&msg.text) };

        // 0. Channel verification challenge (`verify <code>`) runs before owner-scoped history/commands.
        if let Some(ControlCommand::VerifyLink(code)) = &parsed_cmd {
            let mut conn = lock_db(&db)?;
            return handle_verify_link(&mut conn, &cfg, &req, &msg, code);
        }

        // Resolve verified owner binding BEFORE tenant/thread selection under one DB lock.
        let (tenant, threads, active_link_id) = {
            let conn = lock_db(&db)?;
            let (tenant, mut threads, active_link_id) = match admit_verified_inbound(&conn, &req, &msg, db::now_ms())? {
                Ok(admitted) => admitted,
                Err(rejected) => return Ok(rejected),
            };
            // Persist any restrictive live provenance downgrade BEFORE fallible routing/session creation
            // so retries/reconciliation never resurrect a private classification after a transient failure.
            if req.conversation_kind == "private" && msg.conversation_kind != "private" {
                if conn.execute(
                    "UPDATE inbound_requests SET conversation_kind=?1, updated_at=?2 WHERE id=?3 AND lease_generation=?4",
                    rusqlite::params![msg.conversation_kind, db::now_ms(), req.id, initial_gen],
                ).map_err(|e| e.to_string())? != 1 {
                    return Ok(String::new());
                }
                req.conversation_kind = msg.conversation_kind.clone();
            }
            if let Some(bound_tid) = req.thread_id.as_deref() {
                if let Some(pos) = threads.iter().position(|t| t.id == bound_tid) {
                    let bound = threads.remove(pos);
                    threads.insert(0, bound);
                } else if let Ok(Some(bound)) = db::get_thread(&conn, bound_tid) {
                    if bound.tenant_id == tenant.id {
                        threads.insert(0, bound);
                    }
                }
            }
            (tenant, threads, active_link_id)
        };
        let kageha = KagehaClient::for_tenant(&cfg, &tenant);

        // 1. Deterministic controls (no model call needed; never available to forwarded content)
        let cctx = ControlCtx {
            db: &db, queues: &queues, cfg: &cfg, tenant: &tenant, kageha: &kageha,
            msg: &msg, threads: &threads, active_link_id: active_link_id.as_deref(),
        };
        let new_topic_msg = match parsed_cmd {
            Some(ControlCommand::NewTopic(Some(m))) => Some(m),
            Some(cmd) => {
                if matches!(cmd, ControlCommand::More) {
                    if let Some(page) = deliver_more(&cctx, &req)? {
                        return Ok(page);
                    }
                }
                if let Some(reply) = execute_control(&cctx, cmd).await? {
                    let dedupe = format!("ctrl:{}:{}", tenant.id, req.id);
                    deliver_direct_reply(&cctx, &req, &dedupe, &reply)?;
                    return Ok(reply);
                }
                None
            }
            None => None,
        };

        _typing = turn_runner::verified_typing(&db, &cfg, &tenant, &req);

        // 2. Choose thread: quoted reply -> warm idle burst -> `/api/decide` (including natural browser handoff)
        // Resolve quote + synchronous bound/quoted thread under a single DB lock.
        let (quote, sync_route) = if msg.reply_to_external_id.is_some() || req.thread_id.is_some() {
            let conn = lock_db(&db)?;
            let quote = match &msg.reply_to_external_id {
                Some(ext) => db::quoted_message(&conn, &tenant.id, &msg.channel_id, &msg.provider_account, &msg.peer_id, ext)
                    .map_err(|e| e.to_string())?,
                None => None,
            };
            let route = if let Some(tid) = &req.thread_id {
                let bound = db::get_thread(&conn, tid).map_err(|e| e.to_string())?
                    .filter(|t| t.tenant_id == tenant.id && req.kageha_session_id.as_ref().is_none_or(|s| s == &t.kageha_session_id))
                    .ok_or("Bound thread or session unavailable")?;
                Some(RouteChoice::Existing(Box::new(bound)))
            } else if !owner_forwarded && new_topic_msg.is_none() {
                if let Some(m) = &quote {
                    let thread = db::get_thread(&conn, &m.thread_id).map_err(|e| e.to_string())?
                        .filter(|t| t.tenant_id == tenant.id).ok_or("Quoted thread unavailable")?;
                    Some(RouteChoice::Existing(Box::new(thread)))
                } else {
                    None
                }
            } else {
                None
            };
            (quote, route)
        } else {
            (None, None)
        };
        let route = if let Some(r) = sync_route {
            r
        } else if owner_forwarded {
            RouteChoice::New { title: summarize_title(&msg.text), message: msg.text.clone() }
        } else if let Some(message) = new_topic_msg {
            RouteChoice::New { title: summarize_title(&message), message }
        } else {
            choose_thread(&db, &tenant, &kageha, &msg, &threads).await?
        };
        let (new_topic_meta, existing_thread, raw_prompt_text) = match route {
            RouteChoice::Existing(t) => (None, Some(*t), msg.text.clone()),
            RouteChoice::New { title, message } => {
                let session_id = create_kageha_session(&tenant, &kageha).await?;
                (Some((session_id, title)), None, message)
            }
            RouteChoice::BrowserHandoff { thread_id } => {
                let reply = crate::api::handoff::prepare_handoff_reply(
                    &cfg, &tenant, &kageha, &threads, thread_id.as_deref(), msg.channel_id == "desk",
                ).await;
                let dedupe = format!("handoff:{}:{}", tenant.id, req.id);
                deliver_direct_reply(&cctx, &req, &dedupe, &reply)?;
                return Ok(reply);
            }
        };

        let (thread, mut prompt_text, quote, answer_question_id, corrob_cands, recent_reqs, bind_now) = {
            let conn = lock_db(&db)?;
            let is_new_topic = existing_thread.is_none();
            let mut thread = match existing_thread {
                Some(t) => t,
                None => {
                    let (session_id, title) = new_topic_meta.expect("new_topic_meta");
                    db::create_thread(&conn, &tenant.id, &msg.channel_id, &msg.peer_id, &session_id, &title)
                        .map_err(|e| e.to_string())?
                }
            };
            let answer_question_id = if owner_forwarded {
                None
            } else {
                thread
                    .waiting_for
                    .as_deref()
                    .and_then(|w| w.strip_prefix("question:"))
                    .filter(|id| !id.is_empty() && *id != "pending")
                    .map(str::to_string)
            };

            let bind_now = db::now_ms();
            let quote = quote.filter(|m| m.thread_id == thread.id);
            // Keep numeric verification replies free of snippet headers.
            let prompt_text = match quote.as_ref().map(|m| m.snippet.trim()) {
                Some(s) if !s.is_empty() && !turn_runner::is_otp_like(&raw_prompt_text) =>
                    format!("[Replying to: \"{s}\"]\n{raw_prompt_text}"),
                _ => raw_prompt_text.clone(),
            };
            let enrich_trusted = is_new_topic
                && answer_question_id.is_none()
                && crate::corroborate::is_owner_enrichment_allowed(
                    &req.conversation_kind, &msg.conversation_kind, owner_forwarded, &raw_prompt_text,
                )
                && crate::corroborate::is_owner_enrichment_allowed(
                    &req.conversation_kind, &msg.conversation_kind, owner_forwarded, &req.raw_text,
                );
            let (corrob_cands, recent_reqs) = if enrich_trusted {
                (
                    crate::corroborate::snapshot_auth_candidates(&conn, &tenant.id, &thread.id),
                    crate::corroborate::snapshot_recent_owner_requests(&conn, &tenant.id, &thread.id),
                )
            } else {
                (Vec::new(), Vec::new())
            };

            let local_msg_id = match req.local_message_id.as_deref().filter(|s| !s.is_empty()) {
                Some(existing) => existing.to_string(),
                None => db::record_message(
                    &conn, &tenant.id, &thread.id, &msg.channel_id, msg.external_msg_id.as_deref(),
                    "in", &raw_prompt_text, &msg.media, msg.reply_to_external_id.as_deref(),
                )
                .map_err(|e| e.to_string())?,
            };
            let effective_kind = if req.conversation_kind == "private" && msg.conversation_kind != "private" {
                msg.conversation_kind.clone()
            } else {
                req.conversation_kind.clone()
            };
            if conn.execute(
                "UPDATE inbound_requests
                 SET local_message_id=?1, thread_id=?2, kageha_session_id=?3, admission_state='routing', updated_at=?4, conversation_kind=?7
                 WHERE id=?5 AND lease_generation=?6",
                rusqlite::params![local_msg_id, thread.id, thread.kageha_session_id, bind_now, req.id, initial_gen, effective_kind],
            ).map_err(|e| e.to_string())? != 1 {
                return Ok(String::new());
            }
            req.conversation_kind = effective_kind;
            req.local_message_id = Some(local_msg_id);
            let _ = db::touch_thread_owner(&conn, &tenant.id, &thread.id, msg.received_at.max(bind_now));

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
            (thread, prompt_text, quote, answer_question_id, corrob_cands, recent_reqs, bind_now)
        };
        if !corrob_cands.is_empty() {
            if let Some(capsule) = crate::corroborate::build_corroborated_capsule_from_candidates(
                &corrob_cands, &raw_prompt_text, bind_now, 700,
            ) {
                prompt_text.push_str("\n\n");
                prompt_text.push_str(&capsule);
            }
        }
        if !recent_reqs.is_empty() {
            if let Some(digest) = crate::corroborate::select_and_build_recent_requests_digest(&raw_prompt_text, &recent_reqs, 600) {
                prompt_text.push_str("\n\n");
                prompt_text.push_str(&digest);
            }
        }

        (tenant, kageha, thread, prompt_text, quote, answer_question_id, active_link_id)
    };

    // 2b. Answer pending `ask_human` question directly and resume polling; else dispatch durable turn.
    if let Some(ref qid) = answer_question_id {
        let tctx = turn_runner::TurnCtx { db: &db, cfg: &cfg, tenant: &tenant, kageha: &kageha, thread: &thread, queues: Some(&queues) };
        answer_pending_question(&tctx, &queues, &req, &msg, &prompt_text, qid, active_link_id.as_deref()).await
    } else {
        let preclaimed_lease = turn_runner::RequestLease {
            request_id: req.id.clone(),
            lease_generation: initial_gen,
        };
        turn_runner::run_durable_turn(
            db, cfg, tenant, kageha, thread,
            req, &msg.conversation_kind, prompt_text, quote, msg.media, Some(preclaimed_lease), Some(queues),
        )
        .await
    }
}

async fn answer_pending_question(
    tctx: &turn_runner::TurnCtx<'_>,
    queues: &Arc<ChannelQueues>,
    req: &db::InboundRequestRow,
    msg: &InboundMessage,
    prompt_text: &str,
    qid: &str,
    active_link_id: Option<&str>,
) -> Result<String, String> {
    let skip = matches!(prompt_text.trim().to_ascii_lowercase().as_str(), "skip" | "/skip");
    let mut answer_text = prompt_text.to_string();
    if !skip && !msg.media.is_empty() {
        let (uploaded, warnings) = turn_runner::ingest_inbound_media_for_thread(tctx, &msg.media).await;
        let paths: Vec<&str> = uploaded.iter().filter_map(|v| v.as_str()).collect();
        if !paths.is_empty() {
            answer_text.push_str(&format!("\n[Attached files uploaded to workspace: {}]", paths.join(", ")));
        }
        if !warnings.is_empty() {
            answer_text.push_str(&format!("\n[Attachment notice: {}]", warnings.join("; ")));
        }
    }
    tctx.kageha
        .answer_question(&tctx.thread.kageha_session_id, qid, (!skip).then_some(answer_text.as_str()), skip)
        .await?;

    // Mark the inbound answer message finished and wake ONLY the original waiting request.
    let woken_req = {
        let conn = lock_db(tctx.db)?;
        let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
        let now = db::now_ms();
        let updated = tx.execute(
            "UPDATE inbound_requests SET admission_state='finished', result_status='verified',
             result_summary='Answer forwarded', lease_owner=NULL, lease_expires_at=0, updated_at=?1
             WHERE id=?2 AND lease_generation=?3",
            rusqlite::params![now, req.id, req.lease_generation],
        ).map_err(|e| e.to_string())?;
        if updated != 1 { return Ok(String::new()); }
        let (woken, _) = db::resume_decision(&tx, tctx.thread, "question", Some(qid), "resolved", Some((msg, active_link_id)))
            .map_err(|e| e.to_string())?;
        tx.commit().map_err(|e| e.to_string())?;
        woken
    };
    if let Some(orig_rid) = woken_req {
        Ok(turn_runner::reconcile_request_by_id_with_queues(tctx.db, tctx.cfg, queues, &orig_rid)
            .await?
            .unwrap_or_else(|| "Got it — continuing now.".into()))
    } else {
        Ok("Got it — sent your answer to Kageha.".into())
    }
}

fn kageha_schedule_label(s: &Value) -> (&str, &str) {
    let id = s["id"].as_str().unwrap_or("");
    let label = s["name"].as_str().or_else(|| s["instruction"].as_str()).unwrap_or(id);
    (id, label)
}

pub(crate) async fn control_thread(
    db: &Db, queues: &ChannelQueues, kageha: &KagehaClient, thread: &ThreadRow, action: &str,
) -> Result<&'static str, String> {
    let state = match action {
        "stop" | "cancel" => "done",
        "pause" => "paused",
        "resume" => "active",
        _ => return Err("Unknown thread action".into()),
    };
    let lock = queues.session_lock(&thread.tenant_id, &thread.kageha_session_id);
    let _guard = lock.lock().await;
    if state != "active" {
        kageha.cancel_chat(&thread.kageha_session_id).await?;
    }
    let conn = lock_db(db)?;
    let apply = || -> rusqlite::Result<()> {
        let tx = conn.unchecked_transaction()?;
        let now = db::now_ms();
        if state == "active" {
            db::touch_thread_owner(&tx, &thread.tenant_id, &thread.id, now)?;
        } else {
            tx.execute(
                "UPDATE inbound_requests SET admission_state='cancelled', result_status='cancelled',
                 waiting_for=NULL, waiting_id=NULL, lease_owner=NULL, lease_expires_at=0,
                 lease_generation=lease_generation+1, updated_at=?1
                 WHERE tenant_id=?2 AND thread_id=?3 AND (admission_state IN
                 ('received','routing','submitting','accepted','waiting','uncertain','steer_uncertain','steered_queued')
                 OR (admission_state='interrupted' AND result_summary IS NULL))",
                rusqlite::params![now, thread.tenant_id, thread.id],
            )?;
            tx.execute(
                "UPDATE pending_decisions SET status='cancelled', updated_at=?1
                 WHERE tenant_id=?2 AND thread_id=?3 AND status='pending'",
                rusqlite::params![now, thread.tenant_id, thread.id],
            )?;
        }
        db::update_thread_state(&tx, &thread.id, state, None, None)?;
        tx.commit()
    };
    apply().map_err(|e| e.to_string())?;
    if state != "active" {
        queues.clear_live_plan(&thread.tenant_id, &thread.id);
    }
    Ok(state)
}

async fn execute_control(ctx: &ControlCtx<'_>, cmd: ControlCommand) -> Result<Option<String>, String> {
    let ControlCtx { db, cfg, tenant, kageha, msg, threads, .. } = *ctx;
    let focused = threads.first();
    match cmd {
        ControlCommand::Stop | ControlCommand::Pause => {
            let is_stop = matches!(cmd, ControlCommand::Stop);
            let Some(t) = focused else {
                return Ok(Some(if is_stop { "Nothing is running right now." } else { "Nothing active to pause." }.into()));
            };
            let action = if is_stop { "stop" } else { "pause" };
            if let Err(err) = control_thread(db, ctx.queues, kageha, t, action).await {
                return Ok(Some(format!("I couldn't confirm {action} for {}. {err}", display_title(t))));
            }
            Ok(Some(if is_stop {
                format!("Stopped \"{}\".", display_title(t))
            } else {
                format!("Paused \"{}\" by cancelling the run. Say \"resume\" to reopen the topic.", display_title(t))
            }))
        }
        ControlCommand::Resume => {
            let Some(t) = threads.iter().find(|t| t.state == "paused").or(focused) else {
                return Ok(Some("No paused topic to resume.".into()));
            };
            control_thread(db, ctx.queues, kageha, t, "resume").await?;
            Ok(Some(format!("Resumed \"{}\". Send your next instruction or ask me to pick up where we left off.", display_title(t))))
        }
        ControlCommand::Status => {
            let now = db::now_ms();
            let active_threads: Vec<&ThreadRow> = threads
                .iter()
                .filter(|t| matches!(t.state.as_str(), "working" | "waiting" | "paused"))
                .collect();
            let any_working = active_threads.iter().any(|t| t.state == "working");
            let (started_map, mut pending_all) = {
                let conn = lock_db(db)?;
                let mut started = HashMap::<String, i64>::new();
                if any_working {
                    if let Ok(mut stmt) = conn.prepare_cached(
                        "SELECT thread_id, MIN(received_at) FROM inbound_requests
                         WHERE tenant_id=?1 AND thread_id IS NOT NULL
                           AND admission_state IN ('received','routing','submitting','accepted','steered_queued')
                         GROUP BY thread_id",
                    ) {
                        if let Ok(rows) = stmt.query_map(rusqlite::params![tenant.id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))) {
                            started.extend(rows.flatten());
                        }
                    }
                }
                let pending = db::list_pending_decisions_for_peer(&conn, &tenant.id, &msg.channel_id, &msg.peer_id, None)
                    .unwrap_or_default();
                (started, pending)
            };
            pending_all.retain(|p| p.expires_at.map(|e| proactive::normalize_epoch_ms(e, None)).is_none_or(|e| e <= 0 || e > now));
            let plans = if any_working { ctx.queues.live_plans_for_tenant(&tenant.id) } else { HashMap::new() };
            let staff_map = if any_working { ctx.queues.staff_workers_for_tenant(&tenant.id) } else { HashMap::new() };
            Ok(Some(format_status_card(&active_threads, &plans, &staff_map, &started_map, &pending_all, now)))
        }
        ControlCommand::More => Ok((!msg.text.trim().eq_ignore_ascii_case("continue")).then(|| {
            if focused.is_none() { "No additional text queued." } else { "That was everything — no more text pending." }.into()
        })),
        ControlCommand::NewTopic(None) => {
            open_new_thread(db, tenant, kageha, msg, "New topic").await?;
            Ok(Some("Fresh thread ready — what's on your mind?".into()))
        }
        ControlCommand::NewTopic(Some(_)) | ControlCommand::VerifyLink(_) => Ok(None),
        ControlCommand::ListReminders => match kageha.list_schedules().await {
            Ok(v) => {
                let lines: Vec<String> = kageha_schedule_items(&v)
                    .iter()
                    .filter(|s| {
                        s["active"].as_bool().unwrap_or(true)
                            && s["kind"].as_str().is_some_and(|k| k.eq_ignore_ascii_case("reminder"))
                    })
                    .take(20)
                    .map(|s| {
                        let (sid, name) = kageha_schedule_label(s);
                        let sid = if sid.is_empty() { "sched" } else { sid };
                        let name = if name.is_empty() { "reminder" } else { name };
                        let when = s["next_run"]
                            .as_str()
                            .and_then(|raw| raw.parse::<jiff::Timestamp>().ok())
                            .map(|ts| format_local_time(ts.as_millisecond(), &tenant.timezone))
                            .or_else(|| s["next_run"].as_str().map(str::to_string));
                        match when.filter(|w| !w.is_empty()) {
                            Some(w) => format!("• [{sid}] {name} — {w}"),
                            None => format!("• [{sid}] {name}"),
                        }
                    })
                    .collect();
                Ok(Some(if lines.is_empty() {
                    "You have no pending reminders.".into()
                } else {
                    format!("Pending reminders:\n{}", lines.join("\n"))
                }))
            }
            Err(e) => Ok(Some(format!("Couldn't fetch reminders from Kageha: {e}"))),
        },
        ControlCommand::CancelReminder(query) => {
            let trimmed_q = query.trim();
            let lower_q = trimmed_q.to_lowercase();
            let v = match kageha.list_schedules().await {
                Ok(v) => v,
                Err(e) => return Ok(Some(format!("Couldn't fetch reminders from Kageha: {e}"))),
            };
            let matches: Vec<(String, String)> = kageha_schedule_items(&v)
                .into_iter()
                .filter(|s| s["active"].as_bool().unwrap_or(true))
                .filter_map(|s| {
                    let (id, name) = kageha_schedule_label(&s);
                    (!id.is_empty() && (id == trimmed_q || name.to_lowercase().contains(&lower_q)))
                        .then(|| (id.to_string(), name.to_string()))
                })
                .collect();
            let (id, label) = match matches.iter().find(|(id, _)| id == trimmed_q) {
                Some((id, label)) => (id.as_str(), label.as_str()),
                None => match matches.as_slice() {
                    [] => return Ok(Some(format!("No pending reminder matched \"{query}\"."))),
                    [(id, label)] => (id.as_str(), label.as_str()),
                    many => {
                        let opts: Vec<String> = many.iter().map(|(id, n)| format!("• {id}: {n}")).collect();
                        return Ok(Some(format!(
                            "Multiple reminders matched \"{query}\" — reply with `cancel reminder <id>` so I cancel the exact one:\n{}",
                            opts.join("\n")
                        )));
                    }
                },
            };
            kageha.delete_schedule(id).await?;
            Ok(Some(format!("Cancelled Kageha schedule \"{label}\" ({id}).")))
        }
        ControlCommand::ListSchedules => match kageha.list_schedules().await {
            Ok(v) => {
                let items = kageha_schedule_items(&v);
                if items.is_empty() {
                    return Ok(Some("No recurring Kageha schedules are active.".into()));
                }
                let lines: Vec<String> = items.iter().take(15).map(|s| {
                    let name = s["name"].as_str().or_else(|| s["id"].as_str()).unwrap_or("schedule");
                    let status = if s["active"].as_bool().unwrap_or(true) { "active" } else { "paused" };
                    format!("• {name} ({status})")
                }).collect();
                Ok(Some(format!("Schedules:\n{}", lines.join("\n"))))
            }
            Err(e) => Ok(Some(format!("Couldn't fetch schedules from Kageha: {e}"))),
        },
        ControlCommand::Approve(id) => Ok(handle_approval_control(ctx, true, id, None).await?
            .or_else(|| Some("Approved — continuing now.".into()))),
        ControlCommand::Deny(id) => Ok(handle_approval_control(ctx, false, id, None).await?
            .or_else(|| Some("Declined — I won't go ahead with that.".into()))),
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
        ControlCommand::Handoff => Ok(Some(
            crate::api::handoff::prepare_handoff_reply(cfg, tenant, kageha, threads, None, msg.channel_id == "desk").await,
        )),
        ControlCommand::Search(query) => {
            let hits = {
                let conn = lock_db(db)?;
                db::search_messages(&conn, &tenant.id, &query, 5).map_err(|e| e.to_string())?
            };
            if hits.is_empty() {
                return Ok(Some(format!("No messages matched \"{query}\".")));
            }
            let lines: Vec<String> = hits
                .iter()
                .enumerate()
                .map(|(idx, h)| {
                    let who = if h.direction == "in" { "You" } else { "Yori" };
                    let when = format_local_time(h.created_at, &tenant.timezone);
                    format!("{}. [{} · {}] {}: {}", idx + 1, h.channel_id, when, who, compact_text(&h.snippet, 110))
                })
                .collect();
            Ok(Some(format!("Matches for \"{query}\":\n{}", lines.join("\n"))))
        }
        ControlCommand::Undo => {
            let outcome = outbound_gate::cancel_held_outbox_row(
                &*lock_db(db)?, &tenant.id, None, Some((&msg.channel_id, &msg.peer_id)),
            )
            .map_err(|e| e.to_string())?;
            if matches!(outcome, outbound_gate::CancelOutboxOutcome::Cancelled) {
                ctx.queues.notify(&tenant.id, "update");
            }
            Ok(Some(match outcome {
                outbound_gate::CancelOutboxOutcome::Cancelled => "Cancelled before send.".into(),
                outbound_gate::CancelOutboxOutcome::InFlight(_) => "Too late to cancel — dispatch is already in flight.".into(),
                outbound_gate::CancelOutboxOutcome::AlreadySent(_) => "Nothing cancellable — already sent.".into(),
                outbound_gate::CancelOutboxOutcome::NotFound => "Nothing is waiting to be cancelled.".into(),
            }))
        }
        ControlCommand::DeskLink => Ok(Some(handle_desk_link_control(ctx)?)),
    }
}

fn handle_desk_link_control(ctx: &ControlCtx<'_>) -> Result<String, String> {
    let ControlCtx { db, cfg, tenant, msg, active_link_id, .. } = *ctx;
    if msg.channel_id == "desk" {
        return Ok("You're already signed in to Personal Desk.".into());
    }
    if msg.channel_id == "email" {
        return Ok("For security, Personal Desk sign-in links can't be sent over email. Request 'desk' from a verified private chat (Telegram, iMessage, or WhatsApp) or use an invite link.".into());
    }
    let is_verified_owner = {
        let conn = lock_db(db)?;
        active_link_id
            .and_then(|id| db::get_verified_link_by_id(&conn, &tenant.id, id).ok().flatten())
            .is_some_and(|l| l.status == "active" && l.owner_id == "owner")
    };
    if !is_verified_owner {
        return Ok("Only a verified private owner chat can request a Personal Desk sign-in link.".into());
    }
    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    if crate::api::handoff::is_loopback_url(&public_url) {
        return Ok("Personal Desk doesn't have a public URL configured yet. Start a tunnel in Personal Desk -> Channels (or set YORI_PUBLIC_URL), then text 'desk' again.".into());
    }
    if cfg.mode == crate::config::Mode::Hub && !public_url.trim().starts_with("https://") {
        return Ok("Personal Desk sign-in links require an HTTPS public URL in Hub mode.".into());
    }
    let token = crate::auth::sign_magic_token(&cfg.auth_secret, &tenant.id, db::now_ms());
    Ok(format!(
        "Open Personal Desk (single-use link, expires in 15 min):\n{}/desk/#magic={token}",
        public_url.trim_end_matches('/')
    ))
}

fn compact_text(s: &str, max_chars: usize) -> String {
    let mut out = String::with_capacity(s.len().min(max_chars));
    let mut left = max_chars;
    for word in s.split_whitespace() {
        if !out.is_empty() {
            if left == 0 { break; }
            out.push(' ');
            left -= 1;
        }
        for ch in word.chars() {
            if left == 0 { return out; }
            out.push(ch);
            left -= 1;
        }
    }
    out
}

fn format_duration_short(ms: i64) -> String {
    let secs = ms.max(0) / 1000;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m {:02}s", secs / 60, secs % 60)
    } else {
        format!("{}h {:02}m", secs / 3600, (secs % 3600) / 60)
    }
}

pub(crate) fn format_status_card(
    active_threads: &[&ThreadRow],
    plans: &HashMap<String, LivePlan>,
    staff_map: &HashMap<String, Vec<ActiveStaffWorker>>,
    started_map: &HashMap<String, i64>,
    live_pending_all: &[db::PendingDecisionRow],
    now: i64,
) -> String {
    use std::fmt::Write;
    let has_orphan = live_pending_all.iter().any(|p| !active_threads.iter().any(|t| t.id == p.thread_id));
    if active_threads.is_empty() && !has_orphan {
        return "All clear — nothing is running or waiting right now.".into();
    }
    let total_approvals = live_pending_all.iter().filter(|p| p.kind == "approval").count();
    let mut out = String::with_capacity(256);
    let push_line = |buf: &mut String, args: std::fmt::Arguments<'_>| {
        if !buf.is_empty() { buf.push('\n'); }
        let _ = buf.write_fmt(args);
    };
    for &t in active_threads.iter().take(5) {
        let title = display_title(t);
        match t.state.as_str() {
            "working" => match started_map.get(&t.id) {
                Some(&s) => push_line(&mut out, format_args!("▶ {title} — working · {}", format_duration_short(now - s))),
                None => push_line(&mut out, format_args!("▶ {title} — working (no active run found, may have been interrupted)")),
            },
            "waiting" => match live_pending_all.iter().find(|p| p.thread_id == t.id).map(|p| p.created_at) {
                Some(ts) => push_line(&mut out, format_args!("⏸ {title} — waiting {}", format_duration_short(now - ts))),
                None => push_line(&mut out, format_args!("⏸ {title} — waiting")),
            },
            _ => push_line(&mut out, format_args!("• {title} — {}", t.state)),
        }
        if t.state == "working" {
            if let Some(plan) = plans.get(&t.id).filter(|p| p.finished_ms.is_none()) {
                let total = plan.total.max(plan.steps.len());
                let cur_title = plan.steps.iter()
                    .find(|s| matches!(s.status.as_str(), "in_progress" | "running" | "active"))
                    .or_else(|| plan.steps.iter().find(|s| !matches!(s.status.as_str(), "done" | "skipped")))
                    .map(|s| s.title.as_str())
                    .or(plan.focus.as_deref())
                    .unwrap_or("working");
                let stale = plan.updated_ms
                    .map(|u| proactive::normalize_epoch_ms(u, None))
                    .filter(|&u| u > 0 && now - u >= 5 * 60 * 1000)
                    .map(|u| format!(" (last progress {} ago)", format_duration_short(now - u)))
                    .unwrap_or_default();
                if total > 0 {
                    push_line(&mut out, format_args!("   step {}/{total}: {cur_title}{stale}", (plan.done + 1).min(total)));
                } else {
                    push_line(&mut out, format_args!("   {cur_title}{stale}"));
                }
            } else {
                push_line(&mut out, format_args!("   (live plan not cached)"));
            }
            if let Some(workers) = staff_map.get(&t.id) {
                for w in workers.iter().take(4) {
                    let detail = w.current_tool.as_deref().unwrap_or(&w.state);
                    let elapsed = if w.elapsed_s > 0 { format!(" ({}s)", w.elapsed_s) } else { String::new() };
                    push_line(&mut out, format_args!("   staff · {}: {detail}{elapsed}", w.title));
                }
            }
        }
        for p in live_pending_all.iter().filter(|p| p.thread_id == t.id).take(2) {
            let snippet = compact_text(&p.detail, 80);
            let meta: Value = serde_json::from_str(&p.meta_json).unwrap_or(Value::Null);
            let needs_id = approval_requires_explicit_id(&meta);
            if p.kind == "approval" && (total_approvals > 1 || needs_id) {
                push_line(&mut out, format_args!("   ⏸ approval: {snippet} — reply \"approve {}\" or \"deny {}\"", p.decision_id, p.decision_id));
            } else if p.kind == "approval" {
                push_line(&mut out, format_args!("   ⏸ approval: {snippet} — reply \"approve\" or \"deny\""));
            } else {
                push_line(&mut out, format_args!("   ❓ {}: {snippet}", p.kind));
            }
        }
    }
    if active_threads.len() > 5 {
        push_line(&mut out, format_args!("…and {} more", active_threads.len() - 5));
    }
    if has_orphan {
        push_line(&mut out, format_args!("Waiting on you:"));
        for p in live_pending_all.iter().filter(|p| !active_threads.iter().any(|t| t.id == p.thread_id)).take(3) {
            push_line(&mut out, format_args!("• {}: {}", p.kind, compact_text(&p.detail, 80)));
        }
    }
    out
}

/// Shared fail-closed predicate: delegated, specialist, or malformed-metadata approvals require explicit ID confirmation.
pub(crate) fn approval_requires_explicit_id(meta: &Value) -> bool {
    let Some(obj) = meta.as_object() else { return true; };
    if obj.get("delegated").is_some_and(|v| v != &Value::Bool(false)) {
        return true;
    }
    match obj.get("risk_class") {
        None | Some(Value::Null) => false,
        Some(Value::String(r)) => r.trim().eq_ignore_ascii_case("specialist"),
        Some(_) => true,
    }
}

/// Auditable fail-closed guard determining whether a `👍` reaction may execute a pending approval.
pub(crate) fn is_reaction_auto_approve_safe(meta: &Value, expected_revision: Option<i64>) -> bool {
    if expected_revision.is_none() { return false; }
    let Some(obj) = meta.as_object() else { return false; };
    let Some(risk) = obj.get("risk_class").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    if !["low", "normal", "read", "standard", "medium"].iter().any(|ok| risk.eq_ignore_ascii_case(ok)) {
        return false;
    }
    if obj.get("restricted").is_some_and(|v| v != &Value::Bool(false)) { return false; }
    if obj.get("delegated").is_some_and(|v| v != &Value::Bool(false)) { return false; }
    if let Some(amt) = obj.get("amount_cents").filter(|v| !v.is_null()) {
        if amt.as_i64().is_none_or(|n| n != 0) { return false; }
    }
    if let Some(prov) = obj.get("provenance").filter(|v| !v.is_null()) {
        let Some(p) = prov.as_str().map(str::trim) else { return false; };
        if ["owner_forwarded", "unverified", "imported_document", "untrusted"].iter().any(|bad| p.eq_ignore_ascii_case(bad)) {
            return false;
        }
    }
    true
}

/// Strictly causal-bound semantic reaction handler (`👍` approve, `👎` deny, `❤️`/`📌` remember).
pub(crate) async fn handle_inbound_reaction(
    db: Db,
    cfg: Arc<Config>,
    queues: Arc<ChannelQueues>,
    rx: crate::channels::InboundReaction,
) -> Result<Option<String>, String> {
    use crate::channels::{classify_reaction, ReactionAction};
    enum RxTarget {
        NeedsExplicitConfirm,
        Approval(Box<InboundMessage>),
        Remember(String),
    }
    let Some(action) = classify_reaction(&rx.emoji) else {
        return Ok(None);
    };
    if rx.is_group || rx.target_external_msg_id.trim().is_empty() {
        return Ok(None);
    }
    let lock = queues.lock_for(&rx.tenant_id, &rx.channel_id, &rx.peer_id);
    let _guard = lock.lock().await;
    let now = db::now_ms();
    let (tenant, link_id, dedupe_key, target) = {
        let conn = lock_db(&db)?;
        let Some(link) = db::find_active_verified_link(&conn, &rx.channel_id, &rx.provider_account, &rx.peer_id, now)
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        if rx.tenant_id != db::DEFAULT_TENANT && link.tenant_id != rx.tenant_id {
            return Ok(None);
        }
        if !link.sender_id.is_empty()
            && !rx.sender_id.as_deref().is_some_and(|s| s.eq_ignore_ascii_case(&link.sender_id))
        {
            return Ok(None);
        }
        let Some(tenant) = db::get_tenant(&conn, &link.tenant_id)
            .map_err(|e| e.to_string())?
            .filter(|t| t.status == "active")
        else {
            return Ok(None);
        };
        let dedupe_key = format!("rx:{}:{}:{}:{}", tenant.id, rx.channel_id, rx.target_external_msg_id, action.as_str());
        let already_processed: bool = conn
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM outbox WHERE tenant_id=?1 AND dedupe_key=?2)")
            .and_then(|mut s| s.query_row(rusqlite::params![tenant.id, dedupe_key], |r| r.get(0)))
            .unwrap_or(false);
        if already_processed {
            return Ok(None);
        }
        let target = match action {
            ReactionAction::Approve | ReactionAction::Deny => {
                let synthetic = InboundMessage::new(&tenant.id, &rx.channel_id, &rx.peer_id, "")
                    .with_ids(None, Some(rx.target_external_msg_id.clone()), rx.sender_id.clone())
                    .with_context(&rx.provider_account, vec![], false);
                let Some(decision) = db::quoted_approval(&conn, &tenant.id, &synthetic, &rx.target_external_msg_id, Some(&link.id), None)
                    .map_err(|e| e.to_string())?
                else {
                    return Ok(None);
                };
                if action == ReactionAction::Approve
                    && !is_reaction_auto_approve_safe(&serde_json::from_str(&decision.meta_json).unwrap_or(Value::Null), decision.expected_revision)
                {
                    RxTarget::NeedsExplicitConfirm
                } else {
                    RxTarget::Approval(Box::new(synthetic))
                }
            }
            ReactionAction::Remember => {
                let quoted = db::quoted_message(&conn, &tenant.id, &rx.channel_id, &rx.provider_account, &rx.peer_id, &rx.target_external_msg_id)
                    .map_err(|e| e.to_string())?;
                let Some(q) = quoted.filter(|q| q.unique_outbound && !q.snippet.trim().is_empty()) else {
                    return Ok(None);
                };
                RxTarget::Remember(compact_text(&q.snippet, 220))
            }
        };
        (tenant, link.id, dedupe_key, target)
    };
    let kageha = KagehaClient::for_tenant(&cfg, &tenant);

    let text = match target {
        RxTarget::NeedsExplicitConfirm => {
            "That approval needs explicit confirmation — tap Approve, reply approve <id>, or review in Owner Desk.".into()
        }
        RxTarget::Approval(synthetic) => {
            let is_approve = action == ReactionAction::Approve;
            let ctx = ControlCtx {
                db: &db, queues: &queues, cfg: &cfg, tenant: &tenant, kageha: &kageha,
                msg: &synthetic, threads: &[], active_link_id: Some(&link_id),
            };
            handle_approval_control(&ctx, is_approve, None, None).await?.unwrap_or_else(|| {
                if is_approve { "Approved via 👍 — continuing now.".into() } else { "Declined via 👎 — I won't go ahead with that.".into() }
            })
        }
        RxTarget::Remember(snippet) => {
            const MEM_ERR: &str = "Couldn't save to memory right now — try Remember in Owner Desk.";
            match kageha.get_continuity_memory().await {
                Ok((200..=299, mem)) => match mem["global_revision"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    Some(rev) => {
                        let existing = mem["global_memory"].as_str().unwrap_or("").trim_end();
                        let next = if existing.is_empty() { format!("- {snippet}\n") } else { format!("{existing}\n- {snippet}\n") };
                        match kageha.put_continuity_memory(&json!({ "scope": "global", "content": next, "expected_revision": rev })).await {
                            Ok((200..=299, _)) => "Saved that note to active memory.".into(),
                            _ => MEM_ERR.into(),
                        }
                    }
                    None => MEM_ERR.into(),
                },
                _ => MEM_ERR.into(),
            }
        }
    };

    let conn = lock_db(&db)?;
    let meta = outbound_gate::DeliveryMeta {
        destination_link_id: Some(&link_id), provider_account: &rx.provider_account, ..Default::default()
    };
    let req = outbound_gate::OutboundRequest {
        tenant: &tenant, channel_id: &rx.channel_id, peer_id: &rx.peer_id, thread_id: None,
        category: MessageCategory::Reply, dedupe_key: Some(&dedupe_key), body: &text, media: &[],
        source_due_at: None, proactive_cap_per_hour: cfg.proactive_cap_per_hour,
    };
    let _ = outbound_gate::enqueue_gated_with_meta(&conn, &req, &meta, db::now_ms());
    queues.notify(&tenant.id, "update");
    Ok(Some(text))
}

pub(crate) async fn handle_inline_approval(
    db: &Db, cfg: &Arc<Config>, queues: &Arc<ChannelQueues>, row: &db::OutboxRow, approve: bool,
) -> Result<bool, String> {
    let lock = queues.lock_for(&row.tenant_id, &row.channel_id, &row.peer_id);
    let _guard = lock.lock().await;
    let tenant = db::get_tenant(&*lock_db(db)?, &row.tenant_id).map_err(|e| e.to_string())?
        .filter(|t| t.status == "active").ok_or("Inactive tenant")?;
    let receipt = row.provider_receipt.clone().ok_or("Missing approval receipt")?;
    let msg = InboundMessage::new(&tenant.id, &row.channel_id, &row.peer_id, "")
        .with_ids(None, Some(receipt), Some(row.peer_id.clone()))
        .with_context(&row.provider_account, vec![], false);
    let kageha = KagehaClient::for_tenant(cfg, &tenant);
    let ctx = ControlCtx { db, cfg, queues, tenant: &tenant, kageha: &kageha, msg: &msg,
        threads: &[], active_link_id: row.destination_link_id.as_deref() };
    Ok(handle_approval_control(&ctx, approve, None, Some(&row.id)).await?.is_none())
}

// None means Kageha acknowledged the decision. Some carries a local rejection.
async fn handle_approval_control(
    ctx: &ControlCtx<'_>,
    is_approve: bool,
    explicit_id: Option<String>,
    outbox_id: Option<&str>,
) -> Result<Option<String>, String> {
    let ControlCtx { db, queues, cfg, tenant, msg, active_link_id, kageha, .. } = *ctx;

    let (chosen, target_thread) = {
        let conn = lock_db(db)?;
        let candidates = if let Some(external) = msg.reply_to_external_id.as_deref().filter(|_| explicit_id.is_none()) {
            let Some(decision) = db::quoted_approval(&conn, &tenant.id, msg, external, active_link_id, outbox_id)
                .map_err(|e| e.to_string())? else {
                return Ok(Some("That message doesn't identify a pending approval. Please review it in Owner Desk.".into()));
            };
            vec![decision]
        } else {
            db::list_pending_decisions(&conn, &tenant.id, Some("approval")).map_err(|e| e.to_string())?
        };
        let chosen = if let Some(ref eid) = explicit_id {
            match candidates.into_iter().find(|c| c.decision_id == *eid) {
                Some(c) => c,
                None => return Ok(Some(format!("No pending approval matched ID \"{eid}\"."))),
            }
        } else if candidates.len() > 1 {
            let lines: Vec<String> = candidates.iter().map(|c| format!("• {} — {}", c.decision_id, c.detail)).collect();
            return Ok(Some(format!(
                "You have {} pending approvals — reply with `approve <id>` or `deny <id>` so I apply it to the right one:\n{}",
                candidates.len(), lines.join("\n")
            )));
        } else if let Some(c) = candidates.into_iter().next() {
            c
        } else {
            return Ok(Some("There is no pending approval right now.".into()));
        };
        if chosen.decision_id.is_empty() {
            return Ok(Some("No pending approval ID found on the current topic.".into()));
        }
        let Some(target_thread) = db::get_thread(&conn, &chosen.thread_id).map_err(|e| e.to_string())?
            .filter(|t| t.tenant_id == tenant.id && t.kageha_session_id == chosen.kageha_session_id) else {
            return Ok(Some("The thread for that pending approval no longer exists.".into()));
        };
        if let Some(exp) = chosen.expires_at {
            let exp_ms = proactive::normalize_epoch_ms(exp, None);
            if exp_ms > 0 && db::now_ms() >= exp_ms {
                let _ = db::resolve_pending_decision(
                    &conn, &tenant.id, &target_thread.kageha_session_id, "approval", &chosen.decision_id, "expired",
                );
                return Ok(Some(format!("Approval {} has expired and was not executed.", chosen.decision_id)));
            }
        }
        // Revalidate the initiating external channel link IMMEDIATELY before submitting to Kageha.
        if msg.channel_id != "desk" {
            let still_active = active_link_id
                .map(|lid| db::is_verified_link_active_by_id(&conn, &tenant.id, lid, db::now_ms()))
                .transpose()
                .map_err(|e| e.to_string())?
                .unwrap_or(false);
            if !still_active {
                return Ok(Some(
                    "This channel link was revoked or expired before approval submission; the action was not approved.".into(),
                ));
            }
        }
        (chosen, target_thread)
    };

    let approval_id = chosen.decision_id;
    let Some(expected_revision) = chosen.expected_revision else {
        mark_approval_stale_and_refresh(db, cfg, queues, &tenant.id, &target_thread.kageha_session_id, &approval_id, None, chosen.request_id.as_deref());
        return Ok(Some("This approval predates revision checks and must be refreshed. Review the latest details in Owner Desk.".into()));
    };
    let meta: Value = serde_json::from_str(&chosen.meta_json).unwrap_or(Value::Null);
    if is_approve && explicit_id.is_none() && outbox_id.is_none() && approval_requires_explicit_id(&meta) {
        let who = meta["worker_title"].as_str().filter(|s| !s.trim().is_empty()).unwrap_or("A staff member");
        return Ok(Some(format!(
            "{who} requested this delegated action — reply \"approve {approval_id}\" (or \"deny {approval_id}\") to confirm explicitly."
        )));
    }
    let expected_input_digest = meta["input_digest"].as_str().filter(|s| !s.trim().is_empty());

    let submission = ApprovalSubmission {
        approval_id: &approval_id,
        session_id: &target_thread.kageha_session_id,
        approved: is_approve,
        expected_revision,
        scope: "once",
        expected_input_digest,
    };
    match kageha.submit_approval(&submission).await? {
        ApprovalOutcome::Decided { .. } => {}
        ApprovalOutcome::Conflict { .. } => {
            mark_approval_stale_and_refresh(db, cfg, queues, &tenant.id, &target_thread.kageha_session_id, &approval_id, Some(expected_revision), chosen.request_id.as_deref());
            return Ok(Some("This approval changed or expired before your decision was recorded. Check the latest details in Owner Desk.".into()));
        }
        ApprovalOutcome::Rejected { message, .. } => {
            return Ok(Some(message));
        }
    }
    let woken_rid = {
        let conn = lock_db(db)?;
        let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
        let status = if is_approve { "approved" } else { "denied" };
        let (rid, _) = db::resume_decision(&tx, &target_thread, "approval", Some(&approval_id), status, Some((msg, active_link_id)))
            .map_err(|e| e.to_string())?;
        tx.commit().map_err(|e| e.to_string())?;
        rid
    };
    if let Some(rid) = woken_rid {
        let (db, cfg, queues) = (db.clone(), cfg.clone(), queues.clone());
        tokio::spawn(async move {
            let _ = turn_runner::reconcile_request_by_id_with_queues(&db, &cfg, &queues, &rid).await;
        });
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn mark_approval_stale_and_refresh(
    db: &Db, cfg: &Arc<Config>, queues: &Arc<ChannelQueues>,
    tenant_id: &str, session_id: &str, approval_id: &str, expected_revision: Option<i64>, request_id: Option<&str>,
) {
    if let Ok(conn) = db.lock() {
        let _ = db::mark_pending_decision_stale(&conn, tenant_id, session_id, "approval", approval_id, expected_revision);
        if let Some(rid) = request_id {
            let _ = conn.execute("UPDATE inbound_requests SET next_check_at=?1, updated_at=?1 WHERE id=?2 AND tenant_id=?3",
                rusqlite::params![db::now_ms(), rid, tenant_id]);
        }
    }
    queues.notify(tenant_id, "update");
    if let Some(rid) = request_id.map(str::to_string) {
        let (db, cfg, queues) = (db.clone(), cfg.clone(), queues.clone());
        tokio::spawn(async move { let _ = turn_runner::reconcile_request_by_id_with_queues(&db, &cfg, &queues, &rid).await; });
    }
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
    let candidates: Vec<&ThreadRow> = threads
        .iter()
        .filter(|t| matches!(t.state.as_str(), "active" | "working" | "waiting" | "paused"))
        .take(6)
        .collect();
    if candidates.is_empty() {
        return Ok(new_topic(&msg.text));
    }

    const ACTIVE_BURST_MS: i64 = 10 * 60 * 1000;
    const WARM_CONTEXT_LIMIT: i64 = 120_000;
    const IPW_AUDIT_PROB: f64 = 0.10;
    let (topic_rows, ipw_ctx) = {
        let conn = lock_db(db)?;
        // Warm-cache burst window: stay in recent same-channel active/working thread when no
        //    competing in-flight/waiting sibling exists; freshly opened empty "New topic" binds immediately.
        let head = candidates[0];
        let recent = |t: &ThreadRow| msg.received_at - t.last_owner_at <= ACTIVE_BURST_MS;
        let fresh_new_topic = head.state == "active"
            && head.last_turn_id.is_none()
            && head.title == "New topic"
            && recent(head);
        let handoff_cue = {
            let l = msg.text.to_ascii_lowercase();
            ["browser", "handoff", "captcha", "cdp", "takeover", "take over"].iter().any(|w| l.contains(w))
        };
        let burst_eligible = head.state == "active"
            && msg.media.is_empty()
            && !handoff_cue
            && head.channel_id == msg.channel_id
            && head.peer_id == msg.peer_id
            && recent(head)
            && head.last_context_tokens.unwrap_or(0) < WARM_CONTEXT_LIMIT;
        let competing = if burst_eligible && !fresh_new_topic {
            let since_ms = msg.received_at.saturating_sub(ACTIVE_BURST_MS);
            threads.iter().any(|t| {
                t.id != head.id && matches!(t.state.as_str(), "working" | "waiting") && recent(t)
            }) || db::has_competing_recent_thread(&conn, &tenant.id, &head.id, since_ms).unwrap_or(false)
        } else {
            false
        };
        if fresh_new_topic || (burst_eligible && !competing) {
            return Ok(RouteChoice::Existing(Box::new(head.clone())));
        }

        // Model-assisted `/api/decide` topic previews (exact 4-candidate domain) + RaBitQ/IPW-ACI features.
        let presented: Vec<&ThreadRow> = candidates.iter().take(4).copied().collect();
        let any_waiting = presented.iter().any(|c| c.state == "waiting");
        let mut score_previews = Vec::with_capacity(presented.len());
        let mut tainted_flags = Vec::with_capacity(presented.len());
        let rows: Vec<Value> = presented
            .iter()
            .enumerate()
            .map(|(idx, t)| {
                let query_preview = |sql: &str, h: usize, tail: usize| -> Option<String> {
                    conn.query_row(sql, rusqlite::params![tenant.id, t.id], |r| r.get::<_, String>(0))
                        .ok()
                        .map(|s| {
                            if turn_runner::is_otp_like(&s) {
                                "[verification code redacted]".into()
                            } else {
                                excerpt_head_tail(&s, h, tail)
                            }
                        })
                };
                let is_tainted: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM inbound_requests WHERE tenant_id=?1 AND thread_id=?2 AND conversation_kind IN ('owner_forwarded','unverified'))",
                    rusqlite::params![tenant.id, t.id],
                    |r| r.get(0),
                ).unwrap_or(true);
                tainted_flags.push(is_tainted);
                let last_msg = query_preview(
                    "SELECT body FROM messages WHERE tenant_id=?1 AND thread_id=?2 ORDER BY created_at DESC LIMIT 1",
                    80, 240,
                );
                let last_user_msg = query_preview(
                    "SELECT body FROM messages WHERE tenant_id=?1 AND thread_id=?2 AND direction='in' ORDER BY created_at DESC LIMIT 1",
                    60, 140,
                )
                .filter(|u| last_msg.as_deref() != Some(u.as_str()));
                let idle_secs = (msg.received_at - t.last_owner_at).max(0) / 1000;
                let title_disp = display_title(t);
                // Never feed untrusted/forwarded thread text into local fast-path scoring.
                let mut combined = String::new();
                if !is_tainted {
                    combined.push_str(title_disp);
                    if let Some(m) = last_msg.as_deref() { combined.push(' '); combined.push_str(m); }
                    if let Some(u) = last_user_msg.as_deref() { combined.push(' '); combined.push_str(u); }
                }
                score_previews.push((combined, idle_secs, idx == 0));
                let mut row = json!({
                    "id": t.id,
                    "is_current_focus": idx == 0,
                    "title": title_disp,
                    "state": t.state,
                    "waiting_for": t.waiting_for,
                    "idle_secs": idle_secs,
                    "idle_mins": idle_secs / 60,
                    "context_tokens": t.last_context_tokens,
                    "last_message": last_msg,
                });
                if let Some(u) = last_user_msg {
                    row["last_user_message"] = json!(u);
                }
                row
            })
            .collect();

        // Covariate-stratified unconditional IPW-ACI conformal fast path:
        // disabled whenever any presented candidate is `waiting` or tainted (prevents hijacking
        // pending-question or forwarded-thread follow-ups to "new"), or if persistence fails.
        let any_tainted = tainted_flags.iter().any(|&t| t);
        let ipw_ctx = if !handoff_cue && !any_waiting && !any_tainted && msg.media.is_empty() && !score_previews.is_empty() {
            if let Ok(cal) = crate::corroborate::load_router_cal(&conn, &tenant.id, &msg.channel_id) {
                let q_thr = cal.quantile_threshold();
                let probs = crate::corroborate::score_thread_candidates(&msg.text, &score_previews);
                let singleton = crate::corroborate::conformal_singleton_choice(&cal, &probs).filter(|&idx| {
                    idx == presented.len() || presented[idx].state == "active"
                });
                if let Some(choice_idx) = singleton {
                    if rand::random::<f64>() >= IPW_AUDIT_PROB {
                        if crate::corroborate::update_router_cal_atomic(
                            &conn, &tenant.id, &msg.channel_id, 0.05, 0.05, IPW_AUDIT_PROB, false, false, None, msg.received_at,
                        ).is_ok() {
                            return Ok(if choice_idx == presented.len() {
                                new_topic(&msg.text)
                            } else {
                                RouteChoice::Existing(Box::new(presented[choice_idx].clone()))
                            });
                        }
                        None // Persistence error: fall through to /api/decide without distorted IPW weight.
                    } else {
                        Some((IPW_AUDIT_PROB, q_thr, probs))
                    }
                } else {
                    Some((1.0, q_thr, probs))
                }
            } else {
                None
            }
        } else {
            None
        };
        (rows, ipw_ctx)
    };
    let presented: Vec<&ThreadRow> = candidates.iter().take(4).copied().collect();

    let schema = json!({
        "type": "object",
        "properties": {
            "action": { "type": "string", "enum": ["continue", "new", "browser_handoff"] },
            "thread_id": { "type": ["string", "null"] },
            "title": { "type": ["string", "null"] }
        },
        "required": ["action"],
        "additionalProperties": false
    });
    let instructions = "Choose 'browser_handoff' ONLY when the current `message` itself asks to view, control, or take over a live browser (e.g. CAPTCHA, login, CDP/handoff link) — never based on older topic text, setting thread_id if a topic owns that browser. Choose 'new' for an unrelated task (especially new media or a fresh task while another topic is working, paused, or waiting). Otherwise choose 'continue' on topic 0 (is_current_focus=true) for follow-ups, clarifications, confirmations, and answers to a pending question (or another topic if clearly referenced).";
    let message_preview: String = msg.text.chars().take(300).collect();
    let input = json!({
        "message": message_preview,
        "has_attachments": !msg.media.is_empty(),
        "topics": topic_rows,
    });

    let record_audit_outcome = |chosen_idx: Option<usize>| {
        if let Some((pi_t, q_thr, ref probs)) = ipw_ctx {
            let (err, observed) = match chosen_idx.and_then(|idx| probs.get(idx).copied()) {
                Some(p) => {
                    let nonconf = (1.0 - p).clamp(0.0, 1.0);
                    (nonconf > q_thr, Some(nonconf))
                }
                None => (true, None),
            };
            if let Ok(conn) = lock_db(db) {
                let _ = crate::corroborate::update_router_cal_atomic(
                    &conn, &tenant.id, &msg.channel_id, 0.05, 0.05, pi_t, true, err, observed, msg.received_at,
                );
            }
        }
    };

    if let Some(val) = kageha
        .decide("route", instructions, input, schema, &[], 5000)
        .await
        .ok()
        .filter(|r| r.is_ok())
        .and_then(|r| r.value)
    {
        match val["action"].as_str() {
            Some("browser_handoff") => {
                record_audit_outcome(None);
                let tid = val["thread_id"]
                    .as_str()
                    .filter(|id| presented.iter().any(|t| t.id == *id))
                    .map(str::to_string);
                return Ok(RouteChoice::BrowserHandoff { thread_id: tid });
            }
            Some("new") => {
                record_audit_outcome(Some(presented.len()));
                let title = val["title"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| summarize_title(&msg.text));
                return Ok(RouteChoice::New { title, message: msg.text.clone() });
            }
            Some("continue") => {
                if let Some(tid) = val["thread_id"].as_str() {
                    if let Some((pos, found)) = presented.iter().enumerate().find(|(_, t)| t.id == tid) {
                        record_audit_outcome(Some(pos));
                        return Ok(RouteChoice::Existing(Box::new((*found).clone())));
                    }
                }
                record_audit_outcome(None);
            }
            _ => {
                record_audit_outcome(None);
            }
        }
    } else {
        record_audit_outcome(None);
    }

    // Safe fallback if classifier is unavailable: never hijack paused threads or pending approval/handoff waits.
    let waiting_non_question = candidates[0].state == "waiting"
        && !candidates[0].waiting_for.as_deref().is_some_and(|w| w.starts_with("question:"));
    if candidates[0].state == "paused" || waiting_non_question {
        return Ok(new_topic(&msg.text));
    }
    Ok(RouteChoice::Existing(Box::new(candidates[0].clone())))
}

fn excerpt_head_tail(s: &str, head: usize, tail: usize) -> String {
    let t = s.trim();
    if t.len() <= head + tail + 5 || t.chars().count() <= head + tail + 5 {
        return t.to_string();
    }
    let hb = t.char_indices().nth(head).map_or(t.len(), |(i, _)| i);
    let tb = if tail == 0 { t.len() } else { t.char_indices().rev().nth(tail - 1).map_or(0, |(i, _)| i) };
    format!("{} ... {}", &t[..hb], &t[tb..])
}

fn text_parts<'a>(page: &'a renderer::RenderedReply, key: &str) -> Vec<outbound_gate::ReplyPart<'a>> {
    page.chunks.iter().enumerate()
        .map(|(idx, chunk)| (Some(format!("{key}:part:{idx}")), chunk.as_str(), &[] as &[Value])).collect()
}

// Advance the exact answer and enqueue its page together. Quoting an older
// answer must never consume the continuation of the current focused topic.
fn deliver_more(ctx: &ControlCtx<'_>, req: &db::InboundRequestRow) -> Result<Option<String>, String> {
    let ControlCtx { db, tenant, msg, threads, .. } = *ctx;
    let conn = lock_db(db)?;
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    let (tid, mid, rest) = if let Some(external) = &msg.reply_to_external_id {
        let Some(m) = db::quoted_message(&tx, &tenant.id, &msg.channel_id, &msg.provider_account, &msg.peer_id, external)
            .map_err(|e| e.to_string())? else { return Ok(None) };
        let rest = tx.query_row("SELECT pending_rest FROM messages WHERE id=?1", [&m.message_id], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        (m.thread_id, Some(m.message_id), rest)
    } else {
        let Some(t) = threads.first().filter(|t| t.pending_rest.is_some()) else { return Ok(None) };
        tx.query_row("SELECT id, pending_message_id, pending_rest FROM threads WHERE tenant_id=?1 AND id=?2",
            rusqlite::params![tenant.id, t.id], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, Option<String>>(2)?)))
            .map_err(|e| e.to_string())?
    };
    let Some(rest) = rest.filter(|r| !r.is_empty()) else { return Ok(None) };
    let page = renderer::render_for_channel(&msg.channel_id, &rest);
    let reply = page.chunks.join("\n\n");
    let now = db::now_ms();
    tx.execute("UPDATE messages SET pending_rest=?1 WHERE tenant_id=?2 AND id=?3",
        rusqlite::params![page.remainder, tenant.id, mid]).map_err(|e| e.to_string())?;
    tx.execute("UPDATE threads SET pending_rest=?1, updated_at=?2 WHERE id=?3 AND pending_message_id IS ?4",
        rusqlite::params![page.remainder, now, tid, mid]).map_err(|e| e.to_string())?;
    finish_inbound(&tx, req, Some(&tenant.id), "finished", "verified", &reply, now)?;
    let meta = DeliveryMeta {
        message_id: mid.as_deref(), destination_link_id: ctx.active_link_id,
        provider_account: &msg.provider_account, ..Default::default()
    };
    let key = format!("ctrl:{}:{}", tenant.id, req.id);
    outbound_gate::enqueue_parts(&tx, ctx.cfg, tenant, (&msg.channel_id, &msg.peer_id, Some(&tid)),
        meta, MessageCategory::Reply, &text_parts(&page, &key))?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(Some(reply))
}

fn deliver_direct_reply(
    ctx: &ControlCtx<'_>, req: &db::InboundRequestRow, dedupe: &str, reply: &str,
) -> Result<(), String> {
    let ControlCtx { db, cfg, tenant, msg, active_link_id, .. } = *ctx;
    let conn = lock_db(db)?;
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    let summary = if reply.contains("/desk/#magic=") {
        "Sent a one-time Personal Desk sign-in link."
    } else {
        reply
    };
    finish_inbound(&tx, req, Some(&tenant.id), "finished", "verified", summary, db::now_ms())?;
    let (thread_id, message_id) = if msg.channel_id == "desk" {
        let tid = match req.thread_id.as_deref() {
            Some(bound) => bound.to_string(),
            None => match db::list_threads_for_tenant(&tx, &tenant.id, 1).map_err(|e| e.to_string())?.pop() {
                Some(t) => t.id,
                None => db::ensure_desk_system_thread(&tx, &tenant.id).map_err(|e| e.to_string())?,
            },
        };
        db::record_message(&tx, &tenant.id, &tid, "desk", None, "in", &msg.text, &[], None).map_err(|e| e.to_string())?;
        let mid = db::record_message(&tx, &tenant.id, &tid, "desk", None, "out", reply, &[], None).map_err(|e| e.to_string())?;
        (Some(tid), Some(mid))
    } else {
        (None, None)
    };
    let rendered = renderer::render_for_channel(&msg.channel_id, reply);
    let meta = DeliveryMeta {
        message_id: message_id.as_deref(), destination_link_id: active_link_id,
        provider_account: &msg.provider_account, ..Default::default()
    };
    outbound_gate::enqueue_parts(&tx, cfg, tenant, (&msg.channel_id, &msg.peer_id, thread_id.as_deref()),
        meta, MessageCategory::Reply, &text_parts(&rendered, dedupe))?;
    tx.commit().map_err(|e| e.to_string())
}

pub fn summarize_title(text: &str) -> String {
    let title = compact_text(text, 48);
    if title.is_empty() { "Conversation".into() } else { title }
}

fn display_title(t: &ThreadRow) -> &str {
    let trimmed = t.title.trim();
    if trimmed.is_empty() { "current topic" } else { trimmed }
}

pub fn format_local_time(millis: i64, timezone: &str) -> String {
    let ts = jiff::Timestamp::from_millisecond(millis).unwrap_or_else(|_| jiff::Timestamp::now());
    let tz = jiff::tz::TimeZone::get(timezone).unwrap_or(jiff::tz::TimeZone::UTC);
    let z = tz.to_datetime(ts);
    format!("{:04}-{:02}-{:02} {:02}:{:02} ({timezone})", z.year(), z.month(), z.day(), z.hour(), z.minute())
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
        InboundMessage { received_at, ..InboundMessage::new("default", channel_id, "peer-1", text) }
    }

    #[tokio::test]
    async fn shared_telegram_admission_scopes_typing_to_guard_lifetime() {
        let db = db::open_memory().unwrap();
        let mut cfg = Config::from_env();
        cfg.telegram.bot_token = Some("7:test".into());
        let msg = make_inbound("telegram", "hello", db::now_ms()).with_context("7", vec![], false);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tenant, req) = {
            let conn = db.lock().unwrap();
            let tenant = db::ensure_default_tenant(&conn, &url, "", "UTC", 0, 0).unwrap();
            let db::IntakeOutcome::Created(row) = crate::api::record_inbound(&conn, &msg).unwrap() else { panic!() };
            conn.execute("INSERT INTO verified_channel_links(id,tenant_id,channel_id,provider_account,peer_id,display_label,status,verified_at,updated_at)
                          VALUES ('tg','default','telegram','7','peer-1','Phone','active',1,1)", []).unwrap();
            (tenant, claim_inline(&conn, &row.id).unwrap().unwrap())
        };
        assert!(turn_runner::verified_typing(&db, &cfg, &tenant, &req).is_none());
        // Poll through admission to the pending session call, then cancel before any Telegram I/O.
        let mut turn = Box::pin(handle_durable_inbound_leased(db.clone(), Arc::new(cfg), Default::default(), req, msg));
        tokio::select! {
            biased;
            result = &mut turn => panic!("unexpected settlement: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(Arc::strong_count(&db), 3); // test, leased turn, typing task
        drop(turn);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while Arc::strong_count(&db) > 1 { tokio::task::yield_now().await; }
        }).await.expect("typing survived turn cancellation");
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
        let addr = crate::integration_tests::spawn_router(mock).await;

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
            _ => panic!("expected RouteChoice::New"),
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
        let addr = crate::integration_tests::spawn_router(mock).await;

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
        match choose_thread(&db, &tenant, &kageha, &msg, std::slice::from_ref(&active_ok)).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_ok"),
            _ => panic!("expected warm-cache hit"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 0);

        // 1b. Browser/handoff cues bypass the warm-cache shortcut so `/api/decide` can route BrowserHandoff.
        let ho_msg = make_inbound("telegram", "send me browser handoff", now);
        let _ = choose_thread(&db, &tenant, &kageha, &ho_msg, &[active_ok]).await.unwrap();
        assert_eq!(decide_calls.load(Ordering::SeqCst), 1);
        decide_calls.store(0, Ordering::SeqCst);

        // 2. Paused thread -> invokes /api/decide; fallback opens new topic (never hijacks paused).
        let paused = base_thread("t_paused", "telegram", "paused", None, Some(5_000));
        assert!(matches!(choose_thread(&db, &tenant, &kageha, &msg, &[paused]).await.unwrap(), RouteChoice::New { .. }));
        assert_eq!(decide_calls.load(Ordering::SeqCst), 1);

        // 3. Cross-channel active thread -> invokes /api/decide; fallback preserves continuity even at 45K.
        let cross_ch = base_thread("t_desk", "desk", "active", None, Some(45_000));
        match choose_thread(&db, &tenant, &kageha, &msg, &[cross_ch]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_desk"),
            _ => panic!("expected cross-channel continuity on fallback"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 2);

        // 4. Very heavy (>120K) active thread -> invokes /api/decide; fallback STILL preserves continuity.
        let heavy = base_thread("t_heavy", "telegram", "active", None, Some(150_000));
        match choose_thread(&db, &tenant, &kageha, &msg, &[heavy]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_heavy"),
            _ => panic!("expected continuity on heavy active thread fallback"),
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
            _ => panic!("expected fallback to continue waiting question thread"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 5);

        // 7. Older idle `active` sibling does NOT break same-channel warm burst (0 /api/decide calls),
        //    whereas a recent `working` or `waiting` sibling DOES trigger `/api/decide`.
        let t_b = base_thread("t_b", "telegram", "active", None, Some(10_000));
        let t_old_idle = base_thread("t_idle", "desk", "active", None, Some(10_000));
        match choose_thread(&db, &tenant, &kageha, &msg, &[t_b.clone(), t_old_idle]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_b"),
            _ => panic!("older idle active sibling must not break warm burst"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 5);

        let t_a = base_thread("t_a", "desk", "working", None, Some(10_000));
        let _ = choose_thread(&db, &tenant, &kageha, &msg, &[t_b, t_a.clone()]).await.unwrap();
        assert_eq!(decide_calls.load(Ordering::SeqCst), 6);

        let mut fresh = base_thread("t_fresh", "desk", "active", None, None);
        fresh.title = "New topic".into();
        match choose_thread(&db, &tenant, &kageha, &msg, &[fresh, t_a]).await.unwrap() {
            RouteChoice::Existing(t) => assert_eq!(t.id, "t_fresh"),
            _ => panic!("expected fresh New topic to bind directly across channels"),
        }
        assert_eq!(decide_calls.load(Ordering::SeqCst), 6);

        // 8. Working thread or inbound media bypasses warm burst so unrelated tasks / browser requests route via /api/decide.
        let working_head = base_thread("t_work", "telegram", "working", None, Some(10_000));
        let _ = choose_thread(&db, &tenant, &kageha, &msg, &[working_head]).await.unwrap();
        assert_eq!(decide_calls.load(Ordering::SeqCst), 7);

        let mut media_msg = make_inbound("telegram", "edit this video", now);
        media_msg.media = vec![json!({"kind": "video", "url": "https://example.com/v.mp4", "mime": "video/mp4", "filename": "v.mp4"})];
        let active_idle = base_thread("t_idle2", "telegram", "active", None, Some(10_000));
        let _ = choose_thread(&db, &tenant, &kageha, &media_msg, &[active_idle]).await.unwrap();
        assert_eq!(decide_calls.load(Ordering::SeqCst), 8);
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
            .route("/api/permissions", post(|| async { Json(json!({"ok": true})) }))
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
        let addr = crate::integration_tests::spawn_router(mock).await;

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
            received_at: now + 1000, sender_id: Some("owner".into()),
            ..InboundMessage::new("default", "desk", "owner", "new topic")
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
                Some("desk_q1"), None, "need them by friday", &[], None, now + 2000,
            ).unwrap();
            let orig_id = match orig { db::IntakeOutcome::Created(r) => r.id, db::IntakeOutcome::Duplicate(r) => r.id };
            conn.execute(
                "UPDATE inbound_requests SET thread_id=?1, kageha_session_id='sess_new_1', turn_id='turn_q1',
                 admission_state='waiting', waiting_for='question:q_t48', waiting_id='q_t48' WHERE id=?2",
                rusqlite::params![new_tid, orig_id],
            ).unwrap();
        }
        let tg_ans = InboundMessage {
            received_at: now + 3000, sender_id: Some("991001".into()), external_msg_id: Some("tg_ans_1".into()),
            ..InboundMessage::new("default", "telegram", "991001", "ok what will we actually pay all in")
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

    #[tokio::test]
    async fn list_and_cancel_reminders_use_kageha_schedules_only() {
        use axum::{extract::State, routing::get, Json, Router};
        let deleted: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let deleted_c = deleted.clone();
        let mock = Router::new()
            .route(
                "/api/schedules",
                get(|| async {
                    Json(json!({
                        "schedules": [
                            {"id": "rem_1", "kind": "reminder", "name": "Dentist checkup", "active": true, "next_run": "2026-07-01T14:00:00Z"},
                            {"id": "sched_2", "kind": "schedule_run", "name": "Daily brief", "active": true}
                        ]
                    }))
                })
                .post(|State(log): State<Arc<Mutex<Vec<String>>>>, Json(body): Json<Value>| async move {
                    if body["op"] == "delete" {
                        if let Some(id) = body["id"].as_str() {
                            log.lock().unwrap().push(id.to_string());
                        }
                    }
                    Json(json!({"ok": true}))
                }),
            )
            .with_state(deleted_c);
        let addr = crate::integration_tests::spawn_router(mock).await;

        let dir = tempfile::tempdir().unwrap();
        let db = db::open(&dir.path().join("yori.sqlite")).unwrap();
        let cfg = Arc::new(Config::from_env());
        let tenant = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &format!("http://{addr}"), "tok", "UTC", 22, 8).unwrap()
        };
        let kageha = KagehaClient::for_tenant(&cfg, &tenant);
        let msg = make_inbound("desk", "reminders", db::now_ms());
        let ctx = ControlCtx {
            db: &db,
            queues: &Arc::new(ChannelQueues::default()),
            cfg: &cfg,
            tenant: &tenant,
            kageha: &kageha,
            msg: &msg,
            threads: &[],
            active_link_id: None,
        };

        let listed = execute_control(&ctx, ControlCommand::ListReminders).await.unwrap().unwrap();
        assert!(listed.contains("[rem_1] Dentist checkup"));
        assert!(!listed.contains("Daily brief"));

        let cancelled = execute_control(&ctx, ControlCommand::CancelReminder("dentist".into()))
            .await
            .unwrap()
            .unwrap();
        assert!(cancelled.contains("Cancelled Kageha schedule \"Dentist checkup\" (rem_1)."));
        assert_eq!(*deleted.lock().unwrap(), vec!["rem_1".to_string()]);
    }

    #[test]
    fn live_plan_monotonic_revision_eviction_and_sse_allowlist() {
        let queues = ChannelQueues::default();
        let (tx, mut rx) = tokio::sync::broadcast::channel(16);
        queues.attach_events(tx);

        let mk = |turn: &str, rev: i64, done: usize| LivePlan {
            thread_id: "thr_1".into(),
            session_id: "sess_1".into(),
            turn_id: turn.into(),
            revision: rev,
            focus: Some(format!("Step {rev}")),
            done,
            total: 3,
            steps: vec![LivePlanStep { title: "Check terms".into(), status: "done".into() }],
            updated_ms: Some(1000 + rev),
            finished_ms: None,
        };

        assert!(queues.update_live_plan("default", mk("turn_1", 1, 0)));
        assert!(queues.update_live_plan("default", mk("turn_1", 2, 1)));
        // Stale or duplicate revision on the same turn is ignored!
        assert!(!queues.update_live_plan("default", mk("turn_1", 2, 1)));
        assert!(!queues.update_live_plan("default", mk("turn_1", 1, 0)));
        assert_eq!(queues.live_plans_for_tenant("default").get("thr_1").unwrap().revision, 2);

        // New turn starts cleanly at revision 1
        assert!(queues.update_live_plan("default", mk("turn_2", 1, 0)));
        assert_eq!(queues.live_plans_for_tenant("default").get("thr_1").unwrap().turn_id, "turn_2");

        // Non-allowlisted SSE event is dropped
        queues.emit_event(crate::api::DeskEvent::simple("default", "raw_internal_debug"));

        // Eviction removes entry and emits cleared event
        queues.clear_live_plan("default", "thr_1");
        assert!(queues.live_plans_for_tenant("default").is_empty());

        let mut seen = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            seen.push((ev.kind, ev.payload));
        }
        assert_eq!(seen.len(), 4);
        assert!(seen.iter().all(|(k, _)| *k == "task_plan"));
        assert!(seen.last().unwrap().1.as_deref().unwrap().contains("\"cleared\":true"));
    }

    #[test]
    fn channel_queues_evicts_idle_locks_and_preserves_held_locks() {
        let queues = ChannelQueues::default();
        let active_holder = queues.lock_for("default", "telegram", "active_peer");
        for i in 0..80 {
            let _ephemeral = queues.lock_for("default", "telegram", &format!("idle_{i}"));
        }
        // Trigger GC after idle locks dropped; map shrinks to active + newly inserted entry.
        let _latest = queues.lock_for("default", "telegram", "final_peer");
        let map = queues.locks.lock().unwrap();
        assert!(map.len() <= 20, "idle locks must be reclaimed; remaining: {}", map.len());
        assert!(map.contains_key("peer:default:telegram:active_peer"));
        drop(map);
        drop(active_holder);
    }

    #[tokio::test]
    async fn calibrated_router_never_hijacks_waiting_question_to_new_topic() {
        use axum::{routing::post, Json, Router};
        let db = db::open_memory().unwrap();
        let (tenant, mut thr) = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
            let thr = db::create_thread(&conn, "default", "desk", "owner", "s_w", "Book flight").unwrap();
            db::update_thread_state(&conn, &thr.id, "waiting", Some("question:q_1"), None).unwrap();
            let cal = crate::corroborate::IpwAciState { alpha_t: 0.05, scores: vec![0.02; 20] };
            crate::corroborate::save_router_cal(&conn, "default", "desk", &cal, 1000).unwrap();
            (db::get_tenant(&conn, "default").unwrap().unwrap(), thr)
        };
        thr.state = "waiting".into();
        thr.waiting_for = Some("question:q_1".into());
        let tid_resp = thr.id.clone();
        let app = Router::new().route("/api/decide", post(move || {
            let tid = tid_resp.clone();
            async move { Json(json!({ "ok": true, "value": { "action": "continue", "thread_id": tid } })) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
        let kageha = KagehaClient::new(format!("http://{addr}"), String::new());
        let msg = InboundMessage::new("default", "desk", "owner", "yes");
        for _ in 0..8 {
            match choose_thread(&db, &tenant, &kageha, &msg, std::slice::from_ref(&thr)).await.unwrap() {
                RouteChoice::Existing(t) => assert_eq!(t.id, thr.id),
                other => panic!("waiting question answer was hijacked: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn live_provenance_downgrade_persists_and_stays_excluded_from_future_history() {
        use axum::{routing::post, Json, Router};
        let app = Router::new()
            .route("/api/sessions", post(|| async { Json(json!({"session_id": "sess_fwd"})) }))
            .route("/api/permissions", post(|| async { Json(json!({"ok": true})) }))
            .route("/api/chat", post(|| async { (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "stop") }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });

        let db = db::open_memory().unwrap();
        let kageha_url = format!("http://{addr}");
        let mut cfg = Config::from_env();
        cfg.kageha_url = Some(kageha_url.clone());
        let req = {
            let conn = db.lock().unwrap();
            db::ensure_default_tenant(&conn, &kageha_url, "", "UTC", 0, 0).unwrap();
            let db::IntakeOutcome::Created(inserted) = db::record_inbound_request(
                &conn, "default", "desk", "", "owner", None, "DOWNGRADED_FWD_PAYLOAD_777", &[], None, 1000,
            ).unwrap() else { panic!("expected new inbound request") };
            claim_inline(&conn, &inserted.id).unwrap().unwrap()
        };
        assert_eq!(req.conversation_kind, "private");
        let mut msg = InboundMessage::new("default", "desk", "owner", "DOWNGRADED_FWD_PAYLOAD_777");
        msg.conversation_kind = "owner_forwarded".into();
        let _ = handle_durable_inbound_leased(
            db.clone(), Arc::new(cfg), Arc::new(ChannelQueues::default()), req.clone(), msg,
        ).await;

        {
            let conn = db.lock().unwrap();
            let persisted: String = conn.query_row(
                "SELECT conversation_kind FROM inbound_requests WHERE id=?1",
                rusqlite::params![req.id], |r| r.get(0),
            ).unwrap();
            assert_eq!(persisted, "owner_forwarded");
            let auth = crate::corroborate::snapshot_auth_candidates(&conn, "default", "other_thread");
            let recent = crate::corroborate::snapshot_recent_owner_requests(&conn, "default", "other_thread");
            assert!(!auth.iter().any(|c| c.body.contains("DOWNGRADED_FWD_PAYLOAD_777")));
            assert!(!recent.iter().any(|r| r.body.contains("DOWNGRADED_FWD_PAYLOAD_777")));
        }

        // Also verify downgrade persists BEFORE fallible session creation (HTTP 500 on /api/sessions).
        let app_fail = Router::new()
            .route("/api/sessions", post(|| async { (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "fail_sess") }));
        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = l2.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l2, app_fail).await.unwrap(); });
        let url2 = format!("http://{addr2}");
        let mut cfg2 = Config::from_env();
        cfg2.kageha_url = Some(url2.clone());
        let req2 = {
            let conn = db.lock().unwrap();
            conn.execute("UPDATE tenants SET kageha_url=?1 WHERE id='default'", rusqlite::params![url2]).unwrap();
            let db::IntakeOutcome::Created(inserted) = db::record_inbound_request(
                &conn, "default", "desk", "", "owner", None, "FAILED_SESS_FWD_888", &[], None, 1001,
            ).unwrap() else { panic!("expected new inbound request") };
            claim_inline(&conn, &inserted.id).unwrap().unwrap()
        };
        let mut msg2 = InboundMessage::new("default", "desk", "owner", "FAILED_SESS_FWD_888");
        msg2.conversation_kind = "owner_forwarded".into();
        let _ = handle_durable_inbound_leased(
            db.clone(), Arc::new(cfg2), Arc::new(ChannelQueues::default()), req2.clone(), msg2,
        ).await;
        let conn = db.lock().unwrap();
        let persisted2: String = conn.query_row(
            "SELECT conversation_kind FROM inbound_requests WHERE id=?1",
            rusqlite::params![req2.id], |r| r.get(0),
        ).unwrap();
        assert_eq!(persisted2, "owner_forwarded", "downgrade must persist even when session creation fails");
    }
}
