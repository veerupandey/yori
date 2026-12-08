use crate::config::Config;
use crate::db::{self, Db, Tenant, ThreadRow};
use crate::kageha::KagehaClient;
use crate::outbound_gate::{self, MessageCategory, OutboundRequest};
use crate::renderer;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const POLL_INTERVAL_MS: u64 = 450;
const MAX_POLL_DURATION_SECS: u64 = 180;
const MAX_BG_POLL_DURATION_SECS: u64 = 900;

pub async fn run_turn(
    db: Db,
    cfg: Arc<Config>,
    tenant: Tenant,
    kageha: KagehaClient,
    thread: ThreadRow,
    prompt: String,
    media: Vec<Value>,
) -> Result<String, String> {
    // Bridge local/Files-Shelf attachments into Kageha session uploads so Kageha accepts them.
    let mut kageha_attachments: Vec<Value> = Vec::new();
    for item in &media {
        if let Some(token) = item["token"].as_str().filter(|s| !s.is_empty()) {
            let meta: Option<(String, String, String)> = db.lock().ok().and_then(|conn| {
                conn.query_row(
                    "SELECT filename, mime_type, path FROM media_blobs WHERE token=?1 AND tenant_id=?2",
                    rusqlite::params![token, tenant.id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .ok()
            });
            if let Some((filename, mime, path)) = meta {
                if let Ok(bytes) = tokio::fs::read(&path).await {
                    if let Ok(pinned) = kageha
                        .upload_session_file(&thread.kageha_session_id, &filename, &mime, bytes)
                        .await
                    {
                        kageha_attachments.push(json!(pinned));
                    }
                }
            }
        } else if let Some(path) = item["path"].as_str().or_else(|| item.as_str()) {
            kageha_attachments.push(json!(path));
        }
    }

    let personal_context = json!({
        "channel": thread.channel_id,
        "peer_id": thread.peer_id,
        "thread_id": thread.id,
        "timezone": tenant.timezone,
    });

    let send_resp = kageha
        .send_chat(
            &thread.kageha_session_id,
            &prompt,
            &cfg.channel_models,
            cfg.media_model.as_deref(),
            &kageha_attachments,
            Some(personal_context),
        )
        .await?;

    let turn_id = send_resp["turn_id"]
        .as_str()
        .or_else(|| send_resp["id"].as_str())
        .map(str::to_string);

    {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        db::update_thread_state(&conn, &thread.id, "working", None, turn_id.as_deref())
            .map_err(|e| e.to_string())?;
    }

    if let Some(answer) = send_resp["answer"]
        .as_str()
        .or_else(|| send_resp["reply"].as_str())
        .filter(|s| !s.trim().is_empty())
    {
        return finish_turn(&db, &cfg, &tenant, &thread, answer, &[]).await;
    }

    let after = send_resp["after_sequence"]
        .as_i64()
        .unwrap_or(thread.last_event_seq);
    poll_until_settled(db, cfg, tenant, kageha, thread, turn_id, after).await
}

/// Polls Kageha session events with `include_live=decisions` until a turn finishes or pauses
/// for approval, question (`ask_human`), or browser handoff. Reused after approval/question replies.
pub async fn poll_until_settled(
    db: Db,
    cfg: Arc<Config>,
    tenant: Tenant,
    kageha: KagehaClient,
    thread: ThreadRow,
    turn_id: Option<String>,
    after: i64,
) -> Result<String, String> {
    match poll_with_budget(
        &db,
        &cfg,
        &tenant,
        &kageha,
        &thread,
        turn_id.as_deref(),
        after,
        MAX_POLL_DURATION_SECS,
    )
    .await?
    {
        PollOutcome::Settled(reply) => Ok(reply),
        PollOutcome::TimedOut(last_seq) => {
            let timeout_msg = "Still working on this in the background — check Owner Desk for live progress, and I'll follow up here once it finishes.";
            {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                let _ = conn.execute(
                    "UPDATE threads SET last_event_seq=?1 WHERE id=?2",
                    rusqlite::params![last_seq, thread.id],
                );
                let _ = db::record_message(
                    &conn,
                    &tenant.id,
                    &thread.id,
                    &thread.channel_id,
                    None,
                    "out",
                    timeout_msg,
                    &[],
                    None,
                );
                let _ = outbound_gate::enqueue_gated(
                    &conn,
                    &OutboundRequest {
                        tenant: &tenant,
                        channel_id: &thread.channel_id,
                        peer_id: &thread.peer_id,
                        thread_id: Some(&thread.id),
                        category: MessageCategory::Reply,
                        dedupe_key: None,
                        body: timeout_msg,
                        media: &[],
                        source_due_at: None,
                        proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                    },
                    db::now_ms(),
                );
            }
            tokio::spawn(async move {
                let bg = poll_with_budget(
                    &db,
                    &cfg,
                    &tenant,
                    &kageha,
                    &thread,
                    turn_id.as_deref(),
                    last_seq,
                    MAX_BG_POLL_DURATION_SECS,
                )
                .await;
                let notice = match bg {
                    Ok(PollOutcome::Settled(_)) => None,
                    Ok(PollOutcome::TimedOut(final_seq)) => {
                        if let Ok(conn) = db.lock() {
                            let _ = conn.execute(
                                "UPDATE threads SET last_event_seq=?1 WHERE id=?2",
                                rusqlite::params![final_seq, thread.id],
                            );
                        }
                        Some(
                            "This background task is still running past the live wait window. Check Owner Desk for its latest status."
                                .to_string(),
                        )
                    }
                    Err(err) => {
                        let short: String = err.chars().take(160).collect();
                        Some(format!(
                            "Background monitoring hit an error ({short}). Check Owner Desk for details."
                        ))
                    }
                };
                if let Some(body) = notice {
                    if let Ok(conn) = db.lock() {
                        let _ = db::record_message(
                            &conn,
                            &tenant.id,
                            &thread.id,
                            &thread.channel_id,
                            None,
                            "out",
                            &body,
                            &[],
                            None,
                        );
                        let _ = outbound_gate::enqueue_gated(
                            &conn,
                            &OutboundRequest {
                                tenant: &tenant,
                                channel_id: &thread.channel_id,
                                peer_id: &thread.peer_id,
                                thread_id: Some(&thread.id),
                                category: MessageCategory::Reply,
                                dedupe_key: None,
                                body: &body,
                                media: &[],
                                source_due_at: None,
                                proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                            },
                            db::now_ms(),
                        );
                    }
                }
            });
            Ok(timeout_msg.into())
        }
    }
}

enum PollOutcome {
    Settled(String),
    TimedOut(i64),
}

#[allow(clippy::too_many_arguments)]
async fn poll_with_budget(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    thread: &ThreadRow,
    turn_id: Option<&str>,
    mut after: i64,
    max_secs: u64,
) -> Result<PollOutcome, String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(max_secs);
    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let mut final_text = String::new();
    let mut narrative_chunks: Vec<String> = Vec::new();
    let mut error_text: Option<String> = None;
    let mut attachments: Vec<Value> = Vec::new();
    let mut saw_done_event = false;

    while tokio::time::Instant::now() < deadline {
        let page = kageha
            .poll_events(&thread.kageha_session_id, turn_id, after, 100)
            .await?;

        if let Some(next_after) = page["next_after"].as_i64() {
            after = after.max(next_after);
        }

        if let Some(events) = page["events"].as_array() {
            for ev in events {
                if let Some(seq) = ev["sequence"].as_i64().or_else(|| ev["seq"].as_i64()) {
                    after = after.max(seq);
                }
                let kind = ev["kind"]
                    .as_str()
                    .or_else(|| ev["type"].as_str())
                    .unwrap_or("");
                let payload = ev.get("payload").unwrap_or(ev);
                match kind {
                    "done" | "assistant_message" | "answer" | "final" | "turn_completed" => {
                        if kind == "done" {
                            saw_done_event = true;
                            if let Some(cause) = payload["failure_cause"]
                                .as_str()
                                .filter(|s| !s.trim().is_empty())
                            {
                                error_text = Some(cause.to_string());
                            }
                            for key in ["turn_artifacts", "artifacts"] {
                                if let Some(arr) = payload[key].as_array() {
                                    for item in arr {
                                        if let Some(p) =
                                            item.as_str().or_else(|| item["path"].as_str())
                                        {
                                            let name = p.rsplit('/').next().unwrap_or("artifact");
                                            attachments.push(json!({ "path": p, "name": name }));
                                        }
                                    }
                                }
                            }
                        }
                        if let Some(text) = payload["message"]
                            .as_str()
                            .or_else(|| payload["answer"].as_str())
                            .or_else(|| payload["content"].as_str())
                            .or_else(|| payload["text"].as_str())
                            .or_else(|| ev["answer"].as_str())
                            .or_else(|| ev["content"].as_str())
                            .or_else(|| ev["text"].as_str())
                            .filter(|s| !s.trim().is_empty())
                        {
                            final_text = text.to_string();
                        }
                    }
                    "assistant_narrative" => {
                        if let Some(text) =
                            payload["text"].as_str().filter(|s| !s.trim().is_empty())
                        {
                            narrative_chunks.push(text.to_string());
                        }
                    }
                    "error" => {
                        if let Some(msg) = payload["error"]
                            .as_str()
                            .or_else(|| payload["message"].as_str())
                            .or_else(|| ev["error"].as_str())
                        {
                            error_text = Some(msg.to_string());
                        }
                    }
                    "ask_human" | "question" => {
                        let qid = payload["approval_id"]
                            .as_str()
                            .or_else(|| payload["question_id"].as_str())
                            .or_else(|| payload["id"].as_str())
                            .unwrap_or("pending");
                        let q = payload["question"]
                            .as_str()
                            .or_else(|| payload["prompt"].as_str())
                            .or_else(|| payload["content"].as_str())
                            .or_else(|| ev["question"].as_str())
                            .unwrap_or("I need a quick answer to continue.");
                        let link = desk_link(
                            &public_url,
                            &thread.kageha_session_id,
                            turn_id,
                            "question",
                            None,
                        );
                        let body = format!("{q}\n\nReply here or open Owner Desk: {link}");
                        return emit_waiting(
                            db,
                            cfg,
                            tenant,
                            thread,
                            turn_id,
                            after,
                            &format!("question:{qid}"),
                            MessageCategory::Question,
                            &format!("q:{qid}"),
                            &body,
                        )
                        .map(PollOutcome::Settled);
                    }
                    "deliverable" | "attachment" => {
                        if let Some(path) = payload["path"]
                            .as_str()
                            .or_else(|| payload["url"].as_str())
                            .or_else(|| ev["path"].as_str())
                            .or_else(|| ev["url"].as_str())
                        {
                            attachments.push(json!({
                                "url": path,
                                "name": payload["name"].as_str().or_else(|| ev["name"].as_str()).unwrap_or("file")
                            }));
                        }
                    }
                    _ => {}
                }
            }
        }

        // Inspect live decisions (approvals, ask_human questions, and browser handoffs)
        let live = &page["live"];
        if let Some(pending) = live.get("pending_approval").filter(|v| v.is_object()) {
            let aid = pending["approval_id"]
                .as_str()
                .or_else(|| pending["id"].as_str())
                .unwrap_or("pending");
            let is_question =
                pending["action"].as_str() == Some("ask_human") || aid.starts_with("question-");
            if is_question {
                let q = pending["question"]
                    .as_str()
                    .or_else(|| pending["detail"].as_str())
                    .unwrap_or("I need a quick answer to continue.");
                let opts = pending["options"]
                    .as_array()
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|o| o.as_str().or_else(|| o["label"].as_str()))
                            .collect::<Vec<_>>()
                    })
                    .filter(|v| !v.is_empty())
                    .map(|v| format!("\nOptions: {}", v.join(" · ")))
                    .unwrap_or_default();
                let link = desk_link(
                    &public_url,
                    &thread.kageha_session_id,
                    turn_id,
                    "question",
                    None,
                );
                let body = format!("{q}{opts}\n\nReply here or open Owner Desk: {link}");
                return emit_waiting(
                    db,
                    cfg,
                    tenant,
                    thread,
                    turn_id,
                    after,
                    &format!("question:{aid}"),
                    MessageCategory::Question,
                    &format!("q:{aid}"),
                    &body,
                )
                .map(PollOutcome::Settled);
            }
            let detail = pending["detail"]
                .as_str()
                .or_else(|| pending["action"].as_str())
                .unwrap_or("Action requires your approval");
            let link = desk_link(
                &public_url,
                &thread.kageha_session_id,
                turn_id,
                "approval",
                None,
            );
            let body = format!(
                "Approval needed: {detail}\nReply \"approve\" or \"deny\", or review in Owner Desk: {link}"
            );
            return emit_waiting(
                db,
                cfg,
                tenant,
                thread,
                turn_id,
                after,
                &format!("approval:{aid}"),
                MessageCategory::Approval,
                &format!("approval:{aid}"),
                &body,
            )
            .map(PollOutcome::Settled);
        }

        if let Some(first) = live
            .get("browser_handoffs")
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
        {
            let reason = first["reason"]
                .as_str()
                .or_else(|| first["summary"].as_str())
                .unwrap_or("Sign-in or verification is needed in the browser.");
            let link = desk_link(
                &public_url,
                &thread.kageha_session_id,
                turn_id,
                "browser",
                Some("browser"),
            );
            let body = format!("Browser handoff needed: {reason}\nOpen Owner Desk: {link}");
            return emit_waiting(
                db,
                cfg,
                tenant,
                thread,
                turn_id,
                after,
                "browser_handoff",
                MessageCategory::Question,
                &format!("handoff:{}:{after}", thread.id),
                &body,
            )
            .map(PollOutcome::Settled);
        }

        // Only trigger input_wait when Kageha explicitly reports state == "waiting"
        if let Some(wait) = page["turn"]
            .get("input_wait")
            .filter(|v| v.is_object() && v["state"].as_str() == Some("waiting"))
        {
            let q = wait["question"]
                .as_str()
                .or_else(|| wait["prompt"].as_str())
                .unwrap_or("I need a quick answer to continue.");
            let link = desk_link(
                &public_url,
                &thread.kageha_session_id,
                turn_id,
                "question",
                None,
            );
            let body = format!("{q}\n\nReply here or open Owner Desk: {link}");
            return emit_waiting(
                db,
                cfg,
                tenant,
                thread,
                turn_id,
                after,
                "question:pending",
                MessageCategory::Question,
                &format!("wait:{}:{after}", thread.id),
                &body,
            )
            .map(PollOutcome::Settled);
        }

        let running = page["turn"]["running"]
            .as_bool()
            .or_else(|| page["running"].as_bool())
            .unwrap_or(false);
        let native_status = page["turn"]["native_status"].as_str().unwrap_or("");
        let status = page["turn"]["status"]
            .as_str()
            .or_else(|| page["status"].as_str())
            .unwrap_or("");
        let terminal_status = saw_done_event
            || matches!(
                native_status,
                "done"
                    | "completed"
                    | "interrupted"
                    | "cancelled"
                    | "failed"
                    | "error"
                    | "waiting_for_unlock"
                    | "unverified"
            )
            || matches!(
                status,
                "success"
                    | "completed"
                    | "done"
                    | "interrupted"
                    | "cancelled"
                    | "failed"
                    | "error"
                    | "waiting_for_unlock"
            );
        let has_more = page["has_more"].as_bool().unwrap_or(false);

        if (!running || terminal_status) && !has_more {
            if final_text.is_empty() && !narrative_chunks.is_empty() {
                final_text = narrative_chunks.join("\n\n");
            }
            if final_text.is_empty() {
                final_text = page["turn"]["answer"]
                    .as_str()
                    .or_else(|| page["answer"].as_str())
                    .map(str::to_string)
                    .or_else(|| error_text.clone())
                    .unwrap_or_else(|| match native_status {
                        "cancelled" | "interrupted" => "Stopped as requested.".into(),
                        "waiting_for_unlock" => {
                            "Kageha is waiting for credential vault unlock in Owner Desk -> Models."
                                .into()
                        }
                        "failed" | "error" => {
                            "That run hit an error. Check Owner Desk for details.".into()
                        }
                        _ => "Done.".into(),
                    });
            }
            {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                let _ = conn.execute(
                    "UPDATE threads SET last_event_seq=?1 WHERE id=?2",
                    rusqlite::params![after, thread.id],
                );
            }
            return finish_turn(db, cfg, tenant, thread, &final_text, &attachments)
                .await
                .map(PollOutcome::Settled);
        }

        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    Ok(PollOutcome::TimedOut(after))
}

#[allow(clippy::too_many_arguments)]
fn emit_waiting(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    thread: &ThreadRow,
    turn_id: Option<&str>,
    after: i64,
    waiting_for: &str,
    category: MessageCategory,
    dedupe_key: &str,
    body: &str,
) -> Result<String, String> {
    let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
    db::update_thread_state(&conn, &thread.id, "waiting", Some(waiting_for), turn_id)
        .map_err(|e| e.to_string())?;
    let _ = conn.execute(
        "UPDATE threads SET last_event_seq=?1 WHERE id=?2",
        rusqlite::params![after, thread.id],
    );
    let _ = db::record_message(
        &conn,
        &tenant.id,
        &thread.id,
        &thread.channel_id,
        None,
        "out",
        body,
        &[],
        None,
    );
    let _ = outbound_gate::enqueue_gated(
        &conn,
        &OutboundRequest {
            tenant,
            channel_id: &thread.channel_id,
            peer_id: &thread.peer_id,
            thread_id: Some(&thread.id),
            category,
            dedupe_key: Some(dedupe_key),
            body,
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        },
        db::now_ms(),
    );
    Ok(body.to_string())
}

async fn finish_turn(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    thread: &ThreadRow,
    answer: &str,
    media: &[Value],
) -> Result<String, String> {
    let rendered = renderer::render_for_phone(answer);
    let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
    db::update_thread_state(&conn, &thread.id, "active", None, None).map_err(|e| e.to_string())?;
    conn.execute(
        "UPDATE threads SET pending_rest=?1 WHERE id=?2",
        rusqlite::params![rendered.remainder, thread.id],
    )
    .map_err(|e| e.to_string())?;
    db::record_message(
        &conn,
        &tenant.id,
        &thread.id,
        &thread.channel_id,
        None,
        "out",
        answer,
        media,
        None,
    )
    .map_err(|e| e.to_string())?;

    let now = db::now_ms();
    for (idx, chunk) in rendered.chunks.iter().enumerate() {
        let chunk_media = if idx == rendered.chunks.len() - 1 {
            media
        } else {
            &[]
        };
        outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant,
                channel_id: &thread.channel_id,
                peer_id: &thread.peer_id,
                thread_id: Some(&thread.id),
                category: MessageCategory::Reply,
                dedupe_key: None,
                body: chunk,
                media: chunk_media,
                source_due_at: None,
                proactive_cap_per_hour: cfg.proactive_cap_per_hour,
            },
            now,
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(answer.to_string())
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
