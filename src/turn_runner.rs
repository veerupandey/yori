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

pub async fn run_turn(
    db: Db,
    cfg: Arc<Config>,
    tenant: Tenant,
    kageha: KagehaClient,
    thread: ThreadRow,
    prompt: String,
    media: Vec<Value>,
) -> Result<String, String> {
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
            &media,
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

    // Fast path: synchronous answer returned directly by /api/chat/send
    if let Some(answer) = send_resp["answer"]
        .as_str()
        .or_else(|| send_resp["reply"].as_str())
        .filter(|s| !s.trim().is_empty())
    {
        return finish_turn(&db, &cfg, &tenant, &thread, answer, &[]).await;
    }

    // Poll Kageha session events with `include_live=decisions` until terminal or waiting
    let mut after = send_resp["after_sequence"]
        .as_i64()
        .unwrap_or(thread.last_event_seq);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(MAX_POLL_DURATION_SECS);
    let mut final_text = String::new();
    let mut narrative_chunks: Vec<String> = Vec::new();
    let mut error_text: Option<String> = None;
    let mut attachments: Vec<Value> = Vec::new();
    let mut saw_done_event = false;

    while tokio::time::Instant::now() < deadline {
        let page = kageha
            .poll_events(&thread.kageha_session_id, turn_id.as_deref(), after, 100)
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
                        }
                        if let Some(text) = payload["answer"]
                            .as_str()
                            .or_else(|| payload["content"].as_str())
                            .or_else(|| payload["text"].as_str())
                            .or_else(|| ev["answer"].as_str())
                            .or_else(|| ev["content"].as_str())
                            .or_else(|| ev["text"].as_str())
                        {
                            if !text.trim().is_empty() {
                                final_text = text.to_string();
                            }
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
                        let q = payload["question"]
                            .as_str()
                            .or_else(|| payload["prompt"].as_str())
                            .or_else(|| payload["content"].as_str())
                            .or_else(|| ev["question"].as_str())
                            .unwrap_or("I need a quick answer to continue.");
                        let link = desk_link(
                            &cfg.public_url,
                            &thread.kageha_session_id,
                            turn_id.as_deref(),
                            "question",
                            None,
                        );
                        let body = format!("{q}\n\nReply here or open Owner Desk: {link}");
                        {
                            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                            db::update_thread_state(
                                &conn,
                                &thread.id,
                                "waiting",
                                Some("question"),
                                turn_id.as_deref(),
                            )
                            .map_err(|e| e.to_string())?;
                            let _ = outbound_gate::enqueue_gated(
                                &conn,
                                &OutboundRequest {
                                    tenant: &tenant,
                                    channel_id: &thread.channel_id,
                                    peer_id: &thread.peer_id,
                                    thread_id: Some(&thread.id),
                                    category: MessageCategory::Question,
                                    dedupe_key: Some(&format!("q:{}:{}", thread.id, after)),
                                    body: &body,
                                    media: &[],
                                    source_due_at: None,
                                    proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                                },
                                db::now_ms(),
                            );
                        }
                        return Ok(body);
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

        // Inspect live decisions (approvals + browser handoffs)
        let live = &page["live"];
        if let Some(pending) = live.get("pending_approval").filter(|v| v.is_object()) {
            let aid = pending["id"].as_str().unwrap_or("pending").to_string();
            let detail = pending["detail"]
                .as_str()
                .or_else(|| pending["action"].as_str())
                .unwrap_or("Action requires your approval");
            let link = desk_link(
                &cfg.public_url,
                &thread.kageha_session_id,
                turn_id.as_deref(),
                "approval",
                None,
            );
            let body = format!(
                "Approval needed: {detail}\nReply \"approve\" or \"deny\", or review in Owner Desk: {link}"
            );
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
            db::update_thread_state(
                &conn,
                &thread.id,
                "waiting",
                Some(&format!("approval:{aid}")),
                turn_id.as_deref(),
            )
            .map_err(|e| e.to_string())?;
            let _ = outbound_gate::enqueue_gated(
                &conn,
                &OutboundRequest {
                    tenant: &tenant,
                    channel_id: &thread.channel_id,
                    peer_id: &thread.peer_id,
                    thread_id: Some(&thread.id),
                    category: MessageCategory::Approval,
                    dedupe_key: Some(&format!("approval:{aid}")),
                    body: &body,
                    media: &[],
                    source_due_at: None,
                    proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                },
                db::now_ms(),
            );
            return Ok(body);
        }

        if let Some(handoffs) = live.get("browser_handoffs").and_then(|v| v.as_array()) {
            if let Some(first) = handoffs.first() {
                let reason = first["reason"]
                    .as_str()
                    .or_else(|| first["summary"].as_str())
                    .unwrap_or("Sign-in or verification is needed in the browser.");
                let link = desk_link(
                    &cfg.public_url,
                    &thread.kageha_session_id,
                    turn_id.as_deref(),
                    "browser",
                    Some("browser"),
                );
                let body = format!("Browser handoff needed: {reason}\nOpen Owner Desk: {link}");
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                db::update_thread_state(
                    &conn,
                    &thread.id,
                    "waiting",
                    Some("browser_handoff"),
                    turn_id.as_deref(),
                )
                .map_err(|e| e.to_string())?;
                let _ = outbound_gate::enqueue_gated(
                    &conn,
                    &OutboundRequest {
                        tenant: &tenant,
                        channel_id: &thread.channel_id,
                        peer_id: &thread.peer_id,
                        thread_id: Some(&thread.id),
                        category: MessageCategory::Question,
                        dedupe_key: Some(&format!("handoff:{}:{}", thread.id, after)),
                        body: &body,
                        media: &[],
                        source_due_at: None,
                        proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                    },
                    db::now_ms(),
                );
                return Ok(body);
            }
        }

        // Check if turn entered `input_wait` (ask_human question on `native_status == "unverified"`)
        if let Some(wait) = page["turn"].get("input_wait").filter(|v| v.is_object()) {
            let q = wait["question"]
                .as_str()
                .or_else(|| wait["prompt"].as_str())
                .unwrap_or("I need a quick answer to continue.");
            let link = desk_link(
                &cfg.public_url,
                &thread.kageha_session_id,
                turn_id.as_deref(),
                "question",
                None,
            );
            let body = format!("{q}\n\nReply here or open Owner Desk: {link}");
            let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
            db::update_thread_state(
                &conn,
                &thread.id,
                "waiting",
                Some("question"),
                turn_id.as_deref(),
            )
            .map_err(|e| e.to_string())?;
            let _ = outbound_gate::enqueue_gated(
                &conn,
                &OutboundRequest {
                    tenant: &tenant,
                    channel_id: &thread.channel_id,
                    peer_id: &thread.peer_id,
                    thread_id: Some(&thread.id),
                    category: MessageCategory::Question,
                    dedupe_key: Some(&format!("wait:{}:{}", thread.id, after)),
                    body: &body,
                    media: &[],
                    source_due_at: None,
                    proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                },
                db::now_ms(),
            );
            return Ok(body);
        }

        // Detect clean terminal state (supports both `page["turn"]["running"]` and `page["running"]`)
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
                "completed"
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
                            "Kageha is waiting for credential vault unlock in Owner Desk.".into()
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
            return finish_turn(&db, &cfg, &tenant, &thread, &final_text, &attachments).await;
        }

        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    let timeout_msg = "Still working on this in the background — I'll send an update when it finishes, or you can check Owner Desk.";
    let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
    Ok(timeout_msg.into())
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
