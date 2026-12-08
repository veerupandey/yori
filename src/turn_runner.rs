use crate::auth;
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
const MAX_INBOUND_REMOTE_BYTES: usize = 15 * 1024 * 1024;
const MAX_OUTBOUND_ARTIFACTS: usize = 10;
const MEDIA_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

pub async fn run_turn(
    db: Db,
    cfg: Arc<Config>,
    tenant: Tenant,
    kageha: KagehaClient,
    thread: ThreadRow,
    prompt: String,
    media: Vec<Value>,
) -> Result<String, String> {
    let autonomy = normalized_autonomy(&tenant.autonomy);
    // Ensure Kageha's session permission profile matches tenant autonomy (default: "full").
    let _ = kageha
        .set_session_permissions(&thread.kageha_session_id, autonomy)
        .await;

    let mut kageha_attachments: Vec<Value> = Vec::new();
    let has_remote_url = media.iter().any(|item| {
        item["url"]
            .as_str()
            .is_some_and(|u| u.starts_with("https://") || u.starts_with("http://"))
    });
    let http = has_remote_url.then(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_default()
    });
    let linq_token = if has_remote_url && thread.channel_id == "linq" {
        db.lock().ok().and_then(|conn| {
            db::resolve_linq_config(&conn, &tenant.id, &cfg.linq)
                .0
                .api_token
        })
    } else {
        None
    };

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
        } else if let Some(url) = item["url"]
            .as_str()
            .filter(|u| u.starts_with("https://") || u.starts_with("http://"))
        {
            if let Some(client) = http.as_ref() {
                if let Some((bytes, mime, filename)) =
                    download_inbound_media(client, url, item, linq_token.as_deref()).await
                {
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

    let personal_context = build_personal_context(&db, &tenant, &thread, autonomy);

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
        return finish_turn(&db, &cfg, &tenant, &kageha, &thread, answer, &[]).await;
    }

    let after = send_resp["after_sequence"]
        .as_i64()
        .unwrap_or(thread.last_event_seq);
    poll_until_settled(db, cfg, tenant, kageha, thread, turn_id, after).await
}

fn normalized_autonomy(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "ask" => "ask",
        "auto_review" | "auto" => "auto_review",
        _ => "full",
    }
}

fn build_personal_context(db: &Db, tenant: &Tenant, thread: &ThreadRow, autonomy: &str) -> Value {
    let style_guide = if thread.channel_id != "desk" {
        "Write like a warm, sharp human assistant texting someone you know well: natural, direct, concise plain text (no **bold**, headings, pipe tables, or 'Download ...' labels). Lead with the result, skip filler and raw hashes. The user is texting from a phone and has no desktop Computer panel — never ask them to 'return control in the Computer panel'. Yori automatically attaches generated deliverables (images, slides, videos, PDFs, Office docs, CSV, ICS, JSON, etc.), so include any caption text inline."
    } else {
        "Write like a warm, sharp human assistant: clear, natural, and concise. Lead with the outcome; Yori renders attached images, slides, videos, and documents inline."
    };

    let autonomy_guide = if autonomy == "full" {
        "Full autonomy is active via Kageha's native tools (write_file, edit_file, shell, generate_image, generate_video, render_carousel, view_image, view_video). Never assume read-only without calling native tools. Finish tasks end-to-end, save deliverables as registered artifacts, use recent_artifacts directly in this session instead of asking the user to re-attach files, avoid unnecessary ask_human pauses, and stay honest about what was actually verified or published. If an interactive browser is unavailable or blocked, automatically fall back to direct web fetch/search/HTTP tools so live lookups still succeed without stalling."
    } else {
        "Use Kageha's native tools to execute thoroughly and verify outputs. Request approval before external sends or transactions. If an interactive browser is unavailable, fall back to direct web fetch/search tools."
    };

    let recent_artifacts = load_recent_thread_artifacts(db, &tenant.id, &thread.id);

    let mut ctx = json!({
        "channel": thread.channel_id,
        "peer_id": thread.peer_id,
        "thread_id": thread.id,
        "timezone": tenant.timezone,
        "autonomy": autonomy,
        "communication_style": style_guide,
        "execution_guidance": autonomy_guide,
    });

    if !recent_artifacts.is_empty() {
        ctx["recent_artifacts"] = json!(recent_artifacts);
    }

    // Kageha unlocks native `generate_video` + `assess_video_motion` on Personal bearer-authenticated
    // turns when `personal_context.scene_video == "generate"`.
    if autonomy == "full" && !tenant.kageha_token.trim().is_empty() {
        ctx["scene_video"] = json!("generate");
    }
    ctx
}

fn load_recent_thread_artifacts(db: &Db, tenant_id: &str, thread_id: &str) -> Vec<Value> {
    let Ok(conn) = db.lock() else {
        return Vec::new();
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT media_json FROM messages
         WHERE tenant_id=?1 AND thread_id=?2 AND direction='out' AND media_json != '[]'
         ORDER BY created_at DESC LIMIT 3",
    ) else {
        return Vec::new();
    };
    let rows: Vec<String> = stmt
        .query_map(rusqlite::params![tenant_id, thread_id], |r| r.get(0))
        .ok()
        .map(|it| it.flatten().collect())
        .unwrap_or_default();
    let mut out = Vec::new();
    for raw in rows {
        if let Ok(Value::Array(items)) = serde_json::from_str::<Value>(&raw) {
            for item in items {
                let Some(kpath) = item["kageha_path"].as_str().filter(|s| !s.is_empty()) else {
                    continue;
                };
                if out
                    .iter()
                    .any(|x: &Value| x["path"].as_str() == Some(kpath))
                {
                    continue;
                }
                out.push(json!({
                    "name": item["name"].as_str().unwrap_or("file"),
                    "path": kpath,
                    "mime_type": item["mime_type"].as_str().unwrap_or("application/octet-stream"),
                }));
                if out.len() >= 10 {
                    return out;
                }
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
) -> Option<(Vec<u8>, String, String)> {
    let mut req = http.get(url);
    if let Some(tok) = bearer_token {
        if url.contains("linqapp.com") {
            req = req.bearer_auth(tok);
        }
    }
    let res = req.send().await.ok()?;
    if !res.status().is_success() {
        return None;
    }
    let header_mime = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s).trim().to_string());
    let bytes = res.bytes().await.ok()?;
    if bytes.is_empty() || bytes.len() > MAX_INBOUND_REMOTE_BYTES {
        return None;
    }
    let mime = item["mime_type"]
        .as_str()
        .filter(|s| !s.is_empty() && *s != "application/octet-stream")
        .map(str::to_string)
        .or(header_mime)
        .unwrap_or_else(|| "application/octet-stream".into());
    let raw_name = item["name"]
        .as_str()
        .filter(|s| !s.is_empty() && *s != "attachment")
        .map(str::to_string)
        .or_else(|| {
            url.split('?')
                .next()
                .and_then(|p| p.rsplit('/').next())
                .filter(|s| !s.is_empty() && s.contains('.'))
                .map(str::to_string)
        })
        .unwrap_or_else(|| format!("attachment.{}", ext_for_mime(&mime)));
    Some((bytes.to_vec(), mime, sanitize_filename(&raw_name)))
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
            let timeout_msg =
                "Still working on this — I'll text you as soon as it's ready, or you can watch live in Owner Desk.";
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
                let _ = poll_with_budget(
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
                                            push_unique_artifact(&mut attachments, p, item);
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
                            .unwrap_or("Quick question before I keep going:");
                        let link = desk_link(
                            &public_url,
                            &thread.kageha_session_id,
                            turn_id,
                            "question",
                            None,
                        );
                        let body =
                            format!("{q}\n\nReply right here, or answer in Owner Desk: {link}");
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
                            push_unique_artifact(&mut attachments, path, payload);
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
                    .unwrap_or("Quick question before I keep going:");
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
                let body =
                    format!("{q}{opts}\n\nReply right here, or answer in Owner Desk: {link}");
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
                .unwrap_or("This step needs your OK before I go ahead");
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
                .unwrap_or("I need a quick sign-in or verification in the browser.");
            let link = desk_link(
                &public_url,
                &thread.kageha_session_id,
                turn_id,
                "browser",
                Some("browser"),
            );
            let body = format!("Quick browser step needed: {reason}\nOpen Owner Desk: {link}");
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
                .unwrap_or("Quick question before I keep going:");
            let link = desk_link(
                &public_url,
                &thread.kageha_session_id,
                turn_id,
                "question",
                None,
            );
            let body = format!("{q}\n\nReply right here, or answer in Owner Desk: {link}");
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
                        "cancelled" | "interrupted" => "Stopped that for you.".into(),
                        "waiting_for_unlock" => {
                            "Kageha needs its credential vault unlocked in Owner Desk -> Models before I can finish."
                                .into()
                        }
                        "failed" | "error" => {
                            "Hit a snag on that run — check Owner Desk for the full error details."
                                .into()
                        }
                        _ => "All done.".into(),
                    });
            }
            {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                let _ = conn.execute(
                    "UPDATE threads SET last_event_seq=?1 WHERE id=?2",
                    rusqlite::params![after, thread.id],
                );
            }
            return finish_turn(db, cfg, tenant, kageha, thread, &final_text, &attachments)
                .await
                .map(PollOutcome::Settled);
        }

        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    Ok(PollOutcome::TimedOut(after))
}

fn push_unique_artifact(attachments: &mut Vec<Value>, path: &str, item: &Value) {
    let clean = path.trim();
    if clean.is_empty() {
        return;
    }
    if attachments.iter().any(|existing| {
        existing["path"].as_str() == Some(clean) || existing["url"].as_str() == Some(clean)
    }) {
        return;
    }
    let name = item["name"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| clean_artifact_filename(clean));
    if clean.starts_with("http://") || clean.starts_with("https://") {
        attachments.push(json!({ "url": clean, "name": name }));
    } else {
        attachments.push(json!({ "path": clean, "name": name }));
    }
}

fn clean_artifact_filename(path: &str) -> String {
    let base = path.rsplit('/').next().unwrap_or("file");
    // Strip Kageha's 32-char hex prefix (`<32hex>-slide-01.png` -> `slide-01.png`) for clean human names.
    if let Some((prefix, rest)) = base.split_once('-') {
        if prefix.len() == 32 && prefix.bytes().all(|b| b.is_ascii_hexdigit()) && !rest.is_empty() {
            return sanitize_filename(rest);
        }
    }
    sanitize_filename(base)
}

fn sanitize_filename(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        .take(96)
        .collect();
    if cleaned.is_empty() {
        "file.bin".into()
    } else {
        cleaned
    }
}

fn is_visual_or_deliverable(name: &str, mime: &str) -> bool {
    if mime.starts_with("image/")
        || mime.starts_with("video/")
        || mime.starts_with("audio/")
        || matches!(
            mime,
            "application/pdf" | "text/calendar" | "text/csv" | "application/json"
        )
    {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    [
        ".png", ".jpg", ".jpeg", ".webp", ".gif", ".svg", ".mp4", ".mov", ".webm", ".pdf",
        ".pptx", ".docx", ".xlsx", ".csv", ".ics", ".vcf", ".json", ".txt", ".md", ".html",
        ".xml", ".yaml", ".yml", ".zip", ".mp3", ".wav", ".m4a",
    ]
    .iter()
    .any(|ext| lower.ends_with(ext))
}

fn infer_mime_for_filename(filename: &str, reported_mime: &str) -> String {
    let lower = filename.to_ascii_lowercase();
    let by_ext = if lower.ends_with(".png") {
        Some("image/png")
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        Some("image/jpeg")
    } else if lower.ends_with(".webp") {
        Some("image/webp")
    } else if lower.ends_with(".gif") {
        Some("image/gif")
    } else if lower.ends_with(".svg") {
        Some("image/svg+xml")
    } else if lower.ends_with(".mp4") {
        Some("video/mp4")
    } else if lower.ends_with(".mov") {
        Some("video/quicktime")
    } else if lower.ends_with(".webm") {
        Some("video/webm")
    } else if lower.ends_with(".pdf") {
        Some("application/pdf")
    } else if lower.ends_with(".csv") {
        Some("text/csv")
    } else if lower.ends_with(".ics") {
        Some("text/calendar")
    } else if lower.ends_with(".vcf") {
        Some("text/vcard")
    } else if lower.ends_with(".json") {
        Some("application/json")
    } else if lower.ends_with(".md") {
        Some("text/markdown")
    } else if lower.ends_with(".html") || lower.ends_with(".htm") {
        Some("text/html")
    } else if lower.ends_with(".txt") {
        Some("text/plain")
    } else if lower.ends_with(".xlsx") {
        Some("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    } else if lower.ends_with(".docx") {
        Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document")
    } else if lower.ends_with(".pptx") {
        Some("application/vnd.openxmlformats-officedocument.presentationml.presentation")
    } else if lower.ends_with(".zip") {
        Some("application/zip")
    } else if lower.ends_with(".mp3") {
        Some("audio/mpeg")
    } else if lower.ends_with(".wav") {
        Some("audio/wav")
    } else if lower.ends_with(".m4a") {
        Some("audio/mp4")
    } else {
        None
    };

    let clean_reported = reported_mime
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if let Some(ext_mime) = by_ext {
        // Override generic/empty MIME types (e.g. `application/octet-stream` for .xlsx/.docx/.pptx/.ics
        // or `text/plain` for .csv/.ics/.json/.md) with the exact standard MIME type.
        if clean_reported.is_empty()
            || clean_reported == "application/octet-stream"
            || (clean_reported == "text/plain" && ext_mime != "text/plain")
        {
            return ext_mime.to_string();
        }
    }
    if clean_reported.is_empty() {
        "application/octet-stream".to_string()
    } else {
        clean_reported
    }
}

/// Extracts relative session artifact/workspace paths linked in markdown (`[label](workspace/outputs/foo.ics)`
/// or `[label](artifacts/bar.png)`) so resend replies referencing existing files actually attach them.
fn extract_linked_session_paths(answer: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = answer.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'[' {
            if let Some(rel_close) = answer[i + 1..].find(']') {
                let close_bracket = i + 1 + rel_close;
                if close_bracket + 1 < bytes.len() && bytes[close_bracket + 1] == b'(' {
                    if let Some(rel_paren) = answer[close_bracket + 2..].find(')') {
                        let close_paren = close_bracket + 2 + rel_paren;
                        let target = answer[close_bracket + 2..close_paren].trim();
                        if !target.is_empty()
                            && !target.starts_with("http://")
                            && !target.starts_with("https://")
                            && !target.starts_with('#')
                            && !target.contains("..")
                            && (target.starts_with("workspace/")
                                || target.starts_with("artifacts/")
                                || target.starts_with("outputs/"))
                            && !out.iter().any(|p| p == target)
                        {
                            out.push(target.to_string());
                        }
                        i = close_paren + 1;
                        continue;
                    }
                }
            }
        }
        let ch = answer[i..].chars().next().unwrap();
        i += ch.len_utf8();
    }
    out
}

fn ext_for_mime(mime: &str) -> &'static str {
    match mime {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        "video/mp4" => "mp4",
        "video/quicktime" => "mov",
        "application/pdf" => "pdf",
        "audio/mpeg" => "mp3",
        "audio/wav" => "wav",
        _ => "bin",
    }
}

/// Downloads Kageha-generated session artifacts over HTTP, persists them into Yori's tenant-scoped
/// `media_blobs` Files Shelf, and returns channel-ready media items with signed public URLs.
async fn stage_turn_artifacts(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    thread: &ThreadRow,
    raw_media: &[Value],
) -> Vec<Value> {
    if raw_media.is_empty() {
        return Vec::new();
    }
    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let media_dir = cfg.media_dir();
    let _ = tokio::fs::create_dir_all(&media_dir).await;

    // Sort visual deliverables (images/videos/PDFs) ahead of auxiliary manifests/markdown,
    // and sort naturally by clean filename so slide-01, slide-02, slide-03 arrive in exact order.
    let mut ordered: Vec<&Value> = raw_media.iter().collect();
    ordered.sort_by_key(|item| {
        let name = item["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(sanitize_filename)
            .unwrap_or_else(|| clean_artifact_filename(item["path"].as_str().unwrap_or("")));
        let rank = if is_visual_or_deliverable(&name, "") {
            0
        } else {
            1
        };
        (rank, name.to_ascii_lowercase())
    });

    let mut staged = Vec::new();
    for item in ordered.into_iter().take(MAX_OUTBOUND_ARTIFACTS) {
        if item["url"]
            .as_str()
            .is_some_and(|u| u.starts_with("https://") || u.starts_with("http://"))
        {
            staged.push(item.clone());
            continue;
        }
        let Some(kpath) = item["path"].as_str().filter(|s| !s.is_empty()) else {
            continue;
        };
        let Ok((bytes, mime)) = kageha
            .download_session_file(&thread.kageha_session_id, kpath)
            .await
        else {
            continue;
        };
        if bytes.is_empty() {
            continue;
        }
        let filename = item["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(sanitize_filename)
            .unwrap_or_else(|| clean_artifact_filename(kpath));
        let mime = infer_mime_for_filename(&filename, &mime);
        let token = format!("fil_{}", auth::random_token(16));
        let disk_path = media_dir.join(&token);
        if tokio::fs::write(&disk_path, &bytes).await.is_err() {
            continue;
        }
        let expires_at = db::now_ms() + MEDIA_TTL_MS;
        let size_bytes = bytes.len() as i64;
        if let Ok(conn) = db.lock() {
            let _ = conn.execute(
                "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                rusqlite::params![
                    token,
                    tenant.id,
                    filename,
                    mime,
                    disk_path.to_string_lossy().to_string(),
                    size_bytes,
                    expires_at
                ],
            );
        }
        let sig = auth::sign_media_token(&cfg.auth_secret, &token);
        let signed_url = format!("{public_url}/api/media/{token}/{sig}/{filename}");
        staged.push(json!({
            "token": token,
            "url": signed_url,
            "desk_url": format!("/api/desk/files/{token}"),
            "local_path": disk_path.to_string_lossy().to_string(),
            "kageha_path": kpath,
            "mime_type": mime,
            "name": filename,
            "size_bytes": size_bytes,
        }));
    }
    staged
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
    let clean_body = renderer::normalize_phone_text(body);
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
        &clean_body,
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
            body: &clean_body,
            media: &[],
            source_due_at: None,
            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
        },
        db::now_ms(),
    );
    Ok(clean_body)
}

async fn finish_turn(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    thread: &ThreadRow,
    answer: &str,
    raw_media: &[Value],
) -> Result<String, String> {
    // Merge explicit turn artifacts with any session paths linked in the answer text (handles resends).
    let mut combined_raw: Vec<Value> = raw_media.to_vec();
    for linked_path in extract_linked_session_paths(answer) {
        push_unique_artifact(&mut combined_raw, &linked_path, &Value::Null);
    }
    let staged_media = stage_turn_artifacts(db, cfg, tenant, kageha, thread, &combined_raw).await;
    // For phone channels (Linq/SMS/WhatsApp), attach visual/deliverable files.
    let mut channel_media = Vec::new();
    let mut skipped_names = Vec::new();
    for m in &staged_media {
        let name = m["name"].as_str().unwrap_or("");
        let mime = m["mime_type"].as_str().unwrap_or("");
        if is_visual_or_deliverable(name, mime) {
            channel_media.push(m.clone());
        } else if !name.is_empty() {
            skipped_names.push(name.to_string());
        }
    }

    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let linq_is_local_test = thread.channel_id == "linq"
        && db
            .lock()
            .ok()
            .map(|conn| {
                let base = db::resolve_linq_config(&conn, &tenant.id, &cfg.linq)
                    .0
                    .api_base;
                base.starts_with("http://127.0.0.1") || base.starts_with("http://localhost")
            })
            .unwrap_or(false);

    let mut reply_text = answer.to_string();
    let outbound_media: Vec<Value> = if thread.channel_id == "linq"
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
        if !skipped_names.is_empty() && thread.channel_id != "desk" {
            reply_text.push_str(&format!(
                "\n\nSaved {} to Owner Desk -> Files.",
                skipped_names.join(", ")
            ));
        }
        channel_media
    };

    let clean_text = renderer::normalize_phone_text(&reply_text);
    let rendered = renderer::render_for_phone(&clean_text);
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
        &clean_text,
        &staged_media,
        None,
    )
    .map_err(|e| e.to_string())?;

    let now = db::now_ms();
    if rendered.chunks.is_empty() && !outbound_media.is_empty() {
        outbound_gate::enqueue_gated(
            &conn,
            &OutboundRequest {
                tenant,
                channel_id: &thread.channel_id,
                peer_id: &thread.peer_id,
                thread_id: Some(&thread.id),
                category: MessageCategory::Reply,
                dedupe_key: None,
                body: "",
                media: &outbound_media,
                source_due_at: None,
                proactive_cap_per_hour: cfg.proactive_cap_per_hour,
            },
            now,
        )
        .map_err(|e| e.to_string())?;
    } else {
        for (idx, chunk) in rendered.chunks.iter().enumerate() {
            let chunk_media = if idx == rendered.chunks.len() - 1 {
                outbound_media.as_slice()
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
    }
    Ok(clean_text)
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
        ] {
            assert!(
                is_visual_or_deliverable(name, "application/octet-stream"),
                "{name} should be deliverable"
            );
        }
        assert_eq!(infer_mime_for_filename("budget.csv", "text/plain"), "text/csv");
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
}
