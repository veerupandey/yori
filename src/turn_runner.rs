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

fn is_otp_like(text: &str) -> bool {
    let trimmed = text.trim();
    (4..=8).contains(&trimmed.len()) && trimmed.bytes().all(|b| b.is_ascii_digit())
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
) -> Result<String, String> {
    let leased = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        db::claim_inbound_request_lease(&conn, &req.id, "inline", INLINE_LEASE_TTL_MS, db::now_ms())
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "Request is already leased by another worker".to_string())?
    };
    let lease = RequestLease {
        request_id: leased.id.clone(),
        lease_generation: leased.lease_generation,
    };

    let autonomy = normalized_autonomy(&tenant.autonomy);
    // Ensure Kageha's session permission profile matches tenant autonomy (default: "full").
    let _ = kageha
        .set_session_permissions(&thread.kageha_session_id, autonomy)
        .await;

    let mut kageha_attachments: Vec<Value> = Vec::new();
    let mut inbound_warnings: Vec<String> = Vec::new();
    let has_remote_url = media.iter().any(|item| {
        item["url"]
            .as_str()
            .is_some_and(|u| u.starts_with("https://") || u.starts_with("http://"))
    });
    let http = has_remote_url.then(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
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
                match tokio::fs::read(&path).await {
                    Ok(bytes) => {
                        let norm_mime = infer_mime_for_filename(&filename, &mime);
                        match kageha
                            .upload_session_file(
                                &thread.kageha_session_id,
                                &filename,
                                &norm_mime,
                                bytes,
                            )
                            .await
                        {
                            Ok(pinned) => kageha_attachments.push(json!(pinned)),
                            Err(e) => inbound_warnings.push(format!("{filename}: {e}")),
                        }
                    }
                    Err(_) => inbound_warnings
                        .push(format!("{filename}: file could not be read from disk")),
                }
            } else {
                inbound_warnings.push("attached file could not be found".into());
            }
        } else if let Some(url) = item["url"]
            .as_str()
            .filter(|u| u.starts_with("https://") || u.starts_with("http://"))
        {
            if let Some(client) = http.as_ref() {
                match download_inbound_media(client, url, item, linq_token.as_deref()).await {
                    Ok((bytes, mime, filename)) => {
                        match kageha
                            .upload_session_file(&thread.kageha_session_id, &filename, &mime, bytes)
                            .await
                        {
                            Ok(pinned) => kageha_attachments.push(json!(pinned)),
                            Err(e) => inbound_warnings.push(format!("{filename}: {e}")),
                        }
                    }
                    Err(e) => inbound_warnings.push(e),
                }
            }
        } else if let Some(path) = item["path"].as_str().or_else(|| item.as_str()) {
            kageha_attachments.push(json!(path));
        }
    }

    // Never silently drop failed/oversized inbound attachments.
    if !inbound_warnings.is_empty() && kageha_attachments.is_empty() && prompt.trim().is_empty() {
        let honest_reply = format!(
            "I couldn't ingest that attachment: {}. Please resend a file under 16 MB or upload it in Owner Desk -> Files.",
            inbound_warnings.join("; ")
        );
        return finish_turn(
            &db,
            &cfg,
            &tenant,
            &kageha,
            &thread,
            Some(&lease),
            thread.last_event_seq,
            "failed",
            &honest_reply,
            &[],
        )
        .await;
    }

    let effective_prompt = if inbound_warnings.is_empty() {
        prompt.clone()
    } else {
        format!(
            "[Attachment ingestion notice: {}]\n\n{}",
            inbound_warnings.join("; "),
            prompt
        )
    };

    let personal_context = build_personal_context(&db, &cfg, &tenant, &thread, autonomy);
    let payload = KagehaClient::build_chat_payload(
        &thread.kageha_session_id,
        &leased.client_request_id,
        &effective_prompt,
        &cfg.channel_models,
        cfg.media_model.as_deref(),
        &kageha_attachments,
        Some(personal_context),
    );
    // Exclude one-time codes from persisted replay envelopes so OTPs are never replayed blindly or stored as replayable secrets.
    let persisted_payload = if is_otp_like(&prompt) {
        None
    } else {
        Some(payload.to_string())
    };

    // Persist chosen session, request ID, and frozen payload BEFORE network I/O.
    {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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

    match kageha.send_chat_payload(&payload).await {
        SendChatOutcome::Accepted {
            turn_id,
            after_sequence,
            answer,
            ..
        } => {
            let after = after_sequence.unwrap_or(thread.last_event_seq);
            {
                let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET admission_state='accepted', turn_id=COALESCE(?1, turn_id),
                         last_event_seq=?2, error_detail=NULL, updated_at=?3
                     WHERE id=?4 AND lease_generation=?5",
                    params![
                        turn_id.as_deref(),
                        after,
                        db::now_ms(),
                        lease.request_id,
                        lease.lease_generation
                    ],
                );
                db::update_thread_state(&conn, &thread.id, "working", None, turn_id.as_deref())
                    .map_err(|e| e.to_string())?;
            }
            if let Some(ans) = answer {
                return finish_turn(
                    &db,
                    &cfg,
                    &tenant,
                    &kageha,
                    &thread,
                    Some(&lease),
                    after,
                    "verified",
                    &ans,
                    &[],
                )
                .await;
            }
            poll_until_settled(
                db,
                cfg,
                tenant,
                kageha,
                thread,
                Some(lease),
                turn_id,
                after,
            )
            .await
        }
        SendChatOutcome::Conflict {
            code,
            message,
            pre_effect,
        } => match code.as_str() {
            "admission_in_progress" | "session_busy" => {
                let next_state = if code == "session_busy" {
                    "received"
                } else {
                    "submitting"
                };
                if let Ok(conn) = db.lock() {
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET admission_state=?1, error_detail=?2, lease_owner=NULL,
                             lease_expires_at=0, next_check_at=?3, updated_at=?4
                         WHERE id=?5 AND lease_generation=?6",
                        params![
                            next_state,
                            message,
                            db::now_ms() + 2_000,
                            db::now_ms(),
                            lease.request_id,
                            lease.lease_generation
                        ],
                    );
                }
                Ok("Working on an earlier step in this chat — I'll pick this up automatically as soon as it's free.".into())
            }
            "admission_interrupted" => {
                let detail = match pre_effect {
                    Some(eff) => format!(
                        "That request was interrupted during admission ({eff}). Check Owner Desk before repeating it so nothing runs twice."
                    ),
                    None => format!("That request was interrupted before running ({message}). Check Owner Desk to retry cleanly."),
                };
                finish_turn(
                    &db,
                    &cfg,
                    &tenant,
                    &kageha,
                    &thread,
                    Some(&lease),
                    thread.last_event_seq,
                    "interrupted",
                    &detail,
                    &[],
                )
                .await
            }
            _ => {
                if let Ok(conn) = db.lock() {
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET admission_state='rejected', result_status='rejected', error_detail=?1,
                             lease_owner=NULL, lease_expires_at=0, updated_at=?2
                         WHERE id=?3 AND lease_generation=?4",
                        params![
                            message,
                            db::now_ms(),
                            lease.request_id,
                            lease.lease_generation
                        ],
                    );
                }
                Err(format!("send_chat HTTP 409 ({code}): {message}"))
            }
        },
        SendChatOutcome::TransportError(err) => {
            if let Ok(conn) = db.lock() {
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET admission_state='uncertain', error_detail=?1,
                         lease_owner=NULL, lease_expires_at=0, next_check_at=?2, updated_at=?3
                     WHERE id=?4 AND lease_generation=?5",
                    params![
                        err,
                        db::now_ms() + 1_500,
                        db::now_ms(),
                        lease.request_id,
                        lease.lease_generation
                    ],
                );
            }
            // Attempt one immediate reconciliation before handing off to the durable recovery loop.
            if let Ok(Some(reply)) = reconcile_request_by_id(&db, &cfg, &lease.request_id).await {
                return Ok(reply);
            }
            Ok("Connection hiccup while submitting to Kageha — I saved your request and will automatically reconcile it without repeating any actions.".into())
        }
        SendChatOutcome::HttpError { status, message } => {
            if status >= 500 {
                if let Ok(conn) = db.lock() {
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET admission_state='uncertain', error_detail=?1,
                             lease_owner=NULL, lease_expires_at=0, next_check_at=?2, updated_at=?3
                         WHERE id=?4 AND lease_generation=?5",
                        params![
                            format!("HTTP {status}: {message}"),
                            db::now_ms() + 3_000,
                            db::now_ms(),
                            lease.request_id,
                            lease.lease_generation
                        ],
                    );
                }
                Ok("Kageha hit a temporary server error — I saved your request and will check whether it started before taking any next step.".into())
            } else {
                if let Ok(conn) = db.lock() {
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET admission_state='rejected', result_status='rejected', error_detail=?1,
                             lease_owner=NULL, lease_expires_at=0, updated_at=?2
                         WHERE id=?3 AND lease_generation=?4",
                        params![
                            format!("HTTP {status}: {message}"),
                            db::now_ms(),
                            lease.request_id,
                            lease.lease_generation
                        ],
                    );
                }
                Err(format!("send_chat HTTP {status}: {message}"))
            }
        }
    }
}

fn normalized_autonomy(raw: &str) -> &'static str {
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
    autonomy: &str,
) -> Value {
    let style_guide = if thread.channel_id != "desk" {
        "Write like a warm, sharp human assistant texting someone you know well: natural, direct, concise plain text (no **bold**, headings, pipe tables, or 'Download ...' labels). Lead with the result, skip filler and raw hashes. Never ask the user to 'return control in the Computer panel'. Yori automatically attaches generated deliverables (images, slides, videos, PDFs, Office docs, CSV, ICS, JSON, etc.), so include any caption text inline."
    } else {
        "Write like a warm, sharp human assistant: clear, natural, and concise. Lead with the outcome; Yori renders attached images, slides, videos, and documents inline."
    };

    let autonomy_guide = if autonomy == "full" {
        "Full Yohaku-style autonomy is active. Execute end-to-end using Kageha's native tools (write_file, edit_file, shell, skill_author, mcp_manage, mcp_call, scheduled_jobs, generate_image, generate_video, render_carousel, view_image, view_video). Never assume read-only and never ask unnecessary permission—only involve the user when genuinely needed (OAuth sign-in, an external API key/secret, or an irreversible external-world boundary). You know your live Personal Desk (`desk.links`), linked channels (`verified_channels`), and gateways (`configured_gateways`). If a task needs an unconnected built-in OAuth app (Gmail, Calendar, Drive, GitHub, Instagram, Shopify, LinkedIn, X), point directly to `desk.links.apps`. If a task needs a new integration, API wrapper, or repeatable workflow not yet installed, proactively build and test it yourself: persist self-built stdio MCP servers under `mcp/<name>/` in your workspace, register with `mcp_manage` (`enabled=true` to live-discover tools and call via `mcp_call` in the same turn, or `enabled=false` + send the user `desk.url + '#connections/mcp/<name>'` if it needs a masked API key in Kageha's vault), and save reusable workflows as versioned skills via `skill_author`. Save deliverables as registered artifacts, reuse `recent_artifacts` directly, stay strictly honest about what succeeded, and fall back to web fetch/search/HTTP if a browser is unavailable."
    } else {
        "Use Kageha's native tools thoroughly and verify outputs. Request approval before external sends, mutations, or registering new MCP integrations. Point the user to `desk.links` when setup or credentials are needed."
    };

    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let recent_artifacts = load_recent_thread_artifacts(db, &tenant.id, &thread.id);
    let verified_channels = load_verified_channels_summary(db, tenant);
    let configured_gateways = configured_gateways_list(cfg);

    let mut ctx = json!({
        "channel": thread.channel_id,
        "peer_id": thread.peer_id,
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
        "verified_channels": verified_channels,
        "configured_gateways": configured_gateways,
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

fn load_verified_channels_summary(db: &Db, tenant: &Tenant) -> Vec<Value> {
    let Ok(conn) = db.lock() else {
        return Vec::new();
    };
    let pref = db::get_preferred_link_id(&conn, &tenant.id).ok().flatten();
    db::list_verified_links(&conn, &tenant.id)
        .unwrap_or_default()
        .into_iter()
        .filter(|l| l.status == "active")
        .map(|l| {
            json!({
                "channel": l.channel_id,
                "label": l.display_label,
                "preferred": pref.as_deref() == Some(l.id.as_str()),
            })
        })
        .collect()
}

fn configured_gateways_list(cfg: &Config) -> Vec<&'static str> {
    let mut out = Vec::new();
    if cfg.linq.api_token.is_some() {
        out.push("linq");
    }
    if cfg.telegram.bot_token.is_some() {
        out.push("telegram");
    }
    if cfg.twilio.account_sid.is_some() && cfg.twilio.auth_token.is_some() {
        if cfg.twilio.sms_from.is_some() {
            out.push("twilio_sms");
        }
        if cfg.twilio.voice_configured() {
            out.push("twilio_voice");
        }
    }
    if cfg.whatsapp_qr.enabled {
        out.push("whatsapp_qr");
    }
    if cfg.mac_messages_local {
        out.push("mac_imessage");
    }
    out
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
) -> Result<(Vec<u8>, String, String), String> {
    let label = item["name"]
        .as_str()
        .filter(|s| !s.is_empty() && *s != "attachment")
        .or_else(|| {
            url.split('?')
                .next()
                .and_then(|p| p.rsplit('/').next())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("attachment");

    let mut req = http.get(url);
    if let Some(tok) = bearer_token {
        if url.contains("linqapp.com") {
            req = req.bearer_auth(tok);
        }
    }
    let res = req
        .send()
        .await
        .map_err(|e| format!("{label}: download failed ({e})"))?;
    if !res.status().is_success() {
        return Err(format!("{label}: download HTTP {}", res.status()));
    }
    if let Some(cl) = res.content_length() {
        if cl as usize > MAX_INBOUND_REMOTE_BYTES {
            return Err(format!("{label} exceeds the 16 MB upload limit"));
        }
    }
    let header_mime = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s).trim().to_string());
    let bytes = res
        .bytes()
        .await
        .map_err(|e| format!("{label}: failed reading body ({e})"))?;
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
        .unwrap_or_else(|| format!("attachment.{}", ext_for_mime(&raw_mime)));
    let clean_name = sanitize_filename(&raw_name);
    let mime = infer_mime_for_filename(&clean_name, &raw_mime);
    Ok((bytes.to_vec(), mime, clean_name))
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
    match poll_with_budget(
        &db,
        &cfg,
        &tenant,
        &kageha,
        &thread,
        lease.as_ref(),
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
                let mut conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                if let Ok(tx) = conn.transaction() {
                    let _ = tx.execute(
                        "UPDATE threads SET last_event_seq=MAX(last_event_seq, ?1) WHERE id=?2",
                        rusqlite::params![last_seq, thread.id],
                    );
                    if let Some(ref l) = lease {
                        let _ = tx.execute(
                            "UPDATE inbound_requests
                             SET last_event_seq=MAX(last_event_seq, ?1), lease_owner=NULL,
                                 lease_expires_at=0, next_check_at=?2, updated_at=?3
                             WHERE id=?4 AND lease_generation=?5",
                            params![
                                last_seq,
                                db::now_ms() + 2_000,
                                db::now_ms(),
                                l.request_id,
                                l.lease_generation
                            ],
                        );
                    }
                    let dedupe_key = lease
                        .as_ref()
                        .map(|l| format!("working:{}:{}", tenant.id, l.request_id));
                    let _ = db::record_message(
                        &tx,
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
                        &tx,
                        &OutboundRequest {
                            tenant: &tenant,
                            channel_id: &thread.channel_id,
                            peer_id: &thread.peer_id,
                            thread_id: Some(&thread.id),
                            category: MessageCategory::Reply,
                            dedupe_key: dedupe_key.as_deref(),
                            body: timeout_msg,
                            media: &[],
                            source_due_at: None,
                            proactive_cap_per_hour: cfg.proactive_cap_per_hour,
                        },
                        db::now_ms(),
                    );
                    let _ = tx.commit();
                };
            }
            // No fragile detached tokio::spawn needed when backed by inbound_requests:
            // spawn_recovery_loop durably resumes polling across timeouts and restarts.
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
    lease: Option<&RequestLease>,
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
                            lease,
                            turn_id,
                            after,
                            "question",
                            qid,
                            q,
                            None,
                            MessageCategory::Question,
                            &format!("q:{}:{qid}", tenant.id),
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
        // ONLY when the turn has not already emitted a terminal `done` event and is still running.
        let live_turn_running = page["turn"]["running"]
            .as_bool()
            .or_else(|| page["running"].as_bool())
            .unwrap_or(true);
        let live = &page["live"];
        if live_turn_running && !saw_done_event {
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
                    lease,
                    turn_id,
                    after,
                    "question",
                    aid,
                    q,
                    pending["expires_at"].as_i64(),
                    MessageCategory::Question,
                    &format!("q:{}:{aid}", tenant.id),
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
                "Approval needed: {detail}\nReply \"approve\" or \"deny\" (ID: {aid}), or review in Owner Desk: {link}"
            );
            return emit_waiting(
                db,
                cfg,
                tenant,
                thread,
                lease,
                turn_id,
                after,
                "approval",
                aid,
                detail,
                pending["expires_at"].as_i64(),
                MessageCategory::Approval,
                &format!("approval:{}:{aid}", tenant.id),
                &body,
            )
            .map(PollOutcome::Settled);
        }

        if let Some(first) = live
            .get("browser_handoffs")
            .and_then(|v| v.as_array())
            .and_then(|a| a.first())
        {
            let handoff_id = first["id"]
                .as_str()
                .or_else(|| first["handoff_id"].as_str())
                .unwrap_or("active");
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
                lease,
                turn_id,
                after,
                "browser_handoff",
                handoff_id,
                reason,
                None,
                MessageCategory::Question,
                &format!("handoff:{}:{}:{handoff_id}", tenant.id, thread.id),
                &body,
            )
            .map(PollOutcome::Settled);
        }

        // Only trigger input_wait when Kageha explicitly reports state == "waiting"
        if let Some(wait) = page["turn"]
            .get("input_wait")
            .filter(|v| v.is_object() && v["state"].as_str() == Some("waiting"))
        {
            let wait_id = wait["question_id"]
                .as_str()
                .or_else(|| wait["id"].as_str())
                .unwrap_or("pending");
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
                lease,
                turn_id,
                after,
                "question",
                wait_id,
                q,
                None,
                MessageCategory::Question,
                &format!("wait:{}:{}:{wait_id}", tenant.id, thread.id),
                &body,
            )
            .map(PollOutcome::Settled);
        }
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
                if let Some(ans) = page["turn"]["answer"]
                    .as_str()
                    .or_else(|| page["answer"].as_str())
                    .filter(|s| !s.trim().is_empty())
                {
                    final_text = ans.to_string();
                }
            }
            // Recover saved result & verified artifacts via GET /api/sessions/{s}/turns/{t}
            // when event output is missing or incomplete.
            if (final_text.is_empty() || attachments.is_empty()) && turn_id.is_some() {
                if let Some(tid) = turn_id {
                    if let SavedTurnOutcome::Found(saved) =
                        kageha.get_saved_turn(&thread.kageha_session_id, tid).await
                    {
                        if final_text.is_empty() {
                            if let Some(txt) = saved["answer"]
                                .as_str()
                                .or_else(|| saved["summary"].as_str())
                                .or_else(|| saved["message"].as_str())
                                .filter(|s| !s.trim().is_empty())
                            {
                                final_text = txt.to_string();
                            }
                        }
                        for key in ["files", "artifacts", "turn_artifacts"] {
                            if let Some(arr) = saved[key].as_array() {
                                for item in arr {
                                    if item.get("available").and_then(|v| v.as_bool())
                                        == Some(false)
                                    {
                                        continue;
                                    }
                                    if let Some(p) =
                                        item.as_str().or_else(|| item["path"].as_str())
                                    {
                                        push_unique_artifact(&mut attachments, p, item);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            let result_status = classify_terminal_status(
                native_status,
                status,
                error_text.is_some(),
                !final_text.trim().is_empty() || !attachments.is_empty(),
            );
            if final_text.trim().is_empty() {
                final_text = error_text.clone().unwrap_or_else(|| {
                    honest_empty_result_message(result_status).to_string()
                });
            }
            return finish_turn(
                db,
                cfg,
                tenant,
                kageha,
                thread,
                lease,
                after,
                result_status,
                &final_text,
                &attachments,
            )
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

const MEDIA_EXT_MIME: &[(&str, &str)] = &[
    (".tar.gz", "application/gzip"),
    (".tgz", "application/gzip"),
    (".gz", "application/gzip"),
    (".tar", "application/x-tar"),
    (".zip", "application/zip"),
    (".7z", "application/x-7z-compressed"),
    (".bz2", "application/x-bzip2"),
    (".xz", "application/x-xz"),
    (".png", "image/png"),
    (".jpg", "image/jpeg"),
    (".jpeg", "image/jpeg"),
    (".webp", "image/webp"),
    (".gif", "image/gif"),
    (".svg", "image/svg+xml"),
    (".heic", "image/heic"),
    (".heif", "image/heic"),
    (".mp4", "video/mp4"),
    (".mov", "video/quicktime"),
    (".webm", "video/webm"),
    (".mkv", "video/x-matroska"),
    (".avi", "video/x-msvideo"),
    (".pdf", "application/pdf"),
    (".csv", "text/csv"),
    (".ics", "text/calendar"),
    (".vcf", "text/vcard"),
    (".json", "application/json"),
    (".md", "text/markdown"),
    (".html", "text/html"),
    (".htm", "text/html"),
    (".txt", "text/plain"),
    (".xml", "application/xml"),
    (".yaml", "application/yaml"),
    (".yml", "application/yaml"),
    (
        ".xlsx",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ),
    (
        ".docx",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ),
    (
        ".pptx",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ),
    (".mp3", "audio/mpeg"),
    (".wav", "audio/wav"),
    (".m4a", "audio/mp4"),
    (".aac", "audio/aac"),
    (".ogg", "audio/ogg"),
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
    let by_ext = MEDIA_EXT_MIME
        .iter()
        .find(|(ext, _)| lower.ends_with(ext))
        .map(|(_, mime)| *mime);

    let clean_reported = reported_mime
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if let Some(ext_mime) = by_ext {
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
                        if !target.contains("..")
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
        i += answer[i..].chars().next().unwrap().len_utf8();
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
    let mut seen_hashes = std::collections::HashSet::<(String, String)>::new();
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
        // Deduplicate identical files surfaced under multiple Kageha paths (e.g. `workspace/foo.png` & `<hex>-foo.png`).
        use sha2::{Digest, Sha256};
        let content_hash = hex::encode(Sha256::digest(&bytes));
        if !seen_hashes.insert((filename.to_ascii_lowercase(), content_hash)) {
            continue;
        }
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

fn classify_terminal_status(
    native_status: &str,
    status: &str,
    has_error: bool,
    has_evidence: bool,
) -> &'static str {
    match native_status {
        "cancelled" => "cancelled",
        "interrupted" => "interrupted",
        "waiting_for_unlock" => "blocked",
        "failed" | "error" => "failed",
        "unverified" => "unconfirmed",
        "partial" => "partial",
        "done" | "completed" => {
            if has_error {
                "failed"
            } else if has_evidence {
                "verified"
            } else {
                "unconfirmed"
            }
        }
        _ => match status {
            "cancelled" => "cancelled",
            "interrupted" => "interrupted",
            "waiting_for_unlock" => "blocked",
            "failed" | "error" => "failed",
            "partial" => "partial",
            "success" | "completed" | "done" => {
                if has_error {
                    "failed"
                } else if has_evidence {
                    "verified"
                } else {
                    "unconfirmed"
                }
            }
            _ => {
                if has_error {
                    "failed"
                } else {
                    "unconfirmed"
                }
            }
        },
    }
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
        .map(|r| (r.channel_id, r.provider_account, r.peer_id, r.origin_link_id))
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

#[allow(clippy::too_many_arguments)]
fn emit_waiting(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    thread: &ThreadRow,
    lease: Option<&RequestLease>,
    turn_id: Option<&str>,
    after: i64,
    decision_kind: &str,
    decision_id: &str,
    decision_detail: &str,
    expires_at: Option<i64>,
    category: MessageCategory,
    dedupe_key: &str,
    body: &str,
) -> Result<String, String> {
    let waiting_for = if decision_kind == "browser_handoff" {
        "browser_handoff".to_string()
    } else {
        format!("{decision_kind}:{decision_id}")
    };
    let clean_body = renderer::normalize_phone_text(body);
    let mut conn = db.lock().map_err(|_| "db poisoned".to_string())?;
    let (reply_channel_id, reply_provider_account, reply_peer_id, origin_link_id) =
        resolve_reply_origin(&conn, thread, lease);
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let now = db::now_ms();
    let (dest_link_id, link_revoked_in_flight) = resolve_in_flight_dest_link(
        &tx,
        &tenant.id,
        &reply_channel_id,
        &reply_provider_account,
        &reply_peer_id,
        origin_link_id.as_deref(),
        now,
    );
    if let Some(l) = lease {
        let updated = tx
            .execute(
                "UPDATE inbound_requests
                 SET admission_state='waiting', waiting_for=?1, waiting_id=?2,
                     turn_id=COALESCE(?3, turn_id), last_event_seq=MAX(last_event_seq, ?4),
                     lease_owner=NULL, lease_expires_at=0, next_check_at=?5, updated_at=?6
                 WHERE id=?7 AND lease_generation=?8",
                params![
                    waiting_for,
                    decision_id,
                    turn_id,
                    after,
                    now + 10_000,
                    now,
                    l.request_id,
                    l.lease_generation
                ],
            )
            .map_err(|e| e.to_string())?;
        if updated == 0 {
            return Ok(clean_body);
        }
    }
    let _ = db::upsert_pending_decision(
        &tx,
        &tenant.id,
        lease.map(|l| l.request_id.as_str()),
        &thread.id,
        &thread.kageha_session_id,
        turn_id,
        decision_kind,
        decision_id,
        decision_detail,
        expires_at,
    );
    db::update_thread_state(&tx, &thread.id, "waiting", Some(&waiting_for), turn_id)
        .map_err(|e| e.to_string())?;
    let _ = tx.execute(
        "UPDATE threads SET last_event_seq=MAX(last_event_seq, ?1) WHERE id=?2",
        rusqlite::params![after, thread.id],
    );
    let _ = db::record_message(
        &tx,
        &tenant.id,
        &thread.id,
        &reply_channel_id,
        None,
        "out",
        &clean_body,
        &[],
        None,
    );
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
    if link_revoked_in_flight {
        let _ = outbound_gate::enqueue_held(&tx, &out_req, &out_meta, "origin_link_revoked_in_flight", now);
    } else {
        let _ = outbound_gate::enqueue_gated_with_meta(&tx, &out_req, &out_meta, now);
    }
    tx.commit().map_err(|e| e.to_string())?;
    Ok(clean_body)
}

#[allow(clippy::too_many_arguments)]
async fn finish_turn(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    thread: &ThreadRow,
    lease: Option<&RequestLease>,
    after: i64,
    result_status: &str,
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

    // Reply ALWAYS routes back to the initiating request's channel, peer & EXACT authenticated origin_link_id.
    let (reply_channel_id, reply_provider_account, reply_peer_id, origin_link_id) = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        resolve_reply_origin(&conn, thread, lease)
    };

    let public_url = db::effective_public_url(tenant, &cfg.public_url);
    let linq_is_local_test = reply_channel_id == "linq"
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
            reply_text.push_str(&format!(
                "\n\nSaved {} to Owner Desk -> Files.",
                skipped_names.join(", ")
            ));
        }
        channel_media
    };

    let clean_text = renderer::normalize_phone_text(&reply_text);
    let rendered = renderer::render_for_phone(&clean_text);

    // Persist result, consumed event cursor, and per-part delivery intents atomically in ONE transaction.
    let mut conn = db.lock().map_err(|_| "db poisoned".to_string())?;
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let now = db::now_ms();
    let final_admission_state = match result_status {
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
                params![
                    final_admission_state,
                    result_status,
                    clean_text,
                    after,
                    now,
                    l.request_id,
                    l.lease_generation
                ],
            )
            .map_err(|e| e.to_string())?;
        if updated == 0 {
            return Ok(clean_text);
        }
    }
    db::update_thread_state(&tx, &thread.id, "active", None, None).map_err(|e| e.to_string())?;
    tx.execute(
        "UPDATE threads SET pending_rest=?1, last_event_seq=MAX(last_event_seq, ?2) WHERE id=?3",
        rusqlite::params![rendered.remainder, after, thread.id],
    )
    .map_err(|e| e.to_string())?;
    db::record_message(
        &tx,
        &tenant.id,
        &thread.id,
        &reply_channel_id,
        None,
        "out",
        &clean_text,
        &staged_media,
        None,
    )
    .map_err(|e| e.to_string())?;

    let result_ref = lease.map(|l| l.request_id.as_str());
    let (dest_link_id, link_revoked_in_flight) = resolve_in_flight_dest_link(
        &tx,
        &tenant.id,
        &reply_channel_id,
        &reply_provider_account,
        &reply_peer_id,
        origin_link_id.as_deref(),
        now,
    );
    let mut part_idx: i64 = 0;
    let mut push_part = |body: &str, media: &[Value]| -> Result<(), String> {
        let dedupe_key = result_ref.map(|r| {
            format!(
                "res:{}:{}:{}:{}:part:{}",
                tenant.id, r, reply_channel_id, reply_peer_id, part_idx
            )
        });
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
        if link_revoked_in_flight {
            outbound_gate::enqueue_held(&tx, &req, &meta, "origin_link_revoked_in_flight", now)
        } else {
            outbound_gate::enqueue_gated_with_meta(&tx, &req, &meta, now)
        }
        .map(|_| ())
        .map_err(|e| e.to_string())
    };

    if rendered.chunks.is_empty() && !outbound_media.is_empty() {
        for media_item in &outbound_media {
            push_part("", std::slice::from_ref(media_item))?;
        }
    } else {
        // Channels where text and media are separate provider API calls (Telegram, AppleScript, WhatsApp QR)
        // must NEVER combine text + media into one outbox row, so a media retry can never duplicate accepted text.
        let atomic_text_and_media = matches!(
            reply_channel_id.as_str(),
            "linq" | "twilio_sms" | "twilio_whatsapp" | "desk"
        );
        let single_media_attached_to_last = atomic_text_and_media && outbound_media.len() == 1;
        for (idx, chunk) in rendered.chunks.iter().enumerate() {
            let chunk_media: &[Value] =
                if single_media_attached_to_last && idx == rendered.chunks.len() - 1 {
                    outbound_media.as_slice()
                } else {
                    &[]
                };
            push_part(chunk, chunk_media)?;
        }
        // Enqueue remaining media files as independent parts so each provider operation has its own receipt & retry.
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
            let due = {
                if let Ok(conn) = db.lock() {
                    db::claim_due_inbound_requests(
                        &conn,
                        "recovery",
                        RECOVERY_LEASE_TTL_MS,
                        10,
                        db::now_ms(),
                    )
                    .unwrap_or_default()
                } else {
                    Vec::new()
                }
            };
            for req in due {
                if let Err(e) = reconcile_leased_request(&db, &cfg, &queues, req).await {
                    eprintln!("Recovery reconcile error: {e}");
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

pub async fn reconcile_request_by_id(
    db: &Db,
    cfg: &Config,
    request_id: &str,
) -> Result<Option<String>, String> {
    let claimed = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        db::claim_inbound_request_lease(
            &conn,
            request_id,
            "reconcile-inline",
            RECOVERY_LEASE_TTL_MS,
            db::now_ms(),
        )
        .map_err(|e| e.to_string())?
    };
    let Some(req) = claimed else {
        return Ok(None);
    };
    let queues = Arc::new(crate::router::ChannelQueues::default());
    reconcile_leased_request(db, cfg, &queues, req).await
}

async fn reconcile_leased_request(
    db: &Db,
    cfg: &Config,
    queues: &Arc<crate::router::ChannelQueues>,
    req: InboundRequestRow,
) -> Result<Option<String>, String> {
    let lease = RequestLease {
        request_id: req.id.clone(),
        lease_generation: req.lease_generation,
    };
    let tenant = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        match db::get_tenant(&conn, &req.tenant_id).map_err(|e| e.to_string())? {
            Some(t) => t,
            None => return Ok(None),
        }
    };
    let kageha = KagehaClient::new(&tenant.kageha_url, &tenant.kageha_token);

    // Case 1: crashed right after durable intake before thread/session assignment
    if matches!(req.admission_state.as_str(), "received" | "routing") {
        if let (Some(tid), Some(sid)) = (req.thread_id.as_deref(), req.kageha_session_id.as_deref())
        {
            if let Some(payload_str) = req.payload_json.as_deref() {
                if let Ok(payload) = serde_json::from_str::<Value>(payload_str) {
                    let thread = {
                        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
                        db::get_thread(&conn, tid).map_err(|e| e.to_string())?
                    };
                    if let Some(thread) = thread {
                        let _session_guard = queues.session_lock(&tenant.id, sid);
                        let _g = _session_guard.lock().await;
                        return submit_or_reconcile_payload(
                            db, cfg, &tenant, &kageha, &thread, &req, &lease, &payload,
                        )
                        .await;
                    }
                }
            }
        }
        // Release lease so handle_durable_inbound can run full routing + submission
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
        if let Ok(conn) = db.lock() {
            let _ = db::release_inbound_request_lease(&conn, &req.id, req.lease_generation, db::now_ms());
        }
        let reply = Box::pin(crate::router::handle_durable_inbound(
            db.clone(),
            Arc::new(cfg.clone()),
            queues.clone(),
            req,
            msg,
        ))
        .await?;
        return Ok(Some(reply));
    }

    let (Some(tid), Some(sid)) = (req.thread_id.as_deref(), req.kageha_session_id.as_deref()) else {
        if let Ok(conn) = db.lock() {
            let _ = db::release_inbound_request_lease(
                &conn,
                &req.id,
                req.lease_generation,
                db::now_ms() + 10_000,
            );
        }
        return Ok(None);
    };
    let thread = {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
        db::get_thread(&conn, tid).map_err(|e| e.to_string())?
    };
    let Some(thread) = thread else {
        return Ok(None);
    };

    // Case 2: waiting (browser handoff / approval / question) -> check if resolved externally
    // (e.g. Owner Desk or Kageha WebUI) without re-notifying while still waiting.
    if req.admission_state == "waiting" {
        match kageha
            .poll_events(sid, req.turn_id.as_deref(), req.last_event_seq, 100)
            .await
        {
            Ok(page) => {
                let live = &page["live"];
                let expected_id = req.waiting_id.as_deref();
                let matching_approval = live.get("pending_approval").is_some_and(|v| {
                    v.is_object()
                        && match expected_id {
                            Some(eid) => {
                                v["approval_id"].as_str() == Some(eid)
                                    || v["id"].as_str() == Some(eid)
                            }
                            None => true,
                        }
                });
                let matching_handoff = live
                    .get("browser_handoffs")
                    .and_then(|v| v.as_array())
                    .is_some_and(|arr| match expected_id {
                        Some(eid) => arr.iter().any(|h| {
                            h["id"].as_str() == Some(eid)
                                || h["handoff_id"].as_str() == Some(eid)
                                || (eid == "active"
                                    && h.get("id").is_none()
                                    && h.get("handoff_id").is_none())
                        }),
                        None => !arr.is_empty(),
                    });
                let matching_input_wait = page["turn"].get("input_wait").is_some_and(|v| {
                    v.is_object()
                        && v["state"].as_str() == Some("waiting")
                        && match expected_id {
                            Some(eid) => {
                                v["question_id"].as_str() == Some(eid)
                                    || v["id"].as_str() == Some(eid)
                                    || (eid == "pending"
                                        && v.get("question_id").is_none()
                                        && v.get("id").is_none())
                            }
                            None => true,
                        }
                });
                let still_waiting = matching_approval || matching_handoff || matching_input_wait;
                if still_waiting {
                    if let Ok(conn) = db.lock() {
                        let _ = db::release_inbound_request_lease(
                            &conn,
                            &req.id,
                            req.lease_generation,
                            db::now_ms() + 10_000,
                        );
                    }
                    return Ok(None);
                }
                // Wait cleared externally! Transition back to accepted and finish cleanly.
                if let Ok(conn) = db.lock() {
                    let now = db::now_ms();
                    let changed = conn
                        .execute(
                            "UPDATE inbound_requests
                             SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL, updated_at=?1
                             WHERE id=?2 AND lease_generation=?3",
                            params![now, req.id, req.lease_generation],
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
                        req.turn_id.as_deref(),
                    );
                }
                return poll_recovery_slice(db, cfg, &tenant, &kageha, &thread, &req, &lease).await;
            }
            Err(_) => {
                if let Ok(conn) = db.lock() {
                    let _ = db::release_inbound_request_lease(
                        &conn,
                        &req.id,
                        req.lease_generation,
                        db::now_ms() + 10_000,
                    );
                }
                return Ok(None);
            }
        }
    }

    // Case 2b: interrupted without a persisted summary -> inspect saved turn/receipt evidence
    // and surface an honest interruption outcome (never silently stranding or duplicating effects).
    if req.admission_state == "interrupted" && req.result_summary.is_none() {
        let mut recovered_text = String::new();
        let mut recovered_files: Vec<Value> = Vec::new();
        if let Some(tid) = req.turn_id.as_deref() {
            if let SavedTurnOutcome::Found(saved) = kageha.get_saved_turn(sid, tid).await {
                if let Some(txt) = saved["answer"]
                    .as_str()
                    .or_else(|| saved["summary"].as_str())
                    .filter(|s| !s.trim().is_empty())
                {
                    recovered_text = txt.to_string();
                }
                for key in ["files", "artifacts", "turn_artifacts"] {
                    if let Some(arr) = saved[key].as_array() {
                        for item in arr {
                            if item.get("available").and_then(|v| v.as_bool()) == Some(false) {
                                continue;
                            }
                            if let Some(p) = item.as_str().or_else(|| item["path"].as_str()) {
                                push_unique_artifact(&mut recovered_files, p, item);
                            }
                        }
                    }
                }
            }
        }
        if recovered_text.trim().is_empty() {
            recovered_text = honest_empty_result_message("interrupted").to_string();
        }
        let reply = finish_turn(
            db,
            cfg,
            &tenant,
            &kageha,
            &thread,
            Some(&lease),
            req.last_event_seq,
            "interrupted",
            &recovered_text,
            &recovered_files,
        )
        .await?;
        return Ok(Some(reply));
    }

    // Case 3: submitting or uncertain -> reconcile via GET /api/sessions/{s}/requests/{r} before ANY resubmit!
    if matches!(req.admission_state.as_str(), "submitting" | "uncertain") {
        match kageha.get_request_receipt(sid, &req.client_request_id).await {
            RequestLookupOutcome::Found(val) => {
                let receipt = &val["receipt"];
                let state = receipt["state"].as_str().unwrap_or("");
                let turn_id = receipt["turn_id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .or_else(|| req.turn_id.clone());
                let result_status = receipt["result_status"].as_str().unwrap_or("");
                let pre_effect = receipt["pre_effect"].as_str();
                match state {
                    "received" => {
                        // Pending admission (empty turn_id): keep polling with backoff, never duplicate.
                        if let Ok(conn) = db.lock() {
                            let _ = db::release_inbound_request_lease(
                                &conn,
                                &req.id,
                                req.lease_generation,
                                db::now_ms() + 2_000,
                            );
                        }
                        return Ok(None);
                    }
                    "accepted" => {
                        if let Ok(conn) = db.lock() {
                            let _ = conn.execute(
                                "UPDATE inbound_requests
                                 SET admission_state='accepted', turn_id=COALESCE(?1, turn_id), updated_at=?2
                                 WHERE id=?3 AND lease_generation=?4",
                                params![turn_id.as_deref(), db::now_ms(), req.id, req.lease_generation],
                            );
                        }
                    }
                    "interrupted" => {
                        let msg = if let Some(eff) = pre_effect {
                            format!("This task was interrupted ({eff}) before confirmation. Check Owner Desk before retrying.")
                        } else {
                            "This task was interrupted before finishing — check Owner Desk to review what completed or continue.".into()
                        };
                        let reply = finish_turn(
                            db,
                            cfg,
                            &tenant,
                            &kageha,
                            &thread,
                            Some(&lease),
                            req.last_event_seq,
                            "interrupted",
                            &msg,
                            &[],
                        )
                        .await?;
                        return Ok(Some(reply));
                    }
                    "finished" => {
                        if turn_id.is_none() && result_status == "interrupted" {
                            let msg = if let Some(eff) = pre_effect {
                                format!("Admission was interrupted after {eff}. Check Owner Desk before repeating this action.")
                            } else {
                                "Admission was interrupted before execution — check Owner Desk to retry safely.".into()
                            };
                            let reply = finish_turn(
                                db,
                                cfg,
                                &tenant,
                                &kageha,
                                &thread,
                                Some(&lease),
                                req.last_event_seq,
                                "interrupted",
                                &msg,
                                &[],
                            )
                            .await?;
                            return Ok(Some(reply));
                        }
                        if let Ok(conn) = db.lock() {
                            let _ = conn.execute(
                                "UPDATE inbound_requests
                                 SET admission_state='accepted', turn_id=COALESCE(?1, turn_id), updated_at=?2
                                 WHERE id=?3 AND lease_generation=?4",
                                params![turn_id.as_deref(), db::now_ms(), req.id, req.lease_generation],
                            );
                        }
                    }
                    _ => {
                        // Rejected or unknown receipt state
                        if result_status == "rejected" || receipt["admission"].as_str() == Some("rejected") {
                            let reason = receipt["message"]
                                .as_str()
                                .or_else(|| receipt["error"].as_str())
                                .unwrap_or("Request was rejected by Kageha");
                            if let Ok(conn) = db.lock() {
                                let _ = conn.execute(
                                    "UPDATE inbound_requests
                                     SET admission_state='rejected', result_status='rejected', error_detail=?1,
                                         lease_owner=NULL, lease_expires_at=0, updated_at=?2
                                     WHERE id=?3 AND lease_generation=?4",
                                    params![reason, db::now_ms(), req.id, req.lease_generation],
                                );
                            }
                            return Ok(None);
                        }
                    }
                }
                // Fall through to event/turn polling below with resolved turn_id!
                let mut updated_req = req.clone();
                updated_req.turn_id = turn_id;
                return poll_recovery_slice(db, cfg, &tenant, &kageha, &thread, &updated_req, &lease)
                    .await;
            }
            RequestLookupOutcome::RequestNotFound {
                session_exists,
                session_erased,
            } => {
                // Only resubmit when Kageha explicitly confirms:
                // 1) request_lookup + replay_protection capabilities,
                // 2) session_exists == true && session_erased == false on this request lookup,
                // 3) safe frozen payload present with bounded attempts.
                let caps = kageha.capabilities().await.unwrap_or_default();
                if caps.request_lookup
                    && caps.replay_protection
                    && session_exists
                    && !session_erased
                    && req.attempts < 2
                {
                    if let Some(payload_str) = req.payload_json.as_deref() {
                        if let Ok(payload) = serde_json::from_str::<Value>(payload_str) {
                            let _session_guard = queues.session_lock(&tenant.id, sid);
                            let _g = _session_guard.lock().await;
                            return submit_or_reconcile_payload(
                                db, cfg, &tenant, &kageha, &thread, &req, &lease, &payload,
                            )
                            .await;
                        }
                    }
                }
                // Cannot safely prove non-admission: keep open/uncertain with backoff and never duplicate blindly.
                let backoff = (5_000i64 * (1i64 << req.attempts.clamp(0, 5))).min(60_000);
                if let Ok(conn) = db.lock() {
                    let _ = db::release_inbound_request_lease(
                        &conn,
                        &req.id,
                        req.lease_generation,
                        db::now_ms() + backoff,
                    );
                }
                return Ok(None);
            }
            RequestLookupOutcome::SessionNotFound => {
                // Session does not exist or was erased: never auto-resubmit; mark rejected/uncertain honestly.
                if let Ok(conn) = db.lock() {
                    let _ = conn.execute(
                        "UPDATE inbound_requests
                         SET admission_state='rejected', result_status='unconfirmed',
                             error_detail='Kageha session not found or erased during recovery',
                             lease_owner=NULL, lease_expires_at=0, updated_at=?1
                         WHERE id=?2 AND lease_generation=?3",
                        params![db::now_ms(), req.id, req.lease_generation],
                    );
                }
                return Ok(None);
            }
            RequestLookupOutcome::EndpointMissing | RequestLookupOutcome::Unavailable(_) => {
                let backoff = (5_000i64 * (1i64 << req.attempts.clamp(0, 5))).min(60_000);
                if let Ok(conn) = db.lock() {
                    let _ = db::release_inbound_request_lease(
                        &conn,
                        &req.id,
                        req.lease_generation,
                        db::now_ms() + backoff,
                    );
                }
                return Ok(None);
            }
        }
    }

    // Case 3: accepted -> poll a bounded slice and persist progress
    poll_recovery_slice(db, cfg, &tenant, &kageha, &thread, &req, &lease).await
}

#[allow(clippy::too_many_arguments)]
async fn submit_or_reconcile_payload(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    thread: &ThreadRow,
    req: &InboundRequestRow,
    lease: &RequestLease,
    payload: &Value,
) -> Result<Option<String>, String> {
    {
        let conn = db.lock().map_err(|_| "db poisoned".to_string())?;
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
        SendChatOutcome::Accepted {
            turn_id,
            after_sequence,
            answer,
            ..
        } => {
            let after = after_sequence.unwrap_or(req.last_event_seq);
            if let Ok(conn) = db.lock() {
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET admission_state='accepted', turn_id=COALESCE(?1, turn_id),
                         last_event_seq=MAX(last_event_seq, ?2), error_detail=NULL, updated_at=?3
                     WHERE id=?4 AND lease_generation=?5",
                    params![turn_id.as_deref(), after, db::now_ms(), req.id, req.lease_generation],
                );
            }
            if let Some(ans) = answer {
                let reply = finish_turn(
                    db,
                    cfg,
                    tenant,
                    kageha,
                    thread,
                    Some(lease),
                    after,
                    "verified",
                    &ans,
                    &[],
                )
                .await?;
                return Ok(Some(reply));
            }
            let mut next_req = req.clone();
            next_req.turn_id = turn_id;
            next_req.last_event_seq = after;
            poll_recovery_slice(db, cfg, tenant, kageha, thread, &next_req, lease).await
        }
        SendChatOutcome::Conflict { code, message, .. }
            if matches!(code.as_str(), "admission_in_progress" | "session_busy") =>
        {
            if let Ok(conn) = db.lock() {
                let _ = db::release_inbound_request_lease(
                    &conn,
                    &req.id,
                    req.lease_generation,
                    db::now_ms() + 3_000,
                );
            }
            let _ = message;
            Ok(None)
        }
        SendChatOutcome::Conflict { message, .. } => {
            if let Ok(conn) = db.lock() {
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET admission_state='rejected', result_status='rejected', error_detail=?1,
                         lease_owner=NULL, lease_expires_at=0, updated_at=?2
                     WHERE id=?3 AND lease_generation=?4",
                    params![message, db::now_ms(), req.id, req.lease_generation],
                );
            }
            Ok(None)
        }
        SendChatOutcome::TransportError(err) | SendChatOutcome::HttpError { message: err, .. } => {
            if let Ok(conn) = db.lock() {
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET admission_state='uncertain', error_detail=?1,
                         lease_owner=NULL, lease_expires_at=0, next_check_at=?2, updated_at=?3
                     WHERE id=?4 AND lease_generation=?5",
                    params![err, db::now_ms() + 5_000, db::now_ms(), req.id, req.lease_generation],
                );
            }
            Ok(None)
        }
    }
}

async fn poll_recovery_slice(
    db: &Db,
    cfg: &Config,
    tenant: &Tenant,
    kageha: &KagehaClient,
    thread: &ThreadRow,
    req: &InboundRequestRow,
    lease: &RequestLease,
) -> Result<Option<String>, String> {
    let start_seq = req.last_event_seq.max(thread.last_event_seq);
    match poll_with_budget(
        db,
        cfg,
        tenant,
        kageha,
        thread,
        Some(lease),
        req.turn_id.as_deref(),
        start_seq,
        RECOVERY_SLICE_SECS,
    )
    .await
    {
        Ok(PollOutcome::Settled(reply)) => Ok(Some(reply)),
        Ok(PollOutcome::TimedOut(last_seq)) => {
            if let Ok(conn) = db.lock() {
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET last_event_seq=MAX(last_event_seq, ?1), lease_owner=NULL,
                         lease_expires_at=0, next_check_at=?2, updated_at=?3
                     WHERE id=?4 AND lease_generation=?5",
                    params![
                        last_seq,
                        db::now_ms() + 2_000,
                        db::now_ms(),
                        req.id,
                        req.lease_generation
                    ],
                );
                let _ = conn.execute(
                    "UPDATE threads SET last_event_seq=MAX(last_event_seq, ?1) WHERE id=?2",
                    params![last_seq, thread.id],
                );
            }
            Ok(None)
        }
        Err(e) => {
            if let Ok(conn) = db.lock() {
                let _ = conn.execute(
                    "UPDATE inbound_requests
                     SET error_detail=?1, lease_owner=NULL, lease_expires_at=0,
                         next_check_at=?2, updated_at=?3
                     WHERE id=?4 AND lease_generation=?5",
                    params![e, db::now_ms() + 5_000, db::now_ms(), req.id, req.lease_generation],
                );
            }
            Ok(None)
        }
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
        };
        let ctx = build_personal_context(&db, &cfg, &tenant, &thread, "full");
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
}
