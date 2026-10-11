use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

pub type Db = Arc<Mutex<Connection>>;

pub const DEFAULT_TENANT: &str = "default";

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn open(path: &Path) -> rusqlite::Result<Db> {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let conn = Connection::open(path)?;
    init(&conn)?;
    Ok(Arc::new(Mutex::new(conn)))
}

#[cfg(test)]
pub fn open_memory() -> rusqlite::Result<Db> {
    let conn = Connection::open_in_memory()?;
    init(&conn)?;
    Ok(Arc::new(Mutex::new(conn)))
}

fn init(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;

         CREATE TABLE IF NOT EXISTS tenants (
             id TEXT PRIMARY KEY,
             slug TEXT NOT NULL UNIQUE,
             kageha_url TEXT NOT NULL,
             kageha_token TEXT NOT NULL DEFAULT '',
             timezone TEXT NOT NULL DEFAULT 'UTC',
             quiet_start INTEGER NOT NULL DEFAULT 22,
             quiet_end INTEGER NOT NULL DEFAULT 8,
             digest_hour INTEGER,
             bridge_token_hash TEXT,
             created_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS auth_sessions (
             token_hash TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             role TEXT NOT NULL DEFAULT 'owner',
             expires_at INTEGER NOT NULL,
             last_seen_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS invites (
             code_hash TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             expires_at INTEGER NOT NULL,
             used_at INTEGER
         );

         CREATE TABLE IF NOT EXISTS channel_accounts (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             kind TEXT NOT NULL,
             external_id TEXT NOT NULL,
             config_json TEXT NOT NULL DEFAULT '{}',
             enabled INTEGER NOT NULL DEFAULT 1,
             UNIQUE(tenant_id, kind, external_id)
         );

         CREATE TABLE IF NOT EXISTS threads (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             peer_id TEXT NOT NULL,
             kageha_session_id TEXT NOT NULL,
             title TEXT NOT NULL DEFAULT '',
             state TEXT NOT NULL DEFAULT 'active',
             waiting_for TEXT,
             last_turn_id TEXT,
             last_event_seq INTEGER NOT NULL DEFAULT 0,
             pending_rest TEXT,
             updated_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_threads_lookup
             ON threads(tenant_id, channel_id, peer_id, updated_at DESC);

         CREATE TABLE IF NOT EXISTS messages (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             external_msg_id TEXT,
             direction TEXT NOT NULL,
             body TEXT NOT NULL,
             media_json TEXT NOT NULL DEFAULT '[]',
             reply_to_external_id TEXT,
             created_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_messages_ext
             ON messages(tenant_id, channel_id, external_msg_id);
         CREATE INDEX IF NOT EXISTS idx_messages_thread
             ON messages(thread_id, created_at DESC);

         CREATE TABLE IF NOT EXISTS outbox (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             peer_id TEXT NOT NULL,
             thread_id TEXT,
             category TEXT NOT NULL,
             dedupe_key TEXT,
             body TEXT NOT NULL,
             media_json TEXT NOT NULL DEFAULT '[]',
             status TEXT NOT NULL DEFAULT 'queued',
             suppression_reason TEXT,
             attempts INTEGER NOT NULL DEFAULT 0,
             next_attempt_at INTEGER NOT NULL,
             created_at INTEGER NOT NULL
         );
         CREATE UNIQUE INDEX IF NOT EXISTS idx_outbox_dedupe
             ON outbox(tenant_id, dedupe_key) WHERE dedupe_key IS NOT NULL;
         CREATE INDEX IF NOT EXISTS idx_outbox_dispatch
             ON outbox(status, next_attempt_at);

         CREATE TABLE IF NOT EXISTS outbound_policy_log (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             category TEXT NOT NULL,
             dispatched_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_policy_log_window
             ON outbound_policy_log(tenant_id, channel_id, dispatched_at);

         CREATE TABLE IF NOT EXISTS reminders (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             peer_id TEXT NOT NULL,
             thread_id TEXT,
             title TEXT NOT NULL,
             due_at INTEGER NOT NULL,
             status TEXT NOT NULL DEFAULT 'pending',
             created_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_reminders_due
             ON reminders(status, due_at);

         CREATE TABLE IF NOT EXISTS event_follows (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             peer_id TEXT NOT NULL,
             source_uid TEXT NOT NULL,
             title TEXT NOT NULL,
             start_at INTEGER NOT NULL,
             timezone TEXT NOT NULL,
             location TEXT,
             status TEXT NOT NULL DEFAULT 'active',
             reminded_at INTEGER,
             updated_at INTEGER NOT NULL,
             UNIQUE(tenant_id, source_uid)
         );

         CREATE TABLE IF NOT EXISTS schedule_deliveries (
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             schedule_id TEXT NOT NULL,
             due_at INTEGER NOT NULL,
             delivered_at INTEGER NOT NULL,
             PRIMARY KEY(tenant_id, schedule_id, due_at)
         );

         CREATE TABLE IF NOT EXISTS media_blobs (
             token TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             filename TEXT NOT NULL,
             mime_type TEXT NOT NULL,
             path TEXT NOT NULL,
             size_bytes INTEGER NOT NULL,
             expires_at INTEGER NOT NULL
         );",
    )?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tenant {
    pub id: String,
    pub slug: String,
    pub kageha_url: String,
    pub kageha_token: String,
    pub timezone: String,
    pub quiet_start: u8,
    pub quiet_end: u8,
    pub digest_hour: Option<u8>,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThreadRow {
    pub id: String,
    pub tenant_id: String,
    pub channel_id: String,
    pub peer_id: String,
    pub kageha_session_id: String,
    pub title: String,
    pub state: String,
    pub waiting_for: Option<String>,
    pub last_turn_id: Option<String>,
    pub last_event_seq: i64,
    pub pending_rest: Option<String>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxRow {
    pub id: String,
    pub tenant_id: String,
    pub channel_id: String,
    pub peer_id: String,
    pub thread_id: Option<String>,
    pub category: String,
    pub dedupe_key: Option<String>,
    pub body: String,
    pub media_json: String,
    pub status: String,
    pub suppression_reason: Option<String>,
    pub attempts: i64,
    pub next_attempt_at: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReminderRow {
    pub id: String,
    pub tenant_id: String,
    pub channel_id: String,
    pub peer_id: String,
    pub thread_id: Option<String>,
    pub title: String,
    pub due_at: i64,
    pub status: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventFollowRow {
    pub id: String,
    pub tenant_id: String,
    pub channel_id: String,
    pub peer_id: String,
    pub source_uid: String,
    pub title: String,
    pub start_at: i64,
    pub timezone: String,
    pub location: Option<String>,
    pub status: String,
    pub reminded_at: Option<i64>,
    pub updated_at: i64,
}

pub fn ensure_default_tenant(
    conn: &Connection,
    kageha_url: &str,
    kageha_token: &str,
    timezone: &str,
    quiet_start: u8,
    quiet_end: u8,
) -> rusqlite::Result<Tenant> {
    if let Some(existing) = get_tenant(conn, DEFAULT_TENANT)? {
        conn.execute(
            "UPDATE tenants SET kageha_url=?1, kageha_token=?2 WHERE id=?3",
            params![kageha_url, kageha_token, DEFAULT_TENANT],
        )?;
        return Ok(Tenant {
            kageha_url: kageha_url.to_string(),
            kageha_token: kageha_token.to_string(),
            ..existing
        });
    }
    let created_at = now_ms();
    conn.execute(
        "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            DEFAULT_TENANT,
            DEFAULT_TENANT,
            kageha_url,
            kageha_token,
            timezone,
            quiet_start as i64,
            quiet_end as i64,
            created_at
        ],
    )?;
    get_tenant(conn, DEFAULT_TENANT).map(|t| t.expect("inserted default tenant"))
}

pub fn get_tenant(conn: &Connection, id: &str) -> rusqlite::Result<Option<Tenant>> {
    conn.query_row(
        "SELECT id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, digest_hour, created_at
         FROM tenants WHERE id=?1",
        [id],
        |r| {
            Ok(Tenant {
                id: r.get(0)?,
                slug: r.get(1)?,
                kageha_url: r.get(2)?,
                kageha_token: r.get(3)?,
                timezone: r.get(4)?,
                quiet_start: r.get::<_, i64>(5)? as u8,
                quiet_end: r.get::<_, i64>(6)? as u8,
                digest_hour: r.get::<_, Option<i64>>(7)?.map(|h| h as u8),
                created_at: r.get(8)?,
            })
        },
    )
    .optional()
}

pub fn list_tenants(conn: &Connection) -> rusqlite::Result<Vec<Tenant>> {
    let mut stmt = conn.prepare(
        "SELECT id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, digest_hour, created_at
         FROM tenants ORDER BY created_at ASC",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(Tenant {
            id: r.get(0)?,
            slug: r.get(1)?,
            kageha_url: r.get(2)?,
            kageha_token: r.get(3)?,
            timezone: r.get(4)?,
            quiet_start: r.get::<_, i64>(5)? as u8,
            quiet_end: r.get::<_, i64>(6)? as u8,
            digest_hour: r.get::<_, Option<i64>>(7)?.map(|h| h as u8),
            created_at: r.get(8)?,
        })
    })?;
    rows.collect()
}

pub fn list_threads_for_peer(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    peer_id: &str,
    limit: usize,
) -> rusqlite::Result<Vec<ThreadRow>> {
    let mut stmt = conn.prepare(
        "SELECT id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, waiting_for,
                last_turn_id, last_event_seq, pending_rest, updated_at
         FROM threads
         WHERE tenant_id=?1 AND channel_id=?2 AND peer_id=?3
         ORDER BY updated_at DESC
         LIMIT ?4",
    )?;
    let rows = stmt.query_map(
        params![tenant_id, channel_id, peer_id, limit as i64],
        map_thread,
    )?;
    rows.collect()
}

pub fn list_threads_for_tenant(
    conn: &Connection,
    tenant_id: &str,
    limit: usize,
) -> rusqlite::Result<Vec<ThreadRow>> {
    let mut stmt = conn.prepare(
        "SELECT id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, waiting_for,
                last_turn_id, last_event_seq, pending_rest, updated_at
         FROM threads
         WHERE tenant_id=?1
         ORDER BY updated_at DESC
         LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![tenant_id, limit as i64], map_thread)?;
    rows.collect()
}

pub fn get_thread(conn: &Connection, thread_id: &str) -> rusqlite::Result<Option<ThreadRow>> {
    conn.query_row(
        "SELECT id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, waiting_for,
                last_turn_id, last_event_seq, pending_rest, updated_at
         FROM threads WHERE id=?1",
        [thread_id],
        map_thread,
    )
    .optional()
}

pub fn find_thread_by_external_msg(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    external_msg_id: &str,
) -> rusqlite::Result<Option<ThreadRow>> {
    let thread_id: Option<String> = conn
        .query_row(
            "SELECT thread_id FROM messages
             WHERE tenant_id=?1 AND channel_id=?2 AND external_msg_id=?3
             ORDER BY created_at DESC LIMIT 1",
            params![tenant_id, channel_id, external_msg_id],
            |r| r.get(0),
        )
        .optional()?;
    match thread_id {
        Some(id) => get_thread(conn, &id),
        None => Ok(None),
    }
}

pub fn create_thread(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    peer_id: &str,
    kageha_session_id: &str,
    title: &str,
) -> rusqlite::Result<ThreadRow> {
    let id = format!("thr_{}", uuid::Uuid::new_v4().simple());
    let now = now_ms();
    conn.execute(
        "INSERT INTO threads(id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'active', ?7)",
        params![id, tenant_id, channel_id, peer_id, kageha_session_id, title, now],
    )?;
    get_thread(conn, &id).map(|t| t.expect("inserted thread"))
}

pub fn update_thread_state(
    conn: &Connection,
    thread_id: &str,
    state: &str,
    waiting_for: Option<&str>,
    last_turn_id: Option<&str>,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE threads
         SET state=?1, waiting_for=?2, last_turn_id=COALESCE(?3, last_turn_id), updated_at=?4
         WHERE id=?5",
        params![state, waiting_for, last_turn_id, now_ms(), thread_id],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn record_message(
    conn: &Connection,
    tenant_id: &str,
    thread_id: &str,
    channel_id: &str,
    external_msg_id: Option<&str>,
    direction: &str,
    body: &str,
    media: &[Value],
    reply_to_external_id: Option<&str>,
) -> rusqlite::Result<String> {
    let id = format!("msg_{}", uuid::Uuid::new_v4().simple());
    let media_json = serde_json::to_string(media).unwrap_or_else(|_| "[]".into());
    conn.execute(
        "INSERT INTO messages(id, tenant_id, thread_id, channel_id, external_msg_id, direction, body, media_json, reply_to_external_id, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            id,
            tenant_id,
            thread_id,
            channel_id,
            external_msg_id,
            direction,
            body,
            media_json,
            reply_to_external_id,
            now_ms()
        ],
    )?;
    Ok(id)
}

fn map_thread(r: &rusqlite::Row<'_>) -> rusqlite::Result<ThreadRow> {
    Ok(ThreadRow {
        id: r.get(0)?,
        tenant_id: r.get(1)?,
        channel_id: r.get(2)?,
        peer_id: r.get(3)?,
        kageha_session_id: r.get(4)?,
        title: r.get(5)?,
        state: r.get(6)?,
        waiting_for: r.get(7)?,
        last_turn_id: r.get(8)?,
        last_event_seq: r.get(9)?,
        pending_rest: r.get(10)?,
        updated_at: r.get(11)?,
    })
}

pub fn map_outbox(r: &rusqlite::Row<'_>) -> rusqlite::Result<OutboxRow> {
    Ok(OutboxRow {
        id: r.get(0)?,
        tenant_id: r.get(1)?,
        channel_id: r.get(2)?,
        peer_id: r.get(3)?,
        thread_id: r.get(4)?,
        category: r.get(5)?,
        dedupe_key: r.get(6)?,
        body: r.get(7)?,
        media_json: r.get(8)?,
        status: r.get(9)?,
        suppression_reason: r.get(10)?,
        attempts: r.get(11)?,
        next_attempt_at: r.get(12)?,
        created_at: r.get(13)?,
    })
}
