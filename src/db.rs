use crate::config::LinqConfig;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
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
        // Back up existing state before running additive schema migrations.
        if path.exists() && std::fs::metadata(path).map(|m| m.len() > 0).unwrap_or(false) {
            let backup_dir = parent.join("backups");
            let _ = std::fs::create_dir_all(&backup_dir);
            let backup_file = backup_dir.join(format!("yori-pre-v{}.sqlite", env!("CARGO_PKG_VERSION")));
            if !backup_file.exists() {
                let _ = std::fs::copy(path, &backup_file);
            }
        }
    }
    let conn = Connection::open(path)?;
    init(&conn)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(Arc::new(Mutex::new(conn)))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreSummary {
    pub reconciled_outbox: usize,
    pub released_leases: usize,
}

/// Copies the SQLite database safely to `dest_path` using SQLite `VACUUM INTO` when possible,
/// falling back to direct copy.
pub fn backup_database(src_path: &Path, dest_path: &Path) -> Result<(), String> {
    if !src_path.exists() {
        return Err(format!("Database not found at {}", src_path.display()));
    }
    if let Some(parent) = dest_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    if dest_path.exists() {
        std::fs::remove_file(dest_path).map_err(|e| e.to_string())?;
    }
    let conn = Connection::open(src_path).map_err(|e| e.to_string())?;
    let dest_sql = dest_path.to_string_lossy().replace('\'', "''");
    if conn
        .execute(&format!("VACUUM INTO '{dest_sql}'"), [])
        .is_err()
    {
        std::fs::copy(src_path, dest_path).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Restores a backup database into `target_path` in isolation and reconciles ALL in-flight
/// operations (orphaned `sending` outbox rows -> `unconfirmed`, active inbound leases released)
/// BEFORE allowing any new external sends.
pub fn restore_and_reconcile(backup_path: &Path, target_path: &Path) -> Result<RestoreSummary, String> {
    if !backup_path.exists() {
        return Err(format!("Backup file not found: {}", backup_path.display()));
    }
    if let Some(parent) = target_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    // Preserve current DB if it exists before overwriting.
    if target_path.exists() {
        let safety_copy = target_path.with_extension(format!("pre-restore-{}.sqlite", now_ms()));
        let _ = std::fs::copy(target_path, &safety_copy);
    }
    std::fs::copy(backup_path, target_path).map_err(|e| e.to_string())?;
    let _ = std::fs::remove_file(format!("{}-wal", target_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", target_path.display()));

    let conn = Connection::open(target_path).map_err(|e| e.to_string())?;
    init(&conn).map_err(|e| e.to_string())?;
    let now = now_ms();
    let reconciled_sending = crate::outbound_gate::reconcile_orphaned_sending(&conn, now, now)
        .map_err(|e| e.to_string())?;
    // Hold ALL pre-backup queued external sends so restoring a backup NEVER replays an
    // external message that may already have been delivered after the backup was taken!
    let held_queued_external = conn
        .execute(
            "UPDATE outbox
             SET delivery_state='held', status='held',
                 suppression_reason='restored_from_backup_requires_reconciliation'
             WHERE delivery_state='queued' AND channel_id != 'desk'",
            [],
        )
        .map_err(|e| e.to_string())?;
    let reconciled_outbox = reconciled_sending + held_queued_external;
    let released_leases = conn
        .execute(
            "UPDATE inbound_requests
             SET lease_owner=NULL, lease_expires_at=0,
                 admission_state=CASE WHEN admission_state='submitting' THEN 'uncertain' ELSE admission_state END,
                 updated_at=?1
             WHERE lease_owner IS NOT NULL OR admission_state='submitting'",
            params![now],
        )
        .map_err(|e| e.to_string())?;
    Ok(RestoreSummary {
        reconciled_outbox,
        released_leases,
    })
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
             public_url TEXT,
             autonomy TEXT NOT NULL DEFAULT 'full',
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
             updated_at INTEGER NOT NULL,
             last_owner_at INTEGER NOT NULL DEFAULT 0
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
         );

         CREATE TABLE IF NOT EXISTS channel_configs (
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             config_json TEXT NOT NULL,
             updated_at INTEGER NOT NULL,
             PRIMARY KEY(tenant_id, channel_id)
         );

         CREATE TABLE IF NOT EXISTS inbound_requests (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             provider_account TEXT NOT NULL DEFAULT '',
             peer_id TEXT NOT NULL,
             provider_event_id TEXT,
             local_message_id TEXT,
             client_request_id TEXT NOT NULL,
             thread_id TEXT,
             kageha_session_id TEXT,
             turn_id TEXT,
             raw_text TEXT NOT NULL DEFAULT '',
             media_json TEXT NOT NULL DEFAULT '[]',
             reply_to_external_id TEXT,
             payload_json TEXT,
             admission_state TEXT NOT NULL DEFAULT 'received',
             waiting_for TEXT,
             waiting_id TEXT,
             last_event_seq INTEGER NOT NULL DEFAULT 0,
             lease_owner TEXT,
             lease_generation INTEGER NOT NULL DEFAULT 0,
             lease_expires_at INTEGER NOT NULL DEFAULT 0,
             next_check_at INTEGER NOT NULL DEFAULT 0,
             attempts INTEGER NOT NULL DEFAULT 0,
             result_status TEXT,
             result_summary TEXT,
             error_detail TEXT,
             received_at INTEGER NOT NULL,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL
         );
         CREATE UNIQUE INDEX IF NOT EXISTS idx_inbound_provider_event
             ON inbound_requests(tenant_id, channel_id, provider_account, peer_id, provider_event_id)
             WHERE provider_event_id IS NOT NULL;
         CREATE UNIQUE INDEX IF NOT EXISTS idx_inbound_client_req
             ON inbound_requests(tenant_id, client_request_id);
         CREATE INDEX IF NOT EXISTS idx_inbound_reconcile
             ON inbound_requests(admission_state, next_check_at);

         CREATE TABLE IF NOT EXISTS channel_cursors (
             tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             provider_account TEXT NOT NULL DEFAULT '',
             cursor_value INTEGER NOT NULL DEFAULT 0,
             updated_at INTEGER NOT NULL,
             PRIMARY KEY(tenant_id, channel_id, provider_account)
         );

         CREATE TABLE IF NOT EXISTS pending_decisions (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
             request_id TEXT,
             thread_id TEXT NOT NULL,
             kageha_session_id TEXT NOT NULL,
             turn_id TEXT,
             kind TEXT NOT NULL,
             decision_id TEXT NOT NULL,
             detail TEXT NOT NULL DEFAULT '',
             status TEXT NOT NULL DEFAULT 'pending',
             expires_at INTEGER,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL,
             UNIQUE(tenant_id, kageha_session_id, kind, decision_id)
         );
         CREATE INDEX IF NOT EXISTS idx_pending_decisions_lookup
             ON pending_decisions(tenant_id, status, updated_at DESC);

         CREATE TABLE IF NOT EXISTS delivery_attempts (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
             outbox_id TEXT NOT NULL REFERENCES outbox(id) ON DELETE CASCADE,
             attempt_no INTEGER NOT NULL,
             provider_request_key TEXT,
             provider_receipt TEXT,
             outcome TEXT NOT NULL,
             error_detail TEXT,
             started_at INTEGER NOT NULL,
             finished_at INTEGER
         );
         CREATE INDEX IF NOT EXISTS idx_delivery_attempts_outbox
             ON delivery_attempts(outbox_id, attempt_no DESC);

         CREATE TABLE IF NOT EXISTS channel_link_challenges (
             code_hash TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
             channel_id TEXT NOT NULL,
             provider_account TEXT NOT NULL DEFAULT '',
             peer_id TEXT NOT NULL,
             conversation_kind TEXT NOT NULL DEFAULT 'private',
             issued_by TEXT NOT NULL DEFAULT 'owner',
             attempts INTEGER NOT NULL DEFAULT 0,
             max_attempts INTEGER NOT NULL DEFAULT 5,
             expires_at INTEGER NOT NULL,
             used_at INTEGER,
             revoked_at INTEGER,
             created_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_link_challenges_binding
             ON channel_link_challenges(tenant_id, channel_id, provider_account, peer_id);

         CREATE TABLE IF NOT EXISTS verified_channel_links (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
             owner_id TEXT NOT NULL DEFAULT 'owner',
             channel_id TEXT NOT NULL,
             provider_account TEXT NOT NULL DEFAULT '',
             peer_id TEXT NOT NULL,
             display_label TEXT NOT NULL DEFAULT '',
             status TEXT NOT NULL DEFAULT 'active',
             verified_at INTEGER NOT NULL,
             revoked_at INTEGER,
             expires_at INTEGER,
             updated_at INTEGER NOT NULL
         );
         CREATE UNIQUE INDEX IF NOT EXISTS idx_verified_active_binding
             ON verified_channel_links(channel_id, provider_account, peer_id)
             WHERE status='active';
         CREATE INDEX IF NOT EXISTS idx_verified_links_tenant
             ON verified_channel_links(tenant_id, status, updated_at DESC);

         CREATE TABLE IF NOT EXISTS owner_preferences (
             tenant_id TEXT PRIMARY KEY REFERENCES tenants(id) ON DELETE CASCADE,
             preferred_link_id TEXT REFERENCES verified_channel_links(id),
             updated_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS tenant_provisioning_ops (
             id TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             invite_code_hash TEXT NOT NULL UNIQUE,
             redeemer_id TEXT NOT NULL,
             state TEXT NOT NULL DEFAULT 'reserved',
             runtime_version TEXT NOT NULL DEFAULT '',
             worker_data_dir TEXT NOT NULL DEFAULT '',
             assigned_email TEXT,
             attempts INTEGER NOT NULL DEFAULT 1,
             last_error TEXT,
             session_issued_at INTEGER,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_provisioning_ops_tenant
             ON tenant_provisioning_ops(tenant_id, state, updated_at DESC);

         CREATE TABLE IF NOT EXISTS managed_gateway_tokens (
             token_hash TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             scope TEXT NOT NULL DEFAULT 'deliver',
             revoked_at INTEGER,
             created_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_gateway_tokens_tenant
             ON managed_gateway_tokens(tenant_id, revoked_at);

         CREATE TABLE IF NOT EXISTS burned_handoffs (
             token_hash TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
             state TEXT NOT NULL DEFAULT 'completed',
             burned_at INTEGER NOT NULL
         );

         CREATE TABLE IF NOT EXISTS burned_voice_nonces (
             nonce_hash TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
             expires_at INTEGER NOT NULL
         );",
    )?;
    ensure_columns(conn, "tenant_provisioning_ops", &[("session_issued_at", "INTEGER")])?;
    // Idempotent migrations for existing databases.
    ensure_columns(
        conn,
        "tenants",
        &[
            ("public_url", "TEXT"),
            ("autonomy", "TEXT NOT NULL DEFAULT 'full'"),
            ("status", "TEXT NOT NULL DEFAULT 'active'"),
            ("assigned_email", "TEXT"),
        ],
    )?;
    conn.execute_batch(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_tenants_assigned_email
         ON tenants(assigned_email) WHERE assigned_email IS NOT NULL;",
    )?;

    let outbox_cols = ensure_columns(
        conn,
        "outbox",
        &[
            ("result_ref", "TEXT"),
            ("part_index", "INTEGER NOT NULL DEFAULT 0"),
            ("provider_request_key", "TEXT"),
            ("provider_receipt", "TEXT"),
            ("delivery_state", "TEXT NOT NULL DEFAULT 'queued'"),
            ("sent_at", "INTEGER"),
            ("confirmed_at", "INTEGER"),
            ("source_due_at", "INTEGER"),
            ("notification_created_at", "INTEGER"),
            ("destination_link_id", "TEXT"),
            ("provider_account", "TEXT NOT NULL DEFAULT ''"),
        ],
    )?;
    if !outbox_cols.iter().any(|c| c == "delivery_state") {
        conn.execute_batch(
            "UPDATE outbox SET delivery_state = CASE status
                WHEN 'sent' THEN 'accepted'
                WHEN 'claimed' THEN 'unconfirmed'
                WHEN 'suppressed' THEN 'suppressed'
                WHEN 'failed' THEN 'failed'
                ELSE 'queued'
             END;",
        )?;
    }

    ensure_columns(
        conn,
        "inbound_requests",
        &[
            ("sender_id", "TEXT NOT NULL DEFAULT ''"),
            ("conversation_kind", "TEXT NOT NULL DEFAULT 'private'"),
            ("origin_link_id", "TEXT"),
            ("usage_json", "TEXT"),
            ("reply_target_json", "TEXT"),
        ],
    )?;
    ensure_columns(
        conn,
        "verified_channel_links",
        &[("sender_id", "TEXT NOT NULL DEFAULT ''")],
    )?;
    ensure_columns(
        conn,
        "schedule_deliveries",
        &[
            ("outbox_id", "TEXT"),
            ("delivery_state", "TEXT NOT NULL DEFAULT 'ingested'"),
        ],
    )?;
    let thread_cols = ensure_columns(
        conn,
        "threads",
        &[
            ("last_context_tokens", "INTEGER"),
            ("last_owner_at", "INTEGER NOT NULL DEFAULT 0"),
        ],
    )?;
    if !thread_cols.iter().any(|c| c == "last_owner_at") {
        conn.execute_batch(
            "UPDATE threads
             SET last_owner_at = COALESCE(
                 (SELECT MAX(m.created_at) FROM messages m
                  WHERE m.thread_id = threads.id AND m.tenant_id = threads.tenant_id AND m.direction = 'in'),
                 updated_at
             )
             WHERE last_owner_at = 0;",
        )?;
    }
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_threads_owner_focus
         ON threads(tenant_id, last_owner_at DESC, id DESC);",
    )?;
    Ok(())
}

fn ensure_columns(
    conn: &Connection,
    table: &str,
    defs: &[(&str, &str)],
) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let cols: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .flatten()
        .collect();
    for &(name, def) in defs {
        if !cols.iter().any(|c| c == name) {
            conn.execute(&format!("ALTER TABLE {table} ADD COLUMN {name} {def}"), [])?;
        }
    }
    Ok(cols)
}

fn row_str_or(r: &rusqlite::Row<'_>, idx: usize, default: &str) -> String {
    r.get::<_, Option<String>>(idx)
        .ok()
        .flatten()
        .unwrap_or_else(|| default.into())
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
    pub public_url: Option<String>,
    pub autonomy: String,
    pub created_at: i64,
    #[serde(default = "default_active_status")]
    pub status: String,
    #[serde(default)]
    pub assigned_email: Option<String>,
}

fn default_active_status() -> String {
    "active".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProvisioningOpRow {
    pub id: String,
    pub tenant_id: String,
    pub invite_code_hash: String,
    pub redeemer_id: String,
    pub state: String,
    pub runtime_version: String,
    pub worker_data_dir: String,
    pub assigned_email: Option<String>,
    pub attempts: i64,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingSender {
    pub sender: String,
    pub chat_id: Option<String>,
    pub preview: String,
    pub seen_at: i64,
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
    #[serde(default)]
    pub last_context_tokens: Option<i64>,
    #[serde(default)]
    pub last_owner_at: i64,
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
    #[serde(default)]
    pub result_ref: Option<String>,
    #[serde(default)]
    pub part_index: i64,
    #[serde(default)]
    pub provider_request_key: Option<String>,
    #[serde(default)]
    pub provider_receipt: Option<String>,
    #[serde(default = "default_delivery_state")]
    pub delivery_state: String,
    #[serde(default)]
    pub sent_at: Option<i64>,
    #[serde(default)]
    pub confirmed_at: Option<i64>,
    #[serde(default)]
    pub source_due_at: Option<i64>,
    #[serde(default)]
    pub notification_created_at: Option<i64>,
    #[serde(default)]
    pub destination_link_id: Option<String>,
    #[serde(default)]
    pub provider_account: String,
}

fn default_delivery_state() -> String {
    "queued".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboundRequestRow {
    pub id: String,
    pub tenant_id: String,
    pub channel_id: String,
    pub provider_account: String,
    pub peer_id: String,
    pub provider_event_id: Option<String>,
    pub local_message_id: Option<String>,
    pub client_request_id: String,
    pub thread_id: Option<String>,
    pub kageha_session_id: Option<String>,
    pub turn_id: Option<String>,
    pub raw_text: String,
    pub media_json: String,
    pub reply_to_external_id: Option<String>,
    pub payload_json: Option<String>,
    pub admission_state: String,
    pub waiting_for: Option<String>,
    pub waiting_id: Option<String>,
    pub last_event_seq: i64,
    pub lease_owner: Option<String>,
    pub lease_generation: i64,
    pub lease_expires_at: i64,
    pub next_check_at: i64,
    pub attempts: i64,
    pub result_status: Option<String>,
    pub result_summary: Option<String>,
    pub error_detail: Option<String>,
    pub received_at: i64,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default)]
    pub sender_id: String,
    #[serde(default = "default_conversation_kind")]
    pub conversation_kind: String,
    #[serde(default)]
    pub origin_link_id: Option<String>,
    #[serde(default)]
    pub reply_target_json: Option<String>,
}

fn default_conversation_kind() -> String {
    "private".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingDecisionRow {
    pub id: String,
    pub tenant_id: String,
    pub request_id: Option<String>,
    pub thread_id: String,
    pub kageha_session_id: String,
    pub turn_id: Option<String>,
    pub kind: String,
    pub decision_id: String,
    pub detail: String,
    pub status: String,
    pub expires_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifiedChannelLink {
    pub id: String,
    pub tenant_id: String,
    pub owner_id: String,
    pub channel_id: String,
    pub provider_account: String,
    pub peer_id: String,
    pub display_label: String,
    pub status: String,
    pub verified_at: i64,
    pub revoked_at: Option<i64>,
    pub expires_at: Option<i64>,
    pub updated_at: i64,
    #[serde(default)]
    pub sender_id: String,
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
        params![DEFAULT_TENANT, DEFAULT_TENANT, kageha_url, kageha_token, timezone, quiet_start as i64, quiet_end as i64, created_at],
    )?;
    get_tenant(conn, DEFAULT_TENANT).map(|t| t.expect("inserted default tenant"))
}

const TENANT_COLS: &str = "id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, digest_hour, public_url, autonomy, created_at, status, assigned_email";

fn map_tenant(r: &rusqlite::Row<'_>) -> rusqlite::Result<Tenant> {
    Ok(Tenant {
        id: r.get(0)?,
        slug: r.get(1)?,
        kageha_url: r.get(2)?,
        kageha_token: r.get(3)?,
        timezone: r.get(4)?,
        quiet_start: r.get::<_, i64>(5)? as u8,
        quiet_end: r.get::<_, i64>(6)? as u8,
        digest_hour: r.get::<_, Option<i64>>(7)?.map(|h| h as u8),
        public_url: r.get(8)?,
        autonomy: row_str_or(r, 9, "full"),
        created_at: r.get(10)?,
        status: row_str_or(r, 11, "active"),
        assigned_email: r.get(12).ok().flatten(),
    })
}

pub fn get_tenant(conn: &Connection, id: &str) -> rusqlite::Result<Option<Tenant>> {
    conn.query_row(&format!("SELECT {TENANT_COLS} FROM tenants WHERE id=?1"), [id], map_tenant)
        .optional()
}

pub fn get_tenant_by_email(conn: &Connection, email: &str) -> rusqlite::Result<Option<Tenant>> {
    let clean = email.trim().to_ascii_lowercase();
    conn.query_row(
        &format!("SELECT {TENANT_COLS} FROM tenants WHERE LOWER(assigned_email)=?1 LIMIT 1"),
        [clean],
        map_tenant,
    )
    .optional()
}

pub fn list_tenants(conn: &Connection) -> rusqlite::Result<Vec<Tenant>> {
    let mut stmt = conn.prepare(&format!("SELECT {TENANT_COLS} FROM tenants ORDER BY created_at ASC"))?;
    let rows = stmt.query_map([], map_tenant)?.collect();
    rows
}

pub fn set_tenant_status(conn: &Connection, tenant_id: &str, status: &str) -> rusqlite::Result<bool> {
    let changed = conn.execute(
        "UPDATE tenants SET status=?1 WHERE id=?2",
        params![status, tenant_id],
    )?;
    if changed == 1 && status != "active" {
        let _ = conn.execute(
            "UPDATE outbox SET delivery_state='held', status='held', suppression_reason='tenant_suspended'
             WHERE tenant_id=?1 AND delivery_state='queued' AND channel_id != 'desk'",
            [tenant_id],
        );
    }
    Ok(changed == 1)
}

pub fn teardown_tenant_access(conn: &mut Connection, tenant_id: &str) -> rusqlite::Result<usize> {
    let now = now_ms();
    let tx = conn.transaction()?;
    let changed = tx.execute(
        "UPDATE tenants SET status='teardown', bridge_token_hash=NULL WHERE id=?1",
        [tenant_id],
    )?;
    if changed == 0 {
        return Ok(0);
    }
    let _ = tx.execute(
        "DELETE FROM auth_sessions WHERE tenant_id=?1",
        [tenant_id],
    );
    let _ = tx.execute(
        "UPDATE tenant_provisioning_ops SET state='released', updated_at=?1
         WHERE tenant_id=?2 AND state != 'released'",
        params![now, tenant_id],
    );
    let _ = tx.execute(
        "UPDATE verified_channel_links SET status='revoked', revoked_at=COALESCE(revoked_at, ?1), updated_at=?1
         WHERE tenant_id=?2 AND status='active'",
        params![now, tenant_id],
    );
    let _ = tx.execute(
        "UPDATE channel_link_challenges SET revoked_at=COALESCE(revoked_at, ?1)
         WHERE tenant_id=?2 AND used_at IS NULL",
        params![now, tenant_id],
    );
    let _ = tx.execute(
        "UPDATE managed_gateway_tokens SET revoked_at=COALESCE(revoked_at, ?1)
         WHERE tenant_id=?2 AND revoked_at IS NULL",
        params![now, tenant_id],
    );
    let held = tx.execute(
        "UPDATE outbox SET delivery_state='held', status='held', suppression_reason='tenant_teardown'
         WHERE tenant_id=?1 AND delivery_state='queued'",
        [tenant_id],
    )?;
    tx.commit()?;
    Ok(held)
}

pub fn get_provisioning_op(conn: &Connection, op_id: &str) -> rusqlite::Result<Option<ProvisioningOpRow>> {
    conn.query_row(
        "SELECT id, tenant_id, invite_code_hash, redeemer_id, state, runtime_version,
                worker_data_dir, assigned_email, attempts, last_error, created_at, updated_at
         FROM tenant_provisioning_ops WHERE id=?1",
        [op_id],
        |r| Ok(ProvisioningOpRow {
            id: r.get(0)?, tenant_id: r.get(1)?, invite_code_hash: r.get(2)?, redeemer_id: r.get(3)?,
            state: r.get(4)?, runtime_version: r.get(5)?, worker_data_dir: r.get(6)?,
            assigned_email: r.get(7)?, attempts: r.get(8)?, last_error: r.get(9)?,
            created_at: r.get(10)?, updated_at: r.get(11)?,
        }),
    )
    .optional()
}

pub fn burn_voice_stream_nonce(
    conn: &Connection,
    tenant_id: &str,
    nonce: &str,
    expires_at: i64,
    now: i64,
) -> rusqlite::Result<bool> {
    let _ = conn.execute("DELETE FROM burned_voice_nonces WHERE expires_at <= ?1", [now]);
    let hash = crate::auth::sha256_hex(nonce);
    let inserted = conn.execute(
        "INSERT OR IGNORE INTO burned_voice_nonces(nonce_hash, tenant_id, expires_at) VALUES (?1, ?2, ?3)",
        params![hash, tenant_id, expires_at],
    )?;
    Ok(inserted == 1)
}

pub fn effective_public_url(tenant: &Tenant, fallback: &str) -> String {
    tenant
        .public_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback)
        .trim_end_matches('/')
        .to_string()
}

pub fn set_tenant_public_url(
    conn: &Connection,
    tenant_id: &str,
    public_url: Option<&str>,
) -> rusqlite::Result<()> {
    let clean = public_url
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty());
    conn.execute(
        "UPDATE tenants SET public_url=?1 WHERE id=?2",
        params![clean, tenant_id],
    )?;
    Ok(())
}

pub fn get_channel_config(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
) -> rusqlite::Result<Option<Value>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT config_json FROM channel_configs WHERE tenant_id=?1 AND channel_id=?2",
            params![tenant_id, channel_id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(raw.and_then(|s| serde_json::from_str(&s).ok()))
}

pub fn upsert_channel_config(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    config: &Value,
) -> rusqlite::Result<()> {
    let raw = serde_json::to_string(config).unwrap_or_else(|_| "{}".into());
    conn.execute(
        "INSERT INTO channel_configs(tenant_id, channel_id, config_json, updated_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(tenant_id, channel_id) DO UPDATE SET config_json=excluded.config_json, updated_at=excluded.updated_at",
        params![tenant_id, channel_id, raw, now_ms()],
    )?;
    Ok(())
}

fn opt_trimmed_str(v: &Value, key: &str) -> Option<String> {
    v[key].as_str().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
}

fn set_opt_str(dst: &mut Option<String>, v: &Value, key: &str) {
    if let Some(s) = opt_trimmed_str(v, key) { *dst = Some(s); }
}

fn opt_trimmed_url(v: &Value, key: &str) -> Option<String> {
    opt_trimmed_str(v, key).map(|s| s.trim_end_matches('/').to_string())
}

fn opt_str_array(v: &Value, key: &str) -> Option<Vec<String>> {
    v[key].as_array().map(|arr| {
        arr.iter()
            .filter_map(|x| x.as_str().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string))
            .collect()
    })
}

fn parse_pending_senders(v: &Value) -> Vec<PendingSender> {
    v["pending_senders"]
        .as_array()
        .map(|arr| arr.iter().filter_map(|x| serde_json::from_value(x.clone()).ok()).collect())
        .unwrap_or_default()
}

fn load_channel_config_obj(conn: &Connection, tenant_id: &str, channel_id: &str) -> rusqlite::Result<Value> {
    Ok(get_channel_config(conn, tenant_id, channel_id)?
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({})))
}

pub fn resolve_linq_config(
    conn: &Connection,
    tenant_id: &str,
    fallback: &LinqConfig,
) -> (LinqConfig, Vec<PendingSender>) {
    let mut cfg = fallback.clone();
    let mut pending = Vec::new();
    if let Ok(Some(saved)) = get_channel_config(conn, tenant_id, "linq") {
        if let Some(v) = opt_trimmed_url(&saved, "api_base") { cfg.api_base = v; }
        set_opt_str(&mut cfg.api_token, &saved, "api_token");
        set_opt_str(&mut cfg.webhook_secret, &saved, "webhook_secret");
        if saved["from_number"].is_string() { cfg.from_number = opt_trimmed_str(&saved, "from_number"); }
        if let Some(v) = opt_str_array(&saved, "allowed_senders") { cfg.allowed_senders = v; }
        pending = parse_pending_senders(&saved);
    }
    (cfg, pending)
}

pub fn resolve_telegram_config(
    conn: &Connection,
    tenant_id: &str,
    fallback: &crate::config::TelegramConfig,
) -> (crate::config::TelegramConfig, Option<String>) {
    let mut cfg = fallback.clone();
    let mut bot_username = None;
    if let Ok(Some(saved)) = get_channel_config(conn, tenant_id, "telegram") {
        set_opt_str(&mut cfg.bot_token, &saved, "bot_token");
        set_opt_str(&mut cfg.webhook_secret, &saved, "webhook_secret");
        if let Some(v) = opt_str_array(&saved, "allowed_chat_ids") { cfg.allowed_chat_ids = v; }
        cfg.poll = saved["poll"].as_bool().unwrap_or(cfg.poll || cfg.bot_token.is_some());
        bot_username = opt_trimmed_str(&saved, "bot_username");
    }
    (cfg, bot_username)
}

pub fn resolve_whatsapp_qr_config(
    conn: &Connection,
    tenant_id: &str,
    fallback: &crate::config::WhatsappQrConfig,
) -> (crate::config::WhatsappQrConfig, bool) {
    let mut cfg = fallback.clone();
    let mut allow_self = true;
    if let Ok(Some(saved)) = get_channel_config(conn, tenant_id, "whatsapp_qr") {
        if let Some(v) = saved["enabled"].as_bool() { cfg.enabled = v; }
        if let Some(v) = opt_trimmed_url(&saved, "sidecar_url") { cfg.sidecar_url = v; }
        set_opt_str(&mut cfg.shared_secret, &saved, "shared_secret");
        if let Some(v) = saved["allow_self"].as_bool() { allow_self = v; }
    }
    (cfg, allow_self)
}

pub fn resolve_email_config(
    conn: &Connection,
    tenant_id: &str,
) -> crate::channels::email::EmailConfig {
    let mut cfg = crate::channels::email::EmailConfig::default();
    if let Ok(Some(saved)) = get_channel_config(conn, tenant_id, "email") {
        cfg.enabled = saved["enabled"].as_bool().unwrap_or(false);
        if let Some(v) = opt_trimmed_str(&saved, "provider") { cfg.provider = v.to_ascii_lowercase(); }
        if let Some(v) = opt_trimmed_str(&saved, "agent_email") { cfg.agent_email = v.to_ascii_lowercase(); }
        set_opt_str(&mut cfg.api_key, &saved, "api_key");
        set_opt_str(&mut cfg.inbox_id, &saved, "inbox_id");
        set_opt_str(&mut cfg.webhook_secret, &saved, "webhook_secret");
        if let Some(v) = opt_trimmed_url(&saved, "api_base") { cfg.api_base = Some(v); }
        cfg.poll = saved["poll"].as_bool().unwrap_or(cfg.provider == "agentmail");
    }
    cfg
}

pub fn record_pending_linq_sender(
    conn: &Connection,
    tenant_id: &str,
    sender: &str,
    chat_id: Option<&str>,
    preview: &str,
) -> rusqlite::Result<()> {
    let mut saved = load_channel_config_obj(conn, tenant_id, "linq")?;
    let mut list = parse_pending_senders(&saved);
    let key = sender.trim().to_ascii_lowercase();
    list.retain(|p| p.sender.trim().to_ascii_lowercase() != key);
    list.insert(
        0,
        PendingSender {
            sender: sender.trim().to_string(),
            chat_id: chat_id.map(str::to_string),
            preview: preview.to_string(),
            seen_at: now_ms(),
        },
    );
    list.truncate(10);
    saved["pending_senders"] = json!(list);
    upsert_channel_config(conn, tenant_id, "linq", &saved)
}

pub fn resolve_pending_linq_sender(
    conn: &Connection,
    tenant_id: &str,
    fallback: &LinqConfig,
    sender: &str,
    approve: bool,
) -> rusqlite::Result<Vec<String>> {
    let (resolved, mut pending) = resolve_linq_config(conn, tenant_id, fallback);
    let mut saved = load_channel_config_obj(conn, tenant_id, "linq")?;
    let trimmed = sender.trim();
    pending.retain(|p| !p.sender.trim().eq_ignore_ascii_case(trimmed));
    let mut allowed = resolved.allowed_senders;
    if approve && !trimmed.is_empty() && !allowed.iter().any(|a| a.trim().eq_ignore_ascii_case(trimmed)) {
        allowed.push(trimmed.to_string());
    }
    saved["allowed_senders"] = json!(allowed);
    saved["pending_senders"] = json!(pending);
    upsert_channel_config(conn, tenant_id, "linq", &saved)?;
    Ok(allowed)
}

const THREAD_COLS: &str = "id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, waiting_for, last_turn_id, last_event_seq, pending_rest, updated_at, last_context_tokens, last_owner_at";

pub fn list_threads_for_tenant(
    conn: &Connection,
    tenant_id: &str,
    limit: usize,
) -> rusqlite::Result<Vec<ThreadRow>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {THREAD_COLS} FROM threads WHERE tenant_id=?1 AND peer_id != 'system' ORDER BY last_owner_at DESC, id DESC LIMIT ?2"
    ))?;
    let rows = stmt.query_map(params![tenant_id, limit as i64], map_thread)?.collect();
    rows
}

pub fn ensure_desk_system_thread(conn: &Connection, tenant_id: &str) -> rusqlite::Result<String> {
    let id = format!("desk-system:{tenant_id}");
    conn.execute(
        "INSERT OR IGNORE INTO threads(id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, updated_at)
         VALUES (?1, ?2, 'desk', 'system', '', 'Owner Desk', 'done', ?3)",
        params![id, tenant_id, now_ms()],
    )?;
    Ok(id)
}

pub fn get_thread(conn: &Connection, thread_id: &str) -> rusqlite::Result<Option<ThreadRow>> {
    conn.query_row(&format!("SELECT {THREAD_COLS} FROM threads WHERE id=?1"), [thread_id], map_thread)
        .optional()
}

pub fn is_otp_like(text: &str) -> bool {
    let trimmed = text.trim();
    (4..=8).contains(&trimmed.len()) && trimmed.bytes().all(|b| b.is_ascii_digit())
}

pub fn redact_otp_for_storage(text: &str) -> String {
    if is_otp_like(text) {
        "[verification code redacted]".into()
    } else {
        text.to_string()
    }
}

pub fn find_thread_by_external_msg(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    peer_id: &str,
    external_msg_id: &str,
) -> rusqlite::Result<Option<ThreadRow>> {
    let thread_id: Option<String> = conn
        .query_row(
            "SELECT m.thread_id
             FROM messages m
             JOIN threads t ON t.id = m.thread_id
             WHERE m.tenant_id=?1 AND m.channel_id=?2 AND m.external_msg_id=?4
               AND (t.peer_id=?3
                    OR (m.direction='out' AND EXISTS (
                        SELECT 1 FROM outbox o
                        WHERE o.tenant_id=?1 AND o.thread_id=t.id AND o.channel_id=?2
                          AND o.peer_id=?3 AND o.provider_receipt=?4
                    ))
                    OR (m.direction='in' AND EXISTS (
                        SELECT 1 FROM inbound_requests ir
                        WHERE ir.tenant_id=?1 AND ir.local_message_id=m.id AND ir.channel_id=?2
                          AND ir.peer_id=?3
                    )))
             ORDER BY m.created_at DESC LIMIT 1",
            params![tenant_id, channel_id, peer_id, external_msg_id],
            |r| r.get(0),
        )
        .optional()?;
    match thread_id {
        Some(id) => get_thread(conn, &id),
        None => Ok(None),
    }
}

pub fn find_quoted_message_snippet(
    conn: &Connection,
    tenant_id: &str,
    thread_id: &str,
    channel_id: &str,
    peer_id: &str,
    external_msg_id: &str,
) -> Option<String> {
    conn.query_row::<String, _, _>(
        "SELECT substr(m.body, 1, 240)
         FROM messages m
         JOIN threads t ON t.id = m.thread_id
         WHERE m.tenant_id=?1 AND m.thread_id=?2 AND m.channel_id=?3 AND m.external_msg_id=?5
           AND (t.peer_id=?4
                OR (m.direction='out' AND EXISTS (
                    SELECT 1 FROM outbox o
                    WHERE o.tenant_id=?1 AND o.thread_id=t.id AND o.channel_id=?3
                      AND o.peer_id=?4 AND o.provider_receipt=?5
                ))
                OR (m.direction='in' AND EXISTS (
                    SELECT 1 FROM inbound_requests ir
                    WHERE ir.tenant_id=?1 AND ir.local_message_id=m.id AND ir.channel_id=?3
                      AND ir.peer_id=?4
                )))
         ORDER BY m.created_at DESC LIMIT 1",
        params![tenant_id, thread_id, channel_id, peer_id, external_msg_id],
        |r| r.get(0),
    )
    .ok()
    .map(|s| s.trim().to_string())
    .filter(|s| !s.is_empty())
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
        "INSERT INTO threads(id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, updated_at, last_owner_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'active', ?7, ?7)",
        params![id, tenant_id, channel_id, peer_id, kageha_session_id, title, now],
    )?;
    get_thread(conn, &id).map(|t| t.expect("inserted thread"))
}

pub fn touch_thread_owner(
    conn: &Connection,
    tenant_id: &str,
    thread_id: &str,
    ts_ms: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE threads SET last_owner_at = MAX(last_owner_at, ?3) WHERE tenant_id=?1 AND id=?2",
        params![tenant_id, thread_id, ts_ms],
    )?;
    Ok(())
}

pub fn has_competing_recent_thread(
    conn: &Connection,
    tenant_id: &str,
    exclude_thread_id: &str,
    since_ms: i64,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM threads
             WHERE tenant_id=?1 AND id != ?2 AND peer_id != 'system'
               AND state IN ('working', 'waiting') AND last_owner_at >= ?3
         )",
        params![tenant_id, exclude_thread_id, since_ms],
        |r| r.get(0),
    )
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
    let stored_body = if direction == "in" {
        redact_otp_for_storage(body)
    } else {
        body.to_string()
    };
    let media_json = serde_json::to_string(media).unwrap_or_else(|_| "[]".into());
    conn.execute(
        "INSERT INTO messages(id, tenant_id, thread_id, channel_id, external_msg_id, direction, body, media_json, reply_to_external_id, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![id, tenant_id, thread_id, channel_id, external_msg_id, direction, stored_body, media_json, reply_to_external_id, now_ms()],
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
        last_context_tokens: r.get(12).ok().flatten(),
        last_owner_at: r.get(13).unwrap_or_else(|_| r.get(11).unwrap_or(0)),
    })
}

pub const OUTBOX_SELECT_COLS: &str = "id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json, status, suppression_reason, attempts, next_attempt_at, created_at, result_ref, part_index, provider_request_key, provider_receipt, delivery_state, sent_at, confirmed_at, source_due_at, notification_created_at, destination_link_id, provider_account";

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
        result_ref: r.get(14).ok().flatten(),
        part_index: r.get(15).unwrap_or(0),
        provider_request_key: r.get(16).ok().flatten(),
        provider_receipt: r.get(17).ok().flatten(),
        delivery_state: row_str_or(r, 18, "queued"),
        sent_at: r.get(19).ok().flatten(),
        confirmed_at: r.get(20).ok().flatten(),
        source_due_at: r.get(21).ok().flatten(),
        notification_created_at: r.get(22).ok().flatten(),
        destination_link_id: r.get(23).ok().flatten(),
        provider_account: row_str_or(r, 24, ""),
    })
}

const INBOUND_REQUEST_COLS: &str = "id, tenant_id, channel_id, provider_account, peer_id, provider_event_id, local_message_id, client_request_id, thread_id, kageha_session_id, turn_id, raw_text, media_json, reply_to_external_id, payload_json, admission_state, waiting_for, waiting_id, last_event_seq, lease_owner, lease_generation, lease_expires_at, next_check_at, attempts, result_status, result_summary, error_detail, received_at, created_at, updated_at, sender_id, conversation_kind, origin_link_id, reply_target_json";

fn map_inbound_request(r: &rusqlite::Row<'_>) -> rusqlite::Result<InboundRequestRow> {
    Ok(InboundRequestRow {
        id: r.get(0)?,
        tenant_id: r.get(1)?,
        channel_id: r.get(2)?,
        provider_account: r.get(3)?,
        peer_id: r.get(4)?,
        provider_event_id: r.get(5)?,
        local_message_id: r.get(6)?,
        client_request_id: r.get(7)?,
        thread_id: r.get(8)?,
        kageha_session_id: r.get(9)?,
        turn_id: r.get(10)?,
        raw_text: r.get(11)?,
        media_json: r.get(12)?,
        reply_to_external_id: r.get(13)?,
        payload_json: r.get(14)?,
        admission_state: r.get(15)?,
        waiting_for: r.get(16)?,
        waiting_id: r.get(17)?,
        last_event_seq: r.get(18)?,
        lease_owner: r.get(19)?,
        lease_generation: r.get(20)?,
        lease_expires_at: r.get(21)?,
        next_check_at: r.get(22)?,
        attempts: r.get(23)?,
        result_status: r.get(24)?,
        result_summary: r.get(25)?,
        error_detail: r.get(26)?,
        received_at: r.get(27)?,
        created_at: r.get(28)?,
        updated_at: r.get(29)?,
        sender_id: row_str_or(r, 30, ""),
        conversation_kind: row_str_or(r, 31, "private"),
        origin_link_id: r.get(32).ok().flatten(),
        reply_target_json: r.get(33).ok().flatten(),
    })
}

/// Records an explicit cross-channel reply target on a woken waiting request without mutating
/// its immutable intake deduplication key `(channel_id, provider_account, peer_id, provider_event_id)`.
#[allow(clippy::too_many_arguments)]
pub fn set_inbound_reply_target(
    conn: &Connection,
    tenant_id: &str,
    request_id: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    origin_link_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    let payload = json!({
        "channel_id": channel_id,
        "provider_account": provider_account,
        "peer_id": peer_id,
        "origin_link_id": origin_link_id,
    })
    .to_string();
    conn.execute(
        "UPDATE inbound_requests SET reply_target_json=?1, updated_at=?2 WHERE id=?3 AND tenant_id=?4",
        params![payload, now, request_id, tenant_id],
    )?;
    Ok(())
}

#[derive(Debug, Clone)]
pub enum IntakeOutcome {
    Created(InboundRequestRow),
    Duplicate(InboundRequestRow),
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn record_inbound_request(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    provider_event_id: Option<&str>,
    raw_text: &str,
    media: &[Value],
    reply_to_external_id: Option<&str>,
    received_at: i64,
) -> rusqlite::Result<IntakeOutcome> {
    record_inbound_request_with_meta(
        conn, tenant_id, channel_id, provider_account, peer_id, "", "private",
        provider_event_id, raw_text, media, reply_to_external_id, received_at,
    )
}

fn find_inbound_by_event(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    provider_event_id: &str,
) -> rusqlite::Result<Option<InboundRequestRow>> {
    conn.query_row(
        &format!(
            "SELECT {INBOUND_REQUEST_COLS} FROM inbound_requests
             WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4 AND provider_event_id=?5"
        ),
        params![tenant_id, channel_id, provider_account, peer_id, provider_event_id],
        map_inbound_request,
    )
    .optional()
}

#[allow(clippy::too_many_arguments)]
pub fn record_inbound_request_with_meta(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    sender_id: &str,
    conversation_kind: &str,
    provider_event_id: Option<&str>,
    raw_text: &str,
    media: &[Value],
    reply_to_external_id: Option<&str>,
    received_at: i64,
) -> rusqlite::Result<IntakeOutcome> {
    let clean_event = provider_event_id.map(str::trim).filter(|s| !s.is_empty());
    let conv_kind = if conversation_kind.trim().is_empty() { "private" } else { conversation_kind.trim() };
    if let Some(ev_id) = clean_event {
        if let Some(row) = find_inbound_by_event(conn, tenant_id, channel_id, provider_account, peer_id, ev_id)? {
            return Ok(IntakeOutcome::Duplicate(row));
        }
    }

    let id = format!("req_{}", uuid::Uuid::new_v4().simple());
    let client_request_id = format!("personal-{}", uuid::Uuid::new_v4().simple());
    let stored_text = redact_otp_for_storage(raw_text);
    let media_json = serde_json::to_string(media).unwrap_or_else(|_| "[]".into());
    let now = now_ms();
    let inserted = conn.execute(
        "INSERT OR IGNORE INTO inbound_requests(
            id, tenant_id, channel_id, provider_account, peer_id, provider_event_id,
            client_request_id, raw_text, media_json, reply_to_external_id,
            admission_state, next_check_at, received_at, created_at, updated_at,
            sender_id, conversation_kind
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'received', ?11, ?12, ?13, ?14, ?15, ?16)",
        params![id, tenant_id, channel_id, provider_account, peer_id, clean_event, client_request_id, stored_text, media_json, reply_to_external_id, now, received_at, now, now, sender_id, conv_kind],
    )?;
    if inserted == 0 {
        if let Some(ev_id) = clean_event {
            if let Some(row) = find_inbound_by_event(conn, tenant_id, channel_id, provider_account, peer_id, ev_id)? {
                return Ok(IntakeOutcome::Duplicate(row));
            }
        }
    }
    let row = get_inbound_request(conn, &id)?.expect("inserted inbound_request");
    Ok(IntakeOutcome::Created(row))
}

pub fn get_inbound_request(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<InboundRequestRow>> {
    conn.query_row(
        &format!("SELECT {INBOUND_REQUEST_COLS} FROM inbound_requests WHERE id=?1"),
        [id],
        map_inbound_request,
    )
    .optional()
}

pub fn claim_inbound_request_lease(
    conn: &Connection,
    id: &str,
    lease_owner: &str,
    lease_ttl_ms: i64,
    now: i64,
) -> rusqlite::Result<Option<InboundRequestRow>> {
    let expires = now + lease_ttl_ms;
    let changed = conn.execute(
        "UPDATE inbound_requests
         SET lease_owner=?1, lease_generation=lease_generation+1, lease_expires_at=?2, updated_at=?3
         WHERE id=?4 AND (lease_expires_at <= ?3 OR lease_owner IS NULL OR lease_owner=?1)",
        params![lease_owner, expires, now, id],
    )?;
    if changed == 0 {
        return Ok(None);
    }
    get_inbound_request(conn, id)
}

pub fn claim_due_inbound_requests(
    conn: &Connection,
    lease_owner: &str,
    lease_ttl_ms: i64,
    limit: usize,
    now: i64,
) -> rusqlite::Result<Vec<InboundRequestRow>> {
    let mut stmt = conn.prepare(
        "SELECT ir.id FROM inbound_requests ir
         JOIN tenants t ON t.id = ir.tenant_id
         WHERE t.status = 'active'
           AND (ir.admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')
                OR (ir.admission_state = 'interrupted' AND ir.result_summary IS NULL))
           AND ir.next_check_at <= ?1
           AND (ir.lease_expires_at <= ?1 OR ir.lease_owner IS NULL)
         ORDER BY ir.next_check_at ASC, ir.created_at ASC
         LIMIT ?2",
    )?;
    let ids: Vec<String> = stmt
        .query_map(params![now, limit.max(1) as i64], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut claimed = Vec::new();
    for id in ids {
        if let Some(row) = claim_inbound_request_lease(conn, &id, lease_owner, lease_ttl_ms, now)? {
            claimed.push(row);
        }
    }
    Ok(claimed)
}

/// Wakes ONLY the exact waiting inbound request matching `(kind, decision_id)` in a thread,
/// atomically incrementing `lease_generation` to fence out any prior worker.
/// When `decision_id` is `Some`, an exact match is strictly required (no fallback to other
/// waiting requests). When `decision_id` is `None`, legacy ID-less wakeup is allowed ONLY if
/// there is strictly one unambiguous waiting candidate of that kind.
pub fn wake_waiting_inbound_request(
    conn: &Connection,
    tenant_id: &str,
    thread_id: &str,
    kind: &str,
    decision_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    let target_id: Option<String> = if let Some(did) = decision_id.filter(|s| !s.is_empty()) {
        let exact_wf = format!("{kind}:{did}");
        let kind_pattern = if kind == "browser_handoff" {
            "browser_handoff%".to_string()
        } else {
            format!("{kind}:%")
        };
        conn.query_row(
            "SELECT id FROM inbound_requests
             WHERE tenant_id=?1 AND thread_id=?2 AND admission_state='waiting'
               AND (waiting_for=?4 OR (waiting_id=?3 AND (waiting_for LIKE ?5 OR waiting_for=?6)))
             ORDER BY updated_at DESC LIMIT 1",
            params![tenant_id, thread_id, did, exact_wf, kind_pattern, kind],
            |r| r.get(0),
        )
        .optional()?
    } else {
        let pattern = if kind == "browser_handoff" {
            "browser_handoff".to_string()
        } else {
            format!("{kind}:%")
        };
        let mut stmt = conn.prepare(
            "SELECT id FROM inbound_requests
             WHERE tenant_id=?1 AND thread_id=?2 AND admission_state='waiting'
               AND waiting_for LIKE ?3
             ORDER BY updated_at DESC LIMIT 2",
        )?;
        let matches: Vec<String> = stmt
            .query_map(params![tenant_id, thread_id, pattern], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if matches.len() == 1 {
            matches.into_iter().next()
        } else {
            None
        }
    };
    let Some(req_id) = target_id else {
        return Ok(None);
    };
    let changed = conn.execute(
        "UPDATE inbound_requests
         SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL,
             lease_owner=NULL, lease_expires_at=0, lease_generation=lease_generation+1,
             next_check_at=?1, updated_at=?1
         WHERE id=?2 AND tenant_id=?3 AND admission_state='waiting'",
        params![now, req_id, tenant_id],
    )?;
    Ok((changed == 1).then_some(req_id))
}

pub fn thread_has_inbound_requests(conn: &Connection, tenant_id: &str, thread_id: &str) -> rusqlite::Result<bool> {
    let cnt: i64 = conn.query_row(
        "SELECT COUNT(*) FROM inbound_requests WHERE tenant_id=?1 AND thread_id=?2",
        params![tenant_id, thread_id],
        |r| r.get(0),
    )?;
    Ok(cnt > 0)
}

pub fn is_handoff_burned(conn: &Connection, token_hash: &str) -> rusqlite::Result<bool> {
    Ok(conn
        .query_row(
            "SELECT 1 FROM burned_handoffs WHERE token_hash=?1 AND state='completed'",
            [token_hash],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false))
}

/// Atomically claims in-progress handback ownership (`state='claiming'`).
/// Returns `Ok(true)` for the single winning caller; stale in-progress claims (> 30s, e.g. crash
/// before Kageha lease confirmation) can be recovered, while `'completed'` handoffs stay permanently burned.
pub fn claim_handoff_completion(conn: &Connection, tenant_id: &str, token_hash: &str) -> rusqlite::Result<bool> {
    let now = now_ms();
    let stale_before = now - 30_000;
    let inserted = conn.execute(
        "INSERT OR IGNORE INTO burned_handoffs(token_hash, tenant_id, state, burned_at) VALUES (?1, ?2, 'claiming', ?3)",
        params![token_hash, tenant_id, now],
    )?;
    if inserted == 1 {
        return Ok(true);
    }
    let reclaimed = conn.execute(
        "UPDATE burned_handoffs SET burned_at=?1
         WHERE token_hash=?2 AND state='claiming' AND burned_at <= ?3",
        params![now, token_hash, stale_before],
    )?;
    Ok(reclaimed == 1)
}

pub fn complete_handoff_burn(conn: &Connection, token_hash: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE burned_handoffs SET state='completed', burned_at=?1 WHERE token_hash=?2",
        params![now_ms(), token_hash],
    )?;
    Ok(())
}

pub fn unburn_handoff_token(conn: &Connection, token_hash: &str) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM burned_handoffs WHERE token_hash=?1 AND state='claiming'", [token_hash])?;
    Ok(())
}

pub fn release_inbound_request_lease(
    conn: &Connection,
    id: &str,
    lease_generation: i64,
    next_check_at: i64,
) -> rusqlite::Result<bool> {
    let changed = conn.execute(
        "UPDATE inbound_requests
         SET lease_owner=NULL, lease_expires_at=0, next_check_at=?1, updated_at=?2
         WHERE id=?3 AND lease_generation=?4",
        params![next_check_at, now_ms(), id, lease_generation],
    )?;
    Ok(changed == 1)
}

pub fn recover_expired_inbound_leases(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE inbound_requests
         SET lease_owner=NULL, lease_expires_at=0, next_check_at=?1, updated_at=?1
         WHERE (admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')
                OR (admission_state = 'interrupted' AND result_summary IS NULL))
           AND (lease_expires_at > 0 OR admission_state IN ('waiting','interrupted'))",
        [now],
    )
}

pub fn get_channel_cursor(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    provider_account: &str,
) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT cursor_value FROM channel_cursors
         WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3",
        params![tenant_id, channel_id, provider_account],
        |r| r.get(0),
    )
    .optional()
}

pub fn set_channel_cursor(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    provider_account: &str,
    cursor_value: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO channel_cursors(tenant_id, channel_id, provider_account, cursor_value, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(tenant_id, channel_id, provider_account)
         DO UPDATE SET cursor_value=MAX(channel_cursors.cursor_value, excluded.cursor_value),
                       updated_at=excluded.updated_at",
        params![tenant_id, channel_id, provider_account, cursor_value, now_ms()],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_pending_decision(
    conn: &Connection,
    tenant_id: &str,
    request_id: Option<&str>,
    thread_id: &str,
    kageha_session_id: &str,
    turn_id: Option<&str>,
    kind: &str,
    decision_id: &str,
    detail: &str,
    expires_at: Option<i64>,
) -> rusqlite::Result<String> {
    let id = format!("dec_{}", uuid::Uuid::new_v4().simple());
    let now = now_ms();
    conn.execute(
        "INSERT INTO pending_decisions(
            id, tenant_id, request_id, thread_id, kageha_session_id, turn_id,
            kind, decision_id, detail, status, expires_at, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'pending', ?10, ?11, ?12)
         ON CONFLICT(tenant_id, kageha_session_id, kind, decision_id)
         DO UPDATE SET
            request_id=COALESCE(excluded.request_id, pending_decisions.request_id),
            turn_id=COALESCE(excluded.turn_id, pending_decisions.turn_id),
            detail=excluded.detail,
            status='pending',
            expires_at=COALESCE(excluded.expires_at, pending_decisions.expires_at),
            updated_at=excluded.updated_at",
        params![id, tenant_id, request_id, thread_id, kageha_session_id, turn_id, kind, decision_id, detail, expires_at, now, now],
    )?;
    Ok(id)
}

pub fn list_pending_decisions(
    conn: &Connection,
    tenant_id: &str,
    kind_filter: Option<&str>,
) -> rusqlite::Result<Vec<PendingDecisionRow>> {
    list_pending_decisions_for_peer(conn, tenant_id, "desk", "owner", kind_filter)
}

const PENDING_DECISION_COLS: &str = "pd.id, pd.tenant_id, pd.request_id, pd.thread_id, pd.kageha_session_id, pd.turn_id, pd.kind, pd.decision_id, pd.detail, pd.status, pd.expires_at, pd.created_at, pd.updated_at";

fn map_pending_decision(r: &rusqlite::Row<'_>) -> rusqlite::Result<PendingDecisionRow> {
    Ok(PendingDecisionRow {
        id: r.get(0)?,
        tenant_id: r.get(1)?,
        request_id: r.get(2)?,
        thread_id: r.get(3)?,
        kageha_session_id: r.get(4)?,
        turn_id: r.get(5)?,
        kind: r.get(6)?,
        decision_id: r.get(7)?,
        detail: r.get(8)?,
        status: r.get(9)?,
        expires_at: r.get(10)?,
        created_at: r.get(11)?,
        updated_at: r.get(12)?,
    })
}

/// Lists pending decisions visible to the requesting sender.
/// Authenticated Owner Desk sessions see all tenant decisions; external channels are strictly
/// scoped to their own `(channel_id, peer_id)` threads until verified cross-channel owner links exist.
pub fn list_pending_decisions_for_peer(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    peer_id: &str,
    kind_filter: Option<&str>,
) -> rusqlite::Result<Vec<PendingDecisionRow>> {
    if channel_id == "desk" {
        let mut stmt = conn.prepare(&format!(
            "SELECT {PENDING_DECISION_COLS} FROM pending_decisions pd
             WHERE pd.tenant_id=?1 AND pd.status='pending' AND (?2 IS NULL OR pd.kind=?2)
             ORDER BY pd.updated_at DESC"
        ))?;
        return stmt
            .query_map(params![tenant_id, kind_filter], map_pending_decision)?
            .collect();
    }

    let mut stmt = conn.prepare(&format!(
        "SELECT {PENDING_DECISION_COLS} FROM pending_decisions pd
         JOIN threads t ON t.id = pd.thread_id
         WHERE pd.tenant_id=?1 AND pd.status='pending' AND t.channel_id=?2 AND t.peer_id=?3
           AND (?4 IS NULL OR pd.kind=?4)
         ORDER BY pd.updated_at DESC"
    ))?;
    let rows = stmt
        .query_map(params![tenant_id, channel_id, peer_id, kind_filter], map_pending_decision)?
        .collect();
    rows
}

pub fn resolve_pending_decision(
    conn: &Connection,
    tenant_id: &str,
    kageha_session_id: &str,
    kind: &str,
    decision_id: &str,
    new_status: &str,
) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE pending_decisions SET status=?1, updated_at=?2
         WHERE tenant_id=?3 AND kageha_session_id=?4 AND kind=?5 AND decision_id=?6",
        params![
            new_status,
            now_ms(),
            tenant_id,
            kageha_session_id,
            kind,
            decision_id
        ],
    )
}

fn map_verified_link(r: &rusqlite::Row<'_>) -> rusqlite::Result<VerifiedChannelLink> {
    Ok(VerifiedChannelLink {
        id: r.get(0)?,
        tenant_id: r.get(1)?,
        owner_id: r.get(2)?,
        channel_id: r.get(3)?,
        provider_account: r.get(4)?,
        peer_id: r.get(5)?,
        display_label: r.get(6)?,
        status: r.get(7)?,
        verified_at: r.get(8)?,
        revoked_at: r.get(9)?,
        expires_at: r.get(10)?,
        updated_at: r.get(11)?,
        sender_id: row_str_or(r, 12, ""),
    })
}

const VERIFIED_LINK_COLS: &str = "id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label, status, verified_at, revoked_at, expires_at, updated_at, sender_id";

pub fn list_verified_links(
    conn: &Connection,
    tenant_id: &str,
) -> rusqlite::Result<Vec<VerifiedChannelLink>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {VERIFIED_LINK_COLS} FROM verified_channel_links WHERE tenant_id=?1 ORDER BY updated_at DESC"
    ))?;
    let rows = stmt.query_map([tenant_id], map_verified_link)?.collect();
    rows
}

pub fn find_active_verified_link(
    conn: &Connection,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    now: i64,
) -> rusqlite::Result<Option<VerifiedChannelLink>> {
    conn.query_row(
        &format!(
            "SELECT {VERIFIED_LINK_COLS} FROM verified_channel_links
             WHERE channel_id=?1 AND provider_account=?2 AND peer_id=?3
               AND status='active'
               AND (expires_at IS NULL OR expires_at > ?4)
             LIMIT 1"
        ),
        params![channel_id, provider_account, peer_id, now],
        map_verified_link,
    )
    .optional()
}

pub fn is_verified_link_active_by_id(
    conn: &Connection,
    tenant_id: &str,
    link_id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM verified_channel_links
            WHERE id=?1 AND tenant_id=?2 AND status='active'
              AND (expires_at IS NULL OR expires_at > ?3)
         )",
        params![link_id, tenant_id, now],
        |r| r.get(0),
    )
}

pub fn retire_expired_verified_links(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE verified_channel_links
         SET status='expired', updated_at=?1
         WHERE status='active' AND expires_at IS NOT NULL AND expires_at <= ?1",
        params![now],
    )
}

/// Returns true if this `(tenant_id, channel_id, provider_account, peer_id)` previously had a verified link
/// that is now revoked or expired (and has no currently active replacement link).
pub fn is_channel_peer_revoked_or_expired(
    conn: &Connection,
    tenant_id: &str,
    channel_id: &str,
    provider_account: &str,
    peer_id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    if let Some(active) = find_active_verified_link(conn, channel_id, provider_account, peer_id, now)? {
        if active.tenant_id == tenant_id {
            return Ok(false);
        }
    }
    conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM verified_channel_links
            WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4
              AND (status != 'active' OR (expires_at IS NOT NULL AND expires_at <= ?5))
         )",
        params![tenant_id, channel_id, provider_account, peer_id, now],
        |r| r.get(0),
    )
}

pub fn get_preferred_link_id(
    conn: &Connection,
    tenant_id: &str,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT preferred_link_id FROM owner_preferences WHERE tenant_id=?1",
        [tenant_id],
        |r| r.get(0),
    )
    .optional()
    .map(|o| o.flatten())
}

pub fn set_preferred_link(
    conn: &Connection,
    tenant_id: &str,
    link_id: Option<&str>,
) -> rusqlite::Result<()> {
    if let Some(lid) = link_id {
        if !is_verified_link_active_by_id(conn, tenant_id, lid, now_ms())? {
            return Err(rusqlite::Error::QueryReturnedNoRows);
        }
    }
    conn.execute(
        "INSERT INTO owner_preferences(tenant_id, preferred_link_id, updated_at)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(tenant_id) DO UPDATE SET preferred_link_id=excluded.preferred_link_id, updated_at=excluded.updated_at",
        params![tenant_id, link_id, now_ms()],
    )?;
    Ok(())
}

pub fn get_verified_link_by_id(
    conn: &Connection,
    tenant_id: &str,
    link_id: &str,
) -> rusqlite::Result<Option<VerifiedChannelLink>> {
    conn.query_row(
        &format!(
            "SELECT {VERIFIED_LINK_COLS} FROM verified_channel_links
             WHERE tenant_id=?1 AND id=?2"
        ),
        params![tenant_id, link_id],
        map_verified_link,
    )
    .optional()
}

pub fn record_inbound_usage(
    conn: &Connection,
    request_id: &str,
    thread_id: Option<&str>,
    budget: &Value,
    models: &[String],
) -> rusqlite::Result<()> {
    let mut stored = budget.clone();
    if !models.is_empty() {
        stored["model_used"] = json!(models.join(", "));
    }
    conn.execute(
        "UPDATE inbound_requests SET usage_json=?1 WHERE id=?2",
        params![stored.to_string(), request_id],
    )?;
    let ctx_tokens = budget["last_call_input_tokens"].as_i64().or_else(|| {
        (budget["used_model_calls"].as_i64() == Some(1))
            .then(|| budget["reported_input_tokens"].as_i64())
            .flatten()
    });
    if let (Some(tid), Some(ctx)) = (thread_id, ctx_tokens) {
        // Guard against historical backfills overwriting a thread's newer context estimate.
        conn.execute(
            "UPDATE threads
             SET last_context_tokens=?1
             WHERE id=?2
               AND NOT EXISTS (
                   SELECT 1 FROM inbound_requests newer
                   WHERE newer.thread_id=?2
                     AND newer.id != ?3
                     AND newer.turn_id IS NOT NULL AND newer.turn_id != ''
                     AND newer.usage_json IS NOT NULL AND newer.usage_json != ''
                     AND newer.created_at > COALESCE(
                         (SELECT created_at FROM inbound_requests WHERE id=?3),
                         0
                     )
               )",
            params![ctx, tid, request_id],
        )?;
    }
    Ok(())
}

pub fn query_usage_report(
    conn: &Connection,
    tenant_id: &str,
    window: &str,
    since_ms: Option<i64>,
    limit: usize,
) -> rusqlite::Result<Value> {
    let mut stmt = conn.prepare(
        "SELECT id, thread_id, channel_id, raw_text, COALESCE(result_status, admission_state), usage_json, created_at
         FROM inbound_requests
         WHERE tenant_id=?1 AND turn_id IS NOT NULL AND turn_id != '' AND (?2 IS NULL OR created_at >= ?2)
         ORDER BY created_at DESC",
    )?;
    let (mut task_count, mut verified, mut failed, mut calls) = (0i64, 0i64, 0i64, 0i64);
    let (mut inp, mut cached, mut out, mut cache_inp, mut cache_hit_sum) = (0i64, 0i64, 0i64, 0i64, 0i64);
    let (mut priced, mut unpriced, mut partial, mut reported) = (0i64, 0i64, 0i64, 0i64);
    let (mut wasted_in, mut wasted_out, mut uncached_in, mut cost_sum) = (0i64, 0i64, 0i64, 0.0f64);
    let mut tasks = Vec::new();

    for row in stmt.query_map(params![tenant_id, since_ms], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?))
    })? {
        let (id, thread_id, channel_id, raw_text, status, u_raw, created_at): (
            String, Option<String>, String, String, String, Option<String>, i64,
        ) = row?;
        let u: Value = u_raw.as_deref().and_then(|s| serde_json::from_str(s).ok()).unwrap_or(Value::Null);
        let c = u["used_model_calls"].as_i64().unwrap_or(0);
        let ti = u["reported_input_tokens"].as_i64().unwrap_or(0);
        let tc = u["cached_tokens"].as_i64().unwrap_or(0);
        let to = u["reported_output_tokens"].as_i64().unwrap_or(0);
        let ic = u["input_usage_calls"].as_i64().unwrap_or(0);
        let oc = u["output_usage_calls"].as_i64().unwrap_or(0);
        let cc = u["cache_usage_calls"].as_i64().unwrap_or(0);
        let cost = u["cost_usd"].as_f64().filter(|v| v.is_finite() && *v >= 0.0);
        let is_partial = c > 0 && (ic < c || oc < c);
        let is_failed = matches!(status.as_str(), "failed" | "interrupted" | "cancelled" | "error");
        let cache_pct = (ti > 0 && cc > 0).then(|| ((tc as f64 / ti as f64) * 100.0).clamp(0.0, 100.0));

        let reported_fresh = u["reported_fresh_input_tokens"].as_i64().unwrap_or(0);
        let fresh_in = ti.saturating_sub(tc).max(reported_fresh).max(0);

        task_count += 1;
        if status == "verified" { verified += 1; } else if is_failed { failed += 1; wasted_in += ti; wasted_out += to; }
        calls += c; inp += ti; cached += tc; out += to; uncached_in += fresh_in;
        if ic > 0 { reported += 1; }
        if cc > 0 && ti > 0 { cache_inp += ti; cache_hit_sum += tc; }
        if is_partial { partial += 1; }
        if let Some(v) = cost { priced += 1; cost_sum += v; } else { unpriced += 1; }

        if tasks.len() < limit.clamp(1, 200) {
            let preview: String = raw_text.split_whitespace().collect::<Vec<_>>().join(" ").chars().take(80).collect();
            tasks.push(json!({
                "id": id, "thread_id": thread_id, "channel_id": channel_id, "prompt_preview": preview,
                "result_status": status, "model_used": u["model_used"].as_str(), "model_calls": c,
                "input_tokens": ti, "cached_tokens": tc, "output_tokens": to,
                "last_context_tokens": u["last_call_input_tokens"].as_i64(),
                "cache_hit_pct": cache_pct, "usage_partial": is_partial, "cost_usd": cost, "created_at": created_at,
            }));
        }
    }
    Ok(json!({
        "window": window,
        "summary": {
            "task_count": task_count, "verified_count": verified, "failed_count": failed,
            "total_model_calls": calls, "total_input_tokens": inp, "total_cached_tokens": cached,
            "total_uncached_input_tokens": uncached_in,
            "total_output_tokens": out, "cache_reported_input_tokens": cache_inp,
            "cache_hit_rate_pct": (cache_inp > 0).then(|| ((cache_hit_sum as f64 / cache_inp as f64) * 100.0).clamp(0.0, 100.0)),
            "avg_input_tokens_per_task": (reported > 0).then(|| inp as f64 / reported as f64),
            "avg_output_tokens_per_task": (reported > 0).then(|| out as f64 / reported as f64),
            "uncached_input_tokens_per_verified_task": (verified > 0).then(|| uncached_in as f64 / verified as f64),
            "priced_task_count": priced, "unpriced_task_count": unpriced, "partial_usage_task_count": partial,
            "total_cost_usd": (priced > 0).then_some(cost_sum),
            "avg_cost_usd_per_priced_task": (priced > 0).then(|| cost_sum / priced as f64),
            "wasted_input_tokens": wasted_in, "wasted_output_tokens": wasted_out,
        },
        "tasks": tasks,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_inbound_usage_updates_last_context_tokens_and_usage_report_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir.path().join("yori.sqlite")).unwrap();
        let conn = db.lock().unwrap();
        ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let thr = create_thread(&conn, DEFAULT_TENANT, "linq", "peer-1", "sess-1", "Usage").unwrap();
        let now = now_ms();

        conn.execute(
            "INSERT INTO inbound_requests(
                id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                thread_id, kageha_session_id, turn_id, raw_text, admission_state, result_status,
                received_at, created_at, updated_at
             ) VALUES ('req_1', 'default', 'linq', '', 'peer-1', 'cr-1', ?1, 'sess-1', 'turn-1', 'hello', 'finished', 'verified', ?2, ?2, ?2)",
            params![thr.id, now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO inbound_requests(
                id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                thread_id, kageha_session_id, turn_id, raw_text, admission_state, result_status,
                received_at, created_at, updated_at
             ) VALUES ('req_2', 'default', 'linq', '', 'peer-1', 'cr-2', ?1, 'sess-1', 'turn-2', 'fail task', 'finished', 'failed', ?2, ?3, ?3)",
            params![thr.id, now + 1000, now + 1000],
        )
        .unwrap();

        // Single-call fallback: no `last_call_input_tokens`, `used_model_calls == 1` uses `reported_input_tokens`.
        record_inbound_usage(
            &conn,
            "req_1",
            Some(&thr.id),
            &json!({
                "used_model_calls": 1,
                "reported_input_tokens": 1200,
                "reported_output_tokens": 200,
                "cached_tokens": 600,
                "input_usage_calls": 1,
                "output_usage_calls": 1,
                "cache_usage_calls": 1
            }),
            &["gpt-4o".into()],
        )
        .unwrap();
        assert_eq!(
            get_thread(&conn, &thr.id).unwrap().unwrap().last_context_tokens,
            Some(1200)
        );

        // Multi-call explicit `last_call_input_tokens`, partial input usage, failed status, priced.
        record_inbound_usage(
            &conn,
            "req_2",
            Some(&thr.id),
            &json!({
                "used_model_calls": 3,
                "reported_input_tokens": 3000,
                "reported_output_tokens": 150,
                "last_call_input_tokens": 1800,
                "cached_tokens": 0,
                "input_usage_calls": 2,
                "output_usage_calls": 3,
                "cache_usage_calls": 0,
                "cost_usd": 0.05
            }),
            &[],
        )
        .unwrap();
        assert_eq!(
            get_thread(&conn, &thr.id).unwrap().unwrap().last_context_tokens,
            Some(1800)
        );

        // Historical backfill on an OLDER turn must NOT overwrite newer `threads.last_context_tokens` (1800).
        conn.execute(
            "INSERT INTO inbound_requests(
                id, tenant_id, channel_id, provider_account, peer_id, client_request_id,
                thread_id, kageha_session_id, turn_id, raw_text, admission_state, result_status,
                received_at, created_at, updated_at
             ) VALUES ('req_0', 'default', 'linq', '', 'peer-1', 'cr-0', ?1, 'sess-1', 'turn-0', 'older', 'finished', 'verified', ?2, ?2, ?2)",
            params![thr.id, now - 5000],
        )
        .unwrap();
        record_inbound_usage(
            &conn,
            "req_0",
            Some(&thr.id),
            &json!({
                "used_model_calls": 1,
                "reported_input_tokens": 500,
                "reported_output_tokens": 50,
                "cached_tokens": 0,
                "input_usage_calls": 1,
                "output_usage_calls": 1
            }),
            &[],
        )
        .unwrap();
        assert_eq!(
            get_thread(&conn, &thr.id).unwrap().unwrap().last_context_tokens,
            Some(1800)
        );

        let report = query_usage_report(&conn, DEFAULT_TENANT, "all", None, 20).unwrap();
        let s = &report["summary"];
        assert!((s["cache_hit_rate_pct"].as_f64().unwrap() - 50.0).abs() < 1e-6);
        assert_eq!(s["wasted_input_tokens"], 3000);
        assert_eq!(s["total_uncached_input_tokens"], 4100);
        assert!((s["uncached_input_tokens_per_verified_task"].as_f64().unwrap() - 2050.0).abs() < 1e-6);
        assert_eq!(s["partial_usage_task_count"], 1);
        assert_eq!(s["unpriced_task_count"], 2);
    }
}
