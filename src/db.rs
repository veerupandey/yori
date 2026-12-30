use crate::config::LinqConfig;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub type Db = Arc<Mutex<Connection>>;

pub const DEFAULT_TENANT: &str = "default";

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(unix)]
fn tighten_sqlite_file_mode(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if !meta.file_type().is_symlink() && meta.is_file() && (meta.permissions().mode() & 0o077) != 0 {
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
    }
}

#[cfg(unix)]
fn prepare_private_sqlite_files(path: &Path) {
    use std::os::unix::fs::OpenOptionsExt;
    if !path.exists() {
        let _ = std::fs::OpenOptions::new().create_new(true).write(true).mode(0o600).open(path);
    }
    // Tighten main DB and any existing WAL/SHM sidecars BEFORE init() enables WAL so SQLite inherits 0600.
    tighten_sqlite_file_mode(path);
    let base = path.as_os_str();
    for suffix in ["-wal", "-shm"] {
        let mut p = base.to_os_string();
        p.push(suffix);
        tighten_sqlite_file_mode(Path::new(&p));
    }
}

fn snapshot_sqlite(conn: &Connection, dest_path: &Path) -> Result<(), String> {
    if let Some(parent) = dest_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = dest_path.with_extension(format!("tmp.{}.{}", std::process::id(), now_ms()));
    if tmp.exists() {
        let _ = std::fs::remove_file(&tmp);
    }
    let tmp_str = tmp.to_str().ok_or("Backup path is not valid UTF-8")?;
    if let Err(e) = conn.execute("VACUUM INTO ?1", params![tmp_str]) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("SQLite snapshot failed: {e}"));
    }
    #[cfg(unix)]
    tighten_sqlite_file_mode(&tmp);
    if let Err(e) = std::fs::rename(&tmp, dest_path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.to_string());
    }
    Ok(())
}

pub fn open(path: &Path) -> rusqlite::Result<Db> {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let had_existing_data = path.exists() && std::fs::metadata(path).map(|m| m.len() > 0).unwrap_or(false);
    #[cfg(unix)]
    prepare_private_sqlite_files(path);
    let conn = Connection::open(path)?;
    let _ = conn.busy_timeout(std::time::Duration::from_millis(5000));
    if had_existing_data {
        if let Some(parent) = path.parent() {
            let backup_file = parent.join("backups").join(format!("yori-pre-v{}.sqlite", env!("CARGO_PKG_VERSION")));
            if !backup_file.exists() {
                let _ = snapshot_sqlite(&conn, &backup_file);
            }
        }
    }
    init(&conn)?;
    #[cfg(unix)]
    prepare_private_sqlite_files(path);
    Ok(Arc::new(Mutex::new(conn)))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreSummary {
    pub reconciled_outbox: usize,
    pub released_leases: usize,
}

/// Creates a WAL-safe, owner-only SQLite snapshot at `dest_path` using `VACUUM INTO`.
pub fn backup_database(src_path: &Path, dest_path: &Path) -> Result<(), String> {
    if !src_path.exists() {
        return Err(format!("Database not found at {}", src_path.display()));
    }
    let conn = Connection::open(src_path).map_err(|e| e.to_string())?;
    let _ = conn.busy_timeout(std::time::Duration::from_millis(5000));
    snapshot_sqlite(&conn, dest_path)
}

/// Restores a backup database into `target_path` in isolation and reconciles ALL in-flight
/// operations (orphaned `sending` outbox rows -> `unconfirmed`, active inbound leases released)
/// BEFORE allowing any new external sends.
pub fn restore_and_reconcile(backup_path: &Path, target_path: &Path) -> Result<RestoreSummary, String> {
    if !backup_path.exists() {
        return Err(format!("Backup file not found: {}", backup_path.display()));
    }
    let src_conn = Connection::open(backup_path).map_err(|e| format!("Invalid SQLite backup: {e}"))?;
    let check: String = src_conn
        .query_row("PRAGMA quick_check(1)", [], |r| r.get(0))
        .map_err(|e| format!("Invalid SQLite backup: {e}"))?;
    if check != "ok" {
        return Err(format!("Backup integrity check failed: {check}"));
    }
    if let Some(parent) = target_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    // Preserve current DB (including any uncommitted WAL frames) before overwriting.
    if target_path.exists() && std::fs::metadata(target_path).map(|m| m.len() > 0).unwrap_or(false) {
        let safety_copy = target_path.with_extension(format!("pre-restore-{}.sqlite", now_ms()));
        backup_database(target_path, &safety_copy)?;
    }
    let staged = target_path.with_extension(format!("restore-stage.{}.sqlite", std::process::id()));
    let cleanup_staged = || {
        let _ = std::fs::remove_file(&staged);
        let _ = std::fs::remove_file(format!("{}-wal", staged.display()));
        let _ = std::fs::remove_file(format!("{}-shm", staged.display()));
    };
    if let Err(e) = snapshot_sqlite(&src_conn, &staged) {
        cleanup_staged();
        return Err(e);
    }
    drop(src_conn);
    // Reconcile and quarantine on `staged` inside ONE transaction BEFORE live swap so a crash
    // can never expose an unreconciled database or replay pre-backup `held_undo` external sends.
    let res = (|| -> Result<RestoreSummary, String> {
        let conn = Connection::open(&staged).map_err(|e| e.to_string())?;
        init(&conn).map_err(|e| e.to_string())?;
        conn.execute("INSERT INTO messages_fts(messages_fts) VALUES('rebuild')", [])
            .map_err(|e| format!("Failed to rebuild messages_fts after restore: {e}"))?;
        let now = now_ms();
        let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
        let reconciled_sending = crate::outbound_gate::reconcile_orphaned_sending(&tx, now, now)
            .map_err(|e| e.to_string())?;
        // Quarantine ALL pre-backup queued AND held_undo external rows (fence rank 4 = quarantined)
        // so restoring a backup NEVER replays an external send or allows undo timer to release it.
        let held_external = tx
            .execute(
                "UPDATE outbox
                 SET delivery_state='held', status='held',
                     suppression_reason='restored_from_backup_requires_reconciliation',
                     fence=((fence >> 4) << 4) + 4
                 WHERE channel_id != 'desk'
                   AND (delivery_state='queued' OR (delivery_state='held' AND suppression_reason='held_undo'))",
                [],
            )
            .map_err(|e| e.to_string())?;
        let released_leases = tx
            .execute(
                "UPDATE inbound_requests
                 SET lease_owner=NULL, lease_expires_at=0, lease_generation=lease_generation+1,
                     admission_state=CASE WHEN admission_state='submitting' THEN 'uncertain' ELSE admission_state END,
                     updated_at=?1
                 WHERE lease_owner IS NOT NULL OR admission_state='submitting'",
                params![now],
            )
            .map_err(|e| e.to_string())?;
        tx.commit().map_err(|e| e.to_string())?;
        let finalize_rollback = |c: &Connection, label: &str| -> Result<(), String> {
            let (busy, log, ckpt): (i64, i64, i64) = c
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(|e| format!("{label} checkpoint failed: {e}"))?;
            if busy != 0 || log != ckpt {
                return Err(format!("{label} checkpoint incomplete (busy={busy}, log={log}, ckpt={ckpt})"));
            }
            let jm: String = c.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get(0))
                .map_err(|e| format!("{label} journal finalization failed: {e}"))?;
            if !jm.eq_ignore_ascii_case("delete") {
                return Err(format!("{label} journal finalization left unexpected mode: {jm}"));
            }
            Ok(())
        };
        finalize_rollback(&conn, "Restore staged")?;
        drop(conn);
        // Checkpoint and finalize the existing target DB cleanly via SQLite before replacing it,
        // so we never unlink a live WAL with uncommitted frames if replacement fails.
        if target_path.exists() && std::fs::metadata(target_path).map(|m| m.len() > 0).unwrap_or(false) {
            let existing = Connection::open(target_path).map_err(|e| format!("Failed to open target DB for restore: {e}"))?;
            let _ = existing.busy_timeout(std::time::Duration::from_secs(5));
            finalize_rollback(&existing, "Restore target")?;
            drop(existing);
        }
        for suffix in ["-wal", "-shm"] {
            let sidecar = format!("{}{suffix}", target_path.display());
            if let Err(e) = std::fs::remove_file(&sidecar) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    return Err(format!("Failed to clear stale sidecar {sidecar}: {e}"));
                }
            }
        }
        std::fs::rename(&staged, target_path).map_err(|e| e.to_string())?;
        #[cfg(unix)]
        prepare_private_sqlite_files(target_path);
        let live = Connection::open(target_path).map_err(|e| format!("Failed to reopen restored DB: {e}"))?;
        invalidate_channel_config_cache_for_conn(&live);
        Ok(RestoreSummary { reconciled_outbox: reconciled_sending + held_external, released_leases })
    })();
    if res.is_err() { cleanup_staged(); }
    res
}

#[cfg(test)]
pub fn open_memory() -> rusqlite::Result<Db> {
    let conn = Connection::open_in_memory()?;
    init(&conn)?;
    Ok(Arc::new(Mutex::new(conn)))
}

fn init(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;")?;
    #[cfg(all(target_os = "macos", not(test)))]
    let _ = conn.execute_batch("PRAGMA fullfsync = 1;");
    let user_version = conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?;
    if user_version >= 6 { return Ok(()); }
    if user_version >= 1 {
        let tx = conn.unchecked_transaction()?;
        if user_version < 2 { ensure_delivery_columns(&tx)?; }
        if user_version < 3 { ensure_invite_quota_columns(&tx)?; }
        if user_version < 4 { ensure_v4_columns_and_tables(&tx)?; }
        if user_version < 5 { ensure_v5_fence_and_indexes(&tx)?; }
        ensure_v6_autonomy_tables(&tx)?;
        tx.execute_batch("PRAGMA user_version = 6;")?;
        return tx.commit();
    }
    invalidate_channel_config_cache_for_conn(conn);
    let tx = conn.unchecked_transaction()?;
    tx.execute_batch(include_str!("schema.sql"))?;
    let migrations: &[(&str, &[(&str, &str)])] = &[
        ("tenant_provisioning_ops", &[("session_issued_at", "INTEGER")]),
        ("tenants", &[("public_url", "TEXT"), ("autonomy", "TEXT NOT NULL DEFAULT 'auto_review'"), ("status", "TEXT NOT NULL DEFAULT 'active'"), ("assigned_email", "TEXT")]),
        ("inbound_requests", &[("sender_id", "TEXT NOT NULL DEFAULT ''"), ("conversation_kind", "TEXT NOT NULL DEFAULT 'private'"), ("origin_link_id", "TEXT"), ("usage_json", "TEXT"), ("reply_target_json", "TEXT")]),
        ("verified_channel_links", &[("sender_id", "TEXT NOT NULL DEFAULT ''")]),
        ("schedule_deliveries", &[("outbox_id", "TEXT"), ("delivery_state", "TEXT NOT NULL DEFAULT 'ingested'")]),
    ];
    for &(table, cols) in migrations {
        ensure_columns(&tx, table, cols)?;
    }
    let outbox_cols = ensure_columns(&tx, "outbox", &[
        ("result_ref", "TEXT"), ("part_index", "INTEGER NOT NULL DEFAULT 0"), ("provider_request_key", "TEXT"),
        ("provider_receipt", "TEXT"), ("delivery_state", "TEXT NOT NULL DEFAULT 'queued'"), ("sent_at", "INTEGER"),
        ("confirmed_at", "INTEGER"), ("source_due_at", "INTEGER"), ("notification_created_at", "INTEGER"),
        ("destination_link_id", "TEXT"), ("provider_account", "TEXT NOT NULL DEFAULT ''"),
    ])?;
    if !outbox_cols.iter().any(|c| c == "delivery_state") {
        tx.execute_batch(
            "UPDATE outbox SET delivery_state = CASE status
                WHEN 'sent' THEN 'accepted' WHEN 'claimed' THEN 'unconfirmed'
                WHEN 'suppressed' THEN 'suppressed' WHEN 'failed' THEN 'failed' ELSE 'queued' END;",
        )?;
    }
    let thread_cols = ensure_columns(&tx, "threads", &[("last_context_tokens", "INTEGER"), ("last_owner_at", "INTEGER NOT NULL DEFAULT 0")])?;
    if !thread_cols.iter().any(|c| c == "last_owner_at") {
        tx.execute_batch(
            "UPDATE threads SET last_owner_at = COALESCE(
                 (SELECT MAX(m.created_at) FROM messages m WHERE m.thread_id = threads.id AND m.tenant_id = threads.tenant_id AND m.direction = 'in'),
                 updated_at) WHERE last_owner_at = 0;",
        )?;
    }
    ensure_delivery_columns(&tx)?;
    ensure_invite_quota_columns(&tx)?;
    ensure_v4_columns_and_tables(&tx)?;
    ensure_v5_fence_and_indexes(&tx)?;
    ensure_v6_autonomy_tables(&tx)?;
    tx.execute_batch(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_tenants_assigned_email ON tenants(assigned_email) WHERE assigned_email IS NOT NULL;
         CREATE INDEX IF NOT EXISTS idx_threads_owner_focus ON threads(tenant_id, last_owner_at DESC, id DESC);
         PRAGMA user_version = 6;",
    )?;
    tx.commit()
}

/// v6: Multi-tenant provenance, calibrated capability (CRC-SCL / Page-CUSUM), and IPW-ACI router state.
fn ensure_v6_autonomy_tables(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS claim_provenance(
             tenant_id TEXT NOT NULL DEFAULT 'default', claim_id TEXT NOT NULL, thread_id TEXT NOT NULL,
             board_id TEXT NOT NULL, ctrl_level INTEGER NOT NULL, root_id TEXT NOT NULL,
             entity_key TEXT NOT NULL DEFAULT '', attr_key TEXT NOT NULL DEFAULT '',
             observed_at INTEGER NOT NULL, superseded_by TEXT, PRIMARY KEY(tenant_id, claim_id));
         CREATE INDEX IF NOT EXISTS idx_claim_prov_entity ON claim_provenance(tenant_id, entity_key, attr_key, observed_at DESC);
         CREATE TABLE IF NOT EXISTS capability_calibration(
             tenant_id TEXT NOT NULL DEFAULT 'default', standing_key TEXT NOT NULL, n_obs INTEGER NOT NULL DEFAULT 0,
             alpha REAL NOT NULL DEFAULT 0.05, rho REAL NOT NULL DEFAULT 0.96, lambda_hat REAL NOT NULL DEFAULT 0.0,
             cusum_r REAL NOT NULL DEFAULT 1.0, losses_json TEXT NOT NULL DEFAULT '[]',
             revoked INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL, PRIMARY KEY(tenant_id, standing_key));
         CREATE TABLE IF NOT EXISTS router_cal_state(
             tenant_id TEXT NOT NULL DEFAULT 'default', stratum TEXT NOT NULL, alpha_t REAL NOT NULL DEFAULT 0.05,
             scores_json TEXT NOT NULL DEFAULT '[]', updated_at INTEGER NOT NULL, PRIMARY KEY(tenant_id, stratum));",
    )
}

/// Per-item `SAVEPOINT` group-commit isolation inside one `BEGIN IMMEDIATE` transaction (Theorem 5.2).
/// Aborts immediately if SQLite triggers a transaction-wide rollback (preventing partial standalone commits).
#[cfg_attr(not(test), allow(dead_code))]
pub fn exec_savepoint_batch<F, T>(conn: &Connection, count: usize, mut op: F) -> rusqlite::Result<Vec<rusqlite::Result<T>>>
where F: FnMut(&Connection, usize) -> rusqlite::Result<T> {
    struct RollbackGuard<'a>(&'a Connection, bool);
    impl Drop for RollbackGuard<'_> {
        fn drop(&mut self) { if !self.1 && !self.0.is_autocommit() { let _ = self.0.execute_batch("ROLLBACK"); } }
    }
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let mut guard = RollbackGuard(conn, false);
    let mut results = Vec::with_capacity(count);
    for i in 0..count {
        let sp = format!("sp_{i}");
        conn.execute_batch(&format!("SAVEPOINT {sp}"))?;
        match op(conn, i) {
            Ok(v) => {
                if conn.is_autocommit() { return Err(rusqlite::Error::ExecuteReturnedResults); }
                conn.execute_batch(&format!("RELEASE SAVEPOINT {sp}"))?;
                results.push(Ok(v));
            }
            Err(err) => {
                if conn.is_autocommit() { return Err(err); }
                conn.execute_batch(&format!("ROLLBACK TO SAVEPOINT {sp}; RELEASE SAVEPOINT {sp}"))?;
                if conn.is_autocommit() { return Err(err); }
                results.push(Err(err));
            }
        }
    }
    conn.execute_batch("COMMIT")?;
    guard.1 = true;
    Ok(results)
}

/// v5: One-Integer 4-bit Bitmask Outbox Fence (`fence = 16*epoch + rank`), invertible `raw_body`,
/// and covering partial B-tree indexes. Always invoked inside a migration transaction.
fn ensure_v5_fence_and_indexes(conn: &Connection) -> rusqlite::Result<()> {
    let cols = ensure_columns(conn, "outbox", &[
        ("fence", "INTEGER NOT NULL DEFAULT 1"),
        ("raw_body", "TEXT"),
    ])?;
    conn.execute_batch("DROP TRIGGER IF EXISTS outbox_fence;")?;
    if !cols.iter().any(|c| c == "fence") {
        conn.execute_batch(
            "UPDATE outbox SET fence = CASE
                WHEN delivery_state='held' AND suppression_reason='held_undo' THEN 0
                WHEN delivery_state='queued' THEN 1
                WHEN delivery_state='sending' THEN 2
                WHEN delivery_state='suppressed' AND suppression_reason LIKE 'coalesced_into:%' THEN 2
                WHEN delivery_state='held' AND suppression_reason='restored_from_backup_requires_reconciliation' THEN 4
                WHEN delivery_state='held' THEN 3
                WHEN delivery_state='unconfirmed' THEN 5
                WHEN delivery_state='accepted' THEN 6
                WHEN delivery_state='failed' THEN 7
                WHEN delivery_state IN ('cancelled','suppressed') THEN 8
                WHEN delivery_state='delivered' THEN 9
                ELSE 1 END;",
        )?;
    }
    conn.execute_batch(
        "CREATE TRIGGER outbox_fence BEFORE UPDATE OF fence, delivery_state, status, suppression_reason ON outbox
         WHEN NOT COALESCE(
           (typeof(NEW.fence) = 'integer' AND NEW.fence >= 0
            AND (NEW.fence & 15) = (CASE
              WHEN NEW.delivery_state='held' AND NEW.suppression_reason='held_undo' THEN 0
              WHEN NEW.delivery_state='queued' THEN 1
              WHEN NEW.delivery_state='sending'
                OR (NEW.delivery_state='suppressed' AND NEW.suppression_reason LIKE 'coalesced_into:%') THEN 2
              WHEN NEW.delivery_state='held' AND NEW.suppression_reason='restored_from_backup_requires_reconciliation' THEN 4
              WHEN NEW.delivery_state='held' THEN 3
              WHEN NEW.delivery_state='unconfirmed' THEN 5
              WHEN NEW.delivery_state='accepted' THEN 6
              WHEN NEW.delivery_state='failed' THEN 7
              WHEN NEW.delivery_state IN ('cancelled','suppressed') THEN 8
              WHEN NEW.delivery_state='delivered' THEN 9
              ELSE -1 END)
            AND (
             (NEW.fence = OLD.fence AND NEW.delivery_state = OLD.delivery_state AND NEW.status = OLD.status)
             OR ((NEW.fence >> 4) = (OLD.fence >> 4) AND
              (((CASE OLD.fence & 15
                   WHEN 0 THEN 282   -- held_undo -> queued, held_auth, quarantined, cancelled
                   WHEN 1 THEN 284   -- queued -> claimed/coalesced, held_auth, quarantined, cancelled/suppressed
                   WHEN 2 THEN 1016  -- claimed/coalesced -> held_auth, quarantined, unconfirmed, accepted, failed, cancelled, delivered
                   WHEN 3 THEN 272   -- held_auth -> quarantined, cancelled
                   WHEN 4 THEN 704   -- quarantined -> accepted, failed, delivered
                   WHEN 5 THEN 704   -- unconfirmed -> accepted, failed, delivered (NEVER requeued!)
                   WHEN 6 THEN 640   -- accepted -> failed (bounce), delivered
                   ELSE 0 END) >> (NEW.fence & 15)) & 1) = 1)
             OR ((NEW.fence >> 4) = (OLD.fence >> 4) + 1 AND (NEW.fence & 15) = 1 AND (OLD.fence & 15) = 2)
           )), 0)
         BEGIN SELECT RAISE(ABORT, 'illegal_outbox_fence_transition'); END;
         CREATE INDEX IF NOT EXISTS idx_outbox_fifo_cover ON outbox(
             tenant_id, channel_id, peer_id, delivery_state, category, next_attempt_at, created_at, suppression_reason
         ) WHERE delivery_state IN ('queued', 'sending');
         CREATE INDEX IF NOT EXISTS idx_outbox_proactive_active ON outbox(
             tenant_id, channel_id, delivery_state, next_attempt_at
         ) WHERE delivery_state IN ('sending', 'unconfirmed') AND category IN ('reminder','event','digest','voice_call');
         CREATE INDEX IF NOT EXISTS idx_inbound_turn_cover ON inbound_requests(
             tenant_id, thread_id, turn_id, created_at DESC, result_status, conversation_kind
         ) WHERE turn_id IS NOT NULL AND turn_id != '';
         CREATE INDEX IF NOT EXISTS idx_outbox_msg_cover ON outbox(
             tenant_id, message_id, delivery_state, part_index DESC, created_at DESC, channel_id, provider_receipt
         ) WHERE message_id IS NOT NULL;
         CREATE INDEX IF NOT EXISTS idx_inbound_usage_window ON inbound_requests(
             tenant_id, created_at DESC
         ) WHERE turn_id IS NOT NULL AND turn_id != '';",
    )
}

fn ensure_v4_columns_and_tables(conn: &Connection) -> rusqlite::Result<()> {
    ensure_columns(
        conn,
        "tenants",
        &[
            ("password_hash", "TEXT"),
            ("claimed_at", "INTEGER"),
            ("llm_daily_limit", "INTEGER NOT NULL DEFAULT 200"),
            ("search_daily_limit", "INTEGER NOT NULL DEFAULT 100"),
        ],
    )?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS pair_codes (
             code_hash TEXT PRIMARY KEY,
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             expires_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_pair_codes_tenant ON pair_codes(tenant_id);
         CREATE TABLE IF NOT EXISTS hub_proxy_usage (
             tenant_id TEXT NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
             day_utc TEXT NOT NULL,
             kind TEXT NOT NULL,
             req_count INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY (tenant_id, day_utc, kind)
         );",
    )
}

fn ensure_invite_quota_columns(conn: &Connection) -> rusqlite::Result<()> {
    ensure_columns(
        conn,
        "tenants",
        &[
            ("invite_quota", "INTEGER NOT NULL DEFAULT 0"),
            ("invites_used", "INTEGER NOT NULL DEFAULT 0"),
            ("invited_by_tenant_id", "TEXT"),
        ],
    )?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_tenants_invited_by ON tenants(invited_by_tenant_id) WHERE invited_by_tenant_id IS NOT NULL;",
    )
}

// Version 1 databases also need these additive migrations on warm startup.
fn ensure_delivery_columns(conn: &Connection) -> rusqlite::Result<()> {
    let tenant_cols = ensure_columns(conn, "tenants", &[("kageha_source", "TEXT NOT NULL DEFAULT 'managed'")])?;
    if !tenant_cols.iter().any(|c| c == "kageha_source") {
        conn.execute_batch(
            "UPDATE tenants SET kageha_source = 'configured'
             WHERE TRIM(kageha_url) != ''
               AND kageha_url NOT LIKE 'http://127.0.0.1:%'
               AND kageha_url NOT LIKE 'http://localhost:%';",
        )?;
    }
    ensure_columns(conn, "outbox", &[
        ("message_id", "TEXT"), ("responsibility_id", "TEXT"),
        ("responsibility_revision", "INTEGER"), ("expires_at", "INTEGER"),
    ])?;
    ensure_columns(conn, "messages", &[("pending_rest", "TEXT"), ("turn_id", "TEXT")])?;
    ensure_columns(conn, "threads", &[("pending_message_id", "TEXT")])?;
    ensure_columns(conn, "inbound_requests", &[("provider_message_id", "TEXT"), ("reasoning_effort", "TEXT")])?;
    ensure_columns(conn, "pending_decisions", &[
        ("expected_revision", "INTEGER"),
        ("meta_json", "TEXT NOT NULL DEFAULT '{}'"),
    ])?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_outbox_fifo ON outbox(tenant_id, channel_id, peer_id, created_at)
             WHERE delivery_state IN ('queued','sending');
         CREATE INDEX IF NOT EXISTS idx_outbox_due ON outbox(next_attempt_at, created_at)
             WHERE delivery_state='queued';
         CREATE INDEX IF NOT EXISTS idx_outbox_sending ON outbox(tenant_id, channel_id, category, next_attempt_at)
             WHERE delivery_state='sending';
         CREATE INDEX IF NOT EXISTS idx_outbox_held_undo ON outbox(next_attempt_at)
             WHERE delivery_state='held' AND suppression_reason='held_undo';
         CREATE INDEX IF NOT EXISTS idx_outbox_message ON outbox(message_id);
         CREATE INDEX IF NOT EXISTS idx_outbox_coalesced ON outbox(suppression_reason) WHERE delivery_state='suppressed';
         CREATE INDEX IF NOT EXISTS idx_inbound_message ON inbound_requests(local_message_id);
         CREATE INDEX IF NOT EXISTS idx_inbound_thread ON inbound_requests(tenant_id, thread_id);
         CREATE INDEX IF NOT EXISTS idx_messages_tenant_cursor ON messages(tenant_id, created_at DESC, id DESC);
         UPDATE inbound_requests SET admission_state='steer_uncertain', payload_json=NULL,
             lease_owner=NULL, lease_expires_at=0, lease_generation=lease_generation+1
         WHERE admission_state='uncertain' AND result_status='unconfirmed';",
    )?;
    ensure_messages_fts(conn)
}

fn ensure_messages_fts(conn: &Connection) -> rusqlite::Result<()> {
    let existed = conn.query_row("SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages_fts'", [], |_| Ok(())).optional()?.is_some();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts
             USING fts5(body, content='messages', content_rowid='rowid', tokenize='unicode61 remove_diacritics 2');
         CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
             INSERT INTO messages_fts(rowid, body) VALUES (new.rowid, new.body);
         END;
         CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
             INSERT INTO messages_fts(messages_fts, rowid, body) VALUES ('delete', old.rowid, old.body);
         END;
         CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE OF body ON messages BEGIN
             INSERT INTO messages_fts(messages_fts, rowid, body) VALUES ('delete', old.rowid, old.body);
             INSERT INTO messages_fts(rowid, body) VALUES (new.rowid, new.body);
         END;",
    )?;
    if !existed {
        conn.execute("INSERT INTO messages_fts(messages_fts) VALUES('rebuild')", [])?;
    }
    Ok(())
}

fn ensure_columns(conn: &Connection, table: &str, defs: &[(&str, &str)]) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let cols: Vec<String> = stmt.query_map([], |r| r.get::<_, String>(1))?.flatten().collect();
    for &(name, def) in defs {
        if !cols.iter().any(|c| c == name) {
            conn.execute(&format!("ALTER TABLE {table} ADD COLUMN {name} {def}"), [])?;
        }
    }
    Ok(cols)
}

macro_rules! cached_sql {
    ($conn:expr, $($arg:tt)*) => {{
        static SQL: OnceLock<String> = OnceLock::new();
        $conn.prepare_cached(SQL.get_or_init(|| format!($($arg)*)))
    }};
}

// Keep projections and positional decoding in sync. Only legacy defaults need custom reads.
macro_rules! sql_row {
    ($vis:vis $mapper:ident, $columns:ident, $ty:ident, |$row:ident, $idx:ident| $($field:ident $(=> $read:expr)?),+ $(,)?) => {
        $vis const $columns: &str = stringify!($($field),+);
        $vis fn $mapper($row: &rusqlite::Row<'_>) -> rusqlite::Result<$ty> {
            let mut positions = 0usize..;
            Ok($ty {
                $($field: {
                    let $idx = positions.next().unwrap();
                    sql_row!(@read $row, $idx $(, $read)?)
                }),+
            })
        }
    };
    (@read $row:ident, $idx:ident) => { $row.get($idx)? };
    (@read $row:ident, $idx:ident, $read:expr) => { $read };
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tenant {
    pub id: String, pub slug: String, pub kageha_url: String, pub kageha_token: String,
    #[serde(default = "default_kageha_source")] pub kageha_source: String,
    pub timezone: String, pub quiet_start: u8, pub quiet_end: u8, pub digest_hour: Option<u8>,
    pub public_url: Option<String>, pub autonomy: String, pub created_at: i64,
    #[serde(default = "default_active_status")] pub status: String,
    pub assigned_email: Option<String>,
    #[serde(default)] pub invite_quota: u32,
    #[serde(default)] pub invites_used: u32,
    pub invited_by_tenant_id: Option<String>,
    #[serde(skip_serializing, default)] pub password_hash: Option<String>,
    #[serde(default)] pub claimed_at: Option<i64>,
    #[serde(default = "default_llm_daily_limit")] pub llm_daily_limit: u32,
    #[serde(default = "default_search_daily_limit")] pub search_daily_limit: u32,
}
fn default_llm_daily_limit() -> u32 { 200 }
fn default_search_daily_limit() -> u32 { 100 }
fn default_active_status() -> String { "active".into() }
fn default_kageha_source() -> String { "managed".into() }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProvisioningOpRow {
    pub id: String, pub tenant_id: String, pub invite_code_hash: String, pub redeemer_id: String,
    pub state: String, pub runtime_version: String, pub worker_data_dir: String,
    pub assigned_email: Option<String>, pub attempts: i64, pub last_error: Option<String>,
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
    pub result_ref: Option<String>,
    #[serde(default)]
    pub part_index: i64,
    pub provider_request_key: Option<String>,
    pub provider_receipt: Option<String>,
    #[serde(default = "default_delivery_state")]
    pub delivery_state: String,
    pub sent_at: Option<i64>,
    pub confirmed_at: Option<i64>,
    pub source_due_at: Option<i64>,
    pub notification_created_at: Option<i64>,
    pub responsibility_id: Option<String>,
    pub responsibility_revision: Option<i64>,
    pub expires_at: Option<i64>,
    pub destination_link_id: Option<String>,
    #[serde(default)]
    pub provider_account: String,
    #[serde(default = "default_fence")]
    pub fence: i64,
}

fn default_fence() -> i64 { 1 }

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
    pub provider_message_id: Option<String>,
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
    pub origin_link_id: Option<String>,
    pub reply_target_json: Option<String>,
    pub reasoning_effort: Option<String>,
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
    pub expected_revision: Option<i64>,
    #[serde(skip_serializing)]
    pub meta_json: String,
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

#[cfg(test)]
pub fn ensure_default_tenant(
    conn: &Connection,
    kageha_url: &str,
    kageha_token: &str,
    timezone: &str,
    quiet_start: u8,
    quiet_end: u8,
) -> rusqlite::Result<Tenant> {
    ensure_default_tenant_runtime(conn, kageha_url, kageha_token, "managed", timezone, quiet_start, quiet_end)
}

pub fn ensure_default_tenant_runtime(
    conn: &Connection,
    kageha_url: &str,
    kageha_token: &str,
    kageha_source: &str,
    timezone: &str,
    quiet_start: u8,
    quiet_end: u8,
) -> rusqlite::Result<Tenant> {
    // Ephemeral `env` overrides never overwrite persisted DB URL/token/source on conflict.
    if kageha_source == "env" {
        conn.execute(
            "INSERT OR IGNORE INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, created_at)
             VALUES (?1, ?1, '', '', 'unconfigured', ?2, ?3, ?4, ?5)",
            params![DEFAULT_TENANT, timezone, quiet_start, quiet_end, now_ms()],
        )?;
        return get_tenant(conn, DEFAULT_TENANT)?
            .ok_or(rusqlite::Error::QueryReturnedNoRows);
    }
    conn.query_row(
        &format!("INSERT INTO tenants(id, slug, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, created_at)
                  VALUES (?1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                  ON CONFLICT(id) DO UPDATE SET
                    kageha_url = CASE WHEN tenants.kageha_source = 'configured' AND excluded.kageha_source != 'configured' THEN tenants.kageha_url ELSE excluded.kageha_url END,
                    kageha_token = CASE WHEN tenants.kageha_source = 'configured' AND excluded.kageha_source != 'configured' THEN tenants.kageha_token ELSE excluded.kageha_token END,
                    kageha_source = CASE WHEN tenants.kageha_source = 'configured' AND excluded.kageha_source != 'configured' THEN tenants.kageha_source ELSE excluded.kageha_source END
                  RETURNING {TENANT_COLS}"),
        params![DEFAULT_TENANT, kageha_url, kageha_token, kageha_source, timezone, quiet_start, quiet_end, now_ms()],
        map_tenant,
    )
}

/// Resolves the effective `(kageha_url, kageha_token, kageha_source)` for a tenant, honoring
/// ephemeral `KAGEHA_URL` environment overrides on the default tenant without mutating SQLite.
pub fn effective_kageha<'a>(cfg: &'a crate::config::Config, tenant: &'a Tenant) -> (&'a str, &'a str, &'a str) {
    if tenant.id == DEFAULT_TENANT {
        if let Some(ref url) = cfg.kageha_url {
            return (url.as_str(), cfg.kageha_token.as_deref().unwrap_or(""), "env");
        }
    }
    (tenant.kageha_url.as_str(), tenant.kageha_token.as_str(), tenant.kageha_source.as_str())
}

sql_row!(map_tenant, TENANT_COLS, Tenant, |r, i|
    id, slug, kageha_url, kageha_token,
    kageha_source => r.get(i).unwrap_or_else(|_| "managed".into()),
    timezone,
    quiet_start => r.get::<_, i64>(i)? as u8,
    quiet_end => r.get::<_, i64>(i)? as u8,
    digest_hour => r.get::<_, Option<i64>>(i)?.map(|h| h as u8),
    public_url, autonomy => r.get(i).unwrap_or_else(|_| "ask".into()),
    created_at, status => r.get(i).unwrap_or_else(|_| "active".into()),
    assigned_email => r.get(i).ok().flatten(),
    invite_quota => r.get::<_, i64>(i).ok().and_then(|v| u32::try_from(v).ok()).unwrap_or(0),
    invites_used => r.get::<_, i64>(i).ok().and_then(|v| u32::try_from(v).ok()).unwrap_or(0),
    invited_by_tenant_id => r.get(i).ok().flatten(),
    password_hash => r.get(i).ok().flatten(),
    claimed_at => r.get(i).ok().flatten(),
    llm_daily_limit => r.get::<_, i64>(i).ok().and_then(|v| u32::try_from(v).ok()).unwrap_or(200),
    search_daily_limit => r.get::<_, i64>(i).ok().and_then(|v| u32::try_from(v).ok()).unwrap_or(100),
);

pub fn set_tenant_invite_quota(conn: &Connection, tenant_id: &str, quota: u32) -> rusqlite::Result<Option<Tenant>> {
    if conn.execute("UPDATE tenants SET invite_quota=?1 WHERE id=?2", params![quota as i64, tenant_id])? == 0 { return Ok(None); }
    get_tenant(conn, tenant_id)
}

pub fn reserve_invite_slot(conn: &Connection, inviter_tenant_id: &str) -> rusqlite::Result<bool> {
    Ok(conn.execute("UPDATE tenants SET invites_used = invites_used + 1 WHERE id=?1 AND status='active' AND invites_used < invite_quota", [inviter_tenant_id])? == 1)
}

pub fn release_invite_slot(conn: &Connection, inviter_tenant_id: &str) -> rusqlite::Result<()> {
    conn.execute("UPDATE tenants SET invites_used = MAX(0, invites_used - 1) WHERE id=?1", [inviter_tenant_id])?;
    Ok(())
}

pub fn list_invited_tenants(conn: &Connection, inviter_tenant_id: &str) -> rusqlite::Result<Vec<(String, String, String, i64)>> {
    let mut stmt = conn.prepare_cached("SELECT id, slug, status, created_at FROM tenants WHERE invited_by_tenant_id=?1 ORDER BY created_at DESC LIMIT 200")?;
    let rows = stmt.query_map([inviter_tenant_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?.collect();
    rows
}

pub fn get_tenant(conn: &Connection, id: &str) -> rusqlite::Result<Option<Tenant>> {
    cached_sql!(conn, "SELECT {TENANT_COLS} FROM tenants WHERE id=?1")?.query_row([id], map_tenant).optional()
}

pub fn get_tenant_by_slug(conn: &Connection, slug: &str) -> rusqlite::Result<Option<Tenant>> {
    let clean = slug.trim().to_ascii_lowercase();
    if clean.is_empty() { return Ok(None); }
    cached_sql!(conn, "SELECT {TENANT_COLS} FROM tenants WHERE LOWER(slug)=?1 LIMIT 1")?.query_row([clean], map_tenant).optional()
}

pub fn mark_tenant_claimed(conn: &Connection, tenant_id: &str) -> rusqlite::Result<()> {
    conn.prepare_cached("UPDATE tenants SET claimed_at = COALESCE(claimed_at, ?1) WHERE id=?2")?.execute(params![now_ms(), tenant_id])?;
    Ok(())
}

pub fn is_tenant_claimed(conn: &Connection, tenant_id: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM tenants WHERE id=?1 AND (claimed_at IS NOT NULL OR password_hash IS NOT NULL))
             OR EXISTS(SELECT 1 FROM invites WHERE tenant_id=?1 AND used_at IS NOT NULL)
             OR EXISTS(SELECT 1 FROM auth_sessions WHERE tenant_id=?1)
             OR EXISTS(SELECT 1 FROM tenant_provisioning_ops WHERE tenant_id=?1 AND (state='active' OR session_issued_at IS NOT NULL))",
    )?.query_row([tenant_id], |r| r.get::<_, bool>(0))
}

pub fn update_tenant_password_hash_cas(conn: &Connection, tenant_id: &str, expected_prev_hash: Option<&str>, password_hash: &str) -> rusqlite::Result<bool> {
    Ok(conn.prepare_cached("UPDATE tenants SET password_hash=?1, claimed_at=COALESCE(claimed_at, ?2) WHERE id=?3 AND status='active' AND password_hash IS ?4")?
        .execute(params![password_hash, now_ms(), tenant_id, expected_prev_hash])? == 1)
}

pub fn list_tenant_sessions(conn: &Connection, tenant_id: &str, now: i64) -> rusqlite::Result<Vec<(String, i64, i64)>> {
    let mut stmt = conn.prepare_cached("SELECT token_hash, last_seen_at, expires_at FROM auth_sessions WHERE tenant_id=?1 AND expires_at > ?2 ORDER BY last_seen_at DESC")?;
    let rows = stmt.query_map(params![tenant_id, now], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?.collect();
    rows
}

pub fn revoke_other_sessions(conn: &Connection, tenant_id: &str, keep_token_hash: Option<&str>) -> rusqlite::Result<usize> {
    conn.prepare_cached("DELETE FROM pair_codes WHERE tenant_id=?1")?.execute([tenant_id])?;
    match keep_token_hash {
        Some(keep) => conn.prepare_cached("DELETE FROM auth_sessions WHERE tenant_id=?1 AND token_hash!=?2")?.execute(params![tenant_id, keep]),
        None => conn.prepare_cached("DELETE FROM auth_sessions WHERE tenant_id=?1")?.execute([tenant_id]),
    }
}

pub fn set_tenant_proxy_limits(conn: &Connection, tenant_id: &str, llm_daily_limit: Option<u32>, search_daily_limit: Option<u32>) -> rusqlite::Result<Option<(u32, u32)>> {
    let changed = conn.prepare_cached("UPDATE tenants SET llm_daily_limit = COALESCE(?1, llm_daily_limit), search_daily_limit = COALESCE(?2, search_daily_limit) WHERE id=?3")?
        .execute(params![llm_daily_limit.map(i64::from), search_daily_limit.map(i64::from), tenant_id])?;
    if changed == 0 { return Ok(None); }
    conn.prepare_cached("SELECT llm_daily_limit, search_daily_limit FROM tenants WHERE id=?1")?.query_row([tenant_id], |r| {
        Ok((u32::try_from(r.get::<_, i64>(0)?).unwrap_or(0), u32::try_from(r.get::<_, i64>(1)?).unwrap_or(0)))
    }).optional()
}

pub fn try_reserve_proxy_quota(conn: &Connection, tenant_id: &str, day_utc: &str, kind: &str, limit: u32) -> rusqlite::Result<(bool, u32)> {
    let current = || -> rusqlite::Result<u32> {
        Ok(conn.prepare_cached("SELECT req_count FROM hub_proxy_usage WHERE tenant_id=?1 AND day_utc=?2 AND kind=?3")?
            .query_row(params![tenant_id, day_utc, kind], |r| r.get::<_, i64>(0)).optional()?.and_then(|v| u32::try_from(v).ok()).unwrap_or(0))
    };
    if limit == 0 { return Ok((false, current()?)); }
    let reserved: Option<i64> = conn.prepare_cached(
        "INSERT INTO hub_proxy_usage(tenant_id, day_utc, kind, req_count) VALUES (?1, ?2, ?3, 1)
         ON CONFLICT(tenant_id, day_utc, kind) DO UPDATE SET req_count = req_count + 1 WHERE hub_proxy_usage.req_count < ?4
         RETURNING req_count",
    )?.query_row(params![tenant_id, day_utc, kind, i64::from(limit)], |r| r.get(0)).optional()?;
    match reserved { Some(n) => Ok((true, u32::try_from(n).unwrap_or(limit))), None => Ok((false, current()?)) }
}

pub fn release_proxy_quota(conn: &Connection, tenant_id: &str, day_utc: &str, kind: &str) -> rusqlite::Result<()> {
    conn.prepare_cached("UPDATE hub_proxy_usage SET req_count = MAX(0, req_count - 1) WHERE tenant_id=?1 AND day_utc=?2 AND kind=?3")?
        .execute(params![tenant_id, day_utc, kind])?;
    Ok(())
}

pub fn get_proxy_usage(conn: &Connection, tenant_id: &str, day_utc: &str) -> rusqlite::Result<(u32, u32)> {
    let mut stmt = conn.prepare_cached("SELECT kind, req_count FROM hub_proxy_usage WHERE tenant_id=?1 AND day_utc=?2")?;
    let (mut llm, mut search) = (0u32, 0u32);
    for row in stmt.query_map(params![tenant_id, day_utc], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))? {
        let (kind, count) = row?;
        let val = u32::try_from(count).unwrap_or(0);
        if kind == "llm" { llm = val; } else if kind == "search" { search = val; }
    }
    Ok((llm, search))
}

pub fn get_tenant_by_email(conn: &Connection, email: &str) -> rusqlite::Result<Option<Tenant>> {
    cached_sql!(conn, "SELECT {TENANT_COLS} FROM tenants WHERE LOWER(assigned_email)=?1 LIMIT 1")?
        .query_row([email.trim().to_ascii_lowercase()], map_tenant).optional()
}

pub fn list_tenants(conn: &Connection) -> rusqlite::Result<Vec<Tenant>> {
    let mut stmt = cached_sql!(conn, "SELECT {TENANT_COLS} FROM tenants ORDER BY created_at ASC")?;
    let rows = stmt.query_map([], map_tenant)?.collect();
    rows
}

pub fn set_tenant_status(conn: &Connection, tenant_id: &str, status: &str) -> rusqlite::Result<bool> {
    let changed = conn.execute("UPDATE tenants SET status=?1 WHERE id=?2", params![status, tenant_id])?;
    if changed == 1 && status != "active" {
        let _ = conn.execute(
            "UPDATE outbox SET delivery_state='held', status='held', suppression_reason='tenant_suspended',
                 fence=((fence >> 4) << 4) + 3
             WHERE tenant_id=?1 AND delivery_state='queued' AND channel_id != 'desk'",
            [tenant_id],
        );
    }
    Ok(changed == 1)
}

pub fn teardown_tenant_access(conn: &mut Connection, tenant_id: &str) -> rusqlite::Result<usize> {
    let (now, tx) = (now_ms(), conn.transaction()?);
    if tx.execute("UPDATE tenants SET status='teardown', bridge_token_hash=NULL, password_hash=NULL WHERE id=?1", [tenant_id])? == 0 {
        return Ok(0);
    }
    for sql in [
        "DELETE FROM auth_sessions WHERE tenant_id=?1",
        "DELETE FROM pair_codes WHERE tenant_id=?1",
        "DELETE FROM invites WHERE tenant_id=?1 AND used_at IS NULL",
    ] { let _ = tx.execute(sql, [tenant_id]); }
    for sql in [
        "UPDATE tenant_provisioning_ops SET state='released', updated_at=?1 WHERE tenant_id=?2 AND state != 'released'",
        "UPDATE verified_channel_links SET status='revoked', revoked_at=COALESCE(revoked_at, ?1), updated_at=?1 WHERE tenant_id=?2 AND status='active'",
        "UPDATE channel_link_challenges SET revoked_at=COALESCE(revoked_at, ?1) WHERE tenant_id=?2 AND used_at IS NULL",
        "UPDATE managed_gateway_tokens SET revoked_at=COALESCE(revoked_at, ?1) WHERE tenant_id=?2 AND revoked_at IS NULL",
    ] { let _ = tx.execute(sql, params![now, tenant_id]); }
    let held = tx.execute(
        "UPDATE outbox SET delivery_state='held', status='held', suppression_reason='tenant_teardown',
             fence=((fence >> 4) << 4) + 3
         WHERE tenant_id=?1 AND delivery_state='queued'",
        [tenant_id],
    )?;
    tx.commit()?;
    Ok(held)
}

pub fn get_provisioning_op(conn: &Connection, op_id: &str) -> rusqlite::Result<Option<ProvisioningOpRow>> {
    sql_row!(map_op, OP_COLS, ProvisioningOpRow, |r, i|
        id, tenant_id, invite_code_hash, redeemer_id, state, runtime_version, worker_data_dir,
        assigned_email, attempts, last_error, created_at, updated_at,
    );
    conn.query_row(&format!("SELECT {OP_COLS} FROM tenant_provisioning_ops WHERE id=?1"), [op_id], map_op).optional()
}

pub fn burn_kv_once(conn: &Connection, tenant_id: &str, ns: &str, raw_key: &str, expires_at: i64, now: i64) -> rusqlite::Result<bool> {
    let _ = conn.execute("DELETE FROM kv_state WHERE ns=?1 AND expires_at <= ?2", params![ns, now]);
    Ok(conn.execute("INSERT OR IGNORE INTO kv_state(tenant_id, ns, k, expires_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![tenant_id, ns, crate::auth::sha256_hex(raw_key), expires_at, now])? == 1)
}

pub fn burn_voice_stream_nonce(conn: &Connection, tenant_id: &str, nonce: &str, expires_at: i64, now: i64) -> rusqlite::Result<bool> {
    burn_kv_once(conn, tenant_id, "voice_nonce", nonce, expires_at, now)
}

pub fn effective_public_url(tenant: &Tenant, fallback: &str) -> String {
    tenant.public_url.as_deref().map(str::trim).filter(|s| !s.is_empty()).unwrap_or(fallback).trim_end_matches('/').to_string()
}

pub fn set_tenant_public_url(conn: &Connection, tenant_id: &str, public_url: Option<&str>) -> rusqlite::Result<()> {
    let clean = public_url.map(|s| s.trim().trim_end_matches('/').to_string()).filter(|s| !s.is_empty());
    conn.execute("UPDATE tenants SET public_url=?1 WHERE id=?2", params![clean, tenant_id])?;
    Ok(())
}

type ChannelConfigKey = (String, String, String);
type ChannelConfigCache = Mutex<HashMap<ChannelConfigKey, Option<Value>>>;
fn channel_config_cache() -> &'static ChannelConfigCache {
    static CACHE: OnceLock<ChannelConfigCache> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}
fn cacheable_db_path(conn: &Connection) -> Option<String> {
    conn.path().filter(|p| !p.is_empty() && *p != ":memory:").map(str::to_string)
}
fn invalidate_channel_config_cache_for_conn(conn: &Connection) {
    if let Some(db_path) = cacheable_db_path(conn) {
        if let Ok(mut cache) = channel_config_cache().lock() { cache.retain(|(p, _, _), _| p != &db_path); }
    }
}

pub fn get_channel_config(conn: &Connection, tenant_id: &str, channel_id: &str) -> rusqlite::Result<Option<Value>> {
    let cache_key = cacheable_db_path(conn).map(|p| (p, tenant_id.to_string(), channel_id.to_string()));
    if let Some(ref key) = cache_key {
        if let Some(cached) = channel_config_cache().lock().ok().and_then(|c| c.get(key).cloned()) { return Ok(cached); }
    }
    let raw: Option<String> = conn.query_row("SELECT config_json FROM channel_configs WHERE tenant_id=?1 AND channel_id=?2", params![tenant_id, channel_id], |r| r.get(0)).optional()?;
    let val = raw.and_then(|s| serde_json::from_str(&s).ok());
    if let Some(key) = cache_key {
        if let Ok(mut cache) = channel_config_cache().lock() { cache.insert(key, val.clone()); }
    }
    Ok(val)
}

pub fn upsert_channel_config(conn: &Connection, tenant_id: &str, channel_id: &str, config: &Value) -> rusqlite::Result<()> {
    let raw = serde_json::to_string(config).unwrap_or_else(|_| "{}".into());
    conn.execute(
        "INSERT INTO channel_configs(tenant_id, channel_id, config_json, updated_at) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(tenant_id, channel_id) DO UPDATE SET config_json=excluded.config_json, updated_at=excluded.updated_at",
        params![tenant_id, channel_id, raw, now_ms()],
    )?;
    if let Some(db_path) = cacheable_db_path(conn) {
        if let Ok(mut cache) = channel_config_cache().lock() {
            cache.insert((db_path, tenant_id.to_string(), channel_id.to_string()), serde_json::from_str(&raw).ok());
        }
    }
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

pub(crate) fn tenant_has_own_linq_token(conn: &Connection, tenant_id: &str) -> bool {
    tenant_id != DEFAULT_TENANT
        && get_channel_config(conn, tenant_id, "linq")
            .ok().flatten()
            .and_then(|v| opt_trimmed_str(&v, "api_token"))
            .is_some()
}

pub fn resolve_linq_config(conn: &Connection, tenant_id: &str, fallback: &LinqConfig) -> (LinqConfig, Vec<PendingSender>) {
    let (mut cfg, mut pending) = (fallback.clone(), Vec::new());
    if let Ok(Some(saved)) = get_channel_config(conn, tenant_id, "linq") {
        let own = opt_trimmed_str(&saved, "api_token").is_some();
        if tenant_id == DEFAULT_TENANT { if let Some(v) = opt_trimmed_url(&saved, "api_base") { cfg.api_base = v; } }
        set_opt_str(&mut cfg.api_token, &saved, "api_token");
        if tenant_id != DEFAULT_TENANT && own { cfg.webhook_secret = None; cfg.from_number = None; }
        if tenant_id == DEFAULT_TENANT || own {
            set_opt_str(&mut cfg.webhook_secret, &saved, "webhook_secret");
            if saved["from_number"].is_string() { cfg.from_number = opt_trimmed_str(&saved, "from_number"); }
        }
        if let Some(v) = opt_str_array(&saved, "allowed_senders") { cfg.allowed_senders = v; }
        pending = parse_pending_senders(&saved);
    }
    (cfg, pending)
}

pub fn resolve_telegram_config(conn: &Connection, tenant_id: &str, fallback: &crate::config::TelegramConfig) -> (crate::config::TelegramConfig, Option<String>) {
    let (mut cfg, mut bot_username) = (fallback.clone(), None);
    if let Ok(Some(saved)) = get_channel_config(conn, tenant_id, "telegram") {
        let own = opt_trimmed_str(&saved, "bot_token").is_some();
        set_opt_str(&mut cfg.bot_token, &saved, "bot_token");
        if tenant_id == DEFAULT_TENANT || own { set_opt_str(&mut cfg.webhook_secret, &saved, "webhook_secret"); }
        if let Some(v) = opt_str_array(&saved, "allowed_chat_ids") { cfg.allowed_chat_ids = v; }
        cfg.poll = saved["poll"].as_bool().unwrap_or(cfg.poll || cfg.bot_token.is_some());
        bot_username = opt_trimmed_str(&saved, "bot_username");
    }
    (cfg, bot_username)
}

pub fn resolve_whatsapp_qr_config(conn: &Connection, tenant_id: &str, fallback: &crate::config::WhatsappQrConfig) -> (crate::config::WhatsappQrConfig, bool) {
    let (mut cfg, mut allow_self) = (fallback.clone(), true);
    if let Ok(Some(saved)) = get_channel_config(conn, tenant_id, "whatsapp_qr") {
        if let Some(v) = saved["enabled"].as_bool() { cfg.enabled = v; }
        if tenant_id == DEFAULT_TENANT {
            if let Some(v) = opt_trimmed_url(&saved, "sidecar_url") { cfg.sidecar_url = v; }
            set_opt_str(&mut cfg.shared_secret, &saved, "shared_secret");
        }
        if let Some(v) = saved["allow_self"].as_bool() { allow_self = v; }
    }
    (cfg, allow_self)
}

pub fn resolve_email_config(conn: &Connection, tenant_id: &str) -> crate::channels::email::EmailConfig {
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

pub fn record_pending_linq_sender(conn: &Connection, tenant_id: &str, sender: &str, chat_id: Option<&str>, preview: &str) -> rusqlite::Result<()> {
    let mut saved = load_channel_config_obj(conn, tenant_id, "linq")?;
    let mut list = parse_pending_senders(&saved);
    let key = sender.trim().to_ascii_lowercase();
    list.retain(|p| p.sender.trim().to_ascii_lowercase() != key);
    list.insert(0, PendingSender { sender: sender.trim().into(), chat_id: chat_id.map(str::to_string), preview: preview.into(), seen_at: now_ms() });
    list.truncate(10);
    saved["pending_senders"] = json!(list);
    upsert_channel_config(conn, tenant_id, "linq", &saved)
}

pub fn resolve_pending_linq_sender(conn: &Connection, tenant_id: &str, fallback: &LinqConfig, sender: &str, approve: bool) -> rusqlite::Result<Vec<String>> {
    let (resolved, mut pending) = resolve_linq_config(conn, tenant_id, fallback);
    let mut saved = load_channel_config_obj(conn, tenant_id, "linq")?;
    let trimmed = sender.trim();
    pending.retain(|p| !p.sender.trim().eq_ignore_ascii_case(trimmed));
    let mut allowed = resolved.allowed_senders;
    if approve && !trimmed.is_empty() && !allowed.iter().any(|a| a.trim().eq_ignore_ascii_case(trimmed)) { allowed.push(trimmed.into()); }
    saved["allowed_senders"] = json!(allowed);
    saved["pending_senders"] = json!(pending);
    upsert_channel_config(conn, tenant_id, "linq", &saved)?;
    Ok(allowed)
}

sql_row!(map_thread, THREAD_COLS, ThreadRow, |r, i|
    id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, waiting_for, last_turn_id,
    last_event_seq, pending_rest, updated_at, last_context_tokens => r.get(i).ok().flatten(),
    last_owner_at => r.get(i).unwrap_or_else(|_| r.get("updated_at").unwrap_or(0)),
);

pub fn list_threads_for_tenant(conn: &Connection, tenant_id: &str, limit: usize) -> rusqlite::Result<Vec<ThreadRow>> {
    let mut stmt = cached_sql!(
        conn,
        "SELECT {THREAD_COLS} FROM threads WHERE tenant_id=?1 AND peer_id != 'system' ORDER BY last_owner_at DESC, id DESC LIMIT ?2"
    )?;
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
    cached_sql!(conn, "SELECT {THREAD_COLS} FROM threads WHERE id=?1")?.query_row([thread_id], map_thread).optional()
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

#[derive(Serialize)]
pub(crate) struct QuotedMessage {
    pub thread_id: String,
    pub message_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_id: Option<String>,
    #[serde(skip)]
    pub snippet: String,
    #[serde(skip)]
    pub(crate) unique_outbound: bool,
}

pub(crate) fn quoted_message(
    conn: &Connection, tenant: &str, channel: &str, account: &str, peer: &str, external: &str,
) -> rusqlite::Result<Option<QuotedMessage>> {
    // Each multipart receipt points to the same canonical message. Only legacy rows
    // without a durable association may fall back to the message's own external ID.
    conn.query_row(
        "SELECT m.thread_id, substr(m.body, 1, 240), m.id, m.direction='out' AND count(*) OVER ()=1,
           COALESCE(m.turn_id, CASE m.direction WHEN 'in' THEN (
             SELECT i.turn_id FROM inbound_requests i WHERE i.tenant_id=m.tenant_id AND i.thread_id=m.thread_id
               AND i.channel_id=?2 AND i.local_message_id=m.id AND i.provider_account=?3 AND i.peer_id=?4)
           ELSE (
             SELECT i.turn_id FROM outbox o JOIN inbound_requests i ON i.id=o.result_ref
             WHERE o.message_id=m.id AND o.tenant_id=m.tenant_id AND i.tenant_id=m.tenant_id AND i.thread_id=m.thread_id
               AND o.thread_id=m.thread_id AND o.channel_id=?2 AND o.provider_account=?3 AND o.peer_id=?4 LIMIT 1)
           END)
         FROM messages m
         JOIN threads t ON t.id=m.thread_id AND t.tenant_id=m.tenant_id
         WHERE m.tenant_id=?1 AND m.channel_id=?2 AND (
           (m.direction='out' AND EXISTS (
             SELECT 1 FROM outbox o WHERE o.tenant_id=?1 AND o.channel_id=?2 AND o.thread_id=t.id
               AND o.provider_account=?3 AND o.peer_id=?4 AND o.provider_receipt=?5
               AND (o.message_id=m.id OR (o.message_id IS NULL AND m.external_msg_id=?5))))
           OR (m.direction='in' AND m.external_msg_id=?5 AND EXISTS (
             SELECT 1 FROM inbound_requests i WHERE i.tenant_id=?1 AND i.channel_id=?2
               AND i.local_message_id=m.id AND i.provider_account=?3 AND i.peer_id=?4))
           OR (?3='' AND t.peer_id=?4 AND m.external_msg_id=?5
               AND NOT EXISTS (SELECT 1 FROM outbox WHERE message_id=m.id)
               AND NOT EXISTS (SELECT 1 FROM inbound_requests WHERE local_message_id=m.id)))
         ORDER BY m.created_at DESC, m.rowid DESC LIMIT 1",
        params![tenant, channel, account, peer, external],
        |r| Ok(QuotedMessage {
            thread_id: r.get(0)?, snippet: r.get(1)?, message_id: r.get(2)?, unique_outbound: r.get(3)?,
            turn_id: r.get::<_, Option<String>>(4)?.filter(|id| !id.trim().is_empty()),
        }),
    ).optional()
}

pub(crate) fn quoted_approval(
    conn: &Connection, tenant: &str, msg: &crate::channels::InboundMessage, external: &str, link: Option<&str>,
    outbox_id: Option<&str>,
) -> rusqlite::Result<Option<PendingDecisionRow>> {
    let quote = quoted_message(conn, tenant, &msg.channel_id, &msg.provider_account, &msg.peer_id, external)?;
    let Some(m) = quote.filter(|m| m.unique_outbound) else { return Ok(None) };
    // Check receipt uniqueness before filtering its category or decision status.
    conn.query_row(&format!(
        "WITH receipt AS (
             SELECT * FROM outbox WHERE tenant_id=?1 AND channel_id=?2
               AND provider_account=?3 AND peer_id=?4 AND provider_receipt=?5 AND provider_receipt!='')
         SELECT {PENDING_DECISION_COLS}, count(*) FROM receipt o
         JOIN pending_decisions pd ON pd.tenant_id=o.tenant_id AND pd.thread_id=o.thread_id
           AND pd.request_id IS o.result_ref
           AND ((pd.expected_revision IS NOT NULL
                 AND o.dedupe_key='approval_r:' || pd.tenant_id || ':' || pd.expected_revision || ':' || pd.decision_id)
                OR (pd.expected_revision IS NULL
                    AND o.dedupe_key='approval:' || pd.tenant_id || ':' || pd.decision_id))
         WHERE (SELECT count(*) FROM receipt)=1 AND o.message_id=?6 AND o.thread_id=?7
           AND o.category='approval' AND o.delivery_state IN ('accepted','delivered')
           AND (o.destination_link_id IS NULL OR o.destination_link_id=?8)
           AND (?9 IS NULL OR (o.id=?9 AND o.destination_link_id=?8
                AND (pd.turn_id IS NULL OR ?10 IS NULL OR pd.turn_id=?10)))
           AND pd.kind='approval' AND pd.status='pending' AND trim(pd.decision_id) NOT IN ('','pending')
           AND (o.result_ref IS NULL OR EXISTS (
             SELECT 1 FROM inbound_requests i WHERE i.id=o.result_ref AND i.tenant_id=o.tenant_id
               AND i.thread_id=o.thread_id AND i.kageha_session_id=pd.kageha_session_id
               AND i.admission_state='waiting' AND i.waiting_id=pd.decision_id AND i.waiting_for='approval:' || pd.decision_id))
         HAVING count(*)=1"),
        params![tenant, msg.channel_id, msg.provider_account, msg.peer_id, external, m.message_id, m.thread_id, link, outbox_id, m.turn_id],
        map_pending_decision,
    ).optional()
}

#[cfg(test)]
pub fn find_thread_by_external_msg(
    conn: &Connection, tenant: &str, channel: &str, account: &str, peer: &str, external: &str,
) -> rusqlite::Result<Option<ThreadRow>> {
    match quoted_message(conn, tenant, channel, account, peer, external)? {
        Some(m) => get_thread(conn, &m.thread_id),
        None => Ok(None),
    }
}

#[cfg(test)]
pub fn find_quoted_message_snippet(
    conn: &Connection, tenant: &str, thread: &str, channel: &str, account: &str, peer: &str, external: &str,
) -> Option<String> {
    let m = quoted_message(conn, tenant, channel, account, peer, external).ok()??;
    (m.thread_id == thread && !m.snippet.trim().is_empty()).then(|| m.snippet.trim().to_string())
}

pub fn email_reply_id(conn: &Connection, row: &OutboxRow) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT m.external_msg_id FROM messages m LEFT JOIN inbound_requests i ON i.local_message_id=m.id
         WHERE m.tenant_id=?1 AND m.thread_id=?2 AND m.channel_id='email' AND m.direction='in'
           AND m.external_msg_id IS NOT NULL AND (i.id IS NULL OR (i.peer_id=?3 AND i.provider_account=?4))
         ORDER BY m.created_at DESC, m.rowid DESC LIMIT 1",
        params![row.tenant_id, row.thread_id, row.peer_id, row.provider_account], |r| r.get(0),
    ).optional()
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

sql_row!(pub map_outbox, OUTBOX_SELECT_COLS, OutboxRow, |r, i|
    id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json, status,
    suppression_reason, attempts, next_attempt_at, created_at,
    result_ref => r.get(i).ok().flatten(), part_index => r.get(i).unwrap_or(0),
    provider_request_key => r.get(i).ok().flatten(), provider_receipt => r.get(i).ok().flatten(),
    delivery_state => r.get(i).unwrap_or_else(|_| default_delivery_state()),
    sent_at => r.get(i).ok().flatten(), confirmed_at => r.get(i).ok().flatten(),
    source_due_at => r.get(i).ok().flatten(), notification_created_at => r.get(i).ok().flatten(),
    destination_link_id => r.get(i).ok().flatten(), provider_account => r.get(i).unwrap_or_default(),
    responsibility_id, responsibility_revision, expires_at,
    fence => r.get(i).unwrap_or(1),
);

sql_row!(map_inbound_request, INBOUND_REQUEST_COLS, InboundRequestRow, |r, i|
    id, tenant_id, channel_id, provider_account, peer_id, provider_event_id, provider_message_id,
    local_message_id, client_request_id, thread_id, kageha_session_id, turn_id, raw_text, media_json,
    reply_to_external_id, payload_json, admission_state, waiting_for, waiting_id, last_event_seq,
    lease_owner, lease_generation, lease_expires_at, next_check_at, attempts, result_status,
    result_summary, error_detail, received_at, created_at, updated_at,
    sender_id => r.get(i).unwrap_or_default(),
    conversation_kind => r.get(i).unwrap_or_else(|_| default_conversation_kind()),
    origin_link_id => r.get(i).ok().flatten(), reply_target_json => r.get(i).ok().flatten(),
    reasoning_effort => r.get(i).ok().flatten(),
);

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

#[allow(clippy::too_many_arguments)]
pub fn record_inbound_request(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str,
    provider_event_id: Option<&str>, raw_text: &str, media: &[Value], reply_to_external_id: Option<&str>, received_at: i64,
) -> rusqlite::Result<IntakeOutcome> {
    record_inbound_request_with_thread(conn, tenant_id, channel_id, provider_account, peer_id, "", "private", provider_event_id, None, raw_text, media, reply_to_external_id, received_at, None, None)
}

pub(crate) fn find_inbound_by_event(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str, provider_event_id: &str,
) -> rusqlite::Result<Option<InboundRequestRow>> {
    cached_sql!(conn, "SELECT {INBOUND_REQUEST_COLS} FROM inbound_requests WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4 AND provider_event_id=?5")?
        .query_row(params![tenant_id, channel_id, provider_account, peer_id, provider_event_id], map_inbound_request).optional()
}

#[allow(clippy::too_many_arguments)]
pub fn record_inbound_request_with_meta(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str,
    sender_id: &str, conversation_kind: &str, provider_event_id: Option<&str>, provider_message_id: Option<&str>,
    raw_text: &str, media: &[Value], reply_to_external_id: Option<&str>, received_at: i64,
) -> rusqlite::Result<IntakeOutcome> {
    record_inbound_request_with_thread(conn, tenant_id, channel_id, provider_account, peer_id, sender_id, conversation_kind, provider_event_id, provider_message_id, raw_text, media, reply_to_external_id, received_at, None, None)
}

#[allow(clippy::too_many_arguments)]
pub fn record_inbound_request_with_thread(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str,
    sender_id: &str, conversation_kind: &str, provider_event_id: Option<&str>, provider_message_id: Option<&str>,
    raw_text: &str, media: &[Value], reply_to_external_id: Option<&str>, received_at: i64,
    thread_binding: Option<(&str, &str)>, reasoning_effort: Option<&str>,
) -> rusqlite::Result<IntakeOutcome> {
    let clean_event = provider_event_id.map(str::trim).filter(|s| !s.is_empty());
    let conv_kind = if conversation_kind.trim().is_empty() { "private" } else { conversation_kind.trim() };
    let clean_effort = reasoning_effort.map(str::trim).filter(|s| !s.is_empty());
    let lookup_dup = || -> rusqlite::Result<Option<InboundRequestRow>> {
        match clean_event {
            Some(ev) => find_inbound_by_event(conn, tenant_id, channel_id, provider_account, peer_id, ev),
            None => Ok(None),
        }
    };
    if let Some(row) = lookup_dup()? { return Ok(IntakeOutcome::Duplicate(row)); }
    let (id, client_request_id, stored_text) = (format!("req_{}", uuid::Uuid::new_v4().simple()), format!("personal-{}", uuid::Uuid::new_v4().simple()), redact_otp_for_storage(raw_text));
    let media_json = serde_json::to_string(media).unwrap_or_else(|_| "[]".into());
    let (bound_tid, bound_sid) = thread_binding.unzip();
    let now = now_ms();
    let inserted = conn.execute(
        "INSERT OR IGNORE INTO inbound_requests(
            id, tenant_id, channel_id, provider_account, peer_id, provider_event_id,
            client_request_id, thread_id, kageha_session_id, raw_text, media_json, reply_to_external_id,
            admission_state, next_check_at, received_at, created_at, updated_at,
            sender_id, conversation_kind, provider_message_id, reasoning_effort
         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'received',?13,?14,?15,?16,?17,?18,?19,?20)",
        params![id, tenant_id, channel_id, provider_account, peer_id, clean_event, client_request_id, bound_tid, bound_sid, stored_text, media_json, reply_to_external_id, now, received_at, now, now, sender_id, conv_kind, provider_message_id, clean_effort],
    )?;
    if inserted == 0 { if let Some(row) = lookup_dup()? { return Ok(IntakeOutcome::Duplicate(row)); } }
    Ok(IntakeOutcome::Created(get_inbound_request(conn, &id)?.expect("inserted inbound_request")))
}

pub fn get_inbound_request(conn: &Connection, id: &str) -> rusqlite::Result<Option<InboundRequestRow>> {
    cached_sql!(conn, "SELECT {INBOUND_REQUEST_COLS} FROM inbound_requests WHERE id=?1")?
        .query_row([id], map_inbound_request)
        .optional()
}

pub fn claim_inbound_request_lease(
    conn: &Connection, id: &str, lease_owner: &str, lease_ttl_ms: i64, now: i64,
) -> rusqlite::Result<Option<InboundRequestRow>> {
    let changed = conn
        .prepare_cached(
            "UPDATE inbound_requests
             SET lease_owner=?1, lease_generation=lease_generation+1, lease_expires_at=?2, updated_at=?3
             WHERE id=?4 AND (lease_expires_at <= ?3 OR lease_owner IS NULL)
               AND (admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')
                    OR (admission_state='interrupted' AND result_summary IS NULL))",
        )?
        .execute(params![lease_owner, now + lease_ttl_ms, now, id])?;
    if changed == 0 { return Ok(None); }
    get_inbound_request(conn, id)
}

pub fn claim_due_inbound_requests(
    conn: &Connection, lease_owner: &str, lease_ttl_ms: i64, limit: usize, now: i64,
) -> rusqlite::Result<Vec<InboundRequestRow>> {
    let ids: Vec<String> = {
        let mut stmt = conn.prepare_cached(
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
        let rows = stmt.query_map(params![now, limit.max(1) as i64], |r| r.get(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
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
               AND id=COALESCE((SELECT request_id FROM pending_decisions WHERE tenant_id=?1
                   AND thread_id=?2 AND kind=?6 AND decision_id=?3 AND status='pending'), id)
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
        conn.query_row(
            "SELECT min(id) FROM inbound_requests
             WHERE tenant_id=?1 AND thread_id=?2 AND admission_state='waiting'
               AND waiting_for LIKE ?3 HAVING count(*)=1",
            params![tenant_id, thread_id, pattern],
            |r| r.get(0),
        ).optional()?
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

pub fn resume_decision(
    tx: &rusqlite::Transaction<'_>, thread: &ThreadRow, kind: &str, decision_id: Option<&str>,
    status: &str, target: Option<(&crate::channels::InboundMessage, Option<&str>)>,
) -> rusqlite::Result<(Option<String>, bool)> {
    let now = now_ms();
    let tenant = &thread.tenant_id;
    let rid = wake_waiting_inbound_request(tx, tenant, &thread.id, kind, decision_id, now)?;
    if let Some(id) = decision_id {
        resolve_pending_decision(tx, tenant, &thread.kageha_session_id, kind, id, status)?;
    } else if let Some(id) = &rid {
        tx.execute(
            "UPDATE pending_decisions SET status=?1, updated_at=?2
             WHERE tenant_id=?3 AND request_id=?4 AND kind=?5 AND status='pending'",
            params![status, now, tenant, id, kind],
        )?;
    }
    let legacy = !thread_has_inbound_requests(tx, tenant, &thread.id)?;
    if rid.is_some() || (legacy && thread.state == "waiting") {
        update_thread_state(tx, &thread.id, "working", None, thread.last_turn_id.as_deref())?;
    }
    if let (Some(id), Some((msg, link))) = (&rid, target) {
        set_inbound_reply_target(tx, tenant, id, &msg.channel_id, &msg.provider_account, &msg.peer_id, link, now)?;
    }
    touch_thread_owner(tx, tenant, &thread.id, now)?;
    Ok((rid, legacy))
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
    Ok(conn.query_row("SELECT 1 FROM kv_state WHERE ns='handoff_burn' AND k=?1 AND val_text='completed' LIMIT 1", [token_hash], |_| Ok(true)).optional()?.unwrap_or(false))
}

/// Atomically claims in-progress handback ownership; stale claims (>30s) can be reclaimed, `'completed'` stays burned.
pub fn claim_handoff_completion(conn: &Connection, tenant_id: &str, token_hash: &str) -> rusqlite::Result<bool> {
    let now = now_ms();
    if conn.execute("INSERT OR IGNORE INTO kv_state(tenant_id, ns, k, val_text, updated_at) VALUES (?1, 'handoff_burn', ?2, 'claiming', ?3)", params![tenant_id, token_hash, now])? == 1 {
        return Ok(true);
    }
    Ok(conn.execute("UPDATE kv_state SET updated_at=?1 WHERE tenant_id=?2 AND ns='handoff_burn' AND k=?3 AND val_text='claiming' AND updated_at <= ?4", params![now, tenant_id, token_hash, now - 30_000])? == 1)
}

pub fn complete_handoff_burn(conn: &Connection, token_hash: &str) -> rusqlite::Result<()> {
    conn.execute("UPDATE kv_state SET val_text='completed', updated_at=?1 WHERE ns='handoff_burn' AND k=?2", params![now_ms(), token_hash])?;
    Ok(())
}

pub fn unburn_handoff_token(conn: &Connection, token_hash: &str) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM kv_state WHERE ns='handoff_burn' AND k=?1 AND val_text='claiming'", [token_hash])?;
    Ok(())
}

pub fn release_inbound_request_lease(conn: &Connection, id: &str, lease_generation: i64, next_check_at: i64) -> rusqlite::Result<bool> {
    Ok(conn.execute("UPDATE inbound_requests SET lease_owner=NULL, lease_expires_at=0, next_check_at=?1, updated_at=?2 WHERE id=?3 AND lease_generation=?4", params![next_check_at, now_ms(), id, lease_generation])? == 1)
}

pub fn recover_expired_inbound_leases(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE inbound_requests SET lease_owner=NULL, lease_expires_at=0, next_check_at=?1, updated_at=?1
         WHERE (admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')
                OR (admission_state = 'interrupted' AND result_summary IS NULL))
           AND (lease_expires_at > 0 OR admission_state IN ('waiting','interrupted'))",
        [now],
    )
}

pub fn get_channel_cursor(conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str) -> rusqlite::Result<Option<i64>> {
    conn.query_row("SELECT val_int FROM kv_state WHERE tenant_id=?1 AND ns='cursor' AND k=?2", params![tenant_id, format!("{channel_id}:{provider_account}")], |r| r.get(0)).optional()
}

pub fn set_channel_cursor(conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, cursor_value: i64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO kv_state(tenant_id, ns, k, val_int, updated_at) VALUES (?1, 'cursor', ?2, ?3, ?4)
         ON CONFLICT(tenant_id, ns, k) DO UPDATE SET val_int=MAX(kv_state.val_int, excluded.val_int), updated_at=excluded.updated_at",
        params![tenant_id, format!("{channel_id}:{provider_account}"), cursor_value, now_ms()],
    )?;
    Ok(())
}

pub const MORNING_BRIEF_KV_NS: &str = "morning_brief";
pub fn morning_brief_kv_key(tenant_id: &str) -> String { format!("morning_brief:latest:{tenant_id}") }

pub fn get_morning_brief_snapshot(conn: &Connection, tenant_id: &str) -> rusqlite::Result<Option<Value>> {
    let raw: Option<String> = conn.query_row(
        "SELECT val_text FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3",
        params![tenant_id, MORNING_BRIEF_KV_NS, morning_brief_kv_key(tenant_id)], |r| r.get(0),
    ).optional()?;
    Ok(raw.and_then(|s| serde_json::from_str::<Value>(&s).ok()).filter(Value::is_object))
}

fn morning_brief_order_key(s: &Value) -> (&str, i64, i64) {
    (s["date_local"].as_str().unwrap_or(""), s["due_at"].as_i64().unwrap_or(0), s["created_at"].as_i64().unwrap_or(0))
}

pub fn upsert_morning_brief_snapshot(conn: &Connection, tenant_id: &str, snapshot: &Value, now: i64) -> rusqlite::Result<bool> {
    if get_morning_brief_snapshot(conn, tenant_id)?.is_some_and(|ex| morning_brief_order_key(snapshot) < morning_brief_order_key(&ex)) {
        return Ok(false);
    }
    let text = serde_json::to_string(snapshot).unwrap_or_else(|_| "{}".into());
    conn.execute(
        "INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at) VALUES (?1, ?2, ?3, ?4, 0, 0, ?5)
         ON CONFLICT(tenant_id, ns, k) DO UPDATE SET val_text=excluded.val_text, updated_at=excluded.updated_at",
        params![tenant_id, MORNING_BRIEF_KV_NS, morning_brief_kv_key(tenant_id), text, now],
    )?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_pending_decision(
    conn: &Connection, tenant_id: &str, request_id: Option<&str>, thread_id: &str, kageha_session_id: &str,
    turn_id: Option<&str>, kind: &str, decision_id: &str, detail: &str, expires_at: Option<i64>,
    expected_revision: Option<i64>, meta_json: Option<&str>,
) -> rusqlite::Result<String> {
    let (id, now) = (format!("dec_{}", uuid::Uuid::new_v4().simple()), now_ms());
    let meta = meta_json.filter(|s| !s.trim().is_empty()).unwrap_or("{}");
    conn.execute(
        "INSERT INTO pending_decisions(id, tenant_id, request_id, thread_id, kageha_session_id, turn_id,
            kind, decision_id, detail, status, expected_revision, meta_json, expires_at, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'pending', ?10, ?11, ?12, ?13, ?14)
         ON CONFLICT(tenant_id, kageha_session_id, kind, decision_id) DO UPDATE SET
            request_id=COALESCE(excluded.request_id, pending_decisions.request_id),
            turn_id=COALESCE(excluded.turn_id, pending_decisions.turn_id),
            detail=excluded.detail, status='pending',
            expected_revision=COALESCE(excluded.expected_revision, pending_decisions.expected_revision),
            meta_json=CASE WHEN excluded.meta_json != '{}' THEN excluded.meta_json ELSE pending_decisions.meta_json END,
            expires_at=COALESCE(excluded.expires_at, pending_decisions.expires_at), updated_at=excluded.updated_at
         WHERE pending_decisions.status NOT IN ('approved', 'denied')
           AND ((pending_decisions.expected_revision IS NULL AND (pending_decisions.status != 'stale' OR excluded.expected_revision IS NOT NULL))
             OR (pending_decisions.expected_revision IS NOT NULL AND excluded.expected_revision IS NOT NULL
                 AND (excluded.expected_revision > pending_decisions.expected_revision
                   OR (excluded.expected_revision = pending_decisions.expected_revision AND pending_decisions.status = 'pending'))))",
        params![id, tenant_id, request_id, thread_id, kageha_session_id, turn_id, kind, decision_id, detail, expected_revision, meta, expires_at, now, now],
    )?;
    Ok(id)
}

pub fn get_pending_decision_by_id(conn: &Connection, tenant_id: &str, kind: &str, decision_id: &str) -> rusqlite::Result<Option<PendingDecisionRow>> {
    conn.query_row(
        &format!("SELECT {PENDING_DECISION_COLS} FROM pending_decisions pd WHERE pd.tenant_id=?1 AND pd.kind=?2 AND pd.decision_id=?3
                  ORDER BY CASE pd.status WHEN 'pending' THEN 0 ELSE 1 END, pd.updated_at DESC LIMIT 1"),
        params![tenant_id, kind, decision_id], map_pending_decision,
    ).optional()
}

pub fn list_pending_decisions(conn: &Connection, tenant_id: &str, kind_filter: Option<&str>) -> rusqlite::Result<Vec<PendingDecisionRow>> {
    list_pending_decisions_for_peer(conn, tenant_id, "desk", "owner", kind_filter)
}

const PENDING_DECISION_COLS: &str = "pd.id, pd.tenant_id, pd.request_id, pd.thread_id, pd.kageha_session_id, pd.turn_id, pd.kind, pd.decision_id, pd.detail, pd.status, pd.expected_revision, pd.meta_json, pd.expires_at, pd.created_at, pd.updated_at";

fn map_pending_decision(r: &rusqlite::Row<'_>) -> rusqlite::Result<PendingDecisionRow> {
    Ok(PendingDecisionRow {
        id: r.get(0)?, tenant_id: r.get(1)?, request_id: r.get(2)?, thread_id: r.get(3)?,
        kageha_session_id: r.get(4)?, turn_id: r.get(5)?, kind: r.get(6)?, decision_id: r.get(7)?,
        detail: r.get(8)?, status: r.get(9)?, expected_revision: r.get(10).ok().flatten(),
        meta_json: r.get::<_, Option<String>>(11).ok().flatten().unwrap_or_else(|| "{}".into()),
        expires_at: r.get(12)?, created_at: r.get(13)?, updated_at: r.get(14)?,
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct DeskMessageCursor { pub created_at: i64, pub id: String }

#[derive(Debug, Clone, Serialize)]
pub struct DeskMessagesPage { pub messages: Vec<Value>, pub has_more: bool, pub next_before: Option<DeskMessageCursor> }

pub fn query_desk_messages(
    conn: &Connection, tenant_id: &str, thread_id: Option<&str>, before_ts: Option<i64>, before_id: Option<&str>, limit: usize,
) -> rusqlite::Result<DeskMessagesPage> {
    let clamped = limit.clamp(1, 100);
    let clean_tid = thread_id.map(str::trim).filter(|s| !s.is_empty());
    let clean_bid = before_id.map(str::trim).filter(|s| !s.is_empty());
    let mut stmt = conn.prepare_cached(
        "WITH page AS (
             SELECT id, thread_id, channel_id, direction, body, media_json, created_at, turn_id FROM messages
             WHERE tenant_id = ?1 AND (?2 IS NULL OR thread_id = ?2)
               AND (?3 IS NULL OR created_at < ?3 OR (created_at = ?3 AND ?4 IS NOT NULL AND id < ?4))
             ORDER BY created_at DESC, id DESC LIMIT ?5
         )
         SELECT p.id, p.thread_id, p.channel_id, p.direction, p.body, p.media_json, p.created_at,
                CASE ir_msg.admission_state WHEN 'steered_queued' THEN 'queued' WHEN 'steered_applied' THEN 'applied' WHEN 'steer_uncertain' THEN 'unconfirmed' ELSE NULL END,
                o.delivery_state, o.provider_receipt, o.channel_id,
                CASE WHEN ir_msg.conversation_kind IN ('owner_forwarded', 'unverified') THEN ir_msg.conversation_kind ELSE NULL END,
                (SELECT ir.result_status FROM inbound_requests ir
                 WHERE ir.tenant_id = ?1 AND p.direction = 'out' AND p.turn_id IS NOT NULL AND ir.thread_id = p.thread_id AND ir.turn_id = p.turn_id
                 ORDER BY ir.created_at DESC LIMIT 1),
                (SELECT 1 FROM inbound_requests ir
                 WHERE ir.tenant_id = ?1 AND p.direction = 'out' AND p.turn_id IS NOT NULL AND ir.thread_id = p.thread_id AND ir.turn_id = p.turn_id
                   AND ir.result_status = 'verified' AND ir.conversation_kind = 'private' AND trim(ir.raw_text) != '' LIMIT 1)
         FROM page p
         LEFT JOIN inbound_requests ir_msg ON ir_msg.id = (
             SELECT ir2.id FROM inbound_requests ir2 WHERE ir2.tenant_id = ?1 AND ir2.local_message_id = p.id
             ORDER BY ir2.created_at DESC LIMIT 1
         )
         LEFT JOIN outbox o ON o.id = (
             SELECT o2.id FROM outbox o2 WHERE o2.tenant_id = ?1 AND o2.message_id = p.id
             ORDER BY CASE o2.delivery_state WHEN 'failed' THEN 1 WHEN 'unconfirmed' THEN 2 WHEN 'held' THEN 3
                 WHEN 'cancelled' THEN 4 WHEN 'suppressed' THEN 4 WHEN 'queued' THEN 5 WHEN 'sending' THEN 5 WHEN 'accepted' THEN 6 WHEN 'delivered' THEN 7 ELSE 8 END ASC,
               o2.part_index DESC, o2.created_at DESC LIMIT 1
         ) ORDER BY p.created_at DESC, p.id DESC",
    )?;
    let mut rows: Vec<Value> = stmt.query_map(params![tenant_id, clean_tid, before_ts, clean_bid, (clamped + 1) as i64], |r| {
        let media_raw = r.get::<_, String>(5).unwrap_or_else(|_| "[]".into());
        let media = if media_raw == "[]" { Value::Array(Vec::new()) } else { serde_json::from_str(&media_raw).unwrap_or_else(|_| json!([])) };
        let mut obj = json!({
            "id": r.get::<_, String>(0)?, "thread_id": r.get::<_, String>(1)?, "channel_id": r.get::<_, String>(2)?,
            "direction": r.get::<_, String>(3)?, "body": r.get::<_, String>(4)?,
            "media": media, "created_at": r.get::<_, i64>(6)?,
        });
        for (idx, key) in [(7, "steering_state"), (8, "delivery_state"), (9, "provider_receipt"), (10, "delivery_channel"), (11, "provenance"), (12, "turn_result_status")] {
            if let Some(v) = r.get::<_, Option<String>>(idx)? { obj[key] = json!(v); }
        }
        if r.get::<_, Option<i64>>(13)?.is_some() { obj["can_think_harder"] = json!(true); }
        Ok(obj)
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = rows.len() > clamped;
    if has_more { rows.truncate(clamped); }
    let next_before = has_more.then(|| rows.last().and_then(|m| Some(DeskMessageCursor {
        created_at: m["created_at"].as_i64()?, id: m["id"].as_str()?.to_string(),
    }))).flatten();
    Ok(DeskMessagesPage { messages: rows, has_more, next_before })
}

/// Resolves an authoritative originating owner prompt for "Think harder" replay ONLY when
/// `message_id` is an outbound reply bound to a `verified` completed turn whose originating
/// request had `conversation_kind = 'private'` (strictly excluding forwarded/untrusted/failed turns).
pub fn resolve_verified_replay_origin(conn: &Connection, tenant_id: &str, message_id: &str) -> rusqlite::Result<Option<(String, String, String)>> {
    conn.query_row(
        "SELECT m.thread_id, t.kageha_session_id, ir.raw_text FROM messages m
         JOIN threads t ON t.tenant_id = m.tenant_id AND t.id = m.thread_id
         JOIN inbound_requests ir ON ir.tenant_id = m.tenant_id AND ir.thread_id = m.thread_id AND ir.turn_id = m.turn_id
         WHERE m.tenant_id = ?1 AND m.id = ?2 AND m.direction = 'out' AND m.turn_id IS NOT NULL
           AND ir.result_status = 'verified' AND ir.conversation_kind = 'private'
           AND trim(ir.raw_text) != '' AND trim(t.kageha_session_id) != ''
         ORDER BY ir.created_at DESC LIMIT 1",
        params![tenant_id, message_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).optional()
}

/// Lists pending decisions visible to the requesting sender.
/// Authenticated Owner Desk sessions see all tenant decisions; external channels are strictly
/// scoped to their own `(channel_id, peer_id)` threads until verified cross-channel owner links exist.
pub fn list_pending_decisions_for_peer(
    conn: &Connection, tenant_id: &str, channel_id: &str, peer_id: &str, kind_filter: Option<&str>,
) -> rusqlite::Result<Vec<PendingDecisionRow>> {
    let mut stmt = cached_sql!(
        conn,
        "SELECT {PENDING_DECISION_COLS} FROM pending_decisions pd
         WHERE pd.tenant_id=?1 AND pd.status='pending' AND (?4 IS NULL OR pd.kind=?4)
           AND (?2='desk' OR EXISTS (SELECT 1 FROM threads t WHERE t.id=pd.thread_id AND t.tenant_id=pd.tenant_id AND t.channel_id=?2 AND t.peer_id=?3))
         ORDER BY pd.updated_at DESC"
    )?;
    let rows = stmt.query_map(params![tenant_id, channel_id, peer_id, kind_filter], map_pending_decision)?.collect();
    rows
}

pub fn resolve_pending_decision(
    conn: &Connection, tenant_id: &str, kageha_session_id: &str, kind: &str, decision_id: &str, new_status: &str,
) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE pending_decisions SET status=?1, updated_at=?2
         WHERE tenant_id=?3 AND kageha_session_id=?4 AND kind=?5 AND decision_id=?6 AND status='pending'",
        params![new_status, now_ms(), tenant_id, kageha_session_id, kind, decision_id],
    )
}

/// Resolves a pending decision only when its stored `expected_revision` matches `expected_revision`
/// (using SQLite `IS` so `None` matches `NULL`), preventing recovery from resolving a newer revision.
pub fn resolve_pending_decision_if_revision(
    conn: &Connection, tenant_id: &str, thread_id: &str, kind: Option<&str>, decision_id: &str,
    expected_revision: Option<i64>, new_status: &str,
) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE pending_decisions SET status=?1, updated_at=?2
         WHERE tenant_id=?3 AND thread_id=?4 AND decision_id=?5 AND (?6 IS NULL OR kind=?6)
           AND status='pending' AND expected_revision IS ?7",
        params![new_status, now_ms(), tenant_id, thread_id, decision_id, kind, expected_revision],
    )
}

/// Marks a pending decision `stale` only when its stored `expected_revision` matches
/// `expected_revision` (using SQLite `IS` so `None` matches `NULL`).
pub fn mark_pending_decision_stale(
    conn: &Connection, tenant_id: &str, kageha_session_id: &str, kind: &str, decision_id: &str, expected_revision: Option<i64>,
) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE pending_decisions SET status='stale', updated_at=?1
         WHERE tenant_id=?2 AND kageha_session_id=?3 AND kind=?4 AND decision_id=?5
           AND status='pending' AND expected_revision IS ?6",
        params![now_ms(), tenant_id, kageha_session_id, kind, decision_id, expected_revision],
    )
}

sql_row!(map_verified_link, VERIFIED_LINK_COLS, VerifiedChannelLink, |r, i|
    id, tenant_id, owner_id, channel_id, provider_account, peer_id, display_label,
    status, verified_at, revoked_at, expires_at, updated_at, sender_id => r.get(i).unwrap_or_default(),
);

pub fn list_verified_links(conn: &Connection, tenant_id: &str) -> rusqlite::Result<Vec<VerifiedChannelLink>> {
    let mut stmt = cached_sql!(conn, "SELECT {VERIFIED_LINK_COLS} FROM verified_channel_links WHERE tenant_id=?1 ORDER BY updated_at DESC")?;
    let rows = stmt.query_map([tenant_id], map_verified_link)?.collect();
    rows
}

pub fn find_active_verified_link(
    conn: &Connection, channel_id: &str, provider_account: &str, peer_id: &str, now: i64,
) -> rusqlite::Result<Option<VerifiedChannelLink>> {
    cached_sql!(
        conn,
        "SELECT {VERIFIED_LINK_COLS} FROM verified_channel_links
         WHERE channel_id=?1 AND provider_account=?2 AND peer_id=?3 AND status='active' AND (expires_at IS NULL OR expires_at > ?4) LIMIT 1"
    )?
    .query_row(params![channel_id, provider_account, peer_id, now], map_verified_link)
    .optional()
}

pub fn is_verified_link_active_by_id(conn: &Connection, tenant_id: &str, link_id: &str, now: i64) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM verified_channel_links WHERE id=?1 AND tenant_id=?2 AND status='active' AND (expires_at IS NULL OR expires_at > ?3))",
    )?
    .query_row(params![link_id, tenant_id, now], |r| r.get(0))
}

pub fn retire_expired_verified_links(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    conn.execute("UPDATE verified_channel_links SET status='expired', updated_at=?1 WHERE status='active' AND expires_at IS NOT NULL AND expires_at <= ?1", params![now])
}

/// Returns true if this `(tenant_id, channel_id, provider_account, peer_id)` previously had a verified link
/// that is now revoked or expired (and has no currently active replacement link).
pub fn is_channel_peer_revoked_or_expired(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str, now: i64,
) -> rusqlite::Result<bool> {
    if find_active_verified_link(conn, channel_id, provider_account, peer_id, now)?.is_some_and(|a| a.tenant_id == tenant_id) {
        return Ok(false);
    }
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM verified_channel_links WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4
         AND (status != 'active' OR (expires_at IS NOT NULL AND expires_at <= ?5)))",
        params![tenant_id, channel_id, provider_account, peer_id, now], |r| r.get(0),
    )
}

pub fn get_preferred_link_id(conn: &Connection, tenant_id: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row("SELECT preferred_link_id FROM owner_preferences WHERE tenant_id=?1", [tenant_id], |r| r.get(0)).optional().map(Option::flatten)
}

pub fn set_preferred_link(conn: &Connection, tenant_id: &str, link_id: Option<&str>) -> rusqlite::Result<()> {
    if let Some(lid) = link_id {
        if !is_verified_link_active_by_id(conn, tenant_id, lid, now_ms())? { return Err(rusqlite::Error::QueryReturnedNoRows); }
    }
    conn.execute(
        "INSERT INTO owner_preferences(tenant_id, preferred_link_id, updated_at) VALUES (?1, ?2, ?3)
         ON CONFLICT(tenant_id) DO UPDATE SET preferred_link_id=excluded.preferred_link_id, updated_at=excluded.updated_at",
        params![tenant_id, link_id, now_ms()],
    )?;
    Ok(())
}

pub fn get_verified_link_by_id(conn: &Connection, tenant_id: &str, link_id: &str) -> rusqlite::Result<Option<VerifiedChannelLink>> {
    conn.query_row(&format!("SELECT {VERIFIED_LINK_COLS} FROM verified_channel_links WHERE tenant_id=?1 AND id=?2"),
        params![tenant_id, link_id], map_verified_link).optional()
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

fn compact_preview(raw: &str, max_chars: usize) -> String {
    let mut out = String::with_capacity(max_chars);
    let mut count = 0usize;
    for word in raw.split_whitespace() {
        if count > 0 {
            if count >= max_chars { break; }
            out.push(' ');
            count += 1;
        }
        for ch in word.chars() {
            if count >= max_chars { return out; }
            out.push(ch);
            count += 1;
        }
    }
    out
}

pub fn query_usage_report(
    conn: &Connection, tenant_id: &str, window: &str, since_ms: Option<i64>, limit: usize,
) -> rusqlite::Result<Value> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, thread_id, channel_id, raw_text, COALESCE(result_status, admission_state), usage_json, created_at
         FROM inbound_requests
         WHERE tenant_id=?1 AND turn_id IS NOT NULL AND turn_id != '' AND (?2 IS NULL OR created_at >= ?2)
         ORDER BY created_at DESC",
    )?;
    let (mut task_count, mut verified, mut failed, mut calls) = (0i64, 0i64, 0i64, 0i64);
    let (mut inp, mut cached, mut out, mut cache_inp, mut cache_hit_sum) = (0i64, 0i64, 0i64, 0i64, 0i64);
    let (mut priced, mut unpriced, mut partial, mut reported) = (0i64, 0i64, 0i64, 0i64);
    let (mut wasted_in, mut wasted_out, mut uncached_in, mut cost_sum) = (0i64, 0i64, 0i64, 0.0f64);
    let (max_tasks, mut tasks) = (limit.min(200), Vec::new());

    for row in stmt.query_map(params![tenant_id, since_ms], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, String>(2)?,
            r.get::<_, String>(3)?, r.get::<_, String>(4)?, r.get::<_, Option<String>>(5)?, r.get::<_, i64>(6)?))
    })? {
        let (id, thread_id, channel_id, raw_text, status, u_raw, created_at) = row?;
        let u: Value = u_raw.as_deref().and_then(|s| serde_json::from_str(s).ok()).unwrap_or(Value::Null);
        let gi = |k: &str| u[k].as_i64().unwrap_or(0);
        let (c, ti, tc, to) = (gi("used_model_calls"), gi("reported_input_tokens"), gi("cached_tokens"), gi("reported_output_tokens"));
        let (ic, oc, cc) = (gi("input_usage_calls"), gi("output_usage_calls"), gi("cache_usage_calls"));
        let cost = u["cost_usd"].as_f64().filter(|v| v.is_finite() && *v >= 0.0);
        let is_partial = c > 0 && (ic < c || oc < c);
        let cache_pct = (ti > 0 && cc > 0).then(|| ((tc as f64 / ti as f64) * 100.0).clamp(0.0, 100.0));
        let fresh_in = ti.saturating_sub(tc).max(gi("reported_fresh_input_tokens")).max(0);

        task_count += 1;
        if status == "verified" { verified += 1; }
        else if matches!(status.as_str(), "failed" | "interrupted" | "cancelled" | "error") { failed += 1; wasted_in += ti; wasted_out += to; }
        calls += c; inp += ti; cached += tc; out += to; uncached_in += fresh_in;
        if ic > 0 { reported += 1; }
        if cc > 0 && ti > 0 { cache_inp += ti; cache_hit_sum += tc; }
        if is_partial { partial += 1; }
        if let Some(v) = cost { priced += 1; cost_sum += v; } else { unpriced += 1; }
        if tasks.len() < max_tasks {
            tasks.push(json!({
                "id": id, "thread_id": thread_id, "channel_id": channel_id,
                "prompt_preview": compact_preview(&raw_text, 80), "result_status": status,
                "model_used": u["model_used"].as_str(), "model_calls": c, "input_tokens": ti, "cached_tokens": tc,
                "output_tokens": to, "last_context_tokens": u["last_call_input_tokens"].as_i64(),
                "cache_hit_pct": cache_pct, "usage_partial": is_partial, "cost_usd": cost, "created_at": created_at,
            }));
        }
    }
    Ok(json!({
        "window": window,
        "summary": {
            "task_count": task_count, "verified_count": verified, "failed_count": failed,
            "total_model_calls": calls, "total_input_tokens": inp, "total_cached_tokens": cached,
            "total_uncached_input_tokens": uncached_in, "total_output_tokens": out,
            "cache_reported_input_tokens": cache_inp,
            "cache_hit_rate_pct": (cache_inp > 0).then(|| ((cache_hit_sum as f64 / cache_inp as f64) * 100.0).clamp(0.0, 100.0)),
            "avg_input_tokens_per_task": (reported > 0).then_some(inp as f64 / reported as f64),
            "avg_output_tokens_per_task": (reported > 0).then_some(out as f64 / reported as f64),
            "uncached_input_tokens_per_verified_task": (verified > 0).then_some(uncached_in as f64 / verified as f64),
            "priced_task_count": priced, "unpriced_task_count": unpriced, "partial_usage_task_count": partial,
            "total_cost_usd": (priced > 0).then_some(cost_sum),
            "avg_cost_usd_per_priced_task": (priced > 0).then_some(cost_sum / priced as f64),
            "wasted_input_tokens": wasted_in, "wasted_output_tokens": wasted_out,
        },
        "tasks": tasks,
    }))
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchMessageHit {
    pub id: String, pub thread_id: String, pub thread_title: String,
    pub channel_id: String, pub direction: String, pub snippet: String, pub created_at: i64,
}

/// Sanitizes search input into safe quoted FTS5 tokens; requires >=2 alphanumeric chars
/// (or any non-ASCII character, e.g. CJK) before emitting `*` prefix wildcards, and caps at 12 tokens.
pub fn sanitize_fts5_query(raw: &str) -> Option<String> {
    let mut out = String::new();
    let (mut tokens, mut start, mut alnum_len, mut has_non_ascii) = (0usize, 0usize, 0usize, false);
    let flush = |out: &mut String, start: usize, alnum_len: &mut usize, has_non_ascii: &mut bool, tokens: &mut usize| {
        if *alnum_len > 0 {
            out.push('"');
            if *alnum_len >= 2 || *has_non_ascii { out.push('*'); }
            *tokens += 1;
        } else { out.truncate(start); }
        (*alnum_len, *has_non_ascii) = (0, false);
    };
    for c in raw.trim().chars().filter(|&c| !c.is_control()).take(256) {
        if c.is_whitespace() {
            if out.len() > start {
                flush(&mut out, start, &mut alnum_len, &mut has_non_ascii, &mut tokens);
                if tokens == 12 { break; }
                start = out.len();
            }
        } else {
            if out.len() == start { if !out.is_empty() { out.push(' '); } out.push('"'); }
            if c == '"' { out.push_str("\"\""); } else { out.push(c); }
            if c.is_alphanumeric() {
                alnum_len += 1;
                if !c.is_ascii() { has_non_ascii = true; }
            }
        }
    }
    if out.len() > start && tokens < 12 {
        flush(&mut out, start, &mut alnum_len, &mut has_non_ascii, &mut tokens);
    }
    (!out.is_empty()).then_some(out)
}

/// Tenant-filtered FTS5 search with concave per-thread diversity reranking over the candidate pool.
pub fn search_messages(
    conn: &Connection, tenant_id: &str, raw_query: &str, limit: usize,
) -> rusqlite::Result<Vec<SearchMessageHit>> {
    let Some(match_expr) = sanitize_fts5_query(raw_query) else { return Ok(Vec::new()) };
    let k = limit.clamp(1, 50);
    let fetch = (k * 4).clamp(k, 80) as i64;
    let mut stmt = conn.prepare_cached(
        "SELECT m.id, m.thread_id, COALESCE(t.title, ''), m.channel_id, m.direction,
                snippet(messages_fts, 0, '', '', '…', 16), m.created_at
         FROM messages_fts
         JOIN messages m ON m.rowid = messages_fts.rowid
         LEFT JOIN threads t ON t.id = m.thread_id AND t.tenant_id = m.tenant_id
         WHERE messages_fts MATCH ?1 AND m.tenant_id = ?2
         ORDER BY messages_fts.rank, m.created_at DESC
         LIMIT ?3",
    )?;
    let pool: Vec<SearchMessageHit> = stmt.query_map(params![match_expr, tenant_id, fetch], |r| {
        Ok(SearchMessageHit {
            id: r.get(0)?, thread_id: r.get(1)?, thread_title: r.get(2)?,
            channel_id: r.get(3)?, direction: r.get(4)?, snippet: r.get(5)?, created_at: r.get(6)?,
        })
    })?.collect::<rusqlite::Result<_>>()?;
    if pool.len() <= k { return Ok(pool); }
    // Concave per-thread diminishing factor gamma^(r-1) (gamma=0.6): exact-optimal greedy selection.
    let mut per_thread: HashMap<String, usize> = HashMap::new();
    let mut scored: Vec<(f64, usize, SearchMessageHit)> = pool.into_iter().enumerate().map(|(idx, hit)| {
        let rank_in_thread = per_thread.entry(hit.thread_id.clone()).or_insert(0);
        let base = 1.0 / (1.0 + idx as f64 * 0.15);
        let score = base * 0.6f64.powi(*rank_in_thread as i32);
        *rank_in_thread += 1;
        (score, idx, hit)
    }).collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    Ok(scored.into_iter().take(k).map(|(_, _, h)| h).collect())
}

const UNDO_GRACE_NS: &str = "outbound_policy";
const UNDO_GRACE_KEY: &str = "undo_grace_ms";

pub fn get_undo_grace_ms(conn: &Connection, tenant_id: &str) -> rusqlite::Result<i64> {
    let val = conn
        .prepare_cached("SELECT val_int FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3")?
        .query_row(params![tenant_id, UNDO_GRACE_NS, UNDO_GRACE_KEY], |r| r.get::<_, i64>(0))
        .optional()?
        .unwrap_or(0);
    Ok(if val <= 0 { 0 } else { val.clamp(5_000, 60_000) })
}

pub fn set_undo_grace_ms(conn: &Connection, tenant_id: &str, grace_ms: i64) -> rusqlite::Result<i64> {
    let clamped = if grace_ms <= 0 { 0 } else { grace_ms.clamp(5_000, 60_000) };
    conn.execute(
        "INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at)
         VALUES (?1, ?2, ?3, '', ?4, 0, ?5)
         ON CONFLICT(tenant_id, ns, k) DO UPDATE SET val_int=excluded.val_int, updated_at=excluded.updated_at",
        params![tenant_id, UNDO_GRACE_NS, UNDO_GRACE_KEY, clamped, now_ms()],
    )?;
    Ok(clamped)
}

fn mark_tokens_burned_in_media_json(raw: &str, tokens: &[&str], burned_at: i64) -> Option<String> {
    if raw.len() <= 2
        || !tokens.iter().any(|t| !t.is_empty() && (!t.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\') || raw.contains(*t)))
    {
        return None;
    }
    let mut items: Vec<Value> = serde_json::from_str(raw).ok()?;
    let mut changed = false;
    for item in &mut items {
        if item["token"].as_str().is_some_and(|tok| tokens.contains(&tok)) {
            if let Some(obj) = item.as_object_mut() {
                for k in ["url", "desk_url", "local_path"] { obj.remove(k); }
                obj.insert("ephemeral_burned".into(), json!(true));
                obj.insert("burned_at".into(), json!(burned_at));
                changed = true;
            }
        }
    }
    changed.then(|| serde_json::to_string(&items).unwrap_or_else(|_| raw.to_string()))
}

pub(crate) fn mark_ephemeral_media_batch_burned(
    conn: &Connection, tenant_id: &str, request_id: &str, local_message_id: Option<&str>, tokens: &[&str], burned_at: i64,
) -> rusqlite::Result<bool> {
    if tokens.is_empty() { return Ok(false); }
    {
        let mut del = conn.prepare_cached("DELETE FROM media_blobs WHERE token=?1 AND tenant_id=?2")?;
        for &tok in tokens { del.execute(params![tok, tenant_id])?; }
    }
    if let Some(raw) = conn
        .prepare_cached("SELECT media_json FROM inbound_requests WHERE id=?1 AND tenant_id=?2 AND media_json!='[]'")?
        .query_row(params![request_id, tenant_id], |r| r.get::<_, String>(0))
        .optional()?
    {
        if let Some(updated) = mark_tokens_burned_in_media_json(&raw, tokens, burned_at) {
            conn.prepare_cached("UPDATE inbound_requests SET media_json=?1, updated_at=?2 WHERE id=?3 AND tenant_id=?4")?
                .execute(params![updated, burned_at, request_id, tenant_id])?;
        }
    }
    if let Some(mid) = local_message_id {
        if let Some(raw) = conn
            .prepare_cached("SELECT media_json FROM messages WHERE id=?1 AND tenant_id=?2 AND media_json!='[]'")?
            .query_row(params![mid, tenant_id], |r| r.get::<_, String>(0))
            .optional()?
        {
            if let Some(updated) = mark_tokens_burned_in_media_json(&raw, tokens, burned_at) {
                conn.prepare_cached("UPDATE messages SET media_json=?1 WHERE id=?2 AND tenant_id=?3")?
                    .execute(params![updated, mid, tenant_id])?;
            }
        }
    }
    Ok(true)
}

/// Removes an ephemeral `media_blobs` row and marks the matching entry as burned in both
/// `inbound_requests.media_json` and `messages.media_json`.
#[cfg(test)]
pub fn mark_ephemeral_media_burned(
    conn: &Connection, tenant_id: &str, request_id: &str, local_message_id: Option<&str>, token: &str, burned_at: i64,
) -> rusqlite::Result<()> {
    mark_ephemeral_media_batch_burned(conn, tenant_id, request_id, local_message_id, &[token], burned_at).map(|_| ())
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

    #[test]
    fn schema_user_version_and_kv_state_operations_work() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("yori.sqlite");
        let db = open(&db_path).unwrap();
        {
            let conn = db.lock().unwrap();
            let ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
            assert_eq!(ver, 6);
            ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();

            // Handoff burn lifecycle in kv_state
            let tok_hash = "hash_abc";
            assert!(!is_handoff_burned(&conn, tok_hash).unwrap());
            assert!(claim_handoff_completion(&conn, DEFAULT_TENANT, tok_hash).unwrap());
            assert!(!claim_handoff_completion(&conn, DEFAULT_TENANT, tok_hash).unwrap());
            unburn_handoff_token(&conn, tok_hash).unwrap();
            assert!(claim_handoff_completion(&conn, DEFAULT_TENANT, tok_hash).unwrap());
            // Simulate stale claim (> 30s old) takeover
            conn.execute(
                "UPDATE kv_state SET updated_at = updated_at - 35000 WHERE ns='handoff_burn' AND k=?1",
                [tok_hash],
            )
            .unwrap();
            assert!(claim_handoff_completion(&conn, DEFAULT_TENANT, tok_hash).unwrap());
            complete_handoff_burn(&conn, tok_hash).unwrap();
            assert!(is_handoff_burned(&conn, tok_hash).unwrap());
            assert!(!claim_handoff_completion(&conn, DEFAULT_TENANT, tok_hash).unwrap());

            // Voice nonce dedupe and expiry cleanup in kv_state
            assert!(burn_voice_stream_nonce(&conn, DEFAULT_TENANT, "nonce-1", 2000, 1000).unwrap());
            assert!(!burn_voice_stream_nonce(&conn, DEFAULT_TENANT, "nonce-1", 2000, 1500).unwrap());
            assert!(burn_voice_stream_nonce(&conn, DEFAULT_TENANT, "nonce-1", 3000, 2000).unwrap());

            // Monotonic channel cursor in kv_state
            assert_eq!(get_channel_cursor(&conn, DEFAULT_TENANT, "telegram", "bot1").unwrap(), None);
            set_channel_cursor(&conn, DEFAULT_TENANT, "telegram", "bot1", 42).unwrap();
            set_channel_cursor(&conn, DEFAULT_TENANT, "telegram", "bot1", 10).unwrap();
            assert_eq!(get_channel_cursor(&conn, DEFAULT_TENANT, "telegram", "bot1").unwrap(), Some(42));
            set_channel_cursor(&conn, DEFAULT_TENANT, "telegram", "bot1", 99).unwrap();
            assert_eq!(get_channel_cursor(&conn, DEFAULT_TENANT, "telegram", "bot1").unwrap(), Some(99));
        }

        // Reopen (warm boot skips DDL when user_version >= 1) and keep foreign_keys enabled
        drop(db);
        let db2 = open(&db_path).unwrap();
        let conn2 = db2.lock().unwrap();
        let fk: i64 = conn2.query_row("PRAGMA foreign_keys", [], |r| r.get(0)).unwrap();
        assert_eq!(fk, 1);
        assert!(is_handoff_burned(&conn2, "hash_abc").unwrap());
    }

    #[test]
    fn channel_config_cache_hits_file_db_and_bypasses_memory_db() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir.path().join("cfg-cache.sqlite")).unwrap();
        {
            let conn = db.lock().unwrap();
            ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
            assert_eq!(get_channel_config(&conn, DEFAULT_TENANT, "telegram").unwrap(), None);

            upsert_channel_config(&conn, DEFAULT_TENANT, "telegram", &json!({"poll": true})).unwrap();
            assert_eq!(
                get_channel_config(&conn, DEFAULT_TENANT, "telegram").unwrap(),
                Some(json!({"poll": true}))
            );

            // Mutate SQLite directly behind the cache to prove file-backed read-through cache is hit.
            conn.execute(
                "UPDATE channel_configs SET config_json='{\"poll\":false}' WHERE tenant_id=?1 AND channel_id='telegram'",
                [DEFAULT_TENANT],
            )
            .unwrap();
            assert_eq!(
                get_channel_config(&conn, DEFAULT_TENANT, "telegram").unwrap(),
                Some(json!({"poll": true}))
            );

            upsert_channel_config(&conn, DEFAULT_TENANT, "telegram", &json!({"poll": false, "v": 2})).unwrap();
            assert_eq!(
                get_channel_config(&conn, DEFAULT_TENANT, "telegram").unwrap(),
                Some(json!({"poll": false, "v": 2}))
            );
        }

        // In-memory DB must bypass the global cache completely.
        let mem = open_memory().unwrap();
        let mconn = mem.lock().unwrap();
        ensure_default_tenant(&mconn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        upsert_channel_config(&mconn, DEFAULT_TENANT, "telegram", &json!({"poll": true})).unwrap();
        assert_eq!(
            get_channel_config(&mconn, DEFAULT_TENANT, "telegram").unwrap(),
            Some(json!({"poll": true}))
        );
        mconn
            .execute(
                "UPDATE channel_configs SET config_json='{\"poll\":false}' WHERE tenant_id=?1 AND channel_id='telegram'",
                [DEFAULT_TENANT],
            )
            .unwrap();
        assert_eq!(
            get_channel_config(&mconn, DEFAULT_TENANT, "telegram").unwrap(),
            Some(json!({"poll": false}))
        );
    }

    #[cfg(unix)]
    #[test]
    fn sqlite_main_wal_and_shm_files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("yori.sqlite");
        let db = open(&db_path).unwrap();
        {
            let conn = db.lock().unwrap();
            ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
            // Verify permissions while connection is open and WAL/SHM exist.
            for suffix in ["", "-wal", "-shm"] {
                let mut p = db_path.as_os_str().to_os_string();
                p.push(suffix);
                let path = Path::new(&p);
                if path.exists() {
                    let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
                    assert_eq!(mode & 0o077, 0, "expected owner-only mode for {}, got {:o}", path.display(), mode);
                }
            }
        }
    }

    #[test]
    fn wal_safe_backup_and_restore_preserve_uncheckpointed_rows_and_0600_mode() {
        let dir = tempfile::tempdir().unwrap();
        let src_path = dir.path().join("yori.sqlite");
        let backup_path = dir.path().join("snap'shot.sqlite");
        let restored_path = dir.path().join("restored/yori.sqlite");

        let db = open(&src_path).unwrap();
        {
            let conn = db.lock().unwrap();
            // Keep WAL active without checkpointing while taking a live snapshot.
            conn.execute_batch("PRAGMA wal_autocheckpoint = 0;").unwrap();
            ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
            upsert_channel_config(&conn, DEFAULT_TENANT, "wal_test", &json!({"v": "wal_only_value"})).unwrap();
            backup_database(&src_path, &backup_path).unwrap();
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&backup_path).unwrap().permissions().mode() & 0o077, 0);
        }
        restore_and_reconcile(&backup_path, &restored_path).unwrap();
        let restored = open(&restored_path).unwrap();
        let rconn = restored.lock().unwrap();
        assert_eq!(get_channel_config(&rconn, DEFAULT_TENANT, "wal_test").unwrap(), Some(json!({"v": "wal_only_value"})));
        // Corrupt backup must be rejected without touching an existing valid target DB.
        let corrupt = dir.path().join("corrupt.sqlite");
        std::fs::write(&corrupt, b"not a sqlite database").unwrap();
        assert!(restore_and_reconcile(&corrupt, &restored_path).is_err());
        assert_eq!(get_channel_config(&rconn, DEFAULT_TENANT, "wal_test").unwrap(), Some(json!({"v": "wal_only_value"})));
    }

    #[test]
    fn pending_decisions_revision_guards_and_multipart_delivery_aggregation() {
        let db = open_memory().unwrap();
        let conn = db.lock().unwrap();
        ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let thr = create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "sess_rev", "Rev").unwrap();

        // 1. Revision-aware upsert never regresses newer expected_revision and never reopens terminal/stale same-rev.
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 2", None, Some(2), None).unwrap();
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Stale Rev 1", None, Some(1), None).unwrap();
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Legacy null", None, None, None).unwrap();
        let row = get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap();
        assert_eq!((row.expected_revision, row.detail.as_str(), row.status.as_str()), (Some(2), "Rev 2", "pending"));

        // Delayed conflict on rev 1 MUST NOT mark rev 2 stale; matching rev 2 DOES mark stale.
        assert_eq!(mark_pending_decision_stale(&conn, DEFAULT_TENANT, "sess_rev", "approval", "apr_1", Some(1)).unwrap(), 0);
        assert_eq!(mark_pending_decision_stale(&conn, DEFAULT_TENANT, "sess_rev", "approval", "apr_1", None).unwrap(), 0);
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap().status, "pending");
        assert_eq!(mark_pending_decision_stale(&conn, DEFAULT_TENANT, "sess_rev", "approval", "apr_1", Some(2)).unwrap(), 1);
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap().status, "stale");

        // Same-rev upsert cannot reopen stale; strictly newer rev 3 CAN reopen as pending.
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 2 replay", None, Some(2), None).unwrap();
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap().status, "stale");
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 3", None, Some(3), None).unwrap();
        let row3 = get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap();
        assert_eq!((row3.expected_revision, row3.detail.as_str(), row3.status.as_str()), (Some(3), "Rev 3", "pending"));

        // Terminal approved/denied must NEVER reopen for older, same, OR higher revision.
        assert_eq!(resolve_pending_decision(&conn, DEFAULT_TENANT, "sess_rev", "approval", "apr_1", "approved").unwrap(), 1);
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 3 replay", None, Some(3), None).unwrap();
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 2 replay", None, Some(2), None).unwrap();
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 4 reopen attempt", None, Some(4), None).unwrap();
        let approved_row = get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap();
        assert_eq!((approved_row.status.as_str(), approved_row.expected_revision), ("approved", Some(3)));

        // Same invariant for denied, plus revision-checked recovery resolution guard.
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_2", "Rev 1", None, Some(1), None).unwrap();
        assert_eq!(resolve_pending_decision(&conn, DEFAULT_TENANT, "sess_rev", "approval", "apr_2", "denied").unwrap(), 1);
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_2", "Rev 5 reopen attempt", None, Some(5), None).unwrap();
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_2").unwrap().unwrap().status, "denied");

        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_3", "Rev 2", None, Some(2), None).unwrap();
        assert_eq!(resolve_pending_decision_if_revision(&conn, DEFAULT_TENANT, &thr.id, Some("approval"), "apr_3", Some(1), "resolved").unwrap(), 0);
        assert_eq!(resolve_pending_decision_if_revision(&conn, DEFAULT_TENANT, &thr.id, Some("approval"), "apr_3", None, "resolved").unwrap(), 0);
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_3").unwrap().unwrap().status, "pending");
        assert_eq!(resolve_pending_decision_if_revision(&conn, DEFAULT_TENANT, &thr.id, Some("approval"), "apr_3", Some(2), "resolved").unwrap(), 1);
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_3").unwrap().unwrap().status, "resolved");

        // 2. Multipart delivery_state aggregation prioritizes worst state across all parts sharing message_id.
        type PartCase<'a> = (&'a str, &'a [(&'a str, i64)], &'a str);
        let cases: &[PartCase<'_>] = &[
            ("m_fail", &[("failed", 0), ("delivered", 1)], "failed"),
            ("m_unconf", &[("unconfirmed", 0), ("delivered", 1)], "unconfirmed"),
            ("m_held", &[("held", 0), ("accepted", 1), ("delivered", 2)], "held"),
            ("m_queued", &[("delivered", 0), ("queued", 1)], "queued"),
            ("m_sending", &[("sending", 0), ("delivered", 1)], "sending"),
            ("m_acc", &[("accepted", 0), ("delivered", 1)], "accepted"),
            ("m_deliv", &[("delivered", 0), ("delivered", 1)], "delivered"),
        ];
        for (idx, (mid, parts, _)) in cases.iter().enumerate() {
            let ts = 10_000 + idx as i64 * 100;
            conn.execute(
                "INSERT INTO messages(id, tenant_id, thread_id, channel_id, direction, body, media_json, created_at)
                 VALUES (?1, 'default', ?2, 'telegram', 'out', 'multi', '[]', ?3)",
                params![mid, thr.id, ts],
            ).unwrap();
            for &(state, p_idx) in *parts {
                conn.execute(
                    "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, body, media_json, status, delivery_state, message_id, part_index, next_attempt_at, created_at)
                     VALUES (?1, 'default', 'telegram', '42', ?2, 'reply', 'p', '[]', 'sent', ?3, ?4, ?5, ?6, ?6)",
                    params![format!("ob_{mid}_{p_idx}"), thr.id, state, mid, p_idx, ts + p_idx],
                ).unwrap();
            }
        }
        let page = query_desk_messages(&conn, DEFAULT_TENANT, Some(&thr.id), None, None, 20).unwrap();
        for (mid, _, expected) in cases {
            let found = page.messages.iter().find(|m| m["id"] == *mid).unwrap();
            assert_eq!(found["delivery_state"], *expected, "multipart aggregation mismatch for {mid}");
        }
    }

    #[test]
    fn v4_migration_claim_sessions_proxy_quota_and_teardown() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("v4.sqlite");
        {
            let db = open(&db_path).unwrap();
            let conn = db.lock().unwrap();
            assert_eq!(conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap(), 6);
            // Downgrade user_version to 3 and drop new tables to verify idempotent upgrade from v3 -> v6.
            conn.execute_batch("DROP TABLE pair_codes; DROP TABLE hub_proxy_usage; PRAGMA user_version = 3;").unwrap();
        }
        let db = open(&db_path).unwrap();
        let mut conn = db.lock().unwrap();
        assert_eq!(conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap(), 6);

        ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let mk_tenant = |c: &Connection, id: &str, slug: &str| {
            c.execute(
                "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
                 VALUES (?1, ?2, 'http://127.0.0.1:1', '', 'UTC', 22, 8, 1)",
                params![id, slug],
            ).unwrap();
        };

        // get_tenant_by_slug & default proxy limits
        mk_tenant(&conn, "t_claim", "Alice");
        let t = get_tenant_by_slug(&conn, "  alice ").unwrap().unwrap();
        assert_eq!(t.id, "t_claim");
        assert_eq!((t.llm_daily_limit, t.search_daily_limit), (200, 100));
        assert!(get_tenant_by_slug(&conn, "   ").unwrap().is_none());
        assert!(!is_tenant_claimed(&conn, "t_claim").unwrap());

        // Unused invite does NOT count as claimed; used invite DOES.
        conn.execute(
            "INSERT INTO invites(code_hash, tenant_id, expires_at, used_at) VALUES ('inv_unused', 't_claim', 9999999999999, NULL)",
            [],
        ).unwrap();
        assert!(!is_tenant_claimed(&conn, "t_claim").unwrap());
        conn.execute("UPDATE invites SET used_at=1234 WHERE code_hash='inv_unused'", []).unwrap();
        assert!(is_tenant_claimed(&conn, "t_claim").unwrap());

        // Claim via claimed_at, password_hash, auth_sessions, provisioning op
        mk_tenant(&conn, "t_pw", "bob");
        assert!(update_tenant_password_hash_cas(&conn, "t_pw", None, "pbkdf2_sha256$10000$00$11").unwrap());
        assert!(!update_tenant_password_hash_cas(&conn, "t_pw", None, "pbkdf2_sha256$10000$00$22").unwrap());
        assert!(!update_tenant_password_hash_cas(&conn, "missing", None, "x").unwrap());
        assert!(is_tenant_claimed(&conn, "t_pw").unwrap());
        let t_pw = get_tenant(&conn, "t_pw").unwrap().unwrap();
        assert!(t_pw.claimed_at.is_some());
        assert!(t_pw.password_hash.is_some());
        assert!(serde_json::to_value(&t_pw).unwrap().get("password_hash").is_none());

        mk_tenant(&conn, "t_mark", "carol");
        mark_tenant_claimed(&conn, "t_mark").unwrap();
        let first_claimed = get_tenant(&conn, "t_mark").unwrap().unwrap().claimed_at;
        assert!(first_claimed.is_some());
        assert!(is_tenant_claimed(&conn, "t_mark").unwrap());
        mark_tenant_claimed(&conn, "t_mark").unwrap();
        assert_eq!(get_tenant(&conn, "t_mark").unwrap().unwrap().claimed_at, first_claimed);

        mk_tenant(&conn, "t_sess", "dave");
        conn.execute(
            "INSERT INTO auth_sessions(token_hash, tenant_id, role, expires_at, last_seen_at) VALUES ('h_old', 't_sess', 'owner', 500, 100), ('h_a', 't_sess', 'owner', 2000, 300), ('h_b', 't_sess', 'owner', 2000, 400)",
            [],
        ).unwrap();
        assert!(is_tenant_claimed(&conn, "t_sess").unwrap());
        let active_sess = list_tenant_sessions(&conn, "t_sess", 1000).unwrap();
        assert_eq!(active_sess.len(), 2);
        assert_eq!(active_sess[0].0, "h_b");
        assert_eq!(active_sess[1].0, "h_a");
        assert_eq!(revoke_other_sessions(&conn, "t_sess", Some("h_b")).unwrap(), 2); // deletes h_old and h_a
        assert_eq!(list_tenant_sessions(&conn, "t_sess", 1000).unwrap().len(), 1);
        assert_eq!(revoke_other_sessions(&conn, "t_sess", None).unwrap(), 1);
        assert!(list_tenant_sessions(&conn, "t_sess", 1000).unwrap().is_empty());

        mk_tenant(&conn, "t_op", "eve");
        conn.execute(
            "INSERT INTO tenant_provisioning_ops(id, tenant_id, invite_code_hash, redeemer_id, state, created_at, updated_at)
             VALUES ('op1', 't_op', 'ih1', 'r1', 'reserved', 1, 1)",
            [],
        ).unwrap();
        assert!(!is_tenant_claimed(&conn, "t_op").unwrap());
        conn.execute("UPDATE tenant_provisioning_ops SET session_issued_at=55 WHERE id='op1'", []).unwrap();
        assert!(is_tenant_claimed(&conn, "t_op").unwrap());

        // Proxy limits & atomic quota reservation / release
        assert_eq!(set_tenant_proxy_limits(&conn, "missing", Some(10), None).unwrap(), None);
        assert_eq!(set_tenant_proxy_limits(&conn, "t_pw", Some(2), None).unwrap(), Some((2, 100)));
        assert_eq!(set_tenant_proxy_limits(&conn, "t_pw", None, Some(5)).unwrap(), Some((2, 5)));
        assert_eq!(try_reserve_proxy_quota(&conn, "t_pw", "2026-12-26", "llm", 0).unwrap(), (false, 0));
        assert_eq!(try_reserve_proxy_quota(&conn, "t_pw", "2026-12-26", "llm", 2).unwrap(), (true, 1));
        assert_eq!(try_reserve_proxy_quota(&conn, "t_pw", "2026-12-26", "llm", 2).unwrap(), (true, 2));
        assert_eq!(try_reserve_proxy_quota(&conn, "t_pw", "2026-12-26", "llm", 2).unwrap(), (false, 2));
        assert_eq!(try_reserve_proxy_quota(&conn, "t_pw", "2026-12-26", "search", 5).unwrap(), (true, 1));
        assert_eq!(get_proxy_usage(&conn, "t_pw", "2026-12-26").unwrap(), (2, 1));
        release_proxy_quota(&conn, "t_pw", "2026-12-26", "llm").unwrap();
        assert_eq!(get_proxy_usage(&conn, "t_pw", "2026-12-26").unwrap(), (1, 1));
        assert_eq!(try_reserve_proxy_quota(&conn, "t_pw", "2026-12-26", "llm", 2).unwrap(), (true, 2));
        // Release floor at 0
        release_proxy_quota(&conn, "t_pw", "2026-12-26", "search").unwrap();
        release_proxy_quota(&conn, "t_pw", "2026-12-26", "search").unwrap();
        assert_eq!(get_proxy_usage(&conn, "t_pw", "2026-12-26").unwrap(), (2, 0));

        // Teardown clears password_hash and pair_codes
        conn.execute(
            "INSERT INTO pair_codes(code_hash, tenant_id, expires_at) VALUES ('pc1', 't_pw', 9999999999999)",
            [],
        ).unwrap();
        teardown_tenant_access(&mut conn, "t_pw").unwrap();
        assert!(get_tenant(&conn, "t_pw").unwrap().unwrap().password_hash.is_none());
        let pair_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM pair_codes WHERE tenant_id='t_pw'", [], |r| r.get(0)).unwrap();
        assert_eq!(pair_cnt, 0);
    }

    #[test]
    fn v4_to_v5_migration_backfills_coalesced_siblings_and_orphaned_desk_sending() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("legacy_v4.sqlite");
        {
            let conn = Connection::open(&db_path).unwrap();
            init(&conn).unwrap();
            // Simulate a real pre-v5 table layout: drop trigger & v5 columns, set user_version=4, seed live bundle + desk sending row.
            conn.execute_batch(
                "DROP TRIGGER IF EXISTS outbox_fence;
                 ALTER TABLE outbox DROP COLUMN fence;
                 ALTER TABLE outbox DROP COLUMN raw_body;
                 PRAGMA user_version = 4;",
            ).unwrap();
            ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
            conn.execute(
                "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, category, body, status, delivery_state, attempts, next_attempt_at, created_at)
                 VALUES ('car1', 'default', 'telegram', '42', 'event', 'Bundle', 'claimed', 'sending', 1, 100, 100)",
                [],
            ).unwrap();
            conn.execute(
                "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, category, body, status, delivery_state, suppression_reason, attempts, next_attempt_at, created_at)
                 VALUES ('sib1', 'default', 'telegram', '42', 'event', 'Alert 2', 'suppressed', 'suppressed', 'coalesced_into:car1', 0, 100, 101)",
                [],
            ).unwrap();
            conn.execute(
                "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, category, body, status, delivery_state, attempts, next_attempt_at, created_at)
                 VALUES ('desk1', 'default', 'desk', 'owner', 'reply', 'Hi', 'claimed', 'sending', 1, 100, 102)",
                [],
            ).unwrap();
        }
        let db = open(&db_path).unwrap();
        let conn = db.lock().unwrap();
        let (f_car, f_sib, f_desk): (i64, i64, i64) = (
            conn.query_row("SELECT fence FROM outbox WHERE id='car1'", [], |r| r.get(0)).unwrap(),
            conn.query_row("SELECT fence FROM outbox WHERE id='sib1'", [], |r| r.get(0)).unwrap(),
            conn.query_row("SELECT fence FROM outbox WHERE id='desk1'", [], |r| r.get(0)).unwrap(),
        );
        assert_eq!((f_car, f_sib, f_desk), (2, 2, 2), "all live sending/coalesced rows must backfill to rank 2");
        assert_eq!(crate::outbound_gate::reconcile_orphaned_sending(&conn, 10_000, 5_000).unwrap(), 2);
        let (s_car, s_sib, s_desk): (String, String, String) = (
            conn.query_row("SELECT delivery_state FROM outbox WHERE id='car1'", [], |r| r.get(0)).unwrap(),
            conn.query_row("SELECT delivery_state FROM outbox WHERE id='sib1'", [], |r| r.get(0)).unwrap(),
            conn.query_row("SELECT delivery_state FROM outbox WHERE id='desk1'", [], |r| r.get(0)).unwrap(),
        );
        assert_eq!((s_car.as_str(), s_sib.as_str(), s_desk.as_str()), ("unconfirmed", "unconfirmed", "queued"));
    }
}
