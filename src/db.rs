use crate::config::LinqConfig;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub type Db = Arc<Mutex<Connection>>;

pub const DEFAULT_TENANT: &str = "default";

pub(crate) fn lock_db(db: &Db) -> Result<std::sync::MutexGuard<'_, Connection>, String> {
    db.lock().map_err(|_| "db poisoned".to_string())
}

pub(crate) struct StagedBlob {
    pub token: String,
    pub path: std::path::PathBuf,
    pub size_bytes: i64,
    pub expires_at: i64,
}

pub(crate) struct MediaBlobMeta {
    pub filename: String,
    pub mime_type: String,
    pub path: String,
    pub size_bytes: i64,
    pub expires_at: i64,
    pub ephemeral: bool,
}

pub(crate) fn try_lookup_media_blob(conn: &Connection, tenant_id: &str, token: &str, now_millis: i64) -> rusqlite::Result<Option<MediaBlobMeta>> {
    conn.prepare_cached("SELECT filename, mime_type, path, size_bytes, expires_at, ephemeral FROM media_blobs WHERE token=?1 AND tenant_id=?2 AND expires_at > ?3")?
        .query_row(params![token, tenant_id, now_millis], |r| Ok(MediaBlobMeta {
            filename: r.get(0)?, mime_type: r.get(1)?, path: r.get(2)?, size_bytes: r.get(3)?, expires_at: r.get(4)?, ephemeral: r.get::<_, i64>(5)? != 0,
        })).optional()
}

pub(crate) fn lookup_media_blob(conn: &Connection, tenant_id: &str, token: &str, now_millis: i64) -> Option<MediaBlobMeta> {
    try_lookup_media_blob(conn, tenant_id, token, now_millis).ok().flatten()
}

/// Atomically stages a media blob on disk (`0600` on Unix) and records its `media_blobs` row.
/// Cleans up the disk file if the SQLite insert fails so partial blobs never leak.
#[allow(clippy::too_many_arguments)]
pub(crate) fn persist_media_blob(
    db: &Db,
    media_dir: &Path,
    tenant_id: &str,
    filename: &str,
    mime_type: &str,
    bytes: &[u8],
    ttl_ms: i64,
    ephemeral: bool,
) -> Result<StagedBlob, String> {
    let token = format!("fil_{}", crate::auth::random_token(16));
    let path = media_dir.join(&token);
    if let Err(e) = std::fs::write(&path, bytes) {
        let _ = std::fs::remove_file(&path);
        return Err(format!("failed to write media blob: {e}"));
    }
    #[cfg(unix)]
    tighten_sqlite_file_mode(&path);
    let size_bytes = bytes.len() as i64;
    let expires_at = now_ms() + ttl_ms;
    let local_path = path.to_string_lossy().to_string();
    let res = lock_db(db).and_then(|conn| {
        conn.execute(
            "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at, ephemeral)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![token, tenant_id, filename, mime_type, local_path, size_bytes, expires_at, i64::from(ephemeral)],
        )
        .map_err(|e| e.to_string())
    });
    if let Err(err) = res {
        let _ = std::fs::remove_file(&path);
        return Err(err);
    }
    Ok(StagedBlob { token, path, size_bytes, expires_at })
}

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

/// Creates a WAL-safe, owner-only SQLite snapshot at `dest_path` using `VACUUM INTO`
/// and verifies SHA-256 receipt-ledger consistency on the snapshot when present.
pub fn backup_database(src_path: &Path, dest_path: &Path) -> Result<(), String> {
    if !src_path.exists() {
        return Err(format!("Database not found at {}", src_path.display()));
    }
    let conn = Connection::open(src_path).map_err(|e| e.to_string())?;
    let _ = conn.busy_timeout(std::time::Duration::from_millis(5000));
    snapshot_sqlite(&conn, dest_path)?;
    let snap = Connection::open(dest_path).map_err(|e| format!("Failed to open backup snapshot: {e}"))?;
    let has_ledger: bool = snap
        .query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='receipt_ledger')", [], |r| r.get(0))
        .unwrap_or(false);
    if has_ledger {
        for (tid, ver) in verify_all_receipt_ledgers(&snap).map_err(|e| format!("Backup ledger verification failed: {e}"))? {
            if let LedgerVerification::Invalid { first_bad_seq, reason } = ver {
                let _ = std::fs::remove_file(dest_path);
                return Err(format!("Backup aborted: invalid receipt ledger for tenant {tid} at seq {first_bad_seq}: {reason}"));
            }
        }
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
        // Verify pre-restore foreign keys and existing receipt ledgers before mutating staged DB.
        let fk_err: Option<String> = conn
            .query_row("PRAGMA foreign_key_check", [], |r| Ok(format!("table={} rowid={}", r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
            .optional()
            .map_err(|e| format!("Restore foreign_key_check failed: {e}"))?;
        if let Some(bad) = fk_err {
            return Err(format!("Backup foreign key integrity failed: {bad}"));
        }
        for (tid, ver) in verify_all_receipt_ledgers(&conn).map_err(|e| format!("Backup ledger check failed: {e}"))? {
            if let LedgerVerification::Invalid { first_bad_seq, reason } = ver {
                return Err(format!("Backup receipt ledger invalid for tenant {tid} at seq {first_bad_seq}: {reason}"));
            }
        }
        let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
        let reconciled_sending = crate::outbound_gate::reconcile_orphaned_sending(&tx, now, now)
            .map_err(|e| e.to_string())?;
        // Bundle-aware quarantine of ALL pre-backup queued, held_undo, and coalesced external rows
        // (fence rank 4 = quarantined) so restoring a backup NEVER replays an external send or strands siblings.
        let held_external = crate::outbound_gate::quarantine_restored_external_rows(&tx, now)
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
        if reconciled_sending > 0 || held_external > 0 {
            let tids: Vec<String> = tx.prepare("SELECT id FROM tenants").and_then(|mut s| {
                s.query_map([], |r| r.get(0))?.collect()
            }).map_err(|e| e.to_string())?;
            for tid in tids {
                let rs = reconciled_sending.to_string();
                let he = held_external.to_string();
                let rl = released_leases.to_string();
                let _ = append_receipt_ledger(
                    &tx, &tid, "restore.reconcile", "backup_restore",
                    &[rs.as_bytes(), he.as_bytes(), rl.as_bytes()], now,
                ).map_err(|e| e.to_string())?;
            }
        }
        tx.commit().map_err(|e| e.to_string())?;
        for (tid, ver) in verify_all_receipt_ledgers(&conn).map_err(|e| format!("Post-restore ledger check failed: {e}"))? {
            if let LedgerVerification::Invalid { first_bad_seq, reason } = ver {
                return Err(format!("Post-restore receipt ledger invalid for tenant {tid} at seq {first_bad_seq}: {reason}"));
            }
        }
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

pub const SCHEMA_USER_VERSION: i64 = 16;

fn init(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON; PRAGMA busy_timeout = 5000;")?;
    #[cfg(all(target_os = "macos", not(test)))]
    let _ = conn.execute_batch("PRAGMA fullfsync = 1;");
    let user_version = conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?;
    if user_version >= SCHEMA_USER_VERSION { return Ok(()); }
    if user_version < 1 { invalidate_channel_config_cache_for_conn(conn); }
    let tx = conn.unchecked_transaction()?;
    if user_version < 1 {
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
    }
    if user_version < 2 { ensure_delivery_columns(&tx)?; }
    if user_version < 3 { ensure_invite_quota_columns(&tx)?; }
    if user_version < 4 { ensure_v4_columns_and_tables(&tx)?; }
    if user_version < 5 { ensure_v5_fence_and_indexes(&tx)?; }
    if user_version < 6 { ensure_v6_autonomy_tables(&tx)?; }
    if user_version < 7 { ensure_v7_revocation_grace(&tx)?; }
    if user_version < 8 { ensure_v8_calibration_v2(&tx)?; }
    if user_version < 9 { ensure_v9_ledger_and_indexes(&tx)?; }
    if user_version < 10 { ensure_v10_migrations(&tx)?; }
    if user_version < 11 { ensure_v11_media_ephemeral(&tx)?; }
    if user_version < 12 { ensure_v12_media_and_indexes(&tx)?; }
    if user_version < 13 { ensure_v13_meeting_flag(&tx)?; }
    if user_version < 14 { ensure_v14_interrupted_answer_cleanup(&tx)?; }
    if user_version < 15 { ensure_v15_outbox_indexes(&tx)?; }
    if user_version < 16 { ensure_v16_index_fixes(&tx)?; }
    if user_version < 1 {
        tx.execute_batch(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_tenants_assigned_email ON tenants(assigned_email) WHERE assigned_email IS NOT NULL;
             CREATE INDEX IF NOT EXISTS idx_threads_owner_focus ON threads(tenant_id, last_owner_at DESC, id DESC);",
        )?;
    }
    tx.execute_batch(&format!("PRAGMA user_version = {SCHEMA_USER_VERSION};"))?;
    tx.commit()
}

/// v9: Tamper-evident per-tenant SHA-256 hash-chained `receipt_ledger` (STRICT, WITHOUT ROWID,
/// append-only continuity & immutability triggers with tenant FK cascade compatibility),
/// indexed bundle-settlement and schedule-delivery updates (eliminating full-table settlement scans),
/// and pruning the unused `idx_claim_prov_entity` secondary index.
fn ensure_v9_ledger_and_indexes(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS receipt_ledger (
             tenant_id TEXT NOT NULL DEFAULT 'default'
                 REFERENCES tenants(id) ON DELETE CASCADE,
             seq INTEGER NOT NULL CHECK (seq >= 1),
             event_kind TEXT NOT NULL,
             entity_id TEXT NOT NULL,
             payload_hash BLOB NOT NULL CHECK (length(payload_hash) = 32),
             prev_hash BLOB NOT NULL CHECK (length(prev_hash) = 32),
             entry_hash BLOB NOT NULL CHECK (length(entry_hash) = 32),
             created_at INTEGER NOT NULL,
             PRIMARY KEY (tenant_id, seq)
         ) STRICT, WITHOUT ROWID;
         DROP TRIGGER IF EXISTS receipt_ledger_no_update;
         DROP TRIGGER IF EXISTS receipt_ledger_no_delete;
         DROP TRIGGER IF EXISTS receipt_ledger_append_only;
         CREATE TRIGGER receipt_ledger_no_update BEFORE UPDATE ON receipt_ledger
         BEGIN SELECT RAISE(ABORT, 'receipt_ledger_immutable'); END;
         CREATE TRIGGER receipt_ledger_no_delete BEFORE DELETE ON receipt_ledger
         WHEN EXISTS (SELECT 1 FROM tenants WHERE id = OLD.tenant_id)
         BEGIN SELECT RAISE(ABORT, 'receipt_ledger_immutable'); END;
         CREATE TRIGGER receipt_ledger_append_only BEFORE INSERT ON receipt_ledger
         WHEN NOT COALESCE(
           (NEW.seq = COALESCE((SELECT MAX(seq) FROM receipt_ledger WHERE tenant_id = NEW.tenant_id), 0) + 1
            AND NEW.prev_hash = CASE
                WHEN NEW.seq = 1 THEN X'0000000000000000000000000000000000000000000000000000000000000000'
                ELSE (SELECT entry_hash FROM receipt_ledger WHERE tenant_id = NEW.tenant_id AND seq = NEW.seq - 1)
            END), 0)
         BEGIN SELECT RAISE(ABORT, 'receipt_ledger_continuity_violation'); END;
         CREATE INDEX IF NOT EXISTS idx_outbox_bundle_settlement
             ON outbox(tenant_id, suppression_reason)
             WHERE delivery_state IN ('suppressed','unconfirmed');
         CREATE INDEX IF NOT EXISTS idx_schedule_delivery_outbox
             ON schedule_deliveries(outbox_id)
             WHERE outbox_id IS NOT NULL;
         DROP INDEX IF EXISTS idx_claim_prov_entity;",
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum LedgerVerification {
    Empty,
    Consistent { entries: i64, head_hash: String },
    Invalid { first_bad_seq: i64, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum CheckpointStatus {
    Unanchored,
    Anchored { anchor_seq: i64, anchor_hash: String },
    RollbackDetected {
        anchor_seq: i64,
        anchor_hash: String,
        current_seq: i64,
        current_hash: Option<String>,
    },
    CheckpointTampered { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AnchoredLedgerVerification {
    pub ledger: LedgerVerification,
    pub checkpoint: CheckpointStatus,
}

impl AnchoredLedgerVerification {
    pub fn is_healthy(&self) -> bool {
        !matches!(self.ledger, LedgerVerification::Invalid { .. })
            && matches!(self.checkpoint, CheckpointStatus::Unanchored | CheckpointStatus::Anchored { .. })
    }
}

fn feed_lp(ctx: &mut ring::digest::Context, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    ctx.update(&len.to_be_bytes());
    ctx.update(&bytes[..len as usize]);
}

/// Injective length-prefixed SHA-256 payload commitment (`yori.payload.v1`).
pub fn canonical_payload_hash(parts: &[&[u8]]) -> [u8; 32] {
    let mut ctx = ring::digest::Context::new(&ring::digest::SHA256);
    ctx.update(b"yori.payload.v1\0");
    ctx.update(&(parts.len() as u32).to_be_bytes());
    for part in parts { feed_lp(&mut ctx, part); }
    let d = ctx.finish();
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

/// Injective domain-separated SHA-256 hash-chain link:
///   `H_n = SHA256("yori.ledger.v1\0" || LP(tenant) || U64(seq) || LP(kind) || LP(entity_id) || I64(created_at) || H_{n-1} || P_n)`.
pub fn compute_ledger_entry_hash(
    tenant_id: &str, seq: i64, event_kind: &str, entity_id: &str, created_at: i64,
    prev_hash: &[u8; 32], payload_hash: &[u8; 32],
) -> [u8; 32] {
    let mut ctx = ring::digest::Context::new(&ring::digest::SHA256);
    ctx.update(b"yori.ledger.v1\0");
    feed_lp(&mut ctx, tenant_id.as_bytes());
    ctx.update(&(seq as u64).to_be_bytes());
    feed_lp(&mut ctx, event_kind.as_bytes());
    feed_lp(&mut ctx, entity_id.as_bytes());
    ctx.update(&created_at.to_be_bytes());
    ctx.update(prev_hash);
    ctx.update(payload_hash);
    let d = ctx.finish();
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

/// Appends one tamper-evident hash-chained receipt entry inside the caller's active SQLite transaction.
pub fn append_receipt_ledger(
    conn: &Connection, tenant_id: &str, event_kind: &str, entity_id: &str,
    payload_parts: &[&[u8]], created_at: i64,
) -> rusqlite::Result<(i64, [u8; 32])> {
    let head: Option<(i64, Vec<u8>)> = conn
        .prepare_cached("SELECT seq, entry_hash FROM receipt_ledger WHERE tenant_id=?1 ORDER BY seq DESC LIMIT 1")?
        .query_row([tenant_id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let (seq, prev_hash) = match head {
        Some((last_seq, hash_bytes)) => {
            let next_seq = last_seq.checked_add(1).ok_or(rusqlite::Error::IntegralValueOutOfRange(0, last_seq))?;
            let prev: [u8; 32] = hash_bytes.try_into().map_err(|_| {
                rusqlite::Error::InvalidColumnType(1, "entry_hash".into(), rusqlite::types::Type::Blob)
            })?;
            (next_seq, prev)
        }
        None => (1i64, [0u8; 32]),
    };
    let payload_hash = canonical_payload_hash(payload_parts);
    let entry_hash = compute_ledger_entry_hash(tenant_id, seq, event_kind, entity_id, created_at, &prev_hash, &payload_hash);
    conn.prepare_cached(
        "INSERT INTO receipt_ledger(tenant_id, seq, event_kind, entity_id, payload_hash, prev_hash, entry_hash, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?.execute(params![tenant_id, seq, event_kind, entity_id, payload_hash.as_slice(), prev_hash.as_slice(), entry_hash.as_slice(), created_at])?;
    Ok((seq, entry_hash))
}

/// Shared single-pass O(N) streaming scanner with O(1) additional hash state.
/// Captures the validated entry hash at `probe_seq` ONLY after confirming row integrity.
fn scan_receipt_ledger(
    conn: &Connection, tenant_id: &str, probe_seq: Option<i64>,
) -> rusqlite::Result<(LedgerVerification, Option<[u8; 32]>)> {
    let mut stmt = conn.prepare_cached(
        "SELECT seq, event_kind, entity_id, payload_hash, prev_hash, entry_hash, created_at
         FROM receipt_ledger WHERE tenant_id=?1 ORDER BY seq ASC",
    )?;
    let mut rows = stmt.query([tenant_id])?;
    let mut expected_seq = 1i64;
    let mut expected_prev = [0u8; 32];
    let mut count = 0i64;
    let mut probed_hash = None;
    while let Some(r) = rows.next()? {
        let seq: i64 = r.get(0)?;
        let event_kind: String = r.get(1)?;
        let entity_id: String = r.get(2)?;
        let payload_vec: Vec<u8> = r.get(3)?;
        let prev_vec: Vec<u8> = r.get(4)?;
        let entry_vec: Vec<u8> = r.get(5)?;
        let created_at: i64 = r.get(6)?;
        if seq != expected_seq {
            return Ok((LedgerVerification::Invalid { first_bad_seq: expected_seq, reason: format!("sequence gap: expected {expected_seq}, found {seq}") }, None));
        }
        let Ok(payload_hash): Result<[u8; 32], _> = payload_vec.try_into() else {
            return Ok((LedgerVerification::Invalid { first_bad_seq: seq, reason: "invalid payload_hash length".into() }, None));
        };
        let Ok(prev_hash): Result<[u8; 32], _> = prev_vec.try_into() else {
            return Ok((LedgerVerification::Invalid { first_bad_seq: seq, reason: "invalid prev_hash length".into() }, None));
        };
        let Ok(entry_hash): Result<[u8; 32], _> = entry_vec.try_into() else {
            return Ok((LedgerVerification::Invalid { first_bad_seq: seq, reason: "invalid entry_hash length".into() }, None));
        };
        if prev_hash != expected_prev {
            return Ok((LedgerVerification::Invalid { first_bad_seq: seq, reason: "prev_hash chain mismatch".into() }, None));
        }
        let recomputed = compute_ledger_entry_hash(tenant_id, seq, &event_kind, &entity_id, created_at, &prev_hash, &payload_hash);
        if entry_hash != recomputed {
            return Ok((LedgerVerification::Invalid { first_bad_seq: seq, reason: "entry_hash digest mismatch".into() }, None));
        }
        if probe_seq == Some(seq) {
            probed_hash = Some(entry_hash);
        }
        expected_prev = entry_hash;
        expected_seq += 1;
        count += 1;
    }
    let ver = if count == 0 {
        LedgerVerification::Empty
    } else {
        LedgerVerification::Consistent { entries: count, head_hash: hex::encode(expected_prev) }
    };
    Ok((ver, probed_hash))
}

/// Streaming O(N_t) time, O(1) memory verification of a tenant's SHA-256 receipt chain.
/// Reports honest internal consistency (`Empty`, `Consistent`, or exact `Invalid { first_bad_seq, reason }`).
pub fn verify_receipt_ledger(conn: &Connection, tenant_id: &str) -> rusqlite::Result<LedgerVerification> {
    scan_receipt_ledger(conn, tenant_id, None).map(|(v, _)| v)
}

/// O(log N) primary-key rightmost-leaf lookup of the latest ledger sequence and head hash.
pub fn receipt_ledger_head(conn: &Connection, tenant_id: &str) -> rusqlite::Result<Option<(i64, String)>> {
    conn.prepare_cached(
        "SELECT seq, entry_hash FROM receipt_ledger WHERE tenant_id=?1 ORDER BY seq DESC LIMIT 1",
    )?
    .query_row(params![tenant_id], |r| {
        let seq: i64 = r.get(0)?;
        let hash: Vec<u8> = r.get(1)?;
        Ok((seq, hex::encode(hash)))
    })
    .optional()
}

/// Verifies every tenant's receipt ledger (including any orphaned tenant_id present in `receipt_ledger`).
pub fn verify_all_receipt_ledgers(conn: &Connection) -> rusqlite::Result<Vec<(String, LedgerVerification)>> {
    let mut stmt = conn.prepare(
        "SELECT id FROM tenants UNION SELECT DISTINCT tenant_id FROM receipt_ledger ORDER BY 1 ASC",
    )?;
    let tids: Vec<String> = stmt.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
    let mut out = Vec::with_capacity(tids.len());
    for tid in tids {
        let ver = verify_receipt_ledger(conn, &tid)?;
        out.push((tid, ver));
    }
    Ok(out)
}

/// Pure in-memory streaming verification of internal chain integrity + exact prefix inclusion
/// (`current_seq >= anchor_seq && H_live(anchor_seq) == anchor_hash`).
#[cfg(test)]
pub fn verify_ledger_prefix_inclusion(
    conn: &Connection, tenant_id: &str, anchor_seq: i64, anchor_hash: &[u8; 32],
) -> rusqlite::Result<AnchoredLedgerVerification> {
    if anchor_seq <= 0 {
        let ledger = verify_receipt_ledger(conn, tenant_id)?;
        return Ok(AnchoredLedgerVerification {
            ledger,
            checkpoint: CheckpointStatus::CheckpointTampered { reason: "non-positive anchor sequence".into() },
        });
    }
    let (ledger, probed) = scan_receipt_ledger(conn, tenant_id, Some(anchor_seq))?;
    let checkpoint = evaluate_anchor_against_scan(&ledger, probed, anchor_seq, anchor_hash);
    Ok(AnchoredLedgerVerification { ledger, checkpoint })
}

fn evaluate_anchor_against_scan(
    ledger: &LedgerVerification, probed: Option<[u8; 32]>, anchor_seq: i64, anchor_hash: &[u8; 32],
) -> CheckpointStatus {
    let anchor_hex = hex::encode(anchor_hash);
    match ledger {
        LedgerVerification::Invalid { .. } => CheckpointStatus::Unanchored,
        LedgerVerification::Empty => CheckpointStatus::RollbackDetected {
            anchor_seq, anchor_hash: anchor_hex, current_seq: 0, current_hash: None,
        },
        LedgerVerification::Consistent { entries, head_hash } => {
            if *entries >= anchor_seq && probed == Some(*anchor_hash) {
                CheckpointStatus::Anchored { anchor_seq, anchor_hash: anchor_hex }
            } else {
                CheckpointStatus::RollbackDetected {
                    anchor_seq, anchor_hash: anchor_hex, current_seq: *entries, current_hash: Some(head_hash.clone()),
                }
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointRecord {
    seq: i64,
    head_hash: String,
    updated_at: i64,
}

/// Rejects duplicate JSON object keys explicitly (defense against parser-differential stripping).
fn deserialize_unique_btree_map<'de, D>(de: D) -> Result<BTreeMap<String, CheckpointRecord>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct UniqueMapVisitor;
    impl<'de> serde::de::Visitor<'de> for UniqueMapVisitor {
        type Value = BTreeMap<String, CheckpointRecord>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON object with unique tenant_id keys")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(self, mut access: M) -> Result<Self::Value, M::Error> {
            let mut map = BTreeMap::new();
            while let Some((k, v)) = access.next_entry::<String, CheckpointRecord>()? {
                if map.insert(k.clone(), v).is_some() {
                    return Err(serde::de::Error::custom(format!("duplicate checkpoint key: {k}")));
                }
            }
            Ok(map)
        }
    }
    de.deserialize_map(UniqueMapVisitor)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointManifest {
    v: u8,
    #[serde(deserialize_with = "deserialize_unique_btree_map")]
    tenants: BTreeMap<String, CheckpointRecord>,
    hmac: String,
}

const CHECKPOINT_FILE_NAME: &str = "ledger-checkpoints.json";
const CHECKPOINT_LOCK_NAME: &str = "ledger-checkpoints.lock";

fn decode_hex32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 || !s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let bytes = hex::decode(s).ok()?;
    bytes.try_into().ok()
}

fn manifest_mac_payload(v: u8, tenants: &BTreeMap<String, CheckpointRecord>) -> Result<Vec<u8>, String> {
    if v != 1 { return Err(format!("unsupported checkpoint manifest version: {v}")); }
    let mut buf = Vec::with_capacity(64 + tenants.len() * 80);
    buf.extend_from_slice(b"yori.ledger.ckpt.manifest.v1\0");
    buf.push(v);
    let count = u32::try_from(tenants.len()).map_err(|_| "too many checkpoint tenants".to_string())?;
    buf.extend_from_slice(&count.to_be_bytes());
    for (tid, rec) in tenants {
        if rec.seq <= 0 { return Err(format!("non-positive checkpoint seq for tenant {tid}")); }
        let hash = decode_hex32(&rec.head_hash).ok_or_else(|| format!("invalid checkpoint head_hash for tenant {tid}"))?;
        let tlen = u32::try_from(tid.len()).map_err(|_| "tenant_id too long".to_string())?;
        buf.extend_from_slice(&tlen.to_be_bytes());
        buf.extend_from_slice(tid.as_bytes());
        buf.extend_from_slice(&(rec.seq as u64).to_be_bytes());
        buf.extend_from_slice(&hash);
        buf.extend_from_slice(&rec.updated_at.to_be_bytes());
    }
    Ok(buf)
}

fn sign_manifest(tenants: BTreeMap<String, CheckpointRecord>, auth_secret: &str) -> Result<CheckpointManifest, String> {
    let payload = manifest_mac_payload(1, &tenants)?;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, auth_secret.as_bytes());
    let tag = ring::hmac::sign(&key, &payload);
    Ok(CheckpointManifest { v: 1, tenants, hmac: hex::encode(tag.as_ref()) })
}

enum ManifestLoad {
    Absent,
    Valid(CheckpointManifest),
    Tampered(String),
}

fn load_and_verify_manifest(data_dir: &Path, auth_secret: &str) -> Result<ManifestLoad, String> {
    let path = data_dir.join(CHECKPOINT_FILE_NAME);
    let raw = match std::fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(ManifestLoad::Absent),
        Err(e) => return Err(format!("Failed to read detached checkpoint {}: {e}", path.display())),
    };
    let manifest: CheckpointManifest = match serde_json::from_slice(&raw) {
        Ok(m) => m,
        Err(e) => return Ok(ManifestLoad::Tampered(format!("malformed checkpoint manifest: {e}"))),
    };
    let Some(sig) = decode_hex32(&manifest.hmac) else {
        return Ok(ManifestLoad::Tampered("invalid checkpoint manifest HMAC encoding".into()));
    };
    let payload = match manifest_mac_payload(manifest.v, &manifest.tenants) {
        Ok(p) => p,
        Err(e) => return Ok(ManifestLoad::Tampered(e)),
    };
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, auth_secret.as_bytes());
    if ring::hmac::verify(&key, &payload, &sig).is_err() {
        return Ok(ManifestLoad::Tampered("checkpoint manifest HMAC mismatch (tampered or rotated auth_secret)".into()));
    }
    Ok(ManifestLoad::Valid(manifest))
}

fn acquire_checkpoint_lock(data_dir: &Path, exclusive: bool) -> Result<Option<std::fs::File>, String> {
    let lock_path = data_dir.join(CHECKPOINT_LOCK_NAME);
    if !exclusive && !lock_path.exists() {
        return Ok(None);
    }
    if exclusive {
        std::fs::create_dir_all(data_dir).map_err(|e| format!("Failed to create data_dir: {e}"))?;
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true).write(true).create(exclusive);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = match opts.open(&lock_path) {
        Ok(f) => f,
        Err(e) if !exclusive && e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("Failed to open checkpoint lock {}: {e}", lock_path.display())),
    };
    let lock_res = if exclusive { file.lock() } else { file.lock_shared() };
    lock_res.map_err(|e| format!("Failed to acquire checkpoint lock: {e}"))?;
    Ok(Some(file))
}

fn evaluate_manifest_checkpoint(
    conn: &Connection, tenant_id: &str, manifest_load: &ManifestLoad,
) -> Result<AnchoredLedgerVerification, String> {
    let anchor = match manifest_load {
        ManifestLoad::Valid(m) => m.tenants.get(tenant_id).and_then(|r| decode_hex32(&r.head_hash).map(|h| (r.seq, h))),
        _ => None,
    };
    let (ledger, probed) = scan_receipt_ledger(conn, tenant_id, anchor.map(|(s, _)| s))
        .map_err(|e| format!("Ledger verification failed for {tenant_id}: {e}"))?;
    let checkpoint = match manifest_load {
        ManifestLoad::Absent => CheckpointStatus::Unanchored,
        ManifestLoad::Tampered(reason) => CheckpointStatus::CheckpointTampered { reason: reason.clone() },
        ManifestLoad::Valid(_) => match anchor {
            Some((aseq, ahash)) => evaluate_anchor_against_scan(&ledger, probed, aseq, &ahash),
            None => CheckpointStatus::Unanchored,
        },
    };
    Ok(AnchoredLedgerVerification { ledger, checkpoint })
}

/// Verifies a tenant's SHA-256 receipt ledger AND its detached HMAC-authenticated checkpoint manifest.
/// Internal chain corruption (`Invalid`) always takes precedence; checkpoint tamper fails closed.
pub fn verify_receipt_ledger_with_checkpoint(
    conn: &Connection, tenant_id: &str, data_dir: &Path, auth_secret: &str,
) -> Result<AnchoredLedgerVerification, String> {
    let _lock = acquire_checkpoint_lock(data_dir, false)?;
    let manifest_load = load_and_verify_manifest(data_dir, auth_secret)?;
    evaluate_manifest_checkpoint(conn, tenant_id, &manifest_load)
}

/// Verifies every tenant across SQLite `tenants`, `receipt_ledger`, AND the detached checkpoint manifest
/// so deleting a tenant + its ledger rows cannot hide a rollback.
pub fn verify_all_receipt_ledgers_with_checkpoints(
    conn: &Connection, data_dir: &Path, auth_secret: &str,
) -> Result<Vec<(String, AnchoredLedgerVerification)>, String> {
    let _lock = acquire_checkpoint_lock(data_dir, false)?;
    let manifest_load = load_and_verify_manifest(data_dir, auth_secret)?;
    let mut tids = BTreeSet::<String>::new();
    {
        let mut stmt = conn
            .prepare("SELECT id FROM tenants UNION SELECT DISTINCT tenant_id FROM receipt_ledger")
            .map_err(|e| format!("Failed to enumerate tenants: {e}"))?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| format!("Failed to query tenants: {e}"))?;
        for r in rows {
            tids.insert(r.map_err(|e| format!("Failed to read tenant_id: {e}"))?);
        }
    }
    if let ManifestLoad::Valid(ref m) = manifest_load {
        for k in m.tenants.keys() { tids.insert(k.clone()); }
    }
    tids.into_iter()
        .map(|tid| evaluate_manifest_checkpoint(conn, &tid, &manifest_load).map(|v| (tid, v)))
        .collect()
}

/// Cross-process serialized monotonic checkpoint advancement under `<data_dir>/ledger-checkpoints.lock`.
/// Refuses to overwrite a higher, divergent, or tampered checkpoint unless `allow_reanchor` is explicitly true (CLI-only).
pub fn advance_ledger_checkpoint(
    conn: &Connection, data_dir: &Path, auth_secret: &str, tenant_id: &str, now_ms: i64, allow_reanchor: bool,
) -> Result<AnchoredLedgerVerification, String> {
    if auth_secret.trim().len() < 16 {
        return Err("Refusing to sign ledger checkpoint: auth_secret is unset or shorter than 16 bytes".into());
    }
    let _lock = acquire_checkpoint_lock(data_dir, true)?;
    let mut tenants_map = match load_and_verify_manifest(data_dir, auth_secret)? {
        ManifestLoad::Absent => BTreeMap::new(),
        ManifestLoad::Valid(m) => m.tenants,
        ManifestLoad::Tampered(reason) => {
            if allow_reanchor { BTreeMap::new() }
            else { return Err(format!("Refusing to overwrite checkpoint manifest ({reason}); inspect and reanchor via CLI if intentional")); }
        }
    };
    let prior = tenants_map.get(tenant_id).cloned();
    let prior_anchor = prior.as_ref().and_then(|r| decode_hex32(&r.head_hash).map(|h| (r.seq, h)));
    let (ledger, probed) = scan_receipt_ledger(conn, tenant_id, prior_anchor.map(|(s, _)| s))
        .map_err(|e| format!("Ledger verification failed: {e}"))?;

    match &ledger {
        LedgerVerification::Invalid { first_bad_seq, reason } => {
            Err(format!("Refusing to checkpoint invalid ledger for {tenant_id} at seq {first_bad_seq}: {reason}"))
        }
        LedgerVerification::Empty => {
            if let Some((pseq, _)) = prior_anchor {
                if !allow_reanchor {
                    return Err(format!("Rollback detected for {tenant_id}: live ledger is empty but checkpoint pins seq {pseq}"));
                }
                tenants_map.remove(tenant_id);
                let signed = sign_manifest(tenants_map, auth_secret)?;
                let bytes = serde_json::to_vec_pretty(&signed).map_err(|e| e.to_string())?;
                crate::config::write_private_file(&data_dir.join(CHECKPOINT_FILE_NAME), &bytes).map_err(|e| e.to_string())?;
            }
            Ok(AnchoredLedgerVerification { ledger, checkpoint: CheckpointStatus::Unanchored })
        }
        LedgerVerification::Consistent { entries, head_hash } => {
            if let Some((pseq, phash)) = prior_anchor {
                let included = *entries >= pseq && probed == Some(phash);
                if !included && !allow_reanchor {
                    return Err(format!(
                        "Rollback or history fork detected for {tenant_id}: checkpoint pins seq {pseq} ({}), live DB is at seq {entries}",
                        hex::encode(phash)
                    ));
                }
                if included && *entries == pseq {
                    return Ok(AnchoredLedgerVerification {
                        ledger: ledger.clone(),
                        checkpoint: CheckpointStatus::Anchored { anchor_seq: pseq, anchor_hash: hex::encode(phash) },
                    });
                }
            }
            tenants_map.insert(tenant_id.to_string(), CheckpointRecord {
                seq: *entries,
                head_hash: head_hash.clone(),
                updated_at: now_ms,
            });
            let signed = sign_manifest(tenants_map, auth_secret)?;
            let bytes = serde_json::to_vec_pretty(&signed).map_err(|e| e.to_string())?;
            crate::config::write_private_file(&data_dir.join(CHECKPOINT_FILE_NAME), &bytes).map_err(|e| e.to_string())?;
            Ok(AnchoredLedgerVerification {
                checkpoint: CheckpointStatus::Anchored { anchor_seq: *entries, anchor_hash: head_hash.clone() },
                ledger,
            })
        }
    }
}

/// Monotonically checkpoints all tenants present in SQLite (used by `yori ledger checkpoint`).
pub fn advance_all_ledger_checkpoints(
    conn: &Connection, data_dir: &Path, auth_secret: &str, now_ms: i64, allow_reanchor: bool,
) -> Result<Vec<(String, AnchoredLedgerVerification)>, String> {
    let mut stmt = conn
        .prepare("SELECT id FROM tenants UNION SELECT DISTINCT tenant_id FROM receipt_ledger ORDER BY 1 ASC")
        .map_err(|e| format!("Failed to enumerate tenants: {e}"))?;
    let tids: Vec<String> = stmt.query_map([], |r| r.get(0))
        .and_then(|rows| rows.collect())
        .map_err(|e| format!("Failed to query tenants: {e}"))?;
    let mut out = Vec::with_capacity(tids.len());
    for tid in tids {
        let res = advance_ledger_checkpoint(conn, data_dir, auth_secret, &tid, now_ms, allow_reanchor)?;
        out.push((tid, res));
    }
    Ok(out)
}

/// v8: Predictable ONS e-detector Hessian state (`ons_hess`) and versioned IPW-weighted
/// router calibration (`{"v":2,"entries":...}`), resetting legacy unweighted/timeout-wedged rows.
fn ensure_v8_calibration_v2(conn: &Connection) -> rusqlite::Result<()> {
    ensure_columns(conn, "capability_calibration", &[("ons_hess", "REAL NOT NULL DEFAULT 1.0")])?;
    conn.execute(
        "UPDATE router_cal_state SET alpha_t = 0.05, scores_json = '{\"v\":2,\"entries\":[]}'
         WHERE scores_json NOT LIKE '{\"v\":2,%' AND scores_json NOT LIKE '{\"v\":3,%'",
        [],
    )?;
    Ok(())
}

/// v7: Persisted undo grace tracking (`undo_served_ms`), CUSUM recovery streak (`clean_streak`),
/// and monotonic `queued (e, 1) -> held_undo (e+1, 0)` fence support for revoked deferred rows.
fn ensure_v7_revocation_grace(conn: &Connection) -> rusqlite::Result<()> {
    ensure_columns(conn, "outbox", &[("undo_served_ms", "INTEGER NOT NULL DEFAULT 0")])?;
    ensure_columns(conn, "capability_calibration", &[("clean_streak", "INTEGER NOT NULL DEFAULT 0")])?;
    conn.execute_batch("DROP TRIGGER IF EXISTS outbox_fence;")?;
    let due = now_ms() + 60_000;
    conn.execute(
        "UPDATE outbox SET suppression_reason='held_undo', undo_served_ms=-60000,
             next_attempt_at=MAX(next_attempt_at, ?1), fence=(((fence >> 4) + 1) << 4)
         WHERE delivery_state='held' AND suppression_reason='capability_revoked'",
        params![due],
    )?;
    ensure_v5_fence_and_indexes(conn)
}

/// v6: Multi-tenant provenance, calibrated capability (Page-CUSUM), and IPW-ACI router state.
fn ensure_v6_autonomy_tables(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS claim_provenance(
             tenant_id TEXT NOT NULL DEFAULT 'default', claim_id TEXT NOT NULL, thread_id TEXT NOT NULL,
             board_id TEXT NOT NULL, ctrl_level INTEGER NOT NULL, root_id TEXT NOT NULL,
             entity_key TEXT NOT NULL DEFAULT '', attr_key TEXT NOT NULL DEFAULT '',
             observed_at INTEGER NOT NULL, superseded_by TEXT, PRIMARY KEY(tenant_id, claim_id));
         CREATE TABLE IF NOT EXISTS capability_calibration(
             tenant_id TEXT NOT NULL DEFAULT 'default', standing_key TEXT NOT NULL, n_obs INTEGER NOT NULL DEFAULT 0,
             alpha REAL NOT NULL DEFAULT 0.05, rho REAL NOT NULL DEFAULT 0.96, lambda_hat REAL NOT NULL DEFAULT 0.0,
             cusum_r REAL NOT NULL DEFAULT 1.0, losses_json TEXT NOT NULL DEFAULT '[]',
             revoked INTEGER NOT NULL DEFAULT 0, clean_streak INTEGER NOT NULL DEFAULT 0,
             updated_at INTEGER NOT NULL, PRIMARY KEY(tenant_id, standing_key));
         CREATE TABLE IF NOT EXISTS router_cal_state(
             tenant_id TEXT NOT NULL DEFAULT 'default', stratum TEXT NOT NULL, alpha_t REAL NOT NULL DEFAULT 0.05,
             scores_json TEXT NOT NULL DEFAULT '[]', updated_at INTEGER NOT NULL, PRIMARY KEY(tenant_id, stratum));",
    )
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
             OR ((NEW.fence >> 4) = (OLD.fence >> 4) + 1 AND (NEW.fence & 15) = 0 AND (OLD.fence & 15) = 1)
           )), 0)
         BEGIN SELECT RAISE(ABORT, 'illegal_outbox_fence_transition'); END;
         DROP INDEX IF EXISTS idx_outbox_fifo_cover;
         DROP INDEX IF EXISTS idx_outbox_fifo;
         CREATE INDEX IF NOT EXISTS idx_outbox_fifo_acct_cover ON outbox(
             tenant_id, channel_id, provider_account, peer_id, delivery_state, category, next_attempt_at, created_at, suppression_reason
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

fn ensure_v10_migrations(conn: &Connection) -> rusqlite::Result<()> {
    ensure_columns(conn, "outbox", &[("validation_pending_since", "INTEGER")])?;
    ensure_columns(conn, "inbound_requests", &[("ingested_media_tokens_json", "TEXT")])?;
    conn.execute_batch(
        "DROP INDEX IF EXISTS idx_outbox_fifo_cover;
         DROP INDEX IF EXISTS idx_outbox_fifo;
         CREATE INDEX IF NOT EXISTS idx_outbox_fifo_acct_cover ON outbox(
             tenant_id, channel_id, provider_account, peer_id, delivery_state, category, next_attempt_at, created_at, suppression_reason
         ) WHERE delivery_state IN ('queued', 'sending');",
    )
}

/// v15: Drop dead/dominated indexes (`idx_outbox_dispatch`, `idx_messages_thread`)
/// and add partial covering indexes for proactive thread taint, recent unbound alert lookup, and quoted receipts.
fn ensure_v15_outbox_indexes(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "DROP INDEX IF EXISTS idx_outbox_dispatch;
         DROP INDEX IF EXISTS idx_messages_thread;
         CREATE INDEX IF NOT EXISTS idx_outbox_coalesced
             ON outbox(suppression_reason) WHERE delivery_state='suppressed';
         CREATE INDEX IF NOT EXISTS idx_outbox_bound_proactive_thread ON outbox(
             tenant_id, thread_id, channel_id, sent_at, created_at
         ) WHERE message_id IS NOT NULL AND suppression_reason IS NULL
             AND delivery_state IN ('accepted','delivered')
             AND category IN ('reminder','event','digest');
         CREATE INDEX IF NOT EXISTS idx_outbox_unbound_proactive ON outbox(
             tenant_id, channel_id, provider_account, peer_id, sent_at ASC
         ) WHERE message_id IS NULL AND suppression_reason IS NULL
             AND delivery_state IN ('accepted','delivered')
             AND category IN ('reminder','event','digest');
         CREATE INDEX IF NOT EXISTS idx_outbox_peer_receipt ON outbox(
             tenant_id, channel_id, provider_account, peer_id, provider_receipt
         ) WHERE provider_receipt IS NOT NULL AND provider_receipt != '';",
    )
}

/// v16: Restore `idx_outbox_coalesced` for `fetch_represented_siblings` equality scans and use
/// `sent_at ASC` on `idx_outbox_unbound_proactive` so `ORDER BY sent_at DESC, rowid DESC` avoids temp B-tree sorting.
fn ensure_v16_index_fixes(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_outbox_coalesced
             ON outbox(suppression_reason) WHERE delivery_state='suppressed';
         DROP INDEX IF EXISTS idx_outbox_unbound_proactive;
         CREATE INDEX IF NOT EXISTS idx_outbox_unbound_proactive ON outbox(
             tenant_id, channel_id, provider_account, peer_id, sent_at ASC
         ) WHERE message_id IS NULL AND suppression_reason IS NULL
             AND delivery_state IN ('accepted','delivered')
             AND category IN ('reminder','event','digest');",
    )
}

const EPHEMERAL_AUDIO_REF_SQL: &str = "EXISTS (
               SELECT 1 FROM inbound_requests r
               WHERE r.tenant_id = media_blobs.tenant_id
                 AND json_valid(r.media_json)
                 AND EXISTS (
                     SELECT 1 FROM json_each(r.media_json) je
                     WHERE je.type = 'object'
                       AND CASE WHEN je.type = 'object' THEN json_extract(je.value, '$.token') END = media_blobs.token
                       AND CASE WHEN je.type = 'object' THEN json_extract(je.value, '$.ephemeral_audio') END = 1
                 )
           )";

fn ensure_v11_media_ephemeral(conn: &Connection) -> rusqlite::Result<()> {
    let _ = ensure_columns(conn, "media_blobs", &[("ephemeral", "INTEGER NOT NULL DEFAULT 0")])?;
    // Reconcile pre-v11 ephemeral audio recordings by exact JSON object element match (never substring instr()
    // and safe against mixed-type JSON arrays such as `["notes.amr"]`).
    let sql = format!(
        "UPDATE media_blobs SET ephemeral=1
         WHERE ephemeral=0 AND mime_type LIKE 'audio/%'
           AND {EPHEMERAL_AUDIO_REF_SQL}"
    );
    conn.execute(&sql, [])?;
    Ok(())
}

fn ensure_v12_media_and_indexes(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_messages_tenant_thread_cursor
             ON messages(tenant_id, thread_id, created_at DESC, id DESC);
         CREATE INDEX IF NOT EXISTS idx_media_blobs_expires
             ON media_blobs(expires_at, token);",
    )?;
    // Repair any long-TTL permanent audio row mis-tagged ephemeral=1 by the legacy v11 instr() migration.
    let repair_cutoff = now_ms().saturating_add(3_600_000);
    let sql = format!(
        "UPDATE media_blobs SET ephemeral=0
         WHERE ephemeral=1 AND mime_type LIKE 'audio/%' AND expires_at > ?1
           AND NOT {EPHEMERAL_AUDIO_REF_SQL}"
    );
    conn.execute(&sql, params![repair_cutoff])?;
    Ok(())
}

/// v13: Nullable `inbound_requests.is_meeting` (`NULL` = pre-v13 legacy row, `0` = explicit ordinary send, `1` = explicit meeting).
fn ensure_v13_meeting_flag(conn: &Connection) -> rusqlite::Result<()> {
    ensure_columns(conn, "inbound_requests", &[("is_meeting", "INTEGER")])?;
    Ok(())
}

/// v14: Backfill `result_summary` on historical `905d70c` interrupted question-answer rows so they are never reclaimed by Case 2b.
fn ensure_v14_interrupted_answer_cleanup(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE inbound_requests SET result_summary = error_detail
         WHERE admission_state = 'interrupted' AND result_summary IS NULL
           AND error_detail LIKE 'Question answer %'",
        [],
    )?;
    Ok(())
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
        ("validation_pending_since", "INTEGER"),
    ])?;
    ensure_columns(conn, "messages", &[("pending_rest", "TEXT"), ("turn_id", "TEXT")])?;
    ensure_columns(conn, "threads", &[("pending_message_id", "TEXT")])?;
    ensure_columns(conn, "inbound_requests", &[
        ("provider_message_id", "TEXT"),
        ("reasoning_effort", "TEXT"),
        ("ingested_media_tokens_json", "TEXT"),
    ])?;
    ensure_columns(conn, "pending_decisions", &[
        ("expected_revision", "INTEGER"),
        ("meta_json", "TEXT NOT NULL DEFAULT '{}'"),
    ])?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_outbox_due ON outbox(next_attempt_at, created_at)
             WHERE delivery_state='queued';
         CREATE INDEX IF NOT EXISTS idx_outbox_sending ON outbox(tenant_id, channel_id, category, next_attempt_at)
             WHERE delivery_state='sending';
         CREATE INDEX IF NOT EXISTS idx_outbox_held_undo ON outbox(next_attempt_at)
             WHERE delivery_state='held' AND suppression_reason='held_undo';
         CREATE INDEX IF NOT EXISTS idx_outbox_message ON outbox(message_id);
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
        static SQL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
        $conn.prepare_cached(SQL.get_or_init(|| format!($($arg)*)))
    }};
}
pub(crate) use cached_sql;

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
    #[serde(default)]
    pub undo_served_ms: i64,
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
    pub ingested_media_tokens_json: Option<String>,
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
    let tx = conn.unchecked_transaction()?;
    let changed = tx.execute("UPDATE tenants SET status=?1 WHERE id=?2", params![status, tenant_id])?;
    if changed == 1 && status != "active" {
        crate::outbound_gate::hold_tenant_outbox_rows(&tx, tenant_id, "tenant_suspended", true)?;
    }
    tx.commit()?;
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
    let held = crate::outbound_gate::hold_tenant_outbox_rows(&tx, tenant_id, "tenant_teardown", false)?;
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
    let _ = conn.prepare_cached("DELETE FROM kv_state WHERE ns=?1 AND expires_at <= ?2")?.execute(params![ns, now]);
    Ok(conn
        .prepare_cached("INSERT OR IGNORE INTO kv_state(tenant_id, ns, k, expires_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)")?
        .execute(params![tenant_id, ns, crate::auth::sha256_hex(raw_key), expires_at, now])? == 1)
}

pub(crate) fn is_kv_burned(conn: &Connection, tenant_id: &str, ns: &str, raw_key: &str, now: i64) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3 AND expires_at > ?4)",
    )?
    .query_row(params![tenant_id, ns, crate::auth::sha256_hex(raw_key), now], |r| r.get(0))
}

pub(crate) fn unburn_kv_once(conn: &Connection, tenant_id: &str, ns: &str, raw_key: &str) -> rusqlite::Result<()> {
    conn.prepare_cached("DELETE FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3")?
        .execute(params![tenant_id, ns, crate::auth::sha256_hex(raw_key)])?;
    Ok(())
}

pub(crate) fn get_kv_json<T: serde::de::DeserializeOwned>(
    conn: &Connection,
    tenant_id: &str,
    ns: &str,
    key: &str,
) -> rusqlite::Result<Option<T>> {
    let Some(raw) = conn
        .prepare_cached("SELECT val_text FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND k=?3")?
        .query_row(params![tenant_id, ns, key], |r| r.get::<_, String>(0))
        .optional()?
    else {
        return Ok(None);
    };
    serde_json::from_str::<T>(&raw)
        .map(Some)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e)))
}

pub(crate) fn put_kv_json<T: serde::Serialize>(
    conn: &Connection,
    tenant_id: &str,
    ns: &str,
    key: &str,
    val: &T,
    now: i64,
) -> rusqlite::Result<()> {
    let text = serde_json::to_string(val)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    conn.prepare_cached(
        "INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, 0, 0, ?5)
         ON CONFLICT(tenant_id, ns, k) DO UPDATE SET val_text=excluded.val_text, updated_at=excluded.updated_at",
    )?
    .execute(params![tenant_id, ns, key, text, now])?;
    Ok(())
}

pub(crate) fn list_kv_keys_with_prefix(
    conn: &Connection,
    tenant_id: &str,
    ns: &str,
    prefix: &str,
) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT k FROM kv_state WHERE tenant_id=?1 AND ns=?2 AND substr(k, 1, length(?3)) = ?3",
    )?;
    let rows = stmt.query_map(params![tenant_id, ns, prefix], |r| r.get(0))?.collect();
    rows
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

pub(crate) fn load_channel_config_obj(conn: &Connection, tenant_id: &str, channel_id: &str) -> rusqlite::Result<Value> {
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

pub fn active_threads_for_peer(
    conn: &Connection, tenant_id: &str, channel_id: &str, peer_id: &str, limit: usize,
) -> rusqlite::Result<Vec<ThreadRow>> {
    let mut stmt = cached_sql!(
        conn,
        "SELECT {THREAD_COLS} FROM threads
         WHERE tenant_id=?1 AND channel_id=?2 AND peer_id=?3 AND state IN ('active','working','waiting','paused')
         ORDER BY CASE
           WHEN state='working' OR (state='waiting' AND waiting_for LIKE 'question:%') THEN 0
           WHEN state='waiting' THEN 1
           ELSE 2 END, last_owner_at DESC, id DESC LIMIT ?4"
    )?;
    let rows = stmt.query_map(params![tenant_id, channel_id, peer_id, limit.max(1) as i64], map_thread)?.collect();
    rows
}

pub(crate) fn latest_eligible_peer_owner_at(
    conn: &Connection, tenant_id: &str, channel_id: &str, peer_id: &str,
) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached(
        "SELECT MAX(last_owner_at) FROM threads
         WHERE tenant_id=?1 AND channel_id=?2 AND peer_id=?3
           AND state IN ('active','working','waiting','paused')",
    )?
    .query_row(params![tenant_id, channel_id, peer_id], |r| r.get::<_, Option<i64>>(0))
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

pub const OTP_REDACTED_PLACEHOLDER: &str = "[verification code redacted]";

pub fn redact_otp_for_storage(text: &str) -> String {
    if is_otp_like(text) {
        OTP_REDACTED_PLACEHOLDER.into()
    } else {
        text.to_string()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ProactiveAlertRow {
    pub id: String,
    pub category: String,
    pub body: String,
    pub sent_at: i64,
    pub provider_receipt: Option<String>,
    pub media_json: String,
}

fn map_proactive_alert_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ProactiveAlertRow> {
    Ok(ProactiveAlertRow {
        id: r.get(0)?,
        category: r.get(1)?,
        body: r.get(2)?,
        sent_at: r.get(3)?,
        provider_receipt: r.get(4)?,
        media_json: r.get::<_, Option<String>>(5)?.unwrap_or_else(|| "[]".into()),
    })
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
    #[serde(skip)]
    pub(crate) is_proactive: bool,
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
           END),
           EXISTS (
             SELECT 1 FROM outbox o
             WHERE o.tenant_id=m.tenant_id AND o.channel_id=?2
               AND o.provider_account=?3 AND o.peer_id=?4
               AND o.category IN ('reminder','event','digest')
               AND (o.message_id=m.id OR (o.provider_receipt=?5 AND o.provider_receipt!='' AND o.thread_id=m.thread_id))
           )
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
            is_proactive: r.get(5)?,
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
                 AND o.dedupe_key IN (
                     'approval_rs:' || pd.tenant_id || ':' || pd.expected_revision || ':' || pd.kageha_session_id || ':' || pd.decision_id,
                     'approval_r:' || pd.tenant_id || ':' || pd.expected_revision || ':' || pd.decision_id))
                OR (pd.expected_revision IS NULL
                    AND o.dedupe_key IN (
                        'approval_s:' || pd.tenant_id || ':' || pd.kageha_session_id || ':' || pd.decision_id,
                        'approval:' || pd.tenant_id || ':' || pd.decision_id)))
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

pub(crate) enum QuotedQuestionLookup {
    NotAQuestion,
    QuotedApproval,
    DecisionNonQuestion,
    ParkedPending { thread_id: String, occ: Option<String> },
    ObsoleteOrAmbiguous,
    Exact { thread_id: String, session_id: Option<String>, question_id: String },
}

/// Resolves an inbound reply quoting an outbound decision notification (`question`, `approval`, or
/// quiet-hours expired decision rewritten to `reply`) before generic question fallback.
pub(crate) fn quoted_question_ref(
    conn: &Connection, tenant: &str, msg: &crate::channels::InboundMessage, external: &str, link: Option<&str>,
) -> rusqlite::Result<QuotedQuestionLookup> {
    let mut stmt = conn.prepare_cached(
        "SELECT category, thread_id, dedupe_key, destination_link_id FROM outbox
         WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4
           AND provider_receipt=?5 AND provider_receipt!='' AND category IN ('question','approval','reply')
           AND delivery_state IN ('accepted','delivered')
         LIMIT 2",
    )?;
    let rows = stmt
        .query_map(params![tenant, msg.channel_id, msg.provider_account, msg.peer_id, external], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, Option<String>>(2)?, r.get::<_, Option<String>>(3)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Ok(QuotedQuestionLookup::NotAQuestion);
    }
    if rows.len() > 1 {
        let any_decision = rows.iter().any(|(c, _, k, _)| {
            c != "reply" || k.as_deref().is_some_and(|dk| {
                crate::outbound_gate::is_approval_dedupe_key(dk)
                    || !matches!(crate::outbound_gate::parse_question_dedupe_key(dk, tenant, None), crate::outbound_gate::QuestionKeyParse::Malformed)
            })
        });
        return Ok(if any_decision { QuotedQuestionLookup::ObsoleteOrAmbiguous } else { QuotedQuestionLookup::NotAQuestion });
    }
    let (cat, thread_id, dedupe_key, dest_link) = &rows[0];
    let raw_key = dedupe_key.as_deref().unwrap_or("");
    if cat == "approval" {
        return Ok(QuotedQuestionLookup::QuotedApproval);
    }
    if cat == "reply" {
        if raw_key.is_empty() {
            return Ok(QuotedQuestionLookup::NotAQuestion);
        }
        if crate::outbound_gate::is_approval_dedupe_key(raw_key) {
            return Ok(QuotedQuestionLookup::DecisionNonQuestion);
        }
        return Ok(match crate::outbound_gate::parse_question_dedupe_key(raw_key, tenant, thread_id.as_deref()) {
            crate::outbound_gate::QuestionKeyParse::NonQuestion => QuotedQuestionLookup::DecisionNonQuestion,
            crate::outbound_gate::QuestionKeyParse::ParkedPending { .. }
            | crate::outbound_gate::QuestionKeyParse::Exact { .. } => QuotedQuestionLookup::ObsoleteOrAmbiguous,
            crate::outbound_gate::QuestionKeyParse::Malformed => QuotedQuestionLookup::NotAQuestion,
        });
    }
    if let (Some(dl), Some(al)) = (dest_link.as_deref().filter(|s| !s.is_empty()), link) {
        if dl != al {
            return Ok(QuotedQuestionLookup::ObsoleteOrAmbiguous);
        }
    }
    let (Some(tid), false) = (thread_id.as_deref().filter(|s| !s.is_empty()), raw_key.is_empty()) else {
        return Ok(QuotedQuestionLookup::ObsoleteOrAmbiguous);
    };
    match crate::outbound_gate::parse_question_dedupe_key(raw_key, tenant, Some(tid)) {
        crate::outbound_gate::QuestionKeyParse::NonQuestion => Ok(QuotedQuestionLookup::DecisionNonQuestion),
        crate::outbound_gate::QuestionKeyParse::ParkedPending { occ } => Ok(QuotedQuestionLookup::ParkedPending {
            thread_id: tid.to_string(),
            occ: occ.map(str::to_string),
        }),
        crate::outbound_gate::QuestionKeyParse::Malformed => Ok(QuotedQuestionLookup::ObsoleteOrAmbiguous),
        crate::outbound_gate::QuestionKeyParse::Exact { session_id, question_id } => Ok(QuotedQuestionLookup::Exact {
            thread_id: tid.to_string(),
            session_id: session_id.map(str::to_string),
            question_id: question_id.to_string(),
        }),
    }
}

/// Resolves an inbound reply quoting an unbound delivered proactive alert carrier row
/// (`message_id IS NULL`, even when `origin_session_id` pre-populated `thread_id`).
/// Excludes `coalesced_into:%` siblings while failing closed on real receipt collisions.
pub(crate) fn find_quoted_proactive_alert(
    conn: &Connection,
    tenant: &str,
    channel: &str,
    account: &str,
    peer: &str,
    external: &str,
    active_link_id: Option<&str>,
) -> rusqlite::Result<Option<ProactiveAlertRow>> {
    if external.is_empty() {
        return Ok(None);
    }
    let mut stmt = conn.prepare_cached(
        "SELECT id, category, body, sent_at, provider_receipt, media_json,
                delivery_state, suppression_reason, message_id, destination_link_id
         FROM outbox
         WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4
           AND provider_receipt=?5 AND provider_receipt!=''
           AND (suppression_reason IS NULL OR suppression_reason NOT LIKE 'coalesced_into:%')
         LIMIT 2",
    )?;
    let rows = stmt
        .query_map(params![tenant, channel, account, peer, external], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, Option<String>>(9)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.len() != 1 {
        return Ok(None);
    }
    let (id, category, body, sent_at, provider_receipt, media_json, delivery_state, suppression_reason, message_id, dest_link) = rows.into_iter().next().unwrap();
    let Some(sent_at) = sent_at else { return Ok(None); };
    let link_ok = dest_link.as_deref().filter(|s| !s.is_empty()).is_none_or(|dl| active_link_id == Some(dl));
    if !matches!(category.as_str(), "reminder" | "event" | "digest")
        || !matches!(delivery_state.as_str(), "accepted" | "delivered")
        || suppression_reason.is_some()
        || message_id.is_some()
        || body.trim().is_empty()
        || !link_ok
    {
        return Ok(None);
    }
    Ok(Some(ProactiveAlertRow {
        id,
        category,
        body,
        sent_at,
        provider_receipt,
        media_json: media_json.unwrap_or_else(|| "[]".into()),
    }))
}

/// Lists recent unbound (`message_id IS NULL`) non-empty delivered proactive alert carrier rows
/// for this verified conversation scope, ordered chronologically (`sent_at ASC`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn find_recent_proactive_alerts(
    conn: &Connection,
    tenant: &str,
    channel: &str,
    account: &str,
    peer: &str,
    active_link_id: Option<&str>,
    received_at: i64,
    max_age_ms: i64,
    limit: usize,
) -> rusqlite::Result<Vec<ProactiveAlertRow>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare_cached(
        "SELECT id, category, body, sent_at, provider_receipt, media_json
         FROM outbox
         WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4
           AND category IN ('reminder','event','digest')
           AND delivery_state IN ('accepted','delivered')
           AND suppression_reason IS NULL
           AND message_id IS NULL
           AND trim(body, ' ' || char(9) || char(10) || char(13)) != ''
           AND sent_at IS NOT NULL AND sent_at BETWEEN ?6 AND ?5
           AND (destination_link_id IS NULL OR destination_link_id = '' OR (?7 IS NOT NULL AND destination_link_id = ?7))
         ORDER BY sent_at DESC, rowid DESC",
    )?;
    let min_sent_at = received_at.saturating_sub(max_age_ms);
    let mut rows = Vec::with_capacity(limit);
    let mapped = stmt.query_map(
        params![tenant, channel, account, peer, received_at, min_sent_at, active_link_id],
        map_proactive_alert_row,
    )?;
    for item in mapped {
        let row = item?;
        if row.body.trim().is_empty() {
            continue;
        }
        rows.push(row);
        if rows.len() == limit {
            break;
        }
    }
    rows.reverse();
    Ok(rows)
}

/// Atomically binds unbound proactive alert outbox rows (`message_id IS NULL`) to a new thread,
/// overwriting any pre-populated `origin_session_id` `thread_id`, and records each as a
/// `direction='out'` transcript message at its true delivery timestamp (`sent_at`) preserving `media_json`.
/// Updates only `thread_id` and `message_id`, leaving `outbox_fence` columns untouched.
pub(crate) fn bind_proactive_alerts_tx(
    tx: &Connection,
    tenant_id: &str,
    thread_id: &str,
    channel_id: &str,
    alerts: &[ProactiveAlertRow],
) -> rusqlite::Result<usize> {
    let mut bound = 0usize;
    for alert in alerts {
        let msg_id = format!("msg_{}", uuid::Uuid::new_v4().simple());
        let changed = tx.execute(
            "UPDATE outbox SET thread_id=?1, message_id=?2
             WHERE tenant_id=?3 AND id=?4 AND message_id IS NULL
               AND category IN ('reminder','event','digest')
               AND delivery_state IN ('accepted','delivered')
               AND suppression_reason IS NULL",
            params![thread_id, msg_id, tenant_id, alert.id],
        )?;
        if changed == 1 {
            let safe_body = crate::api::handoff::redact_oauth_connect_links(&alert.body);
            tx.execute(
                "INSERT INTO messages(id, tenant_id, thread_id, channel_id, external_msg_id, direction, body, media_json, reply_to_external_id, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'out', ?6, ?7, NULL, ?8)",
                params![msg_id, tenant_id, thread_id, channel_id, alert.provider_receipt.as_deref(), safe_body, alert.media_json, alert.sent_at],
            )?;
            bound += 1;
        }
    }
    Ok(bound)
}

/// Lists proactive alerts already bound to a thread (used to reconstruct fenced context across retries).
pub(crate) fn list_bound_proactive_alerts_for_thread(
    conn: &Connection,
    tenant_id: &str,
    thread_id: &str,
) -> rusqlite::Result<Vec<ProactiveAlertRow>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, category, body, COALESCE(sent_at, created_at), provider_receipt, media_json
         FROM outbox
         WHERE tenant_id=?1 AND thread_id=?2
           AND category IN ('reminder','event','digest')
           AND delivery_state IN ('accepted','delivered')
           AND suppression_reason IS NULL
           AND message_id IS NOT NULL
         ORDER BY COALESCE(sent_at, created_at) ASC, rowid ASC",
    )?;
    let rows = stmt
        .query_map(params![tenant_id, thread_id], map_proactive_alert_row)?
        .collect();
    rows
}

/// Scoped batched effective question ID lookup restricted strictly to `threads` (no full-table scan).
pub(crate) fn list_effective_thread_questions(
    conn: &Connection, tenant_id: &str, threads: &[ThreadRow],
) -> rusqlite::Result<std::collections::HashMap<String, String>> {
    let mut out = std::collections::HashMap::with_capacity(threads.len());
    if threads.is_empty() { return Ok(out); }
    let tids_json = serde_json::to_string(&threads.iter().map(|t| t.id.as_str()).collect::<Vec<_>>())
        .unwrap_or_else(|_| "[]".into());
    let mut by_pair: std::collections::HashMap<(String, String), String> = std::collections::HashMap::new();
    let mut closed: std::collections::HashSet<(String, String)> = std::collections::HashSet::new();
    let now = now_ms();
    let mut stmt = conn.prepare_cached(
        "SELECT thread_id, kageha_session_id, decision_id, status, expires_at FROM pending_decisions
         WHERE tenant_id=?1 AND kind='question' AND trim(decision_id) NOT IN ('', 'pending')
           AND thread_id IN (SELECT value FROM json_each(?2))
         ORDER BY updated_at DESC, rowid DESC",
    )?;
    for row in stmt.query_map(params![tenant_id, tids_json], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?, r.get::<_, Option<i64>>(4)?))
    })? {
        let (tid, sid, qid, status, expires_at) = row?;
        if status == "pending" && !is_decision_expired(expires_at, now) {
            by_pair.entry((tid, sid)).or_insert(qid);
        } else {
            closed.insert((sid, qid));
        }
    }
    for t in threads {
        if let Some(qid) = by_pair.get(&(t.id.clone(), t.kageha_session_id.clone())) {
            out.insert(t.id.clone(), qid.clone());
        } else if t.state == "waiting" {
            if let Some(qid) = t.waiting_for.as_deref()
                .and_then(|w| w.strip_prefix("question:"))
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != "pending")
            {
                if !closed.contains(&(t.kageha_session_id.clone(), qid.to_string()))
                    && is_question_still_pending(conn, tenant_id, &t.id, &t.kageha_session_id, qid)?
                {
                    out.insert(t.id.clone(), qid.to_string());
                }
            }
        }
    }
    Ok(out)
}

pub(crate) fn is_decision_expired(expires_at: Option<i64>, now: i64) -> bool {
    expires_at
        .map(|e| crate::proactive::normalize_epoch_ms(e, None))
        .is_some_and(|ms| ms > 0 && now >= ms)
}

/// Shared synthetic email ID predicate excluding non-provider dedup IDs from reply threading.
pub(crate) fn is_synthetic_email_id(s: &str) -> bool {
    let t = s.trim();
    t.starts_with("email-fp:")
        || t.starts_with("poll-hash:")
        || t.starts_with("email-ev:")
        || t.starts_with("email-undated:")
}

/// Tri-state active question lookup distinguishing live, expired, and absent questions so late replies
/// to expired questions are rejected instead of falling through as fresh chat tasks.
pub(crate) enum ThreadQuestionState {
    Live { question_id: String, created_at: i64, promoted_from_occ: Option<String> },
    Expired,
    None,
}

pub(crate) fn effective_thread_question_state(
    conn: &Connection, tenant_id: &str, thread_id: &str, session_id: &str,
) -> rusqlite::Result<ThreadQuestionState> {
    let now = now_ms();
    let mut stmt = conn.prepare_cached(
        "SELECT decision_id, created_at, expires_at,
                CASE WHEN json_valid(meta_json) THEN json_extract(meta_json, '$.promoted_from_occ') ELSE NULL END
         FROM pending_decisions
         WHERE tenant_id=?1 AND thread_id=?2 AND kageha_session_id=?3
           AND kind='question' AND status='pending' AND trim(decision_id) NOT IN ('', 'pending')
         ORDER BY updated_at DESC, rowid DESC",
    )?;
    let mut saw_expired = false;
    for row in stmt.query_map(params![tenant_id, thread_id, session_id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, Option<i64>>(2)?, r.get::<_, Option<String>>(3)?))
    })? {
        let (qid, created_at, expires_at, promoted_occ) = row?;
        if !is_decision_expired(expires_at, now) {
            return Ok(ThreadQuestionState::Live {
                question_id: qid,
                created_at,
                promoted_from_occ: promoted_occ.filter(|s| !s.trim().is_empty()),
            });
        }
        saw_expired = true;
    }
    if saw_expired {
        return Ok(ThreadQuestionState::Expired);
    }
    let Some((waiting_for, updated_at)) = conn.query_row(
        "SELECT waiting_for, updated_at FROM threads WHERE tenant_id=?1 AND id=?2 AND state='waiting' AND waiting_for LIKE 'question:%'",
        params![tenant_id, thread_id],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
    ).optional()? else {
        return Ok(ThreadQuestionState::None);
    };
    let Some(qid) = waiting_for.strip_prefix("question:").map(str::trim).filter(|s| !s.is_empty() && *s != "pending") else {
        return Ok(ThreadQuestionState::None);
    };
    if is_question_still_pending(conn, tenant_id, thread_id, session_id, qid)? {
        return Ok(ThreadQuestionState::Live { question_id: qid.to_string(), created_at: updated_at, promoted_from_occ: None });
    }
    let expired_row: Option<Option<i64>> = conn.prepare_cached(
        "SELECT expires_at FROM pending_decisions
         WHERE tenant_id=?1 AND kageha_session_id=?2 AND kind='question' AND decision_id=?3 AND status='pending'",
    )?.query_row(params![tenant_id, session_id, qid], |r| r.get(0)).optional()?;
    if expired_row.is_some_and(|exp| is_decision_expired(exp, now)) {
        return Ok(ThreadQuestionState::Expired);
    }
    Ok(ThreadQuestionState::None)
}

/// Single source of truth for a thread's active non-sentinel question ID, creation timestamp,
/// and optional `promoted_from_occ` (when promoted from a specific parked `"pending"` occurrence).
pub(crate) fn effective_thread_question_with_created(
    conn: &Connection, tenant_id: &str, thread_id: &str, session_id: &str,
) -> rusqlite::Result<Option<(String, i64, Option<String>)>> {
    Ok(match effective_thread_question_state(conn, tenant_id, thread_id, session_id)? {
        ThreadQuestionState::Live { question_id, created_at, promoted_from_occ } => Some((question_id, created_at, promoted_from_occ)),
        _ => None,
    })
}

/// Single source of truth for a thread's active non-sentinel question ID.
pub(crate) fn effective_thread_question_id(
    conn: &Connection, tenant_id: &str, thread_id: &str, session_id: &str,
) -> rusqlite::Result<Option<String>> {
    Ok(effective_thread_question_with_created(conn, tenant_id, thread_id, session_id)?.map(|(id, _, _)| id))
}

/// Single canonical SQL expression for extracting a parked question's occurrence token.
pub(crate) const PARKED_OCC_SQL: &str =
    "COALESCE(NULLIF(CASE WHEN json_valid(meta_json) THEN json_extract(meta_json, '$.parked_occ') END, ''), \
     NULLIF(turn_id, ''), NULLIF(request_id, ''), id)";

pub(crate) struct LiveParkedQuestion {
    pub request_id: Option<String>,
    pub turn_id: Option<String>,
    pub detail: String,
    pub expires_at: Option<i64>,
    pub created_at: i64,
    pub occ: String,
}

/// Returns the live parked `question:pending` row for `(tenant_id, thread_id, optional session_id)` if present.
pub(crate) fn live_parked_question_row(
    conn: &Connection, tenant_id: &str, thread_id: &str, session_id: Option<&str>,
) -> rusqlite::Result<Option<LiveParkedQuestion>> {
    let sql = format!(
        "SELECT request_id, turn_id, detail, expires_at, created_at, {PARKED_OCC_SQL}
         FROM pending_decisions
         WHERE tenant_id=?1 AND thread_id=?2 AND (?3 IS NULL OR kageha_session_id=?3)
           AND kind='question' AND decision_id='pending' AND status='pending'
         ORDER BY updated_at DESC LIMIT 1"
    );
    conn.prepare_cached(&sql)?.query_row(params![tenant_id, thread_id, session_id], |r| {
        Ok(LiveParkedQuestion {
            request_id: r.get(0)?, turn_id: r.get(1)?, detail: r.get(2)?,
            expires_at: r.get(3)?, created_at: r.get(4)?, occ: r.get(5)?,
        })
    }).optional()
}

pub(crate) enum ParkedTargetResolution {
    LiveParked { occ: String },
    Promoted { question_id: String },
    Closed(&'static str),
}

/// Single transaction-scoped parked-question target resolver shared by Desk intake, router binding,
/// and turn submission.
/// Rejects unscoped legacy `None` occurrences and expired parked OR promoted rows.
pub(crate) fn resolve_parked_target_tx(
    tx: &Connection, tenant_id: &str, thread_id: &str, session_id: &str,
    target_occ: Option<&str>, now: i64,
) -> rusqlite::Result<ParkedTargetResolution> {
    let Some(expected_occ) = target_occ.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(ParkedTargetResolution::Closed("That question is no longer current — check the latest prompt or reply in Owner Desk."));
    };
    let Some(live_thr) = get_thread(tx, thread_id)?.filter(|t| t.tenant_id == tenant_id && t.kageha_session_id == session_id) else {
        return Ok(ParkedTargetResolution::Closed("This topic or session changed — refresh Owner Desk and try again."));
    };
    // Scan pending real-ID question rows: check exact `promoted_from_occ` match first (enforcing expiry),
    // and only treat an unrelated real-ID row as replacing a live parked question if it is unexpired (`C27-Suspected-3`).
    let mut promo_stmt = tx.prepare_cached(
        "SELECT decision_id, expires_at,
                CASE WHEN json_valid(meta_json) THEN json_extract(meta_json, '$.promoted_from_occ') ELSE NULL END
         FROM pending_decisions
         WHERE tenant_id=?1 AND thread_id=?2 AND kageha_session_id=?3
           AND kind='question' AND status='pending' AND trim(decision_id) NOT IN ('', 'pending')
         ORDER BY updated_at DESC, rowid DESC",
    )?;
    for row in promo_stmt.query_map(params![tenant_id, thread_id, session_id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?, r.get::<_, Option<String>>(2)?))
    })? {
        let (live_qid, exp, promoted_occ) = row?;
        if promoted_occ.as_deref().map(str::trim) == Some(expected_occ) {
            return Ok(if is_decision_expired(exp, now) {
                ParkedTargetResolution::Closed("That question has expired — refresh to check the latest status.")
            } else {
                ParkedTargetResolution::Promoted { question_id: live_qid }
            });
        }
    }
    if effective_thread_question_with_created(tx, tenant_id, thread_id, session_id)?.is_some() {
        return Ok(ParkedTargetResolution::Closed("That question was already answered or replaced — refresh to see the latest prompt."));
    }
    let is_parked_q = live_thr.state == "waiting" && live_thr.waiting_for.as_deref() == Some("question:pending");
    if !is_parked_q {
        return Ok(ParkedTargetResolution::Closed("That question is no longer open or was replaced — refresh Owner Desk to see the latest status."));
    }
    if let Some(live) = live_parked_question_row(tx, tenant_id, thread_id, Some(session_id))? {
        if live.occ != expected_occ {
            return Ok(ParkedTargetResolution::Closed("That question is no longer open or was replaced — refresh Owner Desk to see the latest status."));
        }
        if is_decision_expired(live.expires_at, now) {
            return Ok(ParkedTargetResolution::Closed("That question has expired — refresh to check the latest status."));
        }
        return Ok(ParkedTargetResolution::LiveParked { occ: live.occ });
    }
    if live_thr.last_turn_id.as_deref() == Some(expected_occ) {
        return Ok(ParkedTargetResolution::LiveParked { occ: expected_occ.to_string() });
    }
    Ok(ParkedTargetResolution::Closed("That question is no longer open or was replaced — refresh Owner Desk to see the latest status."))
}

/// Snapshots all currently open question keys (`"{thread_id}:{decision_id}"`, or occurrence-scoped
/// `"{thread_id}:pending:{occ}"` for parked placeholders) so post-arrival or replacement questions
/// can never hijack an earlier message.
pub(crate) fn list_open_question_keys_for_tenant(
    conn: &Connection, tenant_id: &str,
) -> rusqlite::Result<Vec<String>> {
    let mut keys = std::collections::HashSet::<String>::new();
    let mut parked_threads = std::collections::HashSet::<String>::new();
    let sql = format!(
        "SELECT thread_id, decision_id, {PARKED_OCC_SQL}
         FROM pending_decisions
         WHERE tenant_id=?1 AND kind='question' AND status='pending' AND trim(decision_id)!=''"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    for row in stmt.query_map([tenant_id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))? {
        let (tid, qid, occ) = row?;
        let clean = qid.trim();
        if clean == "pending" {
            parked_threads.insert(tid.clone());
            keys.insert(format!("{tid}:pending:{occ}"));
        } else {
            keys.insert(format!("{tid}:{clean}"));
        }
    }
    let mut tstmt = conn.prepare_cached(
        "SELECT id, kageha_session_id, waiting_for, last_turn_id FROM threads
         WHERE tenant_id=?1 AND state='waiting' AND waiting_for LIKE 'question:%'",
    )?;
    for row in tstmt.query_map([tenant_id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, Option<String>>(3)?)))? {
        let (tid, sid, wf, last_turn) = row?;
        let Some(qid) = wf.strip_prefix("question:").map(str::trim).filter(|s| !s.is_empty()) else { continue; };
        if qid == "pending" {
            if !parked_threads.contains(&tid) {
                if let Some(t) = last_turn.filter(|s| !s.trim().is_empty()) {
                    keys.insert(format!("{tid}:pending:{t}"));
                } else {
                    keys.insert(format!("{tid}:pending"));
                }
            }
        } else if is_question_still_pending(conn, tenant_id, &tid, &sid, qid)? {
            keys.insert(format!("{tid}:{qid}"));
        }
    }
    Ok(keys.into_iter().collect())
}

pub(crate) fn has_intake_question_snapshot(conn: &Connection, tenant_id: &str, req_id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM kv_state WHERE tenant_id=?1 AND ns='intake_q' AND k=?2)",
        params![tenant_id, req_id], |r| r.get(0),
    )
}

/// Inserts the first intake-time question snapshot immutably (`INSERT OR IGNORE`) so staging retries
/// can NEVER replace an earlier disposition with newly opened questions.
pub(crate) fn save_intake_question_snapshot(conn: &Connection, tenant_id: &str, req_id: &str, keys: &[String]) -> rusqlite::Result<()> {
    let val = serde_json::to_string(keys).unwrap_or_else(|_| "[]".into());
    let now = now_ms();
    conn.execute(
        "INSERT OR IGNORE INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at)
         VALUES (?1, 'intake_q', ?2, ?3, 0, ?4, ?5)",
        params![tenant_id, req_id, val, now + 86_400_000, now],
    )?;
    Ok(())
}

pub(crate) fn take_intake_question_snapshot(conn: &Connection, tenant_id: &str, req_id: &str) -> rusqlite::Result<Option<Vec<String>>> {
    let raw: Option<String> = conn.query_row(
        "DELETE FROM kv_state WHERE tenant_id=?1 AND ns='intake_q' AND k=?2 RETURNING val_text",
        params![tenant_id, req_id], |r| r.get(0),
    ).optional()?;
    Ok(raw.and_then(|s| serde_json::from_str::<Vec<String>>(&s).ok()))
}

pub(crate) const MAX_CHAT_ONLY_DEFERS: u32 = 80;
pub(crate) const CHAT_ONLY_DEFER_MS: i64 = 15_000;
pub(crate) const CHAT_ONLY_TIMEOUT_MSG: &str = "This message timed out while waiting for the earlier pending step — please send it again once that step is settled.";

pub(crate) fn is_chat_only_wf(wf: Option<&str>) -> bool { wf.is_some_and(|w| w == "chat_only" || w.starts_with("chat_only:")) }
pub(crate) fn is_independent_turn_wf(wf: Option<&str>) -> bool { wf.is_some_and(|w| w == "chat_only:solo" || w.starts_with("chat_only:solo:")) }
pub(crate) const ANSWER_QUESTION_WFS_SQL: &str = "'answer_question','answer_question_skip','answer_question_literal'";
pub(crate) fn is_answer_question_wf(wf: Option<&str>) -> bool { matches!(wf, Some("answer_question" | "answer_question_skip" | "answer_question_literal")) }
pub(crate) fn is_literal_answer_wf(wf: Option<&str>) -> bool { matches!(wf, Some("parked_answer" | "answer_question_literal")) }
pub(crate) fn chat_only_defer_count(wf: Option<&str>) -> u32 { wf.and_then(|w| w.rsplit_once(":d")).and_then(|(_, n)| n.parse().ok()).unwrap_or(0) }
pub(crate) fn chat_only_base_wf(wf: Option<&str>) -> &'static str { if is_independent_turn_wf(wf) { "chat_only:solo" } else { "chat_only" } }
pub(crate) fn next_chat_only_wf(wf: Option<&str>, count: u32) -> String { format!("{}:d{count}", chat_only_base_wf(wf)) }

/// Shared deferral update for `chat_only` / `chat_only:solo` turns waiting on an open question,
/// handoff, approval, or active run; never touches `attempts` so submission retry budgets stay intact.
pub(crate) fn defer_chat_only_tx(
    tx: &Connection, req_id: &str, lease_gen: i64, next_wf: &str,
    routing_bind: (&str, &str, Option<&str>, Option<&str>), now: i64,
) -> rusqlite::Result<usize> {
    let (tid, sid, local_mid, desk_err) = routing_bind;
    tx.execute(
        "UPDATE inbound_requests
         SET thread_id=?1, kageha_session_id=?2, local_message_id=COALESCE(local_message_id, ?3),
             admission_state='routing', waiting_for=?4, waiting_id=NULL,
             error_detail=COALESCE(?5, error_detail), lease_owner=NULL, lease_expires_at=0,
             next_check_at=?6, updated_at=?7
         WHERE id=?8 AND lease_generation=?9",
        params![tid, sid, local_mid, next_wf, desk_err, now + CHAT_ONLY_DEFER_MS, now, req_id, lease_gen],
    )
}

/// Returns true if the quoted external receipt refers to any outbound approval notification
/// (including resolved, quiet-hours-expired `reply` rewrites, stale warnings, or superseded revisions).
pub(crate) fn is_quoted_approval_outbox(
    conn: &Connection, tenant: &str, msg: &crate::channels::InboundMessage, external: &str,
) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare_cached(
        "SELECT category, dedupe_key FROM outbox WHERE tenant_id=?1 AND channel_id=?2
         AND provider_account=?3 AND peer_id=?4 AND provider_receipt=?5 AND provider_receipt!=''
         AND category IN ('approval','reply') LIMIT 4",
    )?;
    for row in stmt.query_map(params![tenant, msg.channel_id, msg.provider_account, msg.peer_id, external], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
    })? {
        let (cat, dk) = row?;
        if cat == "approval" || dk.as_deref().is_some_and(crate::outbound_gate::is_approval_dedupe_key) {
            return Ok(true);
        }
    }
    Ok(false)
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
    if let Some(ref req_id) = row.result_ref {
        if let Some(origin_id) = conn
            .query_row(
                "SELECT m.external_msg_id FROM inbound_requests i
                 JOIN messages m ON m.id=i.local_message_id AND m.tenant_id=i.tenant_id
                 WHERE i.id=?1 AND i.tenant_id=?2 AND m.channel_id='email' AND m.direction='in'
                   AND m.external_msg_id IS NOT NULL AND m.external_msg_id!=''
                   AND m.external_msg_id NOT LIKE 'email-fp:%' AND m.external_msg_id NOT LIKE 'poll-hash:%'
                   AND m.external_msg_id NOT LIKE 'email-ev:%' AND m.external_msg_id NOT LIKE 'email-undated:%'
                   AND i.peer_id=?3 AND i.provider_account=?4
                 LIMIT 1",
                params![req_id, row.tenant_id, row.peer_id, row.provider_account],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        {
            return Ok(Some(origin_id));
        }
    }
    conn.query_row(
        "SELECT m.external_msg_id FROM messages m LEFT JOIN inbound_requests i ON i.local_message_id=m.id
         WHERE m.tenant_id=?1 AND m.thread_id=?2 AND m.channel_id='email' AND m.direction='in'
           AND m.external_msg_id IS NOT NULL AND m.external_msg_id!=''
           AND m.external_msg_id NOT LIKE 'email-fp:%' AND m.external_msg_id NOT LIKE 'poll-hash:%'
           AND m.external_msg_id NOT LIKE 'email-ev:%' AND m.external_msg_id NOT LIKE 'email-undated:%'
           AND (i.id IS NULL OR (i.peer_id=?3 AND i.provider_account=?4))
         ORDER BY m.created_at DESC, m.rowid DESC LIMIT 1",
        params![row.tenant_id, row.thread_id, row.peer_id, row.provider_account], |r| r.get(0),
    ).optional()
}

#[cfg(test)]
pub fn create_thread(
    conn: &Connection, tenant_id: &str, channel_id: &str, peer_id: &str, kageha_session_id: &str, title: &str,
) -> rusqlite::Result<ThreadRow> {
    create_thread_at(conn, tenant_id, channel_id, peer_id, kageha_session_id, title, now_ms())
}

pub fn create_thread_at(
    conn: &Connection, tenant_id: &str, channel_id: &str, peer_id: &str, kageha_session_id: &str, title: &str, owner_at: i64,
) -> rusqlite::Result<ThreadRow> {
    let (id, now) = (format!("thr_{}", uuid::Uuid::new_v4().simple()), now_ms());
    conn.execute(
        "INSERT INTO threads(id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, updated_at, last_owner_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'active', ?7, ?8)",
        params![id, tenant_id, channel_id, peer_id, kageha_session_id, title, now, owner_at.min(now)],
    )?;
    get_thread(conn, &id).map(|t| t.expect("inserted thread"))
}

pub fn touch_thread_owner(
    conn: &Connection,
    tenant_id: &str,
    thread_id: &str,
    ts_ms: i64,
) -> rusqlite::Result<()> {
    let now = now_ms();
    let clamped = ts_ms.min(now);
    // Repair any previously stored future `last_owner_at` poison on genuine owner activity.
    conn.execute(
        "UPDATE threads
         SET last_owner_at = MAX(CASE WHEN last_owner_at > ?4 THEN 0 ELSE last_owner_at END, ?3)
         WHERE tenant_id=?1 AND id=?2",
        params![tenant_id, thread_id, clamped, now],
    )?;
    Ok(())
}

/// Consolidated transaction-scoped cleanup for per-request KV durability state.
pub(crate) fn cleanup_request_kv_tx(conn: &Connection, tenant_id: &str, req_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM kv_state WHERE tenant_id=?1 AND ns IN ('turn_deliverables','wait_prepass_seq','turn_poll_state') AND k=?2",
        params![tenant_id, req_id],
    )?;
    Ok(())
}

/// Cleans up per-request KV durability rows for all terminal requests on a thread (used by cancellation & blocked handoffs).
pub(crate) fn cleanup_terminal_thread_request_kv_tx(conn: &Connection, tenant_id: &str, thread_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM kv_state WHERE tenant_id=?1 AND ns IN ('turn_deliverables','wait_prepass_seq','turn_poll_state')
         AND k IN (
             SELECT id FROM inbound_requests
             WHERE tenant_id=?1 AND thread_id=?2
               AND admission_state IN ('finished','cancelled','rejected','interrupted')
         )",
        params![tenant_id, thread_id],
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
    undo_served_ms => r.get(i).unwrap_or(0),
);

sql_row!(map_inbound_request, INBOUND_REQUEST_COLS, InboundRequestRow, |r, i|
    id, tenant_id, channel_id, provider_account, peer_id, provider_event_id, provider_message_id,
    local_message_id, client_request_id, thread_id, kageha_session_id, turn_id, raw_text, media_json,
    reply_to_external_id, payload_json,
    ingested_media_tokens_json => r.get(i).ok().flatten(),
    admission_state, waiting_for, waiting_id, last_event_seq,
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

/// Canonical borrowed inbound intake parameters unifying channel, webhook, and Desk entry points.
pub struct InboundIntake<'a> {
    pub tenant_id: &'a str,
    pub channel_id: &'a str,
    pub provider_account: &'a str,
    pub peer_id: &'a str,
    pub sender_id: &'a str,
    pub conversation_kind: &'a str,
    pub provider_event_id: Option<&'a str>,
    pub provider_message_id: Option<&'a str>,
    pub raw_text: &'a str,
    pub media: &'a [Value],
    pub reply_to_external_id: Option<&'a str>,
    pub received_at: i64,
    pub thread_binding: Option<(&'a str, &'a str)>,
    pub reasoning_effort: Option<&'a str>,
}

impl<'a> InboundIntake<'a> {
    pub fn from_message(
        msg: &'a crate::channels::InboundMessage,
        event_id: Option<&'a str>,
        thread_binding: Option<(&'a str, &'a str)>,
    ) -> Self {
        // Persist genuine provider message IDs independently of `event_id` for email so recovery never loses them.
        let clean_ext = msg.external_msg_id.as_deref()
            .filter(|s| !(msg.channel_id == "email" && (s.starts_with("email-fp:") || s.starts_with("poll-hash:"))));
        Self {
            tenant_id: &msg.tenant_id,
            channel_id: &msg.channel_id,
            provider_account: &msg.provider_account,
            peer_id: &msg.peer_id,
            sender_id: msg.sender_id.as_deref().unwrap_or(""),
            conversation_kind: &msg.conversation_kind,
            provider_event_id: event_id.or(msg.external_msg_id.as_deref()),
            provider_message_id: if msg.channel_id == "email" { clean_ext } else { event_id.and(msg.external_msg_id.as_deref()) },
            raw_text: &msg.text,
            media: &msg.media,
            reply_to_external_id: msg.reply_to_external_id.as_deref(),
            received_at: msg.received_at,
            thread_binding,
            reasoning_effort: msg.reasoning_effort.as_deref(),
        }
    }
}

fn lookup_inbound_duplicate(
    conn: &Connection, req: &InboundIntake<'_>, clean_event: Option<&str>, clean_msg: Option<&str>,
) -> rusqlite::Result<Option<InboundRequestRow>> {
    if let Some(ev) = clean_event {
        if let Some(row) = find_inbound_by_event(conn, req.tenant_id, req.channel_id, req.provider_account, req.peer_id, ev)? {
            return Ok(Some(row));
        }
    }
    if let Some(pmid) = clean_msg {
        if let Some(row) = find_inbound_by_provider_message(conn, req.tenant_id, req.channel_id, req.provider_account, req.peer_id, pmid)? {
            return Ok(Some(row));
        }
    }
    Ok(None)
}

/// Shared insert helper for `record_inbound_intake` and `record_inbound_staging_intake`.
/// Returns `Ok(Some(id))` on new insert, `Ok(None)` when ignored due to duplicate constraint.
fn insert_inbound_row(
    conn: &Connection,
    req: &InboundIntake<'_>,
    clean_event: Option<&str>,
    admission_state: &str,
    staging_lease: Option<(&str, i64)>,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    let conv_kind = if req.conversation_kind.trim().is_empty() { "private" } else { req.conversation_kind.trim() };
    let clean_effort = req.reasoning_effort.map(str::trim).filter(|s| !s.is_empty());
    let (id, client_request_id, stored_text) = (
        format!("req_{}", uuid::Uuid::new_v4().simple()),
        format!("personal-{}", uuid::Uuid::new_v4().simple()),
        redact_otp_for_storage(req.raw_text),
    );
    let media_json = serde_json::to_string(req.media).unwrap_or_else(|_| "[]".into());
    let (bound_tid, bound_sid) = req.thread_binding.unzip();
    let (lease_owner, lease_expires_at, lease_gen): (Option<&str>, i64, i64) = match staging_lease {
        Some((owner, ttl)) => (Some(owner), now + ttl, 1),
        None => (None, 0, 0),
    };
    let inserted = conn.execute(
        "INSERT OR IGNORE INTO inbound_requests(
            id, tenant_id, channel_id, provider_account, peer_id, provider_event_id,
            client_request_id, thread_id, kageha_session_id, raw_text, media_json, reply_to_external_id,
            admission_state, lease_owner, lease_expires_at, lease_generation, next_check_at, received_at, created_at, updated_at,
            sender_id, conversation_kind, provider_message_id, reasoning_effort
         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?17,?17,?19,?20,?21,?22)",
        params![
            id, req.tenant_id, req.channel_id, req.provider_account, req.peer_id, clean_event,
            client_request_id, bound_tid, bound_sid, stored_text, media_json, req.reply_to_external_id,
            admission_state, lease_owner, lease_expires_at, lease_gen, now, req.received_at,
            req.sender_id, conv_kind, req.provider_message_id, clean_effort
        ],
    )?;
    Ok((inserted > 0).then_some(id))
}

pub fn record_inbound_intake(conn: &Connection, req: &InboundIntake<'_>) -> rusqlite::Result<IntakeOutcome> {
    let clean_event = req.provider_event_id.map(str::trim).filter(|s| !s.is_empty());
    let clean_msg = req.provider_message_id.map(str::trim).filter(|s| !s.is_empty());
    if let Some(row) = lookup_inbound_duplicate(conn, req, clean_event, clean_msg)? {
        return Ok(IntakeOutcome::Duplicate(row));
    }
    match insert_inbound_row(conn, req, clean_event, "received", None, now_ms())? {
        Some(id) => Ok(IntakeOutcome::Created(get_inbound_request(conn, &id)?.expect("inserted inbound_request"))),
        None => Ok(IntakeOutcome::Duplicate(
            lookup_inbound_duplicate(conn, req, clean_event, clean_msg)?.expect("duplicate inbound_request"),
        )),
    }
}

pub enum StagingIntakeOutcome {
    ClaimedStaging(InboundRequestRow),
    StagingInProgress,
    Duplicate(InboundRequestRow),
}

/// Atomically inserts a new inbound request in explicit `admission_state='staging'` with a fenced
/// staging lease (`lease_generation = 1`), or reclaims an expired `staging` duplicate (`lease_generation + 1`).
pub fn record_inbound_staging_intake(
    conn: &Connection, req: &InboundIntake<'_>, lease_owner: &str, lease_ttl_ms: i64, now: i64,
) -> rusqlite::Result<StagingIntakeOutcome> {
    let clean_event = req.provider_event_id.map(str::trim).filter(|s| !s.is_empty());
    let clean_msg = req.provider_message_id.map(str::trim).filter(|s| !s.is_empty());
    let reclaim_or_dup = |existing: InboundRequestRow| -> rusqlite::Result<StagingIntakeOutcome> {
        if existing.admission_state != "staging" {
            return Ok(StagingIntakeOutcome::Duplicate(existing));
        }
        let changed = conn.execute(
            "UPDATE inbound_requests
             SET lease_owner=?1, lease_expires_at=?2, lease_generation=lease_generation+1, updated_at=?3
             WHERE id=?4 AND tenant_id=?5 AND admission_state='staging'
               AND (lease_owner IS NULL OR lease_expires_at <= ?3)",
            params![lease_owner, now + lease_ttl_ms, now, existing.id, existing.tenant_id],
        )?;
        if changed == 1 {
            Ok(StagingIntakeOutcome::ClaimedStaging(
                get_inbound_request(conn, &existing.id)?.expect("reclaimed staging inbound_request"),
            ))
        } else {
            Ok(StagingIntakeOutcome::StagingInProgress)
        }
    };
    if let Some(existing) = lookup_inbound_duplicate(conn, req, clean_event, clean_msg)? {
        return reclaim_or_dup(existing);
    }
    match insert_inbound_row(conn, req, clean_event, "staging", Some((lease_owner, lease_ttl_ms)), now)? {
        Some(id) => Ok(StagingIntakeOutcome::ClaimedStaging(
            get_inbound_request(conn, &id)?.expect("inserted staging inbound_request"),
        )),
        None => reclaim_or_dup(
            lookup_inbound_duplicate(conn, req, clean_event, clean_msg)?.expect("duplicate staging inbound_request"),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn record_inbound_request(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str,
    provider_event_id: Option<&str>, raw_text: &str, media: &[Value], reply_to_external_id: Option<&str>, received_at: i64,
) -> rusqlite::Result<IntakeOutcome> {
    record_inbound_intake(conn, &InboundIntake {
        tenant_id, channel_id, provider_account, peer_id, sender_id: "", conversation_kind: "private",
        provider_event_id, provider_message_id: None, raw_text, media, reply_to_external_id, received_at,
        thread_binding: None, reasoning_effort: None,
    })
}

pub(crate) fn find_inbound_by_event(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str, provider_event_id: &str,
) -> rusqlite::Result<Option<InboundRequestRow>> {
    cached_sql!(conn, "SELECT {INBOUND_REQUEST_COLS} FROM inbound_requests WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4 AND provider_event_id=?5")?
        .query_row(params![tenant_id, channel_id, provider_account, peer_id, provider_event_id], map_inbound_request).optional()
}

pub(crate) fn find_inbound_by_provider_message(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str, provider_message_id: &str,
) -> rusqlite::Result<Option<InboundRequestRow>> {
    cached_sql!(conn, "SELECT {INBOUND_REQUEST_COLS} FROM inbound_requests WHERE tenant_id=?1 AND channel_id=?2 AND provider_account=?3 AND peer_id=?4 AND (provider_message_id=?5 OR provider_event_id=?5) ORDER BY created_at DESC, rowid DESC LIMIT 1")?
        .query_row(params![tenant_id, channel_id, provider_account, peer_id, provider_message_id], map_inbound_request).optional()
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn record_inbound_request_with_thread(
    conn: &Connection, tenant_id: &str, channel_id: &str, provider_account: &str, peer_id: &str,
    sender_id: &str, conversation_kind: &str, provider_event_id: Option<&str>, provider_message_id: Option<&str>,
    raw_text: &str, media: &[Value], reply_to_external_id: Option<&str>, received_at: i64,
    thread_binding: Option<(&str, &str)>, reasoning_effort: Option<&str>,
) -> rusqlite::Result<IntakeOutcome> {
    record_inbound_intake(conn, &InboundIntake {
        tenant_id, channel_id, provider_account, peer_id, sender_id, conversation_kind,
        provider_event_id, provider_message_id, raw_text, media, reply_to_external_id, received_at,
        thread_binding, reasoning_effort,
    })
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
    Ok(wake_waiting_request_tx(conn, tenant_id, None, &req_id, now)?.then_some(req_id))
}

pub(crate) fn clear_wait_prepass_tx(conn: &Connection, tenant_id: &str, req_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM kv_state WHERE tenant_id=?1 AND ns='wait_prepass_seq' AND k=?2",
        params![tenant_id, req_id],
    )?;
    Ok(())
}

fn wake_waiting_request_tx(
    conn: &Connection, tenant_id: &str, thread_id: Option<&str>, req_id: &str, now: i64,
) -> rusqlite::Result<bool> {
    let changed = conn.execute(
        "UPDATE inbound_requests
         SET admission_state='accepted', waiting_for=NULL, waiting_id=NULL,
             lease_owner=NULL, lease_expires_at=0, lease_generation=lease_generation+1,
             next_check_at=?1, updated_at=?1
         WHERE id=?2 AND tenant_id=?3 AND (?4 IS NULL OR thread_id=?4) AND admission_state='waiting'",
        params![now, req_id, tenant_id, thread_id],
    )?;
    if changed == 1 {
        clear_wait_prepass_tx(conn, tenant_id, req_id)?;
    }
    Ok(changed == 1)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecisionResume {
    Applied { request_id: Option<String>, legacy: bool },
    NotApplied,
}

#[allow(clippy::too_many_arguments)]
fn finalize_decision_resume(
    tx: &rusqlite::Transaction<'_>,
    thread: &ThreadRow,
    rid: Option<&str>,
    allow_legacy_wake: bool,
    exclude_request_id: Option<&str>,
    target: Option<(&crate::channels::InboundMessage, Option<&str>)>,
    owner_at: Option<i64>,
    kind: &str,
    decision_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<(Option<String>, bool)> {
    let legacy_candidate = rid.is_none()
        && allow_legacy_wake
        && !thread_has_other_continuation_owner(tx, &thread.tenant_id, &thread.id, exclude_request_id)?;
    let live_thread = if legacy_candidate {
        tx.query_row(
            "SELECT state, last_turn_id, last_event_seq FROM threads WHERE tenant_id=?1 AND id=?2",
            params![&thread.tenant_id, &thread.id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, i64>(2)?)),
        ).ok()
    } else { None };
    let legacy = legacy_candidate && live_thread.as_ref().is_some_and(|(s, _, _)| s == "waiting");
    if rid.is_some() || legacy {
        let tid = live_thread.as_ref().and_then(|(_, t, _)| t.as_deref()).or(thread.last_turn_id.as_deref());
        update_thread_state(tx, &thread.id, "working", None, tid)?;
    }
    if let (Some(id), Some((msg, link))) = (rid, target) {
        set_inbound_reply_target(tx, &thread.tenant_id, id, &msg.channel_id, &msg.provider_account, &msg.peer_id, link, now)?;
    }
    let legacy_req_id = if legacy {
        let (ch, acct, peer, link) = match target {
            Some((msg, link)) => (msg.channel_id.as_str(), msg.provider_account.as_str(), msg.peer_id.as_str(), link),
            None => (thread.channel_id.as_str(), "", thread.peer_id.as_str(), None),
        };
        let (live_turn, live_seq) = live_thread.as_ref().map_or(
            (thread.last_turn_id.as_deref(), thread.last_event_seq),
            |(_, t, s)| (t.as_deref(), *s),
        );
        let cont_id = format!("req_{}", uuid::Uuid::new_v4().simple());
        let crid = format!("legacy-resume:{}:{}:{}", thread.id, kind, decision_id.unwrap_or("pending"));
        tx.execute(
            "INSERT OR IGNORE INTO inbound_requests(
                id, tenant_id, channel_id, provider_account, peer_id, sender_id, origin_link_id,
                client_request_id, thread_id, kageha_session_id, turn_id, raw_text, media_json,
                admission_state, last_event_seq, next_check_at, received_at, created_at, updated_at
             ) VALUES (?1,?2,?3,?4,?5,'',?6,?7,?8,?9,?10,'','[]','accepted',?11,?12,?12,?12,?12)",
            params![
                cont_id, &thread.tenant_id, ch, acct, peer, link, crid,
                &thread.id, &thread.kageha_session_id, live_turn, live_seq, now
            ],
        )?;
        tx.query_row(
            "SELECT id FROM inbound_requests WHERE tenant_id=?1 AND client_request_id=?2",
            params![&thread.tenant_id, crid],
            |r| r.get::<_, String>(0),
        ).optional()?
    } else {
        None
    };
    if rid.is_some() || allow_legacy_wake {
        let owner_ts = owner_at.or_else(|| target.map(|(m, _)| m.received_at)).unwrap_or(now);
        touch_thread_owner(tx, &thread.tenant_id, &thread.id, owner_ts)?;
    }
    Ok((legacy_req_id, legacy))
}

/// Atomically resolves a revisioned approval and wakes ONLY its bound waiting request.
pub fn resume_revisioned_approval_excluding(
    tx: &rusqlite::Transaction<'_>,
    thread: &ThreadRow,
    decision_id: &str,
    expected_revision: i64,
    status: &str,
    exclude_request_id: Option<&str>,
    target: Option<(&crate::channels::InboundMessage, Option<&str>)>,
) -> rusqlite::Result<DecisionResume> {
    let now = now_ms();
    let tenant = &thread.tenant_id;
    let bound_req: Option<Option<String>> = tx
        .query_row(
            "UPDATE pending_decisions SET status=?1, updated_at=?2
             WHERE tenant_id=?3 AND thread_id=?4 AND kageha_session_id=?5
               AND kind='approval' AND decision_id=?6 AND status='pending'
               AND expected_revision IS ?7
             RETURNING request_id",
            params![status, now, tenant, &thread.id, &thread.kageha_session_id, decision_id, expected_revision],
            |r| r.get(0),
        )
        .optional()?;
    let Some(bound_req) = bound_req else {
        return Ok(DecisionResume::NotApplied);
    };
    let has_bound_parent = bound_req.is_some();
    let target_req_id = match bound_req {
        Some(req_id) => Some(req_id),
        None => tx
            .query_row(
                "SELECT id FROM inbound_requests
                 WHERE tenant_id=?1 AND thread_id=?2 AND admission_state='waiting'
                   AND waiting_for='approval' AND waiting_id=?3
                 ORDER BY updated_at DESC LIMIT 1",
                params![tenant, &thread.id, decision_id],
                |r| r.get(0),
            )
            .optional()?,
    };
    let rid = match target_req_id {
        Some(req_id) => wake_waiting_request_tx(tx, tenant, Some(&thread.id), &req_id, now)?.then_some(req_id),
        None => None,
    };
    let rev_bytes = expected_revision.to_be_bytes();
    let ev_kind = format!("decision.approval.{status}");
    let _ = append_receipt_ledger(
        tx,
        tenant,
        &ev_kind,
        decision_id,
        &[thread.id.as_bytes(), thread.kageha_session_id.as_bytes(), b"approval", status.as_bytes(), &rev_bytes],
        now,
    )?;
    let (legacy_rid, legacy) = finalize_decision_resume(
        tx, thread, rid.as_deref(), !has_bound_parent, exclude_request_id, target, None, "approval", Some(decision_id), now,
    )?;
    Ok(DecisionResume::Applied { request_id: rid.or(legacy_rid), legacy })
}

#[allow(clippy::too_many_arguments)]
pub fn resume_decision_excluding(
    tx: &rusqlite::Transaction<'_>, thread: &ThreadRow, kind: &str, decision_id: Option<&str>,
    status: &str, exclude_request_id: Option<&str>, target: Option<(&crate::channels::InboundMessage, Option<&str>)>,
    owner_at: Option<i64>,
) -> rusqlite::Result<(Option<String>, bool)> {
    let now = now_ms();
    let tenant = &thread.tenant_id;
    let rid = wake_waiting_inbound_request(tx, tenant, &thread.id, kind, decision_id, now)?;
    let decision_has_parent = if let Some(id) = decision_id {
        tx.query_row(
            "SELECT request_id FROM pending_decisions
             WHERE tenant_id=?1 AND kageha_session_id=?2 AND kind=?3 AND decision_id=?4
             ORDER BY updated_at DESC LIMIT 1",
            params![tenant, &thread.kageha_session_id, kind, id],
            |r| r.get::<_, Option<String>>(0),
        ).optional()?.flatten().is_some()
    } else {
        false
    };
    let resolved_rows = if let Some(id) = decision_id {
        resolve_pending_decision(tx, tenant, &thread.kageha_session_id, kind, id, status)?
    } else if let Some(id) = &rid {
        tx.execute(
            "UPDATE pending_decisions SET status=?1, updated_at=?2
             WHERE tenant_id=?3 AND request_id=?4 AND kind=?5 AND status='pending'",
            params![status, now, tenant, id, kind],
        )?
    } else { 0 };
    if resolved_rows > 0 {
        let entity = decision_id.or(rid.as_deref()).unwrap_or(&thread.id);
        let ev_kind = format!("decision.{kind}.{status}");
        let _ = append_receipt_ledger(
            tx, tenant, &ev_kind, entity,
            &[thread.id.as_bytes(), thread.kageha_session_id.as_bytes(), kind.as_bytes(), status.as_bytes()],
            now,
        )?;
    }
    let legacy_waiting_match = resolved_rows == 0
        && !decision_has_parent
        && decision_id.is_some_and(|id| {
            let expected = format!("{kind}:{id}");
            tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM threads WHERE tenant_id=?1 AND id=?2 AND state='waiting' AND waiting_for=?3)",
                params![tenant, thread.id, expected],
                |r| r.get::<_, bool>(0),
            ).unwrap_or(false)
        });
    let allow_legacy = !decision_has_parent && (resolved_rows > 0 || legacy_waiting_match);
    let (legacy_rid, legacy) = finalize_decision_resume(
        tx, thread, rid.as_deref(), allow_legacy, exclude_request_id, target, owner_at, kind, decision_id, now,
    )?;
    Ok((rid.or(legacy_rid), legacy))
}

/// Checks whether the thread already has another active turn/continuation owner (excluding
/// competing question/approval control rows and pre-submission received/routing rows).
pub(crate) fn thread_has_other_continuation_owner(
    conn: &Connection, tenant_id: &str, thread_id: &str, exclude_request_id: Option<&str>,
) -> rusqlite::Result<bool> {
    let sql = format!(
        "SELECT EXISTS(
            SELECT 1 FROM inbound_requests
            WHERE tenant_id=?1 AND thread_id=?2
              AND (?3 IS NULL OR id != ?3)
              AND admission_state IN ('submitting','accepted','waiting','uncertain')
              AND COALESCE(waiting_for, '') NOT IN ({ANSWER_QUESTION_WFS_SQL},'approval_approve','approval_deny')
         )"
    );
    conn.query_row(&sql, params![tenant_id, thread_id, exclude_request_id], |r| r.get(0))
}

/// Checks whether the thread currently has any active (non-terminal) inbound request.
pub fn thread_has_inbound_requests(conn: &Connection, tenant_id: &str, thread_id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM inbound_requests
            WHERE tenant_id=?1 AND thread_id=?2
              AND admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')
         )",
        params![tenant_id, thread_id],
        |r| r.get(0),
    )
}

/// Reads persisted `meta_json` for an active (`status='pending'`) question decision, if present.
pub fn get_pending_question_meta(
    conn: &Connection, tenant_id: &str, session_id: &str, qid: &str,
) -> Option<Value> {
    conn.query_row::<String, _, _>(
        "SELECT meta_json FROM pending_decisions WHERE tenant_id=?1 AND kageha_session_id=?2
           AND kind='question' AND decision_id=?3 AND status='pending'",
        params![tenant_id, session_id, qid],
        |r| r.get(0),
    ).optional().ok().flatten()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .filter(|v| v.is_object())
}

/// Canonicalizes a free-text reply against question metadata and returns `(canonical_answer, use_custom, allow_custom_false)`:
/// - Exact or case-insensitive match on declared `options` sends the exact declared option string with `use_custom = false`.
/// - When `allow_custom == false`, never sends `custom: true`.
/// - For structured `fields` questions with `allow_custom != false`, free-text replies send `custom: true`.
pub fn resolve_question_answer_meta(meta: Option<&Value>, answer_text: &str) -> (String, bool, bool) {
    let Some(meta) = meta else {
        return (answer_text.to_string(), false, false);
    };
    let allow_custom_false = meta["allow_custom"].as_bool() == Some(false);
    let trimmed = answer_text.trim();
    if let Some(arr) = meta["options"].as_array() {
        let opts: Vec<&str> = arr.iter().filter_map(Value::as_str).map(str::trim).filter(|s| !s.is_empty()).collect();
        if let Some(exact) = opts.iter().find(|o| **o == trimmed) {
            return ((*exact).to_string(), false, allow_custom_false);
        }
        if let Some(ci) = opts.iter().find(|o| o.eq_ignore_ascii_case(trimmed)) {
            return ((*ci).to_string(), false, allow_custom_false);
        }
    }
    if allow_custom_false {
        return (trimmed.to_string(), false, true);
    }
    let has_fields = meta["has_fields"].as_bool() == Some(true)
        || meta["fields"].as_array().is_some_and(|a| !a.is_empty());
    (answer_text.to_string(), has_fields, false)
}

fn merge_question_meta_values(existing: Option<&Value>, incoming: &Value) -> Value {
    let mut merged = existing.and_then(Value::as_object).cloned().unwrap_or_default();
    let existing_fields = merged.get("fields").and_then(Value::as_array).cloned().filter(|a| !a.is_empty());
    let existing_has_fields = existing_fields.is_some();
    let existing_needs_fields = merged.get("has_fields").and_then(Value::as_bool) == Some(true) && !existing_has_fields;
    let inc_obj = incoming.as_object();
    let inc_fields = inc_obj.and_then(|m| m.get("fields")).and_then(Value::as_array).filter(|a| !a.is_empty());
    let inc_has_fields = inc_fields.is_some();
    if let Some(map) = inc_obj {
        for (k, v) in map {
            if k == "fields" {
                match (&existing_fields, inc_fields) {
                    (Some(old_arr), Some(new_arr)) => {
                        let mut out = old_arr.clone();
                        for inc_f in new_arr {
                            let inc_id = inc_f.get("id").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty());
                            if let Some(id) = inc_id {
                                if let Some(slot) = out.iter_mut().find(|o| o.get("id").and_then(Value::as_str).map(str::trim) == Some(id)) {
                                    if let (Some(so), Some(io)) = (slot.as_object_mut(), inc_f.as_object()) {
                                        for (fk, fv) in io {
                                            if fk == "options" && fv.as_array().is_some_and(|a| a.is_empty()) { continue; }
                                            so.insert(fk.clone(), fv.clone());
                                        }
                                    } else {
                                        *slot = inc_f.clone();
                                    }
                                    continue;
                                }
                            }
                            out.push(inc_f.clone());
                        }
                        merged.insert("fields".into(), Value::Array(out));
                    }
                    (Some(_), None) => {}
                    (None, _) => { merged.insert(k.clone(), v.clone()); }
                }
                if let Some(arr) = merged.get_mut("fields").and_then(Value::as_array_mut) {
                    for f in arr.iter_mut() {
                        let Some(fo) = f.as_object_mut() else { continue; };
                        let id = fo.get("id").and_then(Value::as_str).map(str::trim).unwrap_or("").to_string();
                        if fo.get("type").and_then(Value::as_str).map(str::trim).unwrap_or("").is_empty() {
                            fo.insert("type".into(), json!("text"));
                        }
                        if fo.get("label").and_then(Value::as_str).map(str::trim).unwrap_or("").is_empty() && !id.is_empty() {
                            fo.insert("label".into(), json!(id));
                        }
                        if !fo.get("required").is_some_and(Value::is_boolean) {
                            fo.insert("required".into(), json!(false));
                        }
                    }
                }
                continue;
            }
            if k == "has_fields" && (existing_has_fields || existing_needs_fields) && v.as_bool() != Some(true) {
                continue;
            }
            if k == "meta_checked" && (existing_needs_fields || existing_has_fields) && !inc_has_fields {
                continue;
            }
            merged.insert(k.clone(), v.clone());
        }
    }
    if existing_has_fields || inc_has_fields {
        merged.insert("has_fields".into(), json!(true));
    } else if existing_needs_fields {
        merged.insert("has_fields".into(), json!(true));
        merged.remove("meta_checked");
    }
    Value::Object(merged)
}

/// Shared optional JSON object metadata merger used across parked-question promotion, upsert, and rendering.
/// Always normalizes through `merge_question_meta_values` so initial inserts also receive field defaults.
pub(crate) fn merge_question_meta_json(old_raw: Option<&str>, new_raw: Option<&str>) -> Option<String> {
    let old_v = old_raw.and_then(|s| serde_json::from_str::<Value>(s).ok()).filter(Value::is_object);
    let inc_v = new_raw.and_then(|s| serde_json::from_str::<Value>(s).ok()).filter(Value::is_object);
    match (old_v.as_ref(), inc_v.as_ref()) {
        (Some(o), Some(i)) => Some(merge_question_meta_values(Some(o), i).to_string()),
        (Some(o), None) => Some(merge_question_meta_values(None, o).to_string()),
        (None, Some(i)) => Some(merge_question_meta_values(None, i).to_string()),
        (None, None) => None,
    }
}

/// Atomically merges incoming question metadata into `pending_decisions.meta_json` without erasing
/// existing structured `fields` or an unresolved `has_fields: true` requirement.
/// Atomically merges incoming question metadata AND optional `expires_at` update inside one tx.
pub fn merge_pending_question_meta(
    conn: &Connection, tenant_id: &str, session_id: &str, qid: &str, incoming: &Value, expires_at: Option<i64>,
) -> rusqlite::Result<Option<Value>> {
    let tx = conn.unchecked_transaction()?;
    let row: Option<(String, Option<i64>)> = tx.prepare_cached(
        "SELECT meta_json, expires_at FROM pending_decisions
         WHERE tenant_id=?1 AND kageha_session_id=?2 AND kind='question' AND decision_id=?3 AND status='pending'",
    )?.query_row(params![tenant_id, session_id, qid], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
    let (existing, existing_exp) = match row {
        Some((meta_s, exp)) => (serde_json::from_str::<Value>(&meta_s).ok().filter(Value::is_object), exp),
        None => (None, None),
    };
    let merged_val = merge_question_meta_values(existing.as_ref(), incoming);
    let exp_changed = expires_at.is_some() && expires_at != existing_exp;
    if existing.as_ref() == Some(&merged_val) && !exp_changed {
        tx.commit()?;
        return Ok(existing);
    }
    let next_str = serde_json::to_string(&merged_val).unwrap_or_else(|_| "{}".into());
    let changed = update_pending_question_meta(&tx, tenant_id, session_id, qid, &next_str, expires_at)?;
    tx.commit()?;
    Ok((changed > 0).then_some(merged_val))
}

/// Updates `pending_decisions.meta_json` (and live `expires_at` when supplied) for a pending question,
/// materializing a missing row when a confirmed legacy thread is waiting on `question:{qid}` without a decision row yet.
pub fn update_pending_question_meta(
    conn: &Connection, tenant_id: &str, session_id: &str, qid: &str, meta_json: &str, expires_at: Option<i64>,
) -> rusqlite::Result<usize> {
    let now = now_ms();
    let updated = conn.execute(
        "UPDATE pending_decisions SET meta_json=?1, expires_at=COALESCE(?6, expires_at), updated_at=?2
         WHERE tenant_id=?3 AND kageha_session_id=?4 AND kind='question' AND decision_id=?5 AND status='pending'",
        params![meta_json, now, tenant_id, session_id, qid, expires_at],
    )?;
    if updated > 0 { return Ok(updated); }
    let waiting = format!("question:{qid}");
    let Some((tid, turn_id)): Option<(String, Option<String>)> = conn.query_row(
        "SELECT id, last_turn_id FROM threads
         WHERE tenant_id=?1 AND kageha_session_id=?2 AND state='waiting' AND waiting_for=?3
         ORDER BY updated_at DESC LIMIT 1",
        params![tenant_id, session_id, waiting],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()? else { return Ok(0); };
    if !is_question_still_pending(conn, tenant_id, &tid, session_id, qid)? { return Ok(0); }
    let id = format!("dec_{}", uuid::Uuid::new_v4().simple());
    conn.execute(
        "INSERT OR IGNORE INTO pending_decisions(id, tenant_id, request_id, thread_id, kageha_session_id, turn_id,
            kind, decision_id, detail, status, expected_revision, meta_json, expires_at, created_at, updated_at)
         VALUES (?1, ?2, NULL, ?3, ?4, ?5, 'question', ?6, '', 'pending', NULL, ?7, ?9, ?8, ?8)",
        params![id, tenant_id, tid, session_id, turn_id, qid, meta_json, now, expires_at],
    )
}

pub struct CommittedQuestionAnswer {
    pub woken_rid: Option<String>,
    pub legacy: bool,
    pub local_message_id: Option<String>,
}

/// Shared atomic commit for an accepted question answer/skip (used by inline router, Desk card, and Case 2a recovery).
/// Returns `Ok(Some(...))` when the conditional lease update matched 1 row, or `Ok(None)` when fenced.
#[allow(clippy::too_many_arguments)]
pub fn commit_accepted_question_answer(
    tx: &rusqlite::Transaction<'_>,
    thread: &ThreadRow,
    req_id: &str,
    lease_generation: i64,
    require_submitting_or_uncertain: bool,
    qid: Option<&str>,
    is_skip: bool,
    summary: &str,
    target: Option<(&crate::channels::InboundMessage, Option<&str>)>,
    owner_at: Option<i64>,
    record_desk_transcript: Option<(&str, &[Value], Option<&str>)>,
    now: i64,
) -> rusqlite::Result<Option<CommittedQuestionAnswer>> {
    let Some(raw_mid): Option<Option<String>> = tx.query_row(
        "UPDATE inbound_requests SET admission_state='finished', result_status='verified',
         waiting_for=NULL, waiting_id=NULL, result_summary=?1, lease_owner=NULL, lease_expires_at=0, updated_at=?2
         WHERE id=?3 AND lease_generation=?4
           AND (?5 = 0 OR admission_state IN ('submitting','uncertain'))
         RETURNING local_message_id",
        params![summary, now, req_id, lease_generation, i64::from(require_submitting_or_uncertain)],
        |r| r.get(0),
    ).optional()? else {
        return Ok(None);
    };
    let mut local_mid = raw_mid.filter(|s| !s.is_empty());
    if let Some((ans, media, reply_to)) = record_desk_transcript {
        if !is_skip && (!ans.trim().is_empty() || !media.is_empty()) && local_mid.is_none() {
            let mid = record_message(tx, &thread.tenant_id, &thread.id, "desk", None, "in", ans, media, reply_to)?;
            tx.execute("UPDATE inbound_requests SET local_message_id=?1 WHERE id=?2", params![mid, req_id])?;
            local_mid = Some(mid);
        }
    }
    let q_status = if is_skip { "skipped" } else { "answered" };
    let (woken_rid, legacy) = resume_decision_excluding(tx, thread, "question", qid, q_status, Some(req_id), target, owner_at)?;
    if woken_rid.is_none() {
        clear_orphaned_working_thread(tx, &thread.tenant_id, &thread.id, req_id, now)?;
    }
    Ok(Some(CommittedQuestionAnswer { woken_rid, legacy, local_message_id: local_mid }))
}

/// Single source of truth for whether `qid` is still pending (and unexpired) on `(tenant, thread, session)`.
/// Rejects empty or `"pending"` sentinel placeholders, and permits the legacy
/// `threads.waiting_for` fallback ONLY when no `pending_decisions` row exists for `qid`.
pub fn is_question_still_pending(
    conn: &Connection, tenant_id: &str, thread_id: &str, session_id: &str, qid: &str,
) -> rusqlite::Result<bool> {
    if matches!(qid.trim(), "" | "pending") {
        return Ok(false);
    }
    let pd_row: Option<(String, Option<i64>)> = conn.query_row(
        "SELECT status, expires_at FROM pending_decisions WHERE tenant_id=?1 AND kageha_session_id=?2
           AND kind='question' AND decision_id=?3",
        params![tenant_id, session_id, qid],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    match pd_row {
        Some((status, expires_at)) => Ok(status == "pending" && !is_decision_expired(expires_at, now_ms())),
        None => {
            let expected_wf = format!("question:{qid}");
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM threads WHERE tenant_id=?1 AND id=?2 AND state='waiting' AND waiting_for=?3)",
                params![tenant_id, thread_id, expected_wf],
                |r| r.get(0),
            )
        }
    }
}

/// Atomically clears an orphaned `working` thread back to `active` when no other active requests remain.
pub fn clear_orphaned_working_thread(
    conn: &Connection, tenant_id: &str, thread_id: &str, exclude_request_id: &str, now: i64,
) -> rusqlite::Result<bool> {
    Ok(conn.execute(
        "UPDATE threads SET state='active', waiting_for=NULL, last_turn_id=NULL, updated_at=?1
         WHERE tenant_id=?2 AND id=?3 AND state='working'
           AND NOT EXISTS(
               SELECT 1 FROM inbound_requests
               WHERE tenant_id=?2 AND thread_id=?3 AND id!=?4
                 AND admission_state IN ('submitting','accepted','waiting')
           )",
        params![now, tenant_id, thread_id, exclude_request_id],
    )? > 0)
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

/// Periodically recovers abandoned WhatsApp `'staging'` rows whose lease expired and whose age
/// exceeds the sidecar's retention window (20m), promoting them to `'received'` with an explicit
/// `download_error` so neither text nor error notice is ever stranded indefinitely.
pub fn recover_abandoned_staging_requests(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    let stale_staging_cutoff = now.saturating_sub(20 * 60 * 1000);
    let mut stmt = conn.prepare_cached(
        "SELECT id, tenant_id, media_json, lease_generation FROM inbound_requests
         WHERE admission_state='staging' AND updated_at <= ?1
           AND (lease_owner IS NULL OR lease_expires_at <= ?2)",
    )?;
    let abandoned: Vec<(String, String, String, i64)> = stmt
        .query_map(params![stale_staging_cutoff, now], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut recovered = 0usize;
    for (id, tid, raw_media_json, gen) in abandoned {
        let mut items = serde_json::from_str::<Vec<Value>>(&raw_media_json).unwrap_or_default();
        for item in &mut items {
            if let Some(obj) = item.as_object_mut() {
                if obj.get("token").is_none() && obj.get("download_error").is_none() {
                    obj.remove("path");
                    obj.insert("download_error".into(), json!("Attachment could not be staged before restart"));
                }
            }
        }
        let next_json = serde_json::to_string(&items).unwrap_or_else(|_| "[]".into());
        recovered += conn.execute(
            "UPDATE inbound_requests
             SET admission_state='received', media_json=?1, lease_owner=NULL, lease_expires_at=0, next_check_at=?2, updated_at=?2
             WHERE id=?3 AND tenant_id=?4 AND admission_state='staging' AND lease_generation=?5",
            params![next_json, now, id, tid, gen],
        )?;
    }
    Ok(recovered)
}

pub fn recover_expired_inbound_leases(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    let mut recovered = conn.execute(
        "UPDATE inbound_requests SET lease_owner=NULL, lease_expires_at=0, next_check_at=?1, updated_at=?1
         WHERE (admission_state IN ('received','routing','submitting','accepted','waiting','uncertain')
                OR (admission_state = 'interrupted' AND result_summary IS NULL))
           AND (lease_expires_at > 0 OR admission_state IN ('waiting','interrupted'))",
        [now],
    )?;
    // On startup, release staging leases left by any prior process so immediate sidecar retries
    // can reclaim staging instead of hitting 503 StagingInProgress for 30s.
    conn.execute(
        "UPDATE inbound_requests SET lease_owner=NULL, lease_expires_at=0
         WHERE admission_state='staging' AND lease_owner IS NOT NULL",
        [],
    )?;
    recovered += recover_abandoned_staging_requests(conn, now)?;
    let _ = conn.execute("DELETE FROM kv_state WHERE ns='intake_q' AND expires_at>0 AND expires_at<=?1", [now]);
    Ok(recovered)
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
    match get_kv_json::<Value>(conn, tenant_id, MORNING_BRIEF_KV_NS, &morning_brief_kv_key(tenant_id)) {
        Ok(v) => Ok(v.filter(Value::is_object)),
        Err(rusqlite::Error::FromSqlConversionFailure(..)) => Ok(None),
        Err(e) => Err(e),
    }
}

fn morning_brief_order_key(s: &Value) -> (&str, i64, i64) {
    (s["date_local"].as_str().unwrap_or(""), s["due_at"].as_i64().unwrap_or(0), s["created_at"].as_i64().unwrap_or(0))
}

pub fn upsert_morning_brief_snapshot(conn: &Connection, tenant_id: &str, snapshot: &Value, now: i64) -> rusqlite::Result<bool> {
    if get_morning_brief_snapshot(conn, tenant_id)?.is_some_and(|ex| morning_brief_order_key(snapshot) < morning_brief_order_key(&ex)) {
        return Ok(false);
    }
    put_kv_json(conn, tenant_id, MORNING_BRIEF_KV_NS, &morning_brief_kv_key(tenant_id), snapshot, now)?;
    Ok(true)
}

pub(crate) fn extract_input_digest(meta_json: &str) -> Option<String> {
    serde_json::from_str::<Value>(meta_json).ok()
        .and_then(|v| v["input_digest"].as_str().map(str::trim).filter(|d| !d.is_empty()).map(str::to_string))
}

fn normalize_approval_meta(raw: &str) -> Option<Value> {
    let mut v = serde_json::from_str::<Value>(raw).ok()?;
    if let Some(obj) = v.as_object_mut() {
        obj.remove("provenance");
    }
    Some(v)
}

/// Compares execution-relevant fields of two approval projections at the same revision.
/// Compares the full normalized metadata object (excluding Yori-local `provenance`), detail, and exact expiry.
pub(crate) fn approval_projection_matches(
    old_detail: &str, old_exp: Option<i64>, old_meta_json: &str,
    new_detail: &str, new_exp: Option<i64>, new_meta_json: &str,
) -> bool {
    if old_detail != new_detail || old_exp != new_exp {
        return false;
    }
    match (normalize_approval_meta(old_meta_json), normalize_approval_meta(new_meta_json)) {
        (Some(a), Some(b)) => a == b,
        _ => old_meta_json.trim() == new_meta_json.trim(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalBindingError {
    Changed(&'static str),
    Expired(&'static str),
}

impl ApprovalBindingError {
    pub fn message(self) -> &'static str {
        match self { Self::Changed(m) | Self::Expired(m) => m }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpsertDecisionOutcome {
    Inserted,
    Updated,
    Reopened,
    Unchanged,
    MarkedStale,
    Ignored,
}

#[allow(clippy::too_many_arguments)]
pub fn validate_live_approval_binding(
    conn: &Connection,
    tenant_id: &str,
    thread_id: &str,
    session_id: &str,
    approval_id: &str,
    expected_revision: i64,
    expected_digest: Option<&str>,
    expected_expires_at: Option<i64>,
    now: i64,
) -> rusqlite::Result<Result<(), ApprovalBindingError>> {
    let live: Option<(Option<i64>, String)> = conn.query_row(
        "SELECT expires_at, meta_json FROM pending_decisions
         WHERE tenant_id=?1 AND thread_id=?2 AND kageha_session_id=?3
           AND kind='approval' AND decision_id=?4 AND status='pending' AND expected_revision IS ?5",
        params![tenant_id, thread_id, session_id, approval_id, expected_revision],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    let Some((live_exp, live_meta_raw)) = live else {
        return Ok(Err(ApprovalBindingError::Changed("This approval changed or was already decided before your reply ran. Check Owner Desk.")));
    };
    let live_dig = extract_input_digest(&live_meta_raw);
    let exp_dig = expected_digest.map(str::trim).filter(|s| !s.is_empty());
    if live_exp != expected_expires_at || live_dig.as_deref() != exp_dig {
        return Ok(Err(ApprovalBindingError::Changed("This approval's details changed before your reply ran. Check Owner Desk.")));
    }
    if let Some(exp) = expected_expires_at {
        let exp_ms = crate::proactive::normalize_epoch_ms(exp, None);
        if exp_ms > 0 && now >= exp_ms {
            return Ok(Err(ApprovalBindingError::Expired("This approval has expired and was not executed.")));
        }
    }
    Ok(Ok(()))
}

/// Transactional parent-ownership fence for ALL `kind='question'` publications (both parked `"pending"`
/// AND real question IDs): prevents an older waiter from displacing a newer active parent's pending
/// question, and prevents same-turn co-waiters from ping-pong overwriting a parked question.
pub(crate) fn is_superseded_question_owner(
    conn: &Connection, tenant_id: &str, thread_id: &str, kageha_session_id: &str,
    decision_id: &str, request_id: Option<&str>, turn_id: Option<&str>,
) -> rusqlite::Result<bool> {
    let clean_rid = request_id.filter(|s| !s.is_empty());
    let mut stmt = conn.prepare_cached(
        "SELECT EXISTS(
             SELECT 1 FROM pending_decisions pd
             JOIN inbound_requests o ON o.tenant_id=pd.tenant_id AND o.id=pd.request_id
             WHERE pd.tenant_id=?1 AND pd.thread_id=?2 AND pd.kageha_session_id=?3
               AND pd.kind='question' AND pd.status='pending'
               AND pd.request_id IS NOT NULL AND pd.request_id != ''
               AND (?4 IS NULL OR pd.request_id != ?4)
               AND o.admission_state NOT IN ('finished','cancelled','rejected','interrupted')
               AND (
                   o.rowid >= COALESCE((SELECT rowid FROM inbound_requests WHERE tenant_id=?1 AND id=?4), o.rowid)
                   OR (?5 = 'pending' AND pd.decision_id = 'pending' AND ?6 IS NOT NULL AND pd.turn_id = ?6)
               )
         )",
    )?;
    stmt.query_row(params![tenant_id, thread_id, kageha_session_id, clean_rid, decision_id, turn_id], |r| r.get(0))
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_pending_decision(
    conn: &Connection, tenant_id: &str, request_id: Option<&str>, thread_id: &str, kageha_session_id: &str,
    turn_id: Option<&str>, kind: &str, decision_id: &str, detail: &str, expires_at: Option<i64>,
    expected_revision: Option<i64>, meta_json: Option<&str>,
) -> rusqlite::Result<UpsertDecisionOutcome> {
    let (id, now) = (format!("dec_{}", uuid::Uuid::new_v4().simple()), now_ms());
    let meta = meta_json.filter(|s| !s.trim().is_empty()).unwrap_or("{}");
    if kind == "question"
        && is_superseded_question_owner(conn, tenant_id, thread_id, kageha_session_id, decision_id, request_id, turn_id)?
    {
        return Ok(UpsertDecisionOutcome::Ignored);
    }
    let existing = conn.query_row(
        "SELECT status, detail, expires_at, meta_json, expected_revision, request_id, turn_id FROM pending_decisions
         WHERE tenant_id=?1 AND kageha_session_id=?2 AND kind=?3 AND decision_id=?4",
        params![tenant_id, kageha_session_id, kind, decision_id],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<i64>>(2)?, r.get::<_, String>(3)?, r.get::<_, Option<i64>>(4)?, r.get::<_, Option<String>>(5)?, r.get::<_, Option<String>>(6)?)),
    ).optional()?;

    let Some((old_status, old_detail, old_exp, old_meta_raw, old_rev, old_req_id, old_turn_id)) = existing else {
        let init_meta = if kind == "question" {
            merge_question_meta_json(None, Some(meta)).unwrap_or_else(|| "{}".into())
        } else {
            meta.to_string()
        };
        conn.execute(
            "INSERT INTO pending_decisions(id, tenant_id, request_id, thread_id, kageha_session_id, turn_id,
                kind, decision_id, detail, status, expected_revision, meta_json, expires_at, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'pending', ?10, ?11, ?12, ?13, ?14)",
            params![id, tenant_id, request_id, thread_id, kageha_session_id, turn_id, kind, decision_id, detail, expected_revision, init_meta, expires_at, now, now],
        )?;
        return Ok(UpsertDecisionOutcome::Inserted);
    };
    if matches!(old_status.as_str(), "approved" | "denied" | "answered" | "skipped") {
        return Ok(UpsertDecisionOutcome::Ignored);
    }
    if kind == "approval" {
        match (old_rev, expected_revision) {
            (Some(prev), Some(rev)) if rev < prev => return Ok(UpsertDecisionOutcome::Ignored),
            (Some(_), None) => return Ok(UpsertDecisionOutcome::Ignored),
            (Some(prev), Some(rev)) if rev == prev => {
                if !matches!(old_status.as_str(), "pending" | "resolved") { return Ok(UpsertDecisionOutcome::Ignored); }
                if approval_projection_matches(&old_detail, old_exp, &old_meta_raw, detail, expires_at, meta) {
                    if old_status == "resolved" {
                        conn.execute(
                            "UPDATE pending_decisions
                             SET status='pending', request_id=COALESCE(?1, request_id), turn_id=COALESCE(?2, turn_id), updated_at=?3
                             WHERE tenant_id=?4 AND kageha_session_id=?5 AND kind='approval' AND decision_id=?6
                               AND status='resolved' AND expected_revision=?7",
                            params![request_id, turn_id, now, tenant_id, kageha_session_id, decision_id, rev],
                        )?;
                        return Ok(UpsertDecisionOutcome::Reopened);
                    }
                    return Ok(UpsertDecisionOutcome::Unchanged);
                }
                conn.execute(
                    "UPDATE pending_decisions
                     SET status='stale',
                         meta_json=json_set(CASE WHEN json_valid(meta_json) THEN meta_json ELSE '{}' END, '$.stale_reason', 'same_revision_mutation'),
                         updated_at=?1
                     WHERE tenant_id=?2 AND kageha_session_id=?3 AND kind='approval' AND decision_id=?4
                       AND status IN ('pending','resolved') AND expected_revision=?5",
                    params![now, tenant_id, kageha_session_id, decision_id, rev],
                )?;
                return Ok(UpsertDecisionOutcome::MarkedStale);
            }
            (None, None) if old_status == "stale" => return Ok(UpsertDecisionOutcome::Ignored),
            _ => {
                let changed = conn.execute(
                    "UPDATE pending_decisions
                     SET request_id=COALESCE(?1, request_id), turn_id=COALESCE(?2, turn_id),
                         detail=?3, status='pending', expected_revision=?4, meta_json=?5, expires_at=?6, updated_at=?7
                     WHERE tenant_id=?8 AND kageha_session_id=?9 AND kind='approval' AND decision_id=?10
                       AND status NOT IN ('approved','denied')",
                    params![request_id, turn_id, detail, expected_revision, meta, expires_at, now, tenant_id, kageha_session_id, decision_id],
                )?;
                return Ok(if changed == 0 {
                    UpsertDecisionOutcome::Ignored
                } else if old_status == "resolved" && old_rev == expected_revision {
                    UpsertDecisionOutcome::Reopened
                } else {
                    UpsertDecisionOutcome::Updated
                });
            }
        }
    }
    if old_status == "stale" && expected_revision.is_none() {
        return Ok(UpsertDecisionOutcome::Ignored);
    }
    // A new parked `"pending"` occurrence (either after resolution OR with a distinct occurrence/owner while
    // the previous row is still `pending`) starts a brand-new question: never inherit old metadata or `created_at`.
    let extract_occ = |raw: &str| -> Option<String> {
        serde_json::from_str::<Value>(raw).ok()
            .and_then(|v| v.get("parked_occ").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string))
    };
    let fresh_parked = kind == "question" && decision_id == "pending" && (
        old_status != "pending"
        || match (extract_occ(&old_meta_raw), extract_occ(meta)) {
            (Some(ref o), Some(ref n)) => o != n,
            (None, Some(_)) => true,
            _ => (request_id.is_some() && old_req_id.as_deref() != request_id)
                || (turn_id.is_some() && old_turn_id.as_deref() != turn_id),
        }
    );
    let merged_q_meta = (kind == "question").then(|| {
        merge_question_meta_json((!fresh_parked).then_some(old_meta_raw.as_str()), Some(meta))
            .unwrap_or_else(|| "{}".into())
    });
    let next_meta = merged_q_meta.as_deref().unwrap_or(if meta != "{}" { meta } else { old_meta_raw.as_str() });
    let next_exp = if fresh_parked { expires_at } else { expires_at.or(old_exp) };
    if !fresh_parked && old_status == "pending" && old_detail == detail && old_exp == next_exp && old_meta_raw == next_meta {
        return Ok(UpsertDecisionOutcome::Unchanged);
    }
    let changed = conn.execute(
        "UPDATE pending_decisions
         SET id=CASE WHEN ?12 THEN ?13 ELSE id END,
             request_id=CASE WHEN ?12 THEN ?1 ELSE COALESCE(?1, request_id) END,
             turn_id=CASE WHEN ?12 THEN ?2 ELSE COALESCE(?2, turn_id) END,
             detail=?3, status='pending',
             expected_revision=CASE WHEN ?12 THEN ?4 ELSE COALESCE(?4, expected_revision) END,
             meta_json=?5, expires_at=?6,
             created_at=CASE WHEN ?12 THEN ?7 ELSE created_at END,
             updated_at=?7
         WHERE tenant_id=?8 AND kageha_session_id=?9 AND kind=?10 AND decision_id=?11
           AND status NOT IN ('approved','denied','answered','skipped')",
        params![request_id, turn_id, detail, expected_revision, next_meta, next_exp, now, tenant_id, kageha_session_id, kind, decision_id, fresh_parked, id],
    )?;
    Ok(if changed == 0 {
        UpsertDecisionOutcome::Ignored
    } else if old_status == "resolved" && !fresh_parked {
        UpsertDecisionOutcome::Reopened
    } else {
        UpsertDecisionOutcome::Updated
    })
}

#[derive(Debug, Clone)]
pub enum ScopedDecisionLookup {
    Found(Box<PendingDecisionRow>),
    Ambiguous,
    NotFound,
}

pub fn get_pending_decision_scoped(
    conn: &Connection,
    tenant_id: &str,
    kind: &str,
    decision_id: &str,
    thread_id: Option<&str>,
    session_id: Option<&str>,
) -> rusqlite::Result<ScopedDecisionLookup> {
    let tid = thread_id.map(str::trim).filter(|s| !s.is_empty());
    let sid = session_id.map(str::trim).filter(|s| !s.is_empty());
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {PENDING_DECISION_COLS} FROM pending_decisions pd
         WHERE pd.tenant_id=?1 AND pd.kind=?2 AND pd.decision_id=?3
           AND (?4 IS NULL OR pd.thread_id=?4)
           AND (?5 IS NULL OR pd.kageha_session_id=?5)
         ORDER BY CASE pd.status WHEN 'pending' THEN 0 ELSE 1 END, pd.updated_at DESC LIMIT 2"
    ))?;
    let mut rows: Vec<PendingDecisionRow> = stmt
        .query_map(params![tenant_id, kind, decision_id, tid, sid], map_pending_decision)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    match rows.len() {
        0 => Ok(ScopedDecisionLookup::NotFound),
        1 => Ok(ScopedDecisionLookup::Found(Box::new(rows.remove(0)))),
        _ if (rows[0].status == "pending" && rows[1].status == "pending")
            || (tid.is_none() && sid.is_none() && rows[0].status == rows[1].status) =>
        {
            Ok(ScopedDecisionLookup::Ambiguous)
        }
        _ => Ok(ScopedDecisionLookup::Found(Box::new(rows.remove(0)))),
    }
}

#[cfg(test)]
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

pub(crate) const PENDING_DECISION_COLS: &str = "pd.id, pd.tenant_id, pd.request_id, pd.thread_id, pd.kageha_session_id, pd.turn_id, pd.kind, pd.decision_id, pd.detail, pd.status, pd.expected_revision, pd.meta_json, pd.expires_at, pd.created_at, pd.updated_at";

pub(crate) fn map_pending_decision(r: &rusqlite::Row<'_>) -> rusqlite::Result<PendingDecisionRow> {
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
    const ENRICH_SQL: &str = "
         SELECT p.id, p.thread_id, p.channel_id, p.direction, p.body, p.media_json, p.created_at,
                CASE ir_msg.admission_state WHEN 'steered_queued' THEN 'queued' WHEN 'steered_applied' THEN 'applied' WHEN 'steer_uncertain' THEN 'unconfirmed' ELSE NULL END,
                o.delivery_state, o.provider_receipt, o.channel_id,
                CASE WHEN ir_msg.conversation_kind IN ('owner_forwarded', 'unverified') THEN ir_msg.conversation_kind ELSE NULL END,
                (SELECT ir.result_status FROM inbound_requests ir
                 WHERE ir.tenant_id = ?1 AND p.direction = 'out' AND p.turn_id IS NOT NULL AND ir.thread_id = p.thread_id AND ir.turn_id = p.turn_id AND ir.turn_id != ''
                   AND ir.admission_state NOT IN ('steered_queued', 'steered_applied', 'steer_uncertain', 'steered_cancelled')
                 ORDER BY ir.created_at DESC LIMIT 1),
                (SELECT 1 FROM inbound_requests ir
                 WHERE ir.tenant_id = ?1 AND p.direction = 'out' AND p.turn_id IS NOT NULL AND ir.thread_id = p.thread_id AND ir.turn_id = p.turn_id AND ir.turn_id != ''
                   AND ir.result_status = 'verified' AND ir.conversation_kind = 'private'
                   AND ir.admission_state NOT IN ('steered_queued', 'steered_applied', 'steer_uncertain', 'steered_cancelled')
                   AND trim(ir.raw_text) != '' LIMIT 1),
                ir_msg.id, ir_msg.provider_event_id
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
         ) ORDER BY p.created_at DESC, p.id DESC";
    let clamped = limit.clamp(1, 100);
    let clean_tid = thread_id.map(str::trim).filter(|s| !s.is_empty());
    let clean_bid = before_id.map(str::trim).filter(|s| !s.is_empty());
    let fetch_n = (clamped + 1) as i64;
    let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<Value> {
        let media_raw = r.get::<_, String>(5).unwrap_or_else(|_| "[]".into());
        let media = if media_raw == "[]" {
            Value::Array(Vec::new())
        } else {
            match serde_json::from_str::<Value>(&media_raw) {
                Ok(Value::Array(items)) => Value::Array(items.into_iter().filter(Value::is_object).collect()),
                _ => Value::Array(Vec::new()),
            }
        };
        let mut obj = json!({
            "id": r.get::<_, String>(0)?, "thread_id": r.get::<_, String>(1)?, "channel_id": r.get::<_, String>(2)?,
            "direction": r.get::<_, String>(3)?, "body": r.get::<_, String>(4)?,
            "media": media, "created_at": r.get::<_, i64>(6)?,
        });
        for (idx, key) in [(7, "steering_state"), (8, "delivery_state"), (9, "provider_receipt"), (10, "delivery_channel"), (11, "provenance"), (12, "turn_result_status"), (14, "request_id"), (15, "client_send_id")] {
            if let Some(v) = r.get::<_, Option<String>>(idx)? { obj[key] = json!(v); }
        }
        if r.get::<_, Option<i64>>(13)?.is_some() { obj["can_think_harder"] = json!(true); }
        Ok(obj)
    };
    const PAGE_COLS: &str = "SELECT id, thread_id, channel_id, direction, body, media_json, created_at, turn_id FROM messages WHERE tenant_id = ?1";
    macro_rules! page_query {
        ($cond:literal, $lim:literal, $($p:expr),+) => {{
            let mut stmt = cached_sql!(conn, "WITH page AS ({PAGE_COLS}{} ORDER BY created_at DESC, id DESC LIMIT {}){ENRICH_SQL}", $cond, $lim)?;
            let out = stmt.query_map(params![$($p),+], map_row)?.collect::<rusqlite::Result<_>>()?;
            out
        }};
    }
    let mut rows: Vec<Value> = match (clean_tid, before_ts, clean_bid) {
        (Some(tid), Some(bts), Some(bid)) => page_query!(" AND thread_id = ?2 AND (created_at, id) < (?3, ?4)", "?5", tenant_id, tid, bts, bid, fetch_n),
        (Some(tid), Some(bts), None) => page_query!(" AND thread_id = ?2 AND created_at < ?3", "?4", tenant_id, tid, bts, fetch_n),
        (Some(tid), None, _) => page_query!(" AND thread_id = ?2", "?3", tenant_id, tid, fetch_n),
        (None, Some(bts), Some(bid)) => page_query!(" AND (created_at, id) < (?2, ?3)", "?4", tenant_id, bts, bid, fetch_n),
        (None, Some(bts), None) => page_query!(" AND created_at < ?2", "?3", tenant_id, bts, fetch_n),
        (None, None, _) => page_query!("", "?2", tenant_id, fetch_n),
    };
    let has_more = rows.len() > clamped;
    if has_more { rows.truncate(clamped); }
    let next_before = has_more.then(|| rows.last().and_then(|m| Some(DeskMessageCursor {
        created_at: m["created_at"].as_i64()?, id: m["id"].as_str()?.to_string(),
    }))).flatten();
    Ok(DeskMessagesPage { messages: rows, has_more, next_before })
}

/// Resolves an authoritative originating owner prompt for "Think harder" replay ONLY when
/// `message_id` is an outbound reply bound to a `verified` completed turn whose originating
/// non-steering request had `conversation_kind = 'private'`. Any chronologically applied
/// steering amendments on that same turn are appended while preserving original attachments.
pub fn resolve_verified_replay_origin(conn: &Connection, tenant_id: &str, message_id: &str) -> rusqlite::Result<Option<(String, String, String, String)>> {
    let origin: Option<(String, String, String, String, String)> = conn.query_row(
        "SELECT m.thread_id, t.kageha_session_id, ir.raw_text, ir.media_json, m.turn_id FROM messages m
         JOIN threads t ON t.tenant_id = m.tenant_id AND t.id = m.thread_id
         JOIN inbound_requests ir ON ir.tenant_id = m.tenant_id AND ir.thread_id = m.thread_id AND ir.turn_id = m.turn_id
         WHERE m.tenant_id = ?1 AND m.id = ?2 AND m.direction = 'out' AND m.turn_id IS NOT NULL
           AND ir.result_status = 'verified' AND ir.conversation_kind = 'private'
           AND ir.admission_state NOT IN ('steered_queued', 'steered_applied', 'steer_uncertain', 'steered_cancelled')
           AND trim(ir.raw_text) != '' AND trim(t.kageha_session_id) != ''
         ORDER BY ir.created_at ASC LIMIT 1",
        params![tenant_id, message_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    ).optional()?;
    let Some((thread_id, session_id, raw_text, media_json, turn_id)) = origin else { return Ok(None); };
    let mut prompt = crate::router::strip_new_topic_directive(&raw_text).to_string();
    let steers: Vec<String> = conn.prepare_cached(
        "SELECT raw_text FROM inbound_requests
         WHERE tenant_id=?1 AND thread_id=?2 AND turn_id=?3
           AND admission_state='steered_applied' AND conversation_kind='private' AND trim(raw_text) != ''
         ORDER BY created_at ASC",
    )?.query_map(params![tenant_id, thread_id, turn_id], |r| r.get(0))?
     .collect::<rusqlite::Result<Vec<_>>>()?;
    for s in steers {
        prompt.push_str("\n\n[Additional instruction: ");
        prompt.push_str(s.trim());
        prompt.push(']');
    }
    Ok(Some((thread_id, session_id, prompt, media_json)))
}

/// Keyset-paginated snapshot of expired `media_blobs` rows `(token, tenant_id, path, expires_at)`
/// so callers can unlink files asynchronously OUTSIDE the SQLite mutex without getting stuck on
/// permanently un-deletable rows.
pub fn collect_expired_media_blobs(
    conn: &Connection, now_millis: i64, after: Option<(i64, &str)>, limit: usize,
) -> Vec<(String, String, String, i64)> {
    let lim = limit.max(1) as i64;
    match after {
        Some((after_exp, after_tok)) => conn.prepare_cached(
            "SELECT token, tenant_id, path, expires_at FROM media_blobs
             WHERE expires_at <= ?1 AND (expires_at, token) > (?2, ?3)
             ORDER BY expires_at ASC, token ASC LIMIT ?4",
        ).and_then(|mut s| s.query_map(params![now_millis, after_exp, after_tok, lim], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?.collect())
         .unwrap_or_default(),
        None => conn.prepare_cached(
            "SELECT token, tenant_id, path, expires_at FROM media_blobs
             WHERE expires_at <= ?1 ORDER BY expires_at ASC, token ASC LIMIT ?2",
        ).and_then(|mut s| s.query_map(params![now_millis, lim], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?.collect())
         .unwrap_or_default(),
    }
}

/// Deletes `media_blobs` rows whose on-disk files have already been removed outside the DB lock,
/// batched in a single SQLite transaction to avoid per-row autocommit overhead.
pub fn finalize_deleted_media_blobs(conn: &Connection, deleted: &[(String, String)]) -> usize {
    if deleted.is_empty() {
        return 0;
    }
    let Ok(tx) = conn.unchecked_transaction() else {
        return 0;
    };
    let mut removed = 0usize;
    {
        let Ok(mut stmt) = tx.prepare_cached("DELETE FROM media_blobs WHERE token=?1 AND tenant_id=?2") else {
            return 0;
        };
        for (tok, tid) in deleted {
            if stmt.execute(params![tok, tid]).unwrap_or(0) > 0 {
                removed += 1;
            }
        }
    }
    if tx.commit().is_ok() { removed } else { 0 }
}

/// Synchronous wrapper used in unit tests and CLI cleanup.
#[cfg(test)]
pub fn cleanup_expired_media_blobs(conn: &Connection, now_millis: i64, limit: usize) -> usize {
    let expired = collect_expired_media_blobs(conn, now_millis, None, limit);
    let mut deleted = Vec::with_capacity(expired.len());
    for (tok, tid, path, _) in expired {
        if matches!(std::fs::remove_file(&path), Ok(()))
            || matches!(std::fs::remove_file(&path), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        {
            deleted.push((tok, tid));
        }
    }
    finalize_deleted_media_blobs(conn, &deleted)
}

/// Reconciles `steered_queued` and unresolved expired-lease `steer_uncertain` rows stranded after
/// their thread left `working`/`waiting` OR after their target `turn_id` is no longer active
/// (e.g., parent continued under a different turn ID). Increments `lease_generation` to fence late acks.
pub fn reconcile_stranded_steered_requests(conn: &Connection, now_millis: i64) -> usize {
    conn.execute(
        "UPDATE inbound_requests SET admission_state='steer_uncertain', result_status='unconfirmed',
         error_detail='Turn finished before steer injection was confirmed', lease_owner=NULL, lease_expires_at=0,
         lease_generation=lease_generation+1, updated_at=?1
         WHERE (
             admission_state='steered_queued'
             OR (admission_state='steer_uncertain' AND error_detail IS NULL AND (lease_owner IS NULL OR lease_expires_at <= ?1))
         )
           AND (
               thread_id IS NULL
               OR NOT EXISTS (
                   SELECT 1 FROM threads t
                   WHERE t.id = inbound_requests.thread_id AND t.tenant_id = inbound_requests.tenant_id
                     AND t.state IN ('working','waiting')
               )
               OR (
                   turn_id IS NOT NULL AND turn_id != '' AND NOT EXISTS (
                       SELECT 1 FROM inbound_requests p
                       WHERE p.tenant_id = inbound_requests.tenant_id AND p.thread_id = inbound_requests.thread_id
                         AND p.id != inbound_requests.id AND p.turn_id = inbound_requests.turn_id
                         AND p.admission_state IN ('accepted','waiting')
                   )
               )
           )",
        params![now_millis],
    ).unwrap_or(0)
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

/// Resolves a pending decision only when its stored `expected_revision` and `kageha_session_id`
/// match (using SQLite `IS` so `None` matches `NULL`). For parked `"pending"` rows with `owner_scope`,
/// also fences resolution strictly to ALL available owner identifiers `(request_id, turn_id, parked_occ)`
/// so an older worker never resolves a replacement parked occurrence.
#[allow(clippy::too_many_arguments)]
pub fn resolve_pending_decision_if_revision(
    conn: &Connection, tenant_id: &str, thread_id: &str, kageha_session_id: &str,
    kind: Option<&str>, decision_id: &str, expected_revision: Option<i64>,
    owner_scope: Option<(&str, Option<&str>, Option<&str>)>, new_status: &str,
) -> rusqlite::Result<usize> {
    let (owner_req, owner_turn, owner_occ) = match owner_scope {
        Some((rid, tid, occ)) if decision_id == "pending" => (Some(rid), tid, occ),
        _ => (None, None, None),
    };
    let sql = format!(
        "UPDATE pending_decisions SET status=?1, updated_at=?2
         WHERE tenant_id=?3 AND thread_id=?4 AND kageha_session_id=?5 AND decision_id=?6
           AND (?7 IS NULL OR kind=?7) AND status IN ('pending','stale') AND expected_revision IS ?8
           AND (?9 IS NULL OR (request_id=?9 AND (?10 IS NULL OR turn_id IS NULL OR turn_id=?10))
                OR (request_id IS NULL AND ?10 IS NOT NULL AND turn_id=?10))
           AND (?11 IS NULL OR {PARKED_OCC_SQL} = ?11)"
    );
    conn.execute(
        &sql,
        params![new_status, now_ms(), tenant_id, thread_id, kageha_session_id, decision_id, kind, expected_revision, owner_req, owner_turn, owner_occ],
    )
}

/// Marks a pending decision `stale` only when its stored `expected_revision` matches
/// `expected_revision` (using SQLite `IS` so `None` matches `NULL`).
pub fn mark_pending_decision_stale(
    conn: &Connection, tenant_id: &str, kageha_session_id: &str, kind: &str, decision_id: &str, expected_revision: Option<i64>,
) -> rusqlite::Result<usize> {
    let reason = if expected_revision.is_none() { "legacy_revision" } else { "conflict" };
    conn.execute(
        "UPDATE pending_decisions
         SET status='stale',
             meta_json=json_set(CASE WHEN json_valid(meta_json) THEN meta_json ELSE '{}' END, '$.stale_reason', ?7),
             updated_at=?1
         WHERE tenant_id=?2 AND kageha_session_id=?3 AND kind=?4 AND decision_id=?5
           AND status='pending' AND expected_revision IS ?6",
        params![now_ms(), tenant_id, kageha_session_id, kind, decision_id, expected_revision, reason],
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

#[derive(Default)]
struct UsageTotals {
    tasks: i64, verified: i64, failed: i64, calls: i64, inp: i64, cached: i64, uncached_in: i64, out: i64,
    reported: i64, cache_inp: i64, cache_hits: i64, priced: i64, unpriced: i64, partial: i64,
    cost_sum: f64, wasted_in: i64, wasted_out: i64,
}

fn usage_summary_json(t: &UsageTotals) -> Value {
    let priced_ok = t.priced > 0 && t.cost_sum.is_finite();
    json!({
        "task_count": t.tasks, "verified_count": t.verified, "failed_count": t.failed,
        "total_model_calls": t.calls, "total_input_tokens": t.inp, "total_cached_tokens": t.cached,
        "total_uncached_input_tokens": t.uncached_in, "total_output_tokens": t.out,
        "cache_reported_input_tokens": t.cache_inp,
        "cache_hit_rate_pct": (t.cache_inp > 0).then(|| ((t.cache_hits as f64 / t.cache_inp as f64) * 100.0).clamp(0.0, 100.0)),
        "avg_input_tokens_per_task": (t.reported > 0).then_some(t.inp as f64 / t.reported as f64),
        "avg_output_tokens_per_task": (t.reported > 0).then_some(t.out as f64 / t.reported as f64),
        "uncached_input_tokens_per_verified_task": (t.verified > 0).then_some(t.uncached_in as f64 / t.verified as f64),
        "priced_task_count": t.priced, "unpriced_task_count": t.unpriced, "partial_usage_task_count": t.partial,
        "total_cost_usd": priced_ok.then_some(t.cost_sum),
        "avg_cost_usd_per_priced_task": priced_ok.then_some(t.cost_sum / t.priced as f64),
        "wasted_input_tokens": t.wasted_in, "wasted_output_tokens": t.wasted_out,
    })
}

/// Lightweight SQL-only summary aggregation for `/api/desk/overview` (`usage_today`),
/// avoiding `raw_text` scans, sorting, and per-task JSON deserialization on every overview poll.
pub fn query_usage_today_summary(conn: &Connection, tenant_id: &str, since_ms: i64) -> rusqlite::Result<Value> {
    let mut stmt = conn.prepare_cached(
        "SELECT
             COUNT(*),
             COALESCE(SUM(CASE WHEN st='verified' THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN st IN ('failed','interrupted','cancelled','error') THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(c), 0), COALESCE(SUM(ti), 0), COALESCE(SUM(tc), 0), COALESCE(SUM(fresh_in), 0), COALESCE(SUM(to_tok), 0),
             COALESCE(SUM(CASE WHEN ic > 0 THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN cc > 0 AND ti > 0 THEN ti ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN cc > 0 AND ti > 0 THEN tc ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN cost IS NOT NULL THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN cost IS NULL THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN c > 0 AND (ic < c OR oc < c) THEN 1 ELSE 0 END), 0),
             COALESCE(SUM(COALESCE(cost, 0.0)), 0.0),
             COALESCE(SUM(CASE WHEN st IN ('failed','interrupted','cancelled','error') THEN ti ELSE 0 END), 0),
             COALESCE(SUM(CASE WHEN st IN ('failed','interrupted','cancelled','error') THEN to_tok ELSE 0 END), 0)
         FROM (
             SELECT
                 COALESCE(result_status, admission_state) AS st,
                 CASE WHEN json_valid(usage_json) THEN COALESCE(CAST(json_extract(usage_json,'$.used_model_calls') AS INTEGER), 0) ELSE 0 END AS c,
                 CASE WHEN json_valid(usage_json) THEN COALESCE(CAST(json_extract(usage_json,'$.reported_input_tokens') AS INTEGER), 0) ELSE 0 END AS ti,
                 CASE WHEN json_valid(usage_json) THEN COALESCE(CAST(json_extract(usage_json,'$.cached_tokens') AS INTEGER), 0) ELSE 0 END AS tc,
                 CASE WHEN json_valid(usage_json) THEN COALESCE(CAST(json_extract(usage_json,'$.reported_output_tokens') AS INTEGER), 0) ELSE 0 END AS to_tok,
                 CASE WHEN json_valid(usage_json) THEN COALESCE(CAST(json_extract(usage_json,'$.input_usage_calls') AS INTEGER), 0) ELSE 0 END AS ic,
                 CASE WHEN json_valid(usage_json) THEN COALESCE(CAST(json_extract(usage_json,'$.output_usage_calls') AS INTEGER), 0) ELSE 0 END AS oc,
                 CASE WHEN json_valid(usage_json) THEN COALESCE(CAST(json_extract(usage_json,'$.cache_usage_calls') AS INTEGER), 0) ELSE 0 END AS cc,
                 CASE WHEN json_valid(usage_json) THEN MAX(0, MAX(
                     COALESCE(CAST(json_extract(usage_json,'$.reported_input_tokens') AS INTEGER), 0) - COALESCE(CAST(json_extract(usage_json,'$.cached_tokens') AS INTEGER), 0),
                     COALESCE(CAST(json_extract(usage_json,'$.reported_fresh_input_tokens') AS INTEGER), 0)
                 )) ELSE 0 END AS fresh_in,
                 CASE WHEN json_valid(usage_json) AND typeof(json_extract(usage_json,'$.cost_usd')) IN ('integer','real')
                           AND json_extract(usage_json,'$.cost_usd') >= 0.0
                      THEN CAST(json_extract(usage_json,'$.cost_usd') AS REAL) ELSE NULL END AS cost
             FROM inbound_requests
             WHERE tenant_id=?1 AND turn_id IS NOT NULL AND turn_id != ''
               AND admission_state NOT IN ('steered_queued', 'steered_applied', 'steer_uncertain', 'steered_cancelled')
               AND created_at >= ?2
         )",
    )?;
    stmt.query_row(params![tenant_id, since_ms], |r| {
        Ok(usage_summary_json(&UsageTotals {
            tasks: r.get(0)?, verified: r.get(1)?, failed: r.get(2)?, calls: r.get(3)?, inp: r.get(4)?,
            cached: r.get(5)?, uncached_in: r.get(6)?, out: r.get(7)?, reported: r.get(8)?, cache_inp: r.get(9)?,
            cache_hits: r.get(10)?, priced: r.get(11)?, unpriced: r.get(12)?, partial: r.get(13)?,
            cost_sum: r.get(14)?, wasted_in: r.get(15)?, wasted_out: r.get(16)?,
        }))
    })
}

pub fn query_usage_report(
    conn: &Connection, tenant_id: &str, window: &str, since_ms: Option<i64>, limit: usize,
) -> rusqlite::Result<Value> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, thread_id, channel_id, raw_text, COALESCE(result_status, admission_state), usage_json, created_at
         FROM inbound_requests
         WHERE tenant_id=?1 AND turn_id IS NOT NULL AND turn_id != ''
           AND admission_state NOT IN ('steered_queued', 'steered_applied', 'steer_uncertain', 'steered_cancelled')
           AND (?2 IS NULL OR created_at >= ?2)
         ORDER BY created_at DESC",
    )?;
    let (mut t, max_tasks, mut tasks) = (UsageTotals::default(), limit.min(200), Vec::new());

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

        t.tasks += 1;
        if status == "verified" { t.verified += 1; }
        else if matches!(status.as_str(), "failed" | "interrupted" | "cancelled" | "error") { t.failed += 1; t.wasted_in += ti; t.wasted_out += to; }
        t.calls += c; t.inp += ti; t.cached += tc; t.out += to; t.uncached_in += fresh_in;
        if ic > 0 { t.reported += 1; }
        if cc > 0 && ti > 0 { t.cache_inp += ti; t.cache_hits += tc; }
        if is_partial { t.partial += 1; }
        if let Some(v) = cost { t.priced += 1; t.cost_sum += v; } else { t.unpriced += 1; }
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
    Ok(json!({ "window": window, "summary": usage_summary_json(&t), "tasks": tasks }))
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
    let tx = conn.unchecked_transaction()?;
    {
        // Defense in depth: SQL delete enforces both authoritative audio/* MIME and original ephemeral retention policy.
        let mut del = tx.prepare_cached("DELETE FROM media_blobs WHERE token=?1 AND tenant_id=?2 AND mime_type LIKE 'audio/%' AND ephemeral=1")?;
        for &tok in tokens { del.execute(params![tok, tenant_id])?; }
    }
    let burn_table = |select_sql: &str, update_sql: &str, row_id: &str, with_ts: bool| -> rusqlite::Result<()> {
        if let Some(raw) = tx.prepare_cached(select_sql)?.query_row(params![row_id, tenant_id], |r| r.get::<_, String>(0)).optional()? {
            if let Some(updated) = mark_tokens_burned_in_media_json(&raw, tokens, burned_at) {
                let mut st = tx.prepare_cached(update_sql)?;
                if with_ts { st.execute(params![updated, burned_at, row_id, tenant_id])?; }
                else { st.execute(params![updated, row_id, tenant_id])?; }
            }
        }
        Ok(())
    };
    burn_table(
        "SELECT media_json FROM inbound_requests WHERE id=?1 AND tenant_id=?2 AND media_json!='[]'",
        "UPDATE inbound_requests SET media_json=?1, updated_at=?2 WHERE id=?3 AND tenant_id=?4",
        request_id, true,
    )?;
    if let Some(mid) = local_message_id {
        burn_table(
            "SELECT media_json FROM messages WHERE id=?1 AND tenant_id=?2 AND media_json!='[]'",
            "UPDATE messages SET media_json=?1 WHERE id=?2 AND tenant_id=?3",
            mid, false,
        )?;
    }
    tx.commit()?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integration_tests::{mem_tenant, seed_inbound_req, seed_tenant_row};

    #[test]
    fn record_inbound_usage_updates_last_context_tokens_and_usage_report_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir.path().join("yori.sqlite")).unwrap();
        let conn = db.lock().unwrap();
        ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let thr = create_thread(&conn, DEFAULT_TENANT, "linq", "peer-1", "sess-1", "Usage").unwrap();
        let now = now_ms();

        let seed_fin = |id: &str, cr: &str, tid: &str, res: &str, ts: i64| {
            seed_inbound_req(&conn, id, &thr, cr, "finished", Some(tid), None, None, 0);
            conn.execute("UPDATE inbound_requests SET result_status=?2, received_at=?3, created_at=?3, updated_at=?3 WHERE id=?1", params![id, res, ts]).unwrap();
        };
        seed_fin("req_1", "cr-1", "turn-1", "verified", now);
        seed_fin("req_2", "cr-2", "turn-2", "failed", now + 1000);

        // Single-call fallback: no `last_call_input_tokens`, `used_model_calls == 1` uses `reported_input_tokens`.
        record_inbound_usage(&conn, "req_1", Some(&thr.id), &json!({"used_model_calls": 1, "reported_input_tokens": 1200, "reported_output_tokens": 200, "cached_tokens": 600, "input_usage_calls": 1, "output_usage_calls": 1, "cache_usage_calls": 1}), &["gpt-4o".into()]).unwrap();
        assert_eq!(get_thread(&conn, &thr.id).unwrap().unwrap().last_context_tokens, Some(1200));

        // Multi-call explicit `last_call_input_tokens`, partial input usage, failed status, priced.
        record_inbound_usage(&conn, "req_2", Some(&thr.id), &json!({"used_model_calls": 3, "reported_input_tokens": 3000, "reported_output_tokens": 150, "last_call_input_tokens": 1800, "cached_tokens": 0, "input_usage_calls": 2, "output_usage_calls": 3, "cache_usage_calls": 0, "cost_usd": 0.05}), &[]).unwrap();
        assert_eq!(get_thread(&conn, &thr.id).unwrap().unwrap().last_context_tokens, Some(1800));

        // Historical backfill on an OLDER turn must NOT overwrite newer `threads.last_context_tokens` (1800).
        seed_fin("req_0", "cr-0", "turn-0", "verified", now - 5000);
        record_inbound_usage(&conn, "req_0", Some(&thr.id), &json!({"used_model_calls": 1, "reported_input_tokens": 500, "reported_output_tokens": 50, "cached_tokens": 0, "input_usage_calls": 1, "output_usage_calls": 1}), &[]).unwrap();
        assert_eq!(get_thread(&conn, &thr.id).unwrap().unwrap().last_context_tokens, Some(1800));

        let report = query_usage_report(&conn, DEFAULT_TENANT, "all", None, 20).unwrap();
        let s = &report["summary"];
        assert!((s["cache_hit_rate_pct"].as_f64().unwrap() - 50.0).abs() < 1e-6);
        assert_eq!((&s["wasted_input_tokens"], &s["total_uncached_input_tokens"], &s["partial_usage_task_count"], &s["unpriced_task_count"]),
            (&json!(3000), &json!(4100), &json!(1), &json!(2)));
        assert!((s["uncached_input_tokens_per_verified_task"].as_f64().unwrap() - 2050.0).abs() < 1e-6);
    }

    #[test]
    fn schema_user_version_and_kv_state_operations_work() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("yori.sqlite");
        let db = open(&db_path).unwrap();
        {
            let conn = db.lock().unwrap();
            let ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
            assert_eq!(ver, SCHEMA_USER_VERSION);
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

            // Single-use nonce dedupe and expiry cleanup in kv_state
            assert!(burn_kv_once(&conn, DEFAULT_TENANT, "test_nonce", "nonce-1", 2000, 1000).unwrap());
            assert!(!burn_kv_once(&conn, DEFAULT_TENANT, "test_nonce", "nonce-1", 2000, 1500).unwrap());
            assert!(burn_kv_once(&conn, DEFAULT_TENANT, "test_nonce", "nonce-1", 3000, 2000).unwrap());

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
            assert_eq!(get_channel_config(&conn, DEFAULT_TENANT, "telegram").unwrap(), Some(json!({"poll": true})));
            conn.execute("UPDATE channel_configs SET config_json='{\"poll\":false}' WHERE tenant_id=?1 AND channel_id='telegram'", [DEFAULT_TENANT]).unwrap();
            assert_eq!(get_channel_config(&conn, DEFAULT_TENANT, "telegram").unwrap(), Some(json!({"poll": true})));
            upsert_channel_config(&conn, DEFAULT_TENANT, "telegram", &json!({"poll": false, "v": 2})).unwrap();
            assert_eq!(get_channel_config(&conn, DEFAULT_TENANT, "telegram").unwrap(), Some(json!({"poll": false, "v": 2})));
        }
        let (mem, _) = mem_tenant("http://127.0.0.1:8787", "UTC", 22, 8);
        let mconn = mem.lock().unwrap();
        upsert_channel_config(&mconn, DEFAULT_TENANT, "telegram", &json!({"poll": true})).unwrap();
        assert_eq!(get_channel_config(&mconn, DEFAULT_TENANT, "telegram").unwrap(), Some(json!({"poll": true})));
        mconn.execute("UPDATE channel_configs SET config_json='{\"poll\":false}' WHERE tenant_id=?1 AND channel_id='telegram'", [DEFAULT_TENANT]).unwrap();
        assert_eq!(get_channel_config(&mconn, DEFAULT_TENANT, "telegram").unwrap(), Some(json!({"poll": false})));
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
        let meta_d1 = json!({"input_digest": "dig_a"}).to_string();
        let meta_d2 = json!({"input_digest": "dig_b"}).to_string();
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 3", Some(9_000_000_000_000), Some(3), Some(&meta_d1)).unwrap(), UpsertDecisionOutcome::Updated);
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 3", Some(9_000_000_000_000), Some(3), Some(&meta_d1)).unwrap(), UpsertDecisionOutcome::Unchanged);
        let row3 = get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap();
        assert_eq!((row3.expected_revision, row3.detail.as_str(), row3.status.as_str()), (Some(3), "Rev 3", "pending"));
        // Equal-revision single-field mutation matrix:
        // every execution-relevant field mutating alone marks stale; changing ONLY `provenance` still matches.
        let base_meta = json!({
            "action": "wire", "resource": "acct_1", "binding": "bank", "recipient": "alice", "target": "us",
            "amount_cents": 1000, "currency": "USD", "eligible_scopes": ["once"], "risk_class": "high",
            "restricted": true, "delegated": false, "side_effects": ["transfer"], "provenance": "owner_forwarded"
        });
        assert!(approval_projection_matches("Pay", Some(500), &base_meta.to_string(), "Pay", Some(500), &{
            let mut m = base_meta.clone(); m.as_object_mut().unwrap().remove("provenance"); m.to_string()
        }));
        for (field, val) in [
            ("amount_cents", json!(1_000_000)), ("currency", json!("EUR")), ("eligible_scopes", json!(["once", "session"])),
            ("target", json!("intl")), ("risk_class", json!("critical")), ("restricted", json!(false)),
            ("delegated", json!(true)), ("side_effects", json!(["transfer", "email"])), ("action", json!("refund")),
            ("resource", json!("acct_2")), ("binding", json!("card")), ("recipient", json!("bob")), ("input_digest", json!("dig_new")),
        ] {
            let mut mutated = base_meta.clone();
            mutated[field] = val;
            assert!(!approval_projection_matches("Pay", Some(500), &base_meta.to_string(), "Pay", Some(500), &mutated.to_string()), "field {field} mutation must mismatch");
        }
        // Expired approval rewritten to category='reply' must return DecisionNonQuestion, NOT QuotedApproval.
        conn.execute(
            "INSERT INTO outbox(id,tenant_id,channel_id,peer_id,thread_id,category,dedupe_key,body,media_json,status,attempts,next_attempt_at,created_at,delivery_state,provider_receipt)
             VALUES('o_exp_apr20','default','telegram','42',?1,'reply','approval_rs:default:1:sess_rev:apr_exp','Expired','[]','sent',1,0,1000,'accepted','rcpt_exp_apr20')",
            [&thr.id],
        ).unwrap();
        let qm = crate::channels::InboundMessage::new("default", "telegram", "42", "yes");
        assert!(matches!(quoted_question_ref(&conn, "default", &qm, "rcpt_exp_apr20", None).unwrap(), QuotedQuestionLookup::DecisionNonQuestion));
        // Equal-revision mutation marks stale instead of overwriting in place.
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 3 mutated", Some(9_000_000_000_000), Some(3), Some(&meta_d2)).unwrap(), UpsertDecisionOutcome::MarkedStale);
        let row3_mut = get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap();
        assert_eq!((row3_mut.status.as_str(), row3_mut.detail.as_str()), ("stale", "Rev 3"));
        assert_eq!(serde_json::from_str::<Value>(&row3_mut.meta_json).unwrap()["stale_reason"], "same_revision_mutation");
        assert!(validate_live_approval_binding(&conn, DEFAULT_TENANT, &thr.id, "sess_rev", "apr_1", 3, Some("dig_a"), Some(9_000_000_000_000), now_ms()).unwrap().is_err());
        // Strictly higher rev replaces expiry & metadata cleanly (never inherits stale rev expiry/digest!).
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 4", None, Some(4), None).unwrap(), UpsertDecisionOutcome::Updated);
        let row4_clean = get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap();
        assert_eq!((row4_clean.expires_at, extract_input_digest(&row4_clean.meta_json)), (None, None), "newer revision must not inherit old expiry or digest");
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 5", Some(9_000_000_000_000), Some(5), Some(&meta_d2)).unwrap(), UpsertDecisionOutcome::Updated);
        assert!(validate_live_approval_binding(&conn, DEFAULT_TENANT, &thr.id, "sess_rev", "apr_1", 5, Some("dig_b"), Some(9_000_000_000_000), now_ms()).unwrap().is_ok());
        assert!(validate_live_approval_binding(&conn, DEFAULT_TENANT, &thr.id, "sess_rev", "apr_1", 5, Some("dig_a"), Some(9_000_000_000_000), now_ms()).unwrap().is_err());
        assert!(validate_live_approval_binding(&conn, DEFAULT_TENANT, &thr.id, "sess_rev", "apr_1", 5, Some("dig_b"), Some(8_000_000_000_000), now_ms()).unwrap().is_err());

        // Terminal approved/denied must NEVER reopen for older, same, OR higher revision.
        assert_eq!(resolve_pending_decision(&conn, DEFAULT_TENANT, "sess_rev", "approval", "apr_1", "approved").unwrap(), 1);
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 5 replay", None, Some(5), None).unwrap(), UpsertDecisionOutcome::Ignored);
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 2 replay", None, Some(2), None).unwrap(), UpsertDecisionOutcome::Ignored);
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_1", "Rev 6 reopen attempt", None, Some(6), None).unwrap(), UpsertDecisionOutcome::Ignored);
        let approved_row = get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_1").unwrap().unwrap();
        assert_eq!((approved_row.status.as_str(), approved_row.expected_revision), ("approved", Some(5)));

        // Same invariant for denied, plus revision-checked recovery resolution guard.
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_2", "Rev 1", None, Some(1), None).unwrap();
        assert_eq!(resolve_pending_decision(&conn, DEFAULT_TENANT, "sess_rev", "approval", "apr_2", "denied").unwrap(), 1);
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_2", "Rev 5 reopen attempt", None, Some(5), None).unwrap();
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_2").unwrap().unwrap().status, "denied");

        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_3", "Rev 2", None, Some(2), None).unwrap();
        assert_eq!(resolve_pending_decision_if_revision(&conn, DEFAULT_TENANT, &thr.id, "sess_rev", Some("approval"), "apr_3", Some(1), None, "resolved").unwrap(), 0);
        assert_eq!(resolve_pending_decision_if_revision(&conn, DEFAULT_TENANT, &thr.id, "sess_wrong", Some("approval"), "apr_3", Some(2), None, "resolved").unwrap(), 0);
        assert_eq!(resolve_pending_decision_if_revision(&conn, DEFAULT_TENANT, &thr.id, "sess_rev", Some("approval"), "apr_3", None, None, "resolved").unwrap(), 0);
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_3").unwrap().unwrap().status, "pending");
        assert_eq!(resolve_pending_decision_if_revision(&conn, DEFAULT_TENANT, &thr.id, "sess_rev", Some("approval"), "apr_3", Some(2), None, "resolved").unwrap(), 1);
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_3").unwrap().unwrap().status, "resolved");
        // Inferred `resolved` reopens to `pending` when same rev reappears with identical projection; marks stale if mutated.
        assert_eq!(upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", Some("t1"), "approval", "apr_3", "Rev 2", None, Some(2), None).unwrap(), UpsertDecisionOutcome::Reopened);
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_3").unwrap().unwrap().status, "pending");
        // `merge_pending_question_meta` AND `upsert_pending_decision` never downgrade complete `fields` on partial snapshots.
        let full_q = json!({"fields": [{"id": "name", "type": "text"}], "allow_custom": false});
        upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", None, "question", "q_merge20", "Form?", None, None, Some(&full_q.to_string())).unwrap();
        let kept = merge_pending_question_meta(&conn, DEFAULT_TENANT, "sess_rev", "q_merge20", &json!({"allow_custom": true, "meta_checked": true}), None).unwrap().unwrap();
        assert_eq!(kept["fields"][0]["id"], "name");
        let _ = upsert_pending_decision(&conn, DEFAULT_TENANT, None, &thr.id, "sess_rev", None, "question", "q_merge20", "Form?", None, None, Some(r#"{"allow_custom":false}"#)).unwrap();
        assert_eq!(get_pending_question_meta(&conn, DEFAULT_TENANT, "sess_rev", "q_merge20").unwrap()["fields"][0]["id"], "name");

        // 1b. Revision-bound, request-bound atomic CAS resume: stale rev 7 MUST NOT resolve or wake rev 8,
        // and resolving rev 8 wakes ONLY its bound waiter (leaving an unrelated waiting request untouched).
        for (req_id, wid) in [("req_rev8", "apr_cas"), ("req_other", "q_unrelated")] {
            seed_inbound_req(&conn, req_id, &thr, req_id, "waiting", None, Some("approval"), Some(wid), 0);
        }
        upsert_pending_decision(&conn, DEFAULT_TENANT, Some("req_rev8"), &thr.id, "sess_rev", Some("t8"), "approval", "apr_cas", "Rev 8", None, Some(8), None).unwrap();
        let ledger_before: i64 = conn.query_row("SELECT COUNT(*) FROM receipt_ledger WHERE tenant_id='default'", [], |r| r.get(0)).unwrap();
        {
            let tx = conn.unchecked_transaction().unwrap();
            assert_eq!(resume_revisioned_approval_excluding(&tx, &thr, "apr_cas", 7, "approved", None, None).unwrap(), DecisionResume::NotApplied);
            tx.commit().unwrap();
        }
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_cas").unwrap().unwrap().status, "pending");
        let r8_st: String = conn.query_row("SELECT admission_state FROM inbound_requests WHERE id='req_rev8'", [], |r| r.get(0)).unwrap();
        assert_eq!(r8_st, "waiting", "stale rev 7 must NOT wake rev 8 waiter");
        let ledger_mid: i64 = conn.query_row("SELECT COUNT(*) FROM receipt_ledger WHERE tenant_id='default'", [], |r| r.get(0)).unwrap();
        assert_eq!(ledger_mid, ledger_before, "stale rev 7 must NOT append receipt ledger entry");

        {
            let tx = conn.unchecked_transaction().unwrap();
            assert_eq!(
                resume_revisioned_approval_excluding(&tx, &thr, "apr_cas", 8, "approved", None, None).unwrap(),
                DecisionResume::Applied { request_id: Some("req_rev8".into()), legacy: false },
            );
            tx.commit().unwrap();
        }
        assert_eq!(get_pending_decision_by_id(&conn, DEFAULT_TENANT, "approval", "apr_cas").unwrap().unwrap().status, "approved");
        let r8_after: String = conn.query_row("SELECT admission_state FROM inbound_requests WHERE id='req_rev8'", [], |r| r.get(0)).unwrap();
        let other_after: String = conn.query_row("SELECT admission_state FROM inbound_requests WHERE id='req_other'", [], |r| r.get(0)).unwrap();
        assert_eq!(r8_after, "accepted", "matching rev 8 must wake its exact bound waiter");
        assert_eq!(other_after, "waiting", "unrelated second waiter on same thread must stay waiting");
        let ledger_after: i64 = conn.query_row("SELECT COUNT(*) FROM receipt_ledger WHERE tenant_id='default'", [], |r| r.get(0)).unwrap();
        assert_eq!(ledger_after, ledger_before + 1);
        assert!(matches!(verify_receipt_ledger(&conn, DEFAULT_TENANT).unwrap(), LedgerVerification::Consistent { .. }));

        // 1b. Upgrading an actual user_version=12 DB adds nullable `is_meeting`
        // and backfills `result_summary` on historical interrupted question-answer rows so Case 2b never reclaims them!
        {
            let upg_dir = tempfile::tempdir().unwrap();
            let upg_path = upg_dir.path().join("v12.sqlite");
            {
                let seeded = open(&upg_path).unwrap();
                let c = seeded.lock().unwrap();
                ensure_default_tenant(&c, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
                c.execute("INSERT INTO inbound_requests(id,tenant_id,channel_id,peer_id,client_request_id,raw_text,admission_state,error_detail,received_at,created_at,updated_at) VALUES('req_hist_int','default','telegram','42','cr_hist','yes','interrupted','Question answer submission was interrupted before confirmation',1000,1000,1000)", []).unwrap();
                c.execute_batch("ALTER TABLE inbound_requests DROP COLUMN is_meeting; PRAGMA user_version = 12;").unwrap();
            }
            let reopened = open(&upg_path).unwrap();
            let c = reopened.lock().unwrap();
            assert_eq!(c.query_row::<i64, _, _>("PRAGMA user_version", [], |r| r.get(0)).unwrap(), SCHEMA_USER_VERSION);
            assert!(c.query_row::<bool, _, _>("SELECT EXISTS(SELECT 1 FROM pragma_table_info('inbound_requests') WHERE name='is_meeting')", [], |r| r.get(0)).unwrap());
            assert!(c.query_row::<Option<String>, _, _>("SELECT result_summary FROM inbound_requests WHERE id='req_hist_int'", [], |r| r.get(0)).unwrap().is_some());
        }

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
            assert_eq!(conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap(), SCHEMA_USER_VERSION);
            // Downgrade user_version to 3 and drop new tables to verify idempotent upgrade from v3 -> current.
            conn.execute_batch("DROP TABLE pair_codes; DROP TABLE hub_proxy_usage; PRAGMA user_version = 3;").unwrap();
        }
        let db = open(&db_path).unwrap();
        let mut conn = db.lock().unwrap();
        assert_eq!(conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap(), SCHEMA_USER_VERSION);

        ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let mk_tenant = |c: &Connection, id: &str, slug: &str| { seed_tenant_row(c, id, slug, "http://127.0.0.1:1", "", 22, 8, None, 1); };

        // get_tenant_by_slug & default proxy limits
        mk_tenant(&conn, "t_claim", "Alice");
        let t = get_tenant_by_slug(&conn, "  alice ").unwrap().unwrap();
        assert_eq!(t.id, "t_claim");
        assert_eq!((t.llm_daily_limit, t.search_daily_limit), (200, 100));
        assert!(get_tenant_by_slug(&conn, "   ").unwrap().is_none());
        assert!(!is_tenant_claimed(&conn, "t_claim").unwrap());

        // Unused invite does NOT count as claimed; used invite DOES.
        conn.execute("INSERT INTO invites(code_hash, tenant_id, expires_at, used_at) VALUES ('inv_unused', 't_claim', 9999999999999, NULL)", []).unwrap();
        assert!(!is_tenant_claimed(&conn, "t_claim").unwrap());
        conn.execute("UPDATE invites SET used_at=1234 WHERE code_hash='inv_unused'", []).unwrap();
        assert!(is_tenant_claimed(&conn, "t_claim").unwrap());

        // Claim via claimed_at, password_hash, auth_sessions, provisioning op
        mk_tenant(&conn, "t_pw", "bob");
        assert!(update_tenant_password_hash_cas(&conn, "t_pw", None, "pbkdf2_sha256$10000$00$11").unwrap());
        assert!(!update_tenant_password_hash_cas(&conn, "t_pw", None, "pbkdf2_sha256$10000$00$22").unwrap() && !update_tenant_password_hash_cas(&conn, "missing", None, "x").unwrap());
        let t_pw = get_tenant(&conn, "t_pw").unwrap().unwrap();
        assert!(is_tenant_claimed(&conn, "t_pw").unwrap() && t_pw.claimed_at.is_some() && t_pw.password_hash.is_some() && serde_json::to_value(&t_pw).unwrap().get("password_hash").is_none());

        mk_tenant(&conn, "t_mark", "carol");
        mark_tenant_claimed(&conn, "t_mark").unwrap();
        let first_claimed = get_tenant(&conn, "t_mark").unwrap().unwrap().claimed_at;
        assert!(first_claimed.is_some() && is_tenant_claimed(&conn, "t_mark").unwrap());
        mark_tenant_claimed(&conn, "t_mark").unwrap();
        assert_eq!(get_tenant(&conn, "t_mark").unwrap().unwrap().claimed_at, first_claimed);

        mk_tenant(&conn, "t_sess", "dave");
        conn.execute("INSERT INTO auth_sessions(token_hash, tenant_id, role, expires_at, last_seen_at) VALUES ('h_old', 't_sess', 'owner', 500, 100), ('h_a', 't_sess', 'owner', 2000, 300), ('h_b', 't_sess', 'owner', 2000, 400)", []).unwrap();
        assert!(is_tenant_claimed(&conn, "t_sess").unwrap());
        let active_sess = list_tenant_sessions(&conn, "t_sess", 1000).unwrap();
        assert_eq!((active_sess.len(), active_sess[0].0.as_str(), active_sess[1].0.as_str()), (2, "h_b", "h_a"));
        assert_eq!(revoke_other_sessions(&conn, "t_sess", Some("h_b")).unwrap(), 2);
        assert_eq!(list_tenant_sessions(&conn, "t_sess", 1000).unwrap().len(), 1);
        assert_eq!(revoke_other_sessions(&conn, "t_sess", None).unwrap(), 1);
        assert!(list_tenant_sessions(&conn, "t_sess", 1000).unwrap().is_empty());

        mk_tenant(&conn, "t_op", "eve");
        conn.execute("INSERT INTO tenant_provisioning_ops(id, tenant_id, invite_code_hash, redeemer_id, state, created_at, updated_at) VALUES ('op1', 't_op', 'ih1', 'r1', 'reserved', 1, 1)", []).unwrap();
        assert!(!is_tenant_claimed(&conn, "t_op").unwrap());
        conn.execute("UPDATE tenant_provisioning_ops SET session_issued_at=55 WHERE id='op1'", []).unwrap();
        assert!(is_tenant_claimed(&conn, "t_op").unwrap());

        // Proxy limits & atomic quota reservation / release
        assert_eq!(set_tenant_proxy_limits(&conn, "missing", Some(10), None).unwrap(), None);
        assert_eq!(set_tenant_proxy_limits(&conn, "t_pw", Some(2), None).unwrap(), Some((2, 100)));
        assert_eq!(set_tenant_proxy_limits(&conn, "t_pw", None, Some(5)).unwrap(), Some((2, 5)));
        for (kind, lim, want) in [("llm", 0, (false, 0)), ("llm", 2, (true, 1)), ("llm", 2, (true, 2)), ("llm", 2, (false, 2)), ("search", 5, (true, 1))] {
            assert_eq!(try_reserve_proxy_quota(&conn, "t_pw", "2026-12-26", kind, lim).unwrap(), want);
        }
        assert_eq!(get_proxy_usage(&conn, "t_pw", "2026-12-26").unwrap(), (2, 1));
        release_proxy_quota(&conn, "t_pw", "2026-12-26", "llm").unwrap();
        assert_eq!(get_proxy_usage(&conn, "t_pw", "2026-12-26").unwrap(), (1, 1));
        assert_eq!(try_reserve_proxy_quota(&conn, "t_pw", "2026-12-26", "llm", 2).unwrap(), (true, 2));
        for _ in 0..2 { release_proxy_quota(&conn, "t_pw", "2026-12-26", "search").unwrap(); }
        assert_eq!(get_proxy_usage(&conn, "t_pw", "2026-12-26").unwrap(), (2, 0));

        // Teardown clears password_hash and pair_codes
        conn.execute("INSERT INTO pair_codes(code_hash, tenant_id, expires_at) VALUES ('pc1', 't_pw', 9999999999999)", []).unwrap();
        teardown_tenant_access(&mut conn, "t_pw").unwrap();
        assert!(get_tenant(&conn, "t_pw").unwrap().unwrap().password_hash.is_none());
        assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM pair_codes WHERE tenant_id='t_pw'", [], |r| r.get(0)).unwrap(), 0);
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

    #[test]
    fn detached_hmac_ledger_checkpoints_detect_rollback_fork_stripping_and_races() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("yori.sqlite");
        let backup_path = dir.path().join("old_backup.sqlite");
        let secret = "test-auth-secret-at-least-32-bytes-00";
        let db = open(&db_path).unwrap();

        // 1. Seed 2 tenants (`default` at seq=2, `t2` at seq=1) and take a backup snapshot at seq=1!
        {
            let conn = db.lock().unwrap();
            ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
            seed_tenant_row(&conn, "t2", "two", "http://127.0.0.1:2", "", 0, 0, None, 1);
            append_receipt_ledger(&conn, "default", "outbox.accepted", "ob_1", &[b"r1"], 1000).unwrap();
            append_receipt_ledger(&conn, "t2", "outbox.accepted", "ob_t2_1", &[b"rt2"], 1001).unwrap();
        }
        backup_database(&db_path, &backup_path).unwrap();
        {
            let conn = db.lock().unwrap();
            append_receipt_ledger(&conn, "default", "outbox.accepted", "ob_2", &[b"r2"], 2000).unwrap();
            // Anchor both tenants at seq=2 (`default`) and seq=1 (`t2`).
            let r1 = advance_ledger_checkpoint(&conn, dir.path(), secret, "default", 2000, false).unwrap();
            assert!(matches!(r1.checkpoint, CheckpointStatus::Anchored { anchor_seq: 2, .. }) && r1.is_healthy());
            let r2 = advance_ledger_checkpoint(&conn, dir.path(), secret, "t2", 2000, false).unwrap();
            assert!(matches!(r2.checkpoint, CheckpointStatus::Anchored { anchor_seq: 1, .. }) && r2.is_healthy());
            // Idempotent no-op at identical (seq, head_hash).
            let r1_again = advance_ledger_checkpoint(&conn, dir.path(), secret, "default", 2500, false).unwrap();
            assert_eq!(r1, r1_again);
            // Appending seq=3 preserves prefix inclusion at anchor_seq=2!
            append_receipt_ledger(&conn, "default", "outbox.accepted", "ob_3", &[b"r3"], 3000).unwrap();
            let v_fwd = verify_receipt_ledger_with_checkpoint(&conn, "default", dir.path(), secret).unwrap();
            assert!(matches!(v_fwd.ledger, LedgerVerification::Consistent { entries: 3, .. }));
            assert!(matches!(v_fwd.checkpoint, CheckpointStatus::Anchored { anchor_seq: 2, .. }));
        }

        // 2. Whole-manifest tampering: partial tenant stripping, wrong secret, duplicate key -> CheckpointTampered!
        let ckpt_path = dir.path().join(CHECKPOINT_FILE_NAME);
        let orig_bytes = std::fs::read(&ckpt_path).unwrap();
        {
            let conn = db.lock().unwrap();
            // Wrong auth_secret fails closed.
            let wrong_key = verify_receipt_ledger_with_checkpoint(&conn, "default", dir.path(), "different-secret-32-bytes-long!!").unwrap();
            assert!(matches!(wrong_key.checkpoint, CheckpointStatus::CheckpointTampered { .. }) && !wrong_key.is_healthy());

            // Partial stripping attack (delete `t2` entry while keeping `default` & original HMAC) -> caught!
            let mut parsed: Value = serde_json::from_slice(&orig_bytes).unwrap();
            parsed["tenants"].as_object_mut().unwrap().remove("t2");
            std::fs::write(&ckpt_path, serde_json::to_vec(&parsed).unwrap()).unwrap();
            let stripped = verify_receipt_ledger_with_checkpoint(&conn, "default", dir.path(), secret).unwrap();
            assert!(matches!(stripped.checkpoint, CheckpointStatus::CheckpointTampered { .. }));

            // Duplicate JSON key attack -> rejected explicitly!
            let dup_json = r#"{"v":1,"tenants":{"default":{"seq":2,"head_hash":"0000000000000000000000000000000000000000000000000000000000000000","updated_at":1},"default":{"seq":1,"head_hash":"0000000000000000000000000000000000000000000000000000000000000000","updated_at":1}},"hmac":"0000000000000000000000000000000000000000000000000000000000000000"}"#;
            std::fs::write(&ckpt_path, dup_json).unwrap();
            let dup = verify_receipt_ledger_with_checkpoint(&conn, "default", dir.path(), secret).unwrap();
            assert!(matches!(dup.checkpoint, CheckpointStatus::CheckpointTampered { .. }));
        }
        std::fs::write(&ckpt_path, &orig_bytes).unwrap();

        // 3. Full-SQLite rollback to old_backup (seq=1 < anchor_seq=2) AND history fork reaching seq=2!
        drop(db);
        restore_and_reconcile(&backup_path, &db_path).unwrap();
        let db_rolled = open(&db_path).unwrap();
        {
            let conn = db_rolled.lock().unwrap();
            // Rollback detected at seq=1 < anchor=2.
            let rb = verify_receipt_ledger_with_checkpoint(&conn, "default", dir.path(), secret).unwrap();
            assert!(matches!(rb.checkpoint, CheckpointStatus::RollbackDetected { anchor_seq: 2, current_seq: 1, .. }) && !rb.is_healthy());
            // Normal monotonic checkpoint MUST refuse to overwrite rolled-back DB!
            assert!(advance_ledger_checkpoint(&conn, dir.path(), secret, "default", 4000, false).is_err());

            // Fork attack: append a DIFFERENT seq=2 entry (like restore.reconcile or forged event) -> seq matches 2, hash diverges -> STILL RollbackDetected!
            append_receipt_ledger(&conn, "default", "restore.reconcile", "backup_restore", &[b"0", b"1", b"0"], 4001).unwrap();
            let forked = verify_receipt_ledger_with_checkpoint(&conn, "default", dir.path(), secret).unwrap();
            assert!(matches!(forked.ledger, LedgerVerification::Consistent { entries: 2, .. }));
            assert!(matches!(forked.checkpoint, CheckpointStatus::RollbackDetected { anchor_seq: 2, current_seq: 2, .. }));

            // Deleting tenant `t2` + its ledger rows cannot hide `t2` from global checkpoint verification!
            conn.execute_batch("DROP TRIGGER receipt_ledger_no_delete;").unwrap();
            conn.execute("DELETE FROM receipt_ledger WHERE tenant_id='t2'", []).unwrap();
            conn.execute("DELETE FROM tenants WHERE id='t2'", []).unwrap();
            let all = verify_all_receipt_ledgers_with_checkpoints(&conn, dir.path(), secret).unwrap();
            let t2_ver = all.iter().find(|(id, _)| id == "t2").expect("manifest tenant t2 must appear");
            assert!(matches!(t2_ver.1.checkpoint, CheckpointStatus::RollbackDetected { anchor_seq: 1, current_seq: 0, current_hash: None, .. }));

            // Internal corruption takes precedence even if checkpoint file is also tampered!
            std::fs::write(&ckpt_path, b"{bad json").unwrap();
            conn.execute_batch("DROP TRIGGER receipt_ledger_no_update;").unwrap();
            conn.execute("UPDATE receipt_ledger SET entity_id='tampered' WHERE tenant_id='default' AND seq=1", []).unwrap();
            let both = verify_receipt_ledger_with_checkpoint(&conn, "default", dir.path(), secret).unwrap();
            assert!(matches!(both.ledger, LedgerVerification::Invalid { first_bad_seq: 1, .. }));
            assert!(matches!(both.checkpoint, CheckpointStatus::CheckpointTampered { .. }));
        }

        // 4. Explicit CLI reanchor + concurrent multi-thread File::lock serialization preserves BOTH tenants!
        let dir_conc = tempfile::tempdir().unwrap();
        let db_c = open(&dir_conc.path().join("c.sqlite")).unwrap();
        {
            let conn = db_c.lock().unwrap();
            ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
            seed_tenant_row(&conn, "tb", "b", "http://127.0.0.1:2", "", 0, 0, None, 1);
            append_receipt_ledger(&conn, "default", "outbox.accepted", "a1", &[b"1"], 100).unwrap();
            append_receipt_ledger(&conn, "tb", "outbox.accepted", "b1", &[b"2"], 100).unwrap();
        }
        let p_a = dir_conc.path().to_path_buf();
        let p_b = p_a.clone();
        let t_a = std::thread::spawn(move || {
            let d = open(&p_a.join("c.sqlite")).unwrap();
            let c = d.lock().unwrap();
            advance_ledger_checkpoint(&c, &p_a, secret, "default", 500, false).unwrap();
        });
        let t_b = std::thread::spawn(move || {
            let d = open(&p_b.join("c.sqlite")).unwrap();
            let c = d.lock().unwrap();
            advance_ledger_checkpoint(&c, &p_b, secret, "tb", 500, false).unwrap();
        });
        t_a.join().unwrap();
        t_b.join().unwrap();
        let all_c = verify_all_receipt_ledgers_with_checkpoints(&db_c.lock().unwrap(), dir_conc.path(), secret).unwrap();
        assert_eq!(all_c.len(), 2);
        assert!(all_c.iter().all(|(_, v)| matches!(v.checkpoint, CheckpointStatus::Anchored { anchor_seq: 1, .. })));
    }

    #[test]
    fn p0_p2_telegram_edit_dedup_scoped_decision_and_email_reply_pinning() {
        let db = open_memory().unwrap();
        let conn = db.lock().unwrap();
        let tenant = ensure_default_tenant(&conn, "http://127.0.0.1:9", "", "UTC", 22, 8).unwrap();

        // P0 #5: Telegram `edited_message` (new update_id, same message_id) deduplicates to original request!
        let r1 = record_inbound_request_with_thread(
            &conn, &tenant.id, "telegram", "bot1", "99", "99", "private", Some("upd:100"), Some("42"), "book flight", &[], None, 1000, None, None,
        ).unwrap();
        let r2 = record_inbound_request_with_thread(
            &conn, &tenant.id, "telegram", "bot1", "99", "99", "private", Some("upd:101"), Some("42"), "book flight tomorrow", &[], None, 2000, None, None,
        ).unwrap();
        let orig_id = match r1 { IntakeOutcome::Created(r) => r.id, IntakeOutcome::Duplicate(_) => panic!("expected created") };
        match r2 {
            IntakeOutcome::Duplicate(dup) => assert_eq!(dup.id, orig_id),
            IntakeOutcome::Created(_) => panic!("edited_message with same provider_message_id must not create duplicate request"),
        }

        // P0 #2: Two sessions sharing a pending approval ID -> unscoped lookup is Ambiguous; scoped lookup returns exact session.
        let t1 = create_thread(&conn, &tenant.id, "desk", "owner", "sess_1", "One").unwrap();
        let t2 = create_thread(&conn, &tenant.id, "desk", "owner", "sess_2", "Two").unwrap();
        upsert_pending_decision(&conn, &tenant.id, None, &t1.id, "sess_1", None, "approval", "apr_dup", "Action 1", None, Some(1), None).unwrap();
        upsert_pending_decision(&conn, &tenant.id, None, &t2.id, "sess_2", None, "approval", "apr_dup", "Action 2", None, Some(1), None).unwrap();
        assert!(matches!(get_pending_decision_scoped(&conn, &tenant.id, "approval", "apr_dup", None, None).unwrap(), ScopedDecisionLookup::Ambiguous));
        match get_pending_decision_scoped(&conn, &tenant.id, "approval", "apr_dup", Some(&t1.id), Some("sess_1")).unwrap() {
            ScopedDecisionLookup::Found(r) => assert_eq!(r.kageha_session_id, "sess_1"),
            other => panic!("expected Found(sess_1), got {other:?}"),
        }

        // P2: Delayed email reply pins to originating inbound email's Message-ID even after a newer email arrives!
        let m1 = record_message(&conn, &tenant.id, &t1.id, "email", Some("<mail-1@example.com>"), "in", "first", &[], None).unwrap();
        let IntakeOutcome::Created(e1_req) = record_inbound_request_with_thread(
            &conn, &tenant.id, "email", "acct", "bob@example.com", "bob@example.com", "private", Some("<mail-1@example.com>"), None, "first", &[], None, 1000, Some((&t1.id, "sess_1")), None,
        ).unwrap() else { panic!() };
        conn.execute("UPDATE inbound_requests SET local_message_id=?1 WHERE id=?2", params![m1, e1_req.id]).unwrap();
        let _m2 = record_message(&conn, &tenant.id, &t1.id, "email", Some("<mail-2@example.com>"), "in", "second", &[], None).unwrap();
        let out = crate::outbound_gate::enqueue_gated_with_meta(
            &conn,
            &crate::outbound_gate::OutboundRequest {
                tenant: &tenant, channel_id: "email", peer_id: "bob@example.com", thread_id: Some(&t1.id),
                category: crate::outbound_gate::MessageCategory::Reply, dedupe_key: Some("email-pin-1"),
                body: "reply to first", media: &[], source_due_at: None, proactive_cap_per_hour: 3,
            },
            &crate::outbound_gate::DeliveryMeta { result_ref: Some(&e1_req.id), provider_account: "acct", ..Default::default() },
            2000,
        ).unwrap().unwrap();
        assert_eq!(email_reply_id(&conn, &out).unwrap().as_deref(), Some("<mail-1@example.com>"));
    }

    #[test]
    fn v11_v12_ephemeral_migration_preserves_coattached_permanent_audio() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("v11_coattach.sqlite");
        let now = now_ms();
        {
            let db = open(&db_path).unwrap();
            let conn = db.lock().unwrap();
            ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
            conn.execute(
                "INSERT INTO media_blobs(token, tenant_id, filename, mime_type, path, size_bytes, expires_at, ephemeral)
                 VALUES ('perm_tok', 'default', 'music.mp3', 'audio/mpeg', '/tmp/perm.mp3', 100, ?1, 0),
                        ('eph_tok', 'default', 'meeting.webm', 'audio/webm', '/tmp/eph.webm', 100, ?2, 0),
                        ('corrupted_perm', 'default', 'old.mp3', 'audio/mpeg', '/tmp/old.mp3', 100, ?1, 1)",
                params![now + 7 * 86_400_000, now + 1_800_000],
            ).unwrap();
            let mixed = json!([
                "notes.amr",
                123,
                null,
                {"token": "perm_tok", "mime_type": "audio/mpeg", "name": "music.mp3"},
                {"token": "eph_tok", "mime_type": "audio/webm", "name": "meeting.webm", "ephemeral_audio": true}
            ]).to_string();
            conn.execute(
                "INSERT INTO inbound_requests(id, tenant_id, channel_id, peer_id, client_request_id, raw_text, media_json, received_at, created_at, updated_at)
                 VALUES ('req_mix', 'default', 'desk', 'owner', 'cr_mix', 'notes', ?1, ?2, ?2, ?2)",
                params![mixed, now],
            ).unwrap();
            conn.execute_batch("PRAGMA user_version = 10;").unwrap();
        }
        let db2 = open(&db_path).unwrap();
        {
            let conn = db2.lock().unwrap();
            let flag = |tok: &str| conn.query_row("SELECT ephemeral FROM media_blobs WHERE token=?1", [tok], |r| r.get::<_, i64>(0)).unwrap();
            assert_eq!(flag("perm_tok"), 0, "co-attached permanent audio must NEVER be marked ephemeral=1");
            assert_eq!(flag("eph_tok"), 1, "ephemeral_audio=true recording must be marked ephemeral=1");
            assert_eq!(flag("corrupted_perm"), 0, "v12 repair must restore legacy corrupted long-TTL permanent audio to ephemeral=0");
            // Also verify direct v11 -> v12 upgrade path with scalar JSON elements succeeds!
            conn.execute("UPDATE media_blobs SET ephemeral=1 WHERE token='corrupted_perm'", []).unwrap();
            conn.execute_batch("PRAGMA user_version = 11;").unwrap();
        }
        drop(db2);
        let db3 = open(&db_path).unwrap();
        let conn3 = db3.lock().unwrap();
        let repaired: i64 = conn3.query_row("SELECT ephemeral FROM media_blobs WHERE token='corrupted_perm'", [], |r| r.get(0)).unwrap();
        assert_eq!(repaired, 0, "v11 -> v12 migration must succeed on mixed-element media_json");
    }

    #[test]
    fn steering_excluded_from_turn_status_usage_and_index_plan() {
        let db = open_memory().unwrap();
        let conn = db.lock().unwrap();
        ensure_default_tenant(&conn, "http://127.0.0.1:8787", "tok", "UTC", 22, 8).unwrap();
        let thr = create_thread(&conn, "default", "desk", "owner", "sess_steer_1", "Steer test").unwrap();
        let now = now_ms();
        let usage = json!({"used_model_calls": 2, "reported_input_tokens": 500, "reported_output_tokens": 100, "input_usage_calls": 2, "output_usage_calls": 2, "cost_usd": 0.50}).to_string();
        conn.execute(
            "INSERT INTO inbound_requests(id, tenant_id, channel_id, peer_id, thread_id, kageha_session_id, turn_id, client_request_id, raw_text, admission_state, result_status, usage_json, received_at, created_at, updated_at)
             VALUES ('req_parent', 'default', 'desk', 'owner', ?1, 'sess_steer_1', 'turn_1', 'cr_1', 'Run job', 'completed', 'failed', ?2, ?3, ?3, ?3),
                    ('req_steer', 'default', 'desk', 'owner', ?1, 'sess_steer_1', 'turn_1', 'cr_2', 'Also check logs', 'steered_applied', 'verified', ?2, ?4, ?4, ?4)",
            params![thr.id, usage, now - 1000, now],
        ).unwrap();
        let out_mid = record_message(&conn, "default", &thr.id, "desk", None, "out", "Partial failure", &[], None).unwrap();
        conn.execute(
            "UPDATE messages SET turn_id='turn_1', media_json='[\"notes.amr\",123,null,{\"token\":\"ok\"}]' WHERE id=?1",
            [&out_mid],
        ).unwrap();

        let page = query_desk_messages(&conn, "default", Some(&thr.id), None, None, 10).unwrap();
        assert_eq!(page.messages[0]["turn_result_status"], "failed", "applied steer must never mask failed parent turn");
        assert_eq!(page.messages[0]["media"], json!([{"token": "ok"}]), "legacy non-object media entries must be stripped");

        // Cancelled steering row (`steered_cancelled`, cleared `turn_id`) must stay excluded!
        conn.execute(
            "INSERT INTO inbound_requests(id, tenant_id, channel_id, peer_id, thread_id, kageha_session_id, turn_id, client_request_id, raw_text, admission_state, result_status, usage_json, received_at, created_at, updated_at)
             VALUES ('req_steer_cancel', 'default', 'desk', 'owner', ?1, 'sess_steer_1', 'turn_1', 'cr_3', 'Stop steer', 'steered_cancelled', 'cancelled', ?2, ?3, ?3, ?3)",
            params![thr.id, usage, now + 500],
        ).unwrap();
        let page2 = query_desk_messages(&conn, "default", Some(&thr.id), None, None, 10).unwrap();
        assert_eq!(page2.messages[0]["turn_result_status"], "failed", "cancelled steer must never mask finished parent turn");

        let today = query_usage_today_summary(&conn, "default", now - 60_000).unwrap();
        assert_eq!(today["task_count"], 1, "steering row must not double-count task_count");
        assert_eq!(today["failed_count"], 1);
        assert_eq!(today["verified_count"], 0);
        assert!((today["total_cost_usd"].as_f64().unwrap() - 0.50).abs() < 1e-9, "cost must not double-count: {today}");

        let report = query_usage_report(&conn, "default", "24h", Some(now - 60_000), 20).unwrap();
        assert_eq!(report["summary"]["task_count"], 1);
        assert!((report["summary"]["total_cost_usd"].as_f64().unwrap() - 0.50).abs() < 1e-9);

        // Verify correlated turn lookup uses existing covering index idx_inbound_turn_cover.
        let mut plan_stmt = conn.prepare(
            "EXPLAIN QUERY PLAN
             SELECT (SELECT ir.result_status FROM inbound_requests ir
                     WHERE ir.tenant_id = 'default' AND p.direction = 'out' AND p.turn_id IS NOT NULL
                       AND ir.thread_id = p.thread_id AND ir.turn_id = p.turn_id AND ir.turn_id != ''
                       AND ir.admission_state NOT IN ('steered_queued', 'steered_applied', 'steer_uncertain')
                     ORDER BY ir.created_at DESC LIMIT 1)
             FROM messages p WHERE p.tenant_id = 'default' AND p.thread_id = ?1",
        ).unwrap();
        let details: Vec<String> = plan_stmt
            .query_map([&thr.id], |r| r.get::<_, String>(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(details.iter().any(|d| d.contains("idx_inbound_turn_cover")), "expected idx_inbound_turn_cover in plan: {details:?}");
    }

    #[test]
    fn outbox_partial_covering_indexes_and_kv_json_strictness() {
        let db = open_memory().unwrap();
        let conn = db.lock().unwrap();
        ensure_default_tenant(&conn, "http://127.0.0.1:9", "", "UTC", 22, 8).unwrap();
        // Seed representative bound outbox rows across threads + run ANALYZE so planner matches production cardinality.
        for i in 0..32 {
            conn.execute(
                "INSERT INTO outbox(id, tenant_id, channel_id, provider_account, peer_id, thread_id, category, body, delivery_state, status, message_id, sent_at, next_attempt_at, created_at, fence)
                 VALUES (?1,'default','telegram','b','42',?2,'event','hi','accepted','accepted',?3,150,0,150,6)",
                params![format!("ob_idx_{i}"), format!("t_{}", i % 16), format!("m_{i}")],
            ).unwrap();
        }
        conn.execute_batch("ANALYZE;").unwrap();
        let explain = |sql: &str| -> Vec<String> {
            let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            stmt.query_map([], |r| r.get::<_, String>(3)).unwrap().map(Result::unwrap).collect()
        };
        let p_taint = explain(
            "SELECT EXISTS(SELECT 1 FROM outbox WHERE tenant_id='default' AND thread_id='t1' \
             AND channel_id NOT IN ('desk','web_push') AND category IN ('reminder','event','digest') \
             AND delivery_state IN ('accepted','delivered') AND suppression_reason IS NULL AND message_id IS NOT NULL)",
        );
        assert!(p_taint.iter().any(|d| d.contains("idx_outbox_bound_proactive_thread")), "taint plan: {p_taint:?}");

        let p_recent = explain(
            "SELECT id FROM outbox WHERE tenant_id='default' AND channel_id='telegram' AND provider_account='b' AND peer_id='42' \
             AND category IN ('reminder','event','digest') AND delivery_state IN ('accepted','delivered') \
             AND suppression_reason IS NULL AND message_id IS NULL AND sent_at IS NOT NULL AND sent_at BETWEEN 100 AND 200 \
             ORDER BY sent_at DESC, rowid DESC",
        );
        assert!(p_recent.iter().any(|d| d.contains("idx_outbox_unbound_proactive")), "recent plan: {p_recent:?}");
        assert!(!p_recent.iter().any(|d| d.contains("TEMP B-TREE")), "recent must be zero-sort even with rowid DESC: {p_recent:?}");

        let p_sib = explain(
            "SELECT id FROM outbox WHERE tenant_id='default' AND delivery_state='suppressed' AND suppression_reason='coalesced_into:x' \
             ORDER BY created_at, rowid",
        );
        assert!(p_sib.iter().any(|d| d.contains("idx_outbox_coalesced")), "represented siblings plan: {p_sib:?}");

        let p_quoted = explain(
            "SELECT id FROM outbox WHERE tenant_id='default' AND channel_id='telegram' AND provider_account='b' AND peer_id='42' \
             AND provider_receipt='99' AND provider_receipt!='' LIMIT 2",
        );
        assert!(p_quoted.iter().any(|d| d.contains("idx_outbox_peer_receipt")), "quoted plan: {p_quoted:?}");

        let p_bound = explain(
            "SELECT id FROM outbox WHERE tenant_id='default' AND thread_id='t1' \
             AND category IN ('reminder','event','digest') AND delivery_state IN ('accepted','delivered') \
             AND suppression_reason IS NULL AND message_id IS NOT NULL",
        );
        assert!(p_bound.iter().any(|d| d.contains("idx_outbox_bound_proactive_thread")), "bound plan: {p_bound:?}");

        // Verify dead/dominated indexes are absent while idx_outbox_coalesced is retained.
        for dead in ["idx_outbox_dispatch", "idx_messages_thread"] {
            let exists: bool = conn
                .query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name=?1)", [dead], |r| r.get(0))
                .unwrap();
            assert!(!exists, "dead index {dead} must be dropped");
        }
        let coal_exists: bool = conn
            .query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_outbox_coalesced')", [], |r| r.get(0))
            .unwrap();
        assert!(coal_exists, "idx_outbox_coalesced must be present for fetch_represented_siblings");

        // Verify bind_proactive_alerts_tx redacts live signed /connect/<tok> URLs in messages.body
        // while preserving ordinary /connect/ documentation links.
        let thr = create_thread(&conn, "default", "telegram", "42", "sess_r52", "OAuth").unwrap();
        let fake_sig = "a".repeat(64);
        let sample_url = format!("https://yori.example.com/connect/eyJwYXlsb2FkIjoxfQ.{fake_sig}");
        let alert_body = format!("Reconnect: {sample_url}\nDocs: https://docs.stripe.com/connect/accounts");
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, provider_account, peer_id, category, body, delivery_state, status, provider_receipt, sent_at, next_attempt_at, created_at, fence)
             VALUES ('ob_red_52','default','telegram','b','42','event',?1,'accepted','accepted','rcpt52',200,0,200,6)",
            [&alert_body],
        ).unwrap();
        let bound_n = bind_proactive_alerts_tx(&conn, "default", &thr.id, "telegram", &[ProactiveAlertRow {
            id: "ob_red_52".into(), category: "event".into(),
            body: alert_body,
            sent_at: 200, provider_receipt: Some("rcpt52".into()), media_json: "[]".into(),
        }]).unwrap();
        assert_eq!(bound_n, 1);
        let msg_body: String = conn.query_row("SELECT body FROM messages WHERE thread_id=?1 LIMIT 1", [&thr.id], |r| r.get(0)).unwrap();
        assert!(msg_body.contains("[reconnect link redacted]") && !msg_body.contains(&fake_sig), "messages.body leaked token: {msg_body}");
        assert!(msg_body.contains("https://docs.stripe.com/connect/accounts"), "docs URL must be preserved: {msg_body}");

        // Verify strict KV JSON error propagation on corruption vs morning_brief tolerance.
        conn.execute(
            "INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at) VALUES ('default','oauth_health','gmail','{bad',0,0,1)",
            [],
        ).unwrap();
        assert!(get_kv_json::<Value>(&conn, "default", "oauth_health", "gmail").is_err());
        assert!(get_kv_json::<Value>(&conn, "default", "oauth_health", "missing").unwrap().is_none());
    }
}
