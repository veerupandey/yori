use crate::db::{self, DEFAULT_TENANT};
use rusqlite::{params, Connection};
use std::collections::HashSet;
use std::sync::{Arc, Barrier};
use std::thread;

fn fts_ok(conn: &Connection) {
    conn.execute("INSERT INTO messages_fts(messages_fts) VALUES('integrity-check')", []).expect("messages_fts integrity-check");
}

fn insert_tenant(conn: &Connection, id: &str) {
    crate::integration_tests::seed_tenant_row(conn, id, id, "http://127.0.0.1:1", "", 0, 0, None, db::now_ms());
}

fn add_msg(conn: &Connection, tenant: &str, tid: &str, ch: &str, dir: &str, body: &str) -> String {
    db::record_message(conn, tenant, tid, ch, None, dir, body, &[], None).unwrap()
}

fn hit_count(conn: &Connection, tenant: &str, q: &str, lim: usize) -> usize {
    db::search_messages(conn, tenant, q, lim).unwrap().len()
}

fn count_fts_objects(conn: &Connection) -> (bool, Vec<String>) {
    let has_table = conn.query_row("SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages_fts'", [], |_| Ok(())).is_ok();
    let mut stmt = conn.prepare("SELECT name FROM sqlite_master WHERE type='trigger' AND name IN ('messages_ai','messages_ad','messages_au') ORDER BY name ASC").unwrap();
    let triggers = stmt.query_map([], |r| r.get::<_, String>(0)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    (has_table, triggers)
}

#[test]
fn legacy_user_version_1_migration_recreates_fts5_triggers_and_backfills_history() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy.sqlite");
    let tid = {
        let db = db::open(&db_path).unwrap();
        let conn = db.lock().unwrap();
        assert_eq!(conn.query_row::<i64, _, _>("PRAGMA user_version", [], |r| r.get(0)).unwrap(), db::SCHEMA_USER_VERSION);
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_leg", "History").unwrap();
        let ghost = add_msg(&conn, DEFAULT_TENANT, &t.id, "desk", "in", "ghost_deleted_pre_migration");
        conn.execute_batch("DROP TRIGGER messages_ai; DROP TRIGGER messages_ad; DROP TRIGGER messages_au; DROP TABLE messages_fts; PRAGMA user_version = 1;").unwrap();
        assert_eq!(count_fts_objects(&conn), (false, vec![]));

        conn.execute("DELETE FROM messages WHERE id=?1", [&ghost]).unwrap();
        let now = db::now_ms();
        for (i, body) in ["historical ledger 9482 settled", "Café crème reservation confirmed", "Kyoto 寿司 dinner itinerary", "legacy annual tax receipt 2024"].iter().enumerate() {
            conn.execute(
                "INSERT INTO messages(id, tenant_id, thread_id, channel_id, direction, body, media_json, created_at)
                 VALUES (?1, ?2, ?3, 'desk', 'in', ?4, '[]', ?5)",
                params![format!("hist_{i}"), DEFAULT_TENANT, t.id, body, now + i as i64],
            ).unwrap();
        }
        t.id
    };

    let reopened = db::open(&db_path).unwrap();
    let conn = reopened.lock().unwrap();
    assert_eq!(count_fts_objects(&conn), (true, vec!["messages_ad".into(), "messages_ai".into(), "messages_au".into()]));
    fts_ok(&conn);
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "ghost_deleted_pre_migration", 10), 0);
    for q in ["historical ledger", "cafe creme", "Kyoto", "receipt 2024"] {
        assert_eq!(hit_count(&conn, DEFAULT_TENANT, q, 10), 1, "query {q}");
    }
    add_msg(&conn, DEFAULT_TENANT, &tid, "desk", "in", "post_migration_live_entry");
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "post_migration_live_entry", 10), 1);
    fts_ok(&conn);
}

#[test]
fn hostile_unicode_and_diacritic_fts5_fuzz_matrix() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_fuzz", "Fuzz").unwrap();

    for empty in ["", "   \t\r\n  ", "*** --- ::\"\"()[]{}", "\0\x01\x02\x1b\x7f", "🚀 🎉"] {
        assert_eq!(db::sanitize_fts5_query(empty), None, "input {empty:?}");
    }
    for (raw, want) in [
        ("foo\0bar", "\"foobar\"*"), ("\x01\x1b[31mred\x1b[0m", "\"[31mred[0m\"*"), ("--- foo +++", "\"foo\"*"),
        ("\"unclosed", "\"\"\"unclosed\"*"), ("a\"b\"c", "\"a\"\"b\"\"c\"*"), ("body:secret", "\"body:secret\"*"),
        ("rowid:1", "\"rowid:1\"*"), ("AND OR NOT NEAR", "\"AND\"* \"OR\"* \"NOT\"* \"NEAR\"*"),
    ] {
        assert_eq!(db::sanitize_fts5_query(raw).as_deref(), Some(want));
    }
    let s20 = db::sanitize_fts5_query(&(1..=20).map(|i| format!("tok{i:02}")).collect::<Vec<_>>().join(" ")).unwrap();
    assert_eq!(s20.split_whitespace().count(), 12);
    assert!(s20.contains("tok12") && !s20.contains("tok13"));

    let boundary_quote = format!("{}\"", "a".repeat(255));
    assert!(db::sanitize_fts5_query(&boundary_quote).is_some());
    assert!(db::sanitize_fts5_query(&"z".repeat(2000)).unwrap().len() <= 260);
    assert!(db::sanitize_fts5_query(&vec!["alpha"; 400].join(" ")).unwrap().split_whitespace().count() <= 12);

    let long_body = format!("needlemark {} tailmark", "fillerword ".repeat(210));
    assert!(long_body.len() > 2000);
    for body in [
        "Meet at Café Résumé for naïve crème brûlée", "東京のホテルを予約する trip plan",
        "Launch rocket 🚀 tomorrow morning", "🎉 celebration dinner reserved",
        "Actual phrase with literal body:secret and rowid:1 marker", "Plain secretphrase without column prefix",
        "quoted \"alpha\" path/to/file.rs", "t01 t02 t03 t04 t05 t06 t07 t08 t09 t10 t11 t12 t13 t14 t15 t16",
        "مرحبا بالعالم greeting", "привет мир russian note", long_body.as_str(),
    ] {
        add_msg(&conn, DEFAULT_TENANT, &t.id, "desk", "in", body);
    }

    for q in ["café", "cafe", "Café", "resume", "résumé", "naive", "creme", "brulee", "brûlée", "東京のホテルを予約する", "trip plan", "مرحبا", "привет", "🚀 launch", "needlemark", "tailmark"] {
        assert_eq!(hit_count(&conn, DEFAULT_TENANT, q, 10), 1, "expected hit for {q:?}");
    }
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "🎉", 10), 0);
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "body:secretphrase", 10), 0);
    assert!(hit_count(&conn, DEFAULT_TENANT, "rowid:1", 10) <= 1);
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "rowid:99999", 10), 0);
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "t01 t02 t03 t04 t05 t06 t07 t08 t09 t10 t11 t12 nonexistent999 bogus888", 10), 1);

    let (long_a, quotes_2000, colons_2000, nulls_2000) = ("a".repeat(2000), "\"".repeat(2000), "body:".repeat(400), "a\0b\x01c\x1b".repeat(500));
    for q in [
        "\"", "\"\"", "\"\"\"", "\"unclosed phrase", "alpha\" \"beta", "body:foo AND NOT bar OR NEAR/3(baz)",
        "rowid:1 OR rowid:2", "messages_fts:match", "NEAR(\"a\" \"b\", 5)", "-excluded +included *wildcard^2",
        "foo* bar* baz* (x OR y)", "foo\0bar\0baz", "\x01\x02\x03\x04\x1b[2J\x7f", "\"cafe\0\" \"res\x1bume\"",
        "\\escape\\'single\"double", "DROP TABLE messages; --", "' OR '1'='1", "東京\0ホテル 🚀",
        long_a.as_str(), quotes_2000.as_str(), colons_2000.as_str(), nulls_2000.as_str(), boundary_quote.as_str(),
        "\"a\" \"b\" \"c\" \"d\" \"e\" \"f\" \"g\" \"h\" \"i\" \"j\" \"k\" \"l\" \"m\" \"n\"",
    ] {
        assert!(db::search_messages(&conn, DEFAULT_TENANT, q, 10).is_ok(), "errored on {q:?}");
    }
    fts_ok(&conn);
}

#[test]
fn fts5_trigger_lifecycle_insert_update_body_non_body_and_delete() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_trig", "Lifecycle").unwrap();

    let mid = add_msg(&conn, DEFAULT_TENANT, &t.id, "desk", "out", "alpha original phrase");
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "alpha", 10), hit_count(&conn, DEFAULT_TENANT, "original", 10)), (1, 1));
    fts_ok(&conn);

    // Non-body UPDATE must not fire messages_au or index non-body columns.
    conn.execute("UPDATE messages SET pending_rest='deferred tail sentinel_777', media_json='[{\"name\":\"media_only_888\"}]', turn_id='turn_xyz' WHERE id=?1", [&mid]).unwrap();
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "alpha", 10), 1);
    for missing in ["sentinel_777", "media_only_888", "turn_xyz"] {
        assert_eq!(hit_count(&conn, DEFAULT_TENANT, missing, 10), 0);
    }
    fts_ok(&conn);

    // Body UPDATE swaps indexed terms; self-UPDATE stays clean; DELETE removes entry.
    conn.execute("UPDATE messages SET body='beta updated replacement phrase' WHERE id=?1", [&mid]).unwrap();
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "alpha", 10), hit_count(&conn, DEFAULT_TENANT, "original", 10)), (0, 0));
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "beta", 10), hit_count(&conn, DEFAULT_TENANT, "replacement", 10)), (1, 1));
    conn.execute("UPDATE messages SET body=body WHERE id=?1", [&mid]).unwrap();
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "replacement", 10), 1);
    conn.execute("DELETE FROM messages WHERE id=?1", [&mid]).unwrap();
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "beta", 10), hit_count(&conn, DEFAULT_TENANT, "replacement", 10)), (0, 0));
    fts_ok(&conn);
}

#[test]
fn heavy_churn_vacuum_into_backup_and_restore_preserves_counts_snippets_and_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, backup_path, restored_path) = (dir.path().join("churn.sqlite"), dir.path().join("churn-backup.sqlite"), dir.path().join("churn-restored.sqlite"));
    let (mut expected_a, mut expected_b, mut deleted) = (HashSet::new(), HashSet::new(), Vec::new());

    {
        let db = db::open(&db_path).unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        insert_tenant(&conn, "tenant-b");
        let t_a = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_a", "Alpha").unwrap();
        let t_b = db::create_thread(&conn, "tenant-b", "desk", "owner", "s_b", "Beta").unwrap();

        let (mut ids_a, mut ids_b) = (Vec::with_capacity(100), Vec::with_capacity(100));
        for i in 0..100usize {
            let (ta, tb) = (format!("item_a_{i:03}"), format!("item_b_{i:03}"));
            ids_a.push((i, add_msg(&conn, DEFAULT_TENANT, &t_a.id, "desk", "in", &format!("sharedledger tenant_alpha_tag {ta} payload note")), ta));
            ids_b.push((i, add_msg(&conn, "tenant-b", &t_b.id, "desk", "in", &format!("sharedledger tenant_beta_tag {tb} payload note")), tb));
        }
        for (tenant, rows, expected) in [(DEFAULT_TENANT, ids_a, &mut expected_a), ("tenant-b", ids_b, &mut expected_b)] {
            for (i, id, tok) in rows {
                if i % 5 < 3 { conn.execute("DELETE FROM messages WHERE id=?1", [&id]).unwrap(); deleted.push((tenant, tok)); }
                else { expected.insert(tok); }
            }
        }
        assert_eq!((expected_a.len(), expected_b.len(), deleted.len()), (40, 40, 120));
        fts_ok(&conn);
    }

    db::backup_database(&db_path, &backup_path).unwrap();
    db::restore_and_reconcile(&backup_path, &restored_path).unwrap();
    let restored = db::open(&restored_path).unwrap();
    let conn = restored.lock().unwrap();
    fts_ok(&conn);

    for (tenant, want_tag, forbid_tag, expected) in [
        (DEFAULT_TENANT, "tenant_alpha_tag", "tenant_beta_tag", &expected_a),
        ("tenant-b", "tenant_beta_tag", "tenant_alpha_tag", &expected_b),
    ] {
        let hits = db::search_messages(&conn, tenant, "sharedledger", 50).unwrap();
        assert_eq!(hits.len(), 40);
        let seen: HashSet<String> = hits.iter().map(|h| {
            assert!(h.snippet.contains(want_tag) && !h.snippet.contains(forbid_tag), "bad snippet: {}", h.snippet);
            expected.iter().find(|tok| h.snippet.contains(tok.as_str())).expect("surviving token").clone()
        }).collect();
        assert_eq!(&seen, expected);
        assert_eq!(hit_count(&conn, tenant, forbid_tag, 50), 0);
    }
    for (tenant, tok) in &deleted {
        assert_eq!(hit_count(&conn, tenant, tok, 5), 0, "deleted {tok} resurrected for {tenant}");
    }
    let t_a_id: String = conn.query_row("SELECT id FROM threads WHERE tenant_id=?1 LIMIT 1", [DEFAULT_TENANT], |r| r.get(0)).unwrap();
    add_msg(&conn, DEFAULT_TENANT, &t_a_id, "desk", "in", "sharedledger post_restore_fresh_row");
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "post_restore_fresh_row", 5), 1);
    fts_ok(&conn);
}

#[test]
fn restore_over_existing_divergent_db_rebuilds_fts5_and_reconciles_inflight_state() {
    let dir = tempfile::tempdir().unwrap();
    let (src_path, backup_path, target_path) = (dir.path().join("src.sqlite"), dir.path().join("backup.sqlite"), dir.path().join("target.sqlite"));
    let now = db::now_ms();
    {
        let src = db::open(&src_path).unwrap();
        let conn = src.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "42", "s_src", "Source").unwrap();
        add_msg(&conn, DEFAULT_TENANT, &t.id, "telegram", "in", "restore_marker_alpha");
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, body, media_json, status, delivery_state, next_attempt_at, created_at, fence)
             VALUES ('ob_sending', 'default', 'telegram', '42', ?1, 'reply', 'inflight', '[]', 'claimed', 'sending', ?2, ?2, 2)",
            params![t.id, now - 60_000],
        ).unwrap();
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, body, media_json, status, delivery_state, next_attempt_at, created_at)
             VALUES ('ob_queued', 'default', 'telegram', '42', ?1, 'reminder', 'queued ext', '[]', 'queued', 'queued', ?2, ?2)",
            params![t.id, now - 10_000],
        ).unwrap();
        conn.execute(
            "INSERT INTO inbound_requests(id, tenant_id, channel_id, peer_id, client_request_id, thread_id, raw_text, admission_state, lease_owner, lease_expires_at, received_at, created_at, updated_at)
             VALUES ('ir_sub', 'default', 'telegram', '42', 'cr_sub', ?1, 'go', 'submitting', 'worker-1', ?2, ?3, ?3, ?3)",
            params![t.id, now + 60_000, now],
        ).unwrap();
    }
    {
        let tgt = db::open(&target_path).unwrap();
        let conn = tgt.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_tgt", "Target").unwrap();
        add_msg(&conn, DEFAULT_TENANT, &t.id, "desk", "in", "old_target_marker_zzz");
    }

    db::backup_database(&src_path, &backup_path).unwrap();
    let summary = db::restore_and_reconcile(&backup_path, &target_path).unwrap();
    assert_eq!((summary.reconciled_outbox, summary.released_leases), (2, 1));

    let tgt = db::open(&target_path).unwrap();
    let conn = tgt.lock().unwrap();
    fts_ok(&conn);
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "restore_marker_alpha", 10), hit_count(&conn, DEFAULT_TENANT, "old_target_marker_zzz", 10)), (1, 0));
    assert_eq!(conn.query_row::<String, _, _>("SELECT delivery_state FROM outbox WHERE id='ob_sending'", [], |r| r.get(0)).unwrap(), "unconfirmed");
    assert_eq!(conn.query_row::<String, _, _>("SELECT delivery_state FROM outbox WHERE id='ob_queued'", [], |r| r.get(0)).unwrap(), "held");
    let (adm, owner): (String, Option<String>) = conn.query_row("SELECT admission_state, lease_owner FROM inbound_requests WHERE id='ir_sub'", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    assert_eq!((adm.as_str(), owner), ("uncertain", None));

    let pre = std::fs::read_dir(dir.path()).unwrap().flatten().map(|e| e.path())
        .find(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.contains("pre-restore-"))).expect("pre-restore safety copy");
    let safety = db::open(&pre).unwrap();
    assert_eq!(hit_count(&safety.lock().unwrap(), DEFAULT_TENANT, "old_target_marker_zzz", 10), 1);
}

#[test]
fn backup_and_restore_error_paths_preserve_target_fts5() {
    let dir = tempfile::tempdir().unwrap();
    let (src_path, backup_path, restored_path) = (dir.path().join("wal.sqlite"), dir.path().join("wal-backup.sqlite"), dir.path().join("wal-restored.sqlite"));
    assert!(db::backup_database(&dir.path().join("missing.sqlite"), &backup_path).is_err());
    assert!(db::restore_and_reconcile(&dir.path().join("missing.sqlite"), &restored_path).is_err());
    {
        let db = db::open(&src_path).unwrap();
        let conn = db.lock().unwrap();
        conn.execute_batch("PRAGMA wal_autocheckpoint = 0;").unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_wal", "WAL").unwrap();
        let del = add_msg(&conn, DEFAULT_TENANT, &t.id, "desk", "in", "gap_row_uncheckpointed");
        add_msg(&conn, DEFAULT_TENANT, &t.id, "desk", "in", "uncheckpointed_crème_note");
        conn.execute("DELETE FROM messages WHERE id=?1", [&del]).unwrap();
        db::backup_database(&src_path, &backup_path).unwrap();
    }
    db::restore_and_reconcile(&backup_path, &restored_path).unwrap();
    let corrupt_path = dir.path().join("corrupt.sqlite");
    std::fs::write(&corrupt_path, b"corrupted sqlite header payload").unwrap();
    assert!(db::restore_and_reconcile(&corrupt_path, &restored_path).is_err());

    let restored = db::open(&restored_path).unwrap();
    let conn = restored.lock().unwrap();
    fts_ok(&conn);
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "uncheckpointed_creme_note", 10), hit_count(&conn, DEFAULT_TENANT, "gap_row_uncheckpointed", 10)), (1, 0));
}

#[test]
fn concurrent_fts5_search_and_writes_under_db_mutex_stay_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("conc.sqlite")).unwrap();
    let (thread_a, thread_b) = {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        insert_tenant(&conn, "tenant-b");
        (db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_ca", "CA").unwrap().id,
         db::create_thread(&conn, "tenant-b", "desk", "owner", "s_cb", "CB").unwrap().id)
    };
    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for w in 0..4usize {
        let (db_c, b_c, tid, tenant) = (db.clone(), barrier.clone(), if w % 2 == 0 { thread_a.clone() } else { thread_b.clone() }, if w % 2 == 0 { DEFAULT_TENANT } else { "tenant-b" });
        handles.push(thread::spawn(move || {
            b_c.wait();
            let mut surviving = 0usize;
            for i in 0..40usize {
                let conn = db_c.lock().unwrap();
                let id = add_msg(&conn, tenant, &tid, "desk", "in", &format!("concurrentsync worker_{w} seq_{i:02} café"));
                if i % 5 == 0 { conn.execute("DELETE FROM messages WHERE id=?1", [&id]).unwrap(); }
                else {
                    if i % 4 == 0 { conn.execute("UPDATE messages SET body=?1 WHERE id=?2", params![format!("concurrentsync worker_{w} updated_{i:02} résumé"), id]).unwrap(); }
                    surviving += 1;
                }
            }
            surviving
        }));
    }
    for r in 0..4usize {
        let (db_c, b_c, tenant) = (db.clone(), barrier.clone(), if r % 2 == 0 { DEFAULT_TENANT } else { "tenant-b" });
        handles.push(thread::spawn(move || {
            b_c.wait();
            let queries = ["concurrentsync", "cafe", "resume", "\"OR\": *** ---", "body:concurrentsync", "nonexistent_xyz_999"];
            let limits = [0usize, 1, 10, 50, 500];
            for i in 0..120usize {
                let conn = db_c.lock().unwrap();
                let lim = limits[i % limits.len()];
                assert!(db::search_messages(&conn, tenant, queries[(i + r) % queries.len()], lim).unwrap().len() <= lim.clamp(1, 50));
            }
            0usize
        }));
    }
    assert_eq!(handles.into_iter().map(|h| h.join().unwrap()).sum::<usize>(), 128);
    let conn = db.lock().unwrap();
    fts_ok(&conn);
    for tenant in [DEFAULT_TENANT, "tenant-b"] {
        let cnt: i64 = conn.query_row("SELECT COUNT(*) FROM messages_fts JOIN messages m ON m.rowid = messages_fts.rowid WHERE messages_fts MATCH '\"concurrentsync\"*' AND m.tenant_id = ?1", [tenant], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 64);
    }
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "worker_1", 50), hit_count(&conn, "tenant-b", "worker_0", 50)), (0, 0));
}

#[test]
fn fts5_otp_redaction_and_limit_clamping() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "77", "s_otp", "Security").unwrap();

    add_msg(&conn, DEFAULT_TENANT, &t.id, "telegram", "in", "482910");
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "482910", 10), hit_count(&conn, DEFAULT_TENANT, "verification code redacted", 10)), (0, 1));
    add_msg(&conn, DEFAULT_TENANT, &t.id, "telegram", "in", "Order 774411 shipped");
    add_msg(&conn, DEFAULT_TENANT, &t.id, "telegram", "out", "991122");
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "774411", 10), hit_count(&conn, DEFAULT_TENANT, "991122", 10)), (1, 1));

    for i in 0..60usize { add_msg(&conn, DEFAULT_TENANT, &t.id, "telegram", "in", &format!("clamptest entry {i:02}")); }
    assert_eq!((hit_count(&conn, DEFAULT_TENANT, "clamptest", 0), hit_count(&conn, DEFAULT_TENANT, "clamptest", 999)), (1, 50));
    let hit = &db::search_messages(&conn, DEFAULT_TENANT, "clamptest entry 05", 5).unwrap()[0];
    assert_eq!(hit.thread_title, "Security");
    assert!(hit.snippet.contains("entry 05"));
    fts_ok(&conn);
}

#[test]
fn fts5_thread_cascade_delete_clears_index_and_passes_integrity_check() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_cas", "Cascade").unwrap();
    add_msg(&conn, DEFAULT_TENANT, &t.id, "desk", "in", "cascade_orphan_probe_42");
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "cascade_orphan_probe_42", 10), 1);

    conn.execute("DELETE FROM threads WHERE id=?1", [&t.id]).unwrap();
    assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM messages", [], |r| r.get(0)).unwrap(), 0);
    assert_eq!(conn.query_row::<i64, _, _>("SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH '\"cascade_orphan_probe_42\"*'", [], |r| r.get(0)).unwrap(), 0);
    assert_eq!(hit_count(&conn, DEFAULT_TENANT, "cascade_orphan_probe_42", 10), 0);
    fts_ok(&conn);
}
