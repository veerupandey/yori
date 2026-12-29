use crate::db::{self, DEFAULT_TENANT};
use rusqlite::{params, Connection};
use std::collections::HashSet;
use std::sync::{Arc, Barrier};
use std::thread;

fn fts_integrity_check(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO messages_fts(messages_fts) VALUES('integrity-check')", [])
        .map(|_| ())
}

fn insert_tenant(conn: &Connection, id: &str) {
    conn.execute(
        "INSERT INTO tenants(id, slug, kageha_url, kageha_token, timezone, quiet_start, quiet_end, created_at)
         VALUES (?1, ?1, 'http://127.0.0.1:1', '', 'UTC', 0, 0, ?2)",
        params![id, db::now_ms()],
    )
    .unwrap();
}

fn count_fts_objects(conn: &Connection) -> (bool, Vec<String>) {
    let has_table = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages_fts'",
            [],
            |_| Ok(()),
        )
        .is_ok();
    let mut stmt = conn
        .prepare(
            "SELECT name FROM sqlite_master
             WHERE type='trigger' AND name IN ('messages_ai','messages_ad','messages_au')
             ORDER BY name ASC",
        )
        .unwrap();
    let triggers = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    (has_table, triggers)
}

#[test]
fn legacy_user_version_1_migration_recreates_fts5_triggers_and_backfills_history() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy.sqlite");
    let deleted_id: String;
    let tid: String;
    {
        let db = db::open(&db_path).unwrap();
        let conn = db.lock().unwrap();
        let ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(ver, 5);
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_leg", "History").unwrap();
        tid = t.id.clone();

        // Record one message while FTS5 is present, then simulate a pre-v0.5 DB that has
        // user_version = 1 but predates messages_fts and its triggers.
        deleted_id = db::record_message(
            &conn,
            DEFAULT_TENANT,
            &tid,
            "desk",
            None,
            "in",
            "ghost_deleted_pre_migration",
            &[],
            None,
        )
        .unwrap();

        conn.execute_batch(
            "DROP TRIGGER messages_ai;
             DROP TRIGGER messages_ad;
             DROP TRIGGER messages_au;
             DROP TABLE messages_fts;
             PRAGMA user_version = 1;",
        )
        .unwrap();

        let (has_table, triggers) = count_fts_objects(&conn);
        assert!(!has_table);
        assert!(triggers.is_empty());

        // Delete the ghost row and insert historical rows directly while no FTS5 table/triggers exist.
        conn.execute("DELETE FROM messages WHERE id=?1", [&deleted_id]).unwrap();
        let now = db::now_ms();
        for (i, body) in [
            "historical ledger 9482 settled",
            "Café crème reservation confirmed",
            "Kyoto 寿司 dinner itinerary",
            "legacy annual tax receipt 2024",
        ]
        .iter()
        .enumerate()
        {
            conn.execute(
                "INSERT INTO messages(id, tenant_id, thread_id, channel_id, direction, body, media_json, created_at)
                 VALUES (?1, ?2, ?3, 'desk', 'in', ?4, '[]', ?5)",
                params![format!("hist_{i}"), DEFAULT_TENANT, tid, body, now + i as i64],
            )
            .unwrap();
        }
    }

    // Reopen with db::open(): ensure_messages_fts must recreate table + triggers AND backfill history.
    let reopened = db::open(&db_path).unwrap();
    let conn = reopened.lock().unwrap();
    let (has_table, triggers) = count_fts_objects(&conn);
    assert!(has_table, "messages_fts table must be recreated on reopen");
    assert_eq!(triggers, vec!["messages_ad", "messages_ai", "messages_au"]);
    fts_integrity_check(&conn).expect("backfilled messages_fts must pass integrity-check");

    assert!(db::search_messages(&conn, DEFAULT_TENANT, "ghost_deleted_pre_migration", 10).unwrap().is_empty());
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "historical ledger", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "cafe creme", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "Kyoto", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "receipt 2024", 10).unwrap().len(), 1);

    // Live trigger check after migration: inserting a new row must be immediately searchable.
    db::record_message(&conn, DEFAULT_TENANT, &tid, "desk", None, "in", "post_migration_live_entry", &[], None).unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "post_migration_live_entry", 10).unwrap().len(), 1);
    fts_integrity_check(&conn).expect("post-insert messages_fts must pass integrity-check");
}

#[test]
fn hostile_unicode_and_diacritic_fts5_fuzz_matrix() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_fuzz", "Fuzz").unwrap();

    // Unit-level sanitizer invariants.
    assert_eq!(db::sanitize_fts5_query(""), None);
    assert_eq!(db::sanitize_fts5_query("   \t\r\n  "), None);
    assert_eq!(db::sanitize_fts5_query("*** --- ::\"\"()[]{}"), None);
    assert_eq!(db::sanitize_fts5_query("\0\x01\x02\x1b\x7f"), None);
    assert_eq!(db::sanitize_fts5_query("🚀 🎉"), None);
    assert_eq!(db::sanitize_fts5_query("foo\0bar"), Some("\"foobar\"*".into()));
    assert_eq!(db::sanitize_fts5_query("\x01\x1b[31mred\x1b[0m"), Some("\"[31mred[0m\"*".into()));
    assert_eq!(db::sanitize_fts5_query("--- foo +++"), Some("\"foo\"*".into()));
    assert_eq!(db::sanitize_fts5_query("\"unclosed"), Some("\"\"\"unclosed\"*".into()));
    assert_eq!(db::sanitize_fts5_query("a\"b\"c"), Some("\"a\"\"b\"\"c\"*".into()));
    assert_eq!(db::sanitize_fts5_query("body:secret"), Some("\"body:secret\"*".into()));
    assert_eq!(db::sanitize_fts5_query("rowid:1"), Some("\"rowid:1\"*".into()));
    assert_eq!(
        db::sanitize_fts5_query("AND OR NOT NEAR"),
        Some("\"AND\"* \"OR\"* \"NOT\"* \"NEAR\"*".into())
    );
    // Token cap: >12 tokens must truncate to exactly 12 tokens.
    let twenty_tokens = (1..=20).map(|i| format!("tok{i:02}")).collect::<Vec<_>>().join(" ");
    let sanitized_20 = db::sanitize_fts5_query(&twenty_tokens).unwrap();
    assert_eq!(sanitized_20.split_whitespace().count(), 12);
    assert!(sanitized_20.contains("tok12"));
    assert!(!sanitized_20.contains("tok13"));

    // 255-char token ending with quote boundary & 2000-char strings must stay valid FTS5 expressions.
    let boundary_quote = format!("{}\"", "a".repeat(255));
    assert!(db::sanitize_fts5_query(&boundary_quote).is_some());
    let long_single = "z".repeat(2000);
    let long_sanitized = db::sanitize_fts5_query(&long_single).unwrap();
    assert!(long_sanitized.len() <= 260, "expected capped single token, got {}", long_sanitized.len());
    let long_multi = vec!["alpha"; 400].join(" ");
    assert!(db::sanitize_fts5_query(&long_multi).unwrap().split_whitespace().count() <= 12);

    // Seed diverse corpus covering diacritics, CJK, emoji, RTL, Cyrillic, quotes, and >2000-char bodies.
    let long_body = format!("needlemark {} tailmark", "fillerword ".repeat(210));
    assert!(long_body.len() > 2000);
    for body in [
        "Meet at Café Résumé for naïve crème brûlée",
        "東京のホテルを予約する trip plan",
        "Launch rocket 🚀 tomorrow morning",
        "🎉 celebration dinner reserved",
        "Actual phrase with literal body:secret and rowid:1 marker",
        "Plain secretphrase without column prefix",
        "quoted \"alpha\" path/to/file.rs",
        "t01 t02 t03 t04 t05 t06 t07 t08 t09 t10 t11 t12 t13 t14 t15 t16",
        "مرحبا بالعالم greeting",
        "привет мир russian note",
        long_body.as_str(),
    ] {
        db::record_message(&conn, DEFAULT_TENANT, &t.id, "desk", None, "in", body, &[], None).unwrap();
    }

    // Diacritic folding (both query->corpus and corpus->query).
    for q in ["café", "cafe", "Café", "resume", "résumé", "naive", "creme", "brulee", "brûlée"] {
        let hits = db::search_messages(&conn, DEFAULT_TENANT, q, 10).unwrap();
        assert_eq!(hits.len(), 1, "expected diacritic match for {q:?}");
    }

    // CJK, RTL, Cyrillic, and emoji queries.
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "東京のホテルを予約する", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "trip plan", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "مرحبا", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "привет", 10).unwrap().len(), 1);
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "🎉", 10).unwrap().is_empty());
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "🚀 launch", 10).unwrap().len(), 1);

    // Column-filter injection must NOT match "Plain secretphrase without column prefix".
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "body:secretphrase", 10).unwrap().is_empty());
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "rowid:1", 10).unwrap().len() <= 1);
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "rowid:99999", 10).unwrap().is_empty());

    // >12 tokens ignores token 13+, so adding bogus tail tokens still matches the 12-token prefix.
    let over_12 = "t01 t02 t03 t04 t05 t06 t07 t08 t09 t10 t11 t12 nonexistent999 bogus888";
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, over_12, 10).unwrap().len(), 1);

    // Very long message bodies are indexed in full (both head and tail terms are searchable).
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "needlemark", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "tailmark", 10).unwrap().len(), 1);

    // Hostile fuzz matrix: zero SQL errors across all malformed/adversarial inputs.
    let long_a = "a".repeat(2000);
    let quotes_2000 = "\"".repeat(2000);
    let colons_2000 = "body:".repeat(400);
    let nulls_2000 = "a\0b\x01c\x1b".repeat(500);
    let hostile_queries = [
        "\"",
        "\"\"",
        "\"\"\"",
        "\"unclosed phrase",
        "alpha\" \"beta",
        "body:foo AND NOT bar OR NEAR/3(baz)",
        "rowid:1 OR rowid:2",
        "messages_fts:match",
        "NEAR(\"a\" \"b\", 5)",
        "-excluded +included *wildcard^2",
        "foo* bar* baz* (x OR y)",
        "foo\0bar\0baz",
        "\x01\x02\x03\x04\x1b[2J\x7f",
        "\"cafe\0\" \"res\x1bume\"",
        "\\escape\\'single\"double",
        "DROP TABLE messages; --",
        "' OR '1'='1",
        "東京\0ホテル 🚀",
        long_a.as_str(),
        quotes_2000.as_str(),
        colons_2000.as_str(),
        nulls_2000.as_str(),
        boundary_quote.as_str(),
        "\"a\" \"b\" \"c\" \"d\" \"e\" \"f\" \"g\" \"h\" \"i\" \"j\" \"k\" \"l\" \"m\" \"n\"",
    ];
    for q in hostile_queries {
        let res = db::search_messages(&conn, DEFAULT_TENANT, q, 10);
        assert!(res.is_ok(), "search_messages errored on hostile query {q:?}: {res:?}");
    }
    fts_integrity_check(&conn).expect("fuzz corpus messages_fts must remain healthy");
}

#[test]
fn fts5_trigger_lifecycle_insert_update_body_non_body_and_delete() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_trig", "Lifecycle").unwrap();

    // 1. INSERT indexes immediately.
    let mid = db::record_message(
        &conn,
        DEFAULT_TENANT,
        &t.id,
        "desk",
        None,
        "out",
        "alpha original phrase",
        &[],
        None,
    )
    .unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "alpha", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "original", 10).unwrap().len(), 1);
    fts_integrity_check(&conn).unwrap();

    // 2. Non-body UPDATE (`pending_rest`, `media_json`, `turn_id`) must NOT fire messages_au or corrupt FTS5.
    conn.execute(
        "UPDATE messages SET pending_rest='deferred tail sentinel_777', media_json='[{\"name\":\"media_only_888\"}]', turn_id='turn_xyz' WHERE id=?1",
        [&mid],
    )
    .unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "alpha", 10).unwrap().len(), 1);
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "sentinel_777", 10).unwrap().is_empty());
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "media_only_888", 10).unwrap().is_empty());
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "turn_xyz", 10).unwrap().is_empty());
    fts_integrity_check(&conn).unwrap();

    // 3. UPDATE OF body removes old term and indexes new term.
    conn.execute(
        "UPDATE messages SET body='beta updated replacement phrase' WHERE id=?1",
        [&mid],
    )
    .unwrap();
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "alpha", 10).unwrap().is_empty());
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "original", 10).unwrap().is_empty());
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "beta", 10).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "replacement", 10).unwrap().len(), 1);
    fts_integrity_check(&conn).unwrap();

    // 4. Self-UPDATE of body preserves single clean entry.
    conn.execute("UPDATE messages SET body=body WHERE id=?1", [&mid]).unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "replacement", 10).unwrap().len(), 1);
    fts_integrity_check(&conn).unwrap();

    // 5. DELETE removes message from FTS5 index cleanly.
    conn.execute("DELETE FROM messages WHERE id=?1", [&mid]).unwrap();
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "beta", 10).unwrap().is_empty());
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "replacement", 10).unwrap().is_empty());
    fts_integrity_check(&conn).unwrap();
}

#[test]
fn heavy_churn_vacuum_into_backup_and_restore_preserves_counts_snippets_and_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("churn.sqlite");
    let backup_path = dir.path().join("churn-backup.sqlite");
    let restored_path = dir.path().join("churn-restored.sqlite");

    let mut expected_a = HashSet::new();
    let mut expected_b = HashSet::new();
    let mut deleted_tokens = Vec::new();

    {
        let db = db::open(&db_path).unwrap();
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        insert_tenant(&conn, "tenant-b");
        let t_a = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_a", "Alpha").unwrap();
        let t_b = db::create_thread(&conn, "tenant-b", "desk", "owner", "s_b", "Beta").unwrap();

        let mut ids_a = Vec::with_capacity(100);
        let mut ids_b = Vec::with_capacity(100);
        // Interleave 200 messages across 2 tenants (100 each).
        for i in 0..100usize {
            let tok_a = format!("item_a_{i:03}");
            let body_a = format!("sharedledger tenant_alpha_tag {tok_a} payload note");
            let id_a = db::record_message(&conn, DEFAULT_TENANT, &t_a.id, "desk", None, "in", &body_a, &[], None).unwrap();
            ids_a.push((i, id_a, tok_a));

            let tok_b = format!("item_b_{i:03}");
            let body_b = format!("sharedledger tenant_beta_tag {tok_b} payload note");
            let id_b = db::record_message(&conn, "tenant-b", &t_b.id, "desk", None, "in", &body_b, &[], None).unwrap();
            ids_b.push((i, id_b, tok_b));
        }

        // Delete 120 interleaved rows (60 per tenant: i % 5 < 3), leaving 40 per tenant with massive rowid gaps.
        for (i, id, tok) in ids_a {
            if i % 5 < 3 {
                conn.execute("DELETE FROM messages WHERE id=?1", [&id]).unwrap();
                deleted_tokens.push((DEFAULT_TENANT, tok));
            } else {
                expected_a.insert(tok);
            }
        }
        for (i, id, tok) in ids_b {
            if i % 5 < 3 {
                conn.execute("DELETE FROM messages WHERE id=?1", [&id]).unwrap();
                deleted_tokens.push(("tenant-b", tok));
            } else {
                expected_b.insert(tok);
            }
        }
        assert_eq!(expected_a.len(), 40);
        assert_eq!(expected_b.len(), 40);
        assert_eq!(deleted_tokens.len(), 120);
        fts_integrity_check(&conn).expect("pre-backup FTS5 must be healthy");
    }

    db::backup_database(&db_path, &backup_path).unwrap();
    db::restore_and_reconcile(&backup_path, &restored_path).unwrap();

    let restored = db::open(&restored_path).unwrap();
    let conn = restored.lock().unwrap();
    fts_integrity_check(&conn).expect("post-restore FTS5 integrity-check must succeed");

    // Surviving counts and snippet accuracy per tenant.
    let hits_a = db::search_messages(&conn, DEFAULT_TENANT, "sharedledger", 50).unwrap();
    let hits_b = db::search_messages(&conn, "tenant-b", "sharedledger", 50).unwrap();
    assert_eq!(hits_a.len(), 40);
    assert_eq!(hits_b.len(), 40);

    let mut seen_a = HashSet::new();
    for h in &hits_a {
        assert!(h.snippet.contains("tenant_alpha_tag"), "bad snippet A: {}", h.snippet);
        assert!(!h.snippet.contains("tenant_beta_tag"), "cross-tenant snippet leak A: {}", h.snippet);
        let tok = expected_a.iter().find(|tok| h.snippet.contains(tok.as_str())).expect("exact surviving token A");
        seen_a.insert(tok.clone());
    }
    assert_eq!(seen_a, expected_a);

    let mut seen_b = HashSet::new();
    for h in &hits_b {
        assert!(h.snippet.contains("tenant_beta_tag"), "bad snippet B: {}", h.snippet);
        assert!(!h.snippet.contains("tenant_alpha_tag"), "cross-tenant snippet leak B: {}", h.snippet);
        let tok = expected_b.iter().find(|tok| h.snippet.contains(tok.as_str())).expect("exact surviving token B");
        seen_b.insert(tok.clone());
    }
    assert_eq!(seen_b, expected_b);

    // Zero cross-tenant leakage.
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "tenant_beta_tag", 50).unwrap().is_empty());
    assert!(db::search_messages(&conn, "tenant-b", "tenant_alpha_tag", 50).unwrap().is_empty());

    // Zero resurrected deleted rows.
    for (tenant, tok) in &deleted_tokens {
        assert!(
            db::search_messages(&conn, tenant, tok, 5).unwrap().is_empty(),
            "deleted row {tok} resurrected for {tenant}"
        );
    }

    // Post-restore writes index cleanly.
    let t_a_id: String = conn.query_row("SELECT id FROM threads WHERE tenant_id=?1 LIMIT 1", [DEFAULT_TENANT], |r| r.get(0)).unwrap();
    db::record_message(&conn, DEFAULT_TENANT, &t_a_id, "desk", None, "in", "sharedledger post_restore_fresh_row", &[], None).unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "post_restore_fresh_row", 5).unwrap().len(), 1);
    fts_integrity_check(&conn).unwrap();
}

#[test]
fn restore_over_existing_divergent_db_rebuilds_fts5_and_reconciles_inflight_state() {
    let dir = tempfile::tempdir().unwrap();
    let src_path = dir.path().join("src.sqlite");
    let backup_path = dir.path().join("backup.sqlite");
    let target_path = dir.path().join("target.sqlite");

    let now = db::now_ms();
    {
        let src = db::open(&src_path).unwrap();
        let conn = src.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "42", "s_src", "Source").unwrap();
        db::record_message(&conn, DEFAULT_TENANT, &t.id, "telegram", None, "in", "restore_marker_alpha", &[], None).unwrap();

        // Orphaned `sending` external row (should reconcile -> unconfirmed) and `queued` external row (-> held).
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, body, media_json, status, delivery_state, next_attempt_at, created_at, fence)
             VALUES ('ob_sending', 'default', 'telegram', '42', ?1, 'reply', 'inflight', '[]', 'claimed', 'sending', ?2, ?2, 2)",
            params![t.id, now - 60_000],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, body, media_json, status, delivery_state, next_attempt_at, created_at)
             VALUES ('ob_queued', 'default', 'telegram', '42', ?1, 'reminder', 'queued ext', '[]', 'queued', 'queued', ?2, ?2)",
            params![t.id, now - 10_000],
        )
        .unwrap();
        // Active submitting inbound lease (should release lease + mark uncertain).
        conn.execute(
            "INSERT INTO inbound_requests(id, tenant_id, channel_id, peer_id, client_request_id, thread_id, raw_text, admission_state, lease_owner, lease_expires_at, received_at, created_at, updated_at)
             VALUES ('ir_sub', 'default', 'telegram', '42', 'cr_sub', ?1, 'go', 'submitting', 'worker-1', ?2, ?3, ?3, ?3)",
            params![t.id, now + 60_000, now],
        )
        .unwrap();
    }

    {
        let tgt = db::open(&target_path).unwrap();
        let conn = tgt.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_tgt", "Target").unwrap();
        db::record_message(&conn, DEFAULT_TENANT, &t.id, "desk", None, "in", "old_target_marker_zzz", &[], None).unwrap();
    }

    db::backup_database(&src_path, &backup_path).unwrap();
    let summary = db::restore_and_reconcile(&backup_path, &target_path).unwrap();
    assert_eq!(summary.reconciled_outbox, 2);
    assert_eq!(summary.released_leases, 1);

    let tgt = db::open(&target_path).unwrap();
    let conn = tgt.lock().unwrap();
    fts_integrity_check(&conn).unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "restore_marker_alpha", 10).unwrap().len(), 1);
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "old_target_marker_zzz", 10).unwrap().is_empty());

    let sending_state: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id='ob_sending'", [], |r| r.get(0)).unwrap();
    let queued_state: String = conn.query_row("SELECT delivery_state FROM outbox WHERE id='ob_queued'", [], |r| r.get(0)).unwrap();
    let (adm_state, lease_owner): (String, Option<String>) = conn
        .query_row("SELECT admission_state, lease_owner FROM inbound_requests WHERE id='ir_sub'", [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    assert_eq!(sending_state, "unconfirmed");
    assert_eq!(queued_state, "held");
    assert_eq!(adm_state, "uncertain");
    assert!(lease_owner.is_none());

    // Safety pre-restore copy preserves the previous target DB contents.
    let pre_restore = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.contains("pre-restore-")))
        .expect("pre-restore safety copy must exist");
    let safety = db::open(&pre_restore).unwrap();
    let sconn = safety.lock().unwrap();
    assert_eq!(db::search_messages(&sconn, DEFAULT_TENANT, "old_target_marker_zzz", 10).unwrap().len(), 1);
}

#[test]
fn backup_and_restore_error_paths_preserve_target_fts5() {
    let dir = tempfile::tempdir().unwrap();
    let src_path = dir.path().join("wal.sqlite");
    let backup_path = dir.path().join("wal-backup.sqlite");
    let restored_path = dir.path().join("wal-restored.sqlite");

    // Missing source / backup files fail cleanly.
    assert!(db::backup_database(&dir.path().join("missing.sqlite"), &backup_path).is_err());
    assert!(db::restore_and_reconcile(&dir.path().join("missing.sqlite"), &restored_path).is_err());

    {
        let db = db::open(&src_path).unwrap();
        let conn = db.lock().unwrap();
        conn.execute_batch("PRAGMA wal_autocheckpoint = 0;").unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_wal", "WAL").unwrap();
        let del = db::record_message(&conn, DEFAULT_TENANT, &t.id, "desk", None, "in", "gap_row_uncheckpointed", &[], None).unwrap();
        db::record_message(&conn, DEFAULT_TENANT, &t.id, "desk", None, "in", "uncheckpointed_crème_note", &[], None).unwrap();
        conn.execute("DELETE FROM messages WHERE id=?1", [&del]).unwrap();
        db::backup_database(&src_path, &backup_path).unwrap();
    }

    db::restore_and_reconcile(&backup_path, &restored_path).unwrap();

    // Corrupt backup must fail without damaging restored_path or its FTS5 index.
    let corrupt_path = dir.path().join("corrupt.sqlite");
    std::fs::write(&corrupt_path, b"corrupted sqlite header payload").unwrap();
    assert!(db::restore_and_reconcile(&corrupt_path, &restored_path).is_err());

    let restored = db::open(&restored_path).unwrap();
    let conn = restored.lock().unwrap();
    fts_integrity_check(&conn).unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "uncheckpointed_creme_note", 10).unwrap().len(), 1);
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "gap_row_uncheckpointed", 10).unwrap().is_empty());
}

#[test]
fn concurrent_fts5_search_and_writes_under_db_mutex_stay_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let db = db::open(&dir.path().join("conc.sqlite")).unwrap();
    let (thread_a, thread_b) = {
        let conn = db.lock().unwrap();
        db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
        insert_tenant(&conn, "tenant-b");
        let ta = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_ca", "CA").unwrap();
        let tb = db::create_thread(&conn, "tenant-b", "desk", "owner", "s_cb", "CB").unwrap();
        (ta.id, tb.id)
    };

    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();

    // 4 writers: each inserts 40 messages (every 4th gets updated, every 5th gets deleted -> 32 survivors each = 128 total).
    for w in 0..4usize {
        let db_c = db.clone();
        let b_c = barrier.clone();
        let tid = if w % 2 == 0 { thread_a.clone() } else { thread_b.clone() };
        let tenant = if w % 2 == 0 { DEFAULT_TENANT } else { "tenant-b" };
        handles.push(thread::spawn(move || {
            b_c.wait();
            let mut surviving = 0usize;
            for i in 0..40usize {
                let conn = db_c.lock().unwrap();
                let body = format!("concurrentsync worker_{w} seq_{i:02} café");
                let id = db::record_message(&conn, tenant, &tid, "desk", None, "in", &body, &[], None).unwrap();
                if i % 5 == 0 {
                    conn.execute("DELETE FROM messages WHERE id=?1", [&id]).unwrap();
                } else {
                    if i % 4 == 0 {
                        let updated = format!("concurrentsync worker_{w} updated_{i:02} résumé");
                        conn.execute("UPDATE messages SET body=?1 WHERE id=?2", params![updated, id]).unwrap();
                    }
                    surviving += 1;
                }
            }
            surviving
        }));
    }

    // 4 readers: spam searches including hostile syntax, diacritics, and clamped limits while writes execute.
    for r in 0..4usize {
        let db_c = db.clone();
        let b_c = barrier.clone();
        handles.push(thread::spawn(move || {
            b_c.wait();
            let queries = [
                "concurrentsync",
                "cafe",
                "resume",
                "\"OR\": *** ---",
                "body:concurrentsync",
                "nonexistent_xyz_999",
            ];
            let limits = [0usize, 1, 10, 50, 500];
            let tenant = if r % 2 == 0 { DEFAULT_TENANT } else { "tenant-b" };
            for i in 0..120usize {
                let conn = db_c.lock().unwrap();
                let q = queries[(i + r) % queries.len()];
                let lim = limits[i % limits.len()];
                let hits = db::search_messages(&conn, tenant, q, lim).unwrap();
                assert!(hits.len() <= lim.clamp(1, 50));
            }
            0usize
        }));
    }

    let total_expected: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
    assert_eq!(total_expected, 128);

    let conn = db.lock().unwrap();
    fts_integrity_check(&conn).expect("FTS5 must remain consistent after concurrent churn");
    // 2 writers per tenant * 32 surviving rows = 64 per tenant; query limit caps at 50.
    let count_a: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages_fts JOIN messages m ON m.rowid = messages_fts.rowid
             WHERE messages_fts MATCH '\"concurrentsync\"*' AND m.tenant_id = ?1",
            [DEFAULT_TENANT],
            |r| r.get(0),
        )
        .unwrap();
    let count_b: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages_fts JOIN messages m ON m.rowid = messages_fts.rowid
             WHERE messages_fts MATCH '\"concurrentsync\"*' AND m.tenant_id = 'tenant-b'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count_a, 64);
    assert_eq!(count_b, 64);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "worker_1", 50).unwrap().len(), 0);
    assert_eq!(db::search_messages(&conn, "tenant-b", "worker_0", 50).unwrap().len(), 0);
}

#[test]
fn fts5_otp_redaction_and_limit_clamping() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "telegram", "77", "s_otp", "Security").unwrap();

    // Inbound bare OTP is redacted before storage so it never enters FTS5.
    db::record_message(&conn, DEFAULT_TENANT, &t.id, "telegram", None, "in", "482910", &[], None).unwrap();
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "482910", 10).unwrap().is_empty());
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "verification code redacted", 10).unwrap().len(), 1);

    // Non-OTP inbound containing digits remains searchable.
    db::record_message(&conn, DEFAULT_TENANT, &t.id, "telegram", None, "in", "Order 774411 shipped", &[], None).unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "774411", 10).unwrap().len(), 1);

    // Outbound bare digits are not redacted.
    db::record_message(&conn, DEFAULT_TENANT, &t.id, "telegram", None, "out", "991122", &[], None).unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "991122", 10).unwrap().len(), 1);

    // Limit clamping: 0 -> 1, 999 -> 50.
    for i in 0..60usize {
        db::record_message(
            &conn,
            DEFAULT_TENANT,
            &t.id,
            "telegram",
            None,
            "in",
            &format!("clamptest entry {i:02}"),
            &[],
            None,
        )
        .unwrap();
    }
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "clamptest", 0).unwrap().len(), 1);
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "clamptest", 999).unwrap().len(), 50);
    let hit = &db::search_messages(&conn, DEFAULT_TENANT, "clamptest entry 05", 5).unwrap()[0];
    assert_eq!(hit.thread_title, "Security");
    assert!(hit.snippet.contains("entry 05"));
    fts_integrity_check(&conn).unwrap();
}

#[test]
fn fts5_thread_cascade_delete_clears_index_and_passes_integrity_check() {
    let db = db::open_memory().unwrap();
    let conn = db.lock().unwrap();
    db::ensure_default_tenant(&conn, "http://127.0.0.1:1", "", "UTC", 0, 0).unwrap();
    let t = db::create_thread(&conn, DEFAULT_TENANT, "desk", "owner", "s_cas", "Cascade").unwrap();
    db::record_message(&conn, DEFAULT_TENANT, &t.id, "desk", None, "in", "cascade_orphan_probe_42", &[], None).unwrap();
    assert_eq!(db::search_messages(&conn, DEFAULT_TENANT, "cascade_orphan_probe_42", 10).unwrap().len(), 1);

    // Deleting a thread cascades to messages via FK ON DELETE CASCADE, firing messages_ad.
    conn.execute("DELETE FROM threads WHERE id=?1", [&t.id]).unwrap();
    let msg_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0)).unwrap();
    assert_eq!(msg_cnt, 0);
    let raw_fts_hits: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH '\"cascade_orphan_probe_42\"*'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(raw_fts_hits, 0, "ON DELETE CASCADE must remove rows from messages_fts directly");
    assert!(db::search_messages(&conn, DEFAULT_TENANT, "cascade_orphan_probe_42", 10).unwrap().is_empty());
    fts_integrity_check(&conn).expect("messages_fts must pass integrity-check after thread cascade delete");
}
