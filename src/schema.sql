CREATE TABLE IF NOT EXISTS tenants (
    id TEXT PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    kageha_url TEXT NOT NULL,
    kageha_token TEXT NOT NULL DEFAULT '',
    kageha_source TEXT NOT NULL DEFAULT 'managed',
    timezone TEXT NOT NULL DEFAULT 'UTC',
    quiet_start INTEGER NOT NULL DEFAULT 22,
    quiet_end INTEGER NOT NULL DEFAULT 8,
    digest_hour INTEGER,
    bridge_token_hash TEXT,
    public_url TEXT,
    autonomy TEXT NOT NULL DEFAULT 'auto_review',
    invite_quota INTEGER NOT NULL DEFAULT 0,
    invites_used INTEGER NOT NULL DEFAULT 0,
    invited_by_tenant_id TEXT,
    password_hash TEXT,
    claimed_at INTEGER,
    llm_daily_limit INTEGER NOT NULL DEFAULT 200,
    search_daily_limit INTEGER NOT NULL DEFAULT 100,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS auth_sessions (
    token_hash TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    role TEXT NOT NULL DEFAULT 'owner',
    expires_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS invites (
    code_hash TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    expires_at INTEGER NOT NULL,
    used_at INTEGER
);

CREATE TABLE IF NOT EXISTS threads (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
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
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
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
CREATE INDEX IF NOT EXISTS idx_messages_tenant_cursor
    ON messages(tenant_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_messages_tenant_thread_cursor
    ON messages(tenant_id, thread_id, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS outbox (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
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

CREATE TABLE IF NOT EXISTS outbound_policy_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    channel_id TEXT NOT NULL,
    category TEXT NOT NULL,
    dispatched_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_policy_log_window
    ON outbound_policy_log(tenant_id, channel_id, dispatched_at);

CREATE TABLE IF NOT EXISTS schedule_deliveries (
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    schedule_id TEXT NOT NULL,
    due_at INTEGER NOT NULL,
    delivered_at INTEGER NOT NULL,
    PRIMARY KEY(tenant_id, schedule_id, due_at)
);

CREATE TABLE IF NOT EXISTS media_blobs (
    token TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    filename TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    ephemeral INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS channel_configs (
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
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
    ingested_media_tokens_json TEXT,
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
    expected_revision INTEGER,
    meta_json TEXT NOT NULL DEFAULT '{}',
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
    tenant_id TEXT PRIMARY KEY DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    preferred_link_id TEXT REFERENCES verified_channel_links(id),
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS tenant_provisioning_ops (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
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
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    scope TEXT NOT NULL DEFAULT 'deliver',
    revoked_at INTEGER,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_gateway_tokens_tenant
    ON managed_gateway_tokens(tenant_id, revoked_at);

CREATE TABLE IF NOT EXISTS kv_state (
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    ns TEXT NOT NULL,
    k TEXT NOT NULL,
    val_text TEXT NOT NULL DEFAULT '',
    val_int INTEGER NOT NULL DEFAULT 0,
    expires_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, ns, k)
);
CREATE INDEX IF NOT EXISTS idx_kv_state_expiry ON kv_state(ns, expires_at) WHERE expires_at > 0;
CREATE INDEX IF NOT EXISTS idx_inbound_thread ON inbound_requests(tenant_id, thread_id);

CREATE TABLE IF NOT EXISTS pair_codes (
    code_hash TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    expires_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pair_codes_tenant ON pair_codes(tenant_id);

CREATE TABLE IF NOT EXISTS hub_proxy_usage (
    tenant_id TEXT NOT NULL DEFAULT 'default' REFERENCES tenants(id) ON DELETE CASCADE,
    day_utc TEXT NOT NULL,
    kind TEXT NOT NULL,
    req_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, day_utc, kind)
);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts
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
END;
