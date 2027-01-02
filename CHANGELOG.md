# Changelog

All notable changes to **Yori** are documented in this file.

## [0.6.0] - 2027-01-02

Reliability, safety, usability, and verifiability release introducing Watch Live + Take Control in Personal Desk, a tamper-evident receipt ledger with Morning Brief external anchoring, unified durable multi-channel intake, proactive OAuth reconnect links, ChatGPT/Claude history import, schema v10–v16 covering-index optimizations, and Personal Desk UX upgrades.

### Highlights
- **Watch Live + Take Control in Personal Desk:** Adds a collapsible live browser viewport inside active conversation headers backed by cookie-authenticated, origin-checked Desk browser routes (`/api/desk/threads/{id}/browser/*`), isolated from single-use `/handoff/{token}` links. Enforces read-only frame streaming while watching, zero-allocation RFC 8259 control-frame filtering (stripping `autoTake` and dropping `resize`/`layout` including unicode escapes), disconnect-to-pause safety, `404`/`409` reconnect halt, live frame freshness pills, and strict Kageha lease-return receipts.
- **Tamper-Evident Receipt Ledger, Morning Brief Anchoring & Open-Loops Clarity:** Adds a hash-chained `receipt_ledger` with detached HMAC checkpoints (`yori ledger [verify|checkpoint]`), appends the verified ledger sequence and 12-hex SHA-256 head hash to outbound Morning Briefs and Daily Digests, surfaces `ledger_anchor` badges in `MorningBriefDeck` via $O(\log N)$ primary-key head lookups in `desk::overview`, and displays honest status pills and evidence lines on active Open Loops.
- **Durable Multi-Channel Intake & Email Hydration:** Unifies transactional `inbound_requests` intake across channels, enforces occurrence-bound parked-question lifecycles and quote isolation, hardens AgentMail hydration and backfill cursors against head-of-line starvation, and guarantees strict cross-tenant isolation.
- **Autonomous Execution, Proactive Alert Fencing & OAuth Reconnect Links:** Hardens full-mode auto-approval with monotone worst-severity receipt floors and honest phone-channel caveats, binds proactive-alert replies to fenced threads while omitting external loopback URLs, and sends proactive OAuth reconnect alerts backed by two-phase HMAC `/connect/{token}` handoffs with hysteresis and self-healing health recovery.
- **ChatGPT & Claude History Importer (`yori import chatgpt|claude <path>`):** Parses official `custom_instructions.json`, `user.json`, `memories.json`, `projects.json`, and `conversations.json` exports in a single bounded pass with $O(k)$ earliest-prompt selection, secret redaction, `--dry-run` preview, CAS HTTP updates, and explicit untrusted-data framing (never staging executable skills).
- **Schema v10–v16 Performance & Personal Desk UX:** Adds an exhaustive finite-state safety model checker for `src/outbound_gate.rs` (360 states / 1,727 transitions / 0 violations), adaptive per-account circuit breaking, partial covering SQLite indexes for zero-sort bounded outbox scans, zero-allocation secret-detection fast paths, ephemeral media isolation, and upgraded Personal Desk onboarding and mobile UX.

## [0.5.2] - 2026-12-29

Core runtime hardening release: provenance-safe cross-board corroboration, workspace file-manifest awareness, monotonic outbox fencing, and multi-user Hub authentication & isolation improvements.

### Highlights
- **Provenance-Safe Cross-Board Corroboration & Thread Digests:** Adds private-owner cross-thread corroboration capsules and bounded recent-request digests with strict provenance gating (excluding email, forwarded, group, unverified, superseded, OTP, redacted, and credential-bearing notes), camelCase/separator credential filtering, and IPW-ACI calibrated thread routing.
- **Workspace File-Manifest Injection:** Parses Kageha `/api/project/files` entries (including structured objects), enforces unique per-request delimiter boundaries bound in `personal_context`, and gates manifest injection through the same canonical owner-provenance check.
- **Fenced Outbox & Coalesced Bundle Hardening:** Enforces monotonic one-integer outbox fences in SQLite triggers, Page-CUSUM proactive undo-hold escalation, per-sibling revalidation on retried coalesced bundles (`expires_at`, 24h expiry, `superseded`, `unknown`, link authorization), fail-closed handling for legacy `NULL raw_body` carriers, and live-sibling requeueing when a carrier is suppressed.
- **Core Runtime & Hub Reliability:** Adds Ky Fan admission budgeting, UTF-8-safe markdown rendering, lag-2 voice-activity gating, `ring`-backed crypto, Hub owner password & device pairing flows, per-user invite quotas, and BuildKit/Docker hardening.

## [0.5.1] - 2026-12-25

Patch release adding 1-tap Personal Desk sign-in links from verified private chats and Rust 1.101 Clippy compatibility.

### Highlights
- **1-Tap Personal Desk Sign-In from Chat (`desk` / `/desk`):** Verified workspace owners on private messaging channels (Telegram, Linq iMessage, Mac Messages, WhatsApp QR, Twilio SMS/WhatsApp) can text `desk`, `/desk`, `open desk`, or `desk link` to receive a single-use, 15-minute `/desk/#magic=...` sign-in link with zero LLM calls and redacted `inbound_requests` summaries. Explicitly rejects email, non-owner links, loopback URLs, and non-HTTPS Hub URLs.
- **Rust 1.101 Clippy Compatibility:** Updated `bool::then` float divisions in `src/db.rs` usage summaries to `bool::then_some`.

## [0.5.0] - 2026-12-24

Chief of Staff with scoped Specialist Staff, lean v0.5.0 UX & proactive safety controls, and a public-repo-safe multi-user Hub deployment kit with full cross-tenant hardening.

### Highlights
- **Chief of Staff & Scoped Specialist Staff:** Adds read-only specialist staff presets (`Researcher`, `Skeptic & Reviewer`, `Librarian`) managed via `GET/PUT/DELETE /api/desk/staff` and `POST /api/desk/staff/draft` with revision-safe CAS edits (`409` handling), live `staff_workers` SSE streaming, thread-family scoping, explicit `stop` controls, delegated-approval safety guards (blocking reactions and bare `approve`), and fail-closed shared-runtime detection in Hub mode.
- **Lean UX, Search, Capture Kit & Proactive Safety:** Adds SQLite FTS5 message search with OTP redaction, Capture Kit (`yori capture` & scoped bearer tokens), held-message undo grace window (`POST /api/desk/outbox/{id}/cancel`), decision-aware quiet hours & coalesced delivery bundles, ephemeral audio burn-on-accept, safe `👍`/`👎`/`🧠` reaction micro-actions with risk allowlisting, and pure-HTTP `yori import` for OpenClaw/Goose profiles.
- **Public Multi-User Hub Deployment Kit (`deploy/hub/`):** Ships a lean single-VPS kit (`compose.yaml`, `Caddyfile`, `tenant.base.yaml`, self-contained `Dockerfile.kageha`, `hub.sh`, `yori-firewall.service`, `.env.example`, and `docs/HUB_DEPLOYMENT.md`) running 1 Caddy + 1 Yori Hub + 1 uncaged isolated Kageha container per user (`bubblewrap`, Chromium/`kageha-browser`, Python, Node, full public internet) over dedicated `yt-<slug>` bridges with atomic `iptables`/`ip6tables` tenant & metadata isolation.
- **Multi-Tenant Hub Security Hardening:** Enforces strict `YORI_MODE` parsing, required per-tenant `kageha_token`, unique canonical Kageha endpoints per tenant, strict `suspend`/`resume`/`teardown` lifecycle transitions, no-redirect Kageha HTTP client, DNS-pinned chunk-streamed 16 MiB Hub remote media downloads, unconditional Hub `Content-Security-Policy: sandbox` and stripped public integration redirects, disabled shared OAuth client secrets & SSRF base-URL overrides in Hub mode, and tenant-namespaced (`own:<tenant_id>` / `bridge:<tenant_id>`) channel link & dispatch isolation across Telegram, Linq, WhatsApp, Email, and Mac Bridge.

## [0.4.0] - 2026-12-24

Major daily-assistant release: zero-ceremony onboarding & Linux/Docker hardening, installable Owner Desk PWA with VAPID Web Push and voice notes, revision-safe Routines & Watchers, Morning Brief, scoped approvals, live task plans, Activity & Receipt Ledger, and a comprehensive compaction pass.

### Highlights
- **Zero-Ceremony Onboarding & Linux/Docker Hardening:** Listener-first startup with live `/health` collision detection, 5-tier Kageha discovery with ephemeral `KAGEHA_URL` override, unified `/api/desk/readiness`, `0600` non-destructive `.env` merging (`yori init`), child-process env allowlists, owner-only `0600` SQLite WAL + atomic `VACUUM INTO` backups/restores, Debian 12 Bookworm glibc release builds, and atomic `install.sh` binary swaps.
- **Installable Owner Desk PWA & VAPID Web Push:** Ships `manifest.webmanifest`, icons, and a vanilla service worker (`sw.js`, bypassing `/api/*`, `/hooks/*`, `/health`, and `/share`) with authenticated mobile `share_target` single-use drafts. Implements RFC 8292 ES256 VAPID + RFC 8291 `aes128gcm` Web Push over the existing `ring` crate (zero new runtime dependencies), with DNS-pinned `no_proxy` SSRF protection across IPv4/IPv6 and strict routing through `outbound_gate.rs`.
- **Voice Notes & Native Audio Delivery:** Adds in-Desk `MediaRecorder` voice-note recording (with acquisition/unmount/cancel stream cleanup) alongside native Telegram `sendVoice` (with safe fallback and full multipart receipts) and WhatsApp QR PTT delivery.
- **Routines, `web_diff` Watchers & Morning Brief:** Full revision-safe schedule CRUD (`GET`/`PATCH`/`pause`/`resume`/`run`/`delete`) with idempotent `run_existing`, zero-token conditional HTTP `web_diff` watchers, and a pinned Morning Brief card with silent-run suppression and grace-window honesty.
- **Live Plans, Scoped Approvals & Activity Ledger:** Streams ephemeral live task-plan snapshots over SSE, supports truthful steering and server-authoritative `"Think harder"` reasoning escalation, enforces optimistic revision CAS (`409` conflict handling) and engine-declared scopes on approvals, adds a 3-tab Memory & Activity workspace with `"Remember"` CAS micro-actions, bounded inline PDF/CSV/text previews with strict MIME sanitization, email forwarding provenance fencing, opt-in gated Google Calendar writes, and remote-safe MCP OAuth relay + paste-back.

## [0.3.3] - 2026-12-16

Lean autonomous harness release: Wave 1 & Wave 2 Kageha pairing, live interactive browser handoff, blind secret handoff, factual supersession, native Telegram 1-tap approvals, and −606 net LOC cleanup.

### Highlights
- **Native Live Browser Handoff & Burst-Safe Routing:** Probes live Kageha `kageha-browser` sessions concurrently, bypasses the warm-cache burst window for handoff requests, serves one-time HTTPS `/handoff/<token>` interactive WebSocket canvas links with single-use burn (`410 Gone`), guards `ResizeObserver` cleanup on handback, and auto-resumes turns after **Done — Hand Back**.
- **Blind Secret Micro-Handoff (`/handoff/secret/<token>`):** Purpose-separated HMAC tokens with link-preview-safe `GET`, direct encrypted redeem into Kageha's credential vault (`POST /api/secret-handoffs/{id}/redeem`), single-use burn, exact continuation wakeup, and zero plaintext written to Yori SQLite or logs.
- **Factual Supersession Gate & Mid-Turn Milestones:** Validates queued proactive notifications (local and Mac bridge claims) live against `POST /api/notifications/validate` outside SQLite locks so superseded/expired alerts are suppressed before dispatch; pushes mid-turn `owner_notify` milestones with shared dedupe.
- **Native Telegram Inline Approvals & Causal `quoted_ref`:** Adds 34-byte action-specific HMAC inline approval buttons (`callback_query` polling/webhook + button cleanup), verified typing indicators, exact swipe-reply approval binding, and structured `quoted_ref` (`message_id`, `thread_id`, `turn_id`) across `/api/chat/stream` and `/api/chat/steer`.
- **Reliability, Concurrency & Deliverable Polish:** 240s lease with 80s generation-checked renewal, opt-in async Desk sends (`HTTP 202`), unified authoritative `stop` cancellation, interactive FIFO anti-starvation, 8-slot per-destination concurrent dispatch, Desk/email Markdown preservation with internal `artifacts/` link stripping, bare deliverable path attachment (`outputs/*.pdf`), Kageha `work-inbox`/`continuity`/`eval` Desk proxy, and removal of stale Desk voice polling.

## [0.3.1] - 2026-12-08

End-to-end iMessage hardening, full archive/video/document format support, managed local browser supervision, and unified reminders.

### Highlights
- **Full Inbound & Outbound File Format Support (16 MiB Aligned):** Table-driven MIME and extension handling for images (`.png`, `.jpg`, `.heic`, `.webp`, `.svg`), video (`.mp4`, `.mov`, `.webm`, `.mkv`), audio, documents (`.pdf`, `.docx`, `.xlsx`, `.pptx`, `.csv`, `.md`, `.html`, `.txt`), calendar/data (`.ics`, `.vcf`, `.json`, `.yaml`), and archives (`.zip`, `.tar.gz`, `.tgz`, `.tar`, `.gz`, `.7z`). Aligns Owner Desk (`DefaultBodyLimit` raised to 18 MiB / 16 MiB file cap) and remote inbound downloads with Kageha's 16 MiB session upload limit, and surfaces explicit errors instead of silently dropping oversized or failed inbound attachments.
- **Resilient Linq Media Delivery & Resends:** Falls back to honest text + per-item attachment delivery when Linq returns `4xx` on a media bundle, clears stale `outbox.suppression_reason` upon delivery success, and extracts markdown-linked session paths (`workspace/...`, `artifacts/...`) so file resends actually re-attach files.
- **Managed Local `kageha-browser` Supervision:** Automatically discovers and supervises sibling `kageha-browser` (with a `0700` `browser-standalone` state directory and detected Chrome/Chromium) alongside local `kageha-loop`, enabling live browser navigation and inline screenshot delivery over iMessage.
- **Unified `reminders` & Orphan-Free Phone Chunking:** Merges active Kageha `kind="reminder"` schedules into Yori's deterministic `reminders` command, and keeps section headings and `:` lead-ins attached to their following paragraph/list across multi-bubble phone splits.

## [0.3.0] - 2026-10-12

Full autonomy, end-to-end creative media delivery, and human-friendly messaging release.

### Highlights
- **Full Autonomy by Default (`YORI_AUTONOMY=full` + Owner Desk Selector):** Explicitly configures Kageha sessions via `POST /api/permissions` (`profile: "full"`, `confirm_full: true`) with an Owner Desk → Models toggle (`Full Autonomy` / `Auto-Review` / `Ask Before Actions`), eliminating read-only refusals and unlocking autonomous multi-step execution & video scene generation (`personal_context.scene_video = "generate"`).
- **End-to-End Slide, Image & Video Delivery:** Downloads Kageha `turn_artifacts` and deliverables over HTTP (`GET /api/sessions/{sid}/files/{path}`), sorts visual files naturally (`slide-01` → `slide-02` → `slide-03`), stages them into Yori's tenant-scoped Files Shelf (`media_blobs`), serves them via HMAC-SHA256 signed public media URLs (`/api/media/{token}/{sig}/{filename}`), attaches them natively to outbound iMessage/Linq, Telegram (`sendPhoto`/`sendVideo`), Twilio, and Mac Messages replies, and renders inline image thumbnails & video players inside Owner Desk **Recent Messages** and **Files Shelf**. Also ingests inbound remote Linq iMessage photo/file URLs into Kageha sessions.
- **Automatic Gemini Image, Video & Vision Wiring:** Saving a Google Gemini API key (in Owner Desk → Models, `yori models set-key gemini`, or via `GEMINI_API_KEY`/`GOOGLE_API_KEY` on startup) automatically registers `provider-setup/gemini-images` so image generation, video generation, and visual inspection work alongside Codex or any executor. Owner Desk → Models and `yori doctor` now display live **Images / Video / Visual Check** readiness.
- **Crisp Phone Formatting & Human-Like Communication:** Strips raw markdown (`**bold**`, `*italic*`, `` `code` ``, code fences, ATX headings while preserving `#hashtags`, pipe tables, dead `Download ...` artifact links, and 32-hex artifact hash prefixes) for clean plain-text iMessage/SMS bubbles, and passes concise human-assistant tone and cross-turn artifact context in `personal_context`.
- **Upgrades Refresh Managed Kageha Bundle:** `yori upgrade` and `install.sh` (`YORI_UPGRADE_KAGEHA=1`) now refresh the managed Kageha bundle alongside the Yori binary.

## [0.2.0] - 2026-10-12

Major first-user onboarding, channel hardening, and full Kageha integrations release.

### Highlights
- **One-Command Kageha Bundle Install (`install.sh`):** Downloads and SHA-256-verifies `veerupandey/kageha`'s real relocatable bundles (`kageha-macos-arm64.tar.gz` / `kageha-linux-x64.tar.gz`) into `~/.yori/kageha`, symlinks `kageha-loop`, and discovers `share/kageha` skills/models automatically. Fails closed when checksums or hashing tools are missing.
- **Built-In Local HTTPS Tunnel Supervisor (`src/tunnel.rs`):** Auto-detects `cloudflared` and `tailscale` for 1-click Cloudflare Quick Tunnels, Named Cloudflare Tunnels, and Tailscale Funnel (with automatic rollback on lookup failure) directly from Owner Desk, syncing `tenants.public_url` live.
- **First-Class iMessage over Linq:** Live Owner Desk configuration (zero restart, persisted per tenant in the new `channel_configs` 12th SQLite table with `0600` file permissions), mandatory HMAC-SHA256 webhook verification, strict `message.received` / outbound-echo filtering, `LINQ_ALLOWED_SENDERS`, and 1-click **Approve Sender / Dismiss** for pending unknown senders via SSE.
- **Root OAuth Callback & Signed Webhook Passthrough:** Strictly allowlisted `/api/integrations/{*path}` and Hub multi-tenant `/t/{tenant}/api/integrations/{*path}` routes supporting `GET`/`HEAD` OAuth callbacks and signed Shopify/Meta/Instagram webhooks (`X-Hub-Signature-256`, `X-Shopify-*`) directly on Yori's fixed port or public HTTPS URL.
- **Full Owner Desk Connected Accounts & Setup Checklist:**
  - Dismissible **First-Run Setup Checklist** banner on the Desk tab.
  - **Dual Gmail + Email Commands Pairing:** Guided Google OAuth setup, multi-account Gmail with role labels (`Yori` send-enabled + `Personal`), and 1-click pairing via Kageha's `/api/email-commands`.
  - **Instagram, Facebook/Meta, Shopify, Google Calendar/Drive, GitHub, LinkedIn, X (Twitter), and MCP Servers:** Complete guided setup, working `POST .../connect` → `/sign-in?attempt=` and `DELETE` flows, plus optional operator `YORI_OAUTH_*` workspace defaults.
- **Security & Reliability Hardening:** Rejects forged-`Host` tokenless local sign-in behind reverse proxies/tunnels (`X-Forwarded-*` / `CF-*`), surfaces background turn errors/timeouts honestly, and distinguishes `sent` vs `queued` receipts on channel test pings.

## [0.1.0] - 2026-10-12

Initial public release of **Yori** (*powered by Kageha*).

### Highlights
- **Single Rust Binary (`yori`)**: Axum HTTP server, 11-table WAL SQLite store, proactive scheduler, channel adapters, and an embedded mobile-first React + Vite Owner Desk PWA (`/desk/`).
- **Hybrid Single-Owner & Hub Tenancy**: Zero-ceremony local mode (`tenant_id = "default"`) with persistent `auth.secret`, `.env` auto-loading, and optional local `kageha-loop` auto-spawn/supervision, plus `--mode hub` multi-tenant isolation with single-use invites and per-tenant bridge tokens.
- **5 Messaging Channels**:
  - macOS Messages.app (in-process `YORI_MAC_MESSAGES=1` locally, or `yori mac-bridge` for remote Hub relays)
  - Linq iMessage (signed webhooks, tapback receipt acks, retryable media)
  - Telegram Bot (pure Rust webhook or long-polling + allowlist)
  - Twilio SMS, WhatsApp, and Voice TwiML (HMAC-SHA1 verified)
  - Linked WhatsApp QR (thin optional Node/Baileys sidecar)
- **Lean Conversation Routing & Controls**: Per-peer serialized FIFO queues, instant deterministic controls (`stop`, `pause`, `resume`, `status`, `/new`, `more`, `reminders`, `schedules`, `approve`, `deny`), natural-language reminders (`remind me in 20m to...`), quoted-reply & active approval/question binding, and Kageha `/api/decide` fallback.
- **Unified Outbound Policy Gate & Proactive Engine**: Owner-timezone quiet hours (`jiff`), rolling 3/hr per-channel proactive cap, deduplication, retry backoff, honest `"Missed reminder..."` notices after downtime, RFC 5545 ICS/DST/EXDATE event follows, Kageha `/api/schedules` delivery bridge, and optional daily digest.
- **Unified Owner Desk PWA & LLM Configurator**: Real-time SSE updates (`/api/desk/stream`), interactive **Models** tab (OpenAI, Anthropic, Google Gemini keys saved straight to Kageha's vault, Ollama/OpenRouter/LM Studio endpoint discovery, ChatGPT Codex sign-in, vault unlock, role selection, and live testing), inline Approve/Deny & browser handoff links, Owner Profile editor, allowlisted Kageha Integrations/MCP proxy (preserving `303` OAuth redirects), tenant-scoped Files shelf (`POST/GET/DELETE /api/desk/files`), and 1-click channel test pings.
- **Zero-Toolchain Distribution**: `install.sh` (with SHA-256 verification and source-build fallback), GitHub Actions CI & 4-platform Release workflow, `Dockerfile` + `compose.yaml`, `yori init`, `yori models`, `yori serve --open`, `yori service install`, `yori upgrade`, and Homebrew formula.
