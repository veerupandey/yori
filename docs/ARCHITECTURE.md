# Yori Architecture

Yori is intentionally small: a single Rust binary (`yori`) with an embedded mobile-first React PWA (`web/dist`) and a strict HTTP boundary to Kageha.

## Design Principles

1. **Pure HTTP boundary to Kageha.** Yori never opens Kageha's SQLite files or credential vault. Every session, chat turn, approval, owner profile, schedule, and routing classification flows through Kageha's documented HTTP API.
2. **One Outbound Policy Gate.** All agent replies and proactive outbound messages enter SQLite `outbox` through `src/outbound_gate.rs`. Interactive turns (`reply`, `approval`, `question`) deliver immediately; proactive dispatches (`reminder`, `event`, `digest`) enforce quiet hours, rolling hourly caps, deduplication, and staleness windows. Explicit owner-triggered connectivity pings in Owner Desk either verify synchronously with the channel provider or enqueue into `outbox` for `yori mac-bridge` and report `sent` vs `queued` honestly.
3. **Serialized per-peer routing.** Every `(tenant_id, channel_id, peer_id)` pair has an async FIFO mutex (`ChannelQueues` in `src/router.rs`) so rapid back-to-back texts never race topic creation or misbind approvals.
4. **Hybrid single-owner and Hub tenancy.** Every database row carries `tenant_id` (default `"default"`). In `local` mode, startup is zero-ceremony; in `hub` mode, tenants are isolated with per-tenant Kageha URLs, invite codes, and Mac bridge tokens.

## Module Map

| Module | Responsibility |
| :--- | :--- |
| `src/cli.rs` | Interactive `yori init` wizard, `yori models` CLI, `yori service` (LaunchAgent/systemd), and `yori upgrade` |
| `src/config.rs` | Environment configuration (auto-loads `.env` / `~/.yori/.env`, persists `0600` `auth.secret`, auto-discovers `kageha-loop`) |
| `src/db.rs` | 19-table WAL SQLite schema (`src/schema.sql`), keyset pagination, optimistic revision CAS, atomic share drafts, and `VACUUM INTO` backup/restore |
| `src/tunnel.rs` | Optional local HTTPS tunnel supervisor (`cloudflared` Quick/Named tunnels and `tailscale funnel`) with automatic `public_url` sync and rollback |
| `src/auth.rs` | Sliding `HttpOnly` cookies, HMAC-SHA256 magic links, single-use invites, bridge bearer tokens, and constant-time Linq/Twilio/Telegram webhook verification |
| `src/kageha.rs` | Pure HTTP client for Kageha + allowlisted raw proxy + optional `KagehaSupervisor` child process manager |
| `src/router.rs` | Per-peer FIFO queues, deterministic controls, natural-language reminders, quoted-reply & waiting-prompt binding, `/api/decide` topic routing fallback |
| `src/turn_runner.rs` | Drives Kageha `POST /api/chat/stream` (`event_stream: "session"`), polls `/api/sessions/:id/events?include_live=decisions`, surfaces approvals, questions, and browser handoffs |
| `src/outbound_gate.rs` | Quiet hours (`jiff` IANA timezones), rolling 3/hr proactive cap, 24h expiry, deduplication, retry backoff |
| `src/proactive.rs` | One-time reminders (>2h honest missed notices), RFC 5545 ICS parser (`TZID`, `EXDATE`, `STATUS:CANCELLED`), Kageha `/api/schedules` bridge, Morning Brief snapshot & silent-run handling |
| `src/renderer.rs` | Phone-friendly markdown cleanup, Unicode-safe chunking, and `"reply \"more\" for the rest."` remainder queuing |
| `src/channels/` | Outbox dispatcher + Mac Messages.app, Linq, Telegram (native voice), Twilio, WhatsApp QR, Inbound Email (provenance fencing), and VAPID Web Push adapters |
| `src/api/` | Axum HTTP router (`/health`, `/api/auth/*`, `/api/desk/*` including SSE stream, Files shelf with bounded previews, Share Target, VAPID Push, Schedules, Tunnel & Linq live config, and allowlisted `/api/desk/kageha/*` proxy, public OAuth/webhook passthrough, `/api/hub/*`, `/hooks/*`, embedded `/desk/*`) |
| `web/src/` | Embedded installable React + Vite Owner Desk PWA (`App.tsx`, `views/`, `components/`, and `web/public/sw.js`) |

## How Yori Learns Over Time

Yori delegates durable learning to Kageha across four clean layers:

1. **Owner Profile Digest (`/api/owner-profile`)** — Structured owner preferences (name, timezone, communication style, notes) injected as a bounded system digest on every turn. Secret-like material is rejected at write time.
2. **Durable Memory (`memory_put` / `memory_search` / `memory_get` / `memory_delete`)** — Explicit facts remembered across independent sessions and channels, versioned with optimistic revisions.
3. **Failure-to-Fix Run Journal** — Kageha records tool failures and subsequent successful repairs (with vault secrets redacted) so recurring errors surface proven fixes immediately.
4. **Background Reflection** — Non-trivial runs are summarized asynchronously into generalized, secret-scrubbed lessons ranked and injected on matching future tasks.
