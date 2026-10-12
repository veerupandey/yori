# Changelog

All notable changes to **Yori** are documented in this file.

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
