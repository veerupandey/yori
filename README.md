# Yori (*powered by Kageha*)

**Yori** (寄り — *close by, someone you lean on*) is a lean, all-Rust personal assistant runtime, multi-channel gateway, proactive engine, and embedded Owner Desk PWA built on top of Kageha's public HTTP API.

## Architecture Highlights
- **Single Rust binary (`yori`)**: Axum HTTP server + 12-table SQLite store + optional local `kageha-loop` supervisor + embedded React/Vite Owner Desk PWA.
- **Hybrid tenancy**: Zero-ceremony single-owner local mode (`tenant_id = "default"`) out of the box, plus `--mode hub` multi-user tenant isolation and invite onboarding.
- **5 Messaging Channels**:
  1. Mac Messages.app iMessage bridge (`yori mac-bridge` + local watcher)
  2. Linq iMessage (tapbacks + retryable media)
  3. Telegram Bot (pure Rust, zero sidecar)
  4. Twilio SMS / WhatsApp / Voice
  5. Linked WhatsApp QR (thin optional Node/Baileys sidecar in `sidecars/whatsapp-qr`)
- **Lean Routing**: Serialized per-channel FIFO queue, deterministic control words, quoted-reply & active approval/question binding, and Kageha `/api/decide` fallback.
- **Unified Outbound Policy Gate**: Timezone-aware quiet hours, rolling 3/hr per-channel proactive cap, and honest missed-reminder reporting.

## Quickstart

```bash
# Build embedded Owner Desk PWA
npm --prefix web install && npm --prefix web run build

# Build and test Yori
cargo test

# Run locally (auto-spawns kageha-loop if KAGEHA_URL is unset and KAGEHA_BIN is set)
YORI_BIND=127.0.0.1:4141 cargo run -- serve

# Run Mac Messages bridge (relays Messages.app to local or hosted Yori)
YORI_HUB_URL=http://127.0.0.1:4141 YORI_BRIDGE_TOKEN=... cargo run -- mac-bridge
```
