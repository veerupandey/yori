<p align="center">
  <img src="assets/banner.svg" alt="Yori — Personal Assistant Runtime powered by Kageha" width="100%" />
</p>

<p align="center">
  <a href="#quickstart"><img src="https://img.shields.io/badge/Rust-Single%20Binary-1c1917?style=flat-square&logo=rust" alt="Rust Single Binary" /></a>
  <a href="#channels"><img src="https://img.shields.io/badge/Channels-iMessage%20%7C%20WhatsApp%20%7C%20Telegram%20%7C%20SMS-2f5d50?style=flat-square" alt="5 Channels" /></a>
  <a href="docs/ARCHITECTURE.md"><img src="https://img.shields.io/badge/SQLite-11%20Tables-4d9a84?style=flat-square" alt="11 SQLite Tables" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-d6c5a3?style=flat-square" alt="MIT License" /></a>
</p>

<p align="center">
  <strong>Yori</strong> (寄り — <em>close by, someone you lean on</em>) is a lean, all-Rust personal assistant runtime, multi-channel gateway, proactive engine, and embedded Owner Desk PWA built on top of Kageha's HTTP API.
</p>

---

## Why Yori?

Most personal-assistant projects turn into fragile piles of webhook scripts, brittle regex routers, and spammy cron jobs. Yori takes the opposite approach:

- **One binary, zero clutter.** The Axum HTTP server, 12-table WAL SQLite store, proactive scheduler, channel adapters, and compiled React + Vite Owner Desk PWA all ship inside a single `yori` binary.
- **Real execution, not just chat.** Text Yori from iMessage, WhatsApp, Telegram, or SMS to run workspace audits, manage files, browse websites with live CAPTCHA/2FA handoffs, and trigger durable Kageha schedules.
- **Uncompromising Outbound Policy Gate.** Every proactive ping passes through one safety gate enforcing owner-timezone quiet hours, a rolling 3/hr per-channel proactive cap, strict deduplication, and honest `"Missed reminder..."` notices after downtime.
- **Instant deterministic controls.** Commands like `stop`, `pause`, `resume`, `status`, `reminders`, `more`, `approve`, and `deny` resolve locally in milliseconds without waiting on a language model.
- **Hybrid by design.** Zero-ceremony single-owner local mode out of the box (including optional auto-spawn/supervision of local `kageha-loop`), plus `--mode hub` multi-tenant isolation with single-use invite links and per-tenant bridge tokens.
- **Learns over time without leaking secrets.** Combines a bounded Owner Profile digest, revision-checked durable memory, and Kageha's vault-redacted Run Journal & background reflection.

---

## Architecture

<p align="center">
  <img src="assets/architecture.svg" alt="Yori Architecture Diagram" width="100%" />
</p>

Yori speaks to Kageha **exclusively over HTTP** — it never touches Kageha's internal database or credential vault. Read the full breakdown in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## Quickstart

### Option 1 — One-Line Install (macOS & Linux, Zero Toolchain Needed)

```bash
curl -fsSL https://raw.githubusercontent.com/veerupandey/yori/main/install.sh | sh
yori init
yori serve --open
```

- `install.sh` installs the prebuilt `yori` binary (with the Owner Desk PWA already embedded) and checks for `kageha-loop` from [veerupandey/kageha](https://github.com/veerupandey/kageha).
- `yori init` runs a 30-second interactive setup and saves `~/.yori/.env` (automatically loaded on every run).
- `yori serve --open` starts Yori, auto-spawns local `kageha-loop` if discovered (or connects to `KAGEHA_URL`), and opens Owner Desk right in your browser.
- Want Yori to run quietly on login? Run `yori service install` (macOS LaunchAgent or Linux `systemd --user`).

### Option 2 — Docker Compose (Servers & VPS)

```bash
cp .env.example .env
docker compose up -d
```

### Option 3 — Build From Source

Requires Rust 1.87+ and Node.js 20+:

```bash
git clone https://github.com/veerupandey/yori.git && cd yori
npm --prefix web install && npm --prefix web run build
cargo build --release
./target/release/yori init
./target/release/yori serve --open
```

### Connecting macOS Messages.app

- **Local Mac (simplest):** Enable `YORI_MAC_MESSAGES=1` during `yori init` — Yori watches Messages.app and replies in-process with zero second terminal or bridge token.
- **Remote Hub VPS:** Generate a bridge command in **Owner Desk → Channels → Mac Messages Bridge** and run `yori mac-bridge` on your Mac.

### Health & Diagnostics

```bash
yori doctor
curl -s http://127.0.0.1:4141/health
```

---

## Channels

| Channel | Transport | Native Media | Tapbacks / Quotes | Extra Runtime |
| :--- | :--- | :---: | :---: | :--- |
| **Mac Messages.app** | `yori mac-bridge` (`chat.db` + AppleScript) | Yes | Quoted replies | macOS only |
| **Linq iMessage** | Signed HTTPS webhook + REST | Yes (3x retry) | Tapbacks & quotes | None (pure Rust) |
| **Telegram Bot** | Secret-verified webhook or long-poll | Yes | Quoted replies | None (pure Rust) |
| **Twilio SMS / WA / Voice** | HMAC-SHA1 webhook + REST + TwiML | Yes | — | None (pure Rust) |
| **Linked WhatsApp QR** | Local bridge to `sidecars/whatsapp-qr` | Yes | Quoted replies | Optional Node sidecar |
| **Owner Desk PWA** | Embedded `/desk/` React + Vite app | Files shelf | Inline Approve/Deny | Bundled in binary |

See [docs/CHANNELS.md](docs/CHANNELS.md) for webhook setup, signature headers, and QR pairing instructions.

---

## Everyday Controls

Send these from any connected channel (or inside Owner Desk):

| Command | Behavior |
| :--- | :--- |
| `status` / `what's running` | Lists active, waiting, or paused topics |
| `stop` / `cancel` | Cancels the active Kageha turn on the focused topic |
| `pause` / `resume` | Pauses or resumes the focused topic cleanly |
| `/new` or `new topic: <text>` | Starts a fresh isolated Kageha session immediately |
| `more` | Sends the next phone-sized chunk when a long reply was split |
| `approve` / `deny` | Resolves a pending Kageha approval directly from chat |
| `reminders` / `cancel reminder <text>` | Lists or cancels pending one-time reminders |
| `remind me in 20m to <text>` | Schedules a one-time reminder directly from any chat |
| `schedules` | Lists active recurring Kageha schedules |

---

## Proactive Engine & Safety Guarantees

- **Owner-timezone quiet hours:** Proactive reminders, calendar alerts, and daily digests are automatically deferred during quiet hours (e.g. `22:00–08:00` local time). Interactive replies, approvals, and clarifying questions are never blocked.
- **Rolling hourly cap:** At most `3` proactive dispatches per channel per rolling hour (configurable via `YORI_PROACTIVE_CAP_PER_HOUR`).
- **Honest downtime recovery:** If a reminder is overdue by more than `2 hours` (and under `24 hours`), Yori sends an explicit `"Missed reminder (was due ...)"` notice instead of pretending it fired on time. Anything over `24 hours` stale is suppressed cleanly.
- **Exact timezone & DST calendar follows:** RFC 5545 `.ics` parsing via `jiff` preserves `TZID`, skips `EXDATE` exclusions, and respects `STATUS:CANCELLED` updates.

---

## Deployment (Hosted Hub Mode)

Run Yori on a Linux VPS with `YORI_MODE=hub` to serve multiple isolated tenants behind Caddy:

- [deploy/Caddyfile.example](deploy/Caddyfile.example) — Reverse proxy blocking internal sidecar hooks
- [deploy/yori.service.example](deploy/yori.service.example) — Hardened `systemd` unit
- [deploy/deploy.sh](deploy/deploy.sh) — Safe SHA-pinned deploy script that builds `web/`, compiles `--release --locked`, restarts the service, and verifies `/health` reports the exact built `git_sha`

---

## Development

```bash
# Run all Rust unit & end-to-end HTTP integration tests
cargo test

# Run formatting & lint checks
cargo fmt --check
cargo clippy --all-targets

# Develop the Owner Desk PWA with hot reload
npm --prefix web run dev
```

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).

---

## License

MIT © Yori Contributors — see [LICENSE](LICENSE).
