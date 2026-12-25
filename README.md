<p align="center">
  <img src="assets/hero.jpg" alt="Yori 寄り — Personal Assistant Runtime powered by Kageha" width="100%" />
</p>

<h3 align="center">
  A calm, single-binary Rust personal assistant that texts you back,<br />
  respects your quiet hours, and executes real work end-to-end.
</h3>

<p align="center">
  <a href="#15-second-install"><img src="https://img.shields.io/badge/Binary-Single%20Rust%20Binary-1c1917?style=flat-square&logo=rust&logoColor=f5f2eb" alt="Single Rust Binary" /></a>
  <a href="#channels"><img src="https://img.shields.io/badge/Channels-iMessage%20%C2%B7%20WhatsApp%20%C2%B7%20Telegram%20%C2%B7%20SMS%20%C2%B7%20Push-2f5d50?style=flat-square" alt="Channels" /></a>
  <a href="#architecture"><img src="https://img.shields.io/badge/Storage-WAL%20SQLite-4d9a84?style=flat-square" alt="WAL SQLite" /></a>
  <a href="#safety--4-layer-learning"><img src="https://img.shields.io/badge/Privacy-Vault%20Redacted-24211d?style=flat-square" alt="Vault Redacted" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-d6c5a3?style=flat-square" alt="MIT License" /></a>
</p>

<p align="center">
  <a href="#15-second-install">Install</a> &nbsp;·&nbsp;
  <a href="#in-action">In Action</a> &nbsp;·&nbsp;
  <a href="#why-yori">Why Yori</a> &nbsp;·&nbsp;
  <a href="#architecture">Architecture</a> &nbsp;·&nbsp;
  <a href="#safety--4-layer-learning">Safety &amp; Learning</a> &nbsp;·&nbsp;
  <a href="#channels">Channels</a> &nbsp;·&nbsp;
  <a href="#deployment--advanced-setup">Deploy</a>
</p>

---

**Yori** (*寄り — close by, someone you lean on*) turns [Kageha](https://github.com/veerupandey/kageha) into a daily personal assistant you can text from **iMessage, WhatsApp, Telegram, SMS, Email, or its installable Owner Desk PWA**. Everything — Axum server, WAL SQLite store, proactive scheduler, VAPID Web Push, channel adapters, live SSE stream, and compiled React PWA — ships inside one lean Rust binary.

---

## 15-Second Install

```bash
curl -fsSL https://raw.githubusercontent.com/veerupandey/yori/main/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
yori serve --open
```

- **Zero toolchain required** — downloads prebuilt macOS (`arm64`/`x86_64`) or Linux (`x86_64`/`arm64`) Yori binaries (plus prebuilt Kageha bundles on macOS `arm64` & Linux `x86_64`) with SHA-256 verification and automatic source-build fallback. On Windows, run inside **WSL2** (Ubuntu) or Docker Compose. On Intel Mac or Linux `arm64`, install Kageha from source or connect an existing `KAGEHA_URL` in **Settings → Runtime**.
- **Zero-ceremony local setup** — `yori serve --open` auto-starts `kageha-loop`, detects your timezone, and opens Personal Desk with a signed one-click session to connect your AI model and channels. Prefer terminal config? Run `yori init` (or `yori init --advanced`) — it merges cleanly into `~/.yori/.env` without overwriting existing settings.
- **Always on in the background** — run `yori service install` to install a macOS LaunchAgent or Linux `systemd --user` service.

---

## In Action

### Live iMessage Demo — Real Multi-Agent Campaign End-to-End

<p align="center">
  <a href="https://github.com/veerupandey/yori/releases/download/v0.3.1/yori-imessage-demo.mp4">
    <img src="assets/imessage-demo.gif" alt="Yori live 20s iMessage demo — researching kageha.ca, spawning 2 researchers and 2 imagineers, following up for real product photos, and delivering 5 festive campaign slides" width="100%" />
  </a>
</p>

<p align="center">
  <em>Live iPhone Mirroring reel (20s, 1080p · Video made by Yori): from the initial iMessage prompt → live <code>kageha.ca</code> research &amp; v1 concept draft → follow-up asking for real product photos → all 5 upgraded festive campaign slides with authentic Kageha Signature Ceremonial Matcha packaging.</em><br />
  <a href="https://github.com/veerupandey/yori/releases/download/v0.3.1/yori-imessage-demo.mp4"><strong>▶ Watch / Download 20s 1080p MP4 Demo</strong></a>
</p>

<p align="center">
  <img src="assets/showcase.jpg" alt="Yori running on iMessage and the embedded Owner Desk PWA" width="100%" />
</p>

<table>
  <tr>
    <td width="33%" valign="top">
      <strong>Text a reminder or audit</strong><br /><br />
      Send <code>"remind me in 20m to call Alex"</code> or ask Yori to audit a workspace CSV against your travel policy. Reminders schedule instantly; real file &amp; tool work runs cleanly through Kageha.
    </td>
    <td width="33%" valign="top">
      <strong>Approve with one word</strong><br /><br />
      Before sending external emails, creating external calendar invites, or mutating sensitive forms, Yori pauses with scoped approval options — reply <code>approve</code> / <code>deny</code> in chat, tap inline in Telegram, or decide live in Owner Desk.
    </td>
    <td width="33%" valign="top">
      <strong>Never woken at 2:00 AM</strong><br /><br />
      Quiet hours in your local timezone, a rolling 3/hr per-channel proactive cap, and honest <code>"Missed reminder"</code> notices after downtime guarantee Yori stays calm and trustworthy.
    </td>
  </tr>
</table>

---

## Why Yori?

| Capability | **Yori** | Generic Chatbots | DIY Webhook Scripts |
| :--- | :--- | :--- | :--- |
| **Packaging** | **1 self-contained Rust binary** + embedded PWA | Cloud-only web app | Fragile multi-service glue |
| **Real execution** | Workspace files, shell, browser + live CAPTCHA handoffs, Gmail/Calendar/Drive, MCP, routines &amp; `web_diff` watchers | Text-only or sandboxed toys | Hand-coded per tool |
| **Installable Desk PWA** | Live task plans, voice notes, Share Target, VAPID Web Push, Morning Brief, bounded PDF/CSV previews, Activity Ledger | Tab-only chat UI | None |
| **Proactive discipline** | **One Outbound Policy Gate**: TZ quiet hours, 3/hr cap, dedupe, silent-run suppression, missed-reminder honesty | None or noisy push alerts | Cron jobs that fire at 3 AM |
| **Instant controls** | `stop`, `pause`, `resume`, `status`, `/new`, `more`, `approve`, `deny` in milliseconds | Waits on LLM round-trip | Rarely handled cleanly |
| **Multi-channel routing** | Per-peer FIFO queue, quoted-reply binding, model-assisted `/api/decide` fallback | Single browser tab | Brittle regex trees |
| **Deployment model** | **Hybrid**: zero-config local Mac/Linux default + `YORI_MODE=hub` multi-tenant invites | Vendor-locked SaaS | Hard to share safely |

---

## Architecture

<p align="center">
  <img src="assets/architecture.svg" alt="Yori System Architecture" width="100%" />
</p>

Yori speaks to Kageha **exclusively over HTTP** — it never reads Kageha's internal SQLite database or credential vault. Gmail, Google Calendar, Google Drive, GitHub, MCP servers, and AI models are surfaced inside Owner Desk through a strictly allowlisted proxy (`/api/desk/kageha/*`) that preserves `303` OAuth redirects without duplicating a single secret.

Deep dive: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

---

## Safety & 4-Layer Learning

<p align="center">
  <img src="assets/lifecycle.svg" alt="Yori Message Lifecycle, Outbound Policy Gate, and 4-Layer Learning" width="100%" />
</p>

Yori separates **who you are** from **how to get things done** — without ever storing passwords or tokens in memory:

1. **Owner Profile Digest (`/api/owner-profile`)** — Your timezone, communication style, and durable preferences are injected as a compact (≤ 1,600 char) digest on every turn across every channel. Credential-like text is rejected at write time without being echoed.
2. **Versioned Durable Memory** — Facts you ask Yori to remember (expense codes, travel defaults, frequent contacts) persist across completely separate sessions and channels via optimistic revision checks.
3. **Failure-to-Fix Run Journal** — Kageha journals tool failures and the exact steps that repaired them (with vault secrets redacted) so recurring errors surface proven fixes immediately.
4. **Background Reflection** — Non-trivial runs are reviewed asynchronously to distill generalized, secret-scrubbed lessons for future tasks.

---

## Configure AI Models (LLMs)

Yori delegates model execution and encrypted API-key storage directly to Kageha — zero secrets are duplicated in Yori. Configure models in whichever way you prefer:

- **Personal Desk → Settings → AI Models (recommended):** Connect **OpenAI**, **Anthropic**, or **Google Gemini** API keys straight into Kageha's encrypted vault (with live verification), connect **Ollama / OpenRouter / LM Studio / vLLM** with live model discovery, sign in with **ChatGPT**, choose `default` / `planner` / `worker` models, and run a 1-click live test.
- **Per-turn reasoning:** Trigger **"Think harder"** directly on completed Desk replies to escalate reasoning effort on models that support it.
- **Terminal CLI (headless):**
  ```bash
  yori models                             # List ready models & exact model IDs
  yori models set-key openai              # Save & verify OpenAI key via masked prompt in Kageha's vault
  yori models set-default <model_id>      # Switch default model (use an ID shown by `yori models`)
  yori models test                        # Run a live "OK" completion check
  ```
- **Per-channel & media overrides:** Set `YORI_CHANNEL_MODELS` (comma-separated fallback list) or `YORI_MEDIA_MODEL` (vision/audio) in `~/.yori/.env`.

---

## Channels

| Channel | Transport | Media | Replies / Tapbacks | Extra Runtime |
| :--- | :--- | :---: | :---: | :--- |
| **Mac Messages.app** | Built-in `YORI_MAC_MESSAGES=1` or `yori mac-bridge` | Native | Quoted replies | macOS only |
| **Linq iMessage** | Signed HTTPS webhook (`HMAC-SHA256`) + REST | 3x retry | Auto tapback + quotes | None |
| **Telegram Bot** | Secret-verified webhook or long-poll + allowlist | Native + voice (`sendVoice`) | Inline approval buttons + quotes | None |
| **Twilio SMS / WA / Voice** | `HMAC-SHA1` webhook + REST + TwiML | Native | — | None |
| **Linked WhatsApp QR** | Local bridge to `sidecars/whatsapp-qr` | Native + voice PTT | Quoted replies | Optional Node sidecar |
| **Inbound Email** | Signed webhook + DKIM/SPF provenance guard | Bounded attachments | Forwarded-mail fencing | None |
| **Owner Desk PWA** | Installable `/desk/` PWA + Live SSE + VAPID Push | Voice notes, Share Target, inline previews | Scoped Approve, Live Plans &amp; Handoff | Bundled in binary |

Full webhook & pairing instructions: [docs/CHANNELS.md](docs/CHANNELS.md)

---

## Everyday Controls

Send from any connected channel or directly inside Owner Desk — every command executes locally with zero model latency:

| Command | Action |
| :--- | :--- |
| `remind me in 20m to <task>` | Schedules a one-time reminder (or uses `/api/decide` for absolute dates/times) |
| `reminders` · `cancel reminder <text>` | Lists or cancels pending reminders |
| `schedules` | Lists active recurring Kageha schedules |
| `status` · `what's running` | Shows active, waiting, or paused topics |
| `approve` · `deny` | Resolves a pending Kageha approval straight from chat |
| `pause` · `resume` · `stop` | Controls the active run on the focused topic |
| `/new` · `new topic: <text>` | Starts a fresh isolated Kageha session |
| `more` | Delivers the next phone-sized chunk of a long reply |
| `desk` · `/desk` | Sends a single-use, 15-minute Personal Desk sign-in link to a verified private chat |

---

## Deployment & Advanced Setup

<details>
<summary><strong>Docker Compose (Servers &amp; VPS)</strong></summary>

```bash
git clone https://github.com/veerupandey/yori.git && cd yori
cp .env.example .env
# Set a bootstrap token for host-browser sign-in (and optionally KAGEHA_URL for your Kageha server):
echo "YORI_BOOTSTRAP_TOKEN=$(openssl rand -hex 20)" >> .env
docker compose up -d
```

Open `http://127.0.0.1:4141/desk/` and sign in with `YORI_BOOTSTRAP_TOKEN` (or read `/data/bootstrap.token` inside the container). Connect an existing Kageha server in **Personal Desk → Settings → Runtime** (or set `KAGEHA_URL=http://host.docker.internal:8787` in `.env` when Kageha is listening on the host).

Multi-stage `Dockerfile` (Node 22 PWA builder → Rust 1.88 release builder → slim Debian runtime with `/data` owned by `yori` and built-in `/health` check).

</details>

<details>
<summary><strong>macOS Messages.app (Local vs. Remote Hub)</strong></summary>

- **Local Mac (zero second terminal):** Enable `YORI_MAC_MESSAGES=1` during `yori init` and grant Full Disk Access + Automation for Messages. Yori watches `~/Library/Messages/chat.db` and sends replies in-process.
- **Remote VPS Hub:** Click **Generate Bridge Command** in **Personal Desk → Connections** and run `yori mac-bridge` on your Mac.

</details>

<details>
<summary><strong>Homebrew &amp; Build from Source</strong></summary>

Formula included at [packaging/homebrew/yori.rb](packaging/homebrew/yori.rb). Or build directly (Rust 1.89+ and Node.js 20+):

```bash
git clone https://github.com/veerupandey/yori.git && cd yori
npm --prefix web ci && npm --prefix web run build
cargo build --release --locked
./target/release/yori init
./target/release/yori serve --open
```

Upgrade an existing install anytime with `yori upgrade`.

</details>

<details>
<summary><strong>Multi-User Hub Mode (<code>YORI_MODE=hub</code>) — Invite 8–10 Users on One VPS</strong></summary>

Host one **Caddy** reverse proxy + one **Yori Hub** + one **isolated, uncaged Kageha container per user** (dedicated `yt-<slug>` Docker bridge, atomic host firewall, persistent volume, `bubblewrap`, Chromium, Python/Node, and full public internet inside each user's container):

```bash
docker build -f /opt/yori/deploy/hub/Dockerfile.kageha -t yori-kageha:local /opt/kageha_rust
cd deploy/hub && ./hub.sh init yori.example.com
sed "s|/opt/yori/deploy/hub|$PWD|" "$PWD/yori-firewall.service" | sudo tee /etc/systemd/system/yori-firewall.service >/dev/null
sudo systemctl daemon-reload && sudo systemctl enable --now yori-firewall.service
docker compose up -d
./hub.sh add alice   # Provisions kageha-alice and prints a one-time invite link
```

- **Full deployment guide:** [docs/HUB_DEPLOYMENT.md](docs/HUB_DEPLOYMENT.md)
- **Containerized Hub kit:** [deploy/hub/compose.yaml](deploy/hub/compose.yaml) · [deploy/hub/Caddyfile](deploy/hub/Caddyfile) · [deploy/hub/tenant.base.yaml](deploy/hub/tenant.base.yaml) · [deploy/hub/Dockerfile.kageha](deploy/hub/Dockerfile.kageha) · [deploy/hub/hub.sh](deploy/hub/hub.sh) · [deploy/hub/yori-firewall.service](deploy/hub/yori-firewall.service)
- **Bare-metal systemd templates:** [deploy/Caddyfile.example](deploy/Caddyfile.example) · [deploy/yori.service.example](deploy/yori.service.example) · [deploy/deploy.sh](deploy/deploy.sh)

</details>

<details>
<summary><strong>CLI Reference &amp; Verification</strong></summary>

```bash
yori serve [--open]                                # Start Yori (and open Personal Desk)
yori init [--advanced]                             # Optional setup wizard (merges into ~/.yori/.env)
yori models [list|set-default|set-key|test|unlock] # Configure & test AI models
yori doctor [--json]                               # Check runtime, Kageha health, AI models, and channels
yori service [install|uninstall|status]            # Manage macOS LaunchAgent / Linux systemd
yori usage [--sync] [--json]                       # Inspect token usage, cache hits, and cost
yori backup [path] · yori restore <backup.sqlite>  # Consistent SQLite backup & reconciled restore
yori mac-bridge                                    # Relay macOS Messages.app to a remote Hub
yori upgrade                                       # Upgrade to the latest release
yori version                                       # Print version and embedded git SHA
```

Run the full local test suite:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --locked
KAGEHA_BIN=/path/to/kageha-loop KAGEHA_RESOURCE_DIR=/path/to/resources node tests/live_e2e.mjs
```

</details>

---

## Documentation & Community

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Module map, WAL SQLite schema, and Kageha HTTP boundary
- [docs/CHANNELS.md](docs/CHANNELS.md) — Webhook signatures, Web Push, and setup for all channels
- [docs/HUB_DEPLOYMENT.md](docs/HUB_DEPLOYMENT.md) — Multi-user VPS Hub deployment kit (1 Caddy + 1 Yori Hub + isolated uncaged Kageha container per user)
- [CHANGELOG.md](CHANGELOG.md) — Release history
- [SECURITY.md](SECURITY.md) — Threat model, webhook verification, and secret boundaries
- [CONTRIBUTING.md](CONTRIBUTING.md) — Development standards and pull request checklist

<p align="center">
  <br />
  <strong>MIT License</strong> · Built with Rust and powered by <a href="https://github.com/veerupandey/kageha">Kageha</a>
</p>
