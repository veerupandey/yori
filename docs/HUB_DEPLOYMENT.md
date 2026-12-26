# Multi-User Hub Deployment

Host **Yori Hub** on a single Linux VPS for an invited group (8–10 users) with **one Caddy reverse proxy**, **one Yori Hub process (`YORI_MODE=hub`)**, and **one isolated, uncaged Kageha container per user**.

> [!WARNING]
> **Trust Boundary — For Trusted Friends, Family & Private Groups Only (`seccomp=unconfined`)**  
> Per-tenant Kageha containers currently run with `seccomp=unconfined` and `apparmor=unconfined` ([tenant.base.yaml](../deploy/hub/tenant.base.yaml)) so nested `bubblewrap` and Chromium work inside Docker. While dedicated `yt-<slug>` bridges and host `iptables`/`ip6tables` rules isolate tenant networks, volumes, and cloud metadata, all containers share the host Linux kernel. **Do not expose this single-VPS Docker kit to untrusted public sign-ups** — untrusted multi-tenant hosting requires hard VM/sandbox isolation (e.g. Firecracker microVMs or gVisor `runsc`) plus an egress proxy.

Each tester gets their own workspace, encrypted credential vault, Chief of Staff & Specialist Staff, `bubblewrap` shell, Python/Node toolchain, Chromium (`kageha-browser`), and full public internet access — while being isolated from other tenants, the VPS host, LAN/RFC1918 networks, and cloud metadata endpoints.

## Architecture

```text
HTTPS (80/443)
  │
  ▼
Caddy (auto-TLS, blocks /api/hub/*, /api/auth/local, /api/desk/tunnel*, /health)
  │  frontend bridge
  ▼
Yori Hub (YORI_MODE=hub, zero published host ports)
  ├── yt-alice bridge ──▶ kageha-alice:8787 (non-root 10001, volume kageha_alice)
  ├── yt-bob   bridge ──▶ kageha-bob:8787   (non-root 10001, volume kageha_bob)
  └── yt-<slug> ...
```

- **Uncaged inside each container:** `bubblewrap`, Chromium, `kageha-browser`, Python 3, Node.js, git, curl, ripgrep, and unrestricted public internet.
- **Isolated at the network & Hub boundary:**
  - Dedicated Docker bridge per tenant (`yt-<slug>`, max 12-char slug).
  - Atomic `iptables` / `ip6tables` firewall (`DOCKER-USER` + `INPUT` on `yt-+`) dropping tenant-to-tenant, tenant-to-host, RFC1918/CGNAT, and global `169.254.0.0/16` / IPv6 metadata traffic.
  - Strict Yori Hub enforcement: per-tenant `kageha_token` required, unique Kageha endpoint per tenant, no HTTP redirects from Kageha, pinned no-redirect SSRF checks on remote media, unconditional `Content-Security-Policy: sandbox` on proxied worker payloads, and tenant-namespaced channel links.

## Kit Files

| File | Role |
| :--- | :--- |
| [deploy/hub/compose.yaml](../deploy/hub/compose.yaml) | Caddy 2.9 + Yori Hub stack with bounded container logs |
| [deploy/hub/Caddyfile](../deploy/hub/Caddyfile) | Auto-TLS proxy blocking private/admin routes (allowing Mac Bridge) and preserving SSE streaming |
| [deploy/hub/tenant.base.yaml](../deploy/hub/tenant.base.yaml) | Non-root Kageha container template (`cap_drop: [ALL]`, `no-new-privileges`, CPU/RAM/PID/log caps) |
| [deploy/hub/Dockerfile.kageha](../deploy/hub/Dockerfile.kageha) | Self-contained Debian Trixie build of `kageha-loop`, `kageha-browser`, Chromium, and `bwrap` |
| [deploy/hub/hub.sh](../deploy/hub/hub.sh) | Operator CLI: `init`, `add`, `invite`, `quota`, `proxy-setup`, `proxy-limits`, `suspend`, `resume`, `teardown [--purge]`, `firewall` |
| [deploy/hub/yori-firewall.service](../deploy/hub/yori-firewall.service) | Boot-persistent `systemd` unit (`Before=docker.service`, `RequiredBy=docker.service`) |
| [deploy/hub/.env.example](../deploy/hub/.env.example) | Template environment variables (real `.env` and `tenants/` are gitignored) |

## Prerequisites

- **VPS:** 16–32 GB RAM, 4–8 vCPU, 60+ GB SSD (supports ~8–10 active users with default `1500m` RAM / `1.5` CPU per tenant).
- **Docker:** Docker Engine + Compose v2 using the **`iptables` firewall backend** (not native `nftables`; `hub.sh firewall` fails closed if `nftables` is detected). On cloud VMs whose host `/etc/resolv.conf` uses link-local metadata DNS (`169.254.169.254`, e.g. Google Cloud GCE), set `{"dns": ["1.1.1.1", "9.9.9.9"]}` in `/etc/docker/daemon.json` and restart Docker so `docker build` resolves DNS cleanly while `169.254.0.0/16` stays globally blocked.
- **DNS:** An `A` / `AAAA` record pointing your domain (e.g. `yori.example.com`) to the VPS IP with ports `80` and `443` open.
- **Ubuntu 23.10+ note:** If `bubblewrap` inside a tenant container reports user-namespace restrictions, set `sudo sysctl -w kernel.apparmor_restrict_unprivileged_userns=0` (and persist in `/etc/sysctl.d/`).

## Step-by-Step Setup

### 1. Build the Kageha tenant image

From a local checkout of [`kageha`](https://github.com/veerupandey/kageha):

```bash
docker build -f /opt/yori/deploy/hub/Dockerfile.kageha -t yori-kageha:local /opt/kageha_rust
```

### 2. Initialize Hub config and install the boot-persistent firewall

```bash
cd /opt/yori/deploy/hub
./hub.sh init yori.example.com

sed "s|/opt/yori/deploy/hub|$PWD|" "$PWD/yori-firewall.service" \
  | sudo tee /etc/systemd/system/yori-firewall.service >/dev/null
sudo systemctl daemon-reload
sudo systemctl enable --now yori-firewall.service
```

Optional: edit `deploy/hub/.env` (`0600`) to set `YORI_TIMEZONE`, `TENANT_MEM_LIMIT`, `TENANT_CPUS`, or a shared `TELEGRAM_BOT_TOKEN` + `TELEGRAM_WEBHOOK_SECRET`.

### 3. Start Caddy + Yori Hub

```bash
cd /opt/yori/deploy/hub
docker compose up -d
```

### 4. Provision and manage testers

```bash
./hub.sh add alice              # Creates bridge yt-alice, starts kageha-alice, prints one-time invite URL
./hub.sh add alice --quota 35   # Provision alice with 35 self-serve invite slots
./hub.sh quota alice 35         # Grant or update an existing user's self-serve invite quota
./hub.sh invite alice           # Mint a fresh one-time invite link
./hub.sh proxy-setup alice      # Mint/rotate tenant proxy key & wire yori-hub provider into kageha-alice
./hub.sh proxy-limits alice 200 100 # Set per-tenant daily LLM and web search proxy request caps
./hub.sh suspend alice          # Pause tenant in Hub, stop container, detach bridge
./hub.sh resume alice           # Re-enable suspended tenant & verify authenticated /api/meta
./hub.sh teardown alice         # Permanently tear down tenant (preserves volume)
./hub.sh teardown alice --purge # Permanently tear down tenant and delete volume & token
```

### Optional: Enable Self-Serve User Invites (`yori-provisioner.service`)

To let users with a non-zero `invite_quota` invite friends directly from **Personal Desk → Connections** (without exposing the Docker socket to `yori`), install the host-side Unix-socket provisioner:

```bash
sed "s|/opt/yori/deploy/hub|$PWD|" "$PWD/yori-provisioner.service" \
  | sudo tee /etc/systemd/system/yori-provisioner.service >/dev/null
sudo systemctl daemon-reload && sudo systemctl enable --now yori-provisioner.service
sudo ./hub.sh quota alice 35
```

> **Never reuse torn-down slugs.** Each tenant slug is permanently retired after teardown so runtime URLs and audit history are never mixed across users.

### Owner Password, Device Pairing & Inviter Reissue Lock

Once a user redeems their initial invite link, they own their workspace credentials:

- **Owner Password:** Users can set or update a workspace password in **Personal Desk** so they can sign back in on any browser using their handle (`slug`) and password without asking the operator for a new link.
- **Pair Another Device:** Signed-in owners can generate a short-lived, single-use pairing code or link from **Personal Desk** to sign in a phone or second laptop directly, without exposing their password or operator invite tokens.
- **Unclaimed-only inviter reissue lock:** A peer who created an invite via their self-serve `invite_quota` can reissue that invite link **only while the invited workspace is still unclaimed**. As soon as the invitee redeems the workspace, inviter reissue is permanently locked so the inviter can never mint a backdoor sign-in link into someone else's claimed workspace.

### Optional: Hub-Managed Key Proxy (Zero Upstream Keys on Tenant Containers)

To let invited users start chatting immediately **without** pasting their own API keys—and without ever putting your real upstream provider credentials inside any tenant container—enable the Hub-Managed Key Proxy in `deploy/hub/.env` and restart `yori`:

```dotenv
# Upstream OpenAI-compatible LLM endpoint (HTTPS required; never shared with tenant containers)
YORI_HUB_LLM_UPSTREAM_URL=https://openrouter.ai/api/v1
YORI_HUB_LLM_API_KEY=sk-or-v1-...
YORI_HUB_LLM_MODELS=openai/gpt-4o-mini,anthropic/claude-3.5-haiku
YORI_HUB_LLM_DAILY_LIMIT=200

# Optional Hub-managed web search backend: tavily | brave | exa
YORI_HUB_SEARCH_BACKEND=tavily
YORI_HUB_SEARCH_API_KEY=tvly-...
YORI_HUB_SEARCH_DAILY_LIMIT=100
```

- **Why real keys stay strictly off tenant containers:** Each tenant container (`kageha-<slug>`) is uncaged for the user's own shell/browser tools. Instead of copying `YORI_HUB_LLM_API_KEY` or `YORI_HUB_SEARCH_API_KEY` into `kageha-<slug>`, Yori Hub mints a revocable, tenant-scoped virtual key (`yori_vkey_...`) bound to `https://<YORI_DOMAIN>/api/managed/v1`. Yori Hub validates the virtual key, enforces the model allowlist, per-tenant concurrency cap, and atomic UTC daily request limits, strips tenant headers, and injects the real upstream key only on the outbound HTTPS hop from `yori`. Upstream auth errors (`401`/`403`) and secrets are scrubbed before returning to tenants, and suspending or tearing down a tenant immediately invalidates its virtual key.
- **Zero-touch provisioning & operator controls:**
  - When `YORI_HUB_LLM_UPSTREAM_URL`, `YORI_HUB_LLM_API_KEY`, and `YORI_HUB_LLM_MODELS` are set in `deploy/hub/.env`, `./hub.sh add <slug>` automatically mints a tenant virtual key, registers the `yori-hub` provider in `kageha-<slug>`, and selects the first allowed model as default.
  - Run `./hub.sh proxy-setup <slug>` to connect an existing tenant or rotate its virtual key (the raw key is never printed to terminal logs).
  - Run `./hub.sh proxy-limits <slug> <llm_daily> <search_daily>` to adjust per-tenant daily caps (set `0` to disable Hub-managed calls for that tenant while keeping their own BYOK keys working).

## Pre-Invite Smoke Test Checklist

Before handing out invites on a fresh VPS, verify with two test tenants (`alice` and `bob`):

1. Redeem both invite links in separate browser sessions and verify each connects their own AI model key in **Personal Desk → Settings → AI Models**.
2. From `kageha-alice`, confirm public internet works (`curl -I https://example.com`), while cloud metadata (`curl --max-time 3 http://169.254.169.254/`) and `kageha-bob`'s bridge IP drop.
3. Run `./hub.sh suspend alice`, `./hub.sh resume alice`, and `./hub.sh teardown bob --purge`.
4. Reboot the VPS (`sudo reboot`) and confirm `docker.service`, `yori-firewall.service`, Caddy, Yori Hub, and `kageha-alice` all come back cleanly with isolation rules intact.
