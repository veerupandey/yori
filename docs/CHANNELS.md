# Channel Setup Guide

Yori supports five messaging channels alongside the embedded Owner Desk PWA (`/desk/`). Enable only the ones you use.

## 1. Mac Messages.app (Local Built-In or Remote `yori mac-bridge`)

Relays your personal macOS Messages.app inbox and outbound replies. Grant **Full Disk Access** (for read-only `~/Library/Messages/chat.db` polling) and **Automation → Messages** permission to the terminal or LaunchAgent running Yori.

- **Local Mac (recommended, zero second terminal):** Set `YORI_MAC_MESSAGES=1` (and optionally `YORI_MAC_ALLOWED_HANDLE=+15551234567`) in `~/.yori/.env` or during `yori init`. Yori polls and replies in-process.
- **Remote Yori Hub:** In **Personal Desk → Connections**, click **Generate Bridge Command** (or call `POST /api/hub/bridge/token`) and run the printed command on your Mac:
  ```bash
  YORI_HUB_URL=https://yori.example.com \
  YORI_BRIDGE_TOKEN=yori_br_... \
  YORI_MAC_ALLOWED_HANDLE=+15551234567 \
  yori mac-bridge
  ```

## 2. Linq iMessage

Configure live in **Personal Desk → Connections** (zero restart required) or via `yori init --advanced` / `~/.yori/.env`:

1. Set `LINQ_API_TOKEN`, `LINQ_WEBHOOK_SECRET` (**required** for inbound webhook verification), and optionally `LINQ_FROM_NUMBER` and `LINQ_ALLOWED_SENDERS`.
2. Ensure Yori has a public HTTPS URL — either click **Start Cloudflare Quick Tunnel** / **Start Tailscale Funnel** in **Personal Desk → Connections** (local mode) or set `YORI_PUBLIC_URL=https://...`.
3. Configure your Linq webhook URL to `https://<YORI_PUBLIC_URL>/hooks/linq` and subscribe to `message.received`.
4. Yori rejects unsigned webhooks (`401`), verifies `X-Webhook-Signature` (`HMAC-SHA256(timestamp + "." + body)`), ignores outbound/echo events, and holds messages from unapproved senders until you click **Approve Sender** in Owner Desk (or add them to `LINQ_ALLOWED_SENDERS`).

## Connected Accounts (Gmail, Google Calendar, Google Drive, GitHub, MCP)

All OAuth accounts and MCP servers are managed through **Personal Desk → Connections** and stored strictly in Kageha's encrypted vault. Yori exposes a strictly allowlisted root passthrough (`/api/integrations/{provider}/callback` and `/api/mcp/oauth/callback`) so OAuth callbacks work directly on Yori's fixed port or public HTTPS URL, with a paste-back fallback for remote/headless environments:

- **Dual Gmail (Yori Mailbox + Personal Gmail):** Connect two Gmail accounts (e.g. labeled `Yori` with Send enabled and `Personal`), then pair them in the **Email Yori Directly** card (backed by Kageha's `/api/email-commands`). Forwarded messages from untrusted third parties are automatically classified and fenced.
- **Google Calendar Write Opt-In:** Calendar access defaults to read-only. Enabling Calendar writes in **Connections** triggers reconnect with write scopes while keeping external-attendee mutations gated behind explicit approval.

## Browser Push Notifications (VAPID Web Push)

Install Owner Desk as a PWA on desktop or mobile (HTTPS or `localhost`) and enable **Browser Push Notifications** under **Personal Desk → Connections**. Subscriptions use RFC 8292 VAPID + RFC 8291 `aes128gcm` encryption, DNS-pinned SSRF checks, and pass through Yori's Outbound Policy Gate (quiet hours and hourly caps). Set `YORI_VAPID_SUBJECT` (optional `mailto:` or `https:` contact URI) if deploying publicly.

## 3. Telegram Bot (Pure Rust)

1. Create a bot with `@BotFather` and set `TELEGRAM_BOT_TOKEN`.
2. Restrict access to your chat ID via `TELEGRAM_ALLOWED_CHAT_IDS=123456789`.
3. Choose either:
   - **Local long-polling (no public URL needed):** set `TELEGRAM_POLL=1`.
   - **Webhook mode:** set `TELEGRAM_WEBHOOK_SECRET=<random>` and register `https://<YORI_PUBLIC_URL>/hooks/telegram` with `secret_token`.

## 4. Twilio SMS, WhatsApp & Voice

1. Set `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_SMS_FROM`, and/or `TWILIO_WHATSAPP_FROM`.
2. Set `YORI_PUBLIC_URL` to your exact public origin (used for `X-Twilio-Signature` HMAC-SHA1 verification).
3. Point your Twilio webhooks to:
   - SMS: `POST /hooks/twilio/sms`
   - WhatsApp: `POST /hooks/twilio/whatsapp`
   - Voice: `POST /hooks/twilio/voice`

## 5. Linked WhatsApp QR (Optional Node Sidecar)

Only needed if you want to link your personal WhatsApp account via QR code instead of Twilio Business WhatsApp.

```bash
npm --prefix sidecars/whatsapp-qr install
YORI_URL=http://127.0.0.1:4141 \
YORI_WHATSAPP_QR_SECRET=change-me \
npm --prefix sidecars/whatsapp-qr start
```

Set `YORI_WHATSAPP_QR_ENABLED=1` and `YORI_WHATSAPP_QR_SECRET=change-me` in Yori's environment, then scan the QR code displayed in **Personal Desk → Connections**. Always block `/hooks/whatsapp-qr*` from the public internet in your reverse proxy (see `deploy/Caddyfile.example`).
