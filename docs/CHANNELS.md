# Channel Setup Guide

Yori supports five messaging channels alongside the embedded Owner Desk PWA (`/desk/`). Enable only the ones you use.

## 1. Mac Messages.app (Local Built-In or Remote `yori mac-bridge`)

Relays your personal macOS Messages.app inbox and outbound replies. Grant **Full Disk Access** (for read-only `~/Library/Messages/chat.db` polling) and **Automation → Messages** permission to the terminal or LaunchAgent running Yori.

- **Local Mac (recommended, zero second terminal):** Set `YORI_MAC_MESSAGES=1` (and optionally `YORI_MAC_ALLOWED_HANDLE=+15551234567`) in `~/.yori/.env` or during `yori init`. Yori polls and replies in-process.
- **Remote Yori Hub:** In **Owner Desk → Channels**, click **Generate Bridge Command** (or call `POST /api/hub/bridge/token`) and run the printed command on your Mac:
  ```bash
  YORI_HUB_URL=https://yori.example.com \
  YORI_BRIDGE_TOKEN=yori_br_... \
  YORI_MAC_ALLOWED_HANDLE=+15551234567 \
  yori mac-bridge
  ```

## 2. Linq iMessage

1. Set `LINQ_API_TOKEN`, `LINQ_WEBHOOK_SECRET`, and optionally `LINQ_FROM_NUMBER` in `.env`.
2. Configure your Linq webhook URL to `https://<YORI_PUBLIC_URL>/hooks/linq`.
3. Yori verifies `X-Webhook-Signature` (`HMAC-SHA256(timestamp + "." + body)`) before accepting any payload.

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

Set `YORI_WHATSAPP_QR_ENABLED=1` and `YORI_WHATSAPP_QR_SECRET=change-me` in Yori's environment, then scan the QR code displayed in **Owner Desk → Channels** (or the sidecar terminal). Always block `/hooks/whatsapp-qr*` from the public internet in your reverse proxy (see `deploy/Caddyfile.example`).
