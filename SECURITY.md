# Security Policy

## Security Boundaries

Yori is built around strict isolation between messaging surfaces and agent execution:

- **HTTP-only Kageha boundary:** Yori never opens Kageha's credential vault or internal database directly.
- **Constant-time authentication:** Magic links, session cookies, bridge bearer tokens, and webhook signatures are compared in constant time (`src/auth.rs`).
- **Webhook verification:**
  - Linq: `HMAC-SHA256(timestamp + "." + body)` via `X-Webhook-Signature`
  - Twilio: `HMAC-SHA1(full_url + sorted_params)` via `X-Twilio-Signature`
  - Telegram: `X-Telegram-Bot-Api-Secret-Token` + optional `TELEGRAM_ALLOWED_CHAT_IDS` allowlist
  - WhatsApp QR sidecar: `X-Yori-Sidecar-Secret` + reverse-proxy block on `/hooks/whatsapp-qr*`
- **Secret rejection in Owner Profile & Memory:** Kageha rejects credential-like material before storing owner profiles or durable notes and never echoes rejected values back in error messages.
- **VAPID Web Push & SSRF hardening:** Push endpoints are validated against private, loopback, link-local, metadata, and special IPv4/IPv6 ranges with DNS-pinned, proxy-disabled (`no_proxy`) delivery, and every proactive push passes through `src/outbound_gate.rs`.
- **Safe file previews & MIME sanitization:** Uploaded and shared files enforce raw multipart `Content-Type` validation (blocking comma/semicolon MIME smuggling), `X-Content-Type-Options: nosniff`, sandboxed CSP headers, and forced `attachment` disposition for active content (`text/html`, `image/svg+xml`).
- **Email forwarding provenance:** Inbound webhooks classify direct vs. forwarded email provenance and fence untrusted forwarded content before handing turns to Kageha.

## Hardening Recommendations

- Always set a strong random `YORI_AUTH_SECRET` and `YORI_ADMIN_TOKEN` when running with `YORI_MODE=hub`.
- In `local` mode behind an HTTPS tunnel (ngrok, Cloudflare Tunnel), tokenless sign-in is blocked by design; sign in using the persisted `0600` bootstrap token in `$YORI_DATA_DIR/bootstrap.token` (or `YORI_BOOTSTRAP_TOKEN`). Never pass bootstrap tokens in URLs or query strings.
- Serve Yori over HTTPS (`YORI_PUBLIC_URL=https://...`) so session cookies carry the `Secure` attribute.
- Block `/hooks/whatsapp-qr*` from public internet access in Caddy/Nginx (see `deploy/Caddyfile.example`).

## Reporting a Vulnerability

Please do not open public GitHub issues for security vulnerabilities. Report them privately to the repository maintainers with reproduction steps and affected versions.
