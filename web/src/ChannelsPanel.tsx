import React, { useEffect, useState } from "react";
import { api } from "./api";

interface TunnelInfo {
  available?: { cloudflared?: boolean; tailscale?: boolean };
  active?: boolean;
  provider?: string | null;
  url?: string | null;
  stable?: boolean;
  error?: string | null;
}

interface Props {
  mode: "local" | "hub";
  channels: Record<string, any>;
  publicUrl: string;
  onUpdated: () => Promise<void> | void;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

export function ChannelsPanel({
  mode,
  channels,
  publicUrl,
  onUpdated,
  onNotice,
  onError,
}: Props) {
  const [busy, setBusy] = useState<string | null>(null);
  const [tunnel, setTunnel] = useState<TunnelInfo | null>(null);
  const [publicUrlDraft, setPublicUrlDraft] = useState(publicUrl);
  const [showNamedTunnel, setShowNamedTunnel] = useState(false);
  const [cfToken, setCfToken] = useState("");
  const [cfDomain, setCfDomain] = useState("");

  // Linq live form state
  const linqInfo = channels.linq || {};
  const [linqApiToken, setLinqApiToken] = useState("");
  const [linqWebhookSecret, setLinqWebhookSecret] = useState("");
  const [linqFrom, setLinqFrom] = useState(linqInfo.from_number || "");
  const [linqAllowed, setLinqAllowed] = useState(
    Array.isArray(linqInfo.allowed_senders) ? linqInfo.allowed_senders.join(", ") : ""
  );
  const [testTarget, setTestTarget] = useState<Record<string, string>>({});
  const [bridgeToken, setBridgeToken] = useState<string | null>(null);

  useEffect(() => {
    setPublicUrlDraft(publicUrl);
  }, [publicUrl]);

  useEffect(() => {
    setLinqFrom(linqInfo.from_number || "");
    if (Array.isArray(linqInfo.allowed_senders)) {
      setLinqAllowed(linqInfo.allowed_senders.join(", "));
    }
  }, [linqInfo.from_number, JSON.stringify(linqInfo.allowed_senders || [])]);

  useEffect(() => {
    if (mode === "local") {
      api<TunnelInfo>("/api/desk/tunnel")
        .then(setTunnel)
        .catch(() => {});
    }
  }, [mode, publicUrl]);

  async function run(tag: string, fn: () => Promise<void>) {
    setBusy(tag);
    onError("");
    try {
      await fn();
    } catch (err: any) {
      onError(err.message || "Operation failed");
    } finally {
      setBusy(null);
    }
  }

  function copyText(text: string, label: string) {
    navigator.clipboard?.writeText(text).then(
      () => onNotice(`Copied ${label}.`),
      () => onNotice(text)
    );
  }

  async function savePublicUrl(e: React.FormEvent) {
    e.preventDefault();
    await run("public_url", async () => {
      await api("/api/desk/settings", {
        method: "PUT",
        body: JSON.stringify({ public_url: publicUrlDraft.trim() }),
      });
      onNotice("Saved Public URL. All webhook and OAuth callback URLs updated.");
      await onUpdated();
    });
  }

  async function startTunnel(provider: string, extra: Record<string, string> = {}) {
    await run(`tunnel_${provider}`, async () => {
      const res = await api<{ url: string; tunnel: TunnelInfo }>("/api/desk/tunnel/start", {
        method: "POST",
        body: JSON.stringify({ provider, ...extra }),
      });
      setTunnel(res.tunnel);
      onNotice(`HTTPS tunnel active: ${res.url}`);
      await onUpdated();
    });
  }

  async function stopTunnel() {
    await run("tunnel_stop", async () => {
      const res = await api<{ tunnel: TunnelInfo }>("/api/desk/tunnel/stop", {
        method: "POST",
        body: JSON.stringify({}),
      });
      setTunnel(res.tunnel);
      onNotice("Stopped local HTTPS tunnel.");
      await onUpdated();
    });
  }

  async function saveLinq(e: React.FormEvent) {
    e.preventDefault();
    await run("linq_save", async () => {
      await api("/api/desk/channels/linq", {
        method: "PUT",
        body: JSON.stringify({
          api_token: linqApiToken.trim() || undefined,
          webhook_secret: linqWebhookSecret.trim() || undefined,
          from_number: linqFrom.trim(),
          allowed_senders: linqAllowed,
        }),
      });
      setLinqApiToken("");
      setLinqWebhookSecret("");
      onNotice("Saved Linq iMessage settings live (no restart needed).");
      await onUpdated();
    });
  }

  async function handlePendingSender(sender: string, action: "approve" | "dismiss") {
    await run(`pending_${sender}`, async () => {
      await api("/api/desk/channels/linq/pending", {
        method: "POST",
        body: JSON.stringify({ sender, action }),
      });
      onNotice(
        action === "approve"
          ? `Approved ${sender} for Linq iMessage.`
          : `Dismissed ${sender}.`
      );
      await onUpdated();
    });
  }

  async function pingChannel(channel: string) {
    await run(`ping_${channel}`, async () => {
      const res = await api<{ status?: string; message?: string }>("/api/desk/channels/test", {
        method: "POST",
        body: JSON.stringify({ channel, to: testTarget[channel] || "" }),
      });
      onNotice(
        res.message ||
          (res.status === "queued"
            ? `Test ping queued for ${channel} delivery.`
            : `Test ping sent via ${channel}.`)
      );
    });
  }

  async function generateBridgeToken() {
    await run("bridge", async () => {
      const res = await api<{ bridge_token: string; hub_url: string }>("/api/hub/bridge/token", {
        method: "POST",
      });
      setBridgeToken(
        `YORI_HUB_URL=${res.hub_url} YORI_BRIDGE_TOKEN=${res.bridge_token} yori mac-bridge`
      );
    });
  }

  const isHttps = publicUrl.startsWith("https://");
  const pendingSenders: Array<{
    sender: string;
    chat_id?: string | null;
    preview: string;
    seen_at: number;
  }> = Array.isArray(linqInfo.pending_senders) ? linqInfo.pending_senders : [];
  const otherChannels = Object.entries(channels).filter(([k]) => k !== "linq");

  return (
    <>
      <div className="card" style={{ borderColor: isHttps ? undefined : "var(--warn)" }}>
        <div className="between" style={{ marginBottom: 8 }}>
          <h2 style={{ margin: 0 }}>Public HTTPS URL &amp; Local Tunnel</h2>
          <span className={`badge ${isHttps ? "working" : "waiting"}`}>
            {tunnel?.active
              ? tunnel.stable
                ? "HTTPS Tunnel · stable"
                : "HTTPS Tunnel · ephemeral"
              : isHttps
              ? "HTTPS Ready"
              : "Localhost only"}
          </span>
        </div>
        <p className="muted" style={{ marginTop: 0 }}>
          Gmail OAuth works on localhost, while <strong>Linq iMessage, Instagram, and Shopify</strong>{" "}
          require a public <code>https://</code> URL for webhooks and OAuth callbacks.
        </p>

        {mode === "local" && (
          <div className="subcard" style={{ marginBottom: 12 }}>
            <div className="row">
              {tunnel?.active ? (
                <button
                  className="danger"
                  type="button"
                  disabled={busy !== null}
                  onClick={stopTunnel}
                >
                  {busy === "tunnel_stop" ? "Stopping…" : "Stop HTTPS Tunnel"}
                </button>
              ) : (
                <>
                  {tunnel?.available?.tailscale && (
                    <button
                      className="primary"
                      type="button"
                      disabled={busy !== null}
                      onClick={() => startTunnel("tailscale_funnel")}
                    >
                      {busy === "tunnel_tailscale_funnel"
                        ? "Starting…"
                        : "Start Tailscale Funnel (Stable)"}
                    </button>
                  )}
                  {tunnel?.available?.cloudflared && (
                    <button
                      className={tunnel?.available?.tailscale ? "" : "primary"}
                      type="button"
                      disabled={busy !== null}
                      onClick={() => startTunnel("cloudflared_quick")}
                    >
                      {busy === "tunnel_cloudflared_quick"
                        ? "Starting…"
                        : "Start Cloudflare Quick Tunnel"}
                    </button>
                  )}
                  {tunnel?.available?.cloudflared && (
                    <button
                      type="button"
                      onClick={() => setShowNamedTunnel((v) => !v)}
                    >
                      {showNamedTunnel ? "Hide Named Tunnel" : "Named Cloudflare Tunnel"}
                    </button>
                  )}
                </>
              )}
            </div>
            {!tunnel?.available?.cloudflared && !tunnel?.available?.tailscale && (
              <p className="muted" style={{ margin: "8px 0 0" }}>
                Install <code>cloudflared</code> (<code>brew install cloudflared</code>) or{" "}
                <code>tailscale</code> for 1-click HTTPS, or enter your own reverse-proxy URL below.
              </p>
            )}
            {tunnel?.active && !tunnel.stable && (
              <p className="muted" style={{ margin: "8px 0 0" }}>
                Quick Tunnel URLs change on restart—great for instant testing. Use Tailscale Funnel
                or a Named Cloudflare Tunnel for permanent OAuth/webhook URLs.
              </p>
            )}
            {showNamedTunnel && !tunnel?.active && (
              <div style={{ marginTop: 10 }}>
                <div className="field">
                  <label>Cloudflare Tunnel Token</label>
                  <input
                    type="password"
                    value={cfToken}
                    onChange={(e) => setCfToken(e.target.value)}
                    placeholder="eyJhIjoi..."
                  />
                </div>
                <div className="field">
                  <label>Assigned Public HTTPS URL</label>
                  <input
                    value={cfDomain}
                    onChange={(e) => setCfDomain(e.target.value)}
                    placeholder="https://yori.yourdomain.com"
                  />
                </div>
                <button
                  className="primary"
                  type="button"
                  disabled={busy !== null}
                  onClick={() =>
                    startTunnel("cloudflared_token", { token: cfToken, public_url: cfDomain })
                  }
                >
                  {busy === "tunnel_cloudflared_token" ? "Starting…" : "Start Named Tunnel"}
                </button>
              </div>
            )}
          </div>
        )}

        <form onSubmit={savePublicUrl} className="row">
          <input
            style={{ flex: 1 }}
            value={publicUrlDraft}
            onChange={(e) => setPublicUrlDraft(e.target.value)}
            placeholder="https://yori.yourdomain.com"
          />
          <button type="submit" disabled={busy !== null}>
            {busy === "public_url" ? "Saving…" : "Save URL"}
          </button>
        </form>
      </div>

      <div className="card">
        <div className="between" style={{ marginBottom: 8 }}>
          <h2 style={{ margin: 0 }}>iMessage over Linq</h2>
          <span className={`badge ${linqInfo.configured ? "working" : ""}`}>
            {linqInfo.configured ? "configured" : "not configured"}
          </span>
        </div>
        <p className="muted" style={{ marginTop: 0 }}>
          Point your Linq webhook to the URL below and subscribe to <code>message.received</code>.
          Yori ignores outbound echoes and holds messages from unapproved senders until you approve
          them here.
        </p>

        <div className="copybox">
          <span>{linqInfo.webhook_url || `${publicUrl}/hooks/linq`}</span>
          <button
            type="button"
            onClick={() =>
              copyText(linqInfo.webhook_url || `${publicUrl}/hooks/linq`, "Linq webhook URL")
            }
          >
            Copy
          </button>
        </div>

        {pendingSenders.length > 0 && (
          <div className="subcard" style={{ borderColor: "var(--warn)", marginBottom: 12 }}>
            <strong>Pending Unknown Linq Sender(s)</strong>
            <p className="muted" style={{ margin: "4px 0 8px" }}>
              Texted your Linq number but not allowlisted yet. Approve your own number in 1 click:
            </p>
            {pendingSenders.map((p) => (
              <div className="item between" key={p.sender}>
                <div>
                  <strong>{p.sender}</strong>
                  <div className="muted">“{p.preview}”</div>
                </div>
                <div className="row">
                  <button
                    className="primary"
                    type="button"
                    disabled={busy !== null}
                    onClick={() => handlePendingSender(p.sender, "approve")}
                  >
                    Approve Sender
                  </button>
                  <button
                    type="button"
                    disabled={busy !== null}
                    onClick={() => handlePendingSender(p.sender, "dismiss")}
                  >
                    Dismiss
                  </button>
                </div>
              </div>
            ))}
          </div>
        )}

        <form onSubmit={saveLinq}>
          <div className="field">
            <label>
              Linq API Token{" "}
              {linqInfo.has_api_token && <span className="badge working">saved</span>}
            </label>
            <input
              type="password"
              value={linqApiToken}
              onChange={(e) => setLinqApiToken(e.target.value)}
              placeholder={
                linqInfo.has_api_token ? "Saved — enter a new token to replace" : "Paste LINQ_API_TOKEN"
              }
            />
          </div>
          <div className="field">
            <label>
              Linq Webhook Signing Secret (required for inbound webhooks){" "}
              {linqInfo.has_webhook_secret && <span className="badge working">saved</span>}
            </label>
            <input
              type="password"
              value={linqWebhookSecret}
              onChange={(e) => setLinqWebhookSecret(e.target.value)}
              placeholder={
                linqInfo.has_webhook_secret
                  ? "Saved — enter a new secret to replace"
                  : "Paste LINQ_WEBHOOK_SECRET (HMAC-SHA256)"
              }
            />
          </div>
          <div className="row" style={{ marginBottom: 10 }}>
            <div style={{ flex: 1 }}>
              <label className="muted">Linq From Number</label>
              <input
                value={linqFrom}
                onChange={(e) => setLinqFrom(e.target.value)}
                placeholder="+15551234567"
              />
            </div>
            <div style={{ flex: 1 }}>
              <label className="muted">Allowed Senders (your phone / email)</label>
              <input
                value={linqAllowed}
                onChange={(e) => setLinqAllowed(e.target.value)}
                placeholder="+15559876543, you@icloud.com"
              />
            </div>
          </div>
          <div className="row">
            <button className="primary" type="submit" disabled={busy !== null}>
              {busy === "linq_save" ? "Saving…" : "Save Linq Settings"}
            </button>
          </div>
        </form>

        <div className="subcard">
          <div className="row">
            <input
              style={{ flex: 1 }}
              value={testTarget.linq || ""}
              onChange={(e) => setTestTarget({ ...testTarget, linq: e.target.value })}
              placeholder="Destination phone (+1555...) or Linq chat_id"
            />
            <button
              type="button"
              disabled={busy !== null}
              onClick={() => pingChannel("linq")}
            >
              {busy === "ping_linq" ? "Sending…" : "Send Test Ping"}
            </button>
          </div>
        </div>
      </div>

      <div className="card">
        <h2>Other Messaging Channels</h2>
        {otherChannels.map(([name, info]) => (
          <div className="item" key={name}>
            <div className="between" style={{ marginBottom: 6 }}>
              <strong>{name}</strong>
              <span className={`badge ${info.connected || info.configured ? "working" : ""}`}>
                {info.connected
                  ? "connected"
                  : info.local_enabled
                  ? "local enabled"
                  : info.configured
                  ? "configured"
                  : "not configured"}
              </span>
            </div>
            <div className="row">
              <input
                style={{ flex: 1 }}
                value={testTarget[name] || ""}
                onChange={(e) => setTestTarget({ ...testTarget, [name]: e.target.value })}
                placeholder={
                  name === "telegram"
                    ? "Chat ID (optional if allowlisted)"
                    : "Phone / handle / chat ID"
                }
              />
              <button
                type="button"
                disabled={busy !== null}
                onClick={() => pingChannel(name)}
              >
                Send Test Ping
              </button>
            </div>
          </div>
        ))}
        {channels.whatsapp_qr?.qrDataUrl && (
          <div style={{ marginTop: 12 }}>
            <p className="muted">Scan with WhatsApp Linked Devices:</p>
            <img
              src={channels.whatsapp_qr.qrDataUrl}
              alt="WhatsApp QR"
              style={{ maxWidth: 220, borderRadius: 10 }}
            />
          </div>
        )}
        <div className="item">
          <strong>Remote Mac Messages Bridge</strong>
          <p className="muted" style={{ margin: "4px 0 8px" }}>
            Relay Messages.app on a Mac to a remote Yori Hub (for local Mac, set{" "}
            <code>YORI_MAC_MESSAGES=1</code>).
          </p>
          <button type="button" onClick={generateBridgeToken} disabled={busy !== null}>
            Generate Bridge Command
          </button>
          {bridgeToken && (
            <pre
              style={{
                overflowX: "auto",
                background: "var(--surface-alt)",
                padding: 10,
                borderRadius: 8,
                fontSize: 12,
              }}
            >
              {bridgeToken}
            </pre>
          )}
        </div>
      </div>
    </>
  );
}
