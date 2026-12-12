import React, { useEffect, useState } from "react";
import {
  Activity, Calendar, Check, CheckCircle2, Copy, Eye, Globe, HardDrive, Instagram,
  KeyRound, Link2, Mail, MessageCircle, MessageSquare, Phone, PhoneCall, PhoneOff,
  Plus, Send, Server, ShieldCheck, ShoppingBag, Smartphone, Star, Trash2, Unlink,
} from "lucide-react";
import { api, channelLabel, copyText, VerifiedChannelLink } from "../api";
import { Drawer } from "../components/Drawer";

export type ConnectionsSubTab = "messaging" | "apps" | "monitoring";

interface TunnelInfo {
  available?: { cloudflared?: boolean; tailscale?: boolean };
  active?: boolean;
  provider?: string | null;
  url?: string | null;
  stable?: boolean;
}

interface Props {
  mode: "local" | "hub";
  subTab: ConnectionsSubTab;
  onSubTabChange: (t: ConnectionsSubTab) => void;
  externalDrawer?: string | null;
  onClearExternalDrawer?: () => void;
  links: VerifiedChannelLink[];
  preferredLinkId: string | null;
  monitors: any[];
  channels: Record<string, any>;
  integrations: Record<string, any>;
  publicUrl: string;
  kagehaReachable: boolean;
  onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

const IG_FEATURES = ["read", "publish", "comments", "messages", "insights"] as const;
const SHOP_SCOPES = ["read_products", "read_inventory", "read_orders", "write_products"] as const;
const OTHER_PROVIDERS = [
  { id: "google-calendar", label: "Google Calendar", consoleUrl: "https://console.cloud.google.com/apis/credentials", note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.", token: false },
  { id: "google-drive", label: "Google Drive", consoleUrl: "https://console.cloud.google.com/apis/credentials", note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.", token: false },
  { id: "github", label: "GitHub", consoleUrl: "https://github.com/settings/developers", note: "Connect with an OAuth App or paste a Personal Access Token directly.", token: true },
  { id: "linkedin", label: "LinkedIn", consoleUrl: "https://www.linkedin.com/developers/apps", note: "Create a LinkedIn Developer App with Sign In using OpenID Connect.", token: false },
  { id: "twitter", label: "X (Twitter)", consoleUrl: "https://developer.x.com/en/portal/dashboard", note: "Enable OAuth 2.0 User Authentication in the X Developer Portal.", token: false },
] as const;

const DRAWER_META: Record<string, [string, string]> = {
  verify_link: ["Link a Private Channel", "One-time proof-of-possession verification"],
  tunnel: ["Public HTTPS & Tunnel", "Required for webhooks and non-localhost OAuth"],
  linq: ["iMessage over Linq", "Live webhook, API token, and sender allowlist"],
  telegram: ["Telegram", "Live BotFather token, polling, and 1-tap verification"],
  twilio_sms: ["Twilio SMS & Voice", "Test SMS delivery and carrier settings"],
  whatsapp_qr: ["WhatsApp", "Scan live QR code, self-chat toggle, and test ping"],
  email: ["Dedicated Agent Email", "Email Yori to run tasks, schedules, and receive threaded replies"],
  mac_bridge: ["Mac Messages Bridge", "Relay macOS Messages.app to Yori"],
  gmail: ["Gmail & Email Commands", "Google OAuth accounts, labels, and inbox pairing"],
  social: ["Instagram & Meta", "Graph API setup and connected social accounts"],
  shopify: ["Shopify", "Store OAuth / client credentials and health checks"],
  mcp: ["Add MCP Server", "Connect external tools over HTTP, Stdio, or JSON"],
  "google-calendar": ["Google Calendar", "OAuth setup and connection"],
  "google-drive": ["Google Drive", "OAuth setup and connection"],
  github: ["GitHub", "OAuth App or Personal Access Token"],
  linkedin: ["LinkedIn", "OAuth App setup and connection"],
  twitter: ["X (Twitter)", "OAuth 2.0 setup and connection"],
};

export function ConnectionsView({
  mode, subTab, onSubTabChange, externalDrawer, onClearExternalDrawer, links,
  preferredLinkId, monitors, channels, integrations, publicUrl, kagehaReachable,
  onUpdated, onNotice, onError,
}: Props) {
  const [drawer, setDrawer] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [f, setF] = useState<Record<string, any>>({
    vChannel: "linq", monEmail: "primary", monCal: "primary",
    gmailSend: true, igVer: "v25.0", igFeats: ["read", "publish", "comments", "messages"],
    shopVer: "2026-07", shopMode: "oauth", shopScopes: ["read_products", "read_inventory", "read_orders"],
    mcpTransport: "http",
  });
  const [challenge, setChallenge] = useState<{ code: string; instruction: string; expires_at: number; deep_link?: string | null } | null>(null);
  const [pingResult, setPingResult] = useState<Record<string, any>>({});
  const [tunnel, setTunnel] = useState<TunnelInfo | null>(null);
  const [bridgeToken, setBridgeToken] = useState<string | null>(null);
  const [activeCall, setActiveCall] = useState<any | null>(null);

  const val = (k: string, def = "") => (f[k] ?? def);
  const set = (k: string, v: any) => setF((p) => ({ ...p, [k]: v }));
  const inp = (k: string, def = "") => ({ value: val(k, def), onChange: (e: any) => set(k, e.target.value) });
  const toggleIn = (k: string, item: string) => {
    const cur: string[] = f[k] || [];
    set(k, cur.includes(item) ? (cur.length > 1 ? cur.filter((x) => x !== item) : cur) : [...cur, item]);
  };

  const copyRow = (text: string, label: string, strong = false) => (
    <div className="copybox">
      {strong ? <strong style={{ fontSize: 14 }}>{text}</strong> : <span>{text}</span>}
      <button type="button" className="btn sm" onClick={() => copyText(text, label, onNotice)}>
        <Copy size={13} /> Copy
      </button>
    </div>
  );

  const linq = channels.linq || {};
  const tg = channels.telegram || {};
  const wa = channels.whatsapp_qr || {};
  const emailCh = channels.email || {};
  const gmail = integrations.providers?.gmail || {};
  const emailCmd = integrations.email_commands || {};
  const igSetup = integrations.instagram_setup || {};
  const metaSetup = integrations.meta_setup || {};
  const socialAccounts: any[] = integrations.social?.accounts || [];
  const shopify = integrations.shopify || {};
  const shopSetup = integrations.shopify_setup || {};
  const defaultsAvail: Record<string, boolean> = integrations.oauth_defaults_available || {};
  const integrationBase: string = integrations.integration_callback_base || `${publicUrl}/api/integrations`;

  useEffect(() => {
    if (externalDrawer) {
      setDrawer(externalDrawer);
      onClearExternalDrawer?.();
    }
  }, [externalDrawer, onClearExternalDrawer]);

  useEffect(() => {
    setF((p) => ({
      ...p,
      publicUrl: publicUrl,
      linqFrom: linq.from_number || p.linqFrom || "",
      linqAllowed: Array.isArray(linq.allowed_senders) ? linq.allowed_senders.join(", ") : p.linqAllowed || "",
      tgAllowed: Array.isArray(tg.allowed_chat_ids) ? tg.allowed_chat_ids.join(", ") : p.tgAllowed || "",
      tgPoll: tg.polling !== undefined ? Boolean(tg.polling) : p.tgPoll ?? true,
      waAllowSelf: wa.allow_self !== undefined ? Boolean(wa.allow_self) : p.waAllowSelf ?? true,
      emProvider: emailCh.provider || p.emProvider || "agentmail",
      emAddr: emailCh.agent_email || p.emAddr || "",
      emInbox: emailCh.inbox_id || p.emInbox || "",
      emPoll: emailCh.polling !== undefined ? Boolean(emailCh.polling) : p.emPoll ?? true,
      pairMailbox: p.pairMailbox || emailCmd.mailbox || "",
      pairOwner: p.pairOwner || emailCmd.owner || "",
      igClientId: p.igClientId || igSetup.client_id || "",
      igVer: igSetup.api_version || p.igVer || "v25.0",
      metaClientId: p.metaClientId || metaSetup.client_id || "",
      metaConfigId: p.metaConfigId || metaSetup.config_id || "",
      shopClientId: p.shopClientId || shopSetup.client_id || "",
      shopVer: shopSetup.api_version || p.shopVer || "2026-07",
      shopMode: shopSetup.mode || p.shopMode || "oauth",
    }));
  }, [publicUrl, linq.from_number, tg.bot_username, tg.polling, wa.allow_self, emailCh.agent_email, emailCh.provider, emailCmd.mailbox, igSetup.client_id, metaSetup.client_id, shopSetup.client_id]);

  useEffect(() => {
    if (drawer !== "whatsapp_qr" || wa.connected) return;
    const id = window.setInterval(() => { void onUpdated(); }, 2500);
    return () => window.clearInterval(id);
  }, [drawer, wa.connected, onUpdated]);

  useEffect(() => {
    if (mode === "local") api<TunnelInfo>("/api/desk/tunnel").then(setTunnel).catch(() => {});
  }, [mode, publicUrl]);

  async function run(tag: string, fn: () => Promise<void>, okMsg?: string) {
    setBusy(tag);
    try {
      await fn();
      if (okMsg) onNotice(okMsg);
      await onUpdated();
    } catch (err: any) {
      onError(err.message || "Operation failed");
    } finally {
      setBusy(null);
    }
  }

  function openOAuth(res: any, signInPath: string, label: string) {
    if (res.connected) return onNotice(`Connected ${label}.`);
    if (res.sign_in_attempt) {
      window.open(`${signInPath}?attempt=${res.sign_in_attempt}`, "_blank", "noopener,noreferrer");
      onNotice(`Opened ${label} sign-in in a new tab.`);
    } else if (res.authorization_url) {
      window.open(res.authorization_url, "_blank", "noopener,noreferrer");
    }
  }

  const activeLinks = links.filter((l) => l.status === "active");
  const isHttps = publicUrl.startsWith("https://");
  const pendingSenders: Array<{ sender: string; preview: string }> = Array.isArray(linq.pending_senders) ? linq.pending_senders : [];
  const allGmail: any[] = [
    ...(gmail.id ? [{ ...gmail, isPrimary: true }] : []),
    ...(Array.isArray(gmail.accounts) ? gmail.accounts.map((a: any) => ({ ...a, isPrimary: false })) : []),
  ];
  const connectedGmail = allGmail.filter((a) => a.connected && a.email);
  const mcpServers: any[] = Array.isArray(integrations.mcp?.servers) ? integrations.mcp.servers : Array.isArray(integrations.mcp) ? integrations.mcp : [];
  const emailMon = monitors.find((m) => m.source_kind === "email" && m.enabled);
  const calMon = monitors.find((m) => m.source_kind === "calendar" && m.enabled);
  const activeOther = OTHER_PROVIDERS.find((p) => p.id === drawer);

  const channelTiles = [
    { id: "linq", name: "iMessage (Linq)", desc: linq.from_number ? `From ${linq.from_number}` : "Native iMessage webhook & allowlist", ready: Boolean(linq.configured), alert: pendingSenders.length, icon: <MessageCircle size={18} /> },
    { id: "telegram", name: "Telegram", desc: tg.bot_username ? `@${tg.bot_username} · ${tg.polling ? "live polling" : "webhook"}` : "Private bot chat & instant commands", ready: Boolean(tg.configured || tg.connected), alert: 0, icon: <Send size={18} /> },
    { id: "twilio_sms", name: "SMS & Voice (Twilio)", desc: "Programmable SMS & delegated voice", ready: Boolean(channels.twilio_sms?.configured || channels.twilio_sms?.connected), alert: 0, icon: <Phone size={18} /> },
    { id: "whatsapp_qr", name: "WhatsApp", desc: wa.connected ? `Connected${wa.me ? ` (${wa.me.split(":")[0]})` : ""}` : "Linked-device QR bridge (no tunnel needed)", ready: Boolean(wa.connected || wa.configured), alert: 0, icon: <MessageSquare size={18} /> },
    { id: "email", name: "Agent Email", desc: emailCh.agent_email ? emailCh.agent_email : "Email Yori to execute tasks & schedules", ready: Boolean(emailCh.configured), alert: 0, icon: <Mail size={18} /> },
    { id: "mac_bridge", name: "Mac Messages Bridge", desc: "Relay Messages.app from macOS", ready: Boolean(channels.mac_imessage?.local_enabled || channels.mac_imessage?.configured), alert: 0, icon: <Smartphone size={18} /> },
  ];

  const appTiles = [
    { id: "gmail", name: "Gmail", connected: connectedGmail.length > 0, meta: connectedGmail.length ? connectedGmail.map((a) => a.email).join(", ") : "Read, draft & send email via OAuth", icon: <Mail size={18} /> },
    { id: "google-calendar", name: "Google Calendar", connected: Boolean(integrations.providers?.["google-calendar"]?.connected), meta: integrations.providers?.["google-calendar"]?.email || "Availability & event sync", icon: <Calendar size={18} /> },
    { id: "google-drive", name: "Google Drive", connected: Boolean(integrations.providers?.["google-drive"]?.connected), meta: integrations.providers?.["google-drive"]?.email || "Search & reference cloud docs", icon: <HardDrive size={18} /> },
    { id: "social", name: "Instagram & Meta", connected: socialAccounts.length > 0, meta: socialAccounts.length ? `${socialAccounts.length} account(s) linked` : "Comments, DMs, publishing & insights", icon: <Instagram size={18} /> },
    { id: "shopify", name: "Shopify", connected: Boolean(shopify.stores?.length), meta: shopify.stores?.length ? shopify.stores.map((s: any) => s.shop).join(", ") : "Products, inventory & orders", icon: <ShoppingBag size={18} /> },
    { id: "github", name: "GitHub", connected: Boolean(integrations.providers?.github?.connected), meta: integrations.providers?.github?.email || integrations.providers?.github?.handle || "Repos, issues & PRs (OAuth or PAT)", icon: <Link2 size={18} /> },
    { id: "linkedin", name: "LinkedIn", connected: Boolean(integrations.providers?.linkedin?.connected), meta: integrations.providers?.linkedin?.email || "Profile & publishing via OAuth", icon: <Globe size={18} /> },
    { id: "twitter", name: "X (Twitter)", connected: Boolean(integrations.providers?.twitter?.connected), meta: integrations.providers?.twitter?.handle || "Timeline & posting via OAuth 2.0", icon: <Globe size={18} /> },
  ];

  const drawerTitle = drawer?.startsWith("mcp_keys:") ? `MCP Keys · ${drawer.slice(9)}` : drawer ? DRAWER_META[drawer]?.[0] || drawer : "";
  const drawerSub = drawer?.startsWith("mcp_keys:")
    ? "Saved masked directly into Kageha's encrypted vault and activated immediately"
    : drawer ? DRAWER_META[drawer]?.[1] : undefined;

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Connections</h1>
            <p className="view-subtitle">Private messaging channels, connected accounts, background monitoring, and live voice delegation.</p>
          </div>
          <div className="row">
            <button type="button" className="btn sm" onClick={() => setDrawer("tunnel")}>
              <Globe size={14} /> {isHttps ? "HTTPS Ready" : "Localhost Only"}
            </button>
            <button type="button" className="btn primary sm" onClick={() => setDrawer("verify_link")}>
              <Plus size={14} /> Link Channel
            </button>
          </div>
        </div>

        <div className="segmented" role="tablist" aria-label="Connections sections">
          <button type="button" role="tab" aria-selected={subTab === "messaging"} className={subTab === "messaging" ? "active" : ""} onClick={() => onSubTabChange("messaging")}>
            <MessageCircle size={14} /> Messaging {activeLinks.length > 0 && <span className="pill ok" style={{ padding: "1px 6px" }}>{activeLinks.length}</span>}
          </button>
          <button type="button" role="tab" aria-selected={subTab === "apps"} className={subTab === "apps" ? "active" : ""} onClick={() => onSubTabChange("apps")}>
            <Link2 size={14} /> Apps &amp; MCP
          </button>
          <button type="button" role="tab" aria-selected={subTab === "monitoring"} className={subTab === "monitoring" ? "active" : ""} onClick={() => onSubTabChange("monitoring")}>
            <Eye size={14} /> Monitoring &amp; Voice
          </button>
        </div>

        {subTab === "messaging" && (
          <div className="stack" style={{ gap: 18 }}>
            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title"><ShieldCheck size={17} style={{ color: "var(--accent)" }} /> Verified Private Channels</h2>
                <button type="button" className="btn primary sm" onClick={() => setDrawer("verify_link")}><Plus size={14} /> Verify New</button>
              </div>
              <p className="card-desc">Proactive alerts only deliver to your verified preferred channel—never guessed from recent activity.</p>
              {!activeLinks.length ? (
                <div className="subcard between">
                  <span className="muted">No verified messaging channel yet.</span>
                  <button type="button" className="btn sm primary" onClick={() => setDrawer("verify_link")}>Start Verification</button>
                </div>
              ) : activeLinks.map((l) => {
                const isPref = preferredLinkId === l.id;
                const ping = pingResult[l.id];
                const label = l.display_label ? l.display_label.replace(`${l.channel_id}:`, "") : l.peer_id;
                return (
                  <div className="list-item between" key={l.id}>
                    <div>
                      <div className="row" style={{ gap: 7 }}>
                        <strong>{channelLabel(l.channel_id)}</strong>
                        <code style={{ fontSize: 12.5 }}>{label}</code>
                        {isPref && <span className="pill accent"><Star size={11} /> Preferred</span>}
                        <span className="pill ok">Verified</span>
                      </div>
                      {ping && (
                        <div className="subtle" style={{ marginTop: 4 }}>
                          Test ping: <strong>{ping.delivery_state}</strong>
                          {ping.provider_receipt ? ` · receipt ${ping.provider_receipt}` : ""}
                          {ping.suppression_reason ? ` · ${ping.suppression_reason}` : ""}
                        </div>
                      )}
                    </div>
                    <div className="row">
                      {!isPref && (
                        <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`pref:${l.id}`, () => api("/api/desk/preferences", { method: "PUT", body: JSON.stringify({ preferred_link_id: l.id }) }), "Updated preferred channel.")}>
                          Set Preferred
                        </button>
                      )}
                      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`ping:${l.id}`, async () => {
                        const res = await api<any>(`/api/desk/links/${encodeURIComponent(l.id)}/test-ping`, { method: "POST", body: "{}" });
                        setPingResult((p) => ({ ...p, [l.id]: res }));
                        res.ok ? onNotice(`Test ping ${res.delivery_state}${res.provider_receipt ? ` (${res.provider_receipt})` : ""}.`) : onError(`Test ping ${res.delivery_state}${res.suppression_reason ? ` (${res.suppression_reason})` : ""}.`);
                      })}>
                        {busy === `ping:${l.id}` ? "Sending…" : "Test Ping"}
                      </button>
                      <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => {
                        if (window.confirm("Unlink this channel now? Queued sends for it will be held immediately.")) {
                          void run(`rev:${l.id}`, () => api(`/api/desk/links/${encodeURIComponent(l.id)}/revoke`, { method: "POST", body: "{}" }), "Channel unlinked and queued sends held.");
                        }
                      }}>
                        <Unlink size={13} /> Unlink
                      </button>
                    </div>
                  </div>
                );
              })}
            </div>

            <div className="grid-2">
              {channelTiles.map((t) => (
                <div className="service-tile" key={t.id}>
                  <div className="service-tile-top">
                    <div className="row" style={{ gap: 12, alignItems: "flex-start" }}>
                      <div className={`service-icon ${t.ready ? "connected" : ""}`}>{t.icon}</div>
                      <div><div className="service-name">{t.name}</div><div className="service-meta">{t.desc}</div></div>
                    </div>
                    <span className={`pill ${t.ready ? "ok" : ""}`}>{t.ready ? "Configured" : "Not set up"}</span>
                  </div>
                  <div className="between">
                    {t.alert > 0 ? <span className="pill warn">{t.alert} pending sender</span> : <span className="subtle">{t.ready ? "Ready" : "Optional"}</span>}
                    <button type="button" className="btn sm" onClick={() => setDrawer(t.id)}>Configure</button>
                  </div>
                </div>
              ))}
            </div>
          </div>
        )}

        {subTab === "apps" && (
          <div className="stack" style={{ gap: 18 }}>
            {!kagehaReachable ? (
              <div className="card"><p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime to manage OAuth accounts and MCP servers.</p></div>
            ) : (
              <>
                <div className="grid-2">
                  {appTiles.map((t) => (
                    <div className="service-tile" key={t.id}>
                      <div className="service-tile-top">
                        <div className="row" style={{ gap: 12, alignItems: "flex-start", minWidth: 0 }}>
                          <div className={`service-icon ${t.connected ? "connected" : ""}`}>{t.icon}</div>
                          <div style={{ minWidth: 0 }}><div className="service-name">{t.name}</div><div className="service-meta">{t.meta}</div></div>
                        </div>
                        <span className={`pill ${t.connected ? "ok" : ""}`}>{t.connected ? "Connected" : "Available"}</span>
                      </div>
                      <div className="between">
                        <span className="subtle">Kageha vault</span>
                        <button type="button" className="btn sm" onClick={() => setDrawer(t.id)}>{t.connected ? "Manage" : "Connect"}</button>
                      </div>
                    </div>
                  ))}
                </div>

                <div className="card" style={{ marginBottom: 0 }}>
                  <div className="card-header">
                    <h2 className="card-title"><Server size={16} style={{ color: "var(--accent)" }} /> MCP Tool Servers</h2>
                    <button type="button" className="btn primary sm" onClick={() => setDrawer("mcp")}><Plus size={14} /> Add MCP Server</button>
                  </div>
                  {!mcpServers.length ? (
                    <p className="muted" style={{ margin: 0 }}>No external MCP servers yet. Yori can build and register them automatically, or add one here.</p>
                  ) : mcpServers.map((s: any) => (
                    <div className="list-item between" key={s.name}>
                      <div>
                        <div className="row" style={{ gap: 6 }}>
                          <strong>{s.name}</strong>
                          <span className="pill">{s.transport || "http"}</span>
                          {s.enabled !== false && <span className="pill ok">Enabled</span>}
                        </div>
                        <div className="subtle mono" style={{ marginTop: 2 }}>{s.url || [s.command, ...(s.args || [])].join(" ")}</div>
                      </div>
                      <div className="row" style={{ gap: 6 }}>
                        <button type="button" className="btn sm" onClick={() => { set("mcpKeyName", ""); set("mcpKeyVal", ""); setDrawer(`mcp_keys:${s.name}`); }}>
                          <KeyRound size={13} /> Keys
                        </button>
                        <button type="button" className="btn ghost icon-only" title="Remove MCP server" disabled={busy !== null} onClick={() => run(`mcp_del:${s.name}`, () => api(`/api/desk/kageha/mcp/${encodeURIComponent(s.name)}`, { method: "DELETE" }), `Removed MCP server ${s.name}.`)}>
                          <Trash2 size={14} />
                        </button>
                      </div>
                    </div>
                  ))}
                </div>
              </>
            )}
          </div>
        )}

        {subTab === "monitoring" && (
          <div className="stack" style={{ gap: 16 }}>
            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header"><h2 className="card-title"><Eye size={16} style={{ color: "var(--accent)" }} /> Background Monitoring (Explicit Opt-In)</h2></div>
              <p className="card-desc">Toggle Email or Calendar monitoring explicitly below; disabling immediately cancels queued checks.</p>
              {!kagehaReachable ? (
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime.</p>
              ) : [
                { kind: "email" as const, title: "Email Watch", desc: "Watch replies for open follow-ups; silent when nothing needs you.", key: "monEmail", active: emailMon },
                { kind: "calendar" as const, title: "Calendar Watch", desc: "Watch schedule changes for commitments and availability.", key: "monCal", active: calMon },
              ].map((m) => (
                <div className="list-item between" key={m.kind}>
                  <div style={{ flex: 1, minWidth: 220 }}>
                    <div className="row" style={{ gap: 8 }}>
                      <strong>{m.title}</strong>
                      <span className={`pill ${m.active ? "ok" : ""}`}>{m.active ? `Active (${m.active.account_id})` : "Off"}</span>
                    </div>
                    <div className="subtle" style={{ marginTop: 2 }}>{m.desc}</div>
                  </div>
                  <div className="row">
                    {!m.active && <input style={{ width: 130 }} aria-label={`${m.title} account`} placeholder="primary" {...inp(m.key, "primary")} />}
                    <button type="button" role="switch" aria-checked={Boolean(m.active)} aria-label={`Toggle ${m.title}`} className={`switch ${m.active ? "on" : ""}`} disabled={busy !== null} onClick={() => run(`mon:${m.kind}`, async () => {
                      const acct = (m.active ? m.active.account_id : val(m.key, "primary")).trim() || "primary";
                      const res = await api<any>("/api/desk/kageha/monitoring", { method: "POST", body: JSON.stringify({ source_kind: m.kind, account_id: acct, enabled: !m.active, cadence_secs: 300 }) });
                      onNotice(!m.active ? `Enabled ${m.kind} watch (${acct}).` : `Disabled ${m.kind} watch (${res.cancelled_wakeups || 0} wakeup(s) cancelled).`);
                    })}>
                      <span className="switch-knob" />
                    </button>
                  </div>
                </div>
              ))}
            </div>

            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title"><PhoneCall size={16} style={{ color: "var(--accent)" }} /> Delegated Voice Calls</h2>
                <span className={`pill ${channels.twilio_sms?.configured ? "ok" : ""}`}>{channels.twilio_sms?.configured ? "Twilio Ready" : "Configure Twilio"}</span>
              </div>
              <p className="card-desc">Place delegated calls with automatic private-fact guards, spending holds, and instant owner takeover.</p>
              {activeCall && (
                <div className="subcard" style={{ borderColor: "var(--accent)", marginBottom: 14 }}>
                  <div className="between" style={{ marginBottom: 8 }}>
                    <div className="row"><Activity size={15} style={{ color: "var(--accent)" }} /><strong>Active: {activeCall.counterparty || activeCall.destination}</strong><span className="pill accent">{activeCall.state || "active"}</span></div>
                    <span className="subtle mono">{activeCall.id}</span>
                  </div>
                  <div className="row">
                    <input style={{ flex: 1, minWidth: 170 }} placeholder="Your phone (+1...) to bridge live (optional)" {...inp("voiceOwner")} />
                    <button type="button" className="btn primary sm" disabled={busy !== null} onClick={() => run("v_take", async () => {
                      const res = await api<any>(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/takeover`, { method: "POST", body: JSON.stringify({ owner_phone: val("voiceOwner").trim() || undefined }) });
                      setActiveCall(res.call || { ...activeCall, state: "owner_takeover" });
                    }, "Owner takeover active — Yori is silenced.")}>Take Over</button>
                    <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => run("v_hang", async () => {
                      await api(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/hangup`, { method: "POST", body: "{}" });
                      setActiveCall(null);
                    }, "Call ended.")}><PhoneOff size={14} /> Hang Up</button>
                  </div>
                </div>
              )}
              <form className="stack" onSubmit={(e) => {
                e.preventDefault();
                if (!val("voiceDest").trim() || !val("voicePurpose").trim()) return;
                void run("v_start", async () => {
                  const cap = val("voiceCap").trim() ? Math.round(Number(val("voiceCap")) * 100) : undefined;
                  const res = await api<any>("/api/desk/voice/calls", { method: "POST", body: JSON.stringify({ destination: val("voiceDest").trim(), counterparty: val("voiceParty").trim() || val("voiceDest").trim(), purpose: val("voicePurpose").trim(), ...(cap && !Number.isNaN(cap) ? { max_spend_cents: cap, currency: "USD" } : {}) }) });
                  setActiveCall(res.call || res);
                  onNotice(res.dialed ? `Dialing ${val("voiceDest").trim()} via Twilio Voice.` : "Created delegated call session.");
                });
              }}>
                <div className="grid-2">
                  <div className="field" style={{ marginBottom: 0 }}><label>Destination Phone</label><input placeholder="+15551234567" {...inp("voiceDest")} /></div>
                  <div className="field" style={{ marginBottom: 0 }}><label>Counterparty Name</label><input placeholder="Harbor Dental / Front Desk" {...inp("voiceParty")} /></div>
                </div>
                <div className="grid-2">
                  <div className="field" style={{ marginBottom: 0 }}><label>Call Objective</label><input placeholder="Confirm Thursday 2 PM appointment" {...inp("voicePurpose")} /></div>
                  <div className="field" style={{ marginBottom: 0 }}><label>Spending Cap (USD, optional)</label><input type="number" min={0} placeholder="e.g. 30" {...inp("voiceCap")} /></div>
                </div>
                <div><button type="submit" className="btn primary" disabled={busy !== null || !val("voiceDest").trim() || !val("voicePurpose").trim()}><PhoneCall size={14} /> Start Delegated Call</button></div>
              </form>
            </div>

            <div className="card between" style={{ marginBottom: 0 }}>
              <div>
                <div className="card-title"><Globe size={16} style={{ color: "var(--accent)" }} /> Public HTTPS Ingress</div>
                <div className="subtle mono" style={{ marginTop: 4 }}>{publicUrl}</div>
              </div>
              <div className="row">
                <span className={`pill ${isHttps ? "ok" : "warn"}`}>{tunnel?.active ? (tunnel.stable ? "Tunnel · Stable" : "Tunnel · Ephemeral") : isHttps ? "HTTPS Ready" : "Localhost Only"}</span>
                <button type="button" className="btn sm" onClick={() => setDrawer("tunnel")}>Manage Tunnel</button>
              </div>
            </div>
          </div>
        )}
      </div>

      <Drawer open={drawer !== null} title={drawerTitle} subtitle={drawerSub} onClose={() => setDrawer(null)}>
        {drawer === "verify_link" && (
          <div className="stack">
            <form className="stack" onSubmit={(e) => {
              e.preventDefault();
              if (!val("vPeer").trim()) return onError("Enter your phone number or chat ID.");
              void run("challenge", async () => {
                const res = await api<any>("/api/desk/links/challenge", { method: "POST", body: JSON.stringify({ channel_id: val("vChannel", "linq"), provider_account: val("vAcct").trim(), peer_id: val("vPeer").trim(), conversation_kind: "private" }) });
                setChallenge(res);
                onNotice(res.instruction);
              });
            }}>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Channel</label>
                <select {...inp("vChannel", "linq")}>
                  <option value="linq">iMessage (Linq)</option><option value="telegram">Telegram</option>
                  <option value="whatsapp_qr">WhatsApp</option><option value="email">Email (Dedicated Agent Address)</option>
                  <option value="twilio_sms">SMS (Twilio)</option><option value="mac_imessage">Mac Messages Bridge</option>
                </select>
              </div>
              <div className="field" style={{ marginBottom: 0 }}><label>Phone Number or Chat ID</label><input placeholder="+15551234567" {...inp("vPeer")} /></div>
              <div className="field" style={{ marginBottom: 0 }}><label>Bot / Number Account (optional)</label><input placeholder="Leave blank to match automatically" {...inp("vAcct")} /></div>
              <button type="submit" className="btn primary" disabled={busy !== null}>Generate Verification Code</button>
            </form>
            {challenge && (
              <div className="subcard stack" style={{ borderColor: "var(--accent)", gap: 8 }}>
                {challenge.deep_link && (
                  <a className="btn primary" href={challenge.deep_link} target="_blank" rel="noreferrer" style={{ justifyContent: "center" }}>
                    <Send size={14} /> Open in Telegram (1-Tap Verify)
                  </a>
                )}
                <div className="subtle">Or reply from your private chat:</div>
                {copyRow(`verify ${challenge.code}`, "verification command", true)}
                <div className="subtle">Single-use · expires {new Date(challenge.expires_at).toLocaleTimeString()}</div>
              </div>
            )}
          </div>
        )}

        {drawer === "tunnel" && (
          <div className="stack">
            {mode === "local" && (
              <div className="subcard stack">
                <div className="row">
                  {tunnel?.active ? (
                    <button type="button" className="btn danger" disabled={busy !== null} onClick={() => run("t_stop", async () => { setTunnel((await api<any>("/api/desk/tunnel/stop", { method: "POST", body: "{}" })).tunnel); }, "Stopped HTTPS tunnel.")}>Stop Tunnel</button>
                  ) : (
                    <>
                      {tunnel?.available?.tailscale && <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("t_ts", async () => { const r = await api<any>("/api/desk/tunnel/start", { method: "POST", body: JSON.stringify({ provider: "tailscale_funnel" }) }); setTunnel(r.tunnel); onNotice(`Tunnel active: ${r.url}`); })}>Tailscale Funnel</button>}
                      {tunnel?.available?.cloudflared && <button type="button" className="btn" disabled={busy !== null} onClick={() => run("t_cf", async () => { const r = await api<any>("/api/desk/tunnel/start", { method: "POST", body: JSON.stringify({ provider: "cloudflared_quick" }) }); setTunnel(r.tunnel); onNotice(`Tunnel active: ${r.url}`); })}>Cloudflare Quick</button>}
                    </>
                  )}
                </div>
                {!tunnel?.active && tunnel?.available?.cloudflared && (
                  <div className="stack" style={{ paddingTop: 8, borderTop: "1px solid var(--border)" }}>
                    <input type="password" placeholder="Named Cloudflare Tunnel Token" {...inp("cfToken")} />
                    <input placeholder="Assigned HTTPS URL (https://yori.yourdomain.com)" {...inp("cfDomain")} />
                    <button type="button" className="btn sm" disabled={busy !== null || !val("cfToken").trim() || !val("cfDomain").trim()} onClick={() => run("t_cfn", async () => { const r = await api<any>("/api/desk/tunnel/start", { method: "POST", body: JSON.stringify({ provider: "cloudflared_token", token: val("cfToken"), public_url: val("cfDomain") }) }); setTunnel(r.tunnel); onNotice(`Named tunnel active: ${r.url}`); })}>Start Named Tunnel</button>
                  </div>
                )}
              </div>
            )}
            <form className="stack" onSubmit={(e) => { e.preventDefault(); void run("pub", () => api("/api/desk/settings", { method: "PUT", body: JSON.stringify({ public_url: val("publicUrl").trim() }) }), "Saved Public URL."); }}>
              <div className="field" style={{ marginBottom: 0 }}><label>Public Base URL</label><input placeholder="https://yori.yourdomain.com" {...inp("publicUrl")} /></div>
              <button type="submit" className="btn primary" disabled={busy !== null}>Save Public URL</button>
            </form>
          </div>
        )}

        {drawer === "linq" && (
          <div className="stack">
            {copyRow(linq.webhook_url || `${publicUrl}/hooks/linq`, "Linq webhook URL")}
            {pendingSenders.length > 0 && (
              <div className="subcard" style={{ borderColor: "var(--warn)" }}>
                <strong style={{ fontSize: 13 }}>Pending Senders</strong>
                {pendingSenders.map((p) => (
                  <div className="list-item between" key={p.sender}>
                    <div><strong>{p.sender}</strong><div className="subtle">“{p.preview}”</div></div>
                    <div className="row">
                      <button type="button" className="btn primary sm" onClick={() => run(`pa:${p.sender}`, () => api("/api/desk/channels/linq/pending", { method: "POST", body: JSON.stringify({ sender: p.sender, action: "approve" }) }), `Approved ${p.sender}.`)}>Approve</button>
                      <button type="button" className="btn ghost sm" onClick={() => run(`pd:${p.sender}`, () => api("/api/desk/channels/linq/pending", { method: "POST", body: JSON.stringify({ sender: p.sender, action: "dismiss" }) }), `Dismissed ${p.sender}.`)}>Dismiss</button>
                    </div>
                  </div>
                ))}
              </div>
            )}
            <form className="stack" onSubmit={(e) => {
              e.preventDefault();
              void run("linq_save", async () => {
                await api("/api/desk/channels/linq", { method: "PUT", body: JSON.stringify({ api_token: val("linqTok").trim() || undefined, webhook_secret: val("linqSec").trim() || undefined, from_number: val("linqFrom").trim(), allowed_senders: val("linqAllowed") }) });
                set("linqTok", ""); set("linqSec", "");
              }, "Saved Linq settings live.");
            }}>
              <div className="field" style={{ marginBottom: 0 }}><label>Linq API Token {linq.has_api_token && <span className="pill ok">Saved</span>}</label><input type="password" placeholder={linq.has_api_token ? "Leave blank to keep saved" : "LINQ_API_TOKEN"} {...inp("linqTok")} /></div>
              <div className="field" style={{ marginBottom: 0 }}><label>Webhook Secret {linq.has_webhook_secret && <span className="pill ok">Saved</span>}</label><input type="password" placeholder={linq.has_webhook_secret ? "Leave blank to keep saved" : "LINQ_WEBHOOK_SECRET"} {...inp("linqSec")} /></div>
              <div className="field" style={{ marginBottom: 0 }}><label>From Number</label><input placeholder="+15551234567" {...inp("linqFrom")} /></div>
              <div className="field" style={{ marginBottom: 0 }}><label>Allowed Senders</label><input placeholder="+15559876543" {...inp("linqAllowed")} /></div>
              <button type="submit" className="btn primary" disabled={busy !== null}>Save Linq Settings</button>
            </form>
            <div className="subcard row">
              <input style={{ flex: 1 }} placeholder="Phone or chat ID" {...inp("ping_linq")} />
              <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("p_linq", async () => { const r = await api<any>("/api/desk/channels/test", { method: "POST", body: JSON.stringify({ channel: "linq", to: val("ping_linq") }) }); onNotice(r.message || "Test ping sent."); })}>Test Ping</button>
            </div>
          </div>
        )}

        {drawer === "telegram" && (
          <div className="stack">
            <div className="subcard between">
              <div>
                <strong>{tg.bot_username ? `@${tg.bot_username}` : "Telegram Bot"}</strong>
                <div className="subtle">{tg.polling ? "Long-polling active (no tunnel needed)" : "Polling paused"}</div>
              </div>
              <span className={`pill ${tg.configured ? "ok" : ""}`}>{tg.configured ? "Connected" : "Not set up"}</span>
            </div>
            <form className="stack" onSubmit={(e) => {
              e.preventDefault();
              void run("tg_save", async () => {
                const r = await api<any>("/api/desk/channels/telegram", {
                  method: "PUT",
                  body: JSON.stringify({
                    bot_token: val("tgTok").trim() || undefined,
                    allowed_chat_ids: val("tgAllowed"),
                    poll: Boolean(f.tgPoll ?? true),
                  }),
                });
                set("tgTok", "");
                onNotice(r.bot_username ? `Connected @${r.bot_username} live (no restart needed).` : "Saved Telegram settings live.");
              });
            }}>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>BotFather Token {tg.has_bot_token && <span className="pill ok">Saved</span>}</label>
                <input type="password" placeholder={tg.has_bot_token ? "Leave blank to keep saved token" : "123456:ABC-DEF... from @BotFather"} {...inp("tgTok")} />
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Allowed Chat IDs (optional, comma-separated)</label>
                <input placeholder="e.g. 6747089457 (blank allows verification from any private chat)" {...inp("tgAllowed")} />
              </div>
              <label className="row" style={{ fontSize: 13, cursor: "pointer" }}>
                <input type="checkbox" checked={Boolean(f.tgPoll ?? true)} onChange={(e) => set("tgPoll", e.target.checked)} style={{ width: "auto" }} />
                Enable instant long-polling (recommended — works on localhost with zero tunnel)
              </label>
              <button type="submit" className="btn primary" disabled={busy !== null}>Save &amp; Activate Telegram</button>
            </form>
            {tg.configured && (
              <div className="subcard row">
                <input style={{ flex: 1 }} placeholder="Telegram Chat ID (optional if set above)" {...inp("ping_telegram")} />
                <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("p_telegram", async () => { const r = await api<any>("/api/desk/channels/test", { method: "POST", body: JSON.stringify({ channel: "telegram", to: val("ping_telegram") }) }); onNotice(r.message || "Test ping sent via Telegram."); })}>Test Ping</button>
              </div>
            )}
          </div>
        )}

        {drawer === "whatsapp_qr" && (
          <div className="stack">
            <div className="subcard between">
              <div>
                <strong>{wa.connected ? `Connected${wa.me ? ` · ${wa.me.split(":")[0]}` : ""}` : wa.managed_running ? "Waiting for QR scan…" : "Sidecar stopped"}</strong>
                <div className="subtle">{wa.lastError ? wa.lastError : "WhatsApp → Settings → Linked Devices → Link a Device"}</div>
              </div>
              <span className={`pill ${wa.connected ? "ok" : wa.managed_running ? "warn" : ""}`}>
                {wa.connected ? "Connected" : wa.managed_running ? "QR Ready" : "Off"}
              </span>
            </div>
            <label className="row" style={{ fontSize: 13, cursor: "pointer" }}>
              <input type="checkbox" checked={Boolean(f.waAllowSelf ?? true)} onChange={(e) => set("waAllowSelf", e.target.checked)} style={{ width: "auto" }} />
              Allow messaging yourself ("Message Yourself" self-chat, with echo-loop guard)
            </label>
            <div className="row">
              <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("wa_start", () => api("/api/desk/channels/whatsapp/start", { method: "POST", body: JSON.stringify({ allow_self: Boolean(f.waAllowSelf ?? true), restart: Boolean(wa.managed_running && !wa.connected) }) }), "WhatsApp sidecar started — scan QR below.")}>
                {wa.managed_running ? "Refresh QR / Restart" : "Start & Show QR"}
              </button>
              {(wa.managed_running || wa.enabled) && (
                <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => run("wa_stop", () => api("/api/desk/channels/whatsapp/stop", { method: "POST", body: "{}" }), "Stopped WhatsApp sidecar.")}>Stop</button>
              )}
            </div>
            {wa.qrDataUrl && !wa.connected && (
              <div className="subcard" style={{ textAlign: "center" }}>
                <img src={wa.qrDataUrl} alt="WhatsApp QR" style={{ maxWidth: 230, borderRadius: 10, background: "#fff", padding: 8 }} />
                <div className="subtle" style={{ marginTop: 8 }}>Auto-refreshing live… once scanned, link your number via <strong>Link Channel</strong>.</div>
              </div>
            )}
            {wa.connected && (
              <div className="subcard stack">
                <div className="row">
                  <input style={{ flex: 1 }} placeholder="Phone (+15551234567) or JID" {...inp("ping_whatsapp_qr")} />
                  <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("p_whatsapp_qr", async () => { const r = await api<any>("/api/desk/channels/test", { method: "POST", body: JSON.stringify({ channel: "whatsapp_qr", to: val("ping_whatsapp_qr") }) }); onNotice(r.message || "Test ping sent via WhatsApp."); })}>Test Ping</button>
                </div>
                <button type="button" className="btn sm primary" onClick={() => { set("vChannel", "whatsapp_qr"); setDrawer("verify_link"); }}>Link Verified WhatsApp Chat →</button>
              </div>
            )}
          </div>
        )}

        {drawer === "email" && (
          <div className="stack">
            <div className="subcard between">
              <div>
                <strong>{emailCh.agent_email || "Dedicated Agent Email"}</strong>
                <div className="subtle">{emailCh.configured ? `${emailCh.provider} · ${emailCh.polling ? "live polling" : "webhook"}` : "Email Yori tasks, schedules, or questions and get threaded replies"}</div>
              </div>
              <span className={`pill ${emailCh.configured ? "ok" : ""}`}>{emailCh.configured ? "Active" : "Not set up"}</span>
            </div>
            {emailCh.agent_email && copyRow(emailCh.agent_email, "agent email address", true)}
            <form className="stack" onSubmit={(e) => {
              e.preventDefault();
              void run("em_save", async () => {
                await api("/api/desk/channels/email", {
                  method: "PUT",
                  body: JSON.stringify({
                    enabled: true,
                    provider: val("emProvider", "agentmail"),
                    agent_email: val("emAddr").trim(),
                    inbox_id: val("emInbox").trim(),
                    api_key: val("emKey").trim() || undefined,
                    webhook_secret: val("emSec").trim() || undefined,
                    poll: val("emProvider", "agentmail") === "agentmail" ? Boolean(f.emPoll ?? true) : false,
                  }),
                });
                set("emKey", ""); set("emSec", "");
              }, "Saved dedicated agent email live.");
            }}>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Email Provider</label>
                <select {...inp("emProvider", "agentmail")}>
                  <option value="agentmail">AgentMail (instant inbox + localhost polling, zero DNS)</option>
                  <option value="resend">Resend + Inbound Webhook (custom domain e.g. yori@yourdomain.com)</option>
                </select>
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Agent Email Address</label>
                <input placeholder={val("emProvider", "agentmail") === "agentmail" ? "yori@agentmail.to" : "yori@yourdomain.com"} {...inp("emAddr")} />
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Provider API Key {emailCh.has_api_key && <span className="pill ok">Saved</span>}</label>
                <input type="password" placeholder={emailCh.has_api_key ? "Leave blank to keep saved key" : "Paste AgentMail or Resend API key"} {...inp("emKey")} />
              </div>
              {val("emProvider", "agentmail") === "agentmail" ? (
                <>
                  <div className="field" style={{ marginBottom: 0 }}><label>Inbox ID (optional — defaults to email address)</label><input placeholder="Leave blank if same as email" {...inp("emInbox")} /></div>
                  <label className="row" style={{ fontSize: 13, cursor: "pointer" }}><input type="checkbox" checked={Boolean(f.emPoll ?? true)} onChange={(e) => set("emPoll", e.target.checked)} style={{ width: "auto" }} /> Poll inbox automatically every 6s (works on localhost)</label>
                </>
              ) : (
                <>
                  {copyRow(emailCh.webhook_url || `${publicUrl}/hooks/email`, "email webhook URL")}
                  <div className="field" style={{ marginBottom: 0 }}><label>Webhook Secret {emailCh.has_webhook_secret && <span className="pill ok">Saved</span>}</label><input type="password" placeholder="Header: x-yori-email-secret" {...inp("emSec")} /></div>
                </>
              )}
              <button type="submit" className="btn primary" disabled={busy !== null || !val("emAddr").trim()}>Save &amp; Activate Email</button>
            </form>
            {emailCh.configured && (
              <div className="subcard stack">
                <div className="row">
                  <input style={{ flex: 1 }} placeholder="Your personal email for test ping" {...inp("ping_email")} />
                  <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("p_email", async () => { const r = await api<any>("/api/desk/channels/test", { method: "POST", body: JSON.stringify({ channel: "email", to: val("ping_email") }) }); onNotice(r.message || "Test email sent."); })}>Test Email</button>
                </div>
                <button type="button" className="btn sm primary" onClick={() => { set("vChannel", "email"); set("vAcct", emailCh.agent_email || ""); setDrawer("verify_link"); }}>Verify Your Sender Email →</button>
              </div>
            )}
          </div>
        )}

        {drawer === "twilio_sms" && (
          <div className="stack">
            <div className="subcard between">
              <span>Status</span>
              <span className={`pill ${channels.twilio_sms?.configured ? "ok" : ""}`}>{channels.twilio_sms?.configured ? "Configured" : "Not configured"}</span>
            </div>
            <input placeholder="+15551234567" {...inp("ping_twilio_sms")} />
            <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("p_twilio_sms", async () => { const r = await api<any>("/api/desk/channels/test", { method: "POST", body: JSON.stringify({ channel: "twilio_sms", to: val("ping_twilio_sms") }) }); onNotice(r.message || "Test ping sent via SMS."); })}>Send Test Ping</button>
          </div>
        )}

        {drawer === "mac_bridge" && (
          <div className="stack">
            <p className="muted" style={{ marginTop: 0 }}>Relay macOS Messages.app to a remote Yori Hub (for local Mac, set <code>YORI_MAC_MESSAGES=1</code>).</p>
            <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("bridge", async () => { const r = await api<any>("/api/hub/bridge/token", { method: "POST" }); setBridgeToken(`YORI_HUB_URL=${r.hub_url} YORI_BRIDGE_TOKEN=${r.bridge_token} yori mac-bridge`); })}>Generate Bridge Command</button>
            {bridgeToken && copyRow(bridgeToken, "bridge command")}
          </div>
        )}

        {drawer === "gmail" && (
          <div className="stack">
            {allGmail.length > 0 && (
              <div className="subcard">
                <strong style={{ fontSize: 13 }}>Gmail Accounts</strong>
                {allGmail.map((a) => (
                  <div className="list-item stack" key={a.id} style={{ gap: 8 }}>
                    <div className="between">
                      <div><strong>{a.email || a.id}</strong> <span className={`pill ${a.connected ? "ok" : ""}`}>{a.connected ? "Connected" : "Not signed in"}</span></div>
                      <div className="row">
                        <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => run(`gm:${a.id}`, async () => {
                          const base = a.isPrimary ? "/api/desk/kageha/integrations/gmail" : `/api/desk/kageha/integrations/gmail/accounts/${a.id}`;
                          openOAuth(await api(`${base}/connect`, { method: "POST", body: JSON.stringify({ enable_send: Boolean(f.gmailSend) }) }), `${base}/sign-in`, "Gmail");
                        })}>{a.connected ? "Reconnect" : "Sign In"}</button>
                        {a.connected && <button type="button" className="btn danger sm" onClick={() => run(`gmd:${a.id}`, () => api(a.isPrimary ? "/api/desk/kageha/integrations/gmail" : `/api/desk/kageha/integrations/gmail/accounts/${a.id}`, { method: "DELETE", body: JSON.stringify({ expected_revision: a.revision || 0 }) }), `Disconnected ${a.email || a.id}.`)}>Disconnect</button>}
                      </div>
                    </div>
                    {a.connected && (
                      <div className="row">
                        <input style={{ flex: 1 }} placeholder="Label (e.g. personal)" value={f[`lbl_${a.id}`] ?? a.label ?? ""} onChange={(e) => set(`lbl_${a.id}`, e.target.value)} />
                        <button type="button" className="btn sm" onClick={() => run(`gml:${a.id}`, () => api(a.isPrimary ? "/api/desk/kageha/integrations/gmail/label" : `/api/desk/kageha/integrations/gmail/accounts/${a.id}/label`, { method: "PUT", body: JSON.stringify({ label: (f[`lbl_${a.id}`] ?? "").trim() }) }), "Updated Gmail label.")}>Save Label</button>
                      </div>
                    )}
                  </div>
                ))}
                <div className="between" style={{ marginTop: 10 }}>
                  <label className="row" style={{ fontSize: 12.5, cursor: "pointer" }}><input type="checkbox" checked={Boolean(f.gmailSend)} onChange={(e) => set("gmailSend", e.target.checked)} style={{ width: "auto" }} /> Include send scope</label>
                  <button type="button" className="btn sm" onClick={() => run("gm2", async () => { const r = await api<any>("/api/desk/kageha/integrations/gmail/accounts", { method: "POST", body: "{}" }); openOAuth(r, `/api/desk/kageha/integrations/gmail/accounts/${r.account}/sign-in`, "Gmail"); })}>+ Add Account</button>
                </div>
              </div>
            )}
            <div className="subcard stack">
              <div className="between">
                <strong style={{ fontSize: 13 }}>Google OAuth Client</strong>
                {defaultsAvail.gmail && <button type="button" className="btn sm" onClick={() => run("def_gm", () => api("/api/desk/integrations/gmail/apply-defaults", { method: "POST", body: "{}" }), "Applied Google OAuth defaults.")}>Use Defaults</button>}
              </div>
              {copyRow(`${integrationBase}/gmail/callback`, "Redirect URI")}
              <form className="stack" onSubmit={(e) => { e.preventDefault(); void run("gm_s", async () => { await api("/api/desk/kageha/integrations/gmail/setup", { method: "PUT", body: JSON.stringify({ client_id: val("gmCid").trim(), client_secret: val("gmSec").trim(), redirect_uri: `${integrationBase}/gmail/callback` }) }); set("gmSec", ""); }, "Saved Google OAuth setup."); }}>
                <input placeholder="Google Client ID" {...inp("gmCid")} />
                <input type="password" placeholder="Google Client Secret" {...inp("gmSec")} />
                <button type="submit" className="btn primary sm" disabled={busy !== null || !val("gmCid").trim()}>Save Google OAuth</button>
              </form>
            </div>
            <div className="subcard stack">
              <div className="between">
                <strong style={{ fontSize: 13 }}>Gmail Email-to-Assistant Pairing</strong>
                <span className={`pill ${emailCmd.state === "enabled" ? "ok" : emailCmd.state === "reconnect" ? "warn" : ""}`}>{emailCmd.state || "unconfigured"}</span>
              </div>
              {emailCmd.mailbox_email && emailCmd.owner_email && (
                <div className="subtle">Paired: <strong>{emailCmd.owner_email}</strong> → <strong>{emailCmd.mailbox_email}</strong>{emailCmd.held ? ` · ${emailCmd.held} held` : ""}</div>
              )}
              {emailCmd.error && <div className="subtle" style={{ color: "var(--warn)" }}>{emailCmd.error}</div>}
              {Array.isArray(emailCmd.accounts) && emailCmd.accounts.length >= 2 ? (
                <>
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label>Dedicated Agent Gmail (with send scope)</label>
                    <select {...inp("pairMailbox", emailCmd.mailbox || "")}>
                      <option value="">Choose agent mailbox…</option>
                      {emailCmd.accounts.map((a: any) => <option key={a.id} value={a.id}>{a.email}{a.send_enabled ? "" : " (needs send scope)"}</option>)}
                    </select>
                  </div>
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label>Your Owner Gmail</label>
                    <select {...inp("pairOwner", emailCmd.owner || "")}>
                      <option value="">Choose owner Gmail…</option>
                      {emailCmd.accounts.map((a: any) => <option key={a.id} value={a.id}>{a.email}</option>)}
                    </select>
                  </div>
                </>
              ) : (
                <p className="subtle" style={{ margin: 0 }}>Sign in to two Gmail accounts above (your personal Gmail + a dedicated agent Gmail with send scope) to enable native Gmail email commands.</p>
              )}
              <div className="row">
                {emailCmd.state !== "enabled" && (
                  <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => run("em_on", async () => {
                    if (val("pairMailbox").trim() && val("pairOwner").trim()) {
                      await api("/api/desk/kageha/email-commands", { method: "POST", body: JSON.stringify({ op: "configure", mailbox: val("pairMailbox").trim(), owner: val("pairOwner").trim() }) });
                    }
                    await api("/api/desk/kageha/email-commands", { method: "POST", body: JSON.stringify({ op: "enable" }) });
                  }, "Enabled Gmail email-to-assistant commands.")}>Enable Email Commands</button>
                )}
                {emailCmd.state === "enabled" && (
                  <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("em_off", () => api("/api/desk/kageha/email-commands", { method: "POST", body: JSON.stringify({ op: "pause" }) }), "Paused Gmail email commands.")}>Pause</button>
                )}
              </div>
            </div>
          </div>
        )}

        {drawer === "social" && (
          <div className="stack">
            {socialAccounts.length > 0 && (
              <div className="subcard">
                <strong style={{ fontSize: 13 }}>Connected Accounts</strong>
                {socialAccounts.map((a: any) => (
                  <div className="list-item between" key={a.key}>
                    <div><strong>{a.username || a.name || a.key}</strong><div className="subtle">{a.provider}</div></div>
                    <div className="row">
                      <button type="button" className="btn sm" onClick={() => run(`sc:${a.key}`, () => api(`/api/desk/kageha/integrations/social/accounts/${encodeURIComponent(a.key)}/check`, { method: "POST", body: "{}" }), `Verified ${a.key}.`)}>Check</button>
                      <button type="button" className="btn danger sm" onClick={() => run(`sd:${a.key}`, () => api(`/api/desk/kageha/integrations/social/accounts/${encodeURIComponent(a.key)}`, { method: "DELETE", body: JSON.stringify({ expected_revision: a.revision || "" }) }), `Disconnected ${a.key}.`)}>Disconnect</button>
                    </div>
                  </div>
                ))}
              </div>
            )}
            <div className="row">
              {(["instagram", "meta"] as const).map((p) => (
                <button key={p} type="button" className={`btn sm ${p === "instagram" ? "primary" : ""}`} onClick={() => run(`c_${p}`, async () => openOAuth(await api(`/api/desk/kageha/integrations/${p}/connect`, { method: "POST", body: "{}" }), `/api/desk/kageha/integrations/${p}/sign-in`, p))}>Connect {p === "instagram" ? "Instagram" : "Meta"}</button>
              ))}
            </div>
            <form className="subcard stack" onSubmit={(e) => { e.preventDefault(); void run("ig_s", async () => { await api("/api/desk/kageha/integrations/instagram/setup", { method: "PUT", body: JSON.stringify({ client_id: val("igClientId").trim(), client_secret: val("igSec").trim(), webhook_verify_token: val("igVerify").trim() || undefined, api_version: val("igVer", "v25.0"), redirect_uri: `${integrationBase}/instagram/callback`, features: f.igFeats }) }); set("igSec", ""); }, "Saved Instagram setup."); }}>
              <strong style={{ fontSize: 13 }}>Instagram App</strong>
              <input placeholder="Instagram App ID" {...inp("igClientId")} /><input type="password" placeholder="App Secret" {...inp("igSec")} /><input placeholder="Webhook Verify Token (optional)" {...inp("igVerify")} />
              <div className="check-grid">{IG_FEATURES.map((ft) => <label key={ft}><input type="checkbox" checked={(f.igFeats || []).includes(ft)} onChange={() => toggleIn("igFeats", ft)} />{ft}</label>)}</div>
              <button type="submit" className="btn sm primary" disabled={busy !== null || !val("igClientId").trim()}>Save Instagram Setup</button>
            </form>
            <form className="subcard stack" onSubmit={(e) => { e.preventDefault(); void run("meta_s", async () => { await api("/api/desk/kageha/integrations/meta/setup", { method: "PUT", body: JSON.stringify({ client_id: val("metaClientId").trim(), client_secret: val("metaSec").trim(), config_id: val("metaConfigId").trim(), webhook_verify_token: val("metaVerify").trim() || undefined, api_version: "v25.0", redirect_uri: `${integrationBase}/meta/callback` }) }); set("metaSec", ""); }, "Saved Meta setup."); }}>
              <strong style={{ fontSize: 13 }}>Meta / Facebook App</strong>
              <input placeholder="Meta App ID" {...inp("metaClientId")} /><input type="password" placeholder="App Secret" {...inp("metaSec")} /><input placeholder="Login Config ID" {...inp("metaConfigId")} /><input placeholder="Webhook Verify Token (optional)" {...inp("metaVerify")} />
              <button type="submit" className="btn sm" disabled={busy !== null || !val("metaClientId").trim()}>Save Meta Setup</button>
            </form>
          </div>
        )}

        {drawer === "shopify" && (
          <div className="stack">
            {Array.isArray(shopify.stores) && shopify.stores.length > 0 && (
              <div className="subcard">
                <strong style={{ fontSize: 13 }}>Connected Stores</strong>
                {shopify.stores.map((st: any) => (
                  <div className="list-item between" key={st.shop}>
                    <strong>{st.shop}</strong>
                    <div className="row">
                      <button type="button" className="btn sm" onClick={() => run(`shc:${st.shop}`, () => api(`/api/desk/kageha/integrations/shopify/stores/${encodeURIComponent(st.shop)}/check`, { method: "POST", body: "{}" }), `Verified ${st.shop}.`)}>Check</button>
                      <button type="button" className="btn danger sm" onClick={() => run(`shd:${st.shop}`, () => api(`/api/desk/kageha/integrations/shopify/stores/${encodeURIComponent(st.shop)}`, { method: "DELETE", body: JSON.stringify({ expected_revision: st.revision || "" }) }), `Disconnected ${st.shop}.`)}>Disconnect</button>
                    </div>
                  </div>
                ))}
              </div>
            )}
            <form className="subcard row" onSubmit={(e) => { e.preventDefault(); if (!val("shopDomain").trim()) return; void run("sh_c", async () => { const r = await api<any>("/api/desk/kageha/integrations/shopify/connect", { method: "POST", body: JSON.stringify({ shop: val("shopDomain").trim() }) }); if (r.connected) set("shopDomain", ""); openOAuth(r, "/api/desk/kageha/integrations/shopify/sign-in", val("shopDomain").trim()); }); }}>
              <input style={{ flex: 1 }} placeholder="your-store.myshopify.com" {...inp("shopDomain")} />
              <button type="submit" className="btn primary sm" disabled={busy !== null || !val("shopDomain").trim()}>Connect</button>
            </form>
            <form className="subcard stack" onSubmit={(e) => { e.preventDefault(); void run("sh_s", async () => { await api("/api/desk/kageha/integrations/shopify/setup", { method: "PUT", body: JSON.stringify({ client_id: val("shopClientId").trim(), client_secret: val("shopSec").trim(), api_version: val("shopVer", "2026-07"), mode: val("shopMode", "oauth"), scopes: f.shopScopes, redirect_uri: `${integrationBase}/shopify/callback` }) }); set("shopSec", ""); }, "Saved Shopify setup."); }}>
              <strong style={{ fontSize: 13 }}>Shopify App</strong>
              <input placeholder="Client ID" {...inp("shopClientId")} /><input type="password" placeholder="Client Secret" {...inp("shopSec")} />
              <div className="row"><select style={{ flex: 1 }} {...inp("shopMode", "oauth")}><option value="oauth">OAuth App</option><option value="client_credentials">Client Credentials</option></select><input style={{ width: 110 }} {...inp("shopVer", "2026-07")} /></div>
              <div className="check-grid">{SHOP_SCOPES.map((sc) => <label key={sc}><input type="checkbox" checked={(f.shopScopes || []).includes(sc)} onChange={() => toggleIn("shopScopes", sc)} />{sc}</label>)}</div>
              <button type="submit" className="btn sm primary" disabled={busy !== null || !val("shopClientId").trim()}>Save Shopify Setup</button>
            </form>
          </div>
        )}

        {activeOther && (
          <div className="stack">
            <p className="muted" style={{ marginTop: 0 }}>{activeOther.note}</p>
            {copyRow(`${integrationBase}/${activeOther.id}/callback`, "Callback URL")}
            {activeOther.token && <input type="password" placeholder="Personal Access Token (ghp_...)" {...inp(`tok_${activeOther.id}`)} />}
            <div className="row">
              <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run(`conn:${activeOther.id}`, async () => {
                const tok = val(`tok_${activeOther.id}`).trim();
                openOAuth(await api(`/api/desk/kageha/integrations/${activeOther.id}/connect`, { method: "POST", body: JSON.stringify(tok ? { token: tok } : {}) }), `/api/desk/kageha/integrations/${activeOther.id}/sign-in`, activeOther.label);
              })}><Check size={14} /> Connect {activeOther.label}</button>
              <a className="btn sm" href={activeOther.consoleUrl} target="_blank" rel="noreferrer">Developer Console</a>
            </div>
            <div className="subcard stack">
              <strong style={{ fontSize: 13 }}>Custom OAuth Credentials (optional)</strong>
              <input placeholder="Client ID" {...inp(`cid_${activeOther.id}`)} />
              <input type="password" placeholder="Client Secret" {...inp(`csec_${activeOther.id}`)} />
              <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`set:${activeOther.id}`, async () => {
                const body: Record<string, unknown> = { client_id: val(`cid_${activeOther.id}`).trim(), client_secret: val(`csec_${activeOther.id}`).trim(), redirect_uri: `${integrationBase}/${activeOther.id}/callback` };
                if (activeOther.id === "twitter") body.expected_revision = (await api<any>("/api/desk/kageha/integrations/twitter/setup").catch(() => ({ revision: 0 }))).revision || 0;
                await api(`/api/desk/kageha/integrations/${activeOther.id}/setup`, { method: "PUT", body: JSON.stringify(body) });
                set(`csec_${activeOther.id}`, "");
              }, `Saved ${activeOther.label} credentials.`)}>Save OAuth Credentials</button>
            </div>
          </div>
        )}

        {drawer === "mcp" && (
          <form className="stack" onSubmit={(e) => {
            e.preventDefault();
            void run("mcp_add", async () => {
              if (val("mcpJson").trim()) {
                await api("/api/desk/kageha/mcp", { method: "POST", body: JSON.stringify({ json: val("mcpJson").trim() }) });
                set("mcpJson", "");
              } else {
                const payload: Record<string, unknown> = { name: val("mcpName").trim(), transport: val("mcpTransport", "http"), enabled: true };
                if (payload.transport === "http") payload.url = val("mcpUrl").trim();
                else { payload.command = val("mcpCmd").trim(); payload.args = val("mcpArgs").split(" ").map((s: string) => s.trim()).filter(Boolean); }
                await api("/api/desk/kageha/mcp", { method: "POST", body: JSON.stringify(payload) });
                set("mcpName", ""); set("mcpUrl", ""); set("mcpCmd", ""); set("mcpArgs", "");
              }
              setDrawer(null);
            }, "Saved MCP server.");
          }}>
            <input placeholder="Server name (e.g. notion)" {...inp("mcpName")} />
            <select {...inp("mcpTransport", "http")}><option value="http">HTTP / Streamable</option><option value="stdio">Local Stdio Command</option></select>
            {val("mcpTransport", "http") === "http" ? <input placeholder="https://..." {...inp("mcpUrl")} /> : (
              <><input placeholder="Command (e.g. python3 / npx)" {...inp("mcpCmd")} /><input placeholder="Arguments" {...inp("mcpArgs")} /></>
            )}
            <textarea placeholder='Or paste {"mcpServers": {...}} JSON' {...inp("mcpJson")} />
            <button type="submit" className="btn primary" disabled={busy !== null}><CheckCircle2 size={14} /> Save MCP Server</button>
          </form>
        )}

        {drawer?.startsWith("mcp_keys:") && (() => {
          const target = drawer.slice(9);
          return (
            <form className="stack" onSubmit={(e) => {
              e.preventDefault();
              if (!val("mcpKeyName").trim() || !val("mcpKeyVal").trim()) return;
              void run("mcp_k", async () => {
                await api("/api/desk/kageha/mcp", { method: "POST", body: JSON.stringify({ name: target, env: { [val("mcpKeyName").trim()]: val("mcpKeyVal").trim() }, enabled: true }) });
                set("mcpKeyName", ""); set("mcpKeyVal", ""); setDrawer(null);
              }, `Saved encrypted secret for ${target} and activated MCP server.`);
            }}>
              <p className="muted" style={{ marginTop: 0 }}>Enter an API key or env variable for <code>{target}</code>. Encrypted into Kageha's <code>vault.key</code> store and never echoed in chat.</p>
              <div className="field" style={{ marginBottom: 0 }}><label htmlFor="mcp-env-key">Environment Variable Name</label><input id="mcp-env-key" placeholder="e.g. LINEAR_API_KEY or NOTION_TOKEN" autoComplete="off" {...inp("mcpKeyName")} /></div>
              <div className="field" style={{ marginBottom: 0 }}><label htmlFor="mcp-env-val">Secret Value</label><input id="mcp-env-val" type="password" placeholder="Paste secret key…" autoComplete="off" {...inp("mcpKeyVal")} /></div>
              <button type="submit" className="btn primary" disabled={busy !== null || !val("mcpKeyName").trim() || !val("mcpKeyVal").trim()}>
                <KeyRound size={14} /> {busy === "mcp_k" ? "Saving & Connecting…" : "Save Secret & Activate"}
              </button>
            </form>
          );
        })()}
      </Drawer>
    </div>
  );
}
