import React, { useEffect, useState } from "react";
import {
  Activity, Calendar, Check, CheckCircle2, Copy, Eye, Globe, HardDrive, Instagram,
  KeyRound, Link2, Mail, MessageCircle, MessageSquare, Phone, PhoneCall, PhoneOff,
  Plus, Send, Server, ShieldCheck, ShoppingBag, Smartphone, Star, Trash2, Unlink,
} from "lucide-react";
import { api, apiSend, channelLabel, copyText, useFields, useRun, VerifiedChannelLink } from "../api";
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

const kagehaInt = <T = any>(path: string, method: "POST" | "PUT" | "DELETE" = "POST", body?: unknown) =>
  apiSend<T>(`/api/desk/kageha/integrations/${path}`, method, body);
const submit = (fn: () => void) => (e: React.FormEvent) => { e.preventDefault(); fn(); };

export function ConnectionsView({
  mode, subTab, onSubTabChange, externalDrawer, onClearExternalDrawer, links,
  preferredLinkId, monitors, channels, integrations, publicUrl, kagehaReachable,
  onUpdated, onNotice, onError,
}: Props) {
  const [drawer, setDrawer] = useState<string | null>(null);
  const { busy, run } = useRun(onNotice, onError, onUpdated);
  const { f, setF, val, set, inp } = useFields({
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

  const toggleIn = (k: string, item: string) => {
    const cur: string[] = f[k] || [];
    set(k, cur.includes(item) ? (cur.length > 1 ? cur.filter((x) => x !== item) : cur) : [...cur, item]);
  };

  const copyRow = (text: string, label: string, strong = false) => (
    <div className="copybox">
      {strong ? <strong style={{ fontSize: 14 }}>{text}</strong> : <span>{text}</span>}
      <button type="button" className="btn sm" onClick={() => copyText(text, label, onNotice)}><Copy size={13} /> Copy</button>
    </div>
  );
  const field = (label: React.ReactNode, child: React.ReactNode, id?: string) => (
    <div className="field"><label htmlFor={id}>{label}</label>{child}</div>
  );
  const secretField = (label: string, key: string, saved: boolean, placeholder: string) =>
    field(<>{label} {saved && <span className="pill ok">Saved</span>}</>, <input type="password" placeholder={saved ? "Leave blank to keep saved" : placeholder} {...inp(key)} />);
  const checkRow = (key: string, label: string, def = true, fontSize = 13) => (
    <label className="row" style={{ fontSize, cursor: "pointer" }}>
      <input type="checkbox" checked={Boolean(f[key] ?? def)} onChange={(e) => set(key, e.target.checked)} style={{ width: "auto" }} />
      {label}
    </label>
  );
  const statusBox = (title: React.ReactNode, sub: React.ReactNode, pill: string, tone = "") => (
    <div className="subcard between"><div><strong>{title}</strong><div className="subtle">{sub}</div></div><span className={`pill ${tone}`}>{pill}</span></div>
  );
  const testPing = (channel: string, placeholder: string, defaultMsg: string, btnLabel = "Test Ping") => (
    <div className="subcard row">
      <input style={{ flex: 1 }} placeholder={placeholder} {...inp(`ping_${channel}`)} />
      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`p_${channel}`, async () => {
        const r = await apiSend<any>("/api/desk/channels/test", "POST", { channel, to: val(`ping_${channel}`) });
        onNotice(r.message || defaultMsg);
      })}>{btnLabel}</button>
    </div>
  );
  const connectedList = (title: string, items: any[], keyFn: (x: any) => string, nameFn: (x: any) => string, subFn: ((x: any) => string) | null, checkPath: ((x: any) => string) | null, delPath: ((x: any) => string) | null) =>
    items.length > 0 && (
      <div className="subcard">
        <strong style={{ fontSize: 13 }}>{title}</strong>
        {items.map((x) => {
          const k = keyFn(x);
          return (
            <div className="list-item between" key={k}>
              <div><strong>{nameFn(x)}</strong>{subFn && <div className="subtle">{subFn(x)}</div>}</div>
              {(checkPath || delPath) && (
                <div className="row">
                  {checkPath && <button type="button" className="btn sm" onClick={() => run(`chk:${k}`, () => kagehaInt(checkPath(x)), `Verified ${k}.`)}>Check</button>}
                  {delPath && <button type="button" className="btn danger sm" onClick={() => run(`del:${k}`, () => kagehaInt(delPath(x), "DELETE", { expected_revision: x.revision || "" }), `Disconnected ${k}.`)}>Disconnect</button>}
                </div>
              )}
            </div>
          );
        })}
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
    if (externalDrawer) { setDrawer(externalDrawer); onClearExternalDrawer?.(); }
  }, [externalDrawer, onClearExternalDrawer]);

  useEffect(() => {
    setF((p) => ({
      ...p, publicUrl,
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

  // Keep live delegated voice call card synchronized with carrier joins, incoming offers, and termination.
  useEffect(() => {
    if (subTab !== "monitoring" || !kagehaReachable) return;
    let alive = true;
    const syncCalls = () => {
      api<{ calls?: any[] }>("/api/desk/kageha/voice/calls")
        .then((res) => {
          if (!alive) return;
          const calls = Array.isArray(res?.calls) ? res.calls : [];
          const live = calls.find((c) => !["terminated", "disconnected"].includes(String(c?.call_status || "")));
          setActiveCall((prev: any) => {
            if (live) return live;
            if (prev?.id) {
              const updated = calls.find((c) => c.id === prev.id);
              return updated || null;
            }
            return null;
          });
        })
        .catch(() => {});
    };
    syncCalls();
    const id = window.setInterval(syncCalls, 2500);
    return () => { alive = false; window.clearInterval(id); };
  }, [subTab, kagehaReachable]);

  function openOAuth(res: any, signInPath: string, label: string) {
    if (res.connected) return onNotice(`Connected ${label}.`);
    const url = res.sign_in_attempt ? `${signInPath}?attempt=${res.sign_in_attempt}` : res.authorization_url;
    if (url) window.open(url, "_blank", "noopener,noreferrer");
    if (res.sign_in_attempt) onNotice(`Opened ${label} sign-in in a new tab.`);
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
  const prov = (id: string) => integrations.providers?.[id] || {};

  const channelTiles = [
    { id: "linq", name: "iMessage (Linq)", desc: linq.from_number ? `From ${linq.from_number}` : "Native iMessage webhook & allowlist", ready: Boolean(linq.configured), foot: pendingSenders.length > 0 ? <span className="pill warn">{pendingSenders.length} pending sender</span> : undefined, icon: <MessageCircle size={18} /> },
    { id: "telegram", name: "Telegram", desc: tg.bot_username ? `@${tg.bot_username} · ${tg.polling ? "live polling" : "webhook"}` : "Private bot chat & instant commands", ready: Boolean(tg.configured || tg.connected), icon: <Send size={18} /> },
    { id: "twilio_sms", name: "SMS & Voice (Twilio)", desc: "Programmable SMS & delegated voice", ready: Boolean(channels.twilio_sms?.configured || channels.twilio_sms?.connected), icon: <Phone size={18} /> },
    { id: "whatsapp_qr", name: "WhatsApp", desc: wa.connected ? `Connected${wa.me ? ` (${wa.me.split(":")[0]})` : ""}` : "Linked-device QR bridge (no tunnel needed)", ready: Boolean(wa.connected || wa.configured), icon: <MessageSquare size={18} /> },
    { id: "email", name: "Agent Email", desc: emailCh.agent_email || "Email Yori to execute tasks & schedules", ready: Boolean(emailCh.configured), icon: <Mail size={18} /> },
    { id: "mac_bridge", name: "Mac Messages Bridge", desc: "Relay Messages.app from macOS", ready: Boolean(channels.mac_imessage?.local_enabled || channels.mac_imessage?.configured), icon: <Smartphone size={18} /> },
  ].map((t) => ({ ...t, badge: t.ready ? "Configured" : "Not set up", foot: t.foot || <span className="subtle">{t.ready ? "Ready" : "Optional"}</span>, btn: "Configure" }));

  const appTiles = [
    { id: "gmail", name: "Gmail", ready: connectedGmail.length > 0, desc: connectedGmail.length ? connectedGmail.map((a) => a.email).join(", ") : "Read, draft & send email via OAuth", icon: <Mail size={18} /> },
    { id: "google-calendar", name: "Google Calendar", ready: Boolean(prov("google-calendar").connected), desc: prov("google-calendar").email || "Availability & event sync", icon: <Calendar size={18} /> },
    { id: "google-drive", name: "Google Drive", ready: Boolean(prov("google-drive").connected), desc: prov("google-drive").email || "Search & reference cloud docs", icon: <HardDrive size={18} /> },
    { id: "social", name: "Instagram & Meta", ready: socialAccounts.length > 0, desc: socialAccounts.length ? `${socialAccounts.length} account(s) linked` : "Comments, DMs, publishing & insights", icon: <Instagram size={18} /> },
    { id: "shopify", name: "Shopify", ready: Boolean(shopify.stores?.length), desc: shopify.stores?.length ? shopify.stores.map((s: any) => s.shop).join(", ") : "Products, inventory & orders", icon: <ShoppingBag size={18} /> },
    { id: "github", name: "GitHub", ready: Boolean(prov("github").connected), desc: prov("github").email || prov("github").handle || "Repos, issues & PRs (OAuth or PAT)", icon: <Link2 size={18} /> },
    { id: "linkedin", name: "LinkedIn", ready: Boolean(prov("linkedin").connected), desc: prov("linkedin").email || "Profile & publishing via OAuth", icon: <Globe size={18} /> },
    { id: "twitter", name: "X (Twitter)", ready: Boolean(prov("twitter").connected), desc: prov("twitter").handle || "Timeline & posting via OAuth 2.0", icon: <Globe size={18} /> },
  ].map((t) => ({ ...t, badge: t.ready ? "Connected" : "Available", foot: <span className="subtle">Kageha vault</span>, btn: t.ready ? "Manage" : "Connect" }));

  const renderTiles = (tiles: typeof channelTiles) => (
    <div className="grid-2">
      {tiles.map((t) => (
        <div className="service-tile" key={t.id}>
          <div className="service-tile-top">
            <div className="row" style={{ gap: 12, alignItems: "flex-start", minWidth: 0 }}>
              <div className={`service-icon ${t.ready ? "connected" : ""}`}>{t.icon}</div>
              <div style={{ minWidth: 0 }}><div className="service-name">{t.name}</div><div className="service-meta">{t.desc}</div></div>
            </div>
            <span className={`pill ${t.ready ? "ok" : ""}`}>{t.badge}</span>
          </div>
          <div className="between">{t.foot}<button type="button" className="btn sm" onClick={() => setDrawer(t.id)}>{t.btn}</button></div>
        </div>
      ))}
    </div>
  );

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
            <button type="button" className="btn sm" onClick={() => setDrawer("tunnel")}><Globe size={14} /> {isHttps ? "HTTPS Ready" : "Localhost Only"}</button>
            <button type="button" className="btn primary sm" onClick={() => setDrawer("verify_link")}><Plus size={14} /> Link Channel</button>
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
            <div className="card">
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
                      {!isPref && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`pref:${l.id}`, () => apiSend("/api/desk/preferences", "PUT", { preferred_link_id: l.id }), "Updated preferred channel.")}>Set Preferred</button>}
                      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`ping:${l.id}`, async () => {
                        const res = await apiSend<any>(`/api/desk/links/${encodeURIComponent(l.id)}/test-ping`, "POST");
                        setPingResult((p) => ({ ...p, [l.id]: res }));
                        res.ok ? onNotice(`Test ping ${res.delivery_state}${res.provider_receipt ? ` (${res.provider_receipt})` : ""}.`) : onError(`Test ping ${res.delivery_state}${res.suppression_reason ? ` (${res.suppression_reason})` : ""}.`);
                      })}>
                        {busy === `ping:${l.id}` ? "Sending…" : "Test Ping"}
                      </button>
                      <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => {
                        if (window.confirm("Unlink this channel now? Queued sends for it will be held immediately.")) {
                          void run(`rev:${l.id}`, () => apiSend(`/api/desk/links/${encodeURIComponent(l.id)}/revoke`, "POST"), "Channel unlinked and queued sends held.");
                        }
                      }}><Unlink size={13} /> Unlink</button>
                    </div>
                  </div>
                );
              })}
            </div>
            {renderTiles(channelTiles)}
          </div>
        )}

        {subTab === "apps" && (
          <div className="stack" style={{ gap: 18 }}>
            {!kagehaReachable ? (
              <div className="card"><p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime to manage OAuth accounts and MCP servers.</p></div>
            ) : (
              <>
                {renderTiles(appTiles)}
                <div className="card">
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
                          <strong>{s.name}</strong><span className="pill">{s.transport || "http"}</span>
                          {s.enabled !== false && <span className="pill ok">Enabled</span>}
                        </div>
                        <div className="subtle mono" style={{ marginTop: 2 }}>{s.url || [s.command, ...(s.args || [])].join(" ")}</div>
                      </div>
                      <div className="row" style={{ gap: 6 }}>
                        <button type="button" className="btn sm" onClick={() => { set("mcpKeyName", ""); set("mcpKeyVal", ""); setDrawer(`mcp_keys:${s.name}`); }}><KeyRound size={13} /> Keys</button>
                        <button type="button" className="btn ghost icon-only" title="Remove MCP server" disabled={busy !== null} onClick={() => run(`mcp_del:${s.name}`, () => apiSend(`/api/desk/kageha/mcp/${encodeURIComponent(s.name)}`, "DELETE"), `Removed MCP server ${s.name}.`)}><Trash2 size={14} /></button>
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
            <div className="card">
              <div className="card-header"><h2 className="card-title"><Eye size={16} style={{ color: "var(--accent)" }} /> Background Monitoring (Explicit Opt-In)</h2></div>
              <p className="card-desc">Toggle Email or Calendar monitoring explicitly below; disabling immediately cancels queued checks.</p>
              {!kagehaReachable ? <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime.</p> : [
                { kind: "email" as const, title: "Email Watch", desc: "Watch replies for open follow-ups; silent when nothing needs you.", key: "monEmail", cadKey: "cadEmail", active: emailMon },
                { kind: "calendar" as const, title: "Calendar Watch", desc: "Watch schedule changes for commitments and availability.", key: "monCal", cadKey: "cadCal", active: calMon },
              ].map((m) => {
                const fmtTs = (sec?: number | null) => sec ? new Date(sec * 1000).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }) : null;
                const [lastChecked, nextCheck] = [fmtTs(m.active?.last_checked_at), fmtTs(m.active?.next_check_at)];
                const cadenceMin = Math.round((m.active?.cadence_secs || Number(val(m.cadKey, "300"))) / 60);
                return (
                  <div className="list-item" key={m.kind}>
                    <div className="between">
                      <div style={{ flex: 1, minWidth: 220 }}>
                        <div className="row" style={{ gap: 8 }}>
                          <strong>{m.title}</strong>
                          <span className={`pill ${!m.active ? "" : m.active.last_error ? "warn" : "ok"}`}>{!m.active ? "Off" : `${m.active.last_error ? "Error" : "Active"} (${m.active.account_id})`}</span>
                          {m.active && <span className="pill tabular">Every {cadenceMin}m</span>}
                        </div>
                        <div className="subtle" style={{ marginTop: 2 }}>{m.desc}</div>
                        {m.active && <div className="subtle tabular" style={{ marginTop: 4 }}>Last check: {lastChecked ? `${lastChecked}${m.active.last_result ? ` (${m.active.last_result})` : ""}` : "Waiting for first check"}{nextCheck ? ` · Next: ${nextCheck}` : ""}</div>}
                        {m.active?.last_error && <div className="subtle" role="alert" style={{ marginTop: 4, color: "var(--danger)" }}>Last error: {m.active.last_error}</div>}
                      </div>
                      <div className="row">
                        {!m.active ? (
                          <>
                            <input style={{ width: 120 }} aria-label={`${m.title} account`} placeholder="primary" {...inp(m.key, "primary")} />
                            <select aria-label={`${m.title} cadence`} style={{ width: 92 }} {...inp(m.cadKey, "300")}>
                              <option value="300">5 min</option><option value="900">15 min</option><option value="1800">30 min</option><option value="3600">60 min</option>
                            </select>
                          </>
                        ) : (
                          <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`mon_now:${m.kind}`, async () => {
                            await apiSend("/api/desk/kageha/monitoring", "POST", { source_kind: m.kind, account_id: m.active.account_id, enabled: true, cadence_secs: m.active.cadence_secs || 300, run_now: true });
                            onNotice(`Checked ${m.kind} watch for ${m.active.account_id}.`);
                          })}>Check Now</button>
                        )}
                        <button type="button" role="switch" aria-checked={Boolean(m.active)} aria-label={`Toggle ${m.title}`} className={`switch ${m.active ? "on" : ""}`} disabled={busy !== null} onClick={() => run(`mon:${m.kind}`, async () => {
                          const acct = (m.active ? m.active.account_id : val(m.key, "primary")).trim() || "primary";
                          const cad = Number(val(m.cadKey, String(m.active?.cadence_secs || 300))) || 300;
                          const res = await apiSend<any>("/api/desk/kageha/monitoring", "POST", { source_kind: m.kind, account_id: acct, enabled: !m.active, cadence_secs: cad });
                          onNotice(!m.active ? `Enabled ${m.kind} watch (${acct}, every ${Math.round(cad / 60)}m).` : `Disabled ${m.kind} watch (${res.cancelled_wakeups || 0} wakeup(s) cancelled).`);
                        })}><span className="switch-knob" /></button>
                      </div>
                    </div>
                  </div>
                );
              })}
            </div>

            <div className="card">
              <div className="card-header">
                <h2 className="card-title"><PhoneCall size={16} style={{ color: "var(--accent)" }} /> Delegated Voice Calls</h2>
                <span className={`pill ${channels.twilio_sms?.configured ? "ok" : ""}`}>{channels.twilio_sms?.configured ? "Twilio Ready" : "Configure Twilio"}</span>
              </div>
              <p className="card-desc">Place delegated calls with automatic private-fact guards, spending holds, and instant owner takeover.</p>
              {activeCall && (
                <div className="subcard stack" style={{ borderColor: "var(--accent)", marginBottom: 14, gap: 10 }}>
                  <div className="between">
                    <div className="row" style={{ flexWrap: "wrap", gap: 6 }}>
                      <Activity size={15} style={{ color: "var(--accent)" }} />
                      <strong>Active: {activeCall.counterparty || activeCall.destination}</strong>
                      <span className="pill accent">Call: {activeCall.call_status || activeCall.state || "active"}</span>
                      <span className="pill">Agreement: {activeCall.agreement_status || "none"}</span>
                      <span className={`pill ${activeCall.external_action_status === "completed" ? "ok" : ""}`}>
                        Action: {activeCall.external_action_status || "none"}{activeCall.external_receipt ? ` (${activeCall.external_receipt})` : ""}
                      </span>
                    </div>
                    <span className="subtle mono">{activeCall.id}</span>
                  </div>
                  {activeCall.pending_offer && (
                    <div className="subcard between" style={{ borderColor: "var(--warn)", gap: 10 }}>
                      <div style={{ fontSize: 12.5 }}>
                        <strong>Pending Offer: ${(activeCall.pending_offer.amount_cents / 100).toFixed(2)} {activeCall.pending_offer.currency}</strong>
                        {activeCall.pending_offer.description ? ` — ${activeCall.pending_offer.description}` : ""}
                        <div className="subtle mono" style={{ fontSize: 11 }}>Terms: {activeCall.pending_offer.terms_digest}</div>
                      </div>
                      <div className="row">
                        <button type="button" className="btn primary sm" disabled={busy !== null} onClick={() => run("v_off_ok", async () => {
                          const res = await apiSend<any>(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/offers/${encodeURIComponent(activeCall.pending_offer.id)}/decide`, "POST", { approved: true, terms_digest: activeCall.pending_offer.terms_digest });
                          if (res.call) setActiveCall(res.call);
                          onNotice("Approved verbal offer terms.");
                        })}>Approve</button>
                        <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("v_off_no", async () => {
                          const res = await apiSend<any>(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/offers/${encodeURIComponent(activeCall.pending_offer.id)}/decide`, "POST", { approved: false, terms_digest: activeCall.pending_offer.terms_digest });
                          if (res.call) setActiveCall(res.call);
                          onNotice("Declined offer terms.");
                        })}>Decline</button>
                      </div>
                    </div>
                  )}
                  <div className="row">
                    <input style={{ flex: 1, minWidth: 170 }} placeholder="Your verified phone (+1...) to bridge live" {...inp("voiceOwner")} />
                    <button type="button" className="btn primary sm" disabled={busy !== null} onClick={() => run("v_take", async () => {
                      const res = await apiSend<any>(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/takeover`, "POST", { owner_phone: val("voiceOwner").trim() || undefined });
                      if (res.call) setActiveCall(res.call);
                      if (res.transfer_error) onError(`Takeover transfer failed: ${res.transfer_error}`);
                      else if (res.takeover_completed) onNotice("Owner takeover active — Yori is silenced.");
                      else onNotice("Takeover requested — Yori silenced while awaiting carrier join.");
                    })}>Take Over</button>
                    {activeCall.yori_silenced && (
                      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("v_ret", async () => {
                        const res = await apiSend<any>(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/return-control`, "POST");
                        if (res.call) setActiveCall(res.call);
                        onNotice("Returned speaking control to Yori.");
                      })}>Return Control</button>
                    )}
                    <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => run("v_hang", async () => {
                      await apiSend(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/hangup`, "POST");
                      setActiveCall(null);
                    }, "Call ended.")}><PhoneOff size={14} /> Hang Up</button>
                  </div>
                </div>
              )}
              <form className="stack" onSubmit={(e) => {
                e.preventDefault();
                if (!val("voiceDest").trim() || !val("voicePurpose").trim()) return;
                void run("v_start", async () => {
                  const rawCap = val("voiceCap").trim();
                  const cap = rawCap !== "" ? Math.round(Number(rawCap) * 100) : undefined;
                  const res = await apiSend<any>("/api/desk/voice/calls", "POST", { destination: val("voiceDest").trim(), counterparty: val("voiceParty").trim() || val("voiceDest").trim(), purpose: val("voicePurpose").trim(), ...(cap !== undefined && !Number.isNaN(cap) ? { spending_ceiling_cents: cap, currency: "USD" } : {}) });
                  setActiveCall(res.call || res);
                  onNotice(res.dialed ? `Dialing ${val("voiceDest").trim()} via Twilio Voice.` : "Created delegated call session.");
                });
              }}>
                <div className="grid-2">
                  {field("Destination Phone", <input placeholder="+15551234567" {...inp("voiceDest")} />)}
                  {field("Counterparty Name", <input placeholder="Harbor Dental / Front Desk" {...inp("voiceParty")} />)}
                </div>
                <div className="grid-2">
                  {field("Call Objective", <input placeholder="Confirm Thursday 2 PM appointment" {...inp("voicePurpose")} />)}
                  {field("Spending Cap (USD, optional)", <input type="number" min={0} placeholder="e.g. 30" {...inp("voiceCap")} />)}
                </div>
                <div><button type="submit" className="btn primary" disabled={busy !== null || !val("voiceDest").trim() || !val("voicePurpose").trim()}><PhoneCall size={14} /> Start Delegated Call</button></div>
              </form>
            </div>

            <div className="card between">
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
                const res = await apiSend<any>("/api/desk/links/challenge", "POST", { channel_id: val("vChannel", "linq"), provider_account: val("vAcct").trim(), peer_id: val("vPeer").trim(), conversation_kind: "private" });
                setChallenge(res);
                onNotice(res.instruction);
              });
            }}>
              {field("Channel", (
                <select {...inp("vChannel", "linq")}>
                  <option value="linq">iMessage (Linq)</option><option value="telegram">Telegram</option>
                  <option value="whatsapp_qr">WhatsApp</option><option value="email">Email (Dedicated Agent Address)</option>
                  <option value="twilio_sms">SMS (Twilio)</option><option value="mac_imessage">Mac Messages Bridge</option>
                </select>
              ))}
              {field("Phone Number or Chat ID", <input placeholder="+15551234567" {...inp("vPeer")} />)}
              {field("Bot / Number Account (optional)", <input placeholder="Leave blank to match automatically" {...inp("vAcct")} />)}
              <button type="submit" className="btn primary" disabled={busy !== null}>Generate Verification Code</button>
            </form>
            {challenge && (
              <div className="subcard stack" style={{ borderColor: "var(--accent)", gap: 8 }}>
                {challenge.deep_link && <a className="btn primary" href={challenge.deep_link} target="_blank" rel="noreferrer" style={{ justifyContent: "center" }}><Send size={14} /> Open in Telegram (1-Tap Verify)</a>}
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
                    <button type="button" className="btn danger" disabled={busy !== null} onClick={() => run("t_stop", async () => { setTunnel((await apiSend<any>("/api/desk/tunnel/stop", "POST")).tunnel); }, "Stopped HTTPS tunnel.")}>Stop Tunnel</button>
                  ) : (
                    <>
                      {tunnel?.available?.tailscale && <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("t_ts", async () => { const r = await apiSend<any>("/api/desk/tunnel/start", "POST", { provider: "tailscale_funnel" }); setTunnel(r.tunnel); onNotice(`Tunnel active: ${r.url}`); })}>Tailscale Funnel</button>}
                      {tunnel?.available?.cloudflared && <button type="button" className="btn" disabled={busy !== null} onClick={() => run("t_cf", async () => { const r = await apiSend<any>("/api/desk/tunnel/start", "POST", { provider: "cloudflared_quick" }); setTunnel(r.tunnel); onNotice(`Tunnel active: ${r.url}`); })}>Cloudflare Quick</button>}
                    </>
                  )}
                </div>
                {!tunnel?.active && tunnel?.available?.cloudflared && (
                  <div className="stack" style={{ paddingTop: 8, borderTop: "1px solid var(--border)" }}>
                    <input type="password" placeholder="Named Cloudflare Tunnel Token" {...inp("cfToken")} />
                    <input placeholder="Assigned HTTPS URL (https://yori.yourdomain.com)" {...inp("cfDomain")} />
                    <button type="button" className="btn sm" disabled={busy !== null || !val("cfToken").trim() || !val("cfDomain").trim()} onClick={() => run("t_cfn", async () => { const r = await apiSend<any>("/api/desk/tunnel/start", "POST", { provider: "cloudflared_token", token: val("cfToken"), public_url: val("cfDomain") }); setTunnel(r.tunnel); onNotice(`Named tunnel active: ${r.url}`); })}>Start Named Tunnel</button>
                  </div>
                )}
              </div>
            )}
            <form className="stack" onSubmit={(e) => { e.preventDefault(); void run("pub", () => apiSend("/api/desk/settings", "PUT", { public_url: val("publicUrl").trim() }), "Saved Public URL."); }}>
              {field("Public Base URL", <input placeholder="https://yori.yourdomain.com" {...inp("publicUrl")} />)}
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
                      <button type="button" className="btn primary sm" onClick={() => run(`pa:${p.sender}`, () => apiSend("/api/desk/channels/linq/pending", "POST", { sender: p.sender, action: "approve" }), `Approved ${p.sender}.`)}>Approve</button>
                      <button type="button" className="btn ghost sm" onClick={() => run(`pd:${p.sender}`, () => apiSend("/api/desk/channels/linq/pending", "POST", { sender: p.sender, action: "dismiss" }), `Dismissed ${p.sender}.`)}>Dismiss</button>
                    </div>
                  </div>
                ))}
              </div>
            )}
            <form className="stack" onSubmit={(e) => {
              e.preventDefault();
              void run("linq_save", async () => {
                await apiSend("/api/desk/channels/linq", "PUT", { api_token: val("linqTok").trim() || undefined, webhook_secret: val("linqSec").trim() || undefined, from_number: val("linqFrom").trim(), allowed_senders: val("linqAllowed") });
                set("linqTok", ""); set("linqSec", "");
              }, "Saved Linq settings live.");
            }}>
              {secretField("Linq API Token", "linqTok", Boolean(linq.has_api_token), "LINQ_API_TOKEN")}
              {secretField("Webhook Secret", "linqSec", Boolean(linq.has_webhook_secret), "LINQ_WEBHOOK_SECRET")}
              {field("From Number", <input placeholder="+15551234567" {...inp("linqFrom")} />)}
              {field("Allowed Senders", <input placeholder="+15559876543" {...inp("linqAllowed")} />)}
              <button type="submit" className="btn primary" disabled={busy !== null}>Save Linq Settings</button>
            </form>
            {testPing("linq", "Phone or chat ID", "Test ping sent.")}
          </div>
        )}

        {drawer === "telegram" && (
          <div className="stack">
            {statusBox(tg.bot_username ? `@${tg.bot_username}` : "Telegram Bot", tg.polling ? "Long-polling active (no tunnel needed)" : "Polling paused", tg.configured ? "Connected" : "Not set up", tg.configured ? "ok" : "")}
            <form className="stack" onSubmit={(e) => {
              e.preventDefault();
              void run("tg_save", async () => {
                const r = await apiSend<any>("/api/desk/channels/telegram", "PUT", { bot_token: val("tgTok").trim() || undefined, allowed_chat_ids: val("tgAllowed"), poll: Boolean(f.tgPoll ?? true) });
                set("tgTok", "");
                onNotice(r.bot_username ? `Connected @${r.bot_username} live (no restart needed).` : "Saved Telegram settings live.");
              });
            }}>
              {secretField("BotFather Token", "tgTok", Boolean(tg.has_bot_token), "123456:ABC-DEF... from @BotFather")}
              {field("Allowed Chat IDs (optional, comma-separated)", <input placeholder="e.g. 6747089457 (blank allows verification from any private chat)" {...inp("tgAllowed")} />)}
              {checkRow("tgPoll", "Enable instant long-polling (recommended — works on localhost with zero tunnel)")}
              <button type="submit" className="btn primary" disabled={busy !== null}>Save &amp; Activate Telegram</button>
            </form>
            {tg.configured && testPing("telegram", "Telegram Chat ID (optional if set above)", "Test ping sent via Telegram.")}
          </div>
        )}

        {drawer === "whatsapp_qr" && (
          <div className="stack">
            {statusBox(
              wa.connected ? `Connected${wa.me ? ` · ${wa.me.split(":")[0]}` : ""}` : wa.managed_running ? "Waiting for QR scan…" : "Sidecar stopped",
              wa.lastError || "WhatsApp → Settings → Linked Devices → Link a Device",
              wa.connected ? "Connected" : wa.managed_running ? "QR Ready" : "Off",
              wa.connected ? "ok" : wa.managed_running ? "warn" : ""
            )}
            {checkRow("waAllowSelf", 'Allow messaging yourself ("Message Yourself" self-chat, with echo-loop guard)')}
            <div className="row">
              <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("wa_start", () => apiSend("/api/desk/channels/whatsapp/start", "POST", { allow_self: Boolean(f.waAllowSelf ?? true), restart: Boolean(wa.managed_running && !wa.connected) }), "WhatsApp sidecar started — scan QR below.")}>
                {wa.managed_running ? "Refresh QR / Restart" : "Start & Show QR"}
              </button>
              {(wa.managed_running || wa.enabled) && <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => run("wa_stop", () => apiSend("/api/desk/channels/whatsapp/stop", "POST"), "Stopped WhatsApp sidecar.")}>Stop</button>}
            </div>
            {wa.qrDataUrl && !wa.connected && (
              <div className="subcard" style={{ textAlign: "center" }}>
                <img src={wa.qrDataUrl} alt="WhatsApp QR" style={{ maxWidth: 230, borderRadius: 10, background: "#fff", padding: 8 }} />
                <div className="subtle" style={{ marginTop: 8 }}>Auto-refreshing live… once scanned, link your number via <strong>Link Channel</strong>.</div>
              </div>
            )}
            {wa.connected && (
              <div className="subcard stack">
                {testPing("whatsapp_qr", "Phone (+15551234567) or JID", "Test ping sent via WhatsApp.")}
                <button type="button" className="btn sm primary" onClick={() => { set("vChannel", "whatsapp_qr"); setDrawer("verify_link"); }}>Link Verified WhatsApp Chat →</button>
              </div>
            )}
          </div>
        )}

        {drawer === "email" && (
          <div className="stack">
            {statusBox(emailCh.agent_email || "Dedicated Agent Email", emailCh.configured ? `${emailCh.provider} · ${emailCh.polling ? "live polling" : "webhook"}` : "Email Yori tasks, schedules, or questions and get threaded replies", emailCh.configured ? "Active" : "Not set up", emailCh.configured ? "ok" : "")}
            {emailCh.agent_email && copyRow(emailCh.agent_email, "agent email address", true)}
            <form className="stack" onSubmit={(e) => {
              e.preventDefault();
              void run("em_save", async () => {
                await apiSend("/api/desk/channels/email", "PUT", {
                  enabled: true, provider: val("emProvider", "agentmail"), agent_email: val("emAddr").trim(),
                  inbox_id: val("emInbox").trim(), api_key: val("emKey").trim() || undefined,
                  webhook_secret: val("emSec").trim() || undefined, poll: val("emProvider", "agentmail") === "agentmail" ? Boolean(f.emPoll ?? true) : false,
                });
                set("emKey", ""); set("emSec", "");
              }, "Saved dedicated agent email live.");
            }}>
              {field("Email Provider", (
                <select {...inp("emProvider", "agentmail")}>
                  <option value="agentmail">AgentMail (instant inbox + localhost polling, zero DNS)</option>
                  <option value="resend">Resend + Inbound Webhook (custom domain e.g. yori@yourdomain.com)</option>
                </select>
              ))}
              {field("Agent Email Address", <input placeholder={val("emProvider", "agentmail") === "agentmail" ? "yori@agentmail.to" : "yori@yourdomain.com"} {...inp("emAddr")} />)}
              {secretField("Provider API Key", "emKey", Boolean(emailCh.has_api_key), "Paste AgentMail or Resend API key")}
              {val("emProvider", "agentmail") === "agentmail" ? (
                <>
                  {field("Inbox ID (optional — defaults to email address)", <input placeholder="Leave blank if same as email" {...inp("emInbox")} />)}
                  {checkRow("emPoll", "Poll inbox automatically every 6s (works on localhost)")}
                </>
              ) : (
                <>
                  {copyRow(emailCh.webhook_url || `${publicUrl}/hooks/email`, "email webhook URL")}
                  {secretField("Webhook Secret", "emSec", Boolean(emailCh.has_webhook_secret), "Header: x-yori-email-secret")}
                </>
              )}
              <button type="submit" className="btn primary" disabled={busy !== null || !val("emAddr").trim()}>Save &amp; Activate Email</button>
            </form>
            {emailCh.configured && (
              <div className="subcard stack">
                {testPing("email", "Your personal email for test ping", "Test email sent.", "Test Email")}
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
            {testPing("twilio_sms", "+15551234567", "Test ping sent via SMS.", "Send Test Ping")}
          </div>
        )}

        {drawer === "mac_bridge" && (
          <div className="stack">
            <p className="muted" style={{ marginTop: 0 }}>Relay macOS Messages.app to a remote Yori Hub (for local Mac, set <code>YORI_MAC_MESSAGES=1</code>).</p>
            <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("bridge", async () => { const r = await apiSend<any>("/api/hub/bridge/token", "POST"); setBridgeToken(`YORI_HUB_URL=${r.hub_url} YORI_BRIDGE_TOKEN=${r.bridge_token} yori mac-bridge`); })}>Generate Bridge Command</button>
            {bridgeToken && copyRow(bridgeToken, "bridge command")}
          </div>
        )}

        {drawer === "gmail" && (
          <div className="stack">
            {allGmail.length > 0 && (
              <div className="subcard">
                <strong style={{ fontSize: 13 }}>Gmail Accounts</strong>
                {allGmail.map((a) => {
                  const base = a.isPrimary ? "gmail" : `gmail/accounts/${a.id}`;
                  return (
                    <div className="list-item stack" key={a.id} style={{ gap: 8 }}>
                      <div className="between">
                        <div><strong>{a.email || a.id}</strong> <span className={`pill ${a.connected ? "ok" : ""}`}>{a.connected ? "Connected" : "Not signed in"}</span></div>
                        <div className="row">
                          <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => run(`gm:${a.id}`, async () => openOAuth(await kagehaInt(`${base}/connect`, "POST", { enable_send: Boolean(f.gmailSend) }), `/api/desk/kageha/integrations/${base}/sign-in`, "Gmail"))}>{a.connected ? "Reconnect" : "Sign In"}</button>
                          {a.connected && <button type="button" className="btn danger sm" onClick={() => run(`gmd:${a.id}`, () => kagehaInt(base, "DELETE", { expected_revision: a.revision || 0 }), `Disconnected ${a.email || a.id}.`)}>Disconnect</button>}
                        </div>
                      </div>
                      {a.connected && (
                        <div className="row">
                          <input style={{ flex: 1 }} placeholder="Label (e.g. personal)" value={f[`lbl_${a.id}`] ?? a.label ?? ""} onChange={(e) => set(`lbl_${a.id}`, e.target.value)} />
                          <button type="button" className="btn sm" onClick={() => run(`gml:${a.id}`, () => kagehaInt(`${base}/label`, "PUT", { label: (f[`lbl_${a.id}`] ?? "").trim() }), "Updated Gmail label.")}>Save Label</button>
                        </div>
                      )}
                    </div>
                  );
                })}
                <div className="between" style={{ marginTop: 10 }}>
                  {checkRow("gmailSend", "Include send scope", true, 12.5)}
                  <button type="button" className="btn sm" onClick={() => run("gm2", async () => { const r = await kagehaInt("gmail/accounts", "POST"); openOAuth(r, `/api/desk/kageha/integrations/gmail/accounts/${r.account}/sign-in`, "Gmail"); })}>+ Add Account</button>
                </div>
              </div>
            )}
            <div className="subcard stack">
              <div className="between">
                <strong style={{ fontSize: 13 }}>Google OAuth Client</strong>
                {defaultsAvail.gmail && <button type="button" className="btn sm" onClick={() => run("def_gm", () => apiSend("/api/desk/integrations/gmail/apply-defaults", "POST"), "Applied Google OAuth defaults.")}>Use Defaults</button>}
              </div>
              {copyRow(`${integrationBase}/gmail/callback`, "Redirect URI")}
              <form className="stack" onSubmit={submit(() => void run("gm_s", async () => { await kagehaInt("gmail/setup", "PUT", { client_id: val("gmCid").trim(), client_secret: val("gmSec").trim(), redirect_uri: `${integrationBase}/gmail/callback` }); set("gmSec", ""); }, "Saved Google OAuth setup."))}>
                <input placeholder="Google Client ID" {...inp("gmCid")} /><input type="password" placeholder="Google Client Secret" {...inp("gmSec")} />
                <button type="submit" className="btn primary sm" disabled={busy !== null || !val("gmCid").trim()}>Save Google OAuth</button>
              </form>
            </div>
            <div className="subcard stack">
              <div className="between">
                <strong style={{ fontSize: 13 }}>Gmail Email-to-Assistant Pairing</strong>
                <span className={`pill ${emailCmd.state === "enabled" ? "ok" : emailCmd.state === "reconnect" ? "warn" : ""}`}>{emailCmd.state || "unconfigured"}</span>
              </div>
              {emailCmd.mailbox_email && emailCmd.owner_email && <div className="subtle">Paired: <strong>{emailCmd.owner_email}</strong> → <strong>{emailCmd.mailbox_email}</strong>{emailCmd.held ? ` · ${emailCmd.held} held` : ""}</div>}
              {emailCmd.error && <div className="subtle" style={{ color: "var(--warn)" }}>{emailCmd.error}</div>}
              {Array.isArray(emailCmd.accounts) && emailCmd.accounts.length >= 2 ? (
                <>
                  {field("Dedicated Agent Gmail (with send scope)", <select {...inp("pairMailbox", emailCmd.mailbox || "")}><option value="">Choose agent mailbox…</option>{emailCmd.accounts.map((a: any) => <option key={a.id} value={a.id}>{a.email}{a.send_enabled ? "" : " (needs send scope)"}</option>)}</select>)}
                  {field("Your Owner Gmail", <select {...inp("pairOwner", emailCmd.owner || "")}><option value="">Choose owner Gmail…</option>{emailCmd.accounts.map((a: any) => <option key={a.id} value={a.id}>{a.email}</option>)}</select>)}
                </>
              ) : <p className="subtle" style={{ margin: 0 }}>Sign in to two Gmail accounts above (your personal Gmail + a dedicated agent Gmail with send scope) to enable native Gmail email commands.</p>}
              <div className="row">
                {emailCmd.state !== "enabled" ? (
                  <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => run("em_on", async () => {
                    if (val("pairMailbox").trim() && val("pairOwner").trim()) await apiSend("/api/desk/kageha/email-commands", "POST", { op: "configure", mailbox: val("pairMailbox").trim(), owner: val("pairOwner").trim() });
                    await apiSend("/api/desk/kageha/email-commands", "POST", { op: "enable" });
                  }, "Enabled Gmail email-to-assistant commands.")}>Enable Email Commands</button>
                ) : (
                  <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("em_off", () => apiSend("/api/desk/kageha/email-commands", "POST", { op: "pause" }), "Paused Gmail email commands.")}>Pause</button>
                )}
              </div>
            </div>
          </div>
        )}

        {drawer === "social" && (
          <div className="stack">
            {connectedList("Connected Accounts", socialAccounts, (a) => a.key, (a) => a.username || a.name || a.key, (a) => a.provider, null, null)}
            <p className="subtle" style={{ margin: 0 }}>Account health-check and disconnect actions require Kageha native social lifecycle endpoints (currently setup/connect only).</p>
            <div className="row">
              {(["instagram", "meta"] as const).map((p) => (
                <button key={p} type="button" className={`btn sm ${p === "instagram" ? "primary" : ""}`} onClick={() => run(`c_${p}`, async () => openOAuth(await kagehaInt(`${p}/connect`), `/api/desk/kageha/integrations/${p}/sign-in`, p))}>Connect {p === "instagram" ? "Instagram" : "Meta"}</button>
              ))}
            </div>
            <form className="subcard stack" onSubmit={submit(() => void run("ig_s", async () => { await kagehaInt("instagram/setup", "PUT", { client_id: val("igClientId").trim(), client_secret: val("igSec").trim(), webhook_verify_token: val("igVerify").trim() || undefined, api_version: val("igVer", "v25.0"), redirect_uri: `${integrationBase}/instagram/callback`, features: f.igFeats }); set("igSec", ""); }, "Saved Instagram setup."))}>
              <strong style={{ fontSize: 13 }}>Instagram App</strong>
              <input placeholder="Instagram App ID" {...inp("igClientId")} /><input type="password" placeholder="App Secret" {...inp("igSec")} /><input placeholder="Webhook Verify Token (optional)" {...inp("igVerify")} />
              <div className="check-grid">{IG_FEATURES.map((ft) => <label key={ft}><input type="checkbox" checked={(f.igFeats || []).includes(ft)} onChange={() => toggleIn("igFeats", ft)} />{ft}</label>)}</div>
              <button type="submit" className="btn sm primary" disabled={busy !== null || !val("igClientId").trim()}>Save Instagram Setup</button>
            </form>
            <form className="subcard stack" onSubmit={submit(() => void run("meta_s", async () => { await kagehaInt("meta/setup", "PUT", { client_id: val("metaClientId").trim(), client_secret: val("metaSec").trim(), config_id: val("metaConfigId").trim(), webhook_verify_token: val("metaVerify").trim() || undefined, api_version: "v25.0", redirect_uri: `${integrationBase}/meta/callback` }); set("metaSec", ""); }, "Saved Meta setup."))}>
              <strong style={{ fontSize: 13 }}>Meta / Facebook App</strong>
              <input placeholder="Meta App ID" {...inp("metaClientId")} /><input type="password" placeholder="App Secret" {...inp("metaSec")} /><input placeholder="Login Config ID" {...inp("metaConfigId")} /><input placeholder="Webhook Verify Token (optional)" {...inp("metaVerify")} />
              <button type="submit" className="btn sm" disabled={busy !== null || !val("metaClientId").trim()}>Save Meta Setup</button>
            </form>
          </div>
        )}

        {drawer === "shopify" && (
          <div className="stack">
            {connectedList("Connected Stores", Array.isArray(shopify.stores) ? shopify.stores : [], (s) => s.shop, (s) => s.shop, null, null, null)}
            <p className="subtle" style={{ margin: 0 }}>Store health-check and disconnect actions require Kageha native Shopify lifecycle endpoints (currently setup/connect only).</p>
            <form className="subcard row" onSubmit={submit(() => { if (!val("shopDomain").trim()) return; void run("sh_c", async () => { const r = await kagehaInt("shopify/connect", "POST", { shop: val("shopDomain").trim() }); if (r.connected) set("shopDomain", ""); openOAuth(r, "/api/desk/kageha/integrations/shopify/sign-in", val("shopDomain").trim()); }); })}>
              <input style={{ flex: 1 }} placeholder="your-store.myshopify.com" {...inp("shopDomain")} />
              <button type="submit" className="btn primary sm" disabled={busy !== null || !val("shopDomain").trim()}>Connect</button>
            </form>
            <form className="subcard stack" onSubmit={submit(() => void run("sh_s", async () => { await kagehaInt("shopify/setup", "PUT", { client_id: val("shopClientId").trim(), client_secret: val("shopSec").trim(), api_version: val("shopVer", "2026-07"), mode: val("shopMode", "oauth"), scopes: f.shopScopes, redirect_uri: `${integrationBase}/shopify/callback` }); set("shopSec", ""); }, "Saved Shopify setup."))}>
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
                openOAuth(await kagehaInt(`${activeOther.id}/connect`, "POST", tok ? { token: tok } : {}), `/api/desk/kageha/integrations/${activeOther.id}/sign-in`, activeOther.label);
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
                await kagehaInt(`${activeOther.id}/setup`, "PUT", body);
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
                await apiSend("/api/desk/kageha/mcp", "POST", { json: val("mcpJson").trim() });
                set("mcpJson", "");
              } else {
                const payload: Record<string, unknown> = { name: val("mcpName").trim(), transport: val("mcpTransport", "http"), enabled: true };
                if (payload.transport === "http") payload.url = val("mcpUrl").trim();
                else { payload.command = val("mcpCmd").trim(); payload.args = val("mcpArgs").split(" ").map((s: string) => s.trim()).filter(Boolean); }
                await apiSend("/api/desk/kageha/mcp", "POST", payload);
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
                await apiSend("/api/desk/kageha/mcp", "POST", { name: target, env: { [val("mcpKeyName").trim()]: val("mcpKeyVal").trim() }, enabled: true });
                set("mcpKeyName", ""); set("mcpKeyVal", ""); setDrawer(null);
              }, `Saved encrypted secret for ${target} and activated MCP server.`);
            }}>
              <p className="muted" style={{ marginTop: 0 }}>Enter an API key or env variable for <code>{target}</code>. Encrypted into Kageha's <code>vault.key</code> store and never echoed in chat.</p>
              {field("Environment Variable Name", <input id="mcp-env-key" placeholder="e.g. LINEAR_API_KEY or NOTION_TOKEN" autoComplete="off" {...inp("mcpKeyName")} />, "mcp-env-key")}
              {field("Secret Value", <input id="mcp-env-val" type="password" placeholder="Paste secret key…" autoComplete="off" {...inp("mcpKeyVal")} />, "mcp-env-val")}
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
