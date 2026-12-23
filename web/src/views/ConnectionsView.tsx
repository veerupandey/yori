import React, { useEffect, useState } from "react";
import {
  Calendar, Check, CheckCircle2, Eye, Globe, HardDrive, Instagram,
  KeyRound, Link2, Mail, MessageCircle, MessageSquare, Phone,
  Plus, Send, Server, ShieldCheck, ShoppingBag, Smartphone, Star, Trash2, Unlink,
} from "lucide-react";
import { api, apiSend, channelLabel, useFields, useRun, VerifiedChannelLink } from "../api";
import { Drawer } from "../components/Drawer";
import { Card, CopyRow, FieldList, FieldSpec, StatusBox, Switch, TabBar } from "../components/UiKit";

export type ConnectionsSubTab = "messaging" | "apps" | "monitoring";
interface TunnelInfo { available?: { cloudflared?: boolean; tailscale?: boolean }; active?: boolean; url?: string | null; stable?: boolean; }
interface Props {
  mode: "local" | "hub"; subTab: ConnectionsSubTab; onSubTabChange: (t: ConnectionsSubTab) => void;
  externalDrawer?: string | null; onClearExternalDrawer?: () => void; links: VerifiedChannelLink[];
  preferredLinkId: string | null; monitors: any[]; channels: Record<string, any>; integrations: Record<string, any>;
  publicUrl: string; kagehaReachable: boolean; onUpdated: () => Promise<void>; onNotice: (msg: string) => void; onError: (msg: string) => void;
}
interface ChannelFormDef {
  id: string; title: string; sub: string;
  status?: (ch: any) => [string, string, string, string];
  fields: (v: (k: string, d?: string) => string, ch: any, pub: string) => FieldSpec[];
  save?: { tag: string; label: string; endpoint: string; clear?: string[]; disabled?: (v: (k: string, d?: string) => string) => boolean; body: (v: (k: string, d?: string) => string, f: Record<string, any>, defs: Record<string, any>) => Record<string, unknown>; okMsg: (res: any) => string };
  ping?: { ph: string; ok: string; btn?: string; when?: (ch: any) => boolean };
  verify?: { when: (ch: any) => boolean; label: string; channel: string; acct?: (ch: any) => string };
}

const IG_FEATURES = ["read", "publish", "comments", "messages", "insights"] as const;
const SHOP_SCOPES = ["read_products", "read_inventory", "read_orders", "write_products"] as const;
const OTHER_PROVIDERS = [
  { id: "google-calendar", label: "Google Calendar", sub: "OAuth setup and connection", consoleUrl: "https://console.cloud.google.com/apis/credentials", note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.", token: false },
  { id: "google-drive", label: "Google Drive", sub: "OAuth setup and connection", consoleUrl: "https://console.cloud.google.com/apis/credentials", note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.", token: false },
  { id: "github", label: "GitHub", sub: "OAuth App or Personal Access Token", consoleUrl: "https://github.com/settings/developers", note: "Connect with an OAuth App or paste a Personal Access Token directly.", token: true },
  { id: "linkedin", label: "LinkedIn", sub: "OAuth App setup and connection", consoleUrl: "https://www.linkedin.com/developers/apps", note: "Create a LinkedIn Developer App with Sign In using OpenID Connect.", token: false },
  { id: "twitter", label: "X (Twitter)", sub: "OAuth 2.0 setup and connection", consoleUrl: "https://developer.x.com/en/portal/dashboard", note: "Enable OAuth 2.0 User Authentication in the X Developer Portal.", token: false },
] as const;
const DRAWER_META: Record<string, [string, string]> = {
  verify_link: ["Link a Private Channel", "One-time proof-of-possession verification"],
  tunnel: ["Public HTTPS & Tunnel", "Required for webhooks and non-localhost OAuth"],
  mac_bridge: ["Mac Messages Bridge", "Relay macOS Messages.app to Yori"],
  gmail: ["Gmail & Email Commands", "Google OAuth accounts, labels, and inbox pairing"],
  social: ["Instagram & Meta", "Graph API setup and connected social accounts"],
  shopify: ["Shopify", "Store OAuth / client credentials and health checks"],
  mcp: ["Add MCP Server", "Connect external tools over HTTP, Stdio, or JSON"],
};

const submit = (fn: () => void) => (e: React.FormEvent) => { e.preventDefault(); fn(); };
const kagehaInt = <T = any>(path: string, method: "POST" | "PUT" | "DELETE" = "POST", body?: unknown) =>
  apiSend<T>(`/api/desk/kageha/integrations/${path}`, method, body);

const CHANNEL_FORMS: ChannelFormDef[] = [
  {
    id: "linq", title: "iMessage over Linq", sub: "Live webhook, API token, and sender allowlist",
    fields: (_v, ch, pub) => [
      { k: "linqUrl", l: "Linq webhook URL", t: "copy", ph: ch.webhook_url || `${pub}/hooks/linq` },
      { k: "linqTok", l: "Linq API Token", t: "password", ph: "LINQ_API_TOKEN", saved: Boolean(ch.has_api_token) },
      { k: "linqSec", l: "Webhook Secret", t: "password", ph: "LINQ_WEBHOOK_SECRET", saved: Boolean(ch.has_webhook_secret) },
      { k: "linqFrom", l: "From Number", ph: "+15551234567" },
      { k: "linqAllowed", l: "Allowed Senders", ph: "+15559876543" },
    ],
    save: { tag: "linq_save", label: "Save Linq Settings", endpoint: "/api/desk/channels/linq", clear: ["linqTok", "linqSec"], body: (v) => ({ api_token: v("linqTok").trim() || undefined, webhook_secret: v("linqSec").trim() || undefined, from_number: v("linqFrom").trim(), allowed_senders: v("linqAllowed") }), okMsg: () => "Saved Linq settings live." },
    ping: { ph: "Phone or chat ID", ok: "Test ping sent." },
  },
  {
    id: "telegram", title: "Telegram", sub: "Live BotFather token, polling, and 1-tap verification",
    status: (ch) => [ch.bot_username ? `@${ch.bot_username}` : "Telegram Bot", ch.polling ? "Long-polling active (no tunnel needed)" : "Polling paused", ch.configured ? "Connected" : "Not set up", ch.configured ? "ok" : ""],
    fields: (_v, ch) => [
      { k: "tgTok", l: "BotFather Token", t: "password", ph: "123456:ABC-DEF... from @BotFather", saved: Boolean(ch.has_bot_token) },
      { k: "tgAllowed", l: "Allowed Chat IDs (optional, comma-separated)", ph: "e.g. 6747089457 (blank allows verification from any private chat)" },
      { k: "tgPoll", l: "Enable instant long-polling (recommended — works on localhost with zero tunnel)", t: "checkbox" },
    ],
    save: { tag: "tg_save", label: "Save & Activate Telegram", endpoint: "/api/desk/channels/telegram", clear: ["tgTok"], body: (v, f, d) => ({ bot_token: v("tgTok").trim() || undefined, allowed_chat_ids: v("tgAllowed"), poll: Boolean(f.tgPoll ?? d.tgPoll ?? true) }), okMsg: (r) => (r.bot_username ? `Connected @${r.bot_username} live (no restart needed).` : "Saved Telegram settings live.") },
    ping: { when: (ch) => Boolean(ch.configured), ph: "Telegram Chat ID (optional if set above)", ok: "Test ping sent via Telegram." },
    verify: { when: (ch) => Boolean(ch.configured), label: "Step 2: Link Verified Telegram Chat →", channel: "telegram" },
  },
  {
    id: "whatsapp_qr", title: "WhatsApp", sub: "Scan live QR code, self-chat toggle, and test ping",
    status: (ch) => [
      ch.connected ? `Connected${ch.me ? ` · ${ch.me.split(":")[0]}` : ""}` : ch.sidecar_available === false ? "Sidecar not installed" : ch.managed_running ? "Waiting for QR scan…" : "Sidecar stopped",
      ch.sidecar_available === false ? "Optional Node sidecar required (see setup notice above)" : (ch.lastError || "WhatsApp → Settings → Linked Devices → Link a Device"),
      ch.connected ? "Connected" : ch.sidecar_available === false ? "Unavailable" : ch.managed_running ? "QR Ready" : "Off",
      ch.connected ? "ok" : ch.managed_running ? "warn" : "",
    ],
    fields: () => [{ k: "waAllowSelf", l: 'Allow messaging yourself ("Message Yourself" self-chat, with echo-loop guard)', t: "checkbox" }],
    ping: { when: (ch) => Boolean(ch.connected), ph: "Phone (+15551234567) or JID", ok: "Test ping sent via WhatsApp." },
    verify: { when: (ch) => Boolean(ch.connected), label: "Link Verified WhatsApp Chat →", channel: "whatsapp_qr" },
  },
  {
    id: "email", title: "Dedicated Agent Email", sub: "Email Yori to run tasks, schedules, and receive threaded replies",
    status: (ch) => [ch.agent_email || "Dedicated Agent Email", ch.configured ? `${ch.provider} · ${ch.polling ? "live polling" : "webhook"}` : "Email Yori tasks, schedules, or questions and get threaded replies", ch.configured ? "Active" : "Not set up", ch.configured ? "ok" : ""],
    fields: (v, ch, pub) => {
      const am = v("emProvider", "agentmail") === "agentmail";
      return [
        { k: "emCopy", l: "agent email address", t: "copy", ph: ch.agent_email, strong: true, when: Boolean(ch.agent_email) },
        { k: "emProvider", l: "Email Provider", t: "select", opts: [["agentmail", "AgentMail (instant inbox + localhost polling, zero DNS)"], ["resend", "Resend + Inbound Webhook (custom domain e.g. yori@yourdomain.com)"]] },
        { k: "emAddr", l: "Agent Email Address", ph: am ? "yori@agentmail.to" : "yori@yourdomain.com" },
        { k: "emKey", l: "Provider API Key", t: "password", ph: "Paste AgentMail or Resend API key", saved: Boolean(ch.has_api_key) },
        { k: "emInbox", l: "Inbox ID (optional — defaults to email address)", ph: "Leave blank if same as email", when: am },
        { k: "emPoll", l: "Poll inbox automatically every 6s (works on localhost)", t: "checkbox", when: am },
        { k: "emHook", l: "email webhook URL", t: "copy", ph: ch.webhook_url || `${pub}/hooks/email`, when: !am },
        { k: "emSec", l: "Webhook Secret", t: "password", ph: "Header: x-yori-email-secret", saved: Boolean(ch.has_webhook_secret), when: !am },
      ];
    },
    save: { tag: "em_save", label: "Save & Activate Email", endpoint: "/api/desk/channels/email", clear: ["emKey", "emSec"], disabled: (v) => !v("emAddr").trim(), body: (v, f, d) => ({ enabled: true, provider: v("emProvider", "agentmail"), agent_email: v("emAddr").trim(), inbox_id: v("emInbox").trim(), api_key: v("emKey").trim() || undefined, webhook_secret: v("emSec").trim() || undefined, poll: v("emProvider", "agentmail") === "agentmail" ? Boolean(f.emPoll ?? d.emPoll ?? true) : false }), okMsg: () => "Saved dedicated agent email live." },
    ping: { when: (ch) => Boolean(ch.configured), ph: "Your personal email for test ping", ok: "Test email sent.", btn: "Test Email" },
    verify: { when: (ch) => Boolean(ch.configured), label: "Verify Your Sender Email →", channel: "email", acct: (ch) => ch.agent_email || "" },
  },
  { id: "twilio_sms", title: "Twilio SMS & Voice", sub: "Test SMS delivery and carrier settings", status: (ch) => ["Status", "Programmable SMS & delegated voice", ch.configured ? "Configured" : "Not configured", ch.configured ? "ok" : ""], fields: () => [], ping: { ph: "+15551234567", ok: "Test ping sent via SMS.", btn: "Send Test Ping" } },
];

function ChannelDrawer({ def, ch, publicUrl, f, set, defaults, v, busy, run, onNotice, onStartVerify, pendingSenders }: {
  def: ChannelFormDef; ch: any; publicUrl: string; f: Record<string, any>; set: (k: string, val: any) => void;
  defaults: Record<string, any>; v: (k: string, d?: string) => string; busy: string | null;
  run: (tag: string, fn: () => Promise<void>, okMsg?: string) => Promise<void>;
  onNotice: (m: string) => void; onStartVerify: (channel: string, acct: string) => void;
  pendingSenders: Array<{ sender: string; preview: string }>;
}) {
  const st = def.status?.(ch);
  const specs = def.fields(v, ch, publicUrl);
  const pingBox = def.ping && (!def.ping.when || def.ping.when(ch)) && (
    <div className="subcard row">
      <input style={{ flex: 1 }} placeholder={def.ping.ph} value={v(`ping_${def.id}`)} onChange={(e) => set(`ping_${def.id}`, e.target.value)} />
      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`p_${def.id}`, async () => { const r = await apiSend<any>("/api/desk/channels/test", "POST", { channel: def.id, to: v(`ping_${def.id}`) }); onNotice(r.message || def.ping!.ok); })}>{def.ping.btn || "Test Ping"}</button>
    </div>
  );
  return (
    <div className="stack">
      {st && <StatusBox title={st[0]} sub={st[1]} pill={st[2]} tone={st[3]} />}
      {def.id === "linq" && pendingSenders.length > 0 && (
        <div className="subcard" style={{ borderColor: "var(--warn)" }}>
          <strong style={{ fontSize: 13 }}>Pending Senders</strong>
          {pendingSenders.map((p) => (
            <div className="list-item between" key={p.sender}>
              <div><strong>{p.sender}</strong><div className="subtle">“{p.preview}”</div></div>
              <div className="row">
                {(["approve", "dismiss"] as const).map((act) => <button key={act} type="button" className={`btn ${act === "approve" ? "primary" : "ghost"} sm`} onClick={() => run(`p${act[0]}:${p.sender}`, () => apiSend("/api/desk/channels/linq/pending", "POST", { sender: p.sender, action: act }), `${act === "approve" ? "Approved" : "Dismissed"} ${p.sender}.`)}>{act === "approve" ? "Approve" : "Dismiss"}</button>)}
              </div>
            </div>
          ))}
        </div>
      )}
      {def.save ? (
        <form className="stack" onSubmit={submit(() => void run(def.save!.tag, async () => { const r = await apiSend<any>(def.save!.endpoint, "PUT", def.save!.body(v, f, defaults)); def.save!.clear?.forEach((k) => set(k, "")); onNotice(def.save!.okMsg(r)); }))}>
          <FieldList specs={specs} f={f} set={set} defaults={defaults} onNotice={onNotice} />
          <button type="submit" className="btn primary" disabled={busy !== null || def.save.disabled?.(v)}>{def.save.label}</button>
        </form>
      ) : <FieldList specs={specs} f={f} set={set} defaults={defaults} onNotice={onNotice} />}
      {def.id === "whatsapp_qr" && (
        <>
          <div className="row">
            <button type="button" className="btn primary" disabled={busy !== null || ch.sidecar_available === false} onClick={() => run("wa_start", () => apiSend("/api/desk/channels/whatsapp/start", "POST", { allow_self: Boolean(f.waAllowSelf ?? defaults.waAllowSelf ?? true), restart: Boolean(ch.managed_running && !ch.connected) }), "WhatsApp sidecar started — scan QR below.")}>{ch.managed_running ? "Refresh QR / Restart" : "Start & Show QR"}</button>
            {(ch.managed_running || ch.enabled) && <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => run("wa_stop", () => apiSend("/api/desk/channels/whatsapp/stop", "POST"), "Stopped WhatsApp sidecar.")}>Stop</button>}
          </div>
          {ch.qrDataUrl && !ch.connected && (
            <div className="subcard" style={{ textAlign: "center" }}>
              <img src={ch.qrDataUrl} alt="WhatsApp QR" style={{ maxWidth: 230, borderRadius: 10, background: "#fff", padding: 8 }} />
              <div className="subtle" style={{ marginTop: 8 }}>Auto-refreshing live… once scanned, link your number via <strong>Link Channel</strong>.</div>
            </div>
          )}
        </>
      )}
      {def.verify?.when(ch) ? <div className="subcard stack">{pingBox}<button type="button" className="btn sm primary" onClick={() => onStartVerify(def.verify!.channel, def.verify!.acct?.(ch) || "")}>{def.verify.label}</button></div> : pingBox}
    </div>
  );
}

export function ConnectionsView({ mode, subTab, onSubTabChange, externalDrawer, onClearExternalDrawer, links, preferredLinkId, monitors, channels, integrations, publicUrl, kagehaReachable, onUpdated, onNotice, onError }: Props) {
  const [drawer, setDrawer] = useState<string | null>(null);
  const { busy, run } = useRun(onNotice, onError, onUpdated);
  const { f, set } = useFields({ monEmail: "primary", monCal: "primary", gmailSend: true, igFeats: ["read", "publish", "comments", "messages"], shopScopes: ["read_products", "read_inventory", "read_orders"], mcpTransport: "http" });
  const [challenge, setChallenge] = useState<{ code: string; instruction: string; expires_at: number; deep_link?: string | null } | null>(null);
  const [pingResult, setPingResult] = useState<Record<string, any>>({});
  const [tunnel, setTunnel] = useState<TunnelInfo | null>(null);
  const [bridgeToken, setBridgeToken] = useState<string | null>(null);

  const [linq, tg, wa, emailCh] = [channels.linq || {}, channels.telegram || {}, channels.whatsapp_qr || {}, channels.email || {}];
  const [gmail, emailCmd] = [integrations.providers?.gmail || {}, integrations.email_commands || {}];
  const [igSetup, metaSetup, shopify, shopSetup] = [integrations.instagram_setup || {}, integrations.meta_setup || {}, integrations.shopify || {}, integrations.shopify_setup || {}];
  const socialAccounts: any[] = integrations.social?.accounts || [];
  const defaultsAvail: Record<string, boolean> = integrations.oauth_defaults_available || {};
  const integrationBase: string = integrations.integration_callback_base || `${publicUrl}/api/integrations`;

  const defaults: Record<string, any> = {
    publicUrl, linqFrom: linq.from_number || "", linqAllowed: Array.isArray(linq.allowed_senders) ? linq.allowed_senders.join(", ") : "",
    tgAllowed: Array.isArray(tg.allowed_chat_ids) ? tg.allowed_chat_ids.join(", ") : "", tgPoll: tg.polling ?? true, waAllowSelf: wa.allow_self ?? true,
    emProvider: emailCh.provider || "agentmail", emAddr: emailCh.agent_email || "", emInbox: emailCh.inbox_id || "", emPoll: emailCh.polling ?? true,
    pairMailbox: emailCmd.mailbox || "", pairOwner: emailCmd.owner || "", igClientId: igSetup.client_id || "", igVer: igSetup.api_version || "v25.0",
    metaClientId: metaSetup.client_id || "", metaConfigId: metaSetup.config_id || "", shopClientId: shopSetup.client_id || "", shopVer: shopSetup.api_version || "2026-07", shopMode: shopSetup.mode || "oauth",
  };
  const v = (k: string, d = "") => String(f[k] ?? defaults[k] ?? d);
  const toggleIn = (k: string, item: string) => { const cur: string[] = f[k] || []; set(k, cur.includes(item) ? (cur.length > 1 ? cur.filter((x) => x !== item) : cur) : [...cur, item]); };

  useEffect(() => { if (externalDrawer) { setDrawer(externalDrawer); onClearExternalDrawer?.(); } }, [externalDrawer, onClearExternalDrawer]);
  useEffect(() => { if (drawer === "whatsapp_qr" && !wa.connected) { const id = window.setInterval(() => { void onUpdated(); }, 2500); return () => window.clearInterval(id); } }, [drawer, wa.connected, onUpdated]);
  useEffect(() => { if (mode === "local") api<TunnelInfo>("/api/desk/tunnel").then(setTunnel).catch(() => {}); }, [mode, publicUrl]);

  function openOAuth(res: any, signInPath: string, label: string) {
    if (res.connected) return onNotice(`Connected ${label}.`);
    const url = res.sign_in_attempt ? `${signInPath}?attempt=${res.sign_in_attempt}` : res.authorization_url;
    if (url) window.open(url, "_blank", "noopener,noreferrer");
    if (res.sign_in_attempt) onNotice(`Opened ${label} sign-in in a new tab.`);
  }

  const activeLinks = links.filter((l) => l.status === "active");
  const isHttps = publicUrl.startsWith("https://");
  const pendingSenders: Array<{ sender: string; preview: string }> = Array.isArray(linq.pending_senders) ? linq.pending_senders : [];
  const allGmail: any[] = [...(gmail.id ? [{ ...gmail, isPrimary: true }] : []), ...(Array.isArray(gmail.accounts) ? gmail.accounts.map((a: any) => ({ ...a, isPrimary: false })) : [])];
  const connectedGmail = allGmail.filter((a) => a.connected && a.email);
  const mcpServers: any[] = Array.isArray(integrations.mcp?.servers) ? integrations.mcp.servers : Array.isArray(integrations.mcp) ? integrations.mcp : [];
  const prov = (id: string) => integrations.providers?.[id] || {};
  const activeChannelForm = CHANNEL_FORMS.find((c) => c.id === drawer);
  const activeOther = OTHER_PROVIDERS.find((p) => p.id === drawer);

  const renderTiles = (kind: "channel" | "app", tiles: Array<{ id: string; name: string; desc: string; ready: boolean; icon: React.ReactNode; foot?: React.ReactNode }>) => (
    <div className="grid-2">
      {tiles.map((t) => (
        <div className="service-tile" key={t.id}>
          <div className="service-tile-top">
            <div className="row" style={{ gap: 12, alignItems: "flex-start", minWidth: 0 }}>
              <div className={`service-icon ${t.ready ? "connected" : ""}`}>{t.icon}</div>
              <div style={{ minWidth: 0 }}><div className="service-name">{t.name}</div><div className="service-meta">{t.desc}</div></div>
            </div>
            <span className={`pill ${t.ready ? "ok" : ""}`}>{kind === "channel" ? (t.ready ? "Configured" : "Not set up") : (t.ready ? "Connected" : "Available")}</span>
          </div>
          <div className="between">
            {t.foot || <span className="subtle">{kind === "channel" ? (t.ready ? "Ready" : "Optional") : "Kageha vault"}</span>}
            <button type="button" className="btn sm" onClick={() => setDrawer(t.id)}>{kind === "channel" ? "Configure" : t.ready ? "Manage" : "Connect"}</button>
          </div>
        </div>
      ))}
    </div>
  );

  const oauthSetupCard = (title: string, tag: string, path: string, specs: FieldSpec[], secretKey: string, payload: () => Promise<Record<string, unknown>> | Record<string, unknown>, okMsg: string, btnLabel: string, primary = true, extra?: React.ReactNode, disabled = false) => (
    <form className="subcard stack" onSubmit={submit(() => void run(tag, async () => { await kagehaInt(path, "PUT", await payload()); set(secretKey, ""); }, okMsg))}>
      {title && <strong style={{ fontSize: 13 }}>{title}</strong>}
      <FieldList specs={specs} f={f} set={set} defaults={defaults} />
      {extra}
      <button type="submit" className={`btn sm ${primary ? "primary" : ""}`} disabled={busy !== null || disabled}>{btnLabel}</button>
    </form>
  );

  const checkGrid = (key: string, items: readonly string[]) => (
    <div className="check-grid">{items.map((x) => <label key={x}><input type="checkbox" checked={(f[key] || []).includes(x)} onChange={() => toggleIn(key, x)} />{x}</label>)}</div>
  );

  const drawerTitle = drawer?.startsWith("mcp_keys:") ? `MCP Keys · ${drawer.slice(9)}` : activeChannelForm?.title || activeOther?.label || (drawer ? DRAWER_META[drawer]?.[0] || drawer : "");
  const drawerSub = drawer?.startsWith("mcp_keys:") ? "Saved masked directly into Kageha's encrypted vault and activated immediately" : activeChannelForm?.sub || activeOther?.sub || (drawer ? DRAWER_META[drawer]?.[1] : undefined);

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div><h1 className="view-title">Connections</h1><p className="view-subtitle">Private messaging channels, connected accounts, background monitoring, and live voice delegation.</p></div>
          <div className="row">
            <button type="button" className="btn sm" onClick={() => setDrawer("tunnel")}><Globe size={14} /> {isHttps ? "HTTPS Ready" : "Localhost Only"}</button>
            <button type="button" className="btn primary sm" onClick={() => setDrawer("verify_link")}><Plus size={14} /> Link Channel</button>
          </div>
        </div>

        <TabBar label="Connections sections" active={subTab} onChange={onSubTabChange} items={[
          { id: "messaging", label: "Messaging", icon: <MessageCircle size={14} />, extra: activeLinks.length > 0 && <span className="pill ok" style={{ padding: "1px 6px" }}>{activeLinks.length}</span> },
          { id: "apps", label: "Apps & MCP", icon: <Link2 size={14} /> },
          { id: "monitoring", label: "Monitoring", icon: <Eye size={14} /> },
        ]} />

        {subTab === "messaging" && (
          <div className="stack" style={{ gap: 18 }}>
            <Card title="Verified Private Channels" icon={<ShieldCheck size={17} />} desc="Proactive alerts only deliver to your verified preferred channel—never guessed from recent activity." right={<button type="button" className="btn primary sm" onClick={() => setDrawer("verify_link")}><Plus size={14} /> Verify New</button>}>
              {!activeLinks.length ? (
                <div className="subcard between"><span className="muted">No verified messaging channel yet.</span><button type="button" className="btn sm primary" onClick={() => setDrawer("verify_link")}>Start Verification</button></div>
              ) : activeLinks.map((l) => {
                const [isPref, ping] = [preferredLinkId === l.id, pingResult[l.id]];
                return (
                  <div className="list-item between" key={l.id}>
                    <div>
                      <div className="row" style={{ gap: 7 }}>
                        <strong>{channelLabel(l.channel_id)}</strong><code style={{ fontSize: 12.5 }}>{l.display_label ? l.display_label.replace(`${l.channel_id}:`, "") : l.peer_id}</code>
                        {isPref && <span className="pill accent"><Star size={11} /> Preferred</span>}<span className="pill ok">Verified</span>
                      </div>
                      {ping && <div className="subtle" style={{ marginTop: 4 }}>Test ping: <strong>{ping.delivery_state}</strong>{ping.provider_receipt ? ` · receipt ${ping.provider_receipt}` : ""}{ping.suppression_reason ? ` · ${ping.suppression_reason}` : ""}</div>}
                    </div>
                    <div className="row">
                      {!isPref && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`pref:${l.id}`, () => apiSend("/api/desk/preferences", "PUT", { preferred_link_id: l.id }), "Updated preferred channel.")}>Set Preferred</button>}
                      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`ping:${l.id}`, async () => {
                        const res = await apiSend<any>(`/api/desk/links/${encodeURIComponent(l.id)}/test-ping`, "POST");
                        setPingResult((p) => ({ ...p, [l.id]: res }));
                        (res.ok ? onNotice : onError)(`Test ping ${res.delivery_state}${res.provider_receipt ? ` (${res.provider_receipt})` : res.suppression_reason ? ` (${res.suppression_reason})` : ""}.`);
                      })}>{busy === `ping:${l.id}` ? "Sending…" : "Test Ping"}</button>
                      <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => { if (window.confirm("Unlink this channel now? Queued sends for it will be held immediately.")) void run(`rev:${l.id}`, () => apiSend(`/api/desk/links/${encodeURIComponent(l.id)}/revoke`, "POST"), "Channel unlinked and queued sends held."); }}><Unlink size={13} /> Unlink</button>
                    </div>
                  </div>
                );
              })}
            </Card>
            {renderTiles("channel", [
              { id: "telegram", name: "Telegram", desc: tg.bot_username ? `@${tg.bot_username} · ${tg.polling ? "live polling" : "webhook"}` : "Easiest · BotFather + 1-tap verify (zero tunnel)", ready: Boolean(tg.configured || tg.connected), foot: !tg.configured ? <span className="pill">Zero tunnel</span> : undefined, icon: <Send size={18} /> },
              { id: "whatsapp_qr", name: "WhatsApp", desc: wa.connected ? `Connected${wa.me ? ` (${wa.me.split(":")[0]})` : ""}` : wa.sidecar_available === false ? "Optional Node sidecar not installed" : "Linked-device QR bridge (zero tunnel)", ready: Boolean(wa.connected), foot: wa.sidecar_available === false ? <span className="pill warn">Sidecar needed</span> : <span className="pill">Zero tunnel</span>, icon: <MessageSquare size={18} /> },
              { id: "email", name: "Agent Email", desc: emailCh.agent_email || "Email Yori tasks & schedules (AgentMail or Resend)", ready: Boolean(emailCh.configured), foot: !emailCh.configured ? <span className="pill">Zero tunnel</span> : undefined, icon: <Mail size={18} /> },
              { id: "mac_bridge", name: "Mac Messages", desc: channels.mac_imessage?.fda_ok === false ? "Full Disk Access needed in macOS Settings" : channels.mac_imessage?.local_enabled ? "Built-in local Messages.app watcher" : "Relay Messages.app on macOS", ready: Boolean(channels.mac_imessage?.configured && channels.mac_imessage?.fda_ok !== false), foot: channels.mac_imessage?.fda_ok === false ? <span className="pill warn">Needs FDA</span> : <span className="pill">macOS</span>, icon: <Smartphone size={18} /> },
              { id: "linq", name: "iMessage (Linq)", desc: linq.from_number ? `From ${linq.from_number}` : "Native iMessage webhook & allowlist", ready: Boolean(linq.configured), foot: pendingSenders.length > 0 ? <span className="pill warn">{pendingSenders.length} pending sender</span> : <span className="pill">HTTPS tunnel</span>, icon: <MessageCircle size={18} /> },
              { id: "twilio_sms", name: "SMS & Voice (Twilio)", desc: "Programmable SMS & delegated voice", ready: Boolean(channels.twilio_sms?.configured || channels.twilio_sms?.connected), foot: <span className="pill">Env + HTTPS</span>, icon: <Phone size={18} /> },
            ])}
          </div>
        )}

        {subTab === "apps" && (
          <div className="stack" style={{ gap: 18 }}>
            {!kagehaReachable ? <div className="card"><p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime to manage OAuth accounts and MCP servers.</p></div> : (
              <>
                {renderTiles("app", [
                  { id: "gmail", name: "Gmail", ready: connectedGmail.length > 0, desc: connectedGmail.length ? connectedGmail.map((a) => a.email).join(", ") : "Read, draft & send email via OAuth", icon: <Mail size={18} /> },
                  { id: "google-calendar", name: "Google Calendar", ready: Boolean(prov("google-calendar").connected), desc: prov("google-calendar").email || "Availability & event sync", icon: <Calendar size={18} /> },
                  { id: "google-drive", name: "Google Drive", ready: Boolean(prov("google-drive").connected), desc: prov("google-drive").email || "Search & reference cloud docs", icon: <HardDrive size={18} /> },
                  { id: "social", name: "Instagram & Meta", ready: socialAccounts.length > 0, desc: socialAccounts.length ? `${socialAccounts.length} account(s) linked` : "Comments, DMs, publishing & insights", icon: <Instagram size={18} /> },
                  { id: "shopify", name: "Shopify", ready: Boolean(shopify.stores?.length), desc: shopify.stores?.length ? shopify.stores.map((s: any) => s.shop).join(", ") : "Products, inventory & orders", icon: <ShoppingBag size={18} /> },
                  { id: "github", name: "GitHub", ready: Boolean(prov("github").connected), desc: prov("github").email || prov("github").handle || "Repos, issues & PRs (OAuth or PAT)", icon: <Link2 size={18} /> },
                  { id: "linkedin", name: "LinkedIn", ready: Boolean(prov("linkedin").connected), desc: prov("linkedin").email || "Profile & publishing via OAuth", icon: <Globe size={18} /> },
                  { id: "twitter", name: "X (Twitter)", ready: Boolean(prov("twitter").connected), desc: prov("twitter").handle || "Timeline & posting via OAuth 2.0", icon: <Globe size={18} /> },
                ])}
                <Card title="MCP Tool Servers" icon={<Server size={16} />} right={<button type="button" className="btn primary sm" onClick={() => setDrawer("mcp")}><Plus size={14} /> Add MCP Server</button>}>
                  {!mcpServers.length ? <p className="muted" style={{ margin: 0 }}>No external MCP servers yet. Yori can build and register them automatically, or add one here.</p> : mcpServers.map((s: any) => (
                    <div className="list-item between" key={s.name}>
                      <div>
                        <div className="row" style={{ gap: 6 }}><strong>{s.name}</strong><span className="pill">{s.transport || "http"}</span>{s.enabled !== false && <span className="pill ok">Enabled</span>}</div>
                        <div className="subtle mono" style={{ marginTop: 2 }}>{s.url || [s.command, ...(s.args || [])].join(" ")}</div>
                      </div>
                      <div className="row" style={{ gap: 6 }}>
                        <button type="button" className="btn sm" onClick={() => { set("mcpKeyName", ""); set("mcpKeyVal", ""); setDrawer(`mcp_keys:${s.name}`); }}><KeyRound size={13} /> Keys</button>
                        <button type="button" className="btn ghost icon-only" title="Remove MCP server" disabled={busy !== null} onClick={() => run(`mcp_del:${s.name}`, () => apiSend(`/api/desk/kageha/mcp/${encodeURIComponent(s.name)}`, "DELETE"), `Removed MCP server ${s.name}.`)}><Trash2 size={14} /></button>
                      </div>
                    </div>
                  ))}
                </Card>
              </>
            )}
          </div>
        )}

        {subTab === "monitoring" && (
          <div className="stack" style={{ gap: 16 }}>
            <Card title="Background Monitoring (Explicit Opt-In)" icon={<Eye size={16} />} desc="Toggle Email or Calendar monitoring explicitly below; disabling immediately cancels queued checks.">
              {!kagehaReachable ? <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime.</p> : [
                { kind: "email" as const, title: "Email Watch", desc: "Watch replies for open follow-ups; silent when nothing needs you.", key: "monEmail", cadKey: "cadEmail" },
                { kind: "calendar" as const, title: "Calendar Watch", desc: "Watch schedule changes for commitments and availability.", key: "monCal", cadKey: "cadCal" },
              ].map((m) => {
                const active = monitors.find((x) => x.source_kind === m.kind && x.enabled);
                const fmtTs = (sec?: number | null) => sec ? new Date(sec * 1000).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }) : null;
                const [lastChecked, nextCheck] = [fmtTs(active?.last_checked_at), fmtTs(active?.next_check_at)];
                return (
                  <div className="list-item between" key={m.kind}>
                    <div style={{ flex: 1, minWidth: 220 }}>
                      <div className="row" style={{ gap: 8 }}>
                        <strong>{m.title}</strong>
                        <span className={`pill ${!active ? "" : active.last_error ? "warn" : "ok"}`}>{!active ? "Off" : `${active.last_error ? "Error" : "Active"} (${active.account_id})`}</span>
                        {active && <span className="pill tabular">Every {Math.round((active.cadence_secs || Number(v(m.cadKey, "300"))) / 60)}m</span>}
                      </div>
                      <div className="subtle" style={{ marginTop: 2 }}>{m.desc}</div>
                      {active && <div className="subtle tabular" style={{ marginTop: 4 }}>{active.resolved_email ? `${active.resolved_email} · ` : ""}Last check: {lastChecked ? `${lastChecked}${active.last_result ? ` (${active.last_result})` : ""}` : "Waiting for first check"}{nextCheck ? ` · Next: ${nextCheck}` : ""}</div>}
                      {active?.last_error && <div className="subtle" role="alert" style={{ marginTop: 4, color: "var(--danger)" }}>Last error: {active.last_error}</div>}
                    </div>
                    <div className="row">
                      {!active ? (
                        <>
                          <input style={{ width: 120 }} aria-label={`${m.title} account`} placeholder="primary" value={v(m.key, "primary")} onChange={(e) => set(m.key, e.target.value)} />
                          <select aria-label={`${m.title} cadence`} style={{ width: 92 }} value={v(m.cadKey, "300")} onChange={(e) => set(m.cadKey, e.target.value)}>{[["300", "5 min"], ["900", "15 min"], ["1800", "30 min"], ["3600", "60 min"]].map(([valOpt, lbl]) => <option key={valOpt} value={valOpt}>{lbl}</option>)}</select>
                        </>
                      ) : <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`mon_now:${m.kind}`, async () => { const res = await apiSend<any>("/api/desk/kageha/monitoring", "POST", { source_kind: m.kind, account_id: active.account_id, enabled: true, cadence_secs: active.cadence_secs || 300, run_now: true }); onNotice(`Checked ${m.kind} (${active.resolved_email || active.account_id}): ${res?.checked_result || "ok"}.`); })}>Check Now</button>}
                      <Switch checked={Boolean(active)} label={`Toggle ${m.title}`} disabled={busy !== null} onClick={() => run(`mon:${m.kind}`, async () => {
                        const [acct, cad] = [(active ? active.account_id : v(m.key, "primary")).trim() || "primary", Number(v(m.cadKey, String(active?.cadence_secs || 300))) || 300];
                        const res = await apiSend<any>("/api/desk/kageha/monitoring", "POST", { source_kind: m.kind, account_id: acct, enabled: !active, cadence_secs: cad });
                        onNotice(!active ? `Enabled ${m.kind} watch (${acct}, every ${Math.round(cad / 60)}m).` : `Disabled ${m.kind} watch (${res.cancelled_wakeups || 0} wakeup(s) cancelled).`);
                      })} />
                    </div>
                  </div>
                );
              })}
            </Card>

            <div className="card between">
              <div><div className="card-title"><Globe size={16} style={{ color: "var(--accent)" }} /> Public HTTPS Ingress</div><div className="subtle mono" style={{ marginTop: 4 }}>{publicUrl}</div></div>
              <div className="row">
                <span className={`pill ${isHttps ? "ok" : "warn"}`}>{tunnel?.active ? (tunnel.stable ? "Tunnel · Stable" : "Tunnel · Ephemeral") : isHttps ? "HTTPS Ready" : "Localhost Only"}</span>
                <button type="button" className="btn sm" onClick={() => setDrawer("tunnel")}>Manage Tunnel</button>
              </div>
            </div>
          </div>
        )}
      </div>

      <Drawer open={drawer !== null} title={drawerTitle} subtitle={drawerSub} onClose={() => setDrawer(null)}>
        {activeChannelForm && (
          <>
            {activeChannelForm.id === "whatsapp_qr" && wa.sidecar_available === false && (
              <div className="subcard stack" style={{ marginBottom: 12, borderColor: "var(--warn)", gap: 6 }}>
                <strong style={{ fontSize: 13 }}>WhatsApp QR Sidecar Not Installed</strong>
                <p className="muted" style={{ margin: 0, fontSize: 12.5 }}>{wa.sidecar_error}</p>
                <CopyRow text="npm --prefix sidecars/whatsapp-qr install" label="install command" onNotice={onNotice} />
              </div>
            )}
            {activeChannelForm.id === "twilio_sms" && !channels.twilio_sms?.configured && (
              <div className="subcard stack" style={{ marginBottom: 12, gap: 6 }}>
                <strong style={{ fontSize: 13 }}>Configure Twilio via Environment</strong>
                <p className="muted" style={{ margin: 0, fontSize: 12.5 }}>Set <code>TWILIO_ACCOUNT_SID</code>, <code>TWILIO_AUTH_TOKEN</code>, and <code>TWILIO_SMS_FROM</code> in <code>~/.yori/.env</code> and point your Twilio webhook to:</p>
                <CopyRow text={`${publicUrl}/hooks/twilio/sms`} label="Twilio SMS webhook" onNotice={onNotice} />
              </div>
            )}
            <ChannelDrawer def={activeChannelForm} ch={channels[activeChannelForm.id] || {}} publicUrl={publicUrl} f={f} set={set} defaults={defaults} v={v} busy={busy} run={run} onNotice={onNotice} pendingSenders={pendingSenders} onStartVerify={(chId, acct) => {
              set("vChannel", chId);
              if (acct) set("vAcct", acct);
              if (chId === "telegram" && Array.isArray(tg.allowed_chat_ids) && tg.allowed_chat_ids[0]) set("vPeer", String(tg.allowed_chat_ids[0]));
              if (chId === "whatsapp_qr" && wa.me) set("vPeer", `+${String(wa.me).split(":")[0].replace(/^\+/, "")}`);
              setDrawer("verify_link");
            }} />
          </>
        )}

        {drawer === "verify_link" && (() => {
          const configuredDefault = tg.configured ? "telegram" : wa.connected ? "whatsapp_qr" : emailCh.configured ? "email" : channels.mac_imessage?.configured ? "mac_imessage" : linq.configured ? "linq" : "telegram";
          const sel = v("vChannel", configuredDefault);
          const peerMeta: Record<string, [string, string, string]> = {
            telegram: ["Your Numeric Telegram Chat ID", "e.g. 6747089457", "Message @userinfobot on Telegram to get your numeric chat ID (not @username)."],
            email: ["Your Personal Email Address", "you@example.com", "Must match the sender address you email your Yori inbox from."],
            whatsapp_qr: ["Your WhatsApp Phone Number", "+15551234567", "Include country code (e.g. +1…). For self-chat, use your own WhatsApp number."],
            linq: ["Your iMessage Phone or Apple ID", "+15551234567", "The phone number or iCloud email you will text your Linq number from."],
            twilio_sms: ["Your Mobile Phone Number", "+15551234567", "E.164 format including country code."],
            mac_imessage: ["Your iMessage Handle", "+15551234567 or you@icloud.com", "The handle used in macOS Messages.app."],
          };
          const [peerLabel, peerPh, peerTip] = peerMeta[sel] || ["Phone Number or Chat ID", "+15551234567", ""];
          const selConfigured = sel === "telegram" ? Boolean(tg.configured) : sel === "whatsapp_qr" ? Boolean(wa.connected) : sel === "email" ? Boolean(emailCh.configured) : sel === "linq" ? Boolean(linq.configured) : sel === "mac_imessage" ? Boolean(channels.mac_imessage?.configured) : Boolean(channels.twilio_sms?.configured);
          return (
            <div className="stack">
              {!selConfigured && (
                <div className="subcard between" style={{ borderColor: "var(--warn)", gap: 8 }}>
                  <span style={{ fontSize: 12.5 }}>Configure <strong>{channelLabel(sel)}</strong> first before generating a verification code.</span>
                  <button type="button" className="btn sm primary" onClick={() => setDrawer(sel === "mac_imessage" ? "mac_bridge" : sel)}>Configure</button>
                </div>
              )}
              <form className="stack" onSubmit={submit(() => { if (!v("vPeer").trim()) return onError("Enter your phone number, email, or chat ID."); void run("challenge", async () => { const res = await apiSend<any>("/api/desk/links/challenge", "POST", { channel_id: sel, provider_account: v("vAcct").trim(), peer_id: v("vPeer").trim(), conversation_kind: "private" }); setChallenge(res); onNotice(res.instruction); }); })}>
                <FieldList f={f} set={set} specs={[
                  { k: "vChannel", l: "Channel", t: "select", def: configuredDefault, opts: [["telegram", "Telegram"], ["whatsapp_qr", "WhatsApp"], ["email", "Email (Dedicated Agent Address)"], ["mac_imessage", "Mac Messages"], ["linq", "iMessage (Linq)"], ["twilio_sms", "SMS (Twilio)"]] },
                  { k: "vPeer", l: peerLabel, ph: peerPh },
                  { k: "vAcct", l: "Bot / Number Account (optional)", ph: "Leave blank to match automatically" },
                ]} />
                {peerTip && <div className="subtle" style={{ fontSize: 12 }}>{peerTip}</div>}
                <button type="submit" className="btn primary" disabled={busy !== null}>Generate Verification Code</button>
              </form>
              {challenge && (
                <div className="subcard stack" style={{ borderColor: "var(--accent)", gap: 8 }}>
                  {challenge.deep_link && <a className="btn primary" href={challenge.deep_link} target="_blank" rel="noreferrer" style={{ justifyContent: "center" }}><Send size={14} /> Open in Telegram (1-Tap Verify)</a>}
                  <div className="subtle">Or reply from your private chat:</div>
                  <CopyRow text={`verify ${challenge.code}`} label="verification command" strong onNotice={onNotice} />
                  <div className="subtle">Single-use · expires {new Date(challenge.expires_at).toLocaleTimeString()}</div>
                </div>
              )}
            </div>
          );
        })()}

        {drawer === "tunnel" && (
          <div className="stack">
            {mode === "local" && (
              <div className="subcard stack">
                {!tunnel?.active && !tunnel?.available?.tailscale && !tunnel?.available?.cloudflared ? (
                  <div className="stack" style={{ gap: 8 }}>
                    <strong style={{ fontSize: 13 }}>No tunnel binary detected</strong>
                    <p className="muted" style={{ margin: 0, fontSize: 12.5 }}>Install <code>cloudflared</code> or enable Tailscale Funnel for 1-click HTTPS webhooks (Telegram polling &amp; Google OAuth do not need a tunnel):</p>
                    <CopyRow text="brew install cloudflared" label="install cloudflared" onNotice={onNotice} />
                  </div>
                ) : (
                  <div className="row">
                    {tunnel?.active ? <button type="button" className="btn danger" disabled={busy !== null} onClick={() => run("t_stop", async () => { setTunnel((await apiSend<any>("/api/desk/tunnel/stop", "POST")).tunnel); }, "Stopped HTTPS tunnel.")}>Stop Tunnel</button> : (
                      <>
                        {tunnel?.available?.tailscale && <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("t_ts", async () => { const r = await apiSend<any>("/api/desk/tunnel/start", "POST", { provider: "tailscale_funnel" }); setTunnel(r.tunnel); onNotice(`Tunnel active: ${r.url}`); })}>Tailscale Funnel (Stable)</button>}
                        {tunnel?.available?.cloudflared && <button type="button" className="btn" disabled={busy !== null} onClick={() => run("t_cf", async () => { const r = await apiSend<any>("/api/desk/tunnel/start", "POST", { provider: "cloudflared_quick" }); setTunnel(r.tunnel); onNotice(`Tunnel active: ${r.url}`); })}>Cloudflare Quick (Ephemeral)</button>}
                      </>
                    )}
                  </div>
                )}
                {!tunnel?.active && tunnel?.available?.cloudflared && (
                  <div className="stack" style={{ paddingTop: 8, borderTop: "1px solid var(--border)" }}>
                    <span className="subtle" style={{ fontSize: 12 }}>Quick Tunnel URLs reset on Yori restart. Use a Named Tunnel or Tailscale Funnel for a permanent webhook URL.</span>
                    <FieldList f={f} set={set} specs={[{ k: "cfToken", l: "Cloudflare Tunnel Token", t: "password", ph: "Named Cloudflare Tunnel Token" }, { k: "cfDomain", l: "Assigned HTTPS URL", ph: "https://yori.yourdomain.com" }]} />
                    <button type="button" className="btn sm" disabled={busy !== null || !v("cfToken").trim() || !v("cfDomain").trim()} onClick={() => run("t_cfn", async () => { const r = await apiSend<any>("/api/desk/tunnel/start", "POST", { provider: "cloudflared_token", token: v("cfToken"), public_url: v("cfDomain") }); setTunnel(r.tunnel); onNotice(`Named tunnel active: ${r.url}`); })}>Start Named Tunnel</button>
                  </div>
                )}
              </div>
            )}
            <form className="stack" onSubmit={submit(() => void run("pub", () => apiSend("/api/desk/settings", "PUT", { public_url: v("publicUrl").trim() }), "Saved Public URL."))}>
              <FieldList f={f} set={set} defaults={defaults} specs={[{ k: "publicUrl", l: "Public Base URL", ph: "https://yori.yourdomain.com" }]} />
              <button type="submit" className="btn primary" disabled={busy !== null}>Save Public URL</button>
            </form>
          </div>
        )}

        {drawer === "mac_bridge" && (
          <div className="stack">
            {mode === "local" && (
              <div className="subcard stack" style={{ gap: 8 }}>
                <strong style={{ fontSize: 13 }}>Local macOS Messages.app (Recommended)</strong>
                {channels.mac_imessage?.fda_ok === false && <div className="subtle" style={{ color: "var(--warn)" }}>{channels.mac_imessage.fda_error}</div>}
                <p className="muted" style={{ margin: 0, fontSize: 12.5 }}>Add <code>YORI_MAC_MESSAGES=1</code> to <code>~/.yori/.env</code> (or run <code>yori init</code>), restart Yori, and grant <strong>Full Disk Access</strong> + <strong>Automation → Messages</strong> in macOS System Settings → Privacy &amp; Security.</p>
                <CopyRow text="YORI_MAC_MESSAGES=1" label="env setting" onNotice={onNotice} />
              </div>
            )}
            <details open={mode === "hub"}>
              <summary className="subtle" style={{ cursor: "pointer", fontSize: 12.5 }}>Remote Hub relay (<code>yori mac-bridge</code>)</summary>
              <div className="stack" style={{ marginTop: 10 }}>
                <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("bridge", async () => { const r = await apiSend<any>("/api/hub/bridge/token", "POST"); setBridgeToken(`YORI_HUB_URL=${r.hub_url} YORI_BRIDGE_TOKEN=${r.bridge_token} yori mac-bridge`); })}>Generate Bridge Command</button>
                {bridgeToken && <CopyRow text={bridgeToken} label="bridge command" onNotice={onNotice} />}
              </div>
            </details>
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
                      {a.connected && <div className="row"><input style={{ flex: 1 }} placeholder="Label (e.g. personal)" value={f[`lbl_${a.id}`] ?? a.label ?? ""} onChange={(e) => set(`lbl_${a.id}`, e.target.value)} /><button type="button" className="btn sm" onClick={() => run(`gml:${a.id}`, () => kagehaInt(`${base}/label`, "PUT", { label: (f[`lbl_${a.id}`] ?? "").trim() }), "Updated Gmail label.")}>Save Label</button></div>}
                    </div>
                  );
                })}
                <div className="between" style={{ marginTop: 10 }}>
                  <FieldList f={f} set={set} specs={[{ k: "gmailSend", l: "Include send scope", t: "checkbox", def: true, fontSize: 12.5 }]} />
                  <button type="button" className="btn sm" onClick={() => run("gm2", async () => { const r = await kagehaInt("gmail/accounts", "POST"); openOAuth(r, `/api/desk/kageha/integrations/gmail/accounts/${r.account}/sign-in`, "Gmail"); })}>+ Add Account</button>
                </div>
              </div>
            )}
            <div className="subcard stack">
              <div className="between">
                <strong style={{ fontSize: 13 }}>Google OAuth Client</strong>
                <div className="row">
                  <a className="btn ghost sm" href="https://console.cloud.google.com/apis/credentials" target="_blank" rel="noreferrer">Google Console</a>
                  {defaultsAvail.gmail && <button type="button" className="btn sm" onClick={() => run("def_gm", () => apiSend("/api/desk/integrations/gmail/apply-defaults", "POST"), "Applied Google OAuth defaults.")}>Use Defaults</button>}
                </div>
              </div>
              <div className="subtle" style={{ fontSize: 12 }}>Google OAuth works directly on <code>http://127.0.0.1:4141</code> without an HTTPS tunnel.</div>
              <CopyRow text={`${integrationBase}/gmail/callback`} label="Redirect URI" onNotice={onNotice} />
              {oauthSetupCard("", "gm_s", "gmail/setup", [{ k: "gmCid", l: "Google Client ID", ph: "Google Client ID" }, { k: "gmSec", l: "Google Client Secret", t: "password", ph: "Google Client Secret" }], "gmSec", () => ({ client_id: v("gmCid").trim(), client_secret: v("gmSec").trim(), redirect_uri: `${integrationBase}/gmail/callback` }), "Saved Google OAuth setup.", "Save Google OAuth", true, undefined, !v("gmCid").trim())}
            </div>
            <div className="subcard stack">
              <div className="between"><strong style={{ fontSize: 13 }}>Gmail Email-to-Assistant Pairing</strong><span className={`pill ${emailCmd.state === "enabled" ? "ok" : emailCmd.state === "reconnect" ? "warn" : ""}`}>{emailCmd.state || "unconfigured"}</span></div>
              {emailCmd.mailbox_email && emailCmd.owner_email && <div className="subtle">Paired: <strong>{emailCmd.owner_email}</strong> → <strong>{emailCmd.mailbox_email}</strong>{emailCmd.held ? ` · ${emailCmd.held} held` : ""}</div>}
              {emailCmd.error && <div className="subtle" style={{ color: "var(--warn)" }}>{emailCmd.error}</div>}
              {Array.isArray(emailCmd.accounts) && emailCmd.accounts.length >= 2 ? (
                <FieldList f={f} set={set} defaults={defaults} specs={[
                  { k: "pairMailbox", l: "Dedicated Agent Gmail (with send scope)", t: "select", opts: [["", "Choose agent mailbox…"], ...emailCmd.accounts.map((a: any) => [a.id, `${a.email}${a.send_enabled ? "" : " (needs send scope)"}`]) as [string, string][]] },
                  { k: "pairOwner", l: "Your Owner Gmail", t: "select", opts: [["", "Choose owner Gmail…"], ...emailCmd.accounts.map((a: any) => [a.id, a.email]) as [string, string][]] },
                ]} />
              ) : <p className="subtle" style={{ margin: 0 }}>Sign in to two Gmail accounts above (your personal Gmail + a dedicated agent Gmail with send scope) to enable native Gmail email commands.</p>}
              <div className="row">
                {emailCmd.state !== "enabled" ? (
                  <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => run("em_on", async () => { if (v("pairMailbox").trim() && v("pairOwner").trim()) await apiSend("/api/desk/kageha/email-commands", "POST", { op: "configure", mailbox: v("pairMailbox").trim(), owner: v("pairOwner").trim() }); await apiSend("/api/desk/kageha/email-commands", "POST", { op: "enable" }); }, "Enabled Gmail email-to-assistant commands.")}>Enable Email Commands</button>
                ) : <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("em_off", () => apiSend("/api/desk/kageha/email-commands", "POST", { op: "pause" }), "Paused Gmail email commands.")}>Pause</button>}
              </div>
            </div>
          </div>
        )}

        {drawer === "social" && (
          <div className="stack">
            {socialAccounts.length > 0 && <div className="subcard"><strong style={{ fontSize: 13 }}>Connected Accounts</strong>{socialAccounts.map((a) => <div className="list-item" key={a.key}><strong>{a.username || a.name || a.key}</strong><div className="subtle">{a.provider}</div></div>)}</div>}
            <p className="subtle" style={{ margin: 0 }}>Account health-check and disconnect actions require Kageha native social lifecycle endpoints (currently setup/connect only).</p>
            <div className="row">{(["instagram", "meta"] as const).map((p) => <button key={p} type="button" className={`btn sm ${p === "instagram" ? "primary" : ""}`} onClick={() => run(`c_${p}`, async () => openOAuth(await kagehaInt(`${p}/connect`), `/api/desk/kageha/integrations/${p}/sign-in`, p))}>Connect {p === "instagram" ? "Instagram" : "Meta"}</button>)}</div>
            {oauthSetupCard("Instagram App", "ig_s", "instagram/setup", [{ k: "igClientId", l: "Instagram App ID", ph: "Instagram App ID" }, { k: "igSec", l: "App Secret", t: "password", ph: "App Secret" }, { k: "igVerify", l: "Webhook Verify Token (optional)", ph: "Webhook Verify Token (optional)" }], "igSec", () => ({ client_id: v("igClientId").trim(), client_secret: v("igSec").trim(), webhook_verify_token: v("igVerify").trim() || undefined, api_version: v("igVer", "v25.0"), redirect_uri: `${integrationBase}/instagram/callback`, features: f.igFeats }), "Saved Instagram setup.", "Save Instagram Setup", true, checkGrid("igFeats", IG_FEATURES), !v("igClientId").trim())}
            {oauthSetupCard("Meta / Facebook App", "meta_s", "meta/setup", [{ k: "metaClientId", l: "Meta App ID", ph: "Meta App ID" }, { k: "metaSec", l: "App Secret", t: "password", ph: "App Secret" }, { k: "metaConfigId", l: "Login Config ID", ph: "Login Config ID" }, { k: "metaVerify", l: "Webhook Verify Token (optional)", ph: "Webhook Verify Token (optional)" }], "metaSec", () => ({ client_id: v("metaClientId").trim(), client_secret: v("metaSec").trim(), config_id: v("metaConfigId").trim(), webhook_verify_token: v("metaVerify").trim() || undefined, api_version: "v25.0", redirect_uri: `${integrationBase}/meta/callback` }), "Saved Meta setup.", "Save Meta Setup", false, undefined, !v("metaClientId").trim())}
          </div>
        )}

        {drawer === "shopify" && (
          <div className="stack">
            {Array.isArray(shopify.stores) && shopify.stores.length > 0 && <div className="subcard"><strong style={{ fontSize: 13 }}>Connected Stores</strong>{shopify.stores.map((s: any) => <div className="list-item" key={s.shop}><strong>{s.shop}</strong></div>)}</div>}
            <p className="subtle" style={{ margin: 0 }}>Store health-check and disconnect actions require Kageha native Shopify lifecycle endpoints (currently setup/connect only).</p>
            <form className="subcard row" onSubmit={submit(() => { if (!v("shopDomain").trim()) return; void run("sh_c", async () => { const r = await kagehaInt("shopify/connect", "POST", { shop: v("shopDomain").trim() }); if (r.connected) set("shopDomain", ""); openOAuth(r, "/api/desk/kageha/integrations/shopify/sign-in", v("shopDomain").trim()); }); })}>
              <input style={{ flex: 1 }} placeholder="your-store.myshopify.com" value={v("shopDomain")} onChange={(e) => set("shopDomain", e.target.value)} />
              <button type="submit" className="btn primary sm" disabled={busy !== null || !v("shopDomain").trim()}>Connect</button>
            </form>
            {oauthSetupCard("Shopify App", "sh_s", "shopify/setup", [{ k: "shopClientId", l: "Client ID", ph: "Client ID" }, { k: "shopSec", l: "Client Secret", t: "password", ph: "Client Secret" }, { k: "shopMode", l: "Mode", t: "select", opts: [["oauth", "OAuth App"], ["client_credentials", "Client Credentials"]] }, { k: "shopVer", l: "API Version", ph: "2026-07" }], "shopSec", () => ({ client_id: v("shopClientId").trim(), client_secret: v("shopSec").trim(), api_version: v("shopVer", "2026-07"), mode: v("shopMode", "oauth"), scopes: f.shopScopes, redirect_uri: `${integrationBase}/shopify/callback` }), "Saved Shopify setup.", "Save Shopify Setup", true, checkGrid("shopScopes", SHOP_SCOPES), !v("shopClientId").trim())}
          </div>
        )}

        {activeOther && (
          <div className="stack">
            <p className="muted" style={{ marginTop: 0 }}>{activeOther.note}</p>
            <CopyRow text={`${integrationBase}/${activeOther.id}/callback`} label="Callback URL" onNotice={onNotice} />
            {activeOther.token && <FieldList f={f} set={set} specs={[{ k: `tok_${activeOther.id}`, l: "Personal Access Token", t: "password", ph: "ghp_..." }]} />}
            <div className="row">
              <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run(`conn:${activeOther.id}`, async () => { const tok = v(`tok_${activeOther.id}`).trim(); openOAuth(await kagehaInt(`${activeOther.id}/connect`, "POST", tok ? { token: tok } : {}), `/api/desk/kageha/integrations/${activeOther.id}/sign-in`, activeOther.label); })}><Check size={14} /> Connect {activeOther.label}</button>
              <a className="btn sm" href={activeOther.consoleUrl} target="_blank" rel="noreferrer">Developer Console</a>
            </div>
            {oauthSetupCard("Custom OAuth Credentials (optional)", `set:${activeOther.id}`, `${activeOther.id}/setup`, [{ k: `cid_${activeOther.id}`, l: "Client ID", ph: "Client ID" }, { k: `csec_${activeOther.id}`, l: "Client Secret", t: "password", ph: "Client Secret" }], `csec_${activeOther.id}`, async () => ({ client_id: v(`cid_${activeOther.id}`).trim(), client_secret: v(`csec_${activeOther.id}`).trim(), redirect_uri: `${integrationBase}/${activeOther.id}/callback`, ...(activeOther.id === "twitter" ? { expected_revision: (await api<any>("/api/desk/kageha/integrations/twitter/setup").catch(() => ({ revision: 0 }))).revision || 0 } : {}) }), `Saved ${activeOther.label} credentials.`, "Save OAuth Credentials", false)}
          </div>
        )}

        {drawer === "mcp" && (
          <form className="stack" onSubmit={submit(() => void run("mcp_add", async () => {
            if (v("mcpJson").trim()) { await apiSend("/api/desk/kageha/mcp", "POST", { json: v("mcpJson").trim() }); set("mcpJson", ""); }
            else {
              const payload: Record<string, unknown> = { name: v("mcpName").trim(), transport: v("mcpTransport", "http"), enabled: true };
              if (payload.transport === "http") payload.url = v("mcpUrl").trim();
              else { payload.command = v("mcpCmd").trim(); payload.args = v("mcpArgs").split(" ").map((s: string) => s.trim()).filter(Boolean); }
              await apiSend("/api/desk/kageha/mcp", "POST", payload);
              ["mcpName", "mcpUrl", "mcpCmd", "mcpArgs"].forEach((k) => set(k, ""));
            }
            setDrawer(null);
          }, "Saved MCP server."))}>
            <FieldList f={f} set={set} specs={[
              { k: "mcpName", l: "Server Name", ph: "e.g. notion" },
              { k: "mcpTransport", l: "Transport", t: "select", def: "http", opts: [["http", "HTTP / Streamable"], ["stdio", "Local Stdio Command"]] },
              { k: "mcpUrl", l: "Server URL", ph: "https://...", when: v("mcpTransport", "http") === "http" },
              { k: "mcpCmd", l: "Command", ph: "python3 / npx", when: v("mcpTransport", "http") !== "http" },
              { k: "mcpArgs", l: "Arguments", ph: "Arguments", when: v("mcpTransport", "http") !== "http" },
              { k: "mcpJson", l: "Or Paste JSON Config", t: "textarea", ph: '{"mcpServers": {...}}' },
            ]} />
            <button type="submit" className="btn primary" disabled={busy !== null}><CheckCircle2 size={14} /> Save MCP Server</button>
          </form>
        )}

        {drawer?.startsWith("mcp_keys:") && (() => {
          const target = drawer.slice(9);
          return (
            <form className="stack" onSubmit={submit(() => {
              if (!v("mcpKeyName").trim() || !v("mcpKeyVal").trim()) return;
              void run("mcp_k", async () => { await apiSend("/api/desk/kageha/mcp", "POST", { name: target, env: { [v("mcpKeyName").trim()]: v("mcpKeyVal").trim() }, enabled: true }); set("mcpKeyName", ""); set("mcpKeyVal", ""); setDrawer(null); }, `Saved encrypted secret for ${target} and activated MCP server.`);
            })}>
              <p className="muted" style={{ marginTop: 0 }}>Enter an API key or env variable for <code>{target}</code>. Encrypted into Kageha's <code>vault.key</code> store and never echoed in chat.</p>
              <FieldList f={f} set={set} specs={[{ k: "mcpKeyName", id: "mcp-env-key", l: "Environment Variable Name", ph: "e.g. LINEAR_API_KEY or NOTION_TOKEN" }, { k: "mcpKeyVal", id: "mcp-env-val", l: "Secret Value", t: "password", ph: "Paste secret key…" }]} />
              <button type="submit" className="btn primary" disabled={busy !== null || !v("mcpKeyName").trim() || !v("mcpKeyVal").trim()}><KeyRound size={14} /> {busy === "mcp_k" ? "Saving & Connecting…" : "Save Secret & Activate"}</button>
            </form>
          );
        })()}
      </Drawer>
    </div>
  );
}
