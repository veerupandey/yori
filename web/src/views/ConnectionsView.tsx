import React, { useCallback, useEffect, useState } from "react";
import {
  AlertTriangle, Bell, BellOff, Calendar, Check, CheckCircle2, ContactRound, Eye, Globe, HardDrive, KeyRound,
  Link2, Mail, MessageCircle, MessageSquare, Phone, Plus, Send, Server, ShieldCheck, Smartphone, Star, Trash2, Unlink, UserPlus,
} from "lucide-react";
import { api, apiSend, channelLabel, formatShortDateTime, friendlyDeliveryStatus, isLoopbackHost, mcpServerBadge, toMs, useFields, useRun, validateMcpReceipt, VerifiedChannelLink, watcherHealth } from "../api";
import { downloadYoriContactCard } from "../components/contactCard";
import { Drawer } from "../components/Drawer";
import { Card, CopyRow, FieldList, FieldSpec, StatusBox, Switch, TabBar } from "../components/UiKit";

export type ConnectionsSubTab = "messaging" | "apps" | "monitoring";
interface TunnelInfo { available?: { cloudflared?: boolean; tailscale?: boolean }; active?: boolean; url?: string | null; stable?: boolean; }
interface PushSub { id: string; label?: string; created_at?: number; }
interface PushTest { ok?: boolean; delivery_state?: string; suppression_reason?: string | null; provider_receipt?: string | null; }
interface InvitedMember { id: string; slug: string; status: string; created_at: number; claimed?: boolean; }
interface DeskInvitesState {
  enabled: boolean; can_invite: boolean; provisioner_ready: boolean;
  invite_quota: number; invites_used: number; invites_remaining: number;
  invited: InvitedMember[];
}
interface Props {
  mode: "local" | "hub"; subTab: ConnectionsSubTab; onSubTabChange: (t: ConnectionsSubTab) => void;
  externalDrawer?: string | null; onClearExternalDrawer?: () => void; links: VerifiedChannelLink[];
  preferredLinkId: string | null; monitors: any[]; channels: Record<string, any>; integrations: Record<string, any>;
  publicUrl: string; kagehaReachable: boolean; onUpdated: () => Promise<void>; onRefreshChannels?: () => Promise<void>; onNotice: (msg: string) => void; onError: (msg: string) => void;
}
interface ChannelFormDef {
  id: string; title: string; sub: string; status?: (ch: any) => [string, string, string, string];
  fields: (v: (k: string, d?: string) => string, ch: any, pub: string) => FieldSpec[];
  save?: { tag: string; label: string; endpoint: string; clear?: string[]; disabled?: (v: (k: string, d?: string) => string) => boolean; body: (v: (k: string, d?: string) => string, f: Record<string, any>, defs: Record<string, any>) => Record<string, unknown>; okMsg: (res: any) => string };
  verify?: { when: (ch: any) => boolean; label: string; channel: string; acct?: (ch: any) => string };
}

const OTHER_PROVIDERS = [
  { id: "google-calendar", label: "Google Calendar", sub: "OAuth setup and connection", consoleUrl: "https://console.cloud.google.com/apis/credentials", note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.", token: false },
  { id: "google-drive", label: "Google Drive", sub: "OAuth setup and connection", consoleUrl: "https://console.cloud.google.com/apis/credentials", note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.", token: false },
  { id: "github", label: "GitHub", sub: "OAuth App or Personal Access Token", consoleUrl: "https://github.com/settings/developers", note: "Connect with an OAuth App or paste a Personal Access Token directly.", token: true },
] as const;

const DRAWER_META: Record<string, [string, string]> = {
  verify_link: ["Link a Private Channel", "One-time proof-of-possession verification"],
  tunnel: ["Public HTTPS & Tunnel", "Required for webhooks and non-localhost OAuth"],
  mac_bridge: ["Mac Messages Bridge", "Relay macOS Messages.app to Yori"],
  gmail: ["Gmail & Email Commands", "Google OAuth accounts, labels, and inbox pairing"],
  mcp: ["Add MCP Server", "Connect external tools over HTTP, Stdio, or JSON"],
};

const PEER_META: Record<string, [string, string, string]> = {
  telegram: ["Your Numeric Telegram Chat ID", "e.g. 6747089457", "Message @userinfobot on Telegram to get your numeric chat ID (not @username)."],
  email: ["Your Personal Email Address", "you@example.com", "Must match the sender address you email your Yori inbox from."],
  whatsapp_qr: ["Your WhatsApp Phone Number", "+15551234567", "Include country code (e.g. +1…). For self-chat, use your own WhatsApp number."],
  linq: ["Your iMessage Phone or Apple ID", "+15551234567", "The phone number or iCloud email you will text your Linq number from."],
  twilio_sms: ["Your Mobile Phone Number", "+15551234567", "E.164 format including country code."],
  mac_imessage: ["Your iMessage Handle", "+15551234567 or you@icloud.com", "The handle used in macOS Messages.app."],
};

const CAP_MAP: Record<string, [string, boolean]> = {
  read: ["Read", false], read_metadata: ["Metadata", false], read_content: ["Read Content", false], search: ["Search", false],
  send: ["Send", true], list_events: ["List Events", false], list: ["List Files", false], repositories: ["Repositories", false],
  create_event: ["Write Events", true], update_event: ["Write Events", true], delete_event: ["Write Events", true], write_event: ["Write Events", true], write_events: ["Write Events", true],
};

const MONITOR_KINDS = [
  { kind: "email" as const, title: "Email Watch", desc: "Watch replies for open follow-ups; silent when nothing needs you.", key: "monEmail", cadKey: "cadEmail" },
  { kind: "calendar" as const, title: "Calendar Watch", desc: "Watch schedule changes for commitments and availability.", key: "monCal", cadKey: "cadCal" },
];

const fmtMonitorTs = (sec?: number | null) => formatShortDateTime(sec);
const submit = (fn: () => void) => (e: React.FormEvent) => { e.preventDefault(); fn(); };
const kagehaInt = <T = any>(path: string, method: "POST" | "PUT" | "DELETE" = "POST", body?: unknown) => apiSend<T>(`/api/desk/kageha/integrations/${path}`, method, body);

function validateVaultPath(raw: string): { ok: true; path: string } | { ok: false; error: string } {
  const trimmed = raw.trim();
  if (!trimmed) return { ok: false, error: "Enter a local Markdown vault folder path." };
  const stripped = trimmed.replace(/[\\/]+$/, "");
  if (!stripped || stripped === "~" || /^[a-zA-Z]:$/.test(stripped)) {
    return { ok: false, error: "Root or home directory (/ or ~) is not allowed — choose a specific vault folder." };
  }
  return { ok: true, path: trimmed };
}

const SubNotice = ({ title, warn, mb, body, copy, copyLabel, onNotice }: { title?: string; warn?: boolean; mb?: number; body: React.ReactNode; copy?: string; copyLabel?: string; onNotice?: (m: string) => void }) => (
  <div className="subcard stack" style={{ ...(mb ? { marginBottom: mb } : {}), ...(warn ? { borderColor: "var(--warn)" } : {}), gap: 6 }}>
    {title && <strong style={{ fontSize: 13 }}>{title}</strong>}
    <div className="muted" style={{ margin: 0, fontSize: 12.5 }}>{body}</div>
    {copy && onNotice && <CopyRow text={copy} label={copyLabel || title || "value"} onNotice={onNotice} />}
  </div>
);

function urlBase64ToUint8Array(b64: string): Uint8Array<ArrayBuffer> {
  const raw = window.atob((b64 + "=".repeat((4 - (b64.length % 4)) % 4)).replace(/-/g, "+").replace(/_/g, "/"));
  return Uint8Array.from(raw, (c) => c.charCodeAt(0));
}

const arrayBufferToBase64Url = (buf: ArrayBuffer | null) =>
  buf ? window.btoa(Array.from(new Uint8Array(buf), (b) => String.fromCharCode(b)).join("")).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "") : "";

async function subscriptionIdForEndpoint(endpoint: string): Promise<string | null> {
  const t = endpoint.trim();
  if (!t || typeof crypto === "undefined" || !crypto.subtle) return null;
  try { return Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(t))).slice(0, 8), (b) => b.toString(16).padStart(2, "0")).join("").toLowerCase(); } catch { return null; }
}

const applicationServerKeysMatch = (existing: ArrayBuffer | null | undefined, expected: Uint8Array) =>
  Boolean(existing) && new Uint8Array(existing!).length === expected.length && new Uint8Array(existing!).every((b, i) => b === expected[i]);

const browserPushLabel = () => {
  const ua = typeof navigator !== "undefined" ? navigator.userAgent : "";
  return /Edg\//.test(ua) ? "Browser Push (Edge)" : /Chrome\//.test(ua) && !/Chromium\//.test(ua) ? "Browser Push (Chrome)" : /Firefox\//.test(ua) ? "Browser Push (Firefox)" : /Safari\//.test(ua) ? "Browser Push (Safari)" : "Browser Push";
};

function capabilityPillsFor(provider: any): Array<{ label: string; accent: boolean }> {
  const ops: string[] = Array.isArray(provider?.supported_operations) ? provider.supported_operations : [];
  const pills: Array<{ label: string; accent: boolean }> = [];
  const seen = new Set<string>();
  const add = (label: string, accent = false) => { if (!seen.has(label)) { seen.add(label); pills.push({ label, accent }); } };
  for (const raw of ops) {
    const op = String(raw || "").toLowerCase().trim();
    if (!op) continue;
    const hit = CAP_MAP[op];
    if (hit) add(hit[0], hit[1]);
    else if (op.startsWith("read_")) add("Read");
    else if (op.startsWith("search_")) add("Search");
    else if (op.startsWith("send_")) add("Send", true);
    else if (/write|create|update|delete|modify|post|edit|draft/.test(op)) add("Write", true);
    else add(op.replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase()));
  }
  return pills;
}

const scopePillFor = (id: string, provider: any): React.ReactNode => {
  const caps = capabilityPillsFor(provider);
  return caps.length ? <div className="row" style={{ gap: 4 }}>{caps.map((c) => <span key={c.label} className={`pill ${c.accent ? "accent" : ""}`} style={{ fontSize: 11, padding: "2px 7px" }}>{c.label}</span>)}</div>
    : id === "gmail" && provider?.connected ? <span className={`pill ${provider.send_enabled ? "accent" : ""}`}>{provider.send_enabled ? "Read + Send" : "Read-only"}</span>
    : <span className="subtle">Kageha vault</span>;
};

const CHANNEL_FORMS: ChannelFormDef[] = [
  {
    id: "linq", title: "iMessage over Linq", sub: "Live webhook, API token, and sender allowlist",
    fields: (_v, ch, pub) => [
      { k: "linqUrl", l: "Linq webhook URL", t: "copy", ph: ch.webhook_url || `${pub}/hooks/linq` },
      { k: "linqTok", l: "Linq API Token", t: "password", ph: "LINQ_API_TOKEN", saved: Boolean(ch.has_api_token) },
      { k: "linqSec", l: "Webhook Secret", t: "password", ph: "LINQ_WEBHOOK_SECRET", saved: Boolean(ch.has_webhook_secret) },
      { k: "linqFrom", l: "From Number", ph: "+15551234567" }, { k: "linqAllowed", l: "Allowed Senders", ph: "+15559876543" },
    ],
    save: { tag: "linq_save", label: "Save Linq Settings", endpoint: "/api/desk/channels/linq", clear: ["linqTok", "linqSec"], body: (v) => ({ api_token: v("linqTok").trim() || undefined, webhook_secret: v("linqSec").trim() || undefined, from_number: v("linqFrom").trim(), allowed_senders: v("linqAllowed") }), okMsg: () => "Saved Linq settings live." },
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
    verify: { when: (ch) => Boolean(ch.configured), label: "Step 2: Link Verified Telegram Chat →", channel: "telegram" },
  },
  {
    id: "whatsapp_qr", title: "WhatsApp", sub: "Scan live QR code, self-chat toggle, and verified link setup",
    status: (ch) => [
      ch.connected ? `Connected${ch.me ? ` · ${ch.me.split(":")[0]}` : ""}` : ch.sidecar_available === false ? "Sidecar not installed" : ch.managed_running ? "Waiting for QR scan…" : "Sidecar stopped",
      ch.sidecar_available === false ? "Optional Node sidecar required (see setup notice above)" : (ch.lastError || "WhatsApp → Settings → Linked Devices → Link a Device"),
      ch.connected ? "Connected" : ch.sidecar_available === false ? "Unavailable" : ch.managed_running ? "QR Ready" : "Off", ch.connected ? "ok" : ch.managed_running ? "warn" : "",
    ],
    fields: () => [{ k: "waAllowSelf", l: 'Allow messaging yourself ("Message Yourself" self-chat, with echo-loop guard)', t: "checkbox" }],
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
    verify: { when: (ch) => Boolean(ch.configured), label: "Verify Your Sender Email →", channel: "email", acct: (ch) => ch.agent_email || "" },
  },
  { id: "twilio_sms", title: "Twilio SMS", sub: "Programmable SMS delivery and verified link setup", status: (ch) => ["Status", "Programmable SMS delivery", ch.configured ? "Configured" : "Not configured", ch.configured ? "ok" : ""], fields: () => [], verify: { when: (ch) => Boolean(ch.configured), label: "Link Verified SMS Number →", channel: "twilio_sms" } },
];

function ChannelDrawer({ def, ch, publicUrl, f, set, defaults, v, busy, run, onNotice, onStartVerify, pendingSenders }: {
  def: ChannelFormDef; ch: any; publicUrl: string; f: Record<string, any>; set: (k: string, val: any) => void;
  defaults: Record<string, any>; v: (k: string, d?: string) => string; busy: string | null;
  run: (tag: string, fn: () => Promise<void>, okMsg?: string) => Promise<void>;
  onNotice: (m: string) => void; onStartVerify: (channel: string, acct: string) => void; pendingSenders: Array<{ sender: string; preview: string }>;
}) {
  const [st, specs] = [def.status?.(ch), def.fields(v, ch, publicUrl)];
  return (
    <div className="stack">
      {st && <StatusBox title={st[0]} sub={st[1]} pill={st[2]} tone={st[3]} />}
      {def.id === "linq" && pendingSenders.length > 0 && (
        <div className="subcard" style={{ borderColor: "var(--warn)" }}>
          <strong style={{ fontSize: 13 }}>Pending Senders</strong>
          {pendingSenders.map((p) => (
            <div className="list-item between" key={p.sender}>
              <div><strong>{p.sender}</strong><div className="subtle">“{p.preview}”</div></div>
              <div className="row">{(["approve", "dismiss"] as const).map((act) => <button key={act} type="button" className={`btn ${act === "approve" ? "primary" : "ghost"} sm`} onClick={() => run(`p${act[0]}:${p.sender}`, () => apiSend("/api/desk/channels/linq/pending", "POST", { sender: p.sender, action: act }), `${act === "approve" ? "Approved" : "Dismissed"} ${p.sender}.`)}>{act === "approve" ? "Approve" : "Dismiss"}</button>)}</div>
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
          {ch.qrDataUrl && !ch.connected && <div className="subcard" style={{ textAlign: "center" }}><img src={ch.qrDataUrl} alt="WhatsApp QR" style={{ maxWidth: 230, borderRadius: 10, background: "#fff", padding: 8 }} /><div className="subtle" style={{ marginTop: 8 }}>Auto-refreshing live… once scanned, link your number via <strong>Link Channel</strong>.</div></div>}
        </>
      )}
      {def.verify?.when(ch) && (
        <div className="subcard stack">
          <div className="subtle" style={{ fontSize: 12 }}>After linking your private chat below, use <strong>Test Ping</strong> on the verified channel row to verify end-to-end gated delivery.</div>
          <button type="button" className="btn sm primary" onClick={() => onStartVerify(def.verify!.channel, def.verify!.acct?.(ch) || "")}>{def.verify.label}</button>
        </div>
      )}
    </div>
  );
}

function BrowserPushCard({ active, busy, run, onNotice, onError }: {
  active: boolean; busy: string | null; run: (tag: string, fn: () => Promise<void>, okMsg?: string) => Promise<void>; onNotice: (m: string) => void; onError: (m: string) => void;
}) {
  const supported = typeof window !== "undefined" && typeof Notification !== "undefined" && "serviceWorker" in navigator && "PushManager" in window;
  const secureOrigin = typeof window !== "undefined" && (window.isSecureContext || isLoopbackHost());
  const [ps, setPs] = useState<{ perm: NotificationPermission | "unsupported"; pubKey: string | null; subs: PushSub[]; endpoint: string | null; localSubId: string | null; err: string | null; testRes: PushTest | null }>({
    perm: typeof Notification !== "undefined" ? Notification.permission : "unsupported", pubKey: null, subs: [], endpoint: null, localSubId: null, err: null, testRes: null,
  });

  const loadState = useCallback(async () => {
    try {
      const data = await api<{ public_key?: string; subscriptions?: PushSub[] }>("/api/desk/push/vapid-key");
      setPs((p) => ({ ...p, pubKey: typeof data?.public_key === "string" ? data.public_key : null, subs: Array.isArray(data?.subscriptions) ? data.subscriptions : [], err: null }));
    } catch (err: any) { setPs((p) => ({ ...p, err: err?.message || "Web Push is unavailable on this server." })); }
    if (!supported) return;
    let [endpoint, localSubId]: [string | null, string | null] = [null, null];
    try { const sub = await (await navigator.serviceWorker.getRegistration("/desk/"))?.pushManager.getSubscription(); endpoint = sub?.endpoint || null; localSubId = endpoint ? await subscriptionIdForEndpoint(endpoint) : null; } catch { /* ignore */ }
    setPs((p) => ({ ...p, perm: Notification.permission, endpoint, localSubId }));
  }, [supported]);

  useEffect(() => { if (active) void loadState(); }, [active, loadState]);

  const enablePush = () => run("push_en", async () => {
    if (!supported) throw new Error("This browser does not support Web Push notifications.");
    if (!secureOrigin) throw new Error("Browser Push requires HTTPS or localhost.");
    if (!ps.pubKey) throw new Error("Server VAPID public key is unavailable.");
    const nextPerm = await Notification.requestPermission();
    setPs((p) => ({ ...p, perm: nextPerm }));
    if (nextPerm !== "granted") throw new Error(nextPerm === "denied" ? "Notifications are blocked in your browser site settings." : "Notification permission was not granted.");
    const reg = (await navigator.serviceWorker.getRegistration("/desk/")) || (await navigator.serviceWorker.register("/desk/sw.js", { scope: "/desk/" })) || (await navigator.serviceWorker.ready);
    const expectedKey = urlBase64ToUint8Array(ps.pubKey);
    const existing = await reg.pushManager.getSubscription();
    const sub = existing && applicationServerKeysMatch(existing.options?.applicationServerKey, expectedKey)
      ? existing : (existing && await existing.unsubscribe(), await reg.pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: expectedKey }));
    const json = typeof sub.toJSON === "function" ? sub.toJSON() : null;
    const keys = { p256dh: json?.keys?.p256dh || arrayBufferToBase64Url(sub.getKey?.("p256dh") || null), auth: json?.keys?.auth || arrayBufferToBase64Url(sub.getKey?.("auth") || null) };
    if (!sub.endpoint || !keys.p256dh || !keys.auth) throw new Error("Browser returned an incomplete push subscription.");
    await apiSend("/api/desk/push/subscribe", "POST", { endpoint: sub.endpoint, keys, label: browserPushLabel() });
    const id = await subscriptionIdForEndpoint(sub.endpoint);
    setPs((p) => ({ ...p, endpoint: sub.endpoint, localSubId: id, testRes: null })); await loadState();
  }, "Browser Push enabled for this device.");

  const disablePush = (subId: string) => run(`push_off:${subId}`, async () => {
    if (supported) {
      try {
        const existing = await (await navigator.serviceWorker.getRegistration("/desk/"))?.pushManager.getSubscription();
        if (existing && (await subscriptionIdForEndpoint(existing.endpoint)) === subId) { await existing.unsubscribe(); setPs((p) => ({ ...p, endpoint: null, localSubId: null })); }
      } catch { /* proceed to revoke server subscription */ }
    }
    await apiSend(`/api/desk/push/subscribe/${encodeURIComponent(subId)}`, "DELETE");
    setPs((p) => ({ ...p, testRes: null })); await loadState();
  }, "Browser Push unsubscribed.");

  const sendTest = (targetId?: string | null) => run(targetId ? `push_test:${targetId}` : "push_test", async () => {
    const id = targetId || ps.localSubId || null;
    const res = await apiSend<PushTest>("/api/desk/push/test", "POST", id ? { subscription_id: id, id } : {});
    setPs((p) => ({ ...p, testRes: res }));
    const [state, detail] = [res?.delivery_state || (res?.ok ? "queued" : "failed"), res?.suppression_reason ? ` (${res.suppression_reason})` : ""];
    if (state === "held") onNotice(`Test push held: ${res?.suppression_reason || "quiet hours / rate limit"}.`);
    else (res?.ok === false || state === "failed" || state === "rejected" ? onError : onNotice)(`Test push ${state}${detail}.`);
  });

  const localSubscribed = Boolean(ps.localSubId && ps.subs.some((s) => s.id === ps.localSubId));
  const defaultTarget = localSubscribed ? ps.localSubId : null;
  const st = ps.testRes ? friendlyDeliveryStatus(ps.testRes.delivery_state || (ps.testRes.ok ? "queued" : "failed")) : null;

  return (
    <Card title="Browser Push Notifications" icon={<Bell size={17} />} right={ps.subs.length > 0 ? <span className="pill ok">{ps.subs.length} subscribed</span> : ps.perm === "denied" ? <span className="pill warn">Blocked</span> : <span className="pill">Off</span>} desc="Receive proactive alerts directly in this browser via VAPID Web Push, governed by Yori's quiet hours and outbound safety gate.">
      {!supported ? <SubNotice body="Browser Push notifications are not supported in this browser (requires Service Worker, PushManager, and Notification APIs)." />
        : !secureOrigin ? <SubNotice warn body={<span className="row" style={{ gap: 8 }}><AlertTriangle size={15} style={{ color: "var(--warn)", flexShrink: 0 }} /><span>Browser Push requires a secure origin (<strong>HTTPS</strong> or <code>localhost</code>). Enable HTTPS tunnel or open Desk on localhost to subscribe.</span></span>} />
        : ps.err ? <SubNotice body={ps.err} />
        : (
          <div className="stack" style={{ gap: 10 }}>
            {ps.perm === "denied" && <SubNotice warn body={<span className="row" style={{ gap: 8 }}><BellOff size={15} style={{ color: "var(--warn)", flexShrink: 0 }} /><span>Notifications are blocked for this site. Allow notifications in your browser's site settings, then click Enable Push.</span></span>} />}
            <div className="between">
              <div className="subtle">{ps.endpoint ? "This browser has an active push subscription." : "Enable push on this browser to get notified even when Desk is in the background."}</div>
              <div className="row" style={{ gap: 6 }}>
                <button type="button" className="btn primary sm" disabled={busy !== null || !ps.pubKey || ps.perm === "denied"} onClick={() => void enablePush()}><Bell size={13} /> {busy === "push_en" ? "Enabling…" : ps.endpoint ? "Re-sync Browser Push" : "Enable Push"}</button>
                {localSubscribed && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void sendTest(defaultTarget)}>{busy === (defaultTarget ? `push_test:${defaultTarget}` : "push_test") ? "Sending…" : "Test This Browser"}</button>}
              </div>
            </div>
            {ps.testRes && st && <div className="subcard between" style={{ marginTop: 0 }}><div className="subtle">Test push status: <strong>{ps.testRes.delivery_state || "unknown"}</strong>{ps.testRes.suppression_reason ? ` · ${ps.testRes.suppression_reason}` : ""}{ps.testRes.provider_receipt ? ` · receipt ${ps.testRes.provider_receipt}` : ""}</div><span className={`pill ${st.tone}`}>{st.label}</span></div>}
            {ps.subs.length > 0 && <div className="stack" style={{ gap: 0 }}>{ps.subs.map((s) => (
              <div className="list-item between" key={s.id}>
                <div>
                  <div className="row" style={{ gap: 6 }}><strong>{s.label || "Browser Push"}</strong><span className="pill ok">Active</span>{ps.localSubId === s.id && <span className="pill accent">This browser</span>}</div>
                  <div className="subtle tabular" style={{ marginTop: 2 }}>ID: <code style={{ fontSize: 11.5 }}>{s.id}</code>{s.created_at ? ` · added ${new Date(toMs(s.created_at)).toLocaleDateString()}` : ""}</div>
                </div>
                <div className="row" style={{ gap: 6 }}>
                  <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void sendTest(s.id)}>{busy === `push_test:${s.id}` ? "Sending…" : "Test"}</button>
                  <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => void disablePush(s.id)}><BellOff size={13} /> {busy === `push_off:${s.id}` ? "Removing…" : "Unsubscribe"}</button>
                </div>
              </div>
            ))}</div>}
          </div>
        )}
    </Card>
  );
}

function HubInviteCard({
  active, busy, run, onNotice,
}: {
  active: boolean; busy: string | null;
  run: (tag: string, fn: () => Promise<any>, okMsg?: string) => Promise<void>;
  onNotice: (m: string) => void;
}) {
  const [state, setState] = useState<DeskInvitesState | null>(null);
  const [slug, setSlug] = useState("");
  const [freshLink, setFreshLink] = useState<{ slug: string; url: string } | null>(null);

  const loadInvites = useCallback(async () => {
    try {
      const data = await api<DeskInvitesState>("/api/desk/invites");
      setState(data);
    } catch { /* ignore when disabled */ }
  }, []);

  useEffect(() => { if (active) void loadInvites(); }, [active, loadInvites]);

  if (!state || !state.enabled) return null;

  const cleanSlug = slug.trim().toLowerCase();
  const slugValid = /^[a-z0-9][a-z0-9-]{0,11}$/.test(cleanSlug);

  return (
    <Card
      title="Invite Someone to This Hub"
      icon={<UserPlus size={17} />}
      right={<span className={`pill tabular ${state.invites_remaining > 0 ? "ok" : "warn"}`}>{state.invites_remaining} of {state.invite_quota} left</span>}
      desc="Each invited person gets their own isolated workspace, vault, and private Personal Desk—zero shared memory or cross-talk."
    >
      <div className="stack" style={{ gap: 12 }}>
        <form
          className="row"
          style={{ gap: 8, alignItems: "flex-end", flexWrap: "wrap" }}
          onSubmit={submit(() => {
            if (!slugValid || !state.can_invite) return;
            void run("hub_invite_add", async () => {
              const res = await apiSend<{ slug: string; invite_url: string }>("/api/desk/invites", "POST", { slug: cleanSlug });
              setFreshLink({ slug: res.slug || cleanSlug, url: res.invite_url });
              setSlug("");
              await loadInvites();
            }, `Provisioned private workspace for "${cleanSlug}".`);
          })}
        >
          <div className="field" style={{ flex: 1, minWidth: 180 }}>
            <label htmlFor="hub-invite-slug">Friend’s short handle</label>
            <input
              id="hub-invite-slug"
              value={slug}
              maxLength={12}
              placeholder="e.g. priya (a–z, 0–9, -)"
              disabled={busy !== null || !state.can_invite}
              onChange={(e) => setSlug(e.target.value.toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 12))}
            />
          </div>
          <button
            type="submit"
            className="btn primary sm"
            disabled={busy !== null || !state.can_invite || !slugValid}
            style={{ height: 38 }}
          >
            <UserPlus size={14} /> {busy === "hub_invite_add" ? "Provisioning…" : "Create Invite Link"}
          </button>
        </form>

        {!state.provisioner_ready && state.invites_remaining > 0 && (
          <SubNotice warn body="The Hub host provisioner service is currently offline. Ask the Hub operator to start yori-provisioner.service." />
        )}

        {freshLink && (
          <SubNotice
            title={`Private Invite Ready for ${freshLink.slug}`}
            body="Share this single-use link (valid 7 days). Once they join, they own their desk privately and this link can no longer be reissued."
            copy={freshLink.url}
            copyLabel={`invite link for ${freshLink.slug}`}
            onNotice={onNotice}
          />
        )}

        {state.invited.length > 0 && (
          <div className="stack" style={{ gap: 0 }}>
            {state.invited.map((m) => (
              <div className="list-item between" key={m.id}>
                <div>
                  <div className="row" style={{ gap: 7 }}>
                    <strong>{m.slug}</strong>
                    {m.claimed ? (
                      <span className="pill ok">Joined</span>
                    ) : m.status === "active" ? (
                      <span className="pill warn">Pending</span>
                    ) : (
                      <span className="pill warn">{m.status}</span>
                    )}
                  </div>
                  <div className="subtle tabular" style={{ marginTop: 2 }}>
                    Invited {new Date(toMs(m.created_at)).toLocaleDateString()}
                  </div>
                </div>
                {m.claimed ? (
                  <span className="subtle">Private workspace</span>
                ) : m.status === "active" ? (
                  <button
                    type="button"
                    className="btn sm"
                    disabled={busy !== null}
                    onClick={() => void run(`hub_reissue:${m.id}`, async () => {
                      try {
                        const res = await apiSend<{ slug: string; invite_url: string }>(`/api/desk/invites/${encodeURIComponent(m.id)}/reissue`, "POST");
                        setFreshLink({ slug: res.slug || m.slug, url: res.invite_url });
                      } finally {
                        await loadInvites();
                      }
                    }, `Rotated one-time link for "${m.slug}".`)}
                  >
                    {busy === `hub_reissue:${m.id}` ? "Rotating…" : "Rotate Link"}
                  </button>
                ) : null}
              </div>
            ))}
          </div>
        )}
      </div>
    </Card>
  );
}

export function ConnectionsView({ mode, subTab, onSubTabChange, externalDrawer, onClearExternalDrawer, links, preferredLinkId, monitors, channels, integrations, publicUrl, kagehaReachable, onUpdated, onRefreshChannels, onNotice, onError }: Props) {
  const [drawer, setDrawer] = useState<string | null>(null);
  const { busy, run } = useRun(onNotice, onError, onUpdated);
  const { f, set } = useFields({ monEmail: "primary", monCal: "primary", gmailSend: true, mcpTransport: "http" });
  const [challenge, setChallenge] = useState<{ code: string; instruction: string; expires_at: number; deep_link?: string | null } | null>(null);
  const [pingResult, setPingResult] = useState<Record<string, any>>({});
  const [tunnel, setTunnel] = useState<TunnelInfo | null>(null);
  const [bridgeToken, setBridgeToken] = useState<string | null>(null);
  const [calReconnectRequired, setCalReconnectRequired] = useState<Record<string, boolean>>({});
  const [mcpOauthFeedback, setMcpOauthFeedback] = useState<Record<string, { ok: boolean; text: string }>>({});

  const [linq, tg, wa, emailCh] = [channels.linq || {}, channels.telegram || {}, channels.whatsapp_qr || {}, channels.email || {}];
  const [gmail, emailCmd] = [integrations.providers?.gmail || {}, integrations.email_commands || {}];
  const defaultsAvail: Record<string, boolean> = integrations.oauth_defaults_available || {};
  const integrationBase: string = integrations.integration_callback_base || `${publicUrl}/api/integrations`;
  const defaults: Record<string, any> = {
    publicUrl, linqFrom: linq.from_number || "", linqAllowed: Array.isArray(linq.allowed_senders) ? linq.allowed_senders.join(", ") : "",
    tgAllowed: Array.isArray(tg.allowed_chat_ids) ? tg.allowed_chat_ids.join(", ") : "", tgPoll: tg.polling ?? true, waAllowSelf: wa.allow_self ?? true,
    emProvider: emailCh.provider || "agentmail", emAddr: emailCh.agent_email || "", emInbox: emailCh.inbox_id || "", emPoll: emailCh.polling ?? true,
    pairMailbox: emailCmd.mailbox || "", pairOwner: emailCmd.owner || "",
  };
  const v = (k: string, d = "") => String(f[k] ?? defaults[k] ?? d);

  useEffect(() => { if (externalDrawer) { setDrawer(externalDrawer); onClearExternalDrawer?.(); } }, [externalDrawer, onClearExternalDrawer]);
  useEffect(() => {
    if (drawer !== "whatsapp_qr" || wa.connected) return;
    let cancelled = false;
    let timer: number | null = null;
    const poll = async () => {
      try { await (onRefreshChannels ? onRefreshChannels() : onUpdated()); } catch { /* ignore */ }
      if (!cancelled) timer = window.setTimeout(() => void poll(), 2500);
    };
    timer = window.setTimeout(() => void poll(), 2500);
    return () => { cancelled = true; if (timer !== null) window.clearTimeout(timer); };
  }, [drawer, wa.connected, onRefreshChannels, onUpdated]);
  useEffect(() => { if (mode === "local") api<TunnelInfo>("/api/desk/tunnel").then(setTunnel).catch(() => {}); }, [mode, publicUrl]);

  const openOAuth = (res: any, signInPath: string, label: string) => {
    if (res.connected) return onNotice(`Connected ${label}.`);
    const url = res.sign_in_attempt ? `${signInPath}?attempt=${res.sign_in_attempt}` : res.authorization_url;
    if (url) window.open(url, "_blank", "noopener,noreferrer");
    if (res.sign_in_attempt) onNotice(`Opened ${label} sign-in in a new tab.`);
  };

  const activeLinks = links.filter((l) => l.status === "active");
  const isHttps = publicUrl.startsWith("https://");
  const pendingSenders: Array<{ sender: string; preview: string }> = Array.isArray(linq.pending_senders) ? linq.pending_senders : [];
  const allGmail: any[] = [...(gmail.id ? [{ ...gmail, isPrimary: true }] : []), ...(Array.isArray(gmail.accounts) ? gmail.accounts.map((a: any) => ({ ...a, isPrimary: false })) : [])];
  const connectedGmail = allGmail.filter((a) => a.connected && a.email);
  const mcpServers: any[] = Array.isArray(integrations.mcp?.servers) ? integrations.mcp.servers : Array.isArray(integrations.mcp) ? integrations.mcp : [];
  const obsidianServer = mcpServers.find((s: any) => s?.name === "obsidian-vault");
  const granolaServer = mcpServers.find((s: any) => s?.name === "granola");
  const obsidianBadge = mcpServerBadge(obsidianServer, true);
  const granolaBadge = mcpServerBadge(granolaServer, true);
  const rawVaultInput = v("obsidianVaultPath");
  const vaultCheck = validateVaultPath(rawVaultInput);
  const prov = (id: string) => integrations.providers?.[id] || {};
  const activeChannelForm = CHANNEL_FORMS.find((c) => c.id === drawer);
  const activeOther = OTHER_PROVIDERS.find((p) => p.id === drawer && prov(p.id).supported !== false);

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

  const oauthSetupCard = (title: string, tag: string, path: string, specs: FieldSpec[], secretKey: string, payload: () => Record<string, unknown>, okMsg: string, btnLabel: string, primary = true, disabled = false) => (
    <form className="subcard stack" onSubmit={submit(() => void run(tag, async () => { await kagehaInt(path, "PUT", payload()); set(secretKey, ""); }, okMsg))}>
      {title && <strong style={{ fontSize: 13 }}>{title}</strong>}
      <FieldList specs={specs} f={f} set={set} defaults={defaults} />
      <button type="submit" className={`btn sm ${primary ? "primary" : ""}`} disabled={busy !== null || disabled}>{btnLabel}</button>
    </form>
  );

  const drawerTitle = drawer?.startsWith("mcp_keys:") ? `MCP Keys · ${drawer.slice(9)}` : activeChannelForm?.title || activeOther?.label || (drawer ? DRAWER_META[drawer]?.[0] || drawer : "");
  const drawerSub = drawer?.startsWith("mcp_keys:") ? "Saved masked directly into Kageha's encrypted vault and activated immediately" : activeChannelForm?.sub || activeOther?.sub || (drawer ? DRAWER_META[drawer]?.[1] : undefined);

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div><h1 className="view-title">Connections</h1><p className="view-subtitle">Private messaging channels, connected accounts, MCP tool servers, and background monitoring.</p></div>
          <div className="row">
            <button
              type="button"
              className="btn sm"
              title="Download Yori's branded vCard (.vcf) for iPhone & Mac Contacts"
              onClick={() => {
                downloadYoriContactCard({
                  phone: linq.from_number || channels.twilio_sms?.from || channels.twilio_whatsapp?.from || null,
                  email: emailCh.agent_email || null,
                  url: isHttps ? publicUrl : null,
                });
                onNotice("Saved Yori.vcf — open it on iPhone or Mac to add Yori's contact card and avatar.");
              }}
            >
              <ContactRound size={14} /> Contact Card (.vcf)
            </button>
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
            {mode === "hub" && <HubInviteCard active={subTab === "messaging"} busy={busy} run={run} onNotice={onNotice} />}
            <Card title="Verified Private Channels" icon={<ShieldCheck size={17} />} desc="Proactive alerts only deliver to your verified preferred channel—never guessed from recent activity." right={<button type="button" className="btn primary sm" onClick={() => setDrawer("verify_link")}><Plus size={14} /> Verify New</button>}>
              {!activeLinks.length ? <div className="subcard between"><span className="muted">No verified messaging channel yet.</span><button type="button" className="btn sm primary" onClick={() => setDrawer("verify_link")}>Start Verification</button></div> : activeLinks.map((l) => {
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
                      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`ping:${l.id}`, async () => { const res = await apiSend<any>(`/api/desk/links/${encodeURIComponent(l.id)}/test-ping`, "POST"); setPingResult((p) => ({ ...p, [l.id]: res })); (res.ok ? onNotice : onError)(`Test ping ${res.delivery_state}${res.provider_receipt ? ` (${res.provider_receipt})` : res.suppression_reason ? ` (${res.suppression_reason})` : ""}.`); })}>{busy === `ping:${l.id}` ? "Sending…" : "Test Ping"}</button>
                      <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => { if (window.confirm("Unlink this channel now? Queued sends for it will be held immediately.")) void run(`rev:${l.id}`, () => apiSend(`/api/desk/links/${encodeURIComponent(l.id)}/revoke`, "POST"), "Channel unlinked and queued sends held."); }}><Unlink size={13} /> Unlink</button>
                    </div>
                  </div>
                );
              })}
            </Card>
            <BrowserPushCard active={subTab === "messaging"} busy={busy} run={run} onNotice={onNotice} onError={onError} />
            {renderTiles("channel", [
              { id: "telegram", name: "Telegram", desc: tg.bot_username ? `@${tg.bot_username} · ${tg.polling ? "live polling" : "webhook"}` : "Easiest · BotFather + 1-tap verify (zero tunnel)", ready: Boolean(tg.configured || tg.connected), foot: !tg.configured ? <span className="pill">Zero tunnel</span> : undefined, icon: <Send size={18} /> },
              { id: "whatsapp_qr", name: "WhatsApp", desc: wa.connected ? `Connected${wa.me ? ` (${wa.me.split(":")[0]})` : ""}` : wa.sidecar_available === false ? "Optional Node sidecar not installed" : "Linked-device QR bridge (zero tunnel)", ready: Boolean(wa.connected), foot: wa.sidecar_available === false ? <span className="pill warn">Sidecar needed</span> : <span className="pill">Zero tunnel</span>, icon: <MessageSquare size={18} /> },
              { id: "email", name: "Agent Email", desc: emailCh.agent_email || "Email Yori tasks & schedules (AgentMail or Resend)", ready: Boolean(emailCh.configured), foot: !emailCh.configured ? <span className="pill">Zero tunnel</span> : undefined, icon: <Mail size={18} /> },
              { id: "mac_bridge", name: "Mac Messages", desc: channels.mac_imessage?.fda_ok === false ? "Full Disk Access needed in macOS Settings" : channels.mac_imessage?.local_enabled ? "Built-in local Messages.app watcher" : "Relay Messages.app on macOS", ready: Boolean(channels.mac_imessage?.configured && channels.mac_imessage?.fda_ok !== false), foot: channels.mac_imessage?.fda_ok === false ? <span className="pill warn">Needs FDA</span> : <span className="pill">macOS</span>, icon: <Smartphone size={18} /> },
              { id: "linq", name: "iMessage (Linq)", desc: linq.from_number ? `From ${linq.from_number}` : "Native iMessage webhook & allowlist", ready: Boolean(linq.configured), foot: pendingSenders.length > 0 ? <span className="pill warn">{pendingSenders.length} pending sender</span> : <span className="pill">HTTPS tunnel</span>, icon: <MessageCircle size={18} /> },
              { id: "twilio_sms", name: "SMS (Twilio)", desc: "Programmable SMS delivery", ready: Boolean(channels.twilio_sms?.configured || channels.twilio_sms?.connected), foot: <span className="pill">Env + HTTPS</span>, icon: <Phone size={18} /> },
            ])}
          </div>
        )}

        {subTab === "apps" && (
          <div className="stack" style={{ gap: 18 }}>
            {!kagehaReachable ? <div className="card"><p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime to manage OAuth accounts and MCP servers.</p></div> : (
              <>
                {renderTiles("app", [
                  { id: "gmail", name: "Gmail", ready: connectedGmail.length > 0, desc: connectedGmail.length ? connectedGmail.map((a) => a.email).join(", ") : "Read, draft & send email via OAuth", icon: <Mail size={18} />, foot: scopePillFor("gmail", gmail) },
                  { id: "google-calendar", name: "Google Calendar", ready: Boolean(prov("google-calendar").connected), desc: prov("google-calendar").email || "Availability & event sync", icon: <Calendar size={18} />, foot: scopePillFor("google-calendar", prov("google-calendar")) },
                  { id: "google-drive", name: "Google Drive", ready: Boolean(prov("google-drive").connected), desc: prov("google-drive").email || "Search & reference cloud docs", icon: <HardDrive size={18} />, foot: scopePillFor("google-drive", prov("google-drive")) },
                  { id: "github", name: "GitHub", ready: Boolean(prov("github").connected), desc: prov("github").email || prov("github").handle || "Repos, issues & PRs (OAuth or PAT)", icon: <Link2 size={18} />, foot: scopePillFor("github", prov("github")) },
                ].filter((t) => prov(t.id).supported !== false))}
                <Card title="MCP Tool Servers" icon={<Server size={16} />} right={<button type="button" className="btn primary sm" onClick={() => setDrawer("mcp")}><Plus size={14} /> Add MCP Server</button>}>
                  <div className="subcard stack" style={{ marginTop: 0, marginBottom: 14, gap: 10 }}>
                    <div className="between">
                      <div>
                        <strong style={{ fontSize: 13 }}>1-Click Read-Only Knowledge Presets</strong>
                        <div className="subtle" style={{ marginTop: 1 }}>Attach personal notes and meeting transcripts strictly in read-only mode.</div>
                      </div>
                      <span className="pill">Read-only</span>
                    </div>

                    {mode === "local" && (
                      <form
                        className="list-item stack"
                        style={{ padding: "8px 0 2px", gap: 6 }}
                        onSubmit={submit(() => {
                          if (!vaultCheck.ok) { onError(vaultCheck.error); return; }
                          const vaultPath = vaultCheck.path;
                          void run("mcp_preset:obsidian", async () => {
                            const res = await apiSend<any>("/api/desk/kageha/mcp", "POST", {
                              name: "obsidian-vault",
                              transport: "stdio",
                              command: "npx",
                              args: ["-y", "@modelcontextprotocol/server-filesystem", vaultPath],
                              read_only: true,
                              enabled: true,
                            });
                            const out = validateMcpReceipt(res, "setup", { expectReadOnly: true });
                            if (!out.ok) throw new Error(out.error);
                            set("obsidianVaultPath", "");
                            if (out.kind === "connected") {
                              onNotice("Connected Obsidian / Local Markdown Vault (read-only).");
                            } else {
                              onNotice("Saved Obsidian / Local Markdown Vault configuration (read-only) — verify status below.");
                            }
                          });
                        })}
                      >
                        <div className="between">
                          <div>
                            <div className="row" style={{ gap: 6 }}>
                              <strong style={{ fontSize: 13 }}>Obsidian / Local Markdown Vault</strong>
                              <span className="pill">stdio · local</span>
                              {obsidianBadge && <span className={`pill ${obsidianBadge.tone}`}>{obsidianBadge.label}</span>}
                            </div>
                            <div className="subtle" style={{ marginTop: 2 }}>Search and cite local Markdown notes via filesystem MCP without write permissions.</div>
                          </div>
                        </div>
                        <div className="row" style={{ gap: 6 }}>
                          <input
                            style={{ flex: 1, minWidth: 220 }}
                            aria-label="Obsidian or Local Markdown Vault path"
                            placeholder="/Users/you/Documents/ObsidianVault"
                            value={rawVaultInput}
                            onChange={(e) => set("obsidianVaultPath", e.target.value)}
                          />
                          <button type="submit" className="btn primary sm" disabled={busy !== null || !vaultCheck.ok}>
                            {busy === "mcp_preset:obsidian" ? "Connecting…" : "Connect Vault"}
                          </button>
                        </div>
                        {rawVaultInput.trim().length > 0 && !vaultCheck.ok && (
                          <div className="subtle" role="alert" style={{ color: "var(--danger)" }}>{vaultCheck.error}</div>
                        )}
                      </form>
                    )}

                    <div className="list-item between" style={{ padding: mode === "local" ? "10px 0 0" : "4px 0 0" }}>
                      <div>
                        <div className="row" style={{ gap: 6 }}>
                          <strong style={{ fontSize: 13 }}>Granola MCP (Meeting Notes)</strong>
                          <span className="pill">http</span>
                          {granolaBadge && <span className={`pill ${granolaBadge.tone}`}>{granolaBadge.label}</span>}
                        </div>
                        <div className="subtle" style={{ marginTop: 2 }}>Query meeting notes and action items directly from <code>mcp.granola.ai</code>.</div>
                      </div>
                      <button
                        type="button"
                        className="btn primary sm"
                        disabled={busy !== null}
                        onClick={() => void run("mcp_preset:granola", async () => {
                          const res = await apiSend<any>("/api/desk/kageha/mcp", "POST", {
                            name: "granola",
                            transport: "http",
                            url: "https://mcp.granola.ai/mcp",
                            read_only: true,
                            enabled: true,
                          });
                          const out = validateMcpReceipt(res, "setup", { expectReadOnly: true });
                          if (!out.ok) throw new Error(out.error);
                          if (out.kind === "oauth_url") {
                            window.open(out.url, "_blank", "noopener,noreferrer");
                            onNotice("Opened Granola sign-in — finish OAuth to connect read-only access.");
                          } else if (out.kind === "oauth_pending") {
                            onNotice("Granola MCP added — finish OAuth sign-in below to activate.");
                          } else if (out.kind === "connected") {
                            onNotice("Connected Granola MCP (read-only).");
                          } else {
                            onNotice("Saved Granola MCP configuration (read-only) — verify status below.");
                          }
                        })}
                      >
                        {busy === "mcp_preset:granola" ? "Connecting…" : "Connect Read-Only"}
                      </button>
                    </div>
                  </div>
                  {!mcpServers.length ? <p className="muted" style={{ margin: 0 }}>No external MCP servers yet. Yori can build and register them automatically, or add one here.</p> : mcpServers.map((s: any) => {
                    const [cbKey, fb, cbVal] = [`mcpOauthCb:${s.name}`, mcpOauthFeedback[s.name], v(`mcpOauthCb:${s.name}`)];
                    return (
                      <div className="list-item" key={s.name}>
                        <div className="between">
                          <div>
                            <div className="row" style={{ gap: 6 }}><strong>{s.name}</strong><span className="pill">{s.transport || "http"}</span>{s.read_only === true && <span className="pill">Read-only</span>}{s.oauth_pending === true ? <span className="pill warn">OAuth Pending</span> : s.enabled !== false && <span className="pill ok">Enabled</span>}</div>
                            <div className="subtle mono" style={{ marginTop: 2 }}>{s.url || [s.command, ...(s.args || [])].join(" ")}</div>
                          </div>
                          <div className="row" style={{ gap: 6 }}>
                            <button type="button" className="btn sm" onClick={() => { set("mcpKeyName", ""); set("mcpKeyVal", ""); setDrawer(`mcp_keys:${s.name}`); }}><KeyRound size={13} /> Keys</button>
                            <button type="button" className="btn ghost icon-only" title="Remove MCP server" disabled={busy !== null} onClick={() => run(`mcp_del:${s.name}`, () => apiSend(`/api/desk/kageha/mcp/${encodeURIComponent(s.name)}`, "DELETE"), `Removed MCP server ${s.name}.`)}><Trash2 size={14} /></button>
                          </div>
                        </div>
                        {s.oauth_pending === true && (
                          <form className="mcp-oauth-fallback" onSubmit={submit(() => {
                            if (!cbVal.trim()) return;
                            void run(`mcp_oauth:${s.name}`, async () => {
                              try {
                                const res = await apiSend<any>(`/api/desk/kageha/mcp/${encodeURIComponent(s.name)}/oauth/complete`, "POST", { callback_url: cbVal.trim() });
                                const out = validateMcpReceipt(res, "oauth_complete", {
                                  expectReadOnly: s.read_only === true || s.name === "granola",
                                  existingReadOnly: s.read_only === true,
                                });
                                if (!out.ok) throw new Error(out.error);
                                set(cbKey, ""); setMcpOauthFeedback((p) => ({ ...p, [s.name]: { ok: true, text: `Authorized ${s.name}.` } })); onNotice(`Completed OAuth for MCP server ${s.name}.`);
                              } catch (err: any) { setMcpOauthFeedback((p) => ({ ...p, [s.name]: { ok: false, text: err?.message || "Failed to complete OAuth callback." } })); throw err; }
                            });
                          })}>
                            <div className="subtle" style={{ fontSize: 12 }}>OAuth sign-in is pending. If the redirect didn’t finish automatically, paste the full redirect URL from your browser address bar:</div>
                            <div className="row" style={{ gap: 6 }}>
                              <input style={{ flex: 1, minWidth: 200 }} aria-label={`Paste Redirect URL for ${s.name}`} placeholder="Paste Redirect URL (https://...?code=...&state=...)" value={cbVal} onChange={(e) => set(cbKey, e.target.value)} />
                              <button type="submit" className="btn primary sm" disabled={busy !== null || !cbVal.trim()}>{busy === `mcp_oauth:${s.name}` ? "Completing…" : "Complete Auth"}</button>
                            </div>
                            {fb && <div className="subtle" role={fb.ok ? "status" : "alert"} style={{ color: fb.ok ? "var(--success)" : "var(--danger)" }}>{fb.text}</div>}
                          </form>
                        )}
                      </div>
                    );
                  })}
                </Card>
              </>
            )}
          </div>
        )}

        {subTab === "monitoring" && (
          <div className="stack" style={{ gap: 16 }}>
            <Card title="Background Monitoring (Explicit Opt-In)" icon={<Eye size={16} />} desc="Toggle Email or Calendar monitoring explicitly below; disabling immediately cancels queued checks.">
              {!kagehaReachable ? <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime.</p> : (
                <>
                  {MONITOR_KINDS.map((m) => {
                    const row = monitors.find((x) => x.source_kind === m.kind && x.enabled) || monitors.find((x) => x.source_kind === m.kind);
                    const health = watcherHealth(row || { enabled: false });
                    const [active, unsupported] = [row?.enabled ? row : undefined, health.unsupported];
                    const [lastChecked, nextCheck] = [fmtMonitorTs(active?.last_checked_at), fmtMonitorTs(active?.next_check_at)];
                    return (
                      <div className="list-item between" key={m.kind}>
                        <div style={{ flex: 1, minWidth: 220 }}>
                          <div className="row" style={{ gap: 8 }}><strong>{m.title}</strong><span className={`pill ${unsupported ? "warn" : !active ? "" : health.tone}`}>{unsupported ? "Unsupported" : !active ? "Off" : `${health.label} (${active.account_id})`}</span>{active && !unsupported && <span className="pill tabular">Every {Math.round((active.cadence_secs || Number(v(m.cadKey, "300"))) / 60)}m</span>}</div>
                          <div className="subtle" style={{ marginTop: 2 }}>{m.desc}</div>
                          {active && !unsupported && <div className="subtle tabular" style={{ marginTop: 4 }}>{active.resolved_email ? `${active.resolved_email} · ` : ""}Last check: {lastChecked ? `${lastChecked}${active.last_result ? ` (${active.last_result})` : ""}` : "Waiting for first check"}{nextCheck ? ` · Next: ${nextCheck}` : ""}</div>}
                          {active?.last_error && <div className="subtle" role="alert" style={{ marginTop: 4, color: "var(--danger)" }}>Last error: {active.last_error}</div>}
                        </div>
                        <div className="row">
                          {!unsupported && (!active
                            ? <><input style={{ width: 120 }} aria-label={`${m.title} account`} placeholder="primary" value={v(m.key, "primary")} onChange={(e) => set(m.key, e.target.value)} /><select aria-label={`${m.title} cadence`} style={{ width: 92 }} value={v(m.cadKey, "300")} onChange={(e) => set(m.cadKey, e.target.value)}>{[["300", "5 min"], ["900", "15 min"], ["1800", "30 min"], ["3600", "60 min"]].map(([valOpt, lbl]) => <option key={valOpt} value={valOpt}>{lbl}</option>)}</select></>
                            : <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`mon_now:${m.kind}`, async () => { const res = await apiSend<any>("/api/desk/kageha/monitoring", "POST", { source_kind: m.kind, account_id: active.account_id, enabled: true, cadence_secs: active.cadence_secs || 300, run_now: true }); onNotice(`Checked ${m.kind} (${active.resolved_email || active.account_id}): ${res?.checked_result || res?.last_result || "completed"}.`); })}>Check Now</button>)}
                          <Switch checked={Boolean(active && !unsupported)} label={`Toggle ${m.title}`} disabled={busy !== null || unsupported} onClick={() => run(`mon:${m.kind}`, async () => {
                            const [acct, cad] = [(active ? active.account_id : v(m.key, "primary")).trim() || "primary", Number(v(m.cadKey, String(active?.cadence_secs || 300))) || 300];
                            const res = await apiSend<any>("/api/desk/kageha/monitoring", "POST", { source_kind: m.kind, account_id: acct, enabled: !active, cadence_secs: cad });
                            onNotice(!active ? `Enabled ${m.kind} watch (${acct}, every ${Math.round(cad / 60)}m).` : `Disabled ${m.kind} watch (${res.cancelled_wakeups || 0} wakeup(s) cancelled).`);
                          })} />
                        </div>
                      </div>
                    );
                  })}
                  {monitors.filter((m) => m.source_kind !== "email" && m.source_kind !== "calendar").map((m: any, idx: number) => {
                    const mh = watcherHealth(m);
                    return (
                    <div className="list-item between" key={`${m.source_kind}-${m.account_id || idx}`}>
                      <div><div className="row" style={{ gap: 8 }}><strong>{m.source_kind}</strong><span className={`pill ${mh.tone}`}>{mh.label}</span></div><div className="subtle" style={{ marginTop: 2 }}>{m.account_id || "default"}{m.last_error ? ` · ${m.last_error}` : ""}</div></div>
                      {m.enabled && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run(`mon_dis:${m.source_kind}`, () => apiSend("/api/desk/kageha/monitoring", "POST", { source_kind: m.source_kind, account_id: m.account_id || "primary", enabled: false }), `Disabled ${m.source_kind} monitor.`)}>Disable</button>}
                    </div>
                  );})}
                </>
              )}
            </Card>
            <div className="card between">
              <div><div className="card-title"><Globe size={16} style={{ color: "var(--accent)" }} /> Public Connection Address</div><div className="subtle mono" style={{ marginTop: 4 }}>{publicUrl}</div></div>
              <div className="row"><span className={`pill ${isHttps ? "ok" : "warn"}`}>{tunnel?.active ? (tunnel.stable ? "Tunnel · Stable" : "Tunnel · Ephemeral") : isHttps ? "HTTPS Ready" : "Localhost Only"}</span><button type="button" className="btn sm" onClick={() => setDrawer("tunnel")}>Manage Tunnel</button></div>
            </div>
          </div>
        )}
      </div>

      <Drawer open={drawer !== null} title={drawerTitle} subtitle={drawerSub} onClose={() => setDrawer(null)}>
        {activeChannelForm && (
          <>
            {activeChannelForm.id === "whatsapp_qr" && wa.sidecar_available === false && <SubNotice warn mb={12} title="WhatsApp QR Sidecar Not Installed" body={wa.sidecar_error} copy="npm --prefix sidecars/whatsapp-qr install" copyLabel="install command" onNotice={onNotice} />}
            {activeChannelForm.id === "twilio_sms" && !channels.twilio_sms?.configured && <SubNotice mb={12} title="Configure Twilio via Environment" body={<>Set <code>TWILIO_ACCOUNT_SID</code>, <code>TWILIO_AUTH_TOKEN</code>, and <code>TWILIO_SMS_FROM</code> in <code>~/.yori/.env</code> and point your Twilio webhook to:</>} copy={`${publicUrl}/hooks/twilio/sms`} copyLabel="Twilio SMS webhook" onNotice={onNotice} />}
            <ChannelDrawer def={activeChannelForm} ch={channels[activeChannelForm.id] || {}} publicUrl={publicUrl} f={f} set={set} defaults={defaults} v={v} busy={busy} run={run} onNotice={onNotice} pendingSenders={pendingSenders} onStartVerify={(chId, acct) => {
              set("vChannel", chId); if (acct) set("vAcct", acct);
              if (chId === "telegram" && Array.isArray(tg.allowed_chat_ids) && tg.allowed_chat_ids[0]) set("vPeer", String(tg.allowed_chat_ids[0]));
              if (chId === "whatsapp_qr" && wa.me) set("vPeer", `+${String(wa.me).split(":")[0].replace(/^\+/, "")}`);
              setDrawer("verify_link");
            }} />
          </>
        )}

        {drawer === "verify_link" && (() => {
          const configuredDefault = tg.configured ? "telegram" : wa.connected ? "whatsapp_qr" : emailCh.configured ? "email" : channels.mac_imessage?.configured ? "mac_imessage" : linq.configured ? "linq" : "telegram";
          const sel = v("vChannel", configuredDefault);
          const [peerLabel, peerPh, peerTip] = PEER_META[sel] || ["Phone Number or Chat ID", "+15551234567", ""];
          const selConfigured = Boolean({ telegram: tg.configured, whatsapp_qr: wa.connected, email: emailCh.configured, linq: linq.configured, mac_imessage: channels.mac_imessage?.configured, twilio_sms: channels.twilio_sms?.configured }[sel]);
          return (
            <div className="stack">
              {!selConfigured && <div className="subcard between" style={{ borderColor: "var(--warn)", gap: 8 }}><span style={{ fontSize: 12.5 }}>Configure <strong>{channelLabel(sel)}</strong> first before generating a verification code.</span><button type="button" className="btn sm primary" onClick={() => setDrawer(sel === "mac_imessage" ? "mac_bridge" : sel)}>Configure</button></div>}
              <form className="stack" onSubmit={submit(() => { if (!v("vPeer").trim()) return onError("Enter your phone number, email, or chat ID."); void run("challenge", async () => { const res = await apiSend<any>("/api/desk/links/challenge", "POST", { channel_id: sel, provider_account: v("vAcct").trim(), peer_id: v("vPeer").trim(), conversation_kind: "private" }); setChallenge(res); onNotice(res.instruction); }); })}>
                <FieldList f={f} set={set} specs={[{ k: "vChannel", l: "Channel", t: "select", def: configuredDefault, opts: [["telegram", "Telegram"], ["whatsapp_qr", "WhatsApp"], ["email", "Email (Dedicated Agent Address)"], ["mac_imessage", "Mac Messages"], ["linq", "iMessage (Linq)"], ["twilio_sms", "SMS (Twilio)"]] }, { k: "vPeer", l: peerLabel, ph: peerPh }, { k: "vAcct", l: "Bot / Number Account (optional)", ph: "Leave blank to match automatically" }]} />
                {peerTip && <div className="subtle" style={{ fontSize: 12 }}>{peerTip}</div>}
                <button type="submit" className="btn primary" disabled={busy !== null}>Generate Verification Code</button>
              </form>
              {challenge && <div className="subcard stack" style={{ borderColor: "var(--accent)", gap: 8 }}>{challenge.deep_link && <a className="btn primary" href={challenge.deep_link} target="_blank" rel="noreferrer" style={{ justifyContent: "center" }}><Send size={14} /> Open in Telegram (1-Tap Verify)</a>}<div className="subtle">Or reply from your private chat:</div><CopyRow text={`verify ${challenge.code}`} label="verification command" strong onNotice={onNotice} /><div className="subtle">Single-use · expires {new Date(challenge.expires_at).toLocaleTimeString()}</div></div>}
            </div>
          );
        })()}

        {drawer === "tunnel" && (
          <div className="stack">
            {mode === "local" && (
              <div className="subcard stack">
                {!tunnel?.active && !tunnel?.available?.tailscale && !tunnel?.available?.cloudflared
                  ? <SubNotice title="No tunnel binary detected" body={<>Install <code>cloudflared</code> or enable Tailscale Funnel for 1-click HTTPS webhooks (Telegram polling &amp; Google OAuth do not need a tunnel):</>} copy="brew install cloudflared" copyLabel="install cloudflared" onNotice={onNotice} />
                  : <div className="row">{tunnel?.active ? <button type="button" className="btn danger" disabled={busy !== null} onClick={() => run("t_stop", async () => setTunnel((await apiSend<any>("/api/desk/tunnel/stop", "POST")).tunnel), "Stopped HTTPS tunnel.")}>Stop Tunnel</button> : (<>{tunnel?.available?.tailscale && <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("t_ts", async () => { const r = await apiSend<any>("/api/desk/tunnel/start", "POST", { provider: "tailscale_funnel" }); setTunnel(r.tunnel); onNotice(`Tunnel active: ${r.url}`); })}>Tailscale Funnel (Stable)</button>}{tunnel?.available?.cloudflared && <button type="button" className="btn" disabled={busy !== null} onClick={() => run("t_cf", async () => { const r = await apiSend<any>("/api/desk/tunnel/start", "POST", { provider: "cloudflared_quick" }); setTunnel(r.tunnel); onNotice(`Tunnel active: ${r.url}`); })}>Cloudflare Quick (Ephemeral)</button>}</>)}</div>}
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
            {mode === "local" && <SubNotice title="Local macOS Messages.app (Recommended)" body={<>{channels.mac_imessage?.fda_ok === false && <div style={{ color: "var(--warn)", marginBottom: 4 }}>{channels.mac_imessage.fda_error}</div>}Add <code>YORI_MAC_MESSAGES=1</code> to <code>~/.yori/.env</code> (or run <code>yori init</code>), restart Yori, and grant <strong>Full Disk Access</strong> + <strong>Automation → Messages</strong> in macOS System Settings → Privacy &amp; Security.</>} copy="YORI_MAC_MESSAGES=1" copyLabel="env setting" onNotice={onNotice} />}
            <details open={mode === "hub"}><summary className="subtle" style={{ cursor: "pointer", fontSize: 12.5 }}>Remote Hub relay (<code>yori mac-bridge</code>)</summary>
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
                      {a.connected && <div className="row"><input style={{ flex: 1 }} placeholder="Label (e.g. personal)" value={f[`lbl_${a.id}`] ?? a.label ?? ""} onChange={(e) => set(`lbl_${a.id}`, e.target.value)} /><button type="button" className="btn sm" onClick={() => run(`gml:${a.id}`, () => kagehaInt(`${base}/label`, "PUT", { label: (f[`lbl_${a.id}`] ?? a.label ?? "").trim() }), "Updated Gmail label.")}>Save Label</button></div>}
                    </div>
                  );
                })}
                <div className="between" style={{ marginTop: 10 }}><FieldList f={f} set={set} specs={[{ k: "gmailSend", l: "Include send scope", t: "checkbox", def: true, fontSize: 12.5 }]} /><button type="button" className="btn sm" onClick={() => run("gm2", async () => { const r = await kagehaInt("gmail/accounts", "POST"); openOAuth(r, `/api/desk/kageha/integrations/gmail/accounts/${r.account}/sign-in`, "Gmail"); })}>+ Add Account</button></div>
              </div>
            )}
            <div className="subcard stack">
              <div className="between"><strong style={{ fontSize: 13 }}>Google OAuth Client</strong><div className="row"><a className="btn ghost sm" href="https://console.cloud.google.com/apis/credentials" target="_blank" rel="noreferrer">Google Console</a>{defaultsAvail.gmail && <button type="button" className="btn sm" onClick={() => run("def_gm", () => apiSend("/api/desk/integrations/gmail/apply-defaults", "POST"), "Applied Google OAuth defaults.")}>Use Defaults</button>}</div></div>
              <div className="subtle" style={{ fontSize: 12 }}>Google OAuth works directly on <code>{window.location.origin}</code> without an HTTPS tunnel.</div>
              <CopyRow text={`${integrationBase}/gmail/callback`} label="Redirect URI" onNotice={onNotice} />
              {oauthSetupCard("", "gm_s", "gmail/setup", [{ k: "gmCid", l: "Google Client ID", ph: "Google Client ID" }, { k: "gmSec", l: "Google Client Secret", t: "password", ph: "Google Client Secret" }], "gmSec", () => ({ client_id: v("gmCid").trim(), client_secret: v("gmSec").trim(), redirect_uri: `${integrationBase}/gmail/callback` }), "Saved Google OAuth setup.", "Save Google OAuth", true, !v("gmCid").trim())}
            </div>
            <div className="subcard stack">
              <div className="between"><strong style={{ fontSize: 13 }}>Gmail Email-to-Assistant Pairing</strong><span className={`pill ${emailCmd.state === "enabled" ? "ok" : emailCmd.state === "reconnect" ? "warn" : ""}`}>{emailCmd.state || "unconfigured"}</span></div>
              {emailCmd.mailbox_email && emailCmd.owner_email && <div className="subtle">Paired: <strong>{emailCmd.owner_email}</strong> → <strong>{emailCmd.mailbox_email}</strong>{emailCmd.held ? ` · ${emailCmd.held} held` : ""}</div>}
              {emailCmd.error && <div className="subtle" style={{ color: "var(--warn)" }}>{emailCmd.error}</div>}
              {Array.isArray(emailCmd.accounts) && emailCmd.accounts.length >= 2 ? <FieldList f={f} set={set} defaults={defaults} specs={[{ k: "pairMailbox", l: "Dedicated Agent Gmail (with send scope)", t: "select", opts: [["", "Choose agent mailbox…"], ...emailCmd.accounts.map((a: any) => [a.id, `${a.email}${a.send_enabled ? "" : " (needs send scope)"}`]) as [string, string][]] }, { k: "pairOwner", l: "Your Owner Gmail", t: "select", opts: [["", "Choose owner Gmail…"], ...emailCmd.accounts.map((a: any) => [a.id, a.email]) as [string, string][]] }]} /> : <p className="subtle" style={{ margin: 0 }}>Sign in to two Gmail accounts above (your personal Gmail + a dedicated agent Gmail with send scope) to enable native Gmail email commands.</p>}
              <div className="row">{emailCmd.state !== "enabled" ? <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => run("em_on", async () => { if (v("pairMailbox").trim() && v("pairOwner").trim()) await apiSend("/api/desk/kageha/email-commands", "POST", { op: "configure", mailbox: v("pairMailbox").trim(), owner: v("pairOwner").trim() }); await apiSend("/api/desk/kageha/email-commands", "POST", { op: "enable" }); }, "Enabled Gmail email-to-assistant commands.")}>Enable Email Commands</button> : <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("em_off", () => apiSend("/api/desk/kageha/email-commands", "POST", { op: "pause" }), "Paused Gmail email commands.")}>Pause</button>}</div>
            </div>
          </div>
        )}

        {activeOther && (() => {
          const [pInfo, isCalendar] = [prov(activeOther.id), activeOther.id.startsWith("google-calendar")];
          const [calWriteEnabled, calWriteGranted] = [Boolean(pInfo.calendar_write_enabled), Boolean(pInfo.calendar_write_granted)];
          const needsCalReconnect = Boolean(calReconnectRequired[activeOther.id] || (calWriteEnabled && !calWriteGranted));
          const caps = capabilityPillsFor(pInfo);
          return (
            <div className="stack">
              <p className="muted" style={{ marginTop: 0 }}>{activeOther.note}</p>
              {caps.length > 0 && <div className="subcard between" style={{ marginTop: 0 }}><span className="subtle" style={{ fontWeight: 600 }}>Verified Capabilities</span><div className="row" style={{ gap: 4 }}>{caps.map((c) => <span key={c.label} className={`pill ${c.accent ? "accent" : ""}`}>{c.label}</span>)}</div></div>}
              {isCalendar && (
                <div className="subcard stack" style={{ marginTop: 0, gap: 8, borderColor: needsCalReconnect ? "var(--warn)" : undefined }}>
                  <div className="between">
                    <div><strong style={{ fontSize: 13 }}>Enable Calendar Event Writes</strong><div className="subtle" style={{ marginTop: 2 }}>Opt-in write scope. External attendee invitations still require your explicit approval.</div></div>
                    <Switch checked={calWriteEnabled} label="Enable Calendar Event Writes" disabled={busy !== null} onClick={() => run(`cal_w:${activeOther.id}`, async () => {
                      const nextEnabled = !calWriteEnabled;
                      const res = await kagehaInt<{ reconnect_required?: boolean }>(`${encodeURIComponent(activeOther.id)}/calendar-write`, "POST", { enabled: nextEnabled });
                      setCalReconnectRequired((p) => ({ ...p, [activeOther.id]: Boolean(res?.reconnect_required) }));
                      onNotice(res?.reconnect_required ? "Calendar event writes enabled — reconnect Google Calendar to grant write scope." : nextEnabled ? "Calendar event writes enabled." : "Calendar event writes disabled (read-only).");
                    })} />
                  </div>
                  <div className="row" style={{ gap: 6 }}>{calWriteGranted ? <span className="pill ok">Write scope granted</span> : calWriteEnabled ? <span className="pill warn">Reconnect required for write scope</span> : <span className="pill">Read-only scope</span>}</div>
                  {needsCalReconnect && <div className="subtle" role="status" style={{ color: "var(--warn)" }}>Reconnect required: click <strong>{pInfo.connected ? `Reconnect ${activeOther.label}` : `Connect ${activeOther.label}`}</strong> below to authorize <code>calendar.events</code> write permission.</div>}
                </div>
              )}
              <CopyRow text={`${integrationBase}/${activeOther.id}/callback`} label="Callback URL" onNotice={onNotice} />
              {activeOther.token && <FieldList f={f} set={set} specs={[{ k: `tok_${activeOther.id}`, l: "Personal Access Token", t: "password", ph: "ghp_..." }]} />}
              <div className="row"><button type="button" className="btn primary" disabled={busy !== null} onClick={() => run(`conn:${activeOther.id}`, async () => { const tok = v(`tok_${activeOther.id}`).trim(); openOAuth(await kagehaInt(`${activeOther.id}/connect`, "POST", tok ? { token: tok } : {}), `/api/desk/kageha/integrations/${activeOther.id}/sign-in`, activeOther.label); })}><Check size={14} /> {pInfo.connected ? `Reconnect ${activeOther.label}` : `Connect ${activeOther.label}`}</button><a className="btn sm" href={activeOther.consoleUrl} target="_blank" rel="noreferrer">Developer Console</a></div>
              {oauthSetupCard("Custom OAuth Credentials (optional)", `set:${activeOther.id}`, `${activeOther.id}/setup`, [{ k: `cid_${activeOther.id}`, l: "Client ID", ph: "Client ID" }, { k: `csec_${activeOther.id}`, l: "Client Secret", t: "password", ph: "Client Secret" }], `csec_${activeOther.id}`, () => ({ client_id: v(`cid_${activeOther.id}`).trim(), client_secret: v(`csec_${activeOther.id}`).trim(), redirect_uri: `${integrationBase}/${activeOther.id}/callback` }), `Saved ${activeOther.label} credentials.`, "Save OAuth Credentials", false)}
            </div>
          );
        })()}

        {drawer === "mcp" && (
          <form className="stack" onSubmit={submit(() => void run("mcp_add", async () => {
            if (v("mcpJson").trim()) { await apiSend("/api/desk/kageha/mcp", "POST", { json: v("mcpJson").trim() }); set("mcpJson", ""); }
            else {
              const t = v("mcpTransport", "http");
              await apiSend("/api/desk/kageha/mcp", "POST", { name: v("mcpName").trim(), transport: t, enabled: true, ...(t === "http" ? { url: v("mcpUrl").trim() } : { command: v("mcpCmd").trim(), args: v("mcpArgs").split(" ").map((s: string) => s.trim()).filter(Boolean) }) });
              ["mcpName", "mcpUrl", "mcpCmd", "mcpArgs"].forEach((k) => set(k, ""));
            }
            setDrawer(null);
          }, "Saved MCP server."))}>
            <FieldList f={f} set={set} specs={[{ k: "mcpName", l: "Server Name", ph: "e.g. notion" }, { k: "mcpTransport", l: "Transport", t: "select", def: "http", opts: [["http", "HTTP / Streamable"], ["stdio", "Local Stdio Command"]] }, { k: "mcpUrl", l: "Server URL", ph: "https://...", when: v("mcpTransport", "http") === "http" }, { k: "mcpCmd", l: "Command", ph: "python3 / npx", when: v("mcpTransport", "http") !== "http" }, { k: "mcpArgs", l: "Arguments", ph: "Arguments", when: v("mcpTransport", "http") !== "http" }, { k: "mcpJson", l: "Or Paste JSON Config", t: "textarea", ph: '{"mcpServers": {...}}' }]} />
            <button type="submit" className="btn primary" disabled={busy !== null}><CheckCircle2 size={14} /> Save MCP Server</button>
          </form>
        )}

        {drawer?.startsWith("mcp_keys:") && (() => {
          const target = drawer.slice(9);
          return (
            <form className="stack" onSubmit={submit(() => { if (v("mcpKeyName").trim() && v("mcpKeyVal").trim()) void run("mcp_k", async () => { await apiSend("/api/desk/kageha/mcp", "POST", { name: target, env: { [v("mcpKeyName").trim()]: v("mcpKeyVal").trim() }, enabled: true }); set("mcpKeyName", ""); set("mcpKeyVal", ""); setDrawer(null); }, `Saved encrypted secret for ${target} and activated MCP server.`); })}>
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
