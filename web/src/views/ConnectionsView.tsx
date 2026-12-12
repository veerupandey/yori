import React, { useEffect, useState } from "react";
import {
  Activity,
  Calendar,
  Check,
  CheckCircle2,
  Copy,
  Eye,
  Globe,
  HardDrive,
  Instagram,
  KeyRound,
  Link2,
  Mail,
  MessageCircle,
  MessageSquare,
  Phone,
  PhoneCall,
  PhoneOff,
  Plus,
  Send,
  Server,
  ShieldCheck,
  ShoppingBag,
  Smartphone,
  Star,
  Trash2,
  Unlink,
} from "lucide-react";
import { api, channelLabel, copyText, VerifiedChannelLink } from "../api";
import { Drawer } from "../components/Drawer";

interface TunnelInfo {
  available?: { cloudflared?: boolean; tailscale?: boolean };
  active?: boolean;
  provider?: string | null;
  url?: string | null;
  stable?: boolean;
  error?: string | null;
}

export type ConnectionsSubTab = "messaging" | "apps" | "monitoring";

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

const INSTAGRAM_FEATURES = ["read", "publish", "comments", "messages", "insights"] as const;
const SHOPIFY_SCOPES = ["read_products", "read_inventory", "read_orders", "write_products"] as const;

const OTHER_PROVIDERS = [
  {
    id: "google-calendar",
    label: "Google Calendar",
    consoleUrl: "https://console.cloud.google.com/apis/credentials",
    note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.",
    supportsToken: false,
  },
  {
    id: "google-drive",
    label: "Google Drive",
    consoleUrl: "https://console.cloud.google.com/apis/credentials",
    note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.",
    supportsToken: false,
  },
  {
    id: "github",
    label: "GitHub",
    consoleUrl: "https://github.com/settings/developers",
    note: "Connect with an OAuth App or paste a Personal Access Token directly.",
    supportsToken: true,
  },
  {
    id: "linkedin",
    label: "LinkedIn",
    consoleUrl: "https://www.linkedin.com/developers/apps",
    note: "Create a LinkedIn Developer App with Sign In with LinkedIn using OpenID Connect.",
    supportsToken: false,
  },
  {
    id: "twitter",
    label: "X (Twitter)",
    consoleUrl: "https://developer.x.com/en/portal/dashboard",
    note: "Enable OAuth 2.0 User Authentication in the X Developer Portal.",
    supportsToken: false,
  },
] as const;

export function ConnectionsView({
  mode,
  subTab,
  onSubTabChange,
  externalDrawer,
  onClearExternalDrawer,
  links,
  preferredLinkId,
  monitors,
  channels,
  integrations,
  publicUrl,
  kagehaReachable,
  onUpdated,
  onNotice,
  onError,
}: Props) {
  const [drawer, setDrawer] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);

  // Verify channel drawer state
  const [vChannel, setVChannel] = useState("linq");
  const [vPeer, setVPeer] = useState("");
  const [vProviderAcct, setVProviderAcct] = useState("");
  const [challenge, setChallenge] = useState<{ code: string; instruction: string; expires_at: number } | null>(null);
  const [pingResult, setPingResult] = useState<Record<string, any>>({});

  // Tunnel & public URL state
  const [tunnel, setTunnel] = useState<TunnelInfo | null>(null);
  const [publicUrlDraft, setPublicUrlDraft] = useState(publicUrl);
  const [cfToken, setCfToken] = useState("");
  const [cfDomain, setCfDomain] = useState("");

  // Linq & other channel forms
  const linqInfo = channels.linq || {};
  const [linqApiToken, setLinqApiToken] = useState("");
  const [linqWebhookSecret, setLinqWebhookSecret] = useState("");
  const [linqFrom, setLinqFrom] = useState(linqInfo.from_number || "");
  const [linqAllowed, setLinqAllowed] = useState(
    Array.isArray(linqInfo.allowed_senders) ? linqInfo.allowed_senders.join(", ") : ""
  );
  const [testTarget, setTestTarget] = useState<Record<string, string>>({});
  const [bridgeToken, setBridgeToken] = useState<string | null>(null);

  // Monitoring & Voice state
  const [monEmailAcct, setMonEmailAcct] = useState("primary");
  const [monCalAcct, setMonCalAcct] = useState("primary");
  const [voiceDest, setVoiceDest] = useState("");
  const [voiceParty, setVoiceParty] = useState("");
  const [voicePurpose, setVoicePurpose] = useState("");
  const [voiceCapUsd, setVoiceCapUsd] = useState("");
  const [voiceOwnerPhone, setVoiceOwnerPhone] = useState("");
  const [activeCall, setActiveCall] = useState<any | null>(null);

  // Integrations drawer state
  const gmail = integrations.providers?.gmail || {};
  const emailCmd = integrations.email_commands || {};
  const defaultsAvail: Record<string, boolean> = integrations.oauth_defaults_available || {};
  const integrationBase: string = integrations.integration_callback_base || `${publicUrl}/api/integrations`;
  const [gmailClientId, setGmailClientId] = useState("");
  const [gmailClientSecret, setGmailClientSecret] = useState("");
  const [gmailEnableSend, setGmailEnableSend] = useState(true);
  const [labelDrafts, setLabelDrafts] = useState<Record<string, string>>({});
  const [pairMailbox, setPairMailbox] = useState("");
  const [pairOwner, setPairOwner] = useState("");

  const igSetup = integrations.instagram_setup || {};
  const metaSetup = integrations.meta_setup || {};
  const socialAccounts: any[] = integrations.social?.accounts || [];
  const [igClientId, setIgClientId] = useState("");
  const [igSecret, setIgSecret] = useState("");
  const [igVerify, setIgVerify] = useState("");
  const [igVersion, setIgVersion] = useState("v25.0");
  const [igFeatures, setIgFeatures] = useState<string[]>(["read", "publish", "comments", "messages"]);
  const [metaClientId, setMetaClientId] = useState("");
  const [metaSecret, setMetaSecret] = useState("");
  const [metaConfigId, setMetaConfigId] = useState("");
  const [metaVerify, setMetaVerify] = useState("");

  const shopify = integrations.shopify || {};
  const shopifySetup = integrations.shopify_setup || {};
  const [shopClientId, setShopClientId] = useState("");
  const [shopSecret, setShopSecret] = useState("");
  const [shopVersion, setShopVersion] = useState("2026-07");
  const [shopMode, setShopMode] = useState<"oauth" | "client_credentials">("oauth");
  const [shopScopes, setShopScopes] = useState<string[]>(["read_products", "read_inventory", "read_orders"]);
  const [shopDomain, setShopDomain] = useState("");

  const [otherSetup, setOtherSetup] = useState<
    Record<string, { clientId: string; clientSecret: string; token: string }>
  >({});

  const [mcpName, setMcpName] = useState("");
  const [mcpTransport, setMcpTransport] = useState<"http" | "stdio">("http");
  const [mcpUrl, setMcpUrl] = useState("");
  const [mcpCommand, setMcpCommand] = useState("");
  const [mcpArgs, setMcpArgs] = useState("");
  const [mcpImportJson, setMcpImportJson] = useState("");
  const [mcpKeyName, setMcpKeyName] = useState("");
  const [mcpKeyVal, setMcpKeyVal] = useState("");

  useEffect(() => {
    if (externalDrawer) {
      setDrawer(externalDrawer);
      onClearExternalDrawer?.();
    }
  }, [externalDrawer, onClearExternalDrawer]);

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
      api<TunnelInfo>("/api/desk/tunnel").then(setTunnel).catch(() => {});
    }
  }, [mode, publicUrl]);

  useEffect(() => {
    if (igSetup.client_id && !igClientId) setIgClientId(igSetup.client_id);
    if (igSetup.api_version) setIgVersion(igSetup.api_version);
    if (Array.isArray(igSetup.features) && igSetup.features.length) setIgFeatures(igSetup.features);
  }, [igSetup.client_id, igSetup.api_version]);

  useEffect(() => {
    if (metaSetup.client_id && !metaClientId) setMetaClientId(metaSetup.client_id);
    if (metaSetup.config_id && !metaConfigId) setMetaConfigId(metaSetup.config_id);
  }, [metaSetup.client_id, metaSetup.config_id]);

  useEffect(() => {
    if (shopifySetup.client_id && !shopClientId) setShopClientId(shopifySetup.client_id);
    if (shopifySetup.api_version) setShopVersion(shopifySetup.api_version);
    if (shopifySetup.mode === "client_credentials" || shopifySetup.mode === "oauth") setShopMode(shopifySetup.mode);
    if (Array.isArray(shopifySetup.scopes) && shopifySetup.scopes.length) setShopScopes(shopifySetup.scopes);
  }, [shopifySetup.client_id, shopifySetup.api_version, shopifySetup.mode]);

  useEffect(() => {
    if (emailCmd.mailbox && !pairMailbox) setPairMailbox(emailCmd.mailbox);
    if (emailCmd.owner && !pairOwner) setPairOwner(emailCmd.owner);
  }, [emailCmd.mailbox, emailCmd.owner]);

  async function run(tag: string, fn: () => Promise<void>) {
    setBusy(tag);
    try {
      await fn();
    } catch (err: any) {
      onError(err.message || "Operation failed");
    } finally {
      setBusy(null);
    }
  }

  function openSignIn(path: string, attempt?: number) {
    window.open(attempt ? `${path}?attempt=${attempt}` : path, "_blank", "noopener,noreferrer");
  }

  function toggleArray(list: string[], val: string, setter: (next: string[]) => void) {
    if (list.includes(val)) {
      if (list.length > 1) setter(list.filter((x) => x !== val));
    } else {
      setter([...list, val]);
    }
  }

  const activeLinks = links.filter((l) => l.status === "active");
  const isHttps = publicUrl.startsWith("https://");
  const pendingSenders: Array<{ sender: string; preview: string }> = Array.isArray(linqInfo.pending_senders)
    ? linqInfo.pending_senders
    : [];

  const allGmailAccounts: any[] = [
    ...(gmail.id ? [{ ...gmail, isPrimary: true }] : []),
    ...(Array.isArray(gmail.accounts) ? gmail.accounts.map((a: any) => ({ ...a, isPrimary: false })) : []),
  ];
  const connectedGmailAccounts = allGmailAccounts.filter((a) => a.connected && a.email);
  const mcpServers: any[] = Array.isArray(integrations.mcp?.servers)
    ? integrations.mcp.servers
    : Array.isArray(integrations.mcp)
    ? integrations.mcp
    : [];

  const emailMonitor = monitors.find((m) => m.source_kind === "email" && m.enabled);
  const calMonitor = monitors.find((m) => m.source_kind === "calendar" && m.enabled);

  // Actions
  async function issueChallenge(e: React.FormEvent) {
    e.preventDefault();
    if (!vPeer.trim()) return onError("Enter your phone number, chat ID, or handle.");
    await run("challenge", async () => {
      const res = await api<{ code: string; instruction: string; expires_at: number }>("/api/desk/links/challenge", {
        method: "POST",
        body: JSON.stringify({
          channel_id: vChannel,
          provider_account: vProviderAcct.trim(),
          peer_id: vPeer.trim(),
          conversation_kind: "private",
        }),
      });
      setChallenge(res);
      onNotice(res.instruction);
    });
  }

  async function toggleMonitor(sourceKind: "email" | "calendar", accountId: string, enabled: boolean) {
    await run(`mon:${sourceKind}`, async () => {
      const res = await api<any>("/api/desk/kageha/monitoring", {
        method: "POST",
        body: JSON.stringify({
          source_kind: sourceKind,
          account_id: accountId.trim() || "primary",
          enabled,
          cadence_secs: 300,
        }),
      });
      onNotice(
        enabled
          ? `Enabled ${sourceKind} watch (${accountId || "primary"}).`
          : `Disabled ${sourceKind} watch (${res.cancelled_wakeups || 0} pending wakeup(s) cancelled).`
      );
      await onUpdated();
    });
  }

  async function startVoiceCall(e: React.FormEvent) {
    e.preventDefault();
    if (!voiceDest.trim() || !voicePurpose.trim()) return;
    await run("voice_start", async () => {
      const capCents = voiceCapUsd.trim() ? Math.round(Number(voiceCapUsd) * 100) : undefined;
      const res = await api<any>("/api/desk/voice/calls", {
        method: "POST",
        body: JSON.stringify({
          destination: voiceDest.trim(),
          counterparty: voiceParty.trim() || voiceDest.trim(),
          purpose: voicePurpose.trim(),
          ...(capCents && !Number.isNaN(capCents) ? { max_spend_cents: capCents, currency: "USD" } : {}),
        }),
      });
      setActiveCall(res.call || res);
      onNotice(res.dialed ? `Dialing ${voiceDest.trim()} via Twilio Voice.` : "Created delegated call session.");
      await onUpdated();
    });
  }

  async function takeoverCall() {
    if (!activeCall?.id) return;
    await run("voice_takeover", async () => {
      const res = await api<any>(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/takeover`, {
        method: "POST",
        body: JSON.stringify({
          owner_phone: voiceOwnerPhone.trim() || undefined,
        }),
      });
      setActiveCall(res.call || { ...activeCall, state: "owner_takeover" });
      onNotice("Owner takeover active — Yori is silenced on this call.");
    });
  }

  async function hangupCall() {
    if (!activeCall?.id) return;
    await run("voice_hangup", async () => {
      await api(`/api/desk/voice/calls/${encodeURIComponent(activeCall.id)}/hangup`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      setActiveCall(null);
      onNotice("Call ended.");
    });
  }

  const channelTiles = [
    {
      id: "linq",
      name: "iMessage (Linq)",
      desc: linqInfo.from_number ? `From ${linqInfo.from_number}` : "Native iMessage webhook & allowlist",
      ready: Boolean(linqInfo.configured),
      alertCount: pendingSenders.length,
      icon: <MessageCircle size={18} />,
    },
    {
      id: "telegram",
      name: "Telegram",
      desc: "Private bot chat & instant commands",
      ready: Boolean(channels.telegram?.configured || channels.telegram?.connected),
      alertCount: 0,
      icon: <Send size={18} />,
    },
    {
      id: "twilio_sms",
      name: "SMS & Voice (Twilio)",
      desc: "Programmable SMS & delegated voice",
      ready: Boolean(channels.twilio_sms?.configured || channels.twilio_sms?.connected),
      alertCount: 0,
      icon: <Phone size={18} />,
    },
    {
      id: "whatsapp_qr",
      name: "WhatsApp",
      desc: "Linked-device QR bridge",
      ready: Boolean(channels.whatsapp_qr?.connected || channels.whatsapp_qr?.configured),
      alertCount: 0,
      icon: <MessageSquare size={18} />,
    },
    {
      id: "mac_bridge",
      name: "Mac Messages Bridge",
      desc: "Relay Messages.app from macOS",
      ready: Boolean(channels.mac_imessage?.local_enabled || channels.mac_imessage?.configured),
      alertCount: 0,
      icon: <Smartphone size={18} />,
    },
  ];

  const appTiles = [
    {
      id: "gmail",
      name: "Gmail",
      connected: connectedGmailAccounts.length > 0,
      meta: connectedGmailAccounts.length
        ? connectedGmailAccounts.map((a) => a.email).join(", ")
        : "Read, draft & send email via OAuth",
      icon: <Mail size={18} />,
    },
    {
      id: "google-calendar",
      name: "Google Calendar",
      connected: Boolean(integrations.providers?.["google-calendar"]?.connected),
      meta: integrations.providers?.["google-calendar"]?.email || "Availability & event sync",
      icon: <Calendar size={18} />,
    },
    {
      id: "google-drive",
      name: "Google Drive",
      connected: Boolean(integrations.providers?.["google-drive"]?.connected),
      meta: integrations.providers?.["google-drive"]?.email || "Search & reference cloud docs",
      icon: <HardDrive size={18} />,
    },
    {
      id: "social",
      name: "Instagram & Meta",
      connected: socialAccounts.length > 0,
      meta: socialAccounts.length ? `${socialAccounts.length} account(s) linked` : "Comments, DMs, publishing & insights",
      icon: <Instagram size={18} />,
    },
    {
      id: "shopify",
      name: "Shopify",
      connected: Boolean(Array.isArray(shopify.stores) && shopify.stores.length > 0),
      meta:
        Array.isArray(shopify.stores) && shopify.stores.length
          ? shopify.stores.map((s: any) => s.shop).join(", ")
          : "Products, inventory & orders",
      icon: <ShoppingBag size={18} />,
    },
    {
      id: "github",
      name: "GitHub",
      connected: Boolean(integrations.providers?.github?.connected),
      meta: integrations.providers?.github?.email || integrations.providers?.github?.handle || "Repos, issues & PRs (OAuth or PAT)",
      icon: <Link2 size={18} />,
    },
    {
      id: "linkedin",
      name: "LinkedIn",
      connected: Boolean(integrations.providers?.linkedin?.connected),
      meta: integrations.providers?.linkedin?.email || "Profile & publishing via OAuth",
      icon: <Globe size={18} />,
    },
    {
      id: "twitter",
      name: "X (Twitter)",
      connected: Boolean(integrations.providers?.twitter?.connected),
      meta: integrations.providers?.twitter?.handle || "Timeline & posting via OAuth 2.0",
      icon: <Globe size={18} />,
    },
  ];

  const drawerMeta: Record<string, { title: string; subtitle: string }> = {
    verify_link: { title: "Link a Private Channel", subtitle: "One-time proof-of-possession verification" },
    tunnel: { title: "Public HTTPS & Tunnel", subtitle: "Required for webhooks and non-localhost OAuth" },
    linq: { title: "iMessage over Linq", subtitle: "Live webhook, API token, and sender allowlist" },
    telegram: { title: "Telegram", subtitle: "Test and verify Telegram bot delivery" },
    twilio_sms: { title: "Twilio SMS & Voice", subtitle: "Test SMS delivery and carrier settings" },
    whatsapp_qr: { title: "WhatsApp", subtitle: "Scan QR code or send a test ping" },
    mac_bridge: { title: "Mac Messages Bridge", subtitle: "Relay macOS Messages.app to Yori" },
    gmail: { title: "Gmail & Email Commands", subtitle: "Google OAuth accounts, labels, and inbox pairing" },
    social: { title: "Instagram & Meta", subtitle: "Graph API setup and connected social accounts" },
    shopify: { title: "Shopify", subtitle: "Store OAuth / client credentials and health checks" },
    mcp: { title: "Add MCP Server", subtitle: "Connect external tools over HTTP, Stdio, or JSON" },
    "google-calendar": { title: "Google Calendar", subtitle: "OAuth setup and connection" },
    "google-drive": { title: "Google Drive", subtitle: "OAuth setup and connection" },
    github: { title: "GitHub", subtitle: "OAuth App or Personal Access Token" },
    linkedin: { title: "LinkedIn", subtitle: "OAuth App setup and connection" },
    twitter: { title: "X (Twitter)", subtitle: "OAuth 2.0 setup and connection" },
  };

  const activeOther = OTHER_PROVIDERS.find((p) => p.id === drawer);

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Connections</h1>
            <p className="view-subtitle">
              Private messaging channels, connected accounts, background monitoring, and live voice delegation.
            </p>
          </div>
          <div className="row">
            <button type="button" className="btn sm" onClick={() => setDrawer("tunnel")}>
              <Globe size={14} />
              {isHttps ? "HTTPS Ready" : "Localhost Only"}
            </button>
            <button type="button" className="btn primary sm" onClick={() => setDrawer("verify_link")}>
              <Plus size={14} /> Link Channel
            </button>
          </div>
        </div>

        <div className="segmented" role="tablist" aria-label="Connections sections">
          <button
            type="button"
            role="tab"
            aria-selected={subTab === "messaging"}
            className={subTab === "messaging" ? "active" : ""}
            onClick={() => onSubTabChange("messaging")}
          >
            <MessageCircle size={14} /> Messaging
            {activeLinks.length > 0 && <span className="pill ok" style={{ padding: "1px 6px" }}>{activeLinks.length}</span>}
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={subTab === "apps"}
            className={subTab === "apps" ? "active" : ""}
            onClick={() => onSubTabChange("apps")}
          >
            <Link2 size={14} /> Apps &amp; MCP
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={subTab === "monitoring"}
            className={subTab === "monitoring" ? "active" : ""}
            onClick={() => onSubTabChange("monitoring")}
          >
            <Eye size={14} /> Monitoring &amp; Voice
          </button>
        </div>

        {subTab === "messaging" && (
          <div className="stack" style={{ gap: 18 }}>
            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <ShieldCheck size={17} style={{ color: "var(--accent)" }} />
                  Verified Private Channels
                </h2>
                <button type="button" className="btn primary sm" onClick={() => setDrawer("verify_link")}>
                  <Plus size={14} /> Verify New
                </button>
              </div>
              <p className="card-desc">
                Proactive alerts only deliver to your verified preferred channel—never guessed from recent activity.
              </p>

              {!activeLinks.length ? (
                <div className="subcard between">
                  <span className="muted">No verified messaging channel yet. Link iMessage, Telegram, SMS, or WhatsApp in 30 seconds.</span>
                  <button type="button" className="btn sm primary" onClick={() => setDrawer("verify_link")}>
                    Start Verification
                  </button>
                </div>
              ) : (
                activeLinks.map((l) => {
                  const isPref = preferredLinkId === l.id;
                  const ping = pingResult[l.id];
                  const label = l.display_label ? l.display_label.replace(`${l.channel_id}:`, "") : l.peer_id;
                  return (
                    <div className="list-item" key={l.id}>
                      <div className="between">
                        <div>
                          <div className="row" style={{ gap: 7 }}>
                            <strong>{channelLabel(l.channel_id)}</strong>
                            <code style={{ fontSize: 12.5 }}>{label}</code>
                            {isPref && (
                              <span className="pill accent">
                                <Star size={11} /> Preferred
                              </span>
                            )}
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
                            <button
                              type="button"
                              className="btn sm"
                              disabled={busy !== null}
                              onClick={() =>
                                run(`pref:${l.id}`, async () => {
                                  await api("/api/desk/preferences", {
                                    method: "PUT",
                                    body: JSON.stringify({ preferred_link_id: l.id }),
                                  });
                                  onNotice("Updated preferred proactive channel.");
                                  await onUpdated();
                                })
                              }
                            >
                              Set Preferred
                            </button>
                          )}
                          <button
                            type="button"
                            className="btn sm"
                            disabled={busy !== null}
                            onClick={() =>
                              run(`ping:${l.id}`, async () => {
                                const res = await api<any>(`/api/desk/links/${encodeURIComponent(l.id)}/test-ping`, {
                                  method: "POST",
                                  body: JSON.stringify({}),
                                });
                                setPingResult((prev) => ({ ...prev, [l.id]: res }));
                                if (res.ok) {
                                  onNotice(
                                    `Test ping ${res.delivery_state}${res.provider_receipt ? ` (receipt ${res.provider_receipt})` : ""}.`
                                  );
                                } else {
                                  onError(
                                    `Test ping did not confirm delivery: ${res.delivery_state}${res.suppression_reason ? ` (${res.suppression_reason})` : ""}.`
                                  );
                                }
                                await onUpdated();
                              })
                            }
                          >
                            {busy === `ping:${l.id}` ? "Sending…" : "Test Ping"}
                          </button>
                          <button
                            type="button"
                            className="btn danger sm"
                            disabled={busy !== null}
                            onClick={() => {
                              if (!window.confirm("Unlink this channel now? Queued sends for it will be held immediately.")) return;
                              void run(`rev:${l.id}`, async () => {
                                await api(`/api/desk/links/${encodeURIComponent(l.id)}/revoke`, {
                                  method: "POST",
                                  body: JSON.stringify({}),
                                });
                                onNotice("Channel unlinked and queued sends held.");
                                await onUpdated();
                              });
                            }}
                          >
                            <Unlink size={13} /> Unlink
                          </button>
                        </div>
                      </div>
                    </div>
                  );
                })
              )}
            </div>

            <div>
              <div className="between" style={{ marginBottom: 10 }}>
                <strong style={{ fontSize: 13, color: "var(--ink-secondary)" }}>Channel Gateways</strong>
                <span className="subtle">Click any gateway to configure credentials or webhooks</span>
              </div>
              <div className="grid-2">
                {channelTiles.map((tile) => (
                  <div className="service-tile" key={tile.id}>
                    <div className="service-tile-top">
                      <div className="row" style={{ gap: 12, alignItems: "flex-start" }}>
                        <div className={`service-icon ${tile.ready ? "connected" : ""}`}>{tile.icon}</div>
                        <div>
                          <div className="service-name">{tile.name}</div>
                          <div className="service-meta">{tile.desc}</div>
                        </div>
                      </div>
                      <span className={`pill ${tile.ready ? "ok" : ""}`}>
                        {tile.ready ? "Configured" : "Not set up"}
                      </span>
                    </div>
                    <div className="between">
                      {tile.alertCount > 0 ? (
                        <span className="pill warn">{tile.alertCount} pending sender</span>
                      ) : (
                        <span className="subtle">{tile.ready ? "Ready to route" : "Optional"}</span>
                      )}
                      <button type="button" className="btn sm" onClick={() => setDrawer(tile.id)}>
                        Configure
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          </div>
        )}

        {subTab === "apps" && (
          <div className="stack" style={{ gap: 18 }}>
            {!kagehaReachable ? (
              <div className="card">
                <p className="muted" style={{ margin: 0 }}>
                  Connect the Kageha runtime in Settings → Runtime to manage OAuth accounts and MCP servers.
                </p>
              </div>
            ) : (
              <>
                <div className="grid-2">
                  {appTiles.map((t) => (
                    <div className="service-tile" key={t.id}>
                      <div className="service-tile-top">
                        <div className="row" style={{ gap: 12, alignItems: "flex-start", minWidth: 0 }}>
                          <div className={`service-icon ${t.connected ? "connected" : ""}`}>{t.icon}</div>
                          <div style={{ minWidth: 0 }}>
                            <div className="service-name">{t.name}</div>
                            <div className="service-meta">{t.meta}</div>
                          </div>
                        </div>
                        <span className={`pill ${t.connected ? "ok" : ""}`}>
                          {t.connected ? "Connected" : "Available"}
                        </span>
                      </div>
                      <div className="between">
                        <span className="subtle">Stored in Kageha vault</span>
                        <button type="button" className="btn sm" onClick={() => setDrawer(t.id)}>
                          {t.connected ? "Manage" : "Connect"}
                        </button>
                      </div>
                    </div>
                  ))}
                </div>

                <div className="card" style={{ marginBottom: 0 }}>
                  <div className="card-header">
                    <h2 className="card-title">
                      <Server size={16} style={{ color: "var(--accent)" }} />
                      MCP Tool Servers
                    </h2>
                    <button type="button" className="btn primary sm" onClick={() => setDrawer("mcp")}>
                      <Plus size={14} /> Add MCP Server
                    </button>
                  </div>
                  {!mcpServers.length ? (
                    <p className="muted" style={{ margin: 0 }}>
                      No external MCP servers configured yet. Add an HTTP or local Stdio server to expand Yori's tools.
                    </p>
                  ) : (
                    mcpServers.map((s: any) => (
                      <div className="list-item between" key={s.name}>
                        <div>
                          <div className="row" style={{ gap: 6 }}>
                            <strong>{s.name}</strong>
                            <span className="pill">{s.transport || "http"}</span>
                            {s.enabled !== false && <span className="pill ok">Enabled</span>}
                          </div>
                          <div className="subtle mono" style={{ marginTop: 2 }}>
                            {s.url || [s.command, ...(s.args || [])].join(" ")}
                          </div>
                        </div>
                        <div className="row" style={{ gap: 6 }}>
                          <button
                            type="button"
                            className="btn sm"
                            onClick={() => {
                              setMcpKeyName("");
                              setMcpKeyVal("");
                              setDrawer(`mcp_keys:${s.name}`);
                            }}
                          >
                            <KeyRound size={13} /> Keys
                          </button>
                          <button
                            type="button"
                            className="btn ghost icon-only"
                            title="Remove MCP server"
                            disabled={busy !== null}
                            onClick={() =>
                              run(`mcp_del:${s.name}`, async () => {
                                await api(`/api/desk/kageha/mcp/${encodeURIComponent(s.name)}`, { method: "DELETE" });
                                onNotice(`Removed MCP server ${s.name}.`);
                                await onUpdated();
                              })
                            }
                          >
                            <Trash2 size={14} />
                          </button>
                        </div>
                      </div>
                    ))
                  )}
                </div>
              </>
            )}
          </div>
        )}

        {subTab === "monitoring" && (
          <div className="stack" style={{ gap: 16 }}>
            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <Eye size={16} style={{ color: "var(--accent)" }} />
                  Background Monitoring (Explicit Opt-In)
                </h2>
              </div>
              <p className="card-desc">
                Connecting Gmail or Calendar never turns on background polling automatically. Toggle each watch explicitly below; turning one off immediately cancels queued checks.
              </p>

              {!kagehaReachable ? (
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime to manage monitoring.</p>
              ) : (
                <>
                  {[
                    {
                      kind: "email" as const,
                      title: "Email Watch",
                      desc: "Monitor replies for open follow-ups; stays silent when nothing needs you.",
                      acct: monEmailAcct,
                      setAcct: setMonEmailAcct,
                      active: emailMonitor,
                    },
                    {
                      kind: "calendar" as const,
                      title: "Calendar Watch",
                      desc: "Watch schedule changes for commitments and private availability checks.",
                      acct: monCalAcct,
                      setAcct: setMonCalAcct,
                      active: calMonitor,
                    },
                  ].map((m) => (
                    <div className="list-item between" key={m.kind}>
                      <div style={{ flex: 1, minWidth: 220 }}>
                        <div className="row" style={{ gap: 8 }}>
                          <strong>{m.title}</strong>
                          <span className={`pill ${m.active ? "ok" : ""}`}>
                            {m.active ? `Active (${m.active.account_id})` : "Off"}
                          </span>
                        </div>
                        <div className="subtle" style={{ marginTop: 2 }}>{m.desc}</div>
                      </div>
                      <div className="row">
                        {!m.active && (
                          <input
                            style={{ width: 130 }}
                            aria-label={`${m.title} account`}
                            value={m.acct}
                            onChange={(e) => m.setAcct(e.target.value)}
                            placeholder="primary"
                          />
                        )}
                        <button
                          type="button"
                          role="switch"
                          aria-checked={Boolean(m.active)}
                          aria-label={`Toggle ${m.title}`}
                          className={`switch ${m.active ? "on" : ""}`}
                          disabled={busy !== null}
                          onClick={() => toggleMonitor(m.kind, m.active ? m.active.account_id : m.acct, !m.active)}
                        >
                          <span className="switch-knob" />
                        </button>
                      </div>
                    </div>
                  ))}
                </>
              )}
            </div>

            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <PhoneCall size={16} style={{ color: "var(--accent)" }} />
                  Delegated Voice Calls
                </h2>
                <span className={`pill ${channels.twilio_sms?.configured ? "ok" : ""}`}>
                  {channels.twilio_sms?.configured ? "Twilio Ready" : "State Machine / Configure Twilio"}
                </span>
              </div>
              <p className="card-desc">
                Have Yori place a phone call on your behalf with automatic private-fact disclosure guards, spending holds, and instant one-click owner takeover.
              </p>

              {activeCall && (
                <div className="subcard" style={{ borderColor: "var(--accent)", marginBottom: 14 }}>
                  <div className="between" style={{ marginBottom: 8 }}>
                    <div className="row">
                      <Activity size={15} style={{ color: "var(--accent)" }} />
                      <strong>Active Call: {activeCall.counterparty || activeCall.destination}</strong>
                      <span className="pill accent">{activeCall.state || "active"}</span>
                    </div>
                    <span className="subtle mono">{activeCall.id}</span>
                  </div>
                  <div className="row">
                    <input
                      style={{ flex: 1, minWidth: 170 }}
                      value={voiceOwnerPhone}
                      onChange={(e) => setVoiceOwnerPhone(e.target.value)}
                      placeholder="Your phone (+1...) to bridge live (optional)"
                    />
                    <button type="button" className="btn primary sm" disabled={busy !== null} onClick={takeoverCall}>
                      Take Over Call
                    </button>
                    <button type="button" className="btn danger sm" disabled={busy !== null} onClick={hangupCall}>
                      <PhoneOff size={14} /> Hang Up
                    </button>
                  </div>
                </div>
              )}

              <form onSubmit={startVoiceCall} className="stack">
                <div className="grid-2">
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="v-dest">Destination Phone</label>
                    <input
                      id="v-dest"
                      value={voiceDest}
                      onChange={(e) => setVoiceDest(e.target.value)}
                      placeholder="+15551234567"
                    />
                  </div>
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="v-party">Business or Person Name</label>
                    <input
                      id="v-party"
                      value={voiceParty}
                      onChange={(e) => setVoiceParty(e.target.value)}
                      placeholder="Harbor Dental / Hotel Front Desk"
                    />
                  </div>
                </div>
                <div className="grid-2">
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="v-purpose">Call Objective</label>
                    <input
                      id="v-purpose"
                      value={voicePurpose}
                      onChange={(e) => setVoicePurpose(e.target.value)}
                      placeholder="Confirm Thursday 2 PM appointment or request late checkout"
                    />
                  </div>
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="v-cap">Spending Cap (USD, optional)</label>
                    <input
                      id="v-cap"
                      type="number"
                      min={0}
                      step="1"
                      value={voiceCapUsd}
                      onChange={(e) => setVoiceCapUsd(e.target.value)}
                      placeholder="e.g. 30 (holds above cap for approval)"
                    />
                  </div>
                </div>
                <div>
                  <button type="submit" className="btn primary" disabled={busy !== null || !voiceDest.trim() || !voicePurpose.trim()}>
                    <PhoneCall size={14} />
                    {busy === "voice_start" ? "Starting Call…" : "Start Delegated Call"}
                  </button>
                </div>
              </form>
            </div>

            <div className="card" style={{ marginBottom: 0 }}>
              <div className="between">
                <div>
                  <div className="card-title">
                    <Globe size={16} style={{ color: "var(--accent)" }} />
                    Public HTTPS Ingress
                  </div>
                  <div className="subtle mono" style={{ marginTop: 4 }}>{publicUrl}</div>
                </div>
                <div className="row">
                  <span className={`pill ${isHttps ? "ok" : "warn"}`}>
                    {tunnel?.active ? (tunnel.stable ? "Tunnel · Stable" : "Tunnel · Ephemeral") : isHttps ? "HTTPS Ready" : "Localhost Only"}
                  </span>
                  <button type="button" className="btn sm" onClick={() => setDrawer("tunnel")}>
                    Manage Tunnel
                  </button>
                </div>
              </div>
            </div>
          </div>
        )}
      </div>

      {/* Focused Slide-Over Setup Drawer */}
      <Drawer
        open={drawer !== null}
        title={
          drawer?.startsWith("mcp_keys:")
            ? `MCP Keys · ${drawer.slice("mcp_keys:".length)}`
            : drawer
            ? drawerMeta[drawer]?.title || drawer
            : ""
        }
        subtitle={
          drawer?.startsWith("mcp_keys:")
            ? "Saved masked directly into Kageha's encrypted vault and activated immediately"
            : drawer
            ? drawerMeta[drawer]?.subtitle
            : undefined
        }
        onClose={() => setDrawer(null)}
      >
        {drawer === "verify_link" && (
          <div className="stack">
            <p className="muted" style={{ marginTop: 0 }}>
              Generate a single-use verification code, then reply from your private chat to bind it securely.
            </p>
            <form onSubmit={issueChallenge} className="stack">
              <div className="field" style={{ marginBottom: 0 }}>
                <label htmlFor="vl-ch">Channel</label>
                <select id="vl-ch" value={vChannel} onChange={(e) => setVChannel(e.target.value)}>
                  <option value="linq">iMessage (Linq)</option>
                  <option value="telegram">Telegram</option>
                  <option value="twilio_sms">SMS (Twilio)</option>
                  <option value="whatsapp_qr">WhatsApp</option>
                  <option value="mac_imessage">Mac Messages Bridge</option>
                </select>
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label htmlFor="vl-peer">Your Phone Number or Chat ID</label>
                <input
                  id="vl-peer"
                  value={vPeer}
                  onChange={(e) => setVPeer(e.target.value)}
                  placeholder="+15551234567 or Telegram chat ID"
                />
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label htmlFor="vl-acct">Bot / Number Account (optional)</label>
                <input
                  id="vl-acct"
                  value={vProviderAcct}
                  onChange={(e) => setVProviderAcct(e.target.value)}
                  placeholder="Leave blank to match automatically"
                />
              </div>
              <button type="submit" className="btn primary" disabled={busy !== null}>
                {busy === "challenge" ? "Generating…" : "Generate Verification Code"}
              </button>
            </form>

            {challenge && (
              <div className="subcard" style={{ borderColor: "var(--accent)" }}>
                <div className="subtle" style={{ marginBottom: 6 }}>Send this exact message from your private chat:</div>
                <div className="copybox">
                  <strong style={{ fontSize: 14 }}>verify {challenge.code}</strong>
                  <button
                    type="button"
                    className="btn sm"
                    onClick={() => copyText(`verify ${challenge.code}`, "verification command", onNotice)}
                  >
                    <Copy size={13} /> Copy
                  </button>
                </div>
                <div className="subtle" style={{ marginTop: 6 }}>
                  Single-use · expires at {new Date(challenge.expires_at).toLocaleTimeString()}
                </div>
              </div>
            )}
          </div>
        )}

        {drawer === "tunnel" && (
          <div className="stack">
            <p className="muted" style={{ marginTop: 0 }}>
              Gmail OAuth works on localhost, while Linq iMessage, Twilio webhooks, Instagram, and Shopify require a public <code>https://</code> URL.
            </p>
            {mode === "local" && (
              <div className="subcard stack">
                <div className="row">
                  {tunnel?.active ? (
                    <button
                      type="button"
                      className="btn danger"
                      disabled={busy !== null}
                      onClick={() =>
                        run("tunnel_stop", async () => {
                          const res = await api<{ tunnel: TunnelInfo }>("/api/desk/tunnel/stop", {
                            method: "POST",
                            body: JSON.stringify({}),
                          });
                          setTunnel(res.tunnel);
                          onNotice("Stopped local HTTPS tunnel.");
                          await onUpdated();
                        })
                      }
                    >
                      Stop HTTPS Tunnel
                    </button>
                  ) : (
                    <>
                      {tunnel?.available?.tailscale && (
                        <button
                          type="button"
                          className="btn primary"
                          disabled={busy !== null}
                          onClick={() =>
                            run("ts_tunnel", async () => {
                              const res = await api<{ url: string; tunnel: TunnelInfo }>("/api/desk/tunnel/start", {
                                method: "POST",
                                body: JSON.stringify({ provider: "tailscale_funnel" }),
                              });
                              setTunnel(res.tunnel);
                              onNotice(`HTTPS tunnel active: ${res.url}`);
                              await onUpdated();
                            })
                          }
                        >
                          Start Tailscale Funnel
                        </button>
                      )}
                      {tunnel?.available?.cloudflared && (
                        <button
                          type="button"
                          className="btn"
                          disabled={busy !== null}
                          onClick={() =>
                            run("cf_quick", async () => {
                              const res = await api<{ url: string; tunnel: TunnelInfo }>("/api/desk/tunnel/start", {
                                method: "POST",
                                body: JSON.stringify({ provider: "cloudflared_quick" }),
                              });
                              setTunnel(res.tunnel);
                              onNotice(`Quick tunnel active: ${res.url}`);
                              await onUpdated();
                            })
                          }
                        >
                          Cloudflare Quick Tunnel
                        </button>
                      )}
                    </>
                  )}
                </div>
                {!tunnel?.active && tunnel?.available?.cloudflared && (
                  <div className="stack" style={{ paddingTop: 8, borderTop: "1px solid var(--border)" }}>
                    <div className="field" style={{ marginBottom: 0 }}>
                      <label>Named Cloudflare Tunnel Token</label>
                      <input type="password" value={cfToken} onChange={(e) => setCfToken(e.target.value)} placeholder="eyJhIjoi..." />
                    </div>
                    <div className="field" style={{ marginBottom: 0 }}>
                      <label>Assigned Public HTTPS URL</label>
                      <input value={cfDomain} onChange={(e) => setCfDomain(e.target.value)} placeholder="https://yori.yourdomain.com" />
                    </div>
                    <button
                      type="button"
                      className="btn sm"
                      disabled={busy !== null || !cfToken.trim() || !cfDomain.trim()}
                      onClick={() =>
                        run("cf_named", async () => {
                          const res = await api<{ url: string; tunnel: TunnelInfo }>("/api/desk/tunnel/start", {
                            method: "POST",
                            body: JSON.stringify({ provider: "cloudflared_token", token: cfToken, public_url: cfDomain }),
                          });
                          setTunnel(res.tunnel);
                          onNotice(`Named tunnel active: ${res.url}`);
                          await onUpdated();
                        })
                      }
                    >
                      Start Named Tunnel
                    </button>
                  </div>
                )}
              </div>
            )}

            <form
              className="stack"
              onSubmit={(e) => {
                e.preventDefault();
                void run("pub_url", async () => {
                  await api("/api/desk/settings", {
                    method: "PUT",
                    body: JSON.stringify({ public_url: publicUrlDraft.trim() }),
                  });
                  onNotice("Saved Public URL.");
                  await onUpdated();
                });
              }}
            >
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Public Base URL</label>
                <input value={publicUrlDraft} onChange={(e) => setPublicUrlDraft(e.target.value)} placeholder="https://yori.yourdomain.com" />
              </div>
              <button type="submit" className="btn primary" disabled={busy !== null}>
                Save Public URL
              </button>
            </form>
          </div>
        )}

        {drawer === "linq" && (
          <div className="stack">
            <div>
              <div className="subtle" style={{ marginBottom: 5 }}>Webhook URL (subscribe to <code>message.received</code>):</div>
              <div className="copybox">
                <span>{linqInfo.webhook_url || `${publicUrl}/hooks/linq`}</span>
                <button
                  type="button"
                  className="btn sm"
                  onClick={() => copyText(linqInfo.webhook_url || `${publicUrl}/hooks/linq`, "Linq webhook URL", onNotice)}
                >
                  Copy
                </button>
              </div>
            </div>

            {pendingSenders.length > 0 && (
              <div className="subcard" style={{ borderColor: "var(--warn)" }}>
                <strong style={{ fontSize: 13 }}>Pending Unknown Senders</strong>
                {pendingSenders.map((p) => (
                  <div className="list-item between" key={p.sender}>
                    <div>
                      <strong>{p.sender}</strong>
                      <div className="subtle">“{p.preview}”</div>
                    </div>
                    <div className="row">
                      <button
                        type="button"
                        className="btn primary sm"
                        onClick={() =>
                          run(`pend:${p.sender}`, async () => {
                            await api("/api/desk/channels/linq/pending", {
                              method: "POST",
                              body: JSON.stringify({ sender: p.sender, action: "approve" }),
                            });
                            onNotice(`Approved ${p.sender}.`);
                            await onUpdated();
                          })
                        }
                      >
                        Approve
                      </button>
                      <button
                        type="button"
                        className="btn ghost sm"
                        onClick={() =>
                          run(`pend_d:${p.sender}`, async () => {
                            await api("/api/desk/channels/linq/pending", {
                              method: "POST",
                              body: JSON.stringify({ sender: p.sender, action: "dismiss" }),
                            });
                            onNotice(`Dismissed ${p.sender}.`);
                            await onUpdated();
                          })
                        }
                      >
                        Dismiss
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            )}

            <form
              className="stack"
              onSubmit={(e) => {
                e.preventDefault();
                void run("linq_save", async () => {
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
                  onNotice("Saved Linq settings live.");
                  await onUpdated();
                });
              }}
            >
              <div className="field" style={{ marginBottom: 0 }}>
                <label>
                  Linq API Token {linqInfo.has_api_token && <span className="pill ok">Saved</span>}
                </label>
                <input
                  type="password"
                  value={linqApiToken}
                  onChange={(e) => setLinqApiToken(e.target.value)}
                  placeholder={linqInfo.has_api_token ? "Leave blank to keep saved token" : "Paste LINQ_API_TOKEN"}
                />
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>
                  Webhook Signing Secret {linqInfo.has_webhook_secret && <span className="pill ok">Saved</span>}
                </label>
                <input
                  type="password"
                  value={linqWebhookSecret}
                  onChange={(e) => setLinqWebhookSecret(e.target.value)}
                  placeholder={linqInfo.has_webhook_secret ? "Leave blank to keep saved secret" : "Paste LINQ_WEBHOOK_SECRET"}
                />
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Linq From Number</label>
                <input value={linqFrom} onChange={(e) => setLinqFrom(e.target.value)} placeholder="+15551234567" />
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Allowed Senders</label>
                <input value={linqAllowed} onChange={(e) => setLinqAllowed(e.target.value)} placeholder="+15559876543" />
              </div>
              <button type="submit" className="btn primary" disabled={busy !== null}>
                Save Linq Settings
              </button>
            </form>

            <div className="subcard row">
              <input
                style={{ flex: 1 }}
                value={testTarget.linq || ""}
                onChange={(e) => setTestTarget({ ...testTarget, linq: e.target.value })}
                placeholder="Destination phone or chat ID"
              />
              <button
                type="button"
                className="btn sm"
                disabled={busy !== null}
                onClick={() =>
                  run("ping_linq", async () => {
                    const res = await api<any>("/api/desk/channels/test", {
                      method: "POST",
                      body: JSON.stringify({ channel: "linq", to: testTarget.linq || "" }),
                    });
                    onNotice(res.message || "Test ping sent via Linq.");
                  })
                }
              >
                Test Ping
              </button>
            </div>
          </div>
        )}

        {(drawer === "telegram" || drawer === "twilio_sms" || drawer === "whatsapp_qr") && (
          <div className="stack">
            <div className="subcard between">
              <span>Status</span>
              <span className={`pill ${channels[drawer]?.configured || channels[drawer]?.connected ? "ok" : ""}`}>
                {channels[drawer]?.connected ? "Connected" : channels[drawer]?.configured ? "Configured" : "Not configured"}
              </span>
            </div>
            {drawer === "whatsapp_qr" && channels.whatsapp_qr?.qrDataUrl && (
              <div className="subcard" style={{ textAlign: "center" }}>
                <p className="muted" style={{ marginTop: 0 }}>Scan with WhatsApp Linked Devices:</p>
                <img src={channels.whatsapp_qr.qrDataUrl} alt="WhatsApp QR" style={{ maxWidth: 220, borderRadius: 10 }} />
              </div>
            )}
            <div className="field">
              <label>Test Recipient</label>
              <input
                value={testTarget[drawer] || ""}
                onChange={(e) => setTestTarget({ ...testTarget, [drawer]: e.target.value })}
                placeholder={drawer === "telegram" ? "Chat ID (optional if allowlisted)" : "+15551234567"}
              />
            </div>
            <button
              type="button"
              className="btn primary"
              disabled={busy !== null}
              onClick={() =>
                run(`ping_${drawer}`, async () => {
                  const res = await api<any>("/api/desk/channels/test", {
                    method: "POST",
                    body: JSON.stringify({ channel: drawer, to: testTarget[drawer] || "" }),
                  });
                  onNotice(res.message || `Test ping sent via ${channelLabel(drawer)}.`);
                })
              }
            >
              Send Test Ping
            </button>
          </div>
        )}

        {drawer === "mac_bridge" && (
          <div className="stack">
            <p className="muted" style={{ marginTop: 0 }}>
              Relay Messages.app on a Mac to a remote Yori Hub. For local Mac usage, set <code>YORI_MAC_MESSAGES=1</code> in <code>~/.yori/.env</code>.
            </p>
            <button
              type="button"
              className="btn primary"
              disabled={busy !== null}
              onClick={() =>
                run("bridge", async () => {
                  const res = await api<{ bridge_token: string; hub_url: string }>("/api/hub/bridge/token", {
                    method: "POST",
                  });
                  setBridgeToken(`YORI_HUB_URL=${res.hub_url} YORI_BRIDGE_TOKEN=${res.bridge_token} yori mac-bridge`);
                })
              }
            >
              Generate Bridge Command
            </button>
            {bridgeToken && (
              <div className="copybox">
                <span>{bridgeToken}</span>
                <button type="button" className="btn sm" onClick={() => copyText(bridgeToken, "bridge command", onNotice)}>
                  Copy
                </button>
              </div>
            )}
          </div>
        )}

        {drawer === "gmail" && (
          <div className="stack">
            {allGmailAccounts.length > 0 && (
              <div className="subcard">
                <strong style={{ fontSize: 13 }}>Connected Gmail Accounts</strong>
                {allGmailAccounts.map((acct) => (
                  <div className="list-item stack" key={acct.id} style={{ gap: 8 }}>
                    <div className="between">
                      <div>
                        <strong>{acct.email || acct.id}</strong>{" "}
                        <span className={`pill ${acct.connected ? "ok" : ""}`}>
                          {acct.connected ? "Connected" : "Not signed in"}
                        </span>
                      </div>
                      <div className="row">
                        <button
                          type="button"
                          className="btn sm primary"
                          disabled={busy !== null}
                          onClick={() =>
                            run(`gm_conn:${acct.id}`, async () => {
                              const base = acct.isPrimary
                                ? "/api/desk/kageha/integrations/gmail"
                                : `/api/desk/kageha/integrations/gmail/accounts/${acct.id}`;
                              const res = await api<any>(`${base}/connect`, {
                                method: "POST",
                                body: JSON.stringify({ enable_send: gmailEnableSend }),
                              });
                              if (res.sign_in_attempt) openSignIn(`${base}/sign-in`, res.sign_in_attempt);
                              else if (res.authorization_url) window.open(res.authorization_url, "_blank", "noopener,noreferrer");
                              onNotice("Opened Google sign-in in a new tab.");
                              await onUpdated();
                            })
                          }
                        >
                          {acct.connected ? "Reconnect" : "Sign In"}
                        </button>
                        {acct.connected && (
                          <button
                            type="button"
                            className="btn danger sm"
                            disabled={busy !== null}
                            onClick={() =>
                              run(`gm_disc:${acct.id}`, async () => {
                                const path = acct.isPrimary
                                  ? "/api/desk/kageha/integrations/gmail"
                                  : `/api/desk/kageha/integrations/gmail/accounts/${acct.id}`;
                                await api(path, {
                                  method: "DELETE",
                                  body: JSON.stringify({ expected_revision: acct.revision || 0 }),
                                });
                                onNotice(`Disconnected ${acct.email || acct.id}.`);
                                await onUpdated();
                              })
                            }
                          >
                            Disconnect
                          </button>
                        )}
                      </div>
                    </div>
                    {acct.connected && (
                      <div className="row">
                        <input
                          style={{ flex: 1 }}
                          value={labelDrafts[acct.id] ?? acct.label ?? ""}
                          onChange={(e) => setLabelDrafts((p) => ({ ...p, [acct.id]: e.target.value }))}
                          placeholder="Account label (e.g. personal, assistant)"
                        />
                        <button
                          type="button"
                          className="btn sm"
                          onClick={() =>
                            run(`gm_lbl:${acct.id}`, async () => {
                              const path = acct.isPrimary
                                ? "/api/desk/kageha/integrations/gmail/label"
                                : `/api/desk/kageha/integrations/gmail/accounts/${acct.id}/label`;
                              await api(path, {
                                method: "PUT",
                                body: JSON.stringify({ label: (labelDrafts[acct.id] ?? "").trim() }),
                              });
                              onNotice("Updated Gmail label.");
                              await onUpdated();
                            })
                          }
                        >
                          Save Label
                        </button>
                      </div>
                    )}
                  </div>
                ))}
                <div className="between" style={{ marginTop: 10 }}>
                  <label className="row" style={{ fontSize: 12.5, cursor: "pointer" }}>
                    <input
                      type="checkbox"
                      checked={gmailEnableSend}
                      onChange={(e) => setGmailEnableSend(e.target.checked)}
                      style={{ width: "auto" }}
                    />
                    Include Gmail send scope
                  </label>
                  <button
                    type="button"
                    className="btn sm"
                    disabled={busy !== null}
                    onClick={() =>
                      run("gm_add2", async () => {
                        const res = await api<any>("/api/desk/kageha/integrations/gmail/accounts", {
                          method: "POST",
                          body: JSON.stringify({}),
                        });
                        if (res.account && res.sign_in_attempt) {
                          openSignIn(`/api/desk/kageha/integrations/gmail/accounts/${res.account}/sign-in`, res.sign_in_attempt);
                        } else if (res.authorization_url) {
                          window.open(res.authorization_url, "_blank", "noopener,noreferrer");
                        }
                        onNotice("Opened Google sign-in for additional Gmail account.");
                        await onUpdated();
                      })
                    }
                  >
                    + Add Gmail Account
                  </button>
                </div>
              </div>
            )}

            <div className="subcard stack">
              <div className="between">
                <strong style={{ fontSize: 13 }}>Google OAuth Client Setup</strong>
                {defaultsAvail.gmail && (
                  <button
                    type="button"
                    className="btn sm"
                    onClick={() =>
                      run("def_gm", async () => {
                        await api("/api/desk/integrations/gmail/apply-defaults", { method: "POST", body: "{}" });
                        onNotice("Applied workspace Google OAuth defaults.");
                        await onUpdated();
                      })
                    }
                  >
                    Use Workspace Defaults
                  </button>
                )}
              </div>
              <div className="copybox">
                <span>{`${integrationBase}/gmail/callback`}</span>
                <button type="button" className="btn sm" onClick={() => copyText(`${integrationBase}/gmail/callback`, "Redirect URI", onNotice)}>
                  Copy
                </button>
              </div>
              <form
                className="stack"
                onSubmit={(e) => {
                  e.preventDefault();
                  void run("gm_setup", async () => {
                    await api("/api/desk/kageha/integrations/gmail/setup", {
                      method: "PUT",
                      body: JSON.stringify({
                        client_id: gmailClientId.trim(),
                        client_secret: gmailClientSecret.trim(),
                        redirect_uri: `${integrationBase}/gmail/callback`,
                      }),
                    });
                    setGmailClientSecret("");
                    onNotice("Saved Google OAuth setup.");
                    await onUpdated();
                  });
                }}
              >
                <input value={gmailClientId} onChange={(e) => setGmailClientId(e.target.value)} placeholder="Google Client ID" />
                <input type="password" value={gmailClientSecret} onChange={(e) => setGmailClientSecret(e.target.value)} placeholder="Google Client Secret" />
                <button type="submit" className="btn primary sm" disabled={busy !== null || !gmailClientId.trim()}>
                  Save Google OAuth Setup
                </button>
              </form>
            </div>

            {connectedGmailAccounts.length > 0 && (
              <div className="subcard stack">
                <strong style={{ fontSize: 13 }}>Email-to-Assistant Pairing</strong>
                <input value={pairMailbox} onChange={(e) => setPairMailbox(e.target.value)} placeholder="Assistant mailbox (e.g. yori@gmail.com)" />
                <input value={pairOwner} onChange={(e) => setPairOwner(e.target.value)} placeholder="Your personal email (allowed sender)" />
                <div className="row">
                  <button
                    type="button"
                    className="btn sm primary"
                    disabled={busy !== null}
                    onClick={() =>
                      run("em_pair", async () => {
                        await api("/api/desk/kageha/email-commands", {
                          method: "POST",
                          body: JSON.stringify({ enabled: true, mailbox: pairMailbox.trim(), owner: pairOwner.trim() }),
                        });
                        onNotice("Updated email command pairing.");
                        await onUpdated();
                      })
                    }
                  >
                    Enable Email Commands
                  </button>
                  {emailCmd.enabled && (
                    <button
                      type="button"
                      className="btn sm"
                      onClick={() =>
                        run("em_off", async () => {
                          await api("/api/desk/kageha/email-commands", {
                            method: "POST",
                            body: JSON.stringify({ enabled: false }),
                          });
                          onNotice("Disabled email commands.");
                          await onUpdated();
                        })
                      }
                    >
                      Disable
                    </button>
                  )}
                </div>
              </div>
            )}
          </div>
        )}

        {drawer === "social" && (
          <div className="stack">
            {socialAccounts.length > 0 && (
              <div className="subcard">
                <strong style={{ fontSize: 13 }}>Connected Social Accounts</strong>
                {socialAccounts.map((a: any) => (
                  <div className="list-item between" key={a.key}>
                    <div>
                      <strong>{a.username || a.name || a.key}</strong>
                      <div className="subtle">{a.provider}</div>
                    </div>
                    <div className="row">
                      <button
                        type="button"
                        className="btn sm"
                        onClick={() =>
                          run(`sc_chk:${a.key}`, async () => {
                            await api(`/api/desk/kageha/integrations/social/accounts/${encodeURIComponent(a.key)}/check`, {
                              method: "POST",
                              body: "{}",
                            });
                            onNotice(`Verified ${a.key}.`);
                            await onUpdated();
                          })
                        }
                      >
                        Check
                      </button>
                      <button
                        type="button"
                        className="btn danger sm"
                        onClick={() =>
                          run(`sc_del:${a.key}`, async () => {
                            await api(`/api/desk/kageha/integrations/social/accounts/${encodeURIComponent(a.key)}`, {
                              method: "DELETE",
                              body: JSON.stringify({ expected_revision: a.revision || "" }),
                            });
                            onNotice(`Disconnected ${a.key}.`);
                            await onUpdated();
                          })
                        }
                      >
                        Disconnect
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            )}

            <div className="row">
              <button
                type="button"
                className="btn primary sm"
                onClick={() =>
                  run("ig_conn", async () => {
                    const res = await api<any>("/api/desk/kageha/integrations/instagram/connect", { method: "POST", body: "{}" });
                    if (res.sign_in_attempt) openSignIn("/api/desk/kageha/integrations/instagram/sign-in", res.sign_in_attempt);
                    else if (res.authorization_url) window.open(res.authorization_url, "_blank", "noopener,noreferrer");
                    onNotice("Opened Instagram sign-in.");
                  })
                }
              >
                Connect Instagram
              </button>
              <button
                type="button"
                className="btn sm"
                onClick={() =>
                  run("meta_conn", async () => {
                    const res = await api<any>("/api/desk/kageha/integrations/meta/connect", { method: "POST", body: "{}" });
                    if (res.sign_in_attempt) openSignIn("/api/desk/kageha/integrations/meta/sign-in", res.sign_in_attempt);
                    else if (res.authorization_url) window.open(res.authorization_url, "_blank", "noopener,noreferrer");
                    onNotice("Opened Meta sign-in.");
                  })
                }
              >
                Connect Meta / Facebook
              </button>
            </div>

            <form
              className="subcard stack"
              onSubmit={(e) => {
                e.preventDefault();
                void run("ig_setup", async () => {
                  await api("/api/desk/kageha/integrations/instagram/setup", {
                    method: "PUT",
                    body: JSON.stringify({
                      client_id: igClientId.trim(),
                      client_secret: igSecret.trim(),
                      webhook_verify_token: igVerify.trim() || undefined,
                      api_version: igVersion.trim() || "v25.0",
                      redirect_uri: `${integrationBase}/instagram/callback`,
                      features: igFeatures,
                    }),
                  });
                  setIgSecret("");
                  onNotice("Saved Instagram app setup.");
                  await onUpdated();
                });
              }}
            >
              <strong style={{ fontSize: 13 }}>Instagram App Credentials</strong>
              <input value={igClientId} onChange={(e) => setIgClientId(e.target.value)} placeholder="Instagram App ID" />
              <input type="password" value={igSecret} onChange={(e) => setIgSecret(e.target.value)} placeholder="Instagram App Secret" />
              <input value={igVerify} onChange={(e) => setIgVerify(e.target.value)} placeholder="Webhook Verify Token (optional)" />
              <div className="check-grid">
                {INSTAGRAM_FEATURES.map((f) => (
                  <label key={f}>
                    <input type="checkbox" checked={igFeatures.includes(f)} onChange={() => toggleArray(igFeatures, f, setIgFeatures)} />
                    {f}
                  </label>
                ))}
              </div>
              <button type="submit" className="btn sm primary" disabled={busy !== null || !igClientId.trim()}>
                Save Instagram Setup
              </button>
            </form>

            <form
              className="subcard stack"
              onSubmit={(e) => {
                e.preventDefault();
                void run("meta_setup", async () => {
                  await api("/api/desk/kageha/integrations/meta/setup", {
                    method: "PUT",
                    body: JSON.stringify({
                      client_id: metaClientId.trim(),
                      client_secret: metaSecret.trim(),
                      config_id: metaConfigId.trim(),
                      webhook_verify_token: metaVerify.trim() || undefined,
                      api_version: "v25.0",
                      redirect_uri: `${integrationBase}/meta/callback`,
                    }),
                  });
                  setMetaSecret("");
                  onNotice("Saved Meta app setup.");
                  await onUpdated();
                });
              }}
            >
              <strong style={{ fontSize: 13 }}>Meta / Facebook Page App</strong>
              <input value={metaClientId} onChange={(e) => setMetaClientId(e.target.value)} placeholder="Meta App ID" />
              <input type="password" value={metaSecret} onChange={(e) => setMetaSecret(e.target.value)} placeholder="Meta App Secret" />
              <input value={metaConfigId} onChange={(e) => setMetaConfigId(e.target.value)} placeholder="Login Config ID" />
              <input value={metaVerify} onChange={(e) => setMetaVerify(e.target.value)} placeholder="Webhook Verify Token (optional)" />
              <button type="submit" className="btn sm" disabled={busy !== null || !metaClientId.trim()}>
                Save Meta Setup
              </button>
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
                      <button
                        type="button"
                        className="btn sm"
                        onClick={() =>
                          run(`sh_chk:${st.shop}`, async () => {
                            await api(`/api/desk/kageha/integrations/shopify/stores/${encodeURIComponent(st.shop)}/check`, {
                              method: "POST",
                              body: "{}",
                            });
                            onNotice(`Verified ${st.shop}.`);
                          })
                        }
                      >
                        Check
                      </button>
                      <button
                        type="button"
                        className="btn danger sm"
                        onClick={() =>
                          run(`sh_del:${st.shop}`, async () => {
                            await api(`/api/desk/kageha/integrations/shopify/stores/${encodeURIComponent(st.shop)}`, {
                              method: "DELETE",
                              body: JSON.stringify({ expected_revision: st.revision || "" }),
                            });
                            onNotice(`Disconnected ${st.shop}.`);
                            await onUpdated();
                          })
                        }
                      >
                        Disconnect
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            )}

            <form
              className="subcard stack"
              onSubmit={(e) => {
                e.preventDefault();
                if (!shopDomain.trim()) return;
                void run("sh_conn", async () => {
                  const res = await api<any>("/api/desk/kageha/integrations/shopify/connect", {
                    method: "POST",
                    body: JSON.stringify({ shop: shopDomain.trim() }),
                  });
                  if (res.connected) {
                    setShopDomain("");
                    onNotice(`Connected ${shopDomain.trim()}.`);
                  } else if (res.sign_in_attempt) {
                    openSignIn("/api/desk/kageha/integrations/shopify/sign-in", res.sign_in_attempt);
                  } else if (res.authorization_url) {
                    window.open(res.authorization_url, "_blank", "noopener,noreferrer");
                  }
                  await onUpdated();
                });
              }}
            >
              <strong style={{ fontSize: 13 }}>Connect a Store</strong>
              <div className="row">
                <input style={{ flex: 1 }} value={shopDomain} onChange={(e) => setShopDomain(e.target.value)} placeholder="your-store.myshopify.com" />
                <button type="submit" className="btn primary sm" disabled={busy !== null || !shopDomain.trim()}>
                  Connect
                </button>
              </div>
            </form>

            <form
              className="subcard stack"
              onSubmit={(e) => {
                e.preventDefault();
                void run("sh_setup", async () => {
                  await api("/api/desk/kageha/integrations/shopify/setup", {
                    method: "PUT",
                    body: JSON.stringify({
                      client_id: shopClientId.trim(),
                      client_secret: shopSecret.trim(),
                      api_version: shopVersion.trim() || "2026-07",
                      mode: shopMode,
                      scopes: shopScopes,
                      redirect_uri: `${integrationBase}/shopify/callback`,
                    }),
                  });
                  setShopSecret("");
                  onNotice("Saved Shopify app setup.");
                  await onUpdated();
                });
              }}
            >
              <strong style={{ fontSize: 13 }}>Shopify App Credentials</strong>
              <input value={shopClientId} onChange={(e) => setShopClientId(e.target.value)} placeholder="Shopify Client ID" />
              <input type="password" value={shopSecret} onChange={(e) => setShopSecret(e.target.value)} placeholder="Shopify Client Secret" />
              <div className="row">
                <select value={shopMode} onChange={(e) => setShopMode(e.target.value as any)} style={{ flex: 1 }}>
                  <option value="oauth">OAuth App</option>
                  <option value="client_credentials">Client Credentials</option>
                </select>
                <input value={shopVersion} onChange={(e) => setShopVersion(e.target.value)} style={{ width: 120 }} placeholder="2026-07" />
              </div>
              <div className="check-grid">
                {SHOPIFY_SCOPES.map((sc) => (
                  <label key={sc}>
                    <input type="checkbox" checked={shopScopes.includes(sc)} onChange={() => toggleArray(shopScopes, sc, setShopScopes)} />
                    {sc}
                  </label>
                ))}
              </div>
              <button type="submit" className="btn sm primary" disabled={busy !== null || !shopClientId.trim()}>
                Save Shopify Setup
              </button>
            </form>
          </div>
        )}

        {activeOther && (
          <div className="stack">
            <p className="muted" style={{ marginTop: 0 }}>{activeOther.note}</p>
            <div className="copybox">
              <span>{`${integrationBase}/${activeOther.id}/callback`}</span>
              <button
                type="button"
                className="btn sm"
                onClick={() => copyText(`${integrationBase}/${activeOther.id}/callback`, "Callback URL", onNotice)}
              >
                Copy
              </button>
            </div>

            {activeOther.supportsToken && (
              <div className="subcard stack">
                <strong style={{ fontSize: 13 }}>Personal Access Token</strong>
                <input
                  type="password"
                  value={otherSetup[activeOther.id]?.token || ""}
                  onChange={(e) =>
                    setOtherSetup((p) => ({
                      ...p,
                      [activeOther.id]: {
                        clientId: p[activeOther.id]?.clientId || "",
                        clientSecret: p[activeOther.id]?.clientSecret || "",
                        token: e.target.value,
                      },
                    }))
                  }
                  placeholder="ghp_..."
                />
              </div>
            )}

            <div className="row">
              <button
                type="button"
                className="btn primary"
                disabled={busy !== null}
                onClick={() =>
                  run(`conn:${activeOther.id}`, async () => {
                    const tok = otherSetup[activeOther.id]?.token?.trim();
                    const res = await api<any>(`/api/desk/kageha/integrations/${activeOther.id}/connect`, {
                      method: "POST",
                      body: JSON.stringify(tok ? { token: tok } : {}),
                    });
                    if (res.connected) onNotice(`Connected ${activeOther.label}.`);
                    else if (res.sign_in_attempt) openSignIn(`/api/desk/kageha/integrations/${activeOther.id}/sign-in`, res.sign_in_attempt);
                    else if (res.authorization_url) window.open(res.authorization_url, "_blank", "noopener,noreferrer");
                    await onUpdated();
                  })
                }
              >
                <Check size={14} /> Connect {activeOther.label}
              </button>
              <a className="btn sm" href={activeOther.consoleUrl} target="_blank" rel="noreferrer">
                Developer Console
              </a>
            </div>

            <div className="subcard stack">
              <strong style={{ fontSize: 13 }}>Custom OAuth Credentials (optional)</strong>
              <input
                value={otherSetup[activeOther.id]?.clientId || ""}
                onChange={(e) =>
                  setOtherSetup((p) => ({
                    ...p,
                    [activeOther.id]: {
                      clientId: e.target.value,
                      clientSecret: p[activeOther.id]?.clientSecret || "",
                      token: p[activeOther.id]?.token || "",
                    },
                  }))
                }
                placeholder="Client ID"
              />
              <input
                type="password"
                value={otherSetup[activeOther.id]?.clientSecret || ""}
                onChange={(e) =>
                  setOtherSetup((p) => ({
                    ...p,
                    [activeOther.id]: {
                      clientId: p[activeOther.id]?.clientId || "",
                      clientSecret: e.target.value,
                      token: p[activeOther.id]?.token || "",
                    },
                  }))
                }
                placeholder="Client Secret"
              />
              <button
                type="button"
                className="btn sm"
                disabled={busy !== null}
                onClick={() =>
                  run(`setup:${activeOther.id}`, async () => {
                    const draft = otherSetup[activeOther.id] || { clientId: "", clientSecret: "", token: "" };
                    const body: Record<string, unknown> = {
                      client_id: draft.clientId.trim(),
                      client_secret: draft.clientSecret.trim(),
                      redirect_uri: `${integrationBase}/${activeOther.id}/callback`,
                    };
                    if (activeOther.id === "twitter") {
                      const cur = await api<{ revision?: number }>("/api/desk/kageha/integrations/twitter/setup").catch(() => ({ revision: 0 }));
                      body.expected_revision = cur.revision || 0;
                    }
                    await api(`/api/desk/kageha/integrations/${activeOther.id}/setup`, {
                      method: "PUT",
                      body: JSON.stringify(body),
                    });
                    onNotice(`Saved ${activeOther.label} OAuth credentials.`);
                    await onUpdated();
                  })
                }
              >
                Save OAuth Credentials
              </button>
            </div>
          </div>
        )}

        {drawer === "mcp" && (
          <form
            className="stack"
            onSubmit={(e) => {
              e.preventDefault();
              void run("mcp_add", async () => {
                if (mcpImportJson.trim()) {
                  await api("/api/desk/kageha/mcp", {
                    method: "POST",
                    body: JSON.stringify({ json: mcpImportJson.trim() }),
                  });
                  setMcpImportJson("");
                  onNotice("Imported MCP server configuration.");
                } else {
                  const payload: Record<string, unknown> = {
                    name: mcpName.trim(),
                    transport: mcpTransport,
                    enabled: true,
                  };
                  if (mcpTransport === "http") payload.url = mcpUrl.trim();
                  else {
                    payload.command = mcpCommand.trim();
                    payload.args = mcpArgs.split(" ").map((s) => s.trim()).filter(Boolean);
                  }
                  await api("/api/desk/kageha/mcp", { method: "POST", body: JSON.stringify(payload) });
                  setMcpName("");
                  setMcpUrl("");
                  setMcpCommand("");
                  setMcpArgs("");
                  onNotice(`Added MCP server ${payload.name}.`);
                }
                setDrawer(null);
                await onUpdated();
              });
            }}
          >
            <div className="field" style={{ marginBottom: 0 }}>
              <label>Server Name</label>
              <input value={mcpName} onChange={(e) => setMcpName(e.target.value)} placeholder="notion-mcp" />
            </div>
            <div className="field" style={{ marginBottom: 0 }}>
              <label>Transport</label>
              <select value={mcpTransport} onChange={(e) => setMcpTransport(e.target.value as any)}>
                <option value="http">HTTP / Streamable</option>
                <option value="stdio">Local Stdio Command</option>
              </select>
            </div>
            {mcpTransport === "http" ? (
              <div className="field" style={{ marginBottom: 0 }}>
                <label>Server URL</label>
                <input value={mcpUrl} onChange={(e) => setMcpUrl(e.target.value)} placeholder="https://..." />
              </div>
            ) : (
              <>
                <div className="field" style={{ marginBottom: 0 }}>
                  <label>Command</label>
                  <input value={mcpCommand} onChange={(e) => setMcpCommand(e.target.value)} placeholder="npx" />
                </div>
                <div className="field" style={{ marginBottom: 0 }}>
                  <label>Arguments</label>
                  <input value={mcpArgs} onChange={(e) => setMcpArgs(e.target.value)} placeholder="-y @modelcontextprotocol/server-..." />
                </div>
              </>
            )}
            <div className="field" style={{ marginBottom: 0 }}>
              <label>Or Paste MCP JSON Config</label>
              <textarea value={mcpImportJson} onChange={(e) => setMcpImportJson(e.target.value)} placeholder='{"mcpServers": {...}}' />
            </div>
            <button type="submit" className="btn primary" disabled={busy !== null}>
              <CheckCircle2 size={14} /> Save MCP Server
            </button>
          </form>
        )}

        {drawer?.startsWith("mcp_keys:") && (() => {
          const targetName = drawer.slice("mcp_keys:".length);
          const existing = mcpServers.find((s: any) => s.name === targetName);
          return (
            <form
              className="stack"
              onSubmit={(e) => {
                e.preventDefault();
                if (!mcpKeyName.trim() || !mcpKeyVal.trim()) return;
                void run("mcp_keys_save", async () => {
                  await api("/api/desk/kageha/mcp", {
                    method: "POST",
                    body: JSON.stringify({
                      name: targetName,
                      env: { [mcpKeyName.trim()]: mcpKeyVal.trim() },
                      enabled: true,
                    }),
                  });
                  setMcpKeyName("");
                  setMcpKeyVal("");
                  onNotice(`Saved encrypted secret for ${targetName} and activated MCP server.`);
                  setDrawer(null);
                  await onUpdated();
                });
              }}
            >
              <p className="muted" style={{ marginTop: 0 }}>
                Enter an environment variable or API key for <code>{targetName}</code>. Secrets are encrypted into Kageha's <code>vault.key</code> store and never echoed back into chat.
              </p>
              {!existing && (
                <div className="subcard subtle">
                  Server <code>{targetName}</code> is not listed yet—once Yori registers it, save its key here.
                </div>
              )}
              <div className="field" style={{ marginBottom: 0 }}>
                <label htmlFor="mcp-env-key">Environment Variable Name</label>
                <input
                  id="mcp-env-key"
                  value={mcpKeyName}
                  onChange={(e) => setMcpKeyName(e.target.value)}
                  placeholder="e.g. LINEAR_API_KEY or NOTION_TOKEN"
                  autoComplete="off"
                />
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label htmlFor="mcp-env-val">Secret Value</label>
                <input
                  id="mcp-env-val"
                  type="password"
                  value={mcpKeyVal}
                  onChange={(e) => setMcpKeyVal(e.target.value)}
                  placeholder="Paste secret key…"
                  autoComplete="off"
                />
              </div>
              <button
                type="submit"
                className="btn primary"
                disabled={busy !== null || !mcpKeyName.trim() || !mcpKeyVal.trim()}
              >
                <KeyRound size={14} />
                {busy === "mcp_keys_save" ? "Saving & Connecting…" : "Save Secret & Activate"}
              </button>
            </form>
          );
        })()}
      </Drawer>
    </div>
  );
}
