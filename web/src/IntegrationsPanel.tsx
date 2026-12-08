import React, { useEffect, useState } from "react";
import { api } from "./api";

interface Props {
  kagehaReachable: boolean;
  integrations: Record<string, any>;
  publicUrl: string;
  onUpdated: () => Promise<void> | void;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
  onGoModels: () => void;
}

const INSTAGRAM_FEATURES = ["read", "publish", "comments", "messages", "insights"] as const;
const SHOPIFY_SCOPES = ["read_products", "read_inventory", "read_orders", "write_products"] as const;

const OTHER_PROVIDERS = [
  {
    id: "google-calendar",
    label: "Google Calendar",
    consoleUrl: "https://console.cloud.google.com/apis/credentials",
    note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.",
  },
  {
    id: "google-drive",
    label: "Google Drive",
    consoleUrl: "https://console.cloud.google.com/apis/credentials",
    note: "Reuses your Gmail Google OAuth client automatically once Gmail is set up.",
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
  },
  {
    id: "twitter",
    label: "X (Twitter)",
    consoleUrl: "https://developer.x.com/en/portal/dashboard",
    note: "Enable OAuth 2.0 User Authentication in the X Developer Portal.",
  },
] as const;

export function IntegrationsPanel({
  kagehaReachable,
  integrations,
  publicUrl,
  onUpdated,
  onNotice,
  onError,
  onGoModels,
}: Props) {
  const [busy, setBusy] = useState<string | null>(null);
  const [openSetup, setOpenSetup] = useState<Record<string, boolean>>({});

  // Gmail OAuth setup + account labels + email-commands pairing
  const gmail = integrations.providers?.gmail || {};
  const emailCmd = integrations.email_commands || {};
  const defaultsAvail: Record<string, boolean> = integrations.oauth_defaults_available || {};
  const integrationBase: string =
    integrations.integration_callback_base || `${publicUrl}/api/integrations`;
  const [gmailClientId, setGmailClientId] = useState("");
  const [gmailClientSecret, setGmailClientSecret] = useState("");
  const [gmailEnableSend, setGmailEnableSend] = useState(true);
  const [labelDrafts, setLabelDrafts] = useState<Record<string, string>>({});
  const [pairMailbox, setPairMailbox] = useState("");
  const [pairOwner, setPairOwner] = useState("");

  // Instagram & Meta setup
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

  // Shopify setup & store connect
  const shopify = integrations.shopify || {};
  const shopifySetup = integrations.shopify_setup || {};
  const [shopClientId, setShopClientId] = useState("");
  const [shopSecret, setShopSecret] = useState("");
  const [shopVersion, setShopVersion] = useState("2026-07");
  const [shopMode, setShopMode] = useState<"oauth" | "client_credentials">("oauth");
  const [shopScopes, setShopScopes] = useState<string[]>([
    "read_products",
    "read_inventory",
    "read_orders",
  ]);
  const [shopDomain, setShopDomain] = useState("");

  // Other native providers setup / token
  const [otherSetup, setOtherSetup] = useState<
    Record<string, { clientId: string; clientSecret: string; token: string }>
  >({});

  // MCP add form
  const [showMcpAdd, setShowMcpAdd] = useState(false);
  const [mcpName, setMcpName] = useState("");
  const [mcpTransport, setMcpTransport] = useState<"http" | "stdio">("http");
  const [mcpUrl, setMcpUrl] = useState("");
  const [mcpCommand, setMcpCommand] = useState("");
  const [mcpArgs, setMcpArgs] = useState("");
  const [mcpImportJson, setMcpImportJson] = useState("");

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
    if (shopifySetup.mode === "client_credentials" || shopifySetup.mode === "oauth") {
      setShopMode(shopifySetup.mode);
    }
    if (Array.isArray(shopifySetup.scopes) && shopifySetup.scopes.length) {
      setShopScopes(shopifySetup.scopes);
    }
  }, [shopifySetup.client_id, shopifySetup.api_version, shopifySetup.mode]);

  useEffect(() => {
    if (emailCmd.mailbox && !pairMailbox) setPairMailbox(emailCmd.mailbox);
    if (emailCmd.owner && !pairOwner) setPairOwner(emailCmd.owner);
  }, [emailCmd.mailbox, emailCmd.owner]);

  if (!kagehaReachable) {
    return (
      <div className="card">
        <h2>Connected Accounts (Gmail, Instagram, Shopify, MCP)</h2>
        <p className="muted">Connect Kageha first to manage OAuth accounts and MCP servers.</p>
      </div>
    );
  }

  async function run(tag: string, fn: () => Promise<void>) {
    setBusy(tag);
    onError("");
    try {
      await fn();
    } catch (err: any) {
      onError(err.message || "Request failed");
    } finally {
      setBusy(null);
    }
  }

  function copy(text: string, label: string) {
    navigator.clipboard?.writeText(text).then(
      () => onNotice(`Copied ${label}.`),
      () => onNotice(text)
    );
  }

  function toggleSetup(key: string) {
    setOpenSetup((prev) => ({ ...prev, [key]: !prev[key] }));
  }

  function openSignIn(path: string, attempt?: number) {
    const url = attempt ? `${path}?attempt=${attempt}` : path;
    window.open(url, "_blank", "noopener,noreferrer");
  }

  async function applyDefaults(provider: string) {
    await run(`defaults_${provider}`, async () => {
      await api(`/api/desk/integrations/${provider}/apply-defaults`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      onNotice(`Applied workspace OAuth defaults for ${provider}.`);
      await onUpdated();
    });
  }

  // ---- Gmail actions ----
  const allGmailAccounts: any[] = [
    ...(gmail.id ? [{ ...gmail, isPrimary: true }] : []),
    ...(Array.isArray(gmail.accounts)
      ? gmail.accounts.map((a: any) => ({ ...a, isPrimary: false }))
      : []),
  ];
  const connectedGmailAccounts = allGmailAccounts.filter((a) => a.connected && a.email);

  async function saveGmailSetup(e: React.FormEvent) {
    e.preventDefault();
    await run("gmail_setup", async () => {
      await api("/api/desk/kageha/integrations/gmail/setup", {
        method: "PUT",
        body: JSON.stringify({
          client_id: gmailClientId.trim(),
          client_secret: gmailClientSecret.trim(),
          redirect_uri: `${integrationBase}/gmail/callback`,
        }),
      });
      setGmailClientSecret("");
      setOpenSetup((p) => ({ ...p, gmail: false }));
      onNotice("Saved Google OAuth app setup in Kageha.");
      await onUpdated();
    });
  }

  async function connectGmailAccount(accountId: string, isPrimary: boolean, enableSend: boolean) {
    await run(`gmail_connect_${accountId}`, async () => {
      const base = isPrimary
        ? "/api/desk/kageha/integrations/gmail"
        : `/api/desk/kageha/integrations/gmail/accounts/${accountId}`;
      const res = await api<{ sign_in_attempt?: number; authorization_url?: string }>(
        `${base}/connect`,
        {
          method: "POST",
          body: JSON.stringify({ enable_send: enableSend }),
        }
      );
      if (res.sign_in_attempt) {
        openSignIn(`${base}/sign-in`, res.sign_in_attempt);
        onNotice("Opened Google sign-in in a new tab. Return here once approved.");
      } else if (res.authorization_url) {
        window.open(res.authorization_url, "_blank", "noopener,noreferrer");
      }
      await onUpdated();
    });
  }

  async function addSecondaryGmail() {
    await run("gmail_add_second", async () => {
      const res = await api<{ account: string; sign_in_attempt?: number; authorization_url?: string }>(
        "/api/desk/kageha/integrations/gmail/accounts",
        { method: "POST", body: JSON.stringify({}) }
      );
      if (res.account && res.sign_in_attempt) {
        openSignIn(
          `/api/desk/kageha/integrations/gmail/accounts/${res.account}/sign-in`,
          res.sign_in_attempt
        );
        onNotice(
          "Opened Google sign-in for your second Gmail account. After connecting, label it and enable send if it is Yori's dedicated inbox."
        );
      } else if (res.authorization_url) {
        window.open(res.authorization_url, "_blank", "noopener,noreferrer");
      }
      await onUpdated();
    });
  }

  async function saveGmailLabel(accountId: string, isPrimary: boolean) {
    const label = (labelDrafts[accountId] || "").trim();
    await run(`gmail_label_${accountId}`, async () => {
      const path = isPrimary
        ? "/api/desk/kageha/integrations/gmail/label"
        : `/api/desk/kageha/integrations/gmail/accounts/${accountId}/label`;
      await api(path, { method: "PUT", body: JSON.stringify({ label }) });
      onNotice(`Updated Gmail label to "${label || "(cleared)"}".`);
      await onUpdated();
    });
  }

  async function disconnectNative(provider: string, accountId: string, isPrimary: boolean, rev: number) {
    await run(`disconnect_${accountId}`, async () => {
      const path = isPrimary
        ? `/api/desk/kageha/integrations/${provider}`
        : `/api/desk/kageha/integrations/${provider}/accounts/${accountId}`;
      await api(path, {
        method: "DELETE",
        body: JSON.stringify({ expected_revision: rev }),
      });
      onNotice(`Disconnected ${accountId}.`);
      await onUpdated();
    });
  }

  async function updateEmailCommands(body: Record<string, unknown>, msg: string) {
    await run("email_cmd", async () => {
      await api("/api/desk/kageha/email-commands", {
        method: "POST",
        body: JSON.stringify(body),
      });
      onNotice(msg);
      await onUpdated();
    });
  }

  // ---- Instagram / Meta actions ----
  async function saveInstagramSetup(e: React.FormEvent) {
    e.preventDefault();
    await run("ig_setup", async () => {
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
      setOpenSetup((p) => ({ ...p, instagram: false }));
      onNotice("Saved Instagram app setup in Kageha.");
      await onUpdated();
    });
  }

  async function saveMetaSetup(e: React.FormEvent) {
    e.preventDefault();
    await run("meta_setup", async () => {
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
      setOpenSetup((p) => ({ ...p, meta: false }));
      onNotice("Saved Meta / Facebook Page app setup in Kageha.");
      await onUpdated();
    });
  }

  async function connectSocial(provider: "instagram" | "meta") {
    await run(`social_connect_${provider}`, async () => {
      const res = await api<{ sign_in_attempt?: number; authorization_url?: string }>(
        `/api/desk/kageha/integrations/${provider}/connect`,
        { method: "POST", body: JSON.stringify({}) }
      );
      if (res.sign_in_attempt) {
        openSignIn(`/api/desk/kageha/integrations/${provider}/sign-in`, res.sign_in_attempt);
        onNotice(`Opened ${provider} sign-in in a new tab.`);
      } else if (res.authorization_url) {
        window.open(res.authorization_url, "_blank", "noopener,noreferrer");
      }
      await onUpdated();
    });
  }

  async function disconnectSocialAccount(key: string, expectedRevision: string) {
    await run(`social_disc_${key}`, async () => {
      await api(`/api/desk/kageha/integrations/social/accounts/${encodeURIComponent(key)}`, {
        method: "DELETE",
        body: JSON.stringify({ expected_revision: expectedRevision }),
      });
      onNotice(`Disconnected ${key}.`);
      await onUpdated();
    });
  }

  async function checkSocialAccount(key: string) {
    await run(`social_check_${key}`, async () => {
      await api(`/api/desk/kageha/integrations/social/accounts/${encodeURIComponent(key)}/check`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      onNotice(`Verified ${key} connection.`);
      await onUpdated();
    });
  }

  // ---- Shopify actions ----
  async function saveShopifySetup(e: React.FormEvent) {
    e.preventDefault();
    await run("shopify_setup", async () => {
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
      setOpenSetup((p) => ({ ...p, shopify: false }));
      onNotice("Saved Shopify app setup in Kageha.");
      await onUpdated();
    });
  }

  async function connectShopifyStore(e: React.FormEvent) {
    e.preventDefault();
    if (!shopDomain.trim()) return;
    await run("shopify_connect", async () => {
      const res = await api<{
        connected?: boolean;
        sign_in_attempt?: number;
        authorization_url?: string;
      }>("/api/desk/kageha/integrations/shopify/connect", {
        method: "POST",
        body: JSON.stringify({ shop: shopDomain.trim() }),
      });
      if (res.connected) {
        setShopDomain("");
        onNotice(`Connected Shopify store ${shopDomain.trim()}.`);
      } else if (res.sign_in_attempt) {
        openSignIn("/api/desk/kageha/integrations/shopify/sign-in", res.sign_in_attempt);
        onNotice("Opened Shopify OAuth approval in a new tab.");
      } else if (res.authorization_url) {
        window.open(res.authorization_url, "_blank", "noopener,noreferrer");
      }
      await onUpdated();
    });
  }

  async function disconnectShopifyStore(shop: string, expectedRevision: string) {
    await run(`shop_disc_${shop}`, async () => {
      await api(`/api/desk/kageha/integrations/shopify/stores/${encodeURIComponent(shop)}`, {
        method: "DELETE",
        body: JSON.stringify({ expected_revision: expectedRevision }),
      });
      onNotice(`Disconnected Shopify store ${shop}.`);
      await onUpdated();
    });
  }

  async function checkShopifyStore(shop: string) {
    await run(`shop_check_${shop}`, async () => {
      await api(`/api/desk/kageha/integrations/shopify/stores/${encodeURIComponent(shop)}/check`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      onNotice(`Verified Shopify store ${shop}.`);
      await onUpdated();
    });
  }

  // ---- Other native providers ----
  async function saveOtherSetup(providerId: string) {
    const draft = otherSetup[providerId] || { clientId: "", clientSecret: "", token: "" };
    await run(`setup_${providerId}`, async () => {
      const body: Record<string, unknown> = {
        client_id: draft.clientId.trim(),
        client_secret: draft.clientSecret.trim(),
        redirect_uri: `${integrationBase}/${providerId}/callback`,
      };
      if (providerId === "twitter") {
        const cur = await api<{ revision?: number }>(
          "/api/desk/kageha/integrations/twitter/setup"
        ).catch(() => ({ revision: 0 }));
        body.expected_revision = cur.revision || 0;
      }
      await api(`/api/desk/kageha/integrations/${providerId}/setup`, {
        method: "PUT",
        body: JSON.stringify(body),
      });
      setOtherSetup((p) => ({
        ...p,
        [providerId]: { ...draft, clientSecret: "" },
      }));
      setOpenSetup((p) => ({ ...p, [providerId]: false }));
      onNotice(`Saved ${providerId} OAuth setup.`);
      await onUpdated();
    });
  }

  async function connectOtherProvider(providerId: string) {
    const draft = otherSetup[providerId];
    await run(`connect_${providerId}`, async () => {
      const payload = draft?.token?.trim() ? { token: draft.token.trim() } : {};
      const res = await api<{
        connected?: boolean;
        sign_in_attempt?: number;
        authorization_url?: string;
      }>(`/api/desk/kageha/integrations/${providerId}/connect`, {
        method: "POST",
        body: JSON.stringify(payload),
      });
      if (res.connected) {
        onNotice(`Connected ${providerId}.`);
      } else if (res.sign_in_attempt) {
        openSignIn(`/api/desk/kageha/integrations/${providerId}/sign-in`, res.sign_in_attempt);
        onNotice(`Opened ${providerId} sign-in in a new tab.`);
      } else if (res.authorization_url) {
        window.open(res.authorization_url, "_blank", "noopener,noreferrer");
      }
      await onUpdated();
    });
  }

  // ---- MCP actions ----
  async function addMcpServer(e: React.FormEvent) {
    e.preventDefault();
    await run("mcp_add", async () => {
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
        if (mcpTransport === "http") {
          payload.url = mcpUrl.trim();
        } else {
          payload.command = mcpCommand.trim();
          payload.args = mcpArgs
            .split(" ")
            .map((s) => s.trim())
            .filter(Boolean);
        }
        await api("/api/desk/kageha/mcp", {
          method: "POST",
          body: JSON.stringify(payload),
        });
        setMcpName("");
        setMcpUrl("");
        setMcpCommand("");
        setMcpArgs("");
        onNotice(`Saved MCP server ${payload.name}.`);
      }
      setShowMcpAdd(false);
      await onUpdated();
    });
  }

  async function removeMcpServer(name: string) {
    await run(`mcp_del_${name}`, async () => {
      await api(`/api/desk/kageha/mcp/${encodeURIComponent(name)}`, { method: "DELETE" });
      onNotice(`Removed MCP server ${name}.`);
      await onUpdated();
    });
  }

  function toggleArray(list: string[], val: string, setter: (next: string[]) => void) {
    if (list.includes(val)) {
      if (list.length > 1) setter(list.filter((x) => x !== val));
    } else {
      setter([...list, val]);
    }
  }

  const isHttps = publicUrl.startsWith("https://");
  const gmailCallback = `${integrationBase}/gmail/callback`;
  const igCallback = `${integrationBase}/instagram/callback`;
  const igWebhook = `${integrationBase}/instagram/webhook`;
  const shopCallback = `${integrationBase}/shopify/callback`;
  const shopWebhook = `${integrationBase}/shopify/webhook`;

  return (
    <>
      {/* 1. GMAIL: Yori Mailbox + Personal Gmail + Email-Commands Pairing */}
      <div className="card">
        <div className="between" style={{ marginBottom: 8 }}>
          <h2 style={{ margin: 0 }}>Gmail (Yori Mailbox &amp; Personal Gmail)</h2>
          <div className="row">
            <span className={`badge ${connectedGmailAccounts.length ? "working" : ""}`}>
              {connectedGmailAccounts.length
                ? `${connectedGmailAccounts.length} connected`
                : gmail.configured
                ? "OAuth ready"
                : "setup needed"}
            </span>
            <button type="button" onClick={() => toggleSetup("gmail")}>
              {openSetup.gmail ? "Hide Setup" : "OAuth App Setup"}
            </button>
          </div>
        </div>
        <p className="muted" style={{ marginTop: 0 }}>
          Connect <strong>Yori&apos;s own dedicated Gmail</strong> (with Send enabled) and{" "}
          <strong>your personal Gmail</strong> (read-only by default), then pair them below so you
          can email tasks directly to Yori.
        </p>

        {(openSetup.gmail || !gmail.configured) && (
          <div className="subcard" style={{ marginBottom: 12 }}>
            <strong>Google OAuth App Setup</strong>
            <ol className="guide-steps">
              <li>
                Open{" "}
                <a
                  href="https://console.cloud.google.com/apis/credentials"
                  target="_blank"
                  rel="noreferrer"
                >
                  Google Cloud Console → Credentials
                </a>
                , enable the Gmail API, and create a Web Application OAuth Client.
              </li>
              <li>Add this exact Authorized Redirect URI:</li>
            </ol>
            <div className="copybox">
              <span>{gmailCallback}</span>
              <button type="button" onClick={() => copy(gmailCallback, "Gmail redirect URI")}>
                Copy
              </button>
            </div>
            {defaultsAvail.gmail && (
              <div style={{ marginBottom: 10 }}>
                <button
                  className="primary"
                  type="button"
                  disabled={busy !== null}
                  onClick={() => applyDefaults("gmail")}
                >
                  Use Workspace Google App Defaults
                </button>
              </div>
            )}
            <form onSubmit={saveGmailSetup}>
              <div className="row" style={{ marginBottom: 8 }}>
                <div style={{ flex: 1 }}>
                  <label className="muted">Google Client ID</label>
                  <input
                    value={gmailClientId}
                    onChange={(e) => setGmailClientId(e.target.value)}
                    placeholder="123456-abc.apps.googleusercontent.com"
                  />
                </div>
                <div style={{ flex: 1 }}>
                  <label className="muted">Google Client Secret</label>
                  <input
                    type="password"
                    value={gmailClientSecret}
                    onChange={(e) => setGmailClientSecret(e.target.value)}
                    placeholder="GOCSPX-..."
                  />
                </div>
              </div>
              <button className="primary" type="submit" disabled={busy !== null}>
                {busy === "gmail_setup" ? "Saving…" : "Save Google OAuth Setup"}
              </button>
            </form>
          </div>
        )}

        {gmail.configured && (
          <>
            {allGmailAccounts.map((acc) => (
              <div className="item" key={acc.id}>
                <div className="between" style={{ marginBottom: 6 }}>
                  <div>
                    <strong>{acc.email || (acc.isPrimary ? "Primary Gmail slot" : acc.id)}</strong>{" "}
                    {acc.label && <span className="badge working">{acc.label}</span>}{" "}
                    <span className={`badge ${acc.connected ? "working" : ""}`}>
                      {acc.connected
                        ? acc.send_enabled
                          ? "connected · send enabled"
                          : "connected · read-only"
                        : acc.pending
                        ? "awaiting browser sign-in"
                        : "not connected"}
                    </span>
                  </div>
                  <div className="row">
                    {!acc.connected ? (
                      <button
                        className="primary"
                        type="button"
                        disabled={busy !== null}
                        onClick={() => connectGmailAccount(acc.id, acc.isPrimary, gmailEnableSend)}
                      >
                        Connect Gmail
                      </button>
                    ) : (
                      <>
                        {!acc.send_enabled && (
                          <button
                            type="button"
                            disabled={busy !== null}
                            onClick={() => connectGmailAccount(acc.id, acc.isPrimary, true)}
                          >
                            Grant Send Access
                          </button>
                        )}
                        <button
                          type="button"
                          disabled={busy !== null}
                          onClick={() =>
                            disconnectNative("gmail", acc.id, acc.isPrimary, acc.credential_revision || 0)
                          }
                        >
                          Disconnect
                        </button>
                      </>
                    )}
                  </div>
                </div>
                {acc.connected && (
                  <div className="row">
                    <input
                      style={{ flex: 1 }}
                      value={labelDrafts[acc.id] ?? acc.label ?? ""}
                      onChange={(e) => setLabelDrafts({ ...labelDrafts, [acc.id]: e.target.value })}
                      placeholder='Label (e.g. "Yori" or "Personal")'
                    />
                    <button
                      type="button"
                      disabled={busy !== null}
                      onClick={() => saveGmailLabel(acc.id, acc.isPrimary)}
                    >
                      Save Label
                    </button>
                  </div>
                )}
              </div>
            ))}

            <div className="item between">
              <label style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 13 }}>
                <input
                  type="checkbox"
                  style={{ width: "auto" }}
                  checked={gmailEnableSend}
                  onChange={(e) => setGmailEnableSend(e.target.checked)}
                />
                Request Gmail Send scope on next sign-in (needed for Yori&apos;s mailbox)
              </label>
              {gmail.connected && (
                <button
                  className="primary"
                  type="button"
                  disabled={busy !== null}
                  onClick={addSecondaryGmail}
                >
                  + Add Another Gmail Account
                </button>
              )}
            </div>

            {/* Owner-Paired Gmail Command Channel */}
            <div className="subcard">
              <div className="between" style={{ marginBottom: 6 }}>
                <strong>Email Yori Directly (Yori ↔ Personal Gmail Pairing)</strong>
                <span className={`badge ${emailCmd.state === "enabled" ? "working" : ""}`}>
                  {emailCmd.state || "unconfigured"}
                </span>
              </div>
              <p className="muted" style={{ margin: "0 0 8px" }}>
                Assign one connected Gmail as Yori&apos;s dedicated address (must have Send enabled)
                and your personal Gmail as the Owner address so you can email tasks straight to Yori.
              </p>
              {connectedGmailAccounts.length < 2 ? (
                <p className="muted" style={{ margin: 0 }}>
                  Connect two separate Gmail accounts above (e.g. Yori&apos;s Gmail + your personal
                  Gmail) to pair them.
                </p>
              ) : (
                <>
                  <div className="row" style={{ marginBottom: 8 }}>
                    <div style={{ flex: 1 }}>
                      <label className="muted">Yori&apos;s Dedicated Gmail (Send enabled)</label>
                      <select
                        value={pairMailbox}
                        onChange={(e) => setPairMailbox(e.target.value)}
                      >
                        <option value="">Select Yori mailbox…</option>
                        {connectedGmailAccounts.map((a) => (
                          <option key={a.id} value={a.id}>
                            {a.email}
                            {a.label ? ` (${a.label})` : ""}
                            {a.send_enabled ? " ✓ send" : " (read-only)"}
                          </option>
                        ))}
                      </select>
                    </div>
                    <div style={{ flex: 1 }}>
                      <label className="muted">Your Personal Gmail (Owner)</label>
                      <select value={pairOwner} onChange={(e) => setPairOwner(e.target.value)}>
                        <option value="">Select personal Gmail…</option>
                        {connectedGmailAccounts.map((a) => (
                          <option key={a.id} value={a.id}>
                            {a.email}
                            {a.label ? ` (${a.label})` : ""}
                          </option>
                        ))}
                      </select>
                    </div>
                  </div>
                  <div className="row">
                    <button
                      className="primary"
                      type="button"
                      disabled={busy !== null || !pairMailbox || !pairOwner}
                      onClick={() =>
                        updateEmailCommands(
                          { op: "configure", mailbox: pairMailbox, owner: pairOwner },
                          "Paired Yori mailbox with your personal Gmail."
                        )
                      }
                    >
                      Pair Mailboxes
                    </button>
                    {emailCmd.state === "paused" && (
                      <button
                        className="primary"
                        type="button"
                        disabled={busy !== null}
                        onClick={() =>
                          updateEmailCommands({ op: "enable" }, "Enabled Gmail email commands.")
                        }
                      >
                        Enable Email Commands
                      </button>
                    )}
                    {emailCmd.state === "enabled" && (
                      <button
                        type="button"
                        disabled={busy !== null}
                        onClick={() =>
                          updateEmailCommands({ op: "pause" }, "Paused Gmail email commands.")
                        }
                      >
                        Pause Email Commands
                      </button>
                    )}
                  </div>
                  {emailCmd.error && (
                    <div className="error" style={{ marginTop: 8, marginBottom: 0 }}>
                      {emailCmd.error}
                    </div>
                  )}
                </>
              )}
            </div>
          </>
        )}
      </div>

      {/* 2. INSTAGRAM & FACEBOOK / META */}
      <div className="card">
        <div className="between" style={{ marginBottom: 8 }}>
          <h2 style={{ margin: 0 }}>Instagram &amp; Facebook (Meta)</h2>
          <div className="row">
            <span className={`badge ${socialAccounts.length ? "working" : ""}`}>
              {socialAccounts.length
                ? `${socialAccounts.length} connected`
                : igSetup.configured
                ? "App ready"
                : "setup needed"}
            </span>
            <button type="button" onClick={() => toggleSetup("instagram")}>
              {openSetup.instagram ? "Hide Setup" : "Instagram App Setup"}
            </button>
            <button type="button" onClick={() => toggleSetup("meta")}>
              {openSetup.meta ? "Hide Meta" : "Facebook Pages"}
            </button>
          </div>
        </div>
        {!isHttps && (
          <p className="muted" style={{ color: "var(--warn)", marginTop: 0 }}>
            Start an HTTPS tunnel or set an <code>https://</code> Public URL above before saving
            Instagram/Meta OAuth callbacks.
          </p>
        )}

        {(openSetup.instagram || !igSetup.configured) && (
          <div className="subcard" style={{ marginBottom: 10 }}>
            <strong>Instagram Business / Creator App Setup</strong>
            <ol className="guide-steps">
              <li>
                Open{" "}
                <a
                  href="https://developers.facebook.com/apps"
                  target="_blank"
                  rel="noreferrer"
                >
                  Meta Developers → Apps
                </a>{" "}
                and enable Instagram API with Instagram Login.
              </li>
              <li>Configure these Callback and Webhook URLs:</li>
            </ol>
            <div className="copybox">
              <span>{igCallback}</span>
              <button type="button" onClick={() => copy(igCallback, "Instagram callback URL")}>
                Copy
              </button>
            </div>
            <div className="copybox">
              <span>{igWebhook}</span>
              <button type="button" onClick={() => copy(igWebhook, "Instagram webhook URL")}>
                Copy
              </button>
            </div>
            {defaultsAvail.instagram && (
              <div style={{ marginBottom: 10 }}>
                <button
                  className="primary"
                  type="button"
                  disabled={busy !== null}
                  onClick={() => applyDefaults("instagram")}
                >
                  Use Workspace Instagram Defaults
                </button>
              </div>
            )}
            <form onSubmit={saveInstagramSetup}>
              <div className="row" style={{ marginBottom: 8 }}>
                <div style={{ flex: 1 }}>
                  <label className="muted">Instagram App ID</label>
                  <input
                    value={igClientId}
                    onChange={(e) => setIgClientId(e.target.value)}
                    placeholder="123456789012345"
                  />
                </div>
                <div style={{ flex: 1 }}>
                  <label className="muted">Instagram App Secret</label>
                  <input
                    type="password"
                    value={igSecret}
                    onChange={(e) => setIgSecret(e.target.value)}
                    placeholder="Paste App Secret"
                  />
                </div>
              </div>
              <div className="row" style={{ marginBottom: 8 }}>
                <div style={{ flex: 1 }}>
                  <label className="muted">Webhook Verify Token (optional, ≥16 chars)</label>
                  <input
                    value={igVerify}
                    onChange={(e) => setIgVerify(e.target.value)}
                    placeholder="optional-verify-token-16+"
                  />
                </div>
                <div style={{ width: 120 }}>
                  <label className="muted">Graph API</label>
                  <input value={igVersion} onChange={(e) => setIgVersion(e.target.value)} />
                </div>
              </div>
              <div className="check-grid">
                {INSTAGRAM_FEATURES.map((feat) => (
                  <label key={feat}>
                    <input
                      type="checkbox"
                      checked={igFeatures.includes(feat)}
                      onChange={() => toggleArray(igFeatures, feat, setIgFeatures)}
                    />
                    {feat}
                  </label>
                ))}
              </div>
              <button className="primary" type="submit" disabled={busy !== null}>
                {busy === "ig_setup" ? "Saving…" : "Save Instagram Setup"}
              </button>
            </form>
          </div>
        )}

        {openSetup.meta && (
          <div className="subcard" style={{ marginBottom: 10 }}>
            <strong>Facebook Pages (Meta Login for Business)</strong>
            <div className="copybox" style={{ marginTop: 8 }}>
              <span>{`${integrationBase}/meta/callback`}</span>
              <button
                type="button"
                onClick={() =>
                  copy(`${integrationBase}/meta/callback`, "Meta callback URL")
                }
              >
                Copy
              </button>
            </div>
            <form onSubmit={saveMetaSetup}>
              <div className="row" style={{ marginBottom: 8 }}>
                <div style={{ flex: 1 }}>
                  <label className="muted">Meta App ID</label>
                  <input value={metaClientId} onChange={(e) => setMetaClientId(e.target.value)} />
                </div>
                <div style={{ flex: 1 }}>
                  <label className="muted">Meta App Secret</label>
                  <input
                    type="password"
                    value={metaSecret}
                    onChange={(e) => setMetaSecret(e.target.value)}
                  />
                </div>
              </div>
              <div className="row" style={{ marginBottom: 8 }}>
                <div style={{ flex: 1 }}>
                  <label className="muted">Facebook Login Config ID</label>
                  <input value={metaConfigId} onChange={(e) => setMetaConfigId(e.target.value)} />
                </div>
                <div style={{ flex: 1 }}>
                  <label className="muted">Webhook Verify Token (optional)</label>
                  <input value={metaVerify} onChange={(e) => setMetaVerify(e.target.value)} />
                </div>
              </div>
              <div className="row">
                <button className="primary" type="submit" disabled={busy !== null}>
                  Save Meta Setup
                </button>
                {metaSetup.configured && (
                  <button
                    type="button"
                    disabled={busy !== null}
                    onClick={() => connectSocial("meta")}
                  >
                    Connect Facebook Page
                  </button>
                )}
              </div>
            </form>
          </div>
        )}

        <div className="row" style={{ marginBottom: socialAccounts.length ? 10 : 0 }}>
          {igSetup.configured && (
            <button
              className="primary"
              type="button"
              disabled={busy !== null}
              onClick={() => connectSocial("instagram")}
            >
              Connect Instagram Account
            </button>
          )}
          {metaSetup.configured && !openSetup.meta && (
            <button type="button" disabled={busy !== null} onClick={() => connectSocial("meta")}>
              Connect Facebook Page
            </button>
          )}
        </div>

        {socialAccounts.map((acc) => (
          <div className="item between" key={acc.key}>
            <div>
              <strong>
                @{acc.username || acc.account_id} ({acc.platform})
              </strong>
              <div className="muted">
                {acc.account_type || "professional"} · {acc.connected ? "connected" : acc.status}
              </div>
            </div>
            <div className="row">
              <button
                type="button"
                disabled={busy !== null}
                onClick={() => checkSocialAccount(acc.key)}
              >
                Verify
              </button>
              <button
                type="button"
                disabled={busy !== null}
                onClick={() => disconnectSocialAccount(acc.key, acc.revision || "")}
              >
                Disconnect
              </button>
            </div>
          </div>
        ))}
      </div>

      {/* 3. SHOPIFY */}
      <div className="card">
        <div className="between" style={{ marginBottom: 8 }}>
          <h2 style={{ margin: 0 }}>Shopify Store</h2>
          <div className="row">
            <span className={`badge ${shopify.stores?.length ? "working" : ""}`}>
              {shopify.stores?.length
                ? `${shopify.stores.length} store(s)`
                : shopifySetup.configured
                ? "App ready"
                : "setup needed"}
            </span>
            <button type="button" onClick={() => toggleSetup("shopify")}>
              {openSetup.shopify ? "Hide Setup" : "Shopify App Setup"}
            </button>
          </div>
        </div>
        {!isHttps && (
          <p className="muted" style={{ color: "var(--warn)", marginTop: 0 }}>
            Shopify requires a public <code>https://</code> Redirect URL. Start the tunnel above
            first.
          </p>
        )}

        {(openSetup.shopify || !shopifySetup.configured) && (
          <div className="subcard" style={{ marginBottom: 10 }}>
            <strong>Shopify App Setup</strong>
            <ol className="guide-steps">
              <li>
                Open{" "}
                <a href="https://dev.shopify.com/dashboard" target="_blank" rel="noreferrer">
                  Shopify Dev Dashboard
                </a>{" "}
                and create/configure an app with these URLs:
              </li>
            </ol>
            <div className="copybox">
              <span>{shopCallback}</span>
              <button type="button" onClick={() => copy(shopCallback, "Shopify callback URL")}>
                Copy
              </button>
            </div>
            <div className="copybox">
              <span>{shopWebhook}</span>
              <button type="button" onClick={() => copy(shopWebhook, "Shopify webhook URL")}>
                Copy
              </button>
            </div>
            {defaultsAvail.shopify && (
              <div style={{ marginBottom: 10 }}>
                <button
                  className="primary"
                  type="button"
                  disabled={busy !== null}
                  onClick={() => applyDefaults("shopify")}
                >
                  Use Workspace Shopify Defaults
                </button>
              </div>
            )}
            <form onSubmit={saveShopifySetup}>
              <div className="row" style={{ marginBottom: 8 }}>
                <div style={{ flex: 1 }}>
                  <label className="muted">Shopify Client ID</label>
                  <input
                    value={shopClientId}
                    onChange={(e) => setShopClientId(e.target.value)}
                    placeholder="Paste Client ID"
                  />
                </div>
                <div style={{ flex: 1 }}>
                  <label className="muted">Shopify Client Secret</label>
                  <input
                    type="password"
                    value={shopSecret}
                    onChange={(e) => setShopSecret(e.target.value)}
                    placeholder="shpss_..."
                  />
                </div>
              </div>
              <div className="row" style={{ marginBottom: 8 }}>
                <div style={{ flex: 1 }}>
                  <label className="muted">Auth Mode</label>
                  <select
                    value={shopMode}
                    onChange={(e) =>
                      setShopMode(e.target.value as "oauth" | "client_credentials")
                    }
                  >
                    <option value="oauth">Merchant OAuth (recommended)</option>
                    <option value="client_credentials">Own-Organization Client Credentials</option>
                  </select>
                </div>
                <div style={{ width: 130 }}>
                  <label className="muted">API Version</label>
                  <input value={shopVersion} onChange={(e) => setShopVersion(e.target.value)} />
                </div>
              </div>
              <div className="check-grid">
                {SHOPIFY_SCOPES.map((sc) => (
                  <label key={sc}>
                    <input
                      type="checkbox"
                      checked={shopScopes.includes(sc)}
                      onChange={() => toggleArray(shopScopes, sc, setShopScopes)}
                    />
                    {sc}
                  </label>
                ))}
              </div>
              <button className="primary" type="submit" disabled={busy !== null}>
                {busy === "shopify_setup" ? "Saving…" : "Save Shopify Setup"}
              </button>
            </form>
          </div>
        )}

        {shopifySetup.configured && (
          <form onSubmit={connectShopifyStore} className="row" style={{ marginBottom: 8 }}>
            <input
              style={{ flex: 1 }}
              value={shopDomain}
              onChange={(e) => setShopDomain(e.target.value)}
              placeholder="your-store.myshopify.com"
            />
            <button className="primary" type="submit" disabled={busy !== null}>
              {busy === "shopify_connect" ? "Connecting…" : "Connect Store"}
            </button>
          </form>
        )}

        {(shopify.stores || []).map((st: any) => (
          <div className="item between" key={st.shop}>
            <div>
              <strong>{st.name || st.shop}</strong>
              <div className="muted">
                {st.shop} · {(st.scopes || []).join(", ")}
              </div>
            </div>
            <div className="row">
              <button
                type="button"
                disabled={busy !== null}
                onClick={() => checkShopifyStore(st.shop)}
              >
                Verify
              </button>
              <button
                type="button"
                disabled={busy !== null}
                onClick={() => disconnectShopifyStore(st.shop, st.revision || "")}
              >
                Disconnect
              </button>
            </div>
          </div>
        ))}
      </div>

      {/* 4. MORE NATIVE INTEGRATIONS (Calendar, Drive, GitHub, LinkedIn, X) */}
      <div className="card">
        <h2>Google Calendar, Drive, GitHub, LinkedIn &amp; X</h2>
        {OTHER_PROVIDERS.map((p) => {
          const st = integrations.providers?.[p.id] || {};
          const draft = otherSetup[p.id] || { clientId: "", clientSecret: "", token: "" };
          const cb = `${integrationBase}/${p.id}/callback`;
          return (
            <div className="item" key={p.id}>
              <div className="between">
                <div>
                  <strong>{p.label}</strong>
                  <div className="muted">
                    {st.connected
                      ? st.email || st.login || "Connected in Kageha"
                      : st.configured
                      ? "OAuth ready — click Connect"
                      : "Not configured"}
                  </div>
                </div>
                <div className="row">
                  <button type="button" onClick={() => toggleSetup(p.id)}>
                    {openSetup[p.id] ? "Hide" : "Setup"}
                  </button>
                  {st.connected ? (
                    <button
                      type="button"
                      disabled={busy !== null}
                      onClick={() =>
                        disconnectNative(p.id, p.id, true, st.credential_revision || 0)
                      }
                    >
                      Disconnect
                    </button>
                  ) : (
                    st.configured && (
                      <button
                        className="primary"
                        type="button"
                        disabled={busy !== null}
                        onClick={() => connectOtherProvider(p.id)}
                      >
                        Connect
                      </button>
                    )
                  )}
                </div>
              </div>
              {openSetup[p.id] && (
                <div className="subcard">
                  <p className="muted" style={{ marginTop: 0 }}>
                    {p.note}{" "}
                    <a href={p.consoleUrl} target="_blank" rel="noreferrer">
                      Developer Console
                    </a>
                  </p>
                  <div className="copybox">
                    <span>{cb}</span>
                    <button type="button" onClick={() => copy(cb, `${p.label} callback URL`)}>
                      Copy
                    </button>
                  </div>
                  {defaultsAvail[p.id] && (
                    <div style={{ marginBottom: 8 }}>
                      <button
                        className="primary"
                        type="button"
                        disabled={busy !== null}
                        onClick={() => applyDefaults(p.id)}
                      >
                        Use Workspace {p.label} Defaults
                      </button>
                    </div>
                  )}
                  <div className="row" style={{ marginBottom: 8 }}>
                    <input
                      style={{ flex: 1 }}
                      value={draft.clientId}
                      onChange={(e) =>
                        setOtherSetup({ ...otherSetup, [p.id]: { ...draft, clientId: e.target.value } })
                      }
                      placeholder="Client ID"
                    />
                    <input
                      style={{ flex: 1 }}
                      type="password"
                      value={draft.clientSecret}
                      onChange={(e) =>
                        setOtherSetup({
                          ...otherSetup,
                          [p.id]: { ...draft, clientSecret: e.target.value },
                        })
                      }
                      placeholder="Client Secret"
                    />
                    <button
                      className="primary"
                      type="button"
                      disabled={busy !== null}
                      onClick={() => saveOtherSetup(p.id)}
                    >
                      Save OAuth
                    </button>
                  </div>
                  {"supportsToken" in p && p.supportsToken && (
                    <div className="row">
                      <input
                        style={{ flex: 1 }}
                        type="password"
                        value={draft.token}
                        onChange={(e) =>
                          setOtherSetup({ ...otherSetup, [p.id]: { ...draft, token: e.target.value } })
                        }
                        placeholder="Or paste GitHub Personal Access Token (ghp_...)"
                      />
                      <button
                        type="button"
                        disabled={busy !== null || !draft.token.trim()}
                        onClick={() => connectOtherProvider(p.id)}
                      >
                        Connect Token
                      </button>
                    </div>
                  )}
                </div>
              )}
            </div>
          );
        })}

        <div className="item between">
          <div>
            <strong>Ready AI Models ({integrations.models?.ready?.length || 0})</strong>
            <div className="muted">
              {integrations.models?.default
                ? `Default: ${integrations.models.default}`
                : "No AI model configured yet."}
            </div>
          </div>
          <button className="primary" type="button" onClick={onGoModels}>
            Configure Models
          </button>
        </div>
      </div>

      {/* 5. MCP SERVERS */}
      <div className="card">
        <div className="between" style={{ marginBottom: 8 }}>
          <h2 style={{ margin: 0 }}>
            MCP Servers ({integrations.mcp?.servers?.length || 0})
          </h2>
          <button type="button" onClick={() => setShowMcpAdd((v) => !v)}>
            {showMcpAdd ? "Cancel" : "+ Add MCP Server"}
          </button>
        </div>
        <p className="muted" style={{ marginTop: 0 }}>
          Connect external MCP servers (Zoho Mail, Slack, Notion, Linear, custom tools) straight into
          Kageha.
        </p>

        {showMcpAdd && (
          <form onSubmit={addMcpServer} className="subcard" style={{ marginBottom: 12 }}>
            <div className="row" style={{ marginBottom: 8 }}>
              <input
                style={{ flex: 1 }}
                value={mcpName}
                onChange={(e) => setMcpName(e.target.value)}
                placeholder="Server name (e.g. notion)"
              />
              <select
                style={{ width: 150 }}
                value={mcpTransport}
                onChange={(e) => setMcpTransport(e.target.value as "http" | "stdio")}
              >
                <option value="http">Streamable HTTP</option>
                <option value="stdio">Local Stdio</option>
              </select>
            </div>
            {mcpTransport === "http" ? (
              <div className="field">
                <input
                  value={mcpUrl}
                  onChange={(e) => setMcpUrl(e.target.value)}
                  placeholder="https://mcp.example.com/mcp"
                />
              </div>
            ) : (
              <div className="row" style={{ marginBottom: 8 }}>
                <input
                  style={{ flex: 1 }}
                  value={mcpCommand}
                  onChange={(e) => setMcpCommand(e.target.value)}
                  placeholder="Command (e.g. npx)"
                />
                <input
                  style={{ flex: 1 }}
                  value={mcpArgs}
                  onChange={(e) => setMcpArgs(e.target.value)}
                  placeholder="Space-separated args"
                />
              </div>
            )}
            <div className="field">
              <label>Or paste standard mcpServers JSON</label>
              <textarea
                value={mcpImportJson}
                onChange={(e) => setMcpImportJson(e.target.value)}
                placeholder='{"mcpServers": {"my-tool": {"url": "https://..."}}}'
              />
            </div>
            <button className="primary" type="submit" disabled={busy !== null}>
              {busy === "mcp_add" ? "Saving…" : "Save MCP Server"}
            </button>
          </form>
        )}

        {!(integrations.mcp?.servers?.length) ? (
          <p className="muted" style={{ margin: 0 }}>
            No external MCP servers configured yet.
          </p>
        ) : (
          integrations.mcp.servers.map((s: any) => (
            <div className="item between" key={s.name || s.id}>
              <div>
                <strong>{s.name || s.id}</strong>
                <div className="muted">
                  {s.transport || "mcp"} · {s.connected ? "connected" : "configured"}
                </div>
              </div>
              <button
                type="button"
                disabled={busy !== null}
                onClick={() => removeMcpServer(s.name || s.id)}
              >
                Remove
              </button>
            </div>
          ))
        )}
      </div>
    </>
  );
}
