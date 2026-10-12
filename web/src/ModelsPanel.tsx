import React, { useEffect, useState } from "react";
import { api } from "./api";

interface ProviderSetup {
  credentials?: { locked?: boolean };
  connections?: Array<{ id: string; label?: string; kind?: string; ready?: boolean }>;
  models?: Array<{
    id: string;
    display_name?: string;
    provider?: string;
    model?: string;
    ready?: boolean;
  }>;
  default_model?: string;
  roles?: { default?: string; planner?: string; worker?: string };
  codex?: { available?: boolean; signed_in?: boolean; models?: any[]; status?: string };
}

interface Props {
  kagehaReachable: boolean;
  onUpdated: () => Promise<void> | void;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

const PRESETS = [
  { label: "Ollama (local)", provider: "ollama", baseUrl: "http://127.0.0.1:11434/v1", protocol: "openai_compat", modelHint: "llama3.3" },
  { label: "OpenRouter", provider: "openrouter", baseUrl: "https://openrouter.ai/api/v1", protocol: "openai_compat", modelHint: "anthropic/claude-sonnet-4" },
  { label: "LM Studio", provider: "lmstudio", baseUrl: "http://127.0.0.1:1234/v1", protocol: "openai_compat", modelHint: "local-model" },
];

export function ModelsPanel({ kagehaReachable, onUpdated, onNotice, onError }: Props) {
  const [setup, setSetup] = useState<ProviderSetup | null>(null);
  const [loading, setLoading] = useState(false);

  // Built-in API key form
  const [provider, setProvider] = useState<"openai" | "anthropic" | "gemini">("openai");
  const [apiKey, setApiKey] = useState("");
  const [verifyKey, setVerifyKey] = useState(true);
  const [savingKey, setSavingKey] = useState(false);

  // Roles & test
  const [roleDefault, setRoleDefault] = useState("");
  const [rolePlanner, setRolePlanner] = useState("");
  const [roleWorker, setRoleWorker] = useState("");
  const [savingRoles, setSavingRoles] = useState(false);
  const [testingModel, setTestingModel] = useState(false);

  // Custom / local endpoint form
  const [customProvider, setCustomProvider] = useState("ollama");
  const [customUrl, setCustomUrl] = useState("http://127.0.0.1:11434/v1");
  const [customProtocol, setCustomProtocol] = useState<"openai_compat" | "openai_responses" | "anthropic_compat">("openai_compat");
  const [customKey, setCustomKey] = useState("");
  const [customModel, setCustomModel] = useState("");
  const [discovered, setDiscovered] = useState<string[]>([]);
  const [discovering, setDiscovering] = useState(false);
  const [connecting, setConnecting] = useState(false);

  // Codex / Vault
  const [codexUrl, setCodexUrl] = useState<string | null>(null);
  const [codexBusy, setCodexBusy] = useState(false);
  const [unlocking, setUnlocking] = useState(false);

  async function loadSetup() {
    if (!kagehaReachable) return;
    setLoading(true);
    try {
      const data = await api<ProviderSetup>("/api/desk/kageha/provider-setup");
      setSetup(data);
      const def = data.roles?.default || data.default_model || "";
      setRoleDefault(def);
      setRolePlanner(data.roles?.planner || "");
      setRoleWorker(data.roles?.worker || "");
    } catch (err: any) {
      onError(err.message);
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    loadSetup();
  }, [kagehaReachable]);

  const readyModels = (setup?.models || []).filter((m) => m.ready);

  async function unlockVault() {
    setUnlocking(true);
    onError("");
    try {
      await api("/api/desk/kageha/provider-setup/unlock", { method: "POST", body: JSON.stringify({}) });
      onNotice("Kageha credential vault unlocked.");
      await loadSetup();
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setUnlocking(false);
    }
  }

  async function saveProviderKey(e: React.FormEvent) {
    e.preventDefault();
    if (!apiKey.trim()) return;
    setSavingKey(true);
    onError("");
    try {
      const canVerify = verifyKey && (provider === "openai" || provider === "anthropic");
      const res = await api<any>("/api/desk/kageha/provider-setup/key", {
        method: "POST",
        body: JSON.stringify({
          provider,
          api_key: apiKey.trim(),
          verify: canVerify,
        }),
      });
      setApiKey("");
      const count = Array.isArray(res.model_ids) ? ` (${res.model_ids.length} models verified)` : "";
      onNotice(`Saved ${provider} API key into Kageha's vault${count}.`);
      await loadSetup();
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setSavingKey(false);
    }
  }

  async function saveRoles(e: React.FormEvent) {
    e.preventDefault();
    setSavingRoles(true);
    onError("");
    try {
      await api("/api/desk/kageha/provider-setup/roles", {
        method: "POST",
        body: JSON.stringify({
          default: roleDefault,
          planner: rolePlanner,
          worker: roleWorker,
        }),
      });
      onNotice("Saved default and role models. Applies to new runs.");
      await loadSetup();
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setSavingRoles(false);
    }
  }

  async function testSelectedModel() {
    setTestingModel(true);
    onError("");
    try {
      const res = await api<any>("/api/desk/kageha/provider-setup/test", {
        method: "POST",
        body: JSON.stringify({ model_id: roleDefault, make_default: Boolean(roleDefault) }),
      });
      onNotice(`Live model test passed: ${res.model_id || roleDefault} replied "${res.message || "OK"}".`);
      await loadSetup();
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setTestingModel(false);
    }
  }

  async function discoverModels() {
    if (!customUrl.trim()) return;
    setDiscovering(true);
    onError("");
    try {
      const res = await api<{ models?: Array<{ id: string }> }>("/api/desk/kageha/provider-setup/discover", {
        method: "POST",
        body: JSON.stringify({
          base_url: customUrl.trim(),
          api_key: customKey.trim(),
          protocol: customProtocol,
        }),
      });
      const ids = (res.models || []).map((m) => m.id).slice(0, 40);
      setDiscovered(ids);
      if (ids.length && !customModel) setCustomModel(ids[0]);
      onNotice(ids.length ? `Discovered ${ids.length} model(s).` : "Endpoint reachable, but returned no models.");
    } catch (err: any) {
      onError(err.message);
    } finally {
      setDiscovering(false);
    }
  }

  async function connectCustomModel(e: React.FormEvent) {
    e.preventDefault();
    if (!customProvider.trim() || !customUrl.trim() || !customModel.trim()) return;
    setConnecting(true);
    onError("");
    try {
      const res = await api<any>("/api/desk/kageha/provider-setup/connect", {
        method: "POST",
        body: JSON.stringify({
          provider_name: customProvider.trim(),
          base_url: customUrl.trim(),
          protocol: customProtocol,
          api_key: customKey.trim(),
          model: customModel.trim(),
        }),
      });
      setCustomKey("");
      onNotice(`Connected model ${res.id || `${customProvider}/${customModel}`}.`);
      await loadSetup();
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setConnecting(false);
    }
  }

  async function startCodexLogin() {
    setCodexBusy(true);
    onError("");
    try {
      const res = await api<{ authorization_url?: string }>("/api/desk/kageha/provider-setup/codex/login", {
        method: "POST",
        body: JSON.stringify({}),
      });
      if (res.authorization_url) {
        setCodexUrl(res.authorization_url);
        window.open(res.authorization_url, "_blank", "noopener,noreferrer");
        onNotice("Opened ChatGPT Codex sign-in. Click Refresh Codex once finished.");
      }
    } catch (err: any) {
      onError(err.message);
    } finally {
      setCodexBusy(false);
    }
  }

  async function refreshCodex() {
    setCodexBusy(true);
    onError("");
    try {
      const data = await api<ProviderSetup>("/api/desk/kageha/provider-setup/codex/refresh", {
        method: "POST",
        body: JSON.stringify({}),
      });
      setSetup(data);
      setCodexUrl(null);
      onNotice("Refreshed Codex model inventory.");
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setCodexBusy(false);
    }
  }

  if (!kagehaReachable) {
    return (
      <div className="card">
        <h2>AI Models &amp; Providers</h2>
        <p className="muted">Connect a Kageha engine first so Yori can configure providers and store keys in Kageha's encrypted vault.</p>
      </div>
    );
  }

  const providerReady = (id: string) =>
    Boolean(setup?.connections?.some((c) => c.id === id && c.ready) || readyModels.some((m) => m.provider === id));

  return (
    <>
      {setup?.credentials?.locked && (
        <div className="card" style={{ borderColor: "var(--warn)" }}>
          <div className="between">
            <div>
              <h2 style={{ margin: "0 0 4px" }}>Kageha Vault Locked</h2>
              <p className="muted" style={{ margin: 0 }}>
                Unlock Kageha's keychain to load saved API keys and resume waiting turns.
              </p>
            </div>
            <button className="primary" type="button" onClick={unlockVault} disabled={unlocking}>
              {unlocking ? "Unlocking…" : "Unlock Vault"}
            </button>
          </div>
        </div>
      )}

      <div className="card">
        <div className="between" style={{ marginBottom: 10 }}>
          <h2 style={{ margin: 0 }}>Active AI Models ({readyModels.length} ready)</h2>
          <button type="button" onClick={loadSetup} disabled={loading}>
            {loading ? "Loading…" : "Reload"}
          </button>
        </div>

        {!readyModels.length ? (
          <p className="muted">
            No ready models yet. Add an OpenAI, Anthropic, or Gemini API key below, connect a local Ollama endpoint, or sign in with ChatGPT Codex.
          </p>
        ) : (
          <form onSubmit={saveRoles}>
            <div className="field">
              <label>Default Model (used for all messages unless overridden)</label>
              <select value={roleDefault} onChange={(e) => setRoleDefault(e.target.value)}>
                <option value="">Auto (Kageha default ladder)</option>
                {readyModels.map((m) => (
                  <option key={m.id} value={m.id}>
                    {m.display_name ? `${m.display_name} (${m.id})` : m.id}
                  </option>
                ))}
              </select>
            </div>
            <div className="row" style={{ marginBottom: 12 }}>
              <div style={{ flex: 1, minWidth: 200 }}>
                <label className="muted">Planner Role (optional)</label>
                <select value={rolePlanner} onChange={(e) => setRolePlanner(e.target.value)}>
                  <option value="">Same as default</option>
                  {readyModels.map((m) => (
                    <option key={m.id} value={m.id}>
                      {m.display_name || m.id}
                    </option>
                  ))}
                </select>
              </div>
              <div style={{ flex: 1, minWidth: 200 }}>
                <label className="muted">Worker Role (optional)</label>
                <select value={roleWorker} onChange={(e) => setRoleWorker(e.target.value)}>
                  <option value="">Same as default</option>
                  {readyModels.map((m) => (
                    <option key={m.id} value={m.id}>
                      {m.display_name || m.id}
                    </option>
                  ))}
                </select>
              </div>
            </div>
            <div className="row">
              <button className="primary" type="submit" disabled={savingRoles}>
                {savingRoles ? "Saving…" : "Save Model Roles"}
              </button>
              <button type="button" onClick={testSelectedModel} disabled={testingModel}>
                {testingModel ? "Testing…" : "Test Model Live"}
              </button>
            </div>
          </form>
        )}
      </div>

      <div className="card">
        <h2>Connect Provider API Key</h2>
        <p className="muted" style={{ marginTop: 0 }}>
          Keys are sent straight to Kageha's encrypted credential vault and never stored in Yori.
        </p>
        <div className="row" style={{ marginBottom: 12 }}>
          {(["openai", "anthropic", "gemini"] as const).map((id) => (
            <button
              key={id}
              type="button"
              className={provider === id ? "primary" : ""}
              onClick={() => setProvider(id)}
            >
              {id === "openai" ? "OpenAI" : id === "anthropic" ? "Anthropic" : "Google Gemini"}
              {providerReady(id) ? " ✓" : ""}
            </button>
          ))}
        </div>
        <form onSubmit={saveProviderKey}>
          <div className="field">
            <label>
              {provider === "openai"
                ? "OpenAI API Key (sk-...)"
                : provider === "anthropic"
                ? "Anthropic API Key (sk-ant-...)"
                : "Google Gemini API Key"}
            </label>
            <input
              type="password"
              autoComplete="off"
              value={apiKey}
              onChange={(e) => setApiKey(e.target.value)}
              placeholder={
                provider === "openai"
                  ? "sk-..."
                  : provider === "anthropic"
                  ? "sk-ant-..."
                  : "AIza..."
              }
            />
          </div>
          {(provider === "openai" || provider === "anthropic") && (
            <label className="row muted" style={{ marginBottom: 12, cursor: "pointer" }}>
              <input
                type="checkbox"
                checked={verifyKey}
                onChange={(e) => setVerifyKey(e.target.checked)}
                style={{ width: "auto" }}
              />
              Verify key and auto-select default model if none is set
            </label>
          )}
          <button className="primary" type="submit" disabled={savingKey || !apiKey.trim()}>
            {savingKey ? "Saving…" : `Save ${provider} Key`}
          </button>
        </form>
      </div>

      <div className="card">
        <h2>Custom / Local Endpoint (Ollama, OpenRouter, LM Studio, vLLM)</h2>
        <div className="row" style={{ marginBottom: 12 }}>
          {PRESETS.map((p) => (
            <button
              key={p.provider}
              type="button"
              onClick={() => {
                setCustomProvider(p.provider);
                setCustomUrl(p.baseUrl);
                setCustomProtocol(p.protocol as any);
                setDiscovered([]);
              }}
            >
              {p.label}
            </button>
          ))}
        </div>
        <form onSubmit={connectCustomModel}>
          <div className="row" style={{ marginBottom: 10 }}>
            <div style={{ flex: 1, minWidth: 150 }}>
              <label className="muted">Provider Name</label>
              <input
                value={customProvider}
                onChange={(e) => setCustomProvider(e.target.value)}
                placeholder="ollama"
              />
            </div>
            <div style={{ flex: 1, minWidth: 180 }}>
              <label className="muted">Protocol</label>
              <select value={customProtocol} onChange={(e) => setCustomProtocol(e.target.value as any)}>
                <option value="openai_compat">OpenAI Chat Completions</option>
                <option value="openai_responses">OpenAI Responses API</option>
                <option value="anthropic_compat">Anthropic Messages</option>
              </select>
            </div>
          </div>
          <div className="field">
            <label>Base URL</label>
            <input
              value={customUrl}
              onChange={(e) => setCustomUrl(e.target.value)}
              placeholder="http://127.0.0.1:11434/v1"
            />
          </div>
          <div className="field">
            <label>API Key (leave blank for local Ollama / LM Studio)</label>
            <input
              type="password"
              autoComplete="off"
              value={customKey}
              onChange={(e) => setCustomKey(e.target.value)}
              placeholder="Optional bearer token"
            />
          </div>
          <div className="row" style={{ marginBottom: 10 }}>
            <div style={{ flex: 1, minWidth: 200 }}>
              <label className="muted">Model ID</label>
              <input
                value={customModel}
                onChange={(e) => setCustomModel(e.target.value)}
                placeholder="llama3.3 or anthropic/claude-sonnet-4"
              />
            </div>
            <button type="button" onClick={discoverModels} disabled={discovering} style={{ alignSelf: "flex-end" }}>
              {discovering ? "Discovering…" : "Discover Models"}
            </button>
          </div>
          {discovered.length > 0 && (
            <div className="row" style={{ marginBottom: 12 }}>
              {discovered.slice(0, 12).map((id) => (
                <button
                  key={id}
                  type="button"
                  className={customModel === id ? "primary" : ""}
                  onClick={() => setCustomModel(id)}
                  style={{ fontSize: 12, padding: "5px 10px" }}
                >
                  {id}
                </button>
              ))}
            </div>
          )}
          <button
            className="primary"
            type="submit"
            disabled={connecting || !customProvider.trim() || !customUrl.trim() || !customModel.trim()}
          >
            {connecting ? "Connecting…" : "Connect Endpoint & Model"}
          </button>
        </form>
      </div>

      <div className="card">
        <div className="between">
          <div>
            <h2 style={{ margin: "0 0 4px" }}>ChatGPT Codex Sign-In</h2>
            <p className="muted" style={{ margin: 0 }}>
              {providerReady("openai-codex-app")
                ? "Codex subscription models are connected in Kageha."
                : "Use your ChatGPT / Codex subscription on the Kageha host without a separate API key."}
            </p>
          </div>
          <div className="row">
            <button type="button" onClick={startCodexLogin} disabled={codexBusy}>
              {codexBusy ? "Working…" : "Sign In"}
            </button>
            <button type="button" onClick={refreshCodex} disabled={codexBusy}>
              Refresh
            </button>
          </div>
        </div>
        {codexUrl && (
          <p className="muted" style={{ marginTop: 10, marginBottom: 0 }}>
            Sign-in link:{" "}
            <a href={codexUrl} target="_blank" rel="noreferrer">
              Open ChatGPT Codex Authorization
            </a>
          </p>
        )}
      </div>
    </>
  );
}
