import React, { useEffect, useState } from "react";
import { api } from "./api";

interface ProviderSetup {
  credentials?: { locked?: boolean };
  connections?: Array<{ id: string; ready?: boolean }>;
  models?: Array<{ id: string; display_name?: string; provider?: string; ready?: boolean }>;
  default_model?: string;
  roles?: { default?: string; planner?: string; worker?: string };
}

interface Props {
  kagehaReachable: boolean;
  onUpdated: () => Promise<void> | void;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

const PROVIDERS = {
  openai: { label: "OpenAI", placeholder: "sk-...", verify: true },
  anthropic: { label: "Anthropic", placeholder: "sk-ant-...", verify: true },
  gemini: { label: "Google Gemini", placeholder: "AIza...", verify: false },
} as const;
type BuiltinProvider = keyof typeof PROVIDERS;

const PRESETS = [
  { label: "Ollama (local)", provider: "ollama", url: "http://127.0.0.1:11434/v1", protocol: "openai_compat" },
  { label: "OpenRouter", provider: "openrouter", url: "https://openrouter.ai/api/v1", protocol: "openai_compat" },
  { label: "LM Studio", provider: "lmstudio", url: "http://127.0.0.1:1234/v1", protocol: "openai_compat" },
] as const;

const post = <T = any>(subpath: string, body: unknown = {}) =>
  api<T>(`/api/desk/kageha/provider-setup/${subpath}`, { method: "POST", body: JSON.stringify(body) });

export function ModelsPanel({ kagehaReachable, onUpdated, onNotice, onError }: Props) {
  const [setup, setSetup] = useState<ProviderSetup | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [roles, setRoles] = useState({ default: "", planner: "", worker: "" });
  const [provider, setProvider] = useState<BuiltinProvider>("openai");
  const [apiKey, setApiKey] = useState("");
  const [verifyKey, setVerifyKey] = useState(true);
  const [custom, setCustom] = useState({
    provider: "ollama",
    url: "http://127.0.0.1:11434/v1",
    protocol: "openai_compat",
    key: "",
    model: "",
  });
  const [discovered, setDiscovered] = useState<string[]>([]);
  const [codexUrl, setCodexUrl] = useState<string | null>(null);

  async function run(tag: string, fn: () => Promise<void>) {
    setBusy(tag);
    onError("");
    try {
      await fn();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function loadSetup() {
    if (!kagehaReachable) return;
    await run("load", async () => {
      const data = await api<ProviderSetup>("/api/desk/kageha/provider-setup");
      setSetup(data);
      setRoles({
        default: data.roles?.default || data.default_model || "",
        planner: data.roles?.planner || "",
        worker: data.roles?.worker || "",
      });
    });
  }

  useEffect(() => {
    loadSetup();
  }, [kagehaReachable]);

  if (!kagehaReachable) {
    return (
      <div className="card">
        <h2>AI Models &amp; Providers</h2>
        <p className="muted">Connect a Kageha engine first so Yori can store keys in Kageha's encrypted vault.</p>
      </div>
    );
  }

  const readyModels = (setup?.models || []).filter((m) => m.ready);
  const isReady = (id: string) =>
    Boolean(setup?.connections?.some((c) => c.id === id && c.ready) || readyModels.some((m) => m.provider === id));
  const refresh = async () => {
    await loadSetup();
    await onUpdated();
  };

  return (
    <>
      {setup?.credentials?.locked && (
        <div className="card between" style={{ borderColor: "var(--warn)" }}>
          <div>
            <h2 style={{ margin: "0 0 4px" }}>Kageha Vault Locked</h2>
            <p className="muted" style={{ margin: 0 }}>Unlock Kageha's keychain to load saved API keys.</p>
          </div>
          <button
            className="primary"
            type="button"
            disabled={busy !== null}
            onClick={() =>
              run("unlock", async () => {
                await post("unlock");
                onNotice("Kageha credential vault unlocked.");
                await refresh();
              })
            }
          >
            {busy === "unlock" ? "Unlocking…" : "Unlock Vault"}
          </button>
        </div>
      )}

      <div className="card">
        <div className="between" style={{ marginBottom: 10 }}>
          <h2 style={{ margin: 0 }}>Active AI Models ({readyModels.length} ready)</h2>
          <button type="button" onClick={loadSetup} disabled={busy !== null}>
            {busy === "load" ? "Loading…" : "Reload"}
          </button>
        </div>
        {!readyModels.length ? (
          <p className="muted">No ready models yet. Add an API key, local Ollama endpoint, or ChatGPT Codex below.</p>
        ) : (
          <form
            onSubmit={(e) => {
              e.preventDefault();
              run("roles", async () => {
                await post("roles", roles);
                onNotice("Saved model roles. Applies to new runs.");
                await refresh();
              });
            }}
          >
            <div className="field">
              <label>Default Model</label>
              <select value={roles.default} onChange={(e) => setRoles({ ...roles, default: e.target.value })}>
                <option value="">Auto (Kageha default ladder)</option>
                {readyModels.map((m) => (
                  <option key={m.id} value={m.id}>
                    {m.display_name ? `${m.display_name} (${m.id})` : m.id}
                  </option>
                ))}
              </select>
            </div>
            <div className="row" style={{ marginBottom: 12 }}>
              {(["planner", "worker"] as const).map((role) => (
                <div key={role} style={{ flex: 1, minWidth: 180 }}>
                  <label className="muted">{role[0].toUpperCase() + role.slice(1)} Role (optional)</label>
                  <select value={roles[role]} onChange={(e) => setRoles({ ...roles, [role]: e.target.value })}>
                    <option value="">Same as default</option>
                    {readyModels.map((m) => (
                      <option key={m.id} value={m.id}>{m.display_name || m.id}</option>
                    ))}
                  </select>
                </div>
              ))}
            </div>
            <div className="row">
              <button className="primary" type="submit" disabled={busy !== null}>
                {busy === "roles" ? "Saving…" : "Save Roles"}
              </button>
              <button
                type="button"
                disabled={busy !== null}
                onClick={() =>
                  run("test", async () => {
                    const res = await post("test", { model_id: roles.default, make_default: Boolean(roles.default) });
                    onNotice(`Model test OK: ${res.model_id || roles.default} replied "${res.message || "OK"}".`);
                    await refresh();
                  })
                }
              >
                {busy === "test" ? "Testing…" : "Test Model Live"}
              </button>
            </div>
          </form>
        )}
      </div>

      <div className="card">
        <h2>Connect Provider API Key</h2>
        <p className="muted" style={{ marginTop: 0 }}>Saved directly into Kageha's encrypted vault — never stored in Yori.</p>
        <div className="row" style={{ marginBottom: 12 }}>
          {(Object.keys(PROVIDERS) as BuiltinProvider[]).map((id) => (
            <button key={id} type="button" className={provider === id ? "primary" : ""} onClick={() => setProvider(id)}>
              {PROVIDERS[id].label}{isReady(id) ? " ✓" : ""}
            </button>
          ))}
        </div>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            if (!apiKey.trim()) return;
            run("key", async () => {
              const res = await post("key", {
                provider,
                api_key: apiKey.trim(),
                verify: verifyKey && PROVIDERS[provider].verify,
              });
              setApiKey("");
              const extra = Array.isArray(res.model_ids) ? ` (${res.model_ids.length} models verified)` : "";
              onNotice(`Saved ${PROVIDERS[provider].label} key into Kageha's vault${extra}.`);
              await refresh();
            });
          }}
        >
          <div className="field">
            <label>{PROVIDERS[provider].label} API Key</label>
            <input
              type="password"
              autoComplete="off"
              value={apiKey}
              onChange={(e) => setApiKey(e.target.value)}
              placeholder={PROVIDERS[provider].placeholder}
            />
          </div>
          {PROVIDERS[provider].verify && (
            <label className="row muted" style={{ marginBottom: 12, cursor: "pointer" }}>
              <input type="checkbox" checked={verifyKey} onChange={(e) => setVerifyKey(e.target.checked)} style={{ width: "auto" }} />
              Verify key and auto-select default model
            </label>
          )}
          <button className="primary" type="submit" disabled={busy !== null || !apiKey.trim()}>
            {busy === "key" ? "Saving…" : `Save ${PROVIDERS[provider].label} Key`}
          </button>
        </form>
      </div>

      <div className="card">
        <h2>Custom / Local Endpoint (Ollama, OpenRouter, LM Studio)</h2>
        <div className="row" style={{ marginBottom: 12 }}>
          {PRESETS.map((p) => (
            <button
              key={p.provider}
              type="button"
              onClick={() => {
                setCustom({ ...custom, provider: p.provider, url: p.url, protocol: p.protocol });
                setDiscovered([]);
              }}
            >
              {p.label}
            </button>
          ))}
        </div>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            if (!custom.provider.trim() || !custom.url.trim() || !custom.model.trim()) return;
            run("connect", async () => {
              const res = await post("connect", {
                provider_name: custom.provider.trim(),
                base_url: custom.url.trim(),
                protocol: custom.protocol,
                api_key: custom.key.trim(),
                model: custom.model.trim(),
              });
              setCustom({ ...custom, key: "" });
              onNotice(`Connected ${res.id || `${custom.provider}/${custom.model}`}.`);
              await refresh();
            });
          }}
        >
          <div className="row" style={{ marginBottom: 10 }}>
            <div style={{ flex: 1, minWidth: 140 }}>
              <label className="muted">Provider Name</label>
              <input value={custom.provider} onChange={(e) => setCustom({ ...custom, provider: e.target.value })} placeholder="ollama" />
            </div>
            <div style={{ flex: 1, minWidth: 170 }}>
              <label className="muted">Protocol</label>
              <select value={custom.protocol} onChange={(e) => setCustom({ ...custom, protocol: e.target.value })}>
                <option value="openai_compat">OpenAI Chat Completions</option>
                <option value="openai_responses">OpenAI Responses API</option>
                <option value="anthropic_compat">Anthropic Messages</option>
              </select>
            </div>
          </div>
          <div className="field">
            <label>Base URL</label>
            <input value={custom.url} onChange={(e) => setCustom({ ...custom, url: e.target.value })} placeholder="http://127.0.0.1:11434/v1" />
          </div>
          <div className="field">
            <label>API Key (leave blank for local Ollama / LM Studio)</label>
            <input type="password" autoComplete="off" value={custom.key} onChange={(e) => setCustom({ ...custom, key: e.target.value })} placeholder="Optional" />
          </div>
          <div className="row" style={{ marginBottom: 10 }}>
            <div style={{ flex: 1, minWidth: 190 }}>
              <label className="muted">Model ID</label>
              <input value={custom.model} onChange={(e) => setCustom({ ...custom, model: e.target.value })} placeholder="llama3.3 or anthropic/claude-sonnet-4" />
            </div>
            <button
              type="button"
              disabled={busy !== null || !custom.url.trim()}
              style={{ alignSelf: "flex-end" }}
              onClick={() =>
                run("discover", async () => {
                  const res = await post<{ models?: Array<{ id: string }> }>("discover", {
                    base_url: custom.url.trim(),
                    api_key: custom.key.trim(),
                    protocol: custom.protocol,
                  });
                  const ids = (res.models || []).map((m) => m.id).slice(0, 24);
                  setDiscovered(ids);
                  if (ids.length && !custom.model) setCustom({ ...custom, model: ids[0] });
                  onNotice(ids.length ? `Discovered ${ids.length} model(s).` : "Endpoint returned no models.");
                })
              }
            >
              {busy === "discover" ? "Discovering…" : "Discover"}
            </button>
          </div>
          {discovered.length > 0 && (
            <div className="row" style={{ marginBottom: 12 }}>
              {discovered.slice(0, 12).map((id) => (
                <button
                  key={id}
                  type="button"
                  className={custom.model === id ? "primary" : ""}
                  onClick={() => setCustom({ ...custom, model: id })}
                  style={{ fontSize: 12, padding: "5px 10px" }}
                >
                  {id}
                </button>
              ))}
            </div>
          )}
          <button className="primary" type="submit" disabled={busy !== null || !custom.provider.trim() || !custom.url.trim() || !custom.model.trim()}>
            {busy === "connect" ? "Connecting…" : "Connect Endpoint & Model"}
          </button>
        </form>
      </div>

      <div className="card">
        <div className="between">
          <div>
            <h2 style={{ margin: "0 0 4px" }}>ChatGPT Codex Sign-In</h2>
            <p className="muted" style={{ margin: 0 }}>
              {isReady("openai-codex-app") ? "Codex subscription models are connected." : "Use a ChatGPT / Codex subscription on the Kageha host."}
            </p>
          </div>
          <div className="row">
            <button
              type="button"
              disabled={busy !== null}
              onClick={() =>
                run("codex", async () => {
                  const res = await post<{ authorization_url?: string }>("codex/login");
                  if (res.authorization_url) {
                    setCodexUrl(res.authorization_url);
                    window.open(res.authorization_url, "_blank", "noopener,noreferrer");
                    onNotice("Opened ChatGPT Codex sign-in. Click Refresh once finished.");
                  }
                })
              }
            >
              {busy === "codex" ? "Working…" : "Sign In"}
            </button>
            <button
              type="button"
              disabled={busy !== null}
              onClick={() =>
                run("codex", async () => {
                  setSetup(await post<ProviderSetup>("codex/refresh"));
                  setCodexUrl(null);
                  onNotice("Refreshed Codex models.");
                  await onUpdated();
                })
              }
            >
              Refresh
            </button>
          </div>
        </div>
        {codexUrl && (
          <p className="muted" style={{ margin: "10px 0 0" }}>
            <a href={codexUrl} target="_blank" rel="noreferrer">Open ChatGPT Codex Authorization</a>
          </p>
        )}
      </div>
    </>
  );
}
