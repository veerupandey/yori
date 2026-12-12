import React, { useEffect, useState } from "react";
import { api } from "./api";

interface ProviderSetup {
  credentials?: { locked?: boolean };
  connections?: Array<{ id: string; ready?: boolean }>;
  models?: Array<{ id: string; display_name?: string; provider?: string; ready?: boolean }>;
  default_model?: string;
  roles?: { default?: string; planner?: string; worker?: string };
  search?: {
    configured?: string;
    label?: string;
    options?: Array<{ id: string; label: string; ready?: boolean }>;
  };
  gemini_images?: { ready?: boolean; configured?: boolean };
}

interface ReadyModelInfo {
  id: string;
  display_name?: string;
  provider?: string;
  capabilities?: string[];
}

interface Props {
  kagehaReachable: boolean;
  autonomy?: "full" | "auto_review" | "ask";
  channelModels?: string[];
  mediaProviders?: Record<string, any>;
  readyModelInfos?: ReadyModelInfo[];
  onUpdated: () => Promise<void> | void;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

function formatModelLabel(m: { id: string; display_name?: string }): string {
  if (m.display_name && m.display_name.trim()) {
    return `${m.display_name} (${m.id})`;
  }
  const pretty = m.id
    .split(/[-_/]/)
    .filter(Boolean)
    .map((part) => (part.toLowerCase() === "gpt" ? "GPT" : part[0].toUpperCase() + part.slice(1)))
    .join(" ");
  return pretty !== m.id ? `${pretty} (${m.id})` : m.id;
}

const AUTONOMY_MODES = [
  {
    id: "full" as const,
    label: "Full Autonomy (Recommended)",
    desc: "Executes tools, writes files, renders slides/images/videos, and finishes multi-step work end-to-end without pausing for routine confirmations.",
  },
  {
    id: "auto_review" as const,
    label: "Auto-Review",
    desc: "Runs local workspace tools automatically, and asks before high-impact external actions.",
  },
  {
    id: "ask" as const,
    label: "Ask Before Actions",
    desc: "Requests your approval before executing tools or modifying files.",
  },
];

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

export function ModelsPanel({
  kagehaReachable,
  autonomy = "full",
  channelModels = [],
  mediaProviders = {},
  readyModelInfos = [],
  onUpdated,
  onNotice,
  onError,
}: Props) {
  const [setup, setSetup] = useState<ProviderSetup | null>(null);
  const [vaultLocked, setVaultLocked] = useState(false);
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
  const [searchBackend, setSearchBackend] = useState("auto");
  const [geminiImgKey, setGeminiImgKey] = useState("");
  const [skills, setSkills] = useState<Array<{ name?: string; id?: string }>>([]);

  function applySetup(data: ProviderSetup) {
    setSetup(data);
    const def = data.roles?.default || data.default_model || "";
    const planner = data.roles?.planner && data.roles.planner !== def ? data.roles.planner : "";
    const worker = data.roles?.worker && data.roles.worker !== def ? data.roles.worker : "";
    setRoles({ default: def, planner, worker });
    if (data.search?.configured) setSearchBackend(data.search.configured);
  }

  async function run(tag: string, fn: () => Promise<void>, keepNotice = false) {
    setBusy(tag);
    onError("");
    if (!keepNotice) onNotice("");
    try {
      await fn();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function loadSetup(keepNotice = false) {
    if (!kagehaReachable) return;
    await run(
      "load",
      async () => {
        const [setupRes, sk] = await Promise.all([
          api<ProviderSetup>("/api/desk/kageha/provider-setup")
            .then((data) => ({ ok: true as const, data }))
            .catch((err: any) => ({ ok: false as const, error: err })),
          api<any>("/api/desk/kageha/extensions/skills").catch(() => null),
        ]);
        if (setupRes.ok) {
          setVaultLocked(Boolean(setupRes.data?.credentials?.locked));
          applySetup(setupRes.data);
        } else {
          const msg = String(setupRes.error?.message || "");
          if (/locked|keychain|-25293/i.test(msg)) {
            setVaultLocked(true);
            onError(msg);
          } else {
            throw setupRes.error;
          }
        }
        const list = Array.isArray(sk) ? sk : sk?.skills || sk?.items || [];
        setSkills(list);
      },
      keepNotice
    );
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
  const mpProviders = mediaProviders?.providers || mediaProviders || {};
  const hasReadyMedia = (kind: "image" | "video") => {
    const entry = mpProviders?.[kind];
    if (Array.isArray(entry)) return entry.some((p: any) => Boolean(p?.ready));
    return Boolean(entry?.ready);
  };
  const imageGenReady = Boolean(
    hasReadyMedia("image") ||
      mediaProviders?.gemini_images?.ready ||
      setup?.gemini_images?.ready ||
      setup?.gemini_images?.configured ||
      isReady("openai")
  );
  const videoGenReady = Boolean(
    hasReadyMedia("video") ||
      mediaProviders?.gemini_images?.ready ||
      setup?.gemini_images?.ready ||
      setup?.gemini_images?.configured
  );
  const visionReady = Boolean(
    readyModelInfos.some((m) => Array.isArray(m.capabilities) && m.capabilities.includes("vision")) ||
      isReady("gemini") ||
      isReady("openai") ||
      isReady("anthropic")
  );
  const refresh = async () => {
    await loadSetup(true);
    await onUpdated();
  };

  return (
    <>
      <div className="card">
        <div className="between" style={{ marginBottom: 8 }}>
          <h2 style={{ margin: 0 }}>Agent Autonomy</h2>
          <span className={`badge ${autonomy === "full" ? "working" : "waiting"}`}>
            {autonomy === "full" ? "Full Autonomy" : autonomy === "auto_review" ? "Auto-Review" : "Ask"}
          </span>
        </div>
        <p className="muted" style={{ marginTop: 0, marginBottom: 10 }}>
          Controls how independently your assistant executes tools, writes workspace deliverables, and finishes complex tasks.
        </p>
        <div className="row" style={{ marginBottom: 8 }}>
          {AUTONOMY_MODES.map((m) => (
            <button
              key={m.id}
              type="button"
              className={autonomy === m.id ? "primary" : ""}
              disabled={busy !== null}
              onClick={() =>
                run("autonomy", async () => {
                  await api("/api/desk/settings", {
                    method: "PUT",
                    body: JSON.stringify({ autonomy: m.id }),
                  });
                  onNotice(`Agent autonomy set to ${m.label}.`);
                  await onUpdated();
                })
              }
            >
              {m.label}
            </button>
          ))}
        </div>
        <p className="muted" style={{ margin: 0 }}>
          {AUTONOMY_MODES.find((m) => m.id === autonomy)?.desc}
        </p>
      </div>

      {(vaultLocked || setup?.credentials?.locked) && (
        <div className="card between" style={{ borderColor: "var(--warn)" }}>
          <div>
            <h2 style={{ margin: "0 0 4px" }}>Kageha Vault Locked</h2>
            <p className="muted" style={{ margin: 0 }}>Unlock Kageha's macOS Keychain to load saved models &amp; API keys.</p>
          </div>
          <button
            className="primary"
            type="button"
            disabled={busy !== null}
            onClick={() =>
              run("unlock", async () => {
                await post("unlock");
                setVaultLocked(false);
                onNotice("Kageha credential vault unlocked.");
                await refresh();
              })
            }
          >
            {busy === "unlock" ? "Unlocking…" : "Unlock Vault"}
          </button>
        </div>
      )}

      {channelModels.length > 0 && (
        <div className="card" style={{ borderColor: "var(--warn)" }}>
          <strong>Channel Model Override Active</strong>
          <p className="muted" style={{ margin: "6px 0 0" }}>
            <code>YORI_CHANNEL_MODELS={channelModels.join(",")}</code> is set in your environment /{" "}
            <code>.env</code> and overrides the Default Model below for channel turns. Remove it from{" "}
            <code>~/.yori/.env</code> and restart Yori to manage models solely from Owner Desk.
          </p>
        </div>
      )}

      <div className="card">
        <div className="between" style={{ marginBottom: 10 }}>
          <h2 style={{ margin: 0 }}>Active AI Models ({readyModels.length} ready)</h2>
          <button type="button" onClick={() => loadSetup(false)} disabled={busy !== null}>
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
                await post("roles", {
                  default: roles.default,
                  planner: roles.planner,
                  worker: roles.worker,
                });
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
                    {formatModelLabel(m)}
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
                      <option key={m.id} value={m.id}>{formatModelLabel(m)}</option>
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
                    const targetModel = roles.default || readyModels[0]?.id || "";
                    const res = await post("test", { model_id: targetModel, make_default: Boolean(targetModel) });
                    if (targetModel && !roles.planner && !roles.worker) {
                      await post("roles", { default: targetModel, planner: "", worker: "" }).catch(() => {});
                    }
                    onNotice(`Model test OK: ${res.model_id || targetModel} replied "${res.message || "OK"}".`);
                    await refresh();
                  })
                }
              >
                {busy === "test" ? "Testing…" : "Test Model Live"}
              </button>
            </div>
            <div className="cap-strip">
              <span className={`cap-pill ${imageGenReady ? "ok" : "warn"}`}>
                Images: {imageGenReady ? "Ready" : "Needs Gemini / OpenAI key"}
              </span>
              <span className={`cap-pill ${videoGenReady ? "ok" : "warn"}`}>
                Video: {videoGenReady ? "Ready" : "Needs Gemini key"}
              </span>
              <span className={`cap-pill ${visionReady ? "ok" : "warn"}`}>
                Visual Check: {visionReady ? "Ready" : "Add Gemini / OpenAI key"}
              </span>
            </div>
            {!visionReady && isReady("openai-codex-app") && (
              <p className="muted" style={{ margin: "8px 0 0" }}>
                Tip: Codex models don't include built-in image/video generation or vision. Add a Google Gemini API key below once to unlock Images, Video, and Visual Inspection alongside Codex.
              </p>
            )}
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
              const trimmedKey = apiKey.trim();
              const res = await post("key", {
                provider,
                api_key: trimmedKey,
                verify: verifyKey && PROVIDERS[provider].verify,
              });
              setApiKey("");
              const extra = Array.isArray(res.model_ids) ? ` (${res.model_ids.length} models verified)` : "";
              let autoSelected = "";
              if (provider === "gemini") {
                const imgRes = await post("gemini-images", { api_key: trimmedKey }).catch(() => null);
                if (imgRes) {
                  autoSelected += " Image & video generation enabled.";
                }
                if (!roles.default) {
                  const fresh = await api<ProviderSetup>("/api/desk/kageha/provider-setup").catch(() => null);
                  const freshReady = (fresh?.models || []).filter((m) => m.ready && m.provider === "gemini");
                  const preferred =
                    freshReady.find((m) => m.id === "gemini-hydrogen") ||
                    freshReady.find((m) => m.id === "gemini-flash") ||
                    freshReady[0];
                  if (preferred?.id) {
                    await post("roles", { default: preferred.id, planner: "", worker: "" }).catch(() => {});
                    autoSelected += ` Default set to ${preferred.display_name || preferred.id}.`;
                  }
                }
              }
              onNotice(`Saved ${PROVIDERS[provider].label} key into Kageha's vault${extra}.${autoSelected}`);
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
                  } else {
                    onNotice("Codex sign-in started on the Kageha host. Click Refresh once complete.");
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
                  applySetup(await post<ProviderSetup>("codex/refresh"));
                  setCodexUrl(null);
                  onNotice("Refreshed Codex models.");
                  await onUpdated();
                })
              }
            >
              Refresh
            </button>
            {codexUrl && (
              <button
                type="button"
                disabled={busy !== null}
                onClick={() =>
                  run("codex", async () => {
                    await api("/api/desk/kageha/provider-setup/codex/login", { method: "DELETE" });
                    setCodexUrl(null);
                    onNotice("Cancelled Codex sign-in.");
                  })
                }
              >
                Cancel
              </button>
            )}
          </div>
        </div>
        {codexUrl && (
          <p className="muted" style={{ margin: "10px 0 0" }}>
            <a href={codexUrl} target="_blank" rel="noreferrer">Open ChatGPT Codex Authorization</a>
          </p>
        )}
      </div>

      <div className="card">
        <h2>Web Search, Image Generation &amp; Skills</h2>
        {setup?.search?.options && (
          <form
            className="row"
            style={{ marginBottom: 12 }}
            onSubmit={(e) => {
              e.preventDefault();
              run("search", async () => {
                await post("search", { backend: searchBackend });
                onNotice(`Web search backend saved (${searchBackend}).`);
                await loadSetup(true);
              });
            }}
          >
            <select style={{ flex: 1 }} value={searchBackend} onChange={(e) => setSearchBackend(e.target.value)}>
              {setup.search.options.map((o) => (
                <option key={o.id} value={o.id}>
                  {o.label}{o.ready ? " ✓" : ""}
                </option>
              ))}
            </select>
            <button type="submit" disabled={busy !== null}>Save Search</button>
          </form>
        )}
        <form
          className="row"
          style={{ marginBottom: 12 }}
          onSubmit={(e) => {
            e.preventDefault();
            if (!geminiImgKey.trim()) return;
            run("gemini-img", async () => {
              await post("gemini-images", { api_key: geminiImgKey.trim() });
              setGeminiImgKey("");
              onNotice("Saved Gemini Image Generation key in Kageha.");
              await loadSetup(true);
            });
          }}
        >
          <input
            style={{ flex: 1 }}
            type="password"
            autoComplete="off"
            value={geminiImgKey}
            onChange={(e) => setGeminiImgKey(e.target.value)}
            placeholder={
              setup?.gemini_images?.ready || setup?.gemini_images?.configured
                ? "Gemini Image & Video key connected ✓ (auto-synced with Gemini above)"
                : "Gemini Image & Video key (optional — auto-synced when saving Gemini above)"
            }
          />
          <button type="submit" disabled={busy !== null || !geminiImgKey.trim()}>Save Image Key</button>
        </form>
        {skills.length > 0 && (
          <div className="muted">
            <strong>Kageha Skills ({skills.length}):</strong>{" "}
            {skills.map((s) => s.name || s.id).filter(Boolean).slice(0, 12).join(", ")}
          </div>
        )}
      </div>
    </>
  );
}
