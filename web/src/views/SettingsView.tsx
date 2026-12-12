import React, { useEffect, useState } from "react";
import {
  Check,
  Cpu,
  KeyRound,
  Lock,
  Moon,
  RefreshCw,
  Server,
  Shield,
  Sliders,
  Sparkles,
  Zap,
} from "lucide-react";
import { api, Overview } from "../api";

export type SettingsSubTab = "preferences" | "models" | "runtime";

interface ProviderSetup {
  credentials?: { locked?: boolean };
  connections?: Array<{ id: string; ready?: boolean }>;
  models?: Array<{ id: string; display_name?: string; provider?: string; ready?: boolean }>;
  default_model?: string;
  roles?: { default?: string; planner?: string; worker?: string };
  search?: { configured?: string; label?: string; options?: Array<{ id: string; label: string; ready?: boolean }> };
  gemini_images?: { ready?: boolean; configured?: boolean };
}

interface Props {
  subTab: SettingsSubTab;
  onSubTabChange: (t: SettingsSubTab) => void;
  overview: Overview | null;
  setOverview: React.Dispatch<React.SetStateAction<Overview | null>>;
  dirtySettings: React.MutableRefObject<boolean>;
  mode: "local" | "hub";
  kagehaReachable: boolean;
  kagehaMeta: any;
  integrations: Record<string, any>;
  onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

const AUTONOMY_OPTIONS = [
  {
    id: "full" as const,
    title: "Full Autonomy",
    badge: "Recommended",
    desc: "Works freely across tools, files, and deliverables; only pauses at real external boundaries.",
    icon: <Zap size={16} />,
  },
  {
    id: "auto_review" as const,
    title: "Routine Review",
    badge: null,
    desc: "Runs local workspace work automatically, and asks before sensitive external actions.",
    icon: <Shield size={16} />,
  },
  {
    id: "ask" as const,
    title: "Ask First",
    badge: null,
    desc: "Requests confirmation before executing mutations or external actions.",
    icon: <Lock size={16} />,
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

const postSetup = <T = any>(subpath: string, body: unknown = {}) =>
  api<T>(`/api/desk/kageha/provider-setup/${subpath}`, { method: "POST", body: JSON.stringify(body) });

function formatModelLabel(m: { id: string; display_name?: string }): string {
  if (m.display_name && m.display_name.trim()) return `${m.display_name} (${m.id})`;
  return m.id;
}

function isQuietHour(h: number, start: number, end: number): boolean {
  if (start === end) return false;
  if (start < end) return h >= start && h < end;
  return h >= start || h < end;
}

export function SettingsView({
  subTab,
  onSubTabChange,
  overview,
  setOverview,
  dirtySettings,
  mode,
  kagehaReachable,
  kagehaMeta,
  integrations,
  onUpdated,
  onNotice,
  onError,
}: Props) {
  const [busy, setBusy] = useState<string | null>(null);

  // Runtime override inputs
  const [kagehaUrl, setKagehaUrl] = useState(overview?.tenant.kageha_url || "http://127.0.0.1:8787");
  const [kagehaToken, setKagehaToken] = useState("");

  // Models state
  const [setup, setSetup] = useState<ProviderSetup | null>(null);
  const [vaultLocked, setVaultLocked] = useState(false);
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

  useEffect(() => {
    if (overview?.tenant.kageha_url) setKagehaUrl(overview.tenant.kageha_url);
  }, [overview?.tenant.kageha_url]);

  function applySetup(data: ProviderSetup) {
    setSetup(data);
    const def = data.roles?.default || data.default_model || "";
    const planner = data.roles?.planner && data.roles.planner !== def ? data.roles.planner : "";
    const worker = data.roles?.worker && data.roles.worker !== def ? data.roles.worker : "";
    setRoles({ default: def, planner, worker });
    if (data.search?.configured) setSearchBackend(data.search.configured);
  }

  async function run(tag: string, fn: () => Promise<void>) {
    setBusy(tag);
    try {
      await fn();
    } catch (err: any) {
      onError(err.message || "Request failed");
    } finally {
      setBusy(null);
    }
  }

  async function loadSetup() {
    if (!kagehaReachable) return;
    await run("load_models", async () => {
      try {
        const data = await api<ProviderSetup>("/api/desk/kageha/provider-setup");
        setVaultLocked(Boolean(data?.credentials?.locked));
        applySetup(data);
      } catch (err: any) {
        if (/locked|keychain|-25293/i.test(String(err?.message || ""))) {
          setVaultLocked(true);
        } else {
          throw err;
        }
      }
    });
  }

  useEffect(() => {
    if (subTab === "models" && kagehaReachable) void loadSetup();
  }, [subTab, kagehaReachable]);

  const readyModels = (setup?.models || []).filter((m) => m.ready);
  const isReady = (id: string) =>
    Boolean(setup?.connections?.some((c) => c.id === id && c.ready) || readyModels.some((m) => m.provider === id));

  const channelModels: string[] = integrations?.models?.channel_models || [];
  const mediaProviders = integrations?.models?.media_providers || {};
  const readyModelInfos: any[] = integrations?.models?.ready_models || [];
  const mpProviders = mediaProviders?.providers || mediaProviders || {};
  const hasReadyMedia = (kind: "image" | "video") => {
    const entry = mpProviders?.[kind];
    if (Array.isArray(entry)) return entry.some((p: any) => Boolean(p?.ready));
    return Boolean(entry?.ready);
  };
  const imageGenReady = Boolean(
    hasReadyMedia("image") || mediaProviders?.gemini_images?.ready || setup?.gemini_images?.ready || setup?.gemini_images?.configured || isReady("openai")
  );
  const videoGenReady = Boolean(
    hasReadyMedia("video") || mediaProviders?.gemini_images?.ready || setup?.gemini_images?.ready || setup?.gemini_images?.configured
  );
  const visionReady = Boolean(
    readyModelInfos.some((m) => Array.isArray(m.capabilities) && m.capabilities.includes("vision")) ||
      isReady("gemini") ||
      isReady("openai") ||
      isReady("anthropic")
  );

  async function savePreferences(e: React.FormEvent) {
    e.preventDefault();
    if (!overview) return;
    await run("prefs", async () => {
      await api("/api/desk/settings", {
        method: "PUT",
        body: JSON.stringify({
          timezone: overview.tenant.timezone,
          quiet_start: overview.tenant.quiet_start,
          quiet_end: overview.tenant.quiet_end,
          digest_hour: overview.tenant.digest_hour,
          autonomy: overview.tenant.autonomy || "full",
        }),
      });
      dirtySettings.current = false;
      onNotice("Preferences & quiet hours saved.");
      await onUpdated();
    });
  }

  const autonomy = overview?.tenant.autonomy || "full";
  const qStart = overview?.tenant.quiet_start ?? 22;
  const qEnd = overview?.tenant.quiet_end ?? 7;
  const dHour = overview?.tenant.digest_hour ?? null;

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Settings</h1>
            <p className="view-subtitle">Autonomy boundaries, quiet hours, AI models, and Kageha runtime diagnostics.</p>
          </div>
        </div>

        <div className="segmented" role="tablist" aria-label="Settings sections">
          <button
            type="button"
            role="tab"
            aria-selected={subTab === "preferences"}
            className={subTab === "preferences" ? "active" : ""}
            onClick={() => onSubTabChange("preferences")}
          >
            <Sliders size={14} /> Preferences
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={subTab === "models"}
            className={subTab === "models" ? "active" : ""}
            onClick={() => onSubTabChange("models")}
          >
            <Cpu size={14} /> AI Models
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={subTab === "runtime"}
            className={subTab === "runtime" ? "active" : ""}
            onClick={() => onSubTabChange("runtime")}
          >
            <Server size={14} /> Runtime
          </button>
        </div>

        {subTab === "preferences" && overview && (
          <form onSubmit={savePreferences} className="stack" style={{ gap: 16 }}>
            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <Sparkles size={16} style={{ color: "var(--accent)" }} />
                  Assistant Autonomy
                </h2>
              </div>
              <p className="card-desc">
                Choose how independently Yori works. Real external-world safety gates stay enforced in every mode.
              </p>
              <div className="autonomy-grid">
                {AUTONOMY_OPTIONS.map((opt) => (
                  <button
                    key={opt.id}
                    type="button"
                    className={`autonomy-option ${autonomy === opt.id ? "selected" : ""}`}
                    onClick={() => {
                      dirtySettings.current = true;
                      setOverview((prev) => (prev ? { ...prev, tenant: { ...prev.tenant, autonomy: opt.id } } : prev));
                    }}
                  >
                    <div className="between" style={{ width: "100%" }}>
                      <span className="row" style={{ gap: 7, fontWeight: 650 }}>
                        <span style={{ color: autonomy === opt.id ? "var(--accent)" : "var(--ink-secondary)" }}>{opt.icon}</span>
                        {opt.title}
                      </span>
                      {opt.badge && <span className="pill accent">{opt.badge}</span>}
                    </div>
                    <span className="subtle" style={{ lineHeight: 1.45 }}>{opt.desc}</span>
                  </button>
                ))}
              </div>
            </div>

            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <Moon size={16} style={{ color: "var(--accent)" }} />
                  Quiet Hours &amp; Daily Brief
                </h2>
                <span className="pill tabular">{qStart}:00 – {qEnd}:00</span>
              </div>
              <p className="card-desc">
                Proactive messages hold automatically during quiet hours and deliver once your day begins.
              </p>

              <div className="hours-bar" aria-label="24-hour quiet hours preview">
                {Array.from({ length: 24 }, (_, h) => {
                  const isDigest = dHour !== null && h === dHour;
                  const isQuiet = isQuietHour(h, qStart, qEnd);
                  return (
                    <div
                      key={h}
                      className={`hours-cell ${isDigest ? "digest" : isQuiet ? "quiet" : ""}`}
                      title={`${h}:00 — ${isDigest ? "Daily Brief" : isQuiet ? "Quiet Hours" : "Active"}`}
                    />
                  );
                })}
              </div>
              <div className="hours-legend" style={{ marginBottom: 16 }}>
                <span>12 AM</span>
                <span>6 AM</span>
                <span>12 PM</span>
                <span>6 PM</span>
                <span>11 PM</span>
              </div>

              <div className="grid-2">
                <div className="field" style={{ marginBottom: 0 }}>
                  <label htmlFor="s-tz">Timezone (IANA)</label>
                  <input
                    id="s-tz"
                    value={overview.tenant.timezone}
                    onChange={(e) => {
                      dirtySettings.current = true;
                      setOverview({ ...overview, tenant: { ...overview.tenant, timezone: e.target.value } });
                    }}
                  />
                </div>
                <div className="grid-3">
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="s-qs">Quiet Start</label>
                    <input
                      id="s-qs"
                      type="number"
                      min={0}
                      max={23}
                      value={overview.tenant.quiet_start}
                      onChange={(e) => {
                        dirtySettings.current = true;
                        setOverview({ ...overview, tenant: { ...overview.tenant, quiet_start: Number(e.target.value) } });
                      }}
                    />
                  </div>
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="s-qe">Quiet End</label>
                    <input
                      id="s-qe"
                      type="number"
                      min={0}
                      max={23}
                      value={overview.tenant.quiet_end}
                      onChange={(e) => {
                        dirtySettings.current = true;
                        setOverview({ ...overview, tenant: { ...overview.tenant, quiet_end: Number(e.target.value) } });
                      }}
                    />
                  </div>
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="s-dh">Brief Hour</label>
                    <input
                      id="s-dh"
                      type="number"
                      min={0}
                      max={23}
                      value={overview.tenant.digest_hour ?? ""}
                      placeholder="Off"
                      onChange={(e) => {
                        dirtySettings.current = true;
                        setOverview({
                          ...overview,
                          tenant: {
                            ...overview.tenant,
                            digest_hour: e.target.value === "" ? null : Number(e.target.value),
                          },
                        });
                      }}
                    />
                  </div>
                </div>
              </div>

              <div style={{ marginTop: 16 }}>
                <button type="submit" className="btn primary" disabled={busy !== null}>
                  {busy === "prefs" ? "Saving…" : "Save Preferences"}
                </button>
              </div>
            </div>
          </form>
        )}

        {subTab === "models" && (
          <div className="stack" style={{ gap: 16 }}>
            {!kagehaReachable ? (
              <div className="card">
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime first to configure AI models and encrypted provider keys.</p>
              </div>
            ) : (
              <>
                {(vaultLocked || setup?.credentials?.locked) && (
                  <div className="card between" style={{ borderColor: "var(--warn)", marginBottom: 0 }}>
                    <div>
                      <div className="card-title"><Lock size={16} style={{ color: "var(--warn)" }} /> Kageha Vault Locked</div>
                      <div className="muted">Unlock Kageha's credential vault to load saved models and API keys.</div>
                    </div>
                    <button
                      type="button"
                      className="btn primary"
                      disabled={busy !== null}
                      onClick={() =>
                        run("unlock", async () => {
                          await postSetup("unlock");
                          setVaultLocked(false);
                          onNotice("Credential vault unlocked.");
                          await loadSetup();
                          await onUpdated();
                        })
                      }
                    >
                      Unlock Vault
                    </button>
                  </div>
                )}

                {channelModels.length > 0 && (
                  <div className="banner">
                    <span>
                      <code>YORI_CHANNEL_MODELS={channelModels.join(",")}</code> in <code>.env</code> overrides the default model for channel turns.
                    </span>
                  </div>
                )}

                <div className="card" style={{ marginBottom: 0 }}>
                  <div className="card-header">
                    <div>
                      <h2 className="card-title">
                        <Cpu size={16} style={{ color: "var(--accent)" }} />
                        Active Model &amp; Roles
                      </h2>
                    </div>
                    <div className="row">
                      <span className="pill ok tabular">{readyModels.length} ready</span>
                      <button type="button" className="btn ghost sm" onClick={loadSetup} disabled={busy !== null}>
                        <RefreshCw size={13} className={busy === "load_models" ? "spin" : ""} /> Reload
                      </button>
                    </div>
                  </div>

                  {!readyModels.length ? (
                    <p className="muted" style={{ margin: 0 }}>No ready models yet. Connect a provider API key, Codex subscription, or local endpoint below.</p>
                  ) : (
                    <form
                      onSubmit={(e) => {
                        e.preventDefault();
                        void run("roles", async () => {
                          await postSetup("roles", roles);
                          onNotice("Saved model roles.");
                          await loadSetup();
                          await onUpdated();
                        });
                      }}
                    >
                      <div className="field">
                        <label>Default Model</label>
                        <select value={roles.default} onChange={(e) => setRoles({ ...roles, default: e.target.value })}>
                          <option value="">Auto (Kageha default ladder)</option>
                          {readyModels.map((m) => (
                            <option key={m.id} value={m.id}>{formatModelLabel(m)}</option>
                          ))}
                        </select>
                      </div>
                      <div className="grid-2" style={{ marginBottom: 14 }}>
                        <div className="field" style={{ marginBottom: 0 }}>
                          <label>Planner Role (optional)</label>
                          <select value={roles.planner} onChange={(e) => setRoles({ ...roles, planner: e.target.value })}>
                            <option value="">Same as default</option>
                            {readyModels.map((m) => (
                              <option key={m.id} value={m.id}>{formatModelLabel(m)}</option>
                            ))}
                          </select>
                        </div>
                        <div className="field" style={{ marginBottom: 0 }}>
                          <label>Worker Role (optional)</label>
                          <select value={roles.worker} onChange={(e) => setRoles({ ...roles, worker: e.target.value })}>
                            <option value="">Same as default</option>
                            {readyModels.map((m) => (
                              <option key={m.id} value={m.id}>{formatModelLabel(m)}</option>
                            ))}
                          </select>
                        </div>
                      </div>
                      <div className="between">
                        <div className="row">
                          <button type="submit" className="btn primary" disabled={busy !== null}>
                            {busy === "roles" ? "Saving…" : "Save Roles"}
                          </button>
                          <button
                            type="button"
                            className="btn"
                            disabled={busy !== null}
                            onClick={() =>
                              run("test_model", async () => {
                                const targetModel = roles.default || readyModels[0]?.id || "";
                                const res = await postSetup("test", { model_id: targetModel, make_default: Boolean(targetModel) });
                                onNotice(`Model OK: ${res.model_id || targetModel} replied "${res.message || "OK"}".`);
                                await loadSetup();
                                await onUpdated();
                              })
                            }
                          >
                            {busy === "test_model" ? "Testing…" : "Test Live"}
                          </button>
                        </div>
                        <div className="row">
                          <span className={`pill ${imageGenReady ? "ok" : "warn"}`}>Images: {imageGenReady ? "Ready" : "Off"}</span>
                          <span className={`pill ${videoGenReady ? "ok" : "warn"}`}>Video: {videoGenReady ? "Ready" : "Off"}</span>
                          <span className={`pill ${visionReady ? "ok" : "warn"}`}>Vision: {visionReady ? "Ready" : "Off"}</span>
                        </div>
                      </div>
                    </form>
                  )}
                </div>

                <div className="grid-2" style={{ alignItems: "start" }}>
                  <div className="card" style={{ marginBottom: 0 }}>
                    <div className="card-header">
                      <h2 className="card-title"><KeyRound size={16} style={{ color: "var(--accent)" }} /> Provider API Keys</h2>
                    </div>
                    <div className="row" style={{ marginBottom: 12 }}>
                      {(Object.keys(PROVIDERS) as BuiltinProvider[]).map((id) => (
                        <button
                          key={id}
                          type="button"
                          className={`btn sm ${provider === id ? "primary" : ""}`}
                          onClick={() => setProvider(id)}
                        >
                          {PROVIDERS[id].label}
                          {isReady(id) && <Check size={12} />}
                        </button>
                      ))}
                    </div>
                    <form
                      className="stack"
                      onSubmit={(e) => {
                        e.preventDefault();
                        if (!apiKey.trim()) return;
                        void run("save_key", async () => {
                          const trimmed = apiKey.trim();
                          await postSetup("key", {
                            provider,
                            api_key: trimmed,
                            verify: verifyKey && PROVIDERS[provider].verify,
                          });
                          if (provider === "gemini") {
                            await postSetup("gemini-images", { api_key: trimmed }).catch(() => null);
                          }
                          setApiKey("");
                          onNotice(`Saved ${PROVIDERS[provider].label} key in Kageha vault.`);
                          await loadSetup();
                          await onUpdated();
                        });
                      }}
                    >
                      <input
                        type="password"
                        autoComplete="off"
                        value={apiKey}
                        onChange={(e) => setApiKey(e.target.value)}
                        placeholder={PROVIDERS[provider].placeholder}
                      />
                      {PROVIDERS[provider].verify && (
                        <label className="row subtle" style={{ cursor: "pointer" }}>
                          <input type="checkbox" checked={verifyKey} onChange={(e) => setVerifyKey(e.target.checked)} style={{ width: "auto" }} />
                          Verify key and auto-select default model
                        </label>
                      )}
                      <button type="submit" className="btn primary sm" disabled={busy !== null || !apiKey.trim()}>
                        Save {PROVIDERS[provider].label} Key
                      </button>
                    </form>

                    <div className="subcard" style={{ marginTop: 14 }}>
                      <div className="between">
                        <div>
                          <strong style={{ fontSize: 13 }}>ChatGPT Codex Sign-In</strong>
                          <div className="subtle">{isReady("openai-codex-app") ? "Connected" : "Subscription sign-in"}</div>
                        </div>
                        <div className="row">
                          <button
                            type="button"
                            className="btn sm"
                            disabled={busy !== null}
                            onClick={() =>
                              run("codex_in", async () => {
                                const res = await postSetup<{ authorization_url?: string }>("codex/login");
                                if (res.authorization_url) {
                                  setCodexUrl(res.authorization_url);
                                  window.open(res.authorization_url, "_blank", "noopener,noreferrer");
                                }
                                onNotice("Codex sign-in started. Click Refresh once done.");
                              })
                            }
                          >
                            Sign In
                          </button>
                          <button
                            type="button"
                            className="btn sm"
                            disabled={busy !== null}
                            onClick={() =>
                              run("codex_ref", async () => {
                                applySetup(await postSetup<ProviderSetup>("codex/refresh"));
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
                        <div className="subtle" style={{ marginTop: 6 }}>
                          <a href={codexUrl} target="_blank" rel="noreferrer">Open Codex Authorization</a>
                        </div>
                      )}
                    </div>
                  </div>

                  <div className="card" style={{ marginBottom: 0 }}>
                    <div className="card-header">
                      <h2 className="card-title"><Server size={16} style={{ color: "var(--accent)" }} /> Local / Custom Endpoint</h2>
                    </div>
                    <div className="row" style={{ marginBottom: 10 }}>
                      {PRESETS.map((p) => (
                        <button
                          key={p.provider}
                          type="button"
                          className="btn sm"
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
                      className="stack"
                      onSubmit={(e) => {
                        e.preventDefault();
                        if (!custom.provider.trim() || !custom.url.trim() || !custom.model.trim()) return;
                        void run("custom_ep", async () => {
                          await postSetup("connect", {
                            provider_name: custom.provider.trim(),
                            base_url: custom.url.trim(),
                            protocol: custom.protocol,
                            api_key: custom.key.trim(),
                            model: custom.model.trim(),
                          });
                          setCustom({ ...custom, key: "" });
                          onNotice(`Connected ${custom.provider}/${custom.model}.`);
                          await loadSetup();
                          await onUpdated();
                        });
                      }}
                    >
                      <div className="row">
                        <input style={{ flex: 1 }} value={custom.provider} onChange={(e) => setCustom({ ...custom, provider: e.target.value })} placeholder="Provider" />
                        <select style={{ flex: 1 }} value={custom.protocol} onChange={(e) => setCustom({ ...custom, protocol: e.target.value })}>
                          <option value="openai_compat">OpenAI Chat</option>
                          <option value="openai_responses">OpenAI Responses</option>
                          <option value="anthropic_compat">Anthropic Messages</option>
                        </select>
                      </div>
                      <input value={custom.url} onChange={(e) => setCustom({ ...custom, url: e.target.value })} placeholder="http://127.0.0.1:11434/v1" />
                      <input type="password" value={custom.key} onChange={(e) => setCustom({ ...custom, key: e.target.value })} placeholder="API Key (optional for local)" />
                      <div className="row">
                        <input style={{ flex: 1 }} value={custom.model} onChange={(e) => setCustom({ ...custom, model: e.target.value })} placeholder="Model ID" />
                        <button
                          type="button"
                          className="btn sm"
                          disabled={busy !== null || !custom.url.trim()}
                          onClick={() =>
                            run("disc", async () => {
                              const res = await postSetup<{ models?: Array<{ id: string }> }>("discover", {
                                base_url: custom.url.trim(),
                                api_key: custom.key.trim(),
                                protocol: custom.protocol,
                              });
                              const ids = (res.models || []).map((m) => m.id).slice(0, 16);
                              setDiscovered(ids);
                              if (ids.length && !custom.model) setCustom({ ...custom, model: ids[0] });
                              onNotice(ids.length ? `Discovered ${ids.length} model(s).` : "No models returned.");
                            })
                          }
                        >
                          Discover
                        </button>
                      </div>
                      {discovered.length > 0 && (
                        <div className="row">
                          {discovered.slice(0, 8).map((id) => (
                            <button key={id} type="button" className={`btn sm ${custom.model === id ? "primary" : ""}`} onClick={() => setCustom({ ...custom, model: id })}>
                              {id}
                            </button>
                          ))}
                        </div>
                      )}
                      <button type="submit" className="btn primary sm" disabled={busy !== null || !custom.model.trim()}>
                        Connect Endpoint
                      </button>
                    </form>

                    {setup?.search?.options && (
                      <div className="subcard stack" style={{ marginTop: 14 }}>
                        <strong style={{ fontSize: 13 }}>Web Search &amp; Gemini Media</strong>
                        <div className="row">
                          <select style={{ flex: 1 }} value={searchBackend} onChange={(e) => setSearchBackend(e.target.value)}>
                            {setup.search.options.map((o) => (
                              <option key={o.id} value={o.id}>{o.label}{o.ready ? " ✓" : ""}</option>
                            ))}
                          </select>
                          <button
                            type="button"
                            className="btn sm"
                            onClick={() =>
                              run("search_save", async () => {
                                await postSetup("search", { backend: searchBackend });
                                onNotice(`Saved search backend (${searchBackend}).`);
                              })
                            }
                          >
                            Save
                          </button>
                        </div>
                        <div className="row">
                          <input
                            style={{ flex: 1 }}
                            type="password"
                            value={geminiImgKey}
                            onChange={(e) => setGeminiImgKey(e.target.value)}
                            placeholder={setup?.gemini_images?.ready ? "Gemini image key connected" : "Optional Gemini Image/Video key"}
                          />
                          <button
                            type="button"
                            className="btn sm"
                            disabled={!geminiImgKey.trim()}
                            onClick={() =>
                              run("gimg", async () => {
                                await postSetup("gemini-images", { api_key: geminiImgKey.trim() });
                                setGeminiImgKey("");
                                onNotice("Saved Gemini Media key.");
                                await loadSetup();
                              })
                            }
                          >
                            Save
                          </button>
                        </div>
                      </div>
                    )}
                  </div>
                </div>
              </>
            )}
          </div>
        )}

        {subTab === "runtime" && (
          <div className="card" style={{ marginBottom: 0 }}>
            <div className="card-header">
              <h2 className="card-title">
                <Server size={16} style={{ color: "var(--accent)" }} />
                Kageha Runtime &amp; Diagnostics
              </h2>
              <span className={`pill ${kagehaReachable ? "ok" : "danger"}`}>
                {kagehaReachable ? "Connected" : "Unreachable"}
              </span>
            </div>
            <div className="row" style={{ marginBottom: 16 }}>
              <span className="pill">Mode: {mode}</span>
              {kagehaMeta?.capabilities && (
                <>
                  <span className={`pill ${kagehaMeta.capabilities.replay_protection ? "ok" : "warn"}`}>
                    Recovery API: {kagehaMeta.capabilities.replay_protection ? "Active" : "Legacy"}
                  </span>
                  {kagehaMeta.capabilities.voice_delegation && <span className="pill ok">Voice Delegation</span>}
                  {kagehaMeta.capabilities.disclosure_scoping && <span className="pill ok">Disclosure Scoping</span>}
                </>
              )}
            </div>

            <form
              className="stack"
              style={{ maxWidth: 520 }}
              onSubmit={(e) => {
                e.preventDefault();
                void run("kageha_conn", async () => {
                  const res = await api<{ kageha_reachable: boolean }>("/api/desk/kageha", {
                    method: "PUT",
                    body: JSON.stringify({
                      kageha_url: kagehaUrl.trim(),
                      kageha_token: kagehaToken.trim() || undefined,
                    }),
                  });
                  setKagehaToken("");
                  onNotice(res.kageha_reachable ? "Connected to Kageha runtime." : "Saved URL, but Kageha is not reachable yet.");
                  await onUpdated();
                });
              }}
            >
              <div className="field" style={{ marginBottom: 0 }}>
                <label htmlFor="rt-url">Kageha URL</label>
                <input id="rt-url" value={kagehaUrl} onChange={(e) => setKagehaUrl(e.target.value)} />
              </div>
              <div className="field" style={{ marginBottom: 0 }}>
                <label htmlFor="rt-tok">Kageha Token (leave blank to keep current)</label>
                <input id="rt-tok" type="password" value={kagehaToken} onChange={(e) => setKagehaToken(e.target.value)} />
              </div>
              <div>
                <button type="submit" className="btn primary" disabled={busy !== null}>
                  Update Runtime Connection
                </button>
              </div>
            </form>
          </div>
        )}
      </div>
    </div>
  );
}
