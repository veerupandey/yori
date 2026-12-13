import React, { useEffect, useState } from "react";
import { BarChart3, Check, Cpu, KeyRound, Lock, Moon, RefreshCw, Server, Shield, Sliders, Sparkles, Zap } from "lucide-react";
import { api, apiSend, formatTokens, formatUsd, Overview, useFields, useRun } from "../api";

export type SettingsSubTab = "preferences" | "models" | "usage" | "runtime";

interface ProviderSetup {
  credentials?: { locked?: boolean };
  connections?: Array<{ id: string; ready?: boolean }>;
  models?: Array<{ id: string; display_name?: string; provider?: string; ready?: boolean }>;
  default_model?: string;
  roles?: { default?: string; planner?: string; worker?: string; route?: string };
  search?: { configured?: string; options?: Array<{ id: string; label: string; ready?: boolean }> };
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

const AUTONOMY = [
  { id: "full" as const, title: "Full Autonomy", badge: "Recommended", desc: "Works freely across tools, files, and deliverables; only pauses at real external boundaries.", icon: <Zap size={16} /> },
  { id: "auto_review" as const, title: "Routine Review", badge: null, desc: "Runs local workspace work automatically, and asks before sensitive external actions.", icon: <Shield size={16} /> },
  { id: "ask" as const, title: "Ask First", badge: null, desc: "Requests confirmation before executing mutations or external actions.", icon: <Lock size={16} /> },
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

const postSetup = <T = any>(path: string, body: unknown = {}) => apiSend<T>(`/api/desk/kageha/provider-setup/${path}`, "POST", body);
const modelLabel = (m: { id: string; display_name?: string }) => (m.display_name?.trim() ? `${m.display_name} (${m.id})` : m.id);
const isQuiet = (h: number, s: number, e: number) => (s === e ? false : s < e ? h >= s && h < e : h >= s || h < e);

export function SettingsView({
  subTab, onSubTabChange, overview, setOverview, dirtySettings, mode,
  kagehaReachable, kagehaMeta, integrations, onUpdated, onNotice, onError,
}: Props) {
  const { busy, run } = useRun(onNotice, onError);
  const { f, val, set, inp } = useFields({
    kagehaUrl: overview?.tenant.kageha_url || "http://127.0.0.1:8787",
    verifyKey: true, cProv: "ollama", cUrl: "http://127.0.0.1:11434/v1", cProto: "openai_compat", search: "auto",
  });
  const [setup, setSetup] = useState<ProviderSetup | null>(null);
  const [vaultLocked, setVaultLocked] = useState(false);
  const [roles, setRoles] = useState({ default: "", planner: "", worker: "", route: "" });
  const [usage, setUsage] = useState<any>(null);
  const [allowance, setAllowance] = useState<any>(null);
  const [provider, setProvider] = useState<BuiltinProvider>("openai");
  const [discovered, setDiscovered] = useState<string[]>([]);
  const [codexUrl, setCodexUrl] = useState<string | null>(null);

  const setTenant = (patch: Partial<Overview["tenant"]>) => {
    dirtySettings.current = true;
    setOverview((prev) => (prev ? { ...prev, tenant: { ...prev.tenant, ...patch } } : prev));
  };

  useEffect(() => {
    if (overview?.tenant.kageha_url) set("kagehaUrl", overview.tenant.kageha_url);
  }, [overview?.tenant.kageha_url]);

  function applySetup(data: ProviderSetup) {
    setSetup(data);
    const def = data.roles?.default || data.default_model || "";
    setRoles({
      default: def,
      planner: data.roles?.planner && data.roles.planner !== def ? data.roles.planner : "",
      worker: data.roles?.worker && data.roles.worker !== def ? data.roles.worker : "",
      route: data.roles?.route && data.roles.route !== def ? data.roles.route : "",
    });
    if (data.search?.configured) set("search", data.search.configured);
  }

  async function loadSetup() {
    if (!kagehaReachable) return;
    await run("load", async () => {
      try {
        const data = await api<ProviderSetup>("/api/desk/kageha/provider-setup");
        setVaultLocked(Boolean(data?.credentials?.locked));
        applySetup(data);
      } catch (err: any) {
        if (/locked|keychain|-25293/i.test(String(err?.message || ""))) setVaultLocked(true);
        else throw err;
      }
    });
  }

  const loadUsage = (sync = false) => run("usage", async () => {
    setUsage(await api(`/api/desk/usage?window=all&limit=40${sync ? "&sync=1" : ""}`));
    try {
      const alw = await api<any>("/api/desk/allowance");
      setAllowance(alw?.allowance ?? null);
    } catch {
      setAllowance(null);
    }
    if (sync) await onUpdated();
  });

  useEffect(() => {
    if (subTab === "models" && kagehaReachable) void loadSetup();
    if (subTab === "usage") void loadUsage(false);
  }, [subTab, kagehaReachable]);

  const readyModels = (setup?.models || []).filter((m) => m.ready);
  const isReady = (id: string) => Boolean(setup?.connections?.some((c) => c.id === id && c.ready) || readyModels.some((m) => m.provider === id));
  const channelModels: string[] = integrations?.models?.channel_models || [];
  const mp = integrations?.models?.media_providers || {};
  const mpProviders = mp?.providers || mp || {};
  const hasMedia = (k: "image" | "video") => Array.isArray(mpProviders?.[k]) ? mpProviders[k].some((p: any) => p?.ready) : Boolean(mpProviders?.[k]?.ready);
  const geminiImg = Boolean(mp?.gemini_images?.ready || setup?.gemini_images?.ready || setup?.gemini_images?.configured);
  const imageReady = Boolean(hasMedia("image") || geminiImg || isReady("openai"));
  const videoReady = Boolean(hasMedia("video") || geminiImg);
  const visionReady = Boolean((integrations?.models?.ready_models || []).some((m: any) => m.capabilities?.includes("vision")) || isReady("gemini") || isReady("openai") || isReady("anthropic"));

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
          {([
            ["preferences", "Preferences", <Sliders size={14} key="p" />],
            ["models", "AI Models", <Cpu size={14} key="m" />],
            ["usage", "Usage & Cost", <BarChart3 size={14} key="u" />],
            ["runtime", "Runtime", <Server size={14} key="r" />],
          ] as const).map(([id, label, icon]) => (
            <button key={id} type="button" role="tab" aria-selected={subTab === id} className={subTab === id ? "active" : ""} onClick={() => onSubTabChange(id)}>
              {icon} {label}
            </button>
          ))}
        </div>

        {subTab === "preferences" && overview && (
          <form className="stack" style={{ gap: 16 }} onSubmit={(e) => {
            e.preventDefault();
            void run("prefs", async () => {
              await apiSend("/api/desk/settings", "PUT", { timezone: overview.tenant.timezone, quiet_start: overview.tenant.quiet_start, quiet_end: overview.tenant.quiet_end, digest_hour: overview.tenant.digest_hour, autonomy });
              dirtySettings.current = false;
              await onUpdated();
            }, "Preferences & quiet hours saved.");
          }}>
            <div className="card">
              <div className="card-header"><h2 className="card-title"><Sparkles size={16} style={{ color: "var(--accent)" }} /> Assistant Autonomy</h2></div>
              <p className="card-desc">Choose how independently Yori works. Real external-world safety gates stay enforced in every mode.</p>
              <div className="autonomy-grid">
                {AUTONOMY.map((opt) => (
                  <button key={opt.id} type="button" className={`autonomy-option ${autonomy === opt.id ? "selected" : ""}`} onClick={() => setTenant({ autonomy: opt.id })}>
                    <div className="between" style={{ width: "100%" }}>
                      <span className="row" style={{ gap: 7, fontWeight: 650 }}><span style={{ color: autonomy === opt.id ? "var(--accent)" : "var(--ink-secondary)" }}>{opt.icon}</span>{opt.title}</span>
                      {opt.badge && <span className="pill accent">{opt.badge}</span>}
                    </div>
                    <span className="subtle" style={{ lineHeight: 1.45 }}>{opt.desc}</span>
                  </button>
                ))}
              </div>
            </div>

            <div className="card">
              <div className="card-header">
                <h2 className="card-title"><Moon size={16} style={{ color: "var(--accent)" }} /> Quiet Hours &amp; Daily Brief</h2>
                <span className="pill tabular">{qStart}:00 – {qEnd}:00</span>
              </div>
              <p className="card-desc">Proactive messages hold automatically during quiet hours and deliver once your day begins.</p>
              <div className="hours-bar" aria-label="24-hour quiet hours preview">
                {Array.from({ length: 24 }, (_, h) => (
                  <div key={h} className={`hours-cell ${dHour === h ? "digest" : isQuiet(h, qStart, qEnd) ? "quiet" : ""}`} title={`${h}:00 — ${dHour === h ? "Daily Brief" : isQuiet(h, qStart, qEnd) ? "Quiet Hours" : "Active"}`} />
                ))}
              </div>
              <div className="hours-legend" style={{ marginBottom: 16 }}>
                <span>12 AM</span><span>6 AM</span><span>12 PM</span><span>6 PM</span><span>11 PM</span>
              </div>
              <div className="grid-2">
                <div className="field"><label htmlFor="s-tz">Timezone (IANA)</label><input id="s-tz" value={overview.tenant.timezone} onChange={(e) => setTenant({ timezone: e.target.value })} /></div>
                <div className="grid-3">
                  <div className="field"><label htmlFor="s-qs">Quiet Start</label><input id="s-qs" type="number" min={0} max={23} value={qStart} onChange={(e) => setTenant({ quiet_start: Number(e.target.value) })} /></div>
                  <div className="field"><label htmlFor="s-qe">Quiet End</label><input id="s-qe" type="number" min={0} max={23} value={qEnd} onChange={(e) => setTenant({ quiet_end: Number(e.target.value) })} /></div>
                  <div className="field"><label htmlFor="s-dh">Brief Hour</label><input id="s-dh" type="number" min={0} max={23} value={dHour ?? ""} placeholder="Off" onChange={(e) => setTenant({ digest_hour: e.target.value === "" ? null : Number(e.target.value) })} /></div>
                </div>
              </div>
              <div style={{ marginTop: 16 }}><button type="submit" className="btn primary" disabled={busy !== null}>{busy === "prefs" ? "Saving…" : "Save Preferences"}</button></div>
            </div>
          </form>
        )}

        {subTab === "models" && (
          <div className="stack" style={{ gap: 16 }}>
            {!kagehaReachable ? (
              <div className="card"><p className="muted" style={{ margin: 0 }}>Connect Kageha runtime first to configure AI models.</p></div>
            ) : (
              <>
                {(vaultLocked || setup?.credentials?.locked) && (
                  <div className="card between" style={{ borderColor: "var(--warn)" }}>
                    <div><div className="card-title"><Lock size={16} style={{ color: "var(--warn)" }} /> Kageha Vault Locked</div><div className="muted">Unlock Kageha's vault to load saved models &amp; keys.</div></div>
                    <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("unlock", async () => { await postSetup("unlock"); setVaultLocked(false); await loadSetup(); await onUpdated(); }, "Vault unlocked.")}>Unlock Vault</button>
                  </div>
                )}
                {channelModels.length > 0 && <div className="banner"><span><code>YORI_CHANNEL_MODELS={channelModels.join(",")}</code> overrides the default model for channel turns.</span></div>}

                <div className="card">
                  <div className="card-header">
                    <h2 className="card-title"><Cpu size={16} style={{ color: "var(--accent)" }} /> Active Model &amp; Roles</h2>
                    <div className="row">
                      <span className="pill ok tabular">{readyModels.length} ready</span>
                      <button type="button" className="btn ghost sm" onClick={loadSetup} disabled={busy !== null}><RefreshCw size={13} className={busy === "load" ? "spin" : ""} /> Reload</button>
                    </div>
                  </div>
                  {!readyModels.length ? (
                    <p className="muted" style={{ margin: 0 }}>No ready models yet. Connect an API key, Codex sign-in, or local endpoint below.</p>
                  ) : (
                    <form onSubmit={(e) => { e.preventDefault(); void run("roles", async () => { await postSetup("roles", roles); await loadSetup(); await onUpdated(); }, "Saved model roles."); }}>
                      <div className="field">
                        <label>Default Model</label>
                        <select value={roles.default} onChange={(e) => setRoles({ ...roles, default: e.target.value })}>
                          <option value="">Auto (Kageha default ladder)</option>
                          {readyModels.map((m) => <option key={m.id} value={m.id}>{modelLabel(m)}</option>)}
                        </select>
                      </div>
                      <div className="grid-3" style={{ marginBottom: 14 }}>
                        {(["planner", "worker", "route"] as const).map((r) => (
                          <div className="field" key={r}>
                            <label>{r === "route" ? "Router Role (cheap/fast)" : `${r[0].toUpperCase() + r.slice(1)} Role (optional)`}</label>
                            <select value={roles[r]} onChange={(e) => setRoles({ ...roles, [r]: e.target.value })}>
                              <option value="">Same as default</option>
                              {readyModels.map((m) => <option key={m.id} value={m.id}>{modelLabel(m)}</option>)}
                            </select>
                          </div>
                        ))}
                      </div>
                      <div className="between">
                        <div className="row">
                          <button type="submit" className="btn primary" disabled={busy !== null}>{busy === "roles" ? "Saving…" : "Save Roles"}</button>
                          <button type="button" className="btn" disabled={busy !== null} onClick={() => run("test_m", async () => {
                            const target = roles.default || readyModels[0]?.id || "";
                            const res = await postSetup("test", { model_id: target, make_default: Boolean(target) });
                            onNotice(`Model OK: ${res.model_id || target} replied "${res.message || "OK"}".`);
                            await loadSetup(); await onUpdated();
                          })}>{busy === "test_m" ? "Testing…" : "Test Live"}</button>
                        </div>
                        <div className="row">
                          {([["Images", imageReady], ["Video", videoReady], ["Vision", visionReady]] as const).map(([lbl, ok]) => (
                            <span key={lbl} className={`pill ${ok ? "ok" : "warn"}`}>{lbl}: {ok ? "Ready" : "Off"}</span>
                          ))}
                        </div>
                      </div>
                    </form>
                  )}
                </div>

                <div className="grid-2" style={{ alignItems: "start" }}>
                  <div className="card">
                    <div className="card-header"><h2 className="card-title"><KeyRound size={16} style={{ color: "var(--accent)" }} /> Provider API Keys</h2></div>
                    <div className="row" style={{ marginBottom: 12 }}>
                      {(Object.keys(PROVIDERS) as BuiltinProvider[]).map((id) => (
                        <button key={id} type="button" className={`btn sm ${provider === id ? "primary" : ""}`} onClick={() => setProvider(id)}>
                          {PROVIDERS[id].label}{isReady(id) && <Check size={12} />}
                        </button>
                      ))}
                    </div>
                    <form className="stack" onSubmit={(e) => {
                      e.preventDefault();
                      const key = val("apiKey").trim();
                      if (!key) return;
                      void run("key", async () => {
                        await postSetup("key", { provider, api_key: key, verify: Boolean(f.verifyKey) && PROVIDERS[provider].verify });
                        if (provider === "gemini") await postSetup("gemini-images", { api_key: key }).catch(() => null);
                        set("apiKey", ""); await loadSetup(); await onUpdated();
                      }, `Saved ${PROVIDERS[provider].label} key in vault.`);
                    }}>
                      <input type="password" autoComplete="off" placeholder={PROVIDERS[provider].placeholder} {...inp("apiKey")} />
                      {PROVIDERS[provider].verify && <label className="row subtle" style={{ cursor: "pointer" }}><input type="checkbox" checked={Boolean(f.verifyKey)} onChange={(e) => set("verifyKey", e.target.checked)} style={{ width: "auto" }} /> Verify key and auto-select default</label>}
                      <button type="submit" className="btn primary sm" disabled={busy !== null || !val("apiKey").trim()}>Save {PROVIDERS[provider].label} Key</button>
                    </form>
                    <div className="subcard between" style={{ marginTop: 14 }}>
                      <div><strong style={{ fontSize: 13 }}>ChatGPT Codex Sign-In</strong><div className="subtle">{isReady("openai-codex-app") ? "Connected" : "Subscription sign-in"}</div></div>
                      <div className="row">
                        <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("codex_in", async () => {
                          const r = await postSetup<{ authorization_url?: string }>("codex/login");
                          if (r.authorization_url) { setCodexUrl(r.authorization_url); window.open(r.authorization_url, "_blank", "noopener,noreferrer"); }
                        }, "Codex sign-in started. Click Refresh once done.")}>Sign In</button>
                        <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("codex_ref", async () => { applySetup(await postSetup<ProviderSetup>("codex/refresh")); setCodexUrl(null); await onUpdated(); }, "Refreshed Codex models.")}>Refresh</button>
                      </div>
                    </div>
                    {codexUrl && <div className="subtle" style={{ marginTop: 6 }}><a href={codexUrl} target="_blank" rel="noreferrer">Open Codex Authorization</a></div>}
                  </div>

                  <div className="card">
                    <div className="card-header"><h2 className="card-title"><Server size={16} style={{ color: "var(--accent)" }} /> Local / Custom Endpoint</h2></div>
                    <div className="row" style={{ marginBottom: 10 }}>
                      {PRESETS.map((p) => <button key={p.provider} type="button" className="btn sm" onClick={() => { set("cProv", p.provider); set("cUrl", p.url); set("cProto", p.protocol); setDiscovered([]); }}>{p.label}</button>)}
                    </div>
                    <form className="stack" onSubmit={(e) => {
                      e.preventDefault();
                      if (!val("cProv").trim() || !val("cUrl").trim() || !val("cModel").trim()) return;
                      void run("cep", async () => {
                        await postSetup("connect", { provider_name: val("cProv").trim(), base_url: val("cUrl").trim(), protocol: val("cProto", "openai_compat"), api_key: val("cKey").trim(), model: val("cModel").trim() });
                        set("cKey", ""); await loadSetup(); await onUpdated();
                      }, `Connected ${val("cProv")}/${val("cModel")}.`);
                    }}>
                      <div className="row">
                        <input style={{ flex: 1 }} placeholder="Provider" {...inp("cProv", "ollama")} />
                        <select style={{ flex: 1 }} {...inp("cProto", "openai_compat")}><option value="openai_compat">OpenAI Chat</option><option value="openai_responses">OpenAI Responses</option><option value="anthropic_compat">Anthropic Messages</option></select>
                      </div>
                      <input placeholder="http://127.0.0.1:11434/v1" {...inp("cUrl")} />
                      <input type="password" placeholder="API Key (optional for local)" {...inp("cKey")} />
                      <div className="row">
                        <input style={{ flex: 1 }} placeholder="Model ID" {...inp("cModel")} />
                        <button type="button" className="btn sm" disabled={busy !== null || !val("cUrl").trim()} onClick={() => run("disc", async () => {
                          const r = await postSetup<{ models?: Array<{ id: string }> }>("discover", { base_url: val("cUrl").trim(), api_key: val("cKey").trim(), protocol: val("cProto", "openai_compat") });
                          const ids = (r.models || []).map((m) => m.id).slice(0, 16);
                          setDiscovered(ids);
                          if (ids.length && !val("cModel")) set("cModel", ids[0]);
                          onNotice(ids.length ? `Discovered ${ids.length} model(s).` : "No models returned.");
                        })}>Discover</button>
                      </div>
                      {discovered.length > 0 && <div className="row">{discovered.slice(0, 8).map((id) => <button key={id} type="button" className={`btn sm ${val("cModel") === id ? "primary" : ""}`} onClick={() => set("cModel", id)}>{id}</button>)}</div>}
                      <button type="submit" className="btn primary sm" disabled={busy !== null || !val("cModel").trim()}>Connect Endpoint</button>
                    </form>
                    {setup?.search?.options && (
                      <div className="subcard stack" style={{ marginTop: 14 }}>
                        <strong style={{ fontSize: 13 }}>Web Search &amp; Gemini Media</strong>
                        <div className="row">
                          <select style={{ flex: 1 }} {...inp("search", "auto")}>{setup.search.options.map((o) => <option key={o.id} value={o.id}>{o.label}{o.ready ? " ✓" : ""}</option>)}</select>
                          <button type="button" className="btn sm" onClick={() => run("s_save", () => postSetup("search", { backend: val("search", "auto") }), "Saved search backend.")}>Save</button>
                        </div>
                        <div className="row">
                          <input style={{ flex: 1 }} type="password" placeholder={setup?.gemini_images?.ready ? "Gemini media key connected" : "Optional Gemini Image/Video key"} {...inp("gImgKey")} />
                          <button type="button" className="btn sm" disabled={!val("gImgKey").trim()} onClick={() => run("gimg", async () => { await postSetup("gemini-images", { api_key: val("gImgKey").trim() }); set("gImgKey", ""); await loadSetup(); }, "Saved Gemini Media key.")}>Save</button>
                        </div>
                      </div>
                    )}
                  </div>
                </div>
              </>
            )}
          </div>
        )}

        {subTab === "usage" && (
          <div className="stack" style={{ gap: 16 }}>
            {allowance?.configured && (
              <div className="card">
                <div className="card-header">
                  <h2 className="card-title"><Shield size={16} style={{ color: "var(--accent)" }} /> Managed Usage Allowance</h2>
                  <span className={`pill ${allowance.depleted ? "danger" : "ok"}`}>
                    {allowance.depleted ? "Allowance reached" : `$${(allowance.remaining_cents / 100).toFixed(2)} remaining`}
                  </span>
                </div>
                <div className="row tabular" style={{ gap: 8, flexWrap: "wrap", marginBottom: 12 }}>
                  <span className="pill">Limit ${(allowance.limit_cents / 100).toFixed(2)} {allowance.currency}</span>
                  <span className="pill">Settled ${(allowance.settled_cents / 100).toFixed(2)}</span>
                  <span className="pill">Reserved ${(allowance.reserved_cents / 100).toFixed(2)}</span>
                  {allowance.blocked_count > 0 && <span className="pill warn">{allowance.blocked_count} paused waiting for capacity</span>}
                  {allowance.missing_cost_count > 0 && <span className="pill warn">{allowance.missing_cost_count} call(s) missing provider cost</span>}
                </div>
                <div className="subcard between" style={{ gap: 12 }}>
                  <div>
                    <strong style={{ fontSize: 13 }}>Personal-provider fallback</strong>
                    <p className="muted" style={{ margin: "4px 0 0", fontSize: 12 }}>
                      Yori never switches to your personal provider keys silently. Turn this on only if you want paused &amp; new work to continue on your own provider credentials when managed allowance is exhausted.
                    </p>
                  </div>
                  <button
                    type="button"
                    className={`btn sm ${allowance.personal_fallback_consent ? "primary" : ""}`}
                    disabled={busy !== null}
                    onClick={() => void run("alw_consent", async () => {
                      const next = !allowance.personal_fallback_consent;
                      const res = await apiSend<any>("/api/desk/allowance/consent", "POST", { personal_fallback_consent: next });
                      setAllowance(res?.allowance ?? allowance);
                      onNotice(next ? "Personal-provider fallback enabled." : "Personal-provider fallback disabled.");
                    })}
                  >
                    {allowance.personal_fallback_consent ? "Enabled" : "Disabled"}
                  </button>
                </div>
              </div>
            )}
            <div className="card">
              <div className="card-header">
                <h2 className="card-title"><BarChart3 size={16} style={{ color: "var(--accent)" }} /> Usage, Cache Hit &amp; Cost</h2>
                <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void loadUsage(true)}><RefreshCw size={13} /> Sync</button>
              </div>
              {usage?.summary ? (
                <>
                  <div className="row tabular" style={{ gap: 8, flexWrap: "wrap", marginBottom: 12 }}>
                    <span className="pill">{usage.summary.task_count} tasks · {usage.summary.total_model_calls} calls</span>
                    <span className="pill">Avg {formatTokens(usage.summary.avg_input_tokens_per_task)} in / {formatTokens(usage.summary.avg_output_tokens_per_task)} out</span>
                    <span className="pill ok">Cache {usage.summary.cache_hit_rate_pct != null ? `${usage.summary.cache_hit_rate_pct.toFixed(1)}%` : "n/a"}</span>
                    <span className="pill">Cost {formatUsd(usage.summary.total_cost_usd)}{usage.summary.total_cost_usd != null && usage.summary.unpriced_task_count > 0 ? ` (+${usage.summary.unpriced_task_count} unpriced)` : ""}</span>
                    {usage.summary.wasted_input_tokens > 0 && <span className="pill warn">Failed {formatTokens(usage.summary.wasted_input_tokens)} in</span>}
                  </div>
                  <div className="stack" style={{ gap: 0 }}>
                    {(usage.tasks || []).map((t: any) => (
                      <div className="list-item between" key={t.id}>
                        <span style={{ fontSize: 13 }}>{t.prompt_preview || "(empty)"}</span>
                        <span className="subtle tabular" style={{ fontSize: 12 }}>
                          {t.model_calls}c{t.usage_partial ? "*" : ""} · {formatTokens(t.input_tokens)} in{t.cache_hit_pct != null ? ` (${Math.round(t.cache_hit_pct)}%)` : ""} · {formatTokens(t.output_tokens)} out · {formatUsd(t.cost_usd)}
                        </span>
                      </div>
                    ))}
                  </div>
                </>
              ) : <p className="muted" style={{ margin: 0 }}>Loading…</p>}
            </div>
          </div>
        )}

        {subTab === "runtime" && (
          <div className="card">
            <div className="card-header">
              <h2 className="card-title"><Server size={16} style={{ color: "var(--accent)" }} /> Kageha Runtime &amp; Diagnostics</h2>
              <span className={`pill ${kagehaReachable ? "ok" : "danger"}`}>{kagehaReachable ? "Connected" : "Unreachable"}</span>
            </div>
            <div className="row" style={{ marginBottom: 16 }}>
              <span className="pill">Mode: {mode}</span>
              {kagehaMeta?.capabilities && (
                <>
                  <span className={`pill ${kagehaMeta.capabilities.replay_protection ? "ok" : "warn"}`}>Recovery API: {kagehaMeta.capabilities.replay_protection ? "Active" : "Legacy"}</span>
                  {kagehaMeta.capabilities.voice_delegation && <span className="pill ok">Voice Delegation</span>}
                  {kagehaMeta.capabilities.disclosure_scoping && <span className="pill ok">Disclosure Scoping</span>}
                </>
              )}
            </div>
            <form className="stack" style={{ maxWidth: 520 }} onSubmit={(e) => {
              e.preventDefault();
              void run("k_conn", async () => {
                const res = await apiSend<{ kageha_reachable: boolean }>("/api/desk/kageha", "PUT", { kageha_url: val("kagehaUrl").trim(), kageha_token: val("kagehaTok").trim() || undefined });
                set("kagehaTok", "");
                onNotice(res.kageha_reachable ? "Connected to Kageha runtime." : "Saved URL, but Kageha is unreachable.");
                await onUpdated();
              });
            }}>
              <div className="field"><label htmlFor="rt-url">Kageha URL</label><input id="rt-url" {...inp("kagehaUrl")} /></div>
              <div className="field"><label htmlFor="rt-tok">Kageha Token (leave blank to keep current)</label><input id="rt-tok" type="password" {...inp("kagehaTok")} /></div>
              <div><button type="submit" className="btn primary" disabled={busy !== null}>Update Runtime Connection</button></div>
            </form>
          </div>
        )}
      </div>
    </div>
  );
}
