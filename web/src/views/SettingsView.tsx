import React, { useEffect, useRef, useState } from "react";
import { ArrowRight, BarChart3, Check, Cpu, ExternalLink, KeyRound, Lock, Moon, RefreshCw, Server, Shield, Sliders, Smartphone, Sparkles, Zap } from "lucide-react";
import { api, ApiError, apiSend, AuthSecuritySummary, CaptureTokenMint, CaptureTokenStatus, formatHour12, formatRelativeTime, formatTokens, formatUsd, Overview, Readiness, StaffListResponse, toMs, useFields, useRun } from "../api";
import { Card, CopyRow, FieldList, QuotaMeter, TabBar } from "../components/UiKit";

export type SettingsSubTab = "preferences" | "models" | "usage" | "runtime";

interface ProviderSetup {
  credentials?: { locked?: boolean };
  connections?: Array<{ id: string; ready?: boolean }>;
  models?: Array<{ id: string; display_name?: string; provider?: string; ready?: boolean; capabilities?: string[] }>;
  default_model?: string;
  roles?: { default?: string; planner?: string; worker?: string; route?: string };
  search?: { configured?: string; options?: Array<{ id: string; label: string; ready?: boolean }> };
  gemini_images?: { ready?: boolean; configured?: boolean };
}

interface PairCodeReceipt {
  ok: boolean;
  code: string;
  pair_url: string;
  expires_at: number;
}

interface ManagedProxyState {
  enabled: boolean;
  models: string[];
  llm_used_today: number;
  llm_daily_limit: number;
  search_enabled: boolean;
  search_used_today: number;
  search_daily_limit: number;
}

interface Props {
  subTab: SettingsSubTab; onSubTabChange: (t: SettingsSubTab) => void;
  overview: Overview | null; setOverview: React.Dispatch<React.SetStateAction<Overview | null>>;
  readiness: Readiness | null; mode: "local" | "hub";
  kagehaReachable: boolean; kagehaMeta: any; integrations: Record<string, any>;
  onUpdated: () => Promise<void>; onGoDesk: () => void; onOpenTunnel: () => void; onNotice: (msg: string) => void; onError: (msg: string) => void;
}

const AUTONOMY = [
  { id: "auto_review" as const, title: "Routine Review", badge: "Recommended", desc: "Completes read, research, and workspace drafting automatically; asks before external sends, installs, or spend.", icon: <Shield size={16} /> },
  { id: "ask" as const, title: "Ask First", badge: null, desc: "Requests confirmation before executing mutations or external actions.", icon: <Lock size={16} /> },
  { id: "full" as const, title: "Full Autonomy", badge: "Opt-in", desc: "Works freely across tools, skills, and deliverables; only pauses at real external boundaries.", icon: <Zap size={16} /> },
];
const PROVIDERS = {
  openai: { label: "OpenAI", placeholder: "sk-...", consoleUrl: "https://platform.openai.com/api-keys", inlineVerify: true },
  anthropic: { label: "Anthropic", placeholder: "sk-ant-...", consoleUrl: "https://console.anthropic.com/settings/keys", inlineVerify: true },
  gemini: { label: "Google Gemini", placeholder: "AIza...", consoleUrl: "https://aistudio.google.com/apikey", inlineVerify: false },
} as const;
type BuiltinProvider = keyof typeof PROVIDERS;
const PRESETS = [
  { label: "Ollama (local)", provider: "ollama", url: "http://127.0.0.1:11434/v1", protocol: "openai_compat", needsKey: false },
  { label: "OpenRouter", provider: "openrouter", url: "https://openrouter.ai/api/v1", protocol: "openai_compat", needsKey: true },
  { label: "LM Studio", provider: "lmstudio", url: "http://127.0.0.1:1234/v1", protocol: "openai_compat", needsKey: false },
] as const;

const postSetup = <T = any>(path: string, body: unknown = {}) => apiSend<T>(`/api/desk/kageha/provider-setup/${path}`, "POST", body);
const modelLabel = (m: { id: string; display_name?: string }) => (m.display_name?.trim() ? `${m.display_name} (${m.id})` : m.id);
const isQuiet = (h: number, s: number, e: number) => (s === e ? false : s < e ? h >= s && h < e : h >= s || h < e);
const UNDO_OPTIONS = [[0, "Off (send immediately)"], [15000, "15 seconds"], [30000, "30 seconds"]] as const;
const SHORTCUT_STEPS = [
  "Open Shortcuts → New Shortcut → add “Get Contents of URL” (Method POST, URL above).",
  "Add headers: Authorization = Bearer <token>, Idempotency-Key = a new UUID each run; JSON body: text = Provided Input, remember = true.",
  "Action Button / Back Tap: Settings → Action Button → Shortcut → pick it, with “Ask for Input” (or Dictate Text) first.",
  "Safari Share Sheet: enable “Show in Share Sheet” (accept URLs/Text). Apple Watch: turn on “Show on Apple Watch” for a dictation shortcut.",
] as const;
const runtimeStateLabel = (state?: string) => ({
  missing_binary: "Missing binary",
  spawn_failed: "Failed to start",
  auth_rejected: "Auth rejected",
  unreachable: "Unreachable",
  unconfigured: "Not configured",
  reachable: "Connected",
  managed: "Connected",
  configured: "Connected",
}[state || ""] || (state ? state.replace(/_/g, " ") : "Unreachable"));

const fmtSessionSeen = (ts: number) => {
  const ms = toMs(ts);
  return Date.now() - ms >= 86_400_000
    ? new Date(ms).toLocaleDateString([], { month: "short", day: "numeric" })
    : formatRelativeTime(ts);
};

export function SettingsView({
  subTab, onSubTabChange, overview, setOverview, readiness, mode,
  kagehaReachable, kagehaMeta, integrations, onUpdated, onGoDesk, onOpenTunnel, onNotice, onError,
}: Props) {
  const defaultCustomPreset = mode === "hub" ? PRESETS[1] : PRESETS[0];
  const { busy, run } = useRun(onNotice, onError);
  const { f, val, set, inp } = useFields({
    kagehaUrl: overview?.tenant.kageha_url || "",
    verifyKey: true, enableGeminiMedia: true,
    cProv: defaultCustomPreset.provider, cUrl: defaultCustomPreset.url, cProto: defaultCustomPreset.protocol,
    search: "auto",
  });
  const [setup, setSetup] = useState<ProviderSetup | null>(null);
  const [localVaultLocked, setLocalVaultLocked] = useState(false);
  const [roles, setRoles] = useState({ default: "", planner: "", worker: "", route: "" });
  const [usage, setUsage] = useState<any>(null);
  const [allowance, setAllowance] = useState<any>(null);
  const [provider, setProvider] = useState<BuiltinProvider>("openai");
  const [discovered, setDiscovered] = useState<string[]>([]);
  const [discFilter, setDiscFilter] = useState("");
  const [codexUrl, setCodexUrl] = useState<string | null>(null);
  const [codexDevice, setCodexDevice] = useState<{ verification_url: string; user_code: string } | null>(null);
  const [testReceipt, setTestReceipt] = useState<{ ok: boolean; model: string; detail: string; ms?: number } | null>(null);
  const [keyResult, setKeyResult] = useState<Array<{ label: string; ok: boolean; detail?: string }> | null>(null);
  const [runtimeProbeErr, setRuntimeProbeErr] = useState<string | null>(null);
  const [capture, setCapture] = useState<CaptureTokenStatus | null>(null);
  const [captureToken, setCaptureToken] = useState<string | null>(null);
  const [staffData, setStaffData] = useState<StaffListResponse | null>(null);
  const [staffErr, setStaffErr] = useState<string | null>(null);
  const [hirePrompt, setHirePrompt] = useState("");
  const [hireDraft, setHireDraft] = useState<{ id: string; name: string; description: string; system_prompt: string; preset: string; expected_revision?: number } | null>(null); // in-memory only; never persisted
  const [sec, setSec] = useState<AuthSecuritySummary | null>(null);
  const [secErr, setSecErr] = useState<string | null>(null);
  const { f: pwF, set: setPwF, setF: resetPwF } = useFields({ cur: "", next: "", conf: "", revokeOthers: false });
  const [pairCode, setPairCode] = useState<PairCodeReceipt | null>(null);
  const [managedProxy, setManagedProxy] = useState<ManagedProxyState | null>(null);
  const [tenantDraft, setTenantDraft] = useState<Partial<Overview["tenant"]>>({});
  const autonomyBaselineRef = useRef<Overview["tenant"]["autonomy"] | null>(null);
  const [permSyncWarn, setPermSyncWarn] = useState<{ autonomy: string; error: string } | null>(null);

  const vaultLocked = Boolean(localVaultLocked || setup?.credentials?.locked || readiness?.vault.state === "locked");

  const setTenant = (patch: Partial<Overview["tenant"]>) => {
    if ("autonomy" in patch && autonomyBaselineRef.current === null && overview?.tenant.autonomy) {
      autonomyBaselineRef.current = overview.tenant.autonomy;
    }
    setTenantDraft((prev) => ({ ...prev, ...patch }));
  };
  const effTenant = overview ? { ...overview.tenant, ...tenantDraft } : null;
  const hasUnsavedPrefs = Object.keys(tenantDraft).length > 0;

  useEffect(() => { if (overview?.tenant.kageha_url !== undefined) set("kagehaUrl", overview.tenant.kageha_url); }, [overview?.tenant.kageha_url]);

  function applySetup(data: ProviderSetup) {
    setSetup(data);
    setLocalVaultLocked(Boolean(data?.credentials?.locked));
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
        applySetup(data);
      } catch (err: any) {
        if (/locked|keychain|-25293/i.test(String(err?.message || ""))) setLocalVaultLocked(true);
        else throw err;
      }
    });
  }

  const loadUsage = (sync = false) => run("usage", async () => {
    setUsage(await api(`/api/desk/usage?window=all&limit=40${sync ? "&sync=1" : ""}`));
    setAllowance(await api<any>("/api/desk/allowance").then((r) => r?.allowance ?? null).catch(() => null));
    if (sync) await onUpdated();
  });

  const loadCapture = () => run("cap_load", async () => setCapture(await api<CaptureTokenStatus>("/api/desk/capture/token")));
  const loadStaff = async () => {
    try {
      setStaffErr(null);
      setStaffData(await api<StaffListResponse>("/api/desk/staff"));
    } catch (err: any) {
      setStaffErr(err?.message || null);
    }
  };
  const loadSecurity = async () => {
    if (mode !== "hub") return;
    try {
      setSecErr(null);
      setSec(await api<AuthSecuritySummary>("/api/desk/auth/security"));
    } catch (err: any) {
      setSecErr(err?.message || "Unable to load account security details.");
    }
  };
  const loadManagedProxy = async () => {
    if (mode !== "hub") return;
    try {
      setManagedProxy(await api<ManagedProxyState>("/api/desk/managed-proxy"));
    } catch { /* ignore when unavailable */ }
  };

  useEffect(() => {
    if (subTab === "preferences") {
      if (mode === "hub") void loadSecurity();
      void loadCapture();
      if (kagehaReachable) void loadStaff();
    }
    if (subTab !== "preferences") {
      setCaptureToken(null);
      setPairCode(null);
    }
    if (subTab === "models") {
      if (mode === "hub") void loadManagedProxy();
      if (kagehaReachable) void loadSetup();
    }
    if (subTab === "usage") void loadUsage(false);
  }, [subTab, mode, kagehaReachable, readiness?.vault.state]);

  // Auto-refresh Codex models when returning to the tab after authorization, or poll device-auth completion.
  useEffect(() => {
    if (!codexUrl && !codexDevice) return;
    let stopped = false;
    const finishCodex = async () => {
      try {
        const d = await postSetup<ProviderSetup>("codex/refresh");
        if (stopped) return;
        applySetup(d);
        setCodexUrl(null);
        setCodexDevice(null);
        await onUpdated();
        onNotice("Connected ChatGPT Codex.");
      } catch { /* ignore */ }
    };
    const checkStatus = async () => {
      if (codexDevice) {
        try {
          const st = await api<{ login_state?: string }>("/api/desk/kageha/provider-setup/codex/login");
          if (stopped) return;
          if (st.login_state === "completed") {
            await finishCodex();
          } else if (st.login_state === "failed" || st.login_state === "cancelled") {
            setCodexDevice(null);
            if (st.login_state === "failed") onError("ChatGPT Codex sign-in expired or failed. Try again.");
          }
        } catch { /* ignore */ }
      } else if (codexUrl) {
        void postSetup<ProviderSetup>("codex/refresh").then((d) => { if (!stopped) { applySetup(d); void onUpdated(); } }).catch(() => null);
      }
    };
    const onFocus = () => { void checkStatus(); };
    window.addEventListener("focus", onFocus);
    const timer = codexDevice ? window.setInterval(() => { void checkStatus(); }, 3000) : null;
    return () => {
      stopped = true;
      window.removeEventListener("focus", onFocus);
      if (timer != null) window.clearInterval(timer);
    };
  }, [codexUrl, codexDevice, onUpdated]);

  const readyModels = (setup?.models || []).filter((m) => m.ready);
  const isReady = (id: string) => Boolean(setup?.connections?.some((c) => c.id === id && c.ready) || readyModels.some((m) => m.provider === id));
  const channelModels: string[] = integrations?.models?.channel_models || readiness?.diagnostics?.channel_models || [];
  const envKeys: string[] = readiness?.diagnostics?.detected_env_keys || [];
  // Fixed data paths: derive media/vision readiness strictly from explicit runtime capability metadata.
  const mp = integrations?.media_providers || {};
  const mpProviders = mp?.providers || mp || {};
  const geminiImg = Boolean(mp?.gemini_images?.ready || setup?.gemini_images?.ready || setup?.gemini_images?.configured);
  const mediaState = (k: "image" | "video"): "ready" | "off" | "unknown" => {
    const entry = mpProviders?.[k];
    if (Array.isArray(entry)) return entry.some((p: any) => p?.ready === true) ? "ready" : "off";
    if (entry && typeof entry.ready === "boolean") return entry.ready ? "ready" : "off";
    if (k === "image" && (mp?.gemini_images?.ready === true || setup?.gemini_images?.ready === true)) return "ready";
    return Object.keys(mp).length === 0 ? "unknown" : "off";
  };
  const imageState = mediaState("image");
  const videoState = mediaState("video");
  const readyList = Array.isArray(integrations?.models?.ready) ? integrations.models.ready : readyModels;
  const hasCapMeta = readyList.some((m: any) => Array.isArray(m.capabilities));
  const visionState: "ready" | "off" | "unknown" = !readyList.length
    ? "off"
    : !hasCapMeta
      ? "unknown"
      : readyList.some((m: any) => Array.isArray(m.capabilities) && m.capabilities.includes("vision")) ? "ready" : "off";

  const autonomy = effTenant?.autonomy || "auto_review";
  const qStart = effTenant?.quiet_start ?? 22;
  const qEnd = effTenant?.quiet_end ?? 8;
  const dHour = effTenant?.digest_hour ?? null;
  const undoMs = effTenant?.undo_grace_ms ?? 0;
  const curPw = String(pwF.cur || ""), newPw = String(pwF.next || ""), confirmPw = String(pwF.conf || ""), revokeOthersOnPw = Boolean(pwF.revokeOthers);
  const HOURS_24 = Array.from({ length: 24 }, (_, h) => h);
  const captureCurl = captureToken && capture
    ? `curl -X POST '${capture.capture_url}' -H 'Authorization: Bearer ${captureToken}' -H "Idempotency-Key: $(uuidgen)" -H 'Content-Type: application/json' -d '{"text":"Buy oat milk","remember":true}'`
    : "";
  const activePreset = PRESETS.find((p) => p.provider === val("cProv"));
  const filteredDiscovered = discovered.filter((id) => !discFilter.trim() || id.toLowerCase().includes(discFilter.trim().toLowerCase()));

  const pillRow = (items: Array<[string, string] | false | null | undefined>, mb = 12) => (
    <div className="row tabular" style={{ gap: 8, flexWrap: "wrap", marginBottom: mb }}>
      {items.filter((x): x is [string, string] => Boolean(x)).map(([lbl, tone]) => <span className={`pill ${tone}`} key={lbl}>{lbl}</span>)}
    </div>
  );

  const roleSelect = (key: keyof typeof roles, label: string, emptyLabel: string) => (
    <div className="field" key={key}>
      <label>{label}</label>
      <select value={roles[key]} onChange={(e) => setRoles({ ...roles, [key]: e.target.value })}>
        <option value="">{emptyLabel}</option>
        {readyModels.map((m) => <option key={m.id} value={m.id}>{modelLabel(m)}</option>)}
      </select>
    </div>
  );

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Settings</h1>
            <p className="view-subtitle">Autonomy boundaries, quiet hours, AI models, and Kageha runtime diagnostics.</p>
          </div>
        </div>

        <TabBar
          label="Settings sections" active={subTab} onChange={onSubTabChange}
          items={[
            { id: "preferences", label: "Preferences", icon: <Sliders size={14} /> },
            { id: "models", label: "AI Models", icon: <Cpu size={14} /> },
            { id: "usage", label: "Usage & Cost", icon: <BarChart3 size={14} /> },
            { id: "runtime", label: "Runtime", icon: <Server size={14} /> },
          ]}
        />

        {subTab === "preferences" && (
          <div className="stack" style={{ gap: 16 }}>
          {mode === "hub" && (
            <Card
              title="Account & Sign-In Security"
              icon={<Shield size={16} />}
              desc="Sign in on any browser or device with your handle and password, pair another device with a 5-minute link, or sign out other sessions."
              right={sec ? (
                <div className="row" style={{ gap: 6 }}>
                  <span className="pill mono">@{sec.slug}</span>
                  <span className={`pill ${sec.has_password ? "ok" : "warn"}`}>
                    {sec.has_password ? "Password set" : "No password yet"}
                  </span>
                </div>
              ) : undefined}
            >
              {!sec ? (
                <p className="muted" style={{ margin: 0 }}>{secErr || "Loading account security…"}</p>
              ) : (
                <div className="stack" style={{ gap: 14 }}>
                  <form
                    className="stack"
                    style={{ gap: 10 }}
                    onSubmit={(e) => {
                      e.preventDefault();
                      if ((sec.has_password && !curPw) || newPw.length < 8 || newPw !== confirmPw) return;
                      void run("auth_pw", async () => {
                        const res = await apiSend<{ ok: boolean; has_password: boolean; revoked_sessions: number }>("/api/desk/auth/password", "POST", {
                          ...(sec.has_password ? { current_password: curPw } : {}),
                          new_password: newPw,
                          revoke_others: revokeOthersOnPw,
                        });
                        const wasSet = sec.has_password;
                        resetPwF({ cur: "", next: "", conf: "", revokeOthers: false });
                        await loadSecurity();
                        await onUpdated();
                        const revokedNote = res.revoked_sessions > 0 ? ` Signed out ${res.revoked_sessions} other ${res.revoked_sessions === 1 ? "session" : "sessions"}.` : "";
                        onNotice(`${wasSet ? "Password updated." : "Password set."}${revokedNote}`);
                      });
                    }}
                  >
                    <strong style={{ fontSize: 13 }}>{sec.has_password ? "Change Password" : "Set Password"}</strong>
                    {sec.has_password && (
                      <div style={{ maxWidth: 360 }}>
                        <FieldList f={pwF} set={setPwF} specs={[{ k: "cur", id: "sec-cur-pw", l: "Current Password", t: "password", ph: "Enter current password", autoComplete: "current-password" }]} />
                      </div>
                    )}
                    <div className="grid-2">
                      <FieldList f={pwF} set={setPwF} specs={[
                        { k: "next", id: "sec-new-pw", l: "New Password (min 8 chars)", t: "password", ph: "At least 8 characters", autoComplete: "new-password", minLength: 8 },
                        { k: "conf", id: "sec-conf-pw", l: "Confirm Password", t: "password", ph: "Re-enter new password", autoComplete: "new-password", minLength: 8 },
                      ]} />
                    </div>
                    {newPw.length > 0 && newPw.length < 8 && <div className="subtle" style={{ color: "var(--warn)" }}>Password must be at least 8 characters ({newPw.length}/8).</div>}
                    {newPw.length >= 8 && confirmPw.length > 0 && newPw !== confirmPw && <div className="subtle" style={{ color: "var(--warn)" }}>Passwords do not match.</div>}
                    <FieldList f={pwF} set={setPwF} specs={[{ k: "revokeOthers", l: "Sign out all other devices", t: "checkbox", def: false }]} />
                    <div>
                      <button
                        type="submit"
                        className="btn primary sm"
                        disabled={busy !== null || (sec.has_password && !curPw) || newPw.length < 8 || newPw !== confirmPw}
                      >
                        <Lock size={13} /> {busy === "auth_pw" ? "Saving…" : sec.has_password ? "Update Password" : "Set Password"}
                      </button>
                    </div>
                  </form>

                  <div className="subcard stack" style={{ marginTop: 0, gap: 10 }}>
                    <div className="between">
                      <div>
                        <strong style={{ fontSize: 13 }}>Pair Another Device</strong>
                        <div className="subtle">Sign in on your phone or another browser without typing a password.</div>
                      </div>
                      <button
                        type="button"
                        className="btn sm"
                        disabled={busy !== null}
                        onClick={() => void run("auth_pair", async () => {
                          const res = await apiSend<PairCodeReceipt>("/api/desk/auth/pair-code", "POST");
                          setPairCode(res);
                        }, "Generated a 5-minute pairing link.")}
                      >
                        <KeyRound size={13} /> {busy === "auth_pair" ? "Generating…" : "Generate 5-Min Pair Link"}
                      </button>
                    </div>
                    {pairCode && (
                      <div className="stack" style={{ gap: 6 }}>
                        <div className="subtle" style={{ fontSize: 12 }}>One-time pairing link</div>
                        <CopyRow text={pairCode.pair_url} label="pairing link" onNotice={onNotice} />
                        <div className="subtle" style={{ fontSize: 12 }}>Pairing code</div>
                        <CopyRow text={pairCode.code} label="pairing code" strong onNotice={onNotice} />
                        <div className="subtle" style={{ fontSize: 12 }}>
                          Valid for 5 minutes · single-use
                          {pairCode.expires_at ? ` · expires ${new Date(toMs(pairCode.expires_at)).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}` : ""}
                        </div>
                      </div>
                    )}
                  </div>

                  <div className="subcard stack" style={{ marginTop: 0, gap: 8 }}>
                    <div className="between">
                      <div>
                        <strong style={{ fontSize: 13 }}>Active Sessions</strong>
                        <div className="subtle tabular">{sec.active_sessions} active {sec.active_sessions === 1 ? "session" : "sessions"}</div>
                      </div>
                      <button
                        type="button"
                        className="btn danger sm"
                        disabled={busy !== null || sec.active_sessions <= 1}
                        onClick={() => void run("auth_revoke_others", async () => {
                          const res = await apiSend<{ ok: boolean; revoked: number }>("/api/desk/auth/sessions/revoke-others", "POST");
                          await loadSecurity();
                          onNotice(res.revoked > 0 ? `Signed out ${res.revoked} other ${res.revoked === 1 ? "device" : "devices"}.` : "No other active sessions to sign out.");
                        })}
                      >
                        {busy === "auth_revoke_others" ? "Signing out…" : "Sign Out Other Devices"}
                      </button>
                    </div>
                    {Array.isArray(sec.sessions) && sec.sessions.length > 0 && (
                      <div className="stack" style={{ gap: 0 }}>
                        {sec.sessions.map((s) => (
                          <div className="list-item between" key={s.id} style={{ padding: "8px 0" }}>
                            <div className="row" style={{ gap: 6 }}>
                              <code style={{ fontSize: 12 }}>{s.id.slice(0, 12)}</code>
                              {s.is_current && <span className="pill accent">This device</span>}
                            </div>
                            <div className="subtle tabular">
                              Last active {fmtSessionSeen(s.last_seen_at)}
                              {s.expires_at ? ` · expires ${new Date(toMs(s.expires_at)).toLocaleDateString()}` : ""}
                            </div>
                          </div>
                        ))}
                      </div>
                    )}
                  </div>
                </div>
              )}
            </Card>
          )}
          {effTenant && (
          <>
          <form className="stack" style={{ gap: 16 }} onSubmit={(e) => {
            e.preventDefault();
            const submitted = { ...tenantDraft };
            const keys = Object.keys(submitted) as Array<keyof Overview["tenant"]>;
            if (!keys.length) return;
            void run("prefs", async () => {
              const payload: Record<string, unknown> = {};
              for (const k of keys) payload[k] = submitted[k];
              if ("autonomy" in submitted) {
                const baseline = autonomyBaselineRef.current || overview?.tenant.autonomy;
                if (baseline) payload.expected_autonomy = baseline;
              }
              try {
                const res = await apiSend<{
                  autonomy?: string; permissions_synced?: boolean; permissions_sync_error?: string;
                }>("/api/desk/settings", "PUT", payload);
                setOverview((prev) => (prev ? { ...prev, tenant: { ...prev.tenant, ...submitted } } : prev));
                setTenantDraft((prev) => {
                  const next = { ...prev };
                  for (const k of keys) {
                    if (next[k] === submitted[k]) delete next[k];
                  }
                  if (!("autonomy" in next)) autonomyBaselineRef.current = null;
                  return next;
                });
                await onUpdated();
                if ("autonomy" in payload && res?.permissions_synced !== true) {
                  const errText = res?.permissions_sync_error || "Runtime did not confirm permission sync.";
                  setPermSyncWarn({ autonomy: res?.autonomy || String(payload.autonomy || autonomy), error: errText });
                  onError(`Preferences saved locally, but runtime permission sync failed: ${errText}`);
                } else {
                  if (res?.permissions_synced === true) setPermSyncWarn(null);
                  onNotice("Preferences saved.");
                }
              } catch (err: any) {
                if (err instanceof ApiError && err.status === 409) {
                  autonomyBaselineRef.current = null;
                  setTenantDraft((prev) => { const next = { ...prev }; delete next.autonomy; return next; });
                  await onUpdated();
                }
                throw err;
              }
            });
          }}>
            {permSyncWarn && (
              <div className="banner" role="alert">
                <div className="banner-left">
                  <span>Saved locally, but Kageha runtime permission sync for <strong>{permSyncWarn.autonomy}</strong> failed ({permSyncWarn.error}).</span>
                </div>
                <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => void run("prefs_sync", async () => {
                  const res = await apiSend<{ autonomy?: string; permissions_synced?: boolean; permissions_sync_error?: string }>("/api/desk/settings", "PUT", { sync_only: true });
                  if (res?.permissions_synced !== true) {
                    const msg = res?.permissions_sync_error || "Runtime did not confirm permission sync";
                    setPermSyncWarn({ autonomy: res?.autonomy || permSyncWarn.autonomy, error: msg });
                    throw new Error(`Permission sync failed again: ${msg}`);
                  }
                  setPermSyncWarn(null);
                  await onUpdated();
                }, "Runtime permissions synchronized.")}>{busy === "prefs_sync" ? "Retrying…" : "Retry Sync"}</button>
              </div>
            )}
            <Card title="Assistant Autonomy" icon={<Sparkles size={16} />} desc="Choose how independently Yori works. Real external-world safety gates stay enforced in every mode.">
              <div className="autonomy-grid">
                {AUTONOMY.map((opt) => (
                  <button key={opt.id} type="button" disabled={busy === "prefs"} className={`autonomy-option ${autonomy === opt.id ? "selected" : ""}`} onClick={() => setTenant({ autonomy: opt.id })}>
                    <div className="between" style={{ width: "100%" }}>
                      <span className="row" style={{ gap: 7, fontWeight: 650 }}><span style={{ color: autonomy === opt.id ? "var(--accent)" : "var(--ink-secondary)" }}>{opt.icon}</span>{opt.title}</span>
                      {opt.badge && <span className="pill accent">{opt.badge}</span>}
                    </div>
                    <span className="subtle" style={{ lineHeight: 1.45 }}>{opt.desc}</span>
                  </button>
                ))}
              </div>
            </Card>

            <Card title="Quiet Hours & Daily Brief" icon={<Moon size={16} />} right={<span className="pill tabular">{formatHour12(qStart)} – {formatHour12(qEnd)}</span>} desc="Proactive messages pause during quiet hours; overdue or stale reminders are flagged honestly once your day resumes.">
              <div className="hours-bar" aria-label="24-hour quiet hours preview">
                {HOURS_24.map((h) => <div key={h} className={`hours-cell ${dHour === h ? "digest" : isQuiet(h, qStart, qEnd) ? "quiet" : ""}`} title={`${formatHour12(h)} — ${dHour === h ? "Daily Brief" : isQuiet(h, qStart, qEnd) ? "Quiet Hours" : "Active"}`} />)}
              </div>
              <div className="hours-legend" style={{ marginBottom: 16 }}>{["12 AM", "6 AM", "12 PM", "6 PM", "11 PM"].map((t) => <span key={t}>{t}</span>)}</div>
              <div className="grid-2">
                <div className="field"><label htmlFor="s-tz">Timezone (governs schedules &amp; quiet hours)</label><input id="s-tz" disabled={busy === "prefs"} value={effTenant.timezone} onChange={(e) => setTenant({ timezone: e.target.value })} /></div>
                <div className="grid-3">
                  {([
                    ["s-qs", "Quiet Start", qStart, false, (v: string) => setTenant({ quiet_start: Number(v) })],
                    ["s-qe", "Quiet End", qEnd, false, (v: string) => setTenant({ quiet_end: Number(v) })],
                    ["s-dh", "Brief Hour", dHour ?? "", true, (v: string) => setTenant({ digest_hour: v === "" ? null : Number(v) })],
                  ] as const).map(([id, label, v, allowOff, onCh]) => (
                    <div className="field" key={id}>
                      <label htmlFor={id}>{label}</label>
                      <select id={id} disabled={busy === "prefs"} value={v} onChange={(e) => onCh(e.target.value)}>
                        {allowOff && <option value="">Off</option>}
                        {HOURS_24.map((h) => <option key={h} value={h}>{formatHour12(h)}</option>)}
                      </select>
                    </div>
                  ))}
                </div>
              </div>
              <div className="field" style={{ marginTop: 16, maxWidth: 320 }}>
                <label htmlFor="s-undo">Proactive Undo Grace Window</label>
                <select id="s-undo" disabled={busy === "prefs"} value={undoMs} onChange={(e) => setTenant({ undo_grace_ms: Number(e.target.value) })}>
                  {UNDO_OPTIONS.map(([ms, label]) => <option key={ms} value={ms}>{label}</option>)}
                </select>
                <span className="subtle" style={{ fontSize: 12 }}>Holds proactive messages briefly so you can reply <code>undo</code> or cancel in Desk before send. Never holds direct replies or approvals.</span>
              </div>
              <div className="row" style={{ marginTop: 16 }}>
                <button type="submit" className="btn primary" disabled={busy !== null || !hasUnsavedPrefs}>{busy === "prefs" ? "Saving…" : "Save Preferences"}</button>
                {hasUnsavedPrefs && <button type="button" className="btn ghost sm" disabled={busy === "prefs"} onClick={() => { autonomyBaselineRef.current = null; setTenantDraft({}); }}>Discard changes</button>}
              </div>
            </Card>

            <Card title="iOS Shortcut & Quick Capture" icon={<Smartphone size={16} />} desc="Send text from your iPhone, Action Button, Share Sheet, or Watch straight into Yori with a revocable capture token." right={(
              <div className="row">
                <span className={`pill ${capture?.active ? "ok" : ""}`}>{capture?.active ? `Active since ${capture.created_at ? new Date(capture.created_at).toLocaleString() : "unknown"}` : "Not set up"}</span>
                {capture && !capture.public_url_is_https && <button type="button" className="btn sm" style={{ borderColor: "var(--warn)", color: "var(--warn)" }} onClick={onOpenTunnel}>Needs public HTTPS — Open Tunnel</button>}
              </div>
            )}>
              <div className="row" style={{ marginBottom: 12 }}>
                <button type="button" className="btn primary sm" disabled={busy !== null} onClick={() => run("cap_mint", async () => {
                  const res = await apiSend<CaptureTokenMint>("/api/desk/capture/token", "POST");
                  setCapture({ ...res, active: true }); setCaptureToken(res.token);
                }, capture?.active ? "Capture token rotated; the previous token no longer works." : "Capture token generated.")}>{capture?.active ? "Rotate token" : "Generate token"}</button>
                {capture?.active && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("cap_revoke", async () => {
                  await apiSend("/api/desk/capture/token", "DELETE");
                  setCaptureToken(null); setCapture(await api<CaptureTokenStatus>("/api/desk/capture/token"));
                }, "Capture token revoked.")}>Revoke</button>}
              </div>
              {captureToken && capture && (
                <div className="stack" style={{ gap: 8, marginBottom: 12 }}>
                  <span className="subtle" style={{ fontSize: 12 }}>Shown once — copy it now; it is not stored in this browser.</span>
                  <CopyRow text={captureToken} label="capture token" onNotice={onNotice} />
                  <CopyRow text={capture.capture_url} label="capture URL" onNotice={onNotice} />
                  <CopyRow text={captureCurl} label="curl command" onNotice={onNotice} />
                </div>
              )}
              {capture?.active && !captureToken && <div className="subtle" style={{ fontSize: 12, marginBottom: 12 }}>Token hidden. Rotate to mint a new one. Endpoint: <code>{capture.capture_url}</code></div>}
              <details>
                <summary className="subtle" style={{ cursor: "pointer", fontSize: 12.5 }}>Apple Shortcuts recipe</summary>
                <ol className="subtle" style={{ fontSize: 12.5, lineHeight: 1.5, margin: "8px 0 0", paddingLeft: 18 }}>{SHORTCUT_STEPS.map((s) => <li key={s}>{s}</li>)}</ol>
              </details>
              <p className="subtle" style={{ fontSize: 12, margin: "12px 0 0" }}>Captured items are fenced as untrusted (cannot run <code>approve</code> or <code>stop</code>). Receipts confirm received, not done.</p>
            </Card>
          </form>

            <Card title="Chief of Staff · Specialist Staff" icon={<Sparkles size={16} />} desc="Bounded, read-only specialists Yori can consult on demand. Permissions are locked server-side." right={staffData ? <span className="pill tabular">{staffData.staff.length} hired</span> : undefined}>
              {!kagehaReachable ? (
                <p className="subtle" style={{ margin: 0 }}>Connect Kageha in Runtime settings to manage specialist staff.</p>
              ) : staffErr ? (
                <p className="subtle" style={{ margin: 0 }}>{staffErr}</p>
              ) : (
                <div className="stack" style={{ gap: 12 }}>
                  <div className="row" style={{ gap: 6, flexWrap: "wrap" }}>
                    {(staffData?.presets || []).map((p) => {
                      const hired = staffData?.staff.some((s) => s.id === p.id);
                      return (
                        <button key={p.id} type="button" className={`btn sm ${hired ? "ghost" : ""}`} disabled={busy !== null || Boolean(hired)} title={hired ? `${p.label} is already hired` : p.summary} onClick={() => run(`staff_preset_${p.id}`, async () => {
                          await apiSend(`/api/desk/staff/${encodeURIComponent(p.id)}`, "PUT", { name: p.label, description: p.summary, system_prompt: p.default_prompt, preset: p.id });
                          await loadStaff();
                        }, `Hired ${p.label} (read-only).`)}>
                          {hired ? `✓ ${p.label}` : `+ Add ${p.label}`}
                        </button>
                      );
                    })}
                  </div>
                  <div className="row" style={{ gap: 8 }}>
                    <input type="text" value={hirePrompt} onChange={(e) => setHirePrompt(e.target.value)} placeholder="Hire custom staff in one sentence (e.g. compare refundable flights, never book)…" aria-label="Describe custom staff role" style={{ flex: 1 }} />
                    <button type="button" className="btn sm" disabled={busy !== null || !hirePrompt.trim()} onClick={() => run("staff_draft", async () => {
                      const res = await apiSend<{ draft: { description: string; system_prompt: string } }>("/api/desk/staff/draft", "POST", { prompt: hirePrompt.trim() });
                      const rawSlug = hirePrompt.trim().toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "").slice(0, 28) || "specialist";
                      const slug = rawSlug === "main" || rawSlug === "draft" ? `${rawSlug}-staff` : rawSlug;
                      setHireDraft({ id: slug, name: hirePrompt.trim().slice(0, 48), description: res.draft.description, system_prompt: res.draft.system_prompt, preset: "skeptic" });
                    })}>{busy === "staff_draft" ? "Drafting…" : "Draft Role"}</button>
                  </div>
                  {hireDraft && (() => {
                    const isEdit = hireDraft.expected_revision != null;
                    const lockedCanonical = isEdit && Boolean(staffData?.presets.some((p) => p.id === hireDraft.id));
                    const preset = staffData?.presets.find((p) => p.id === hireDraft.preset) || staffData?.presets[0];
                    return (
                      <div className="subcard stack" style={{ gap: 8, borderColor: "var(--accent)" }}>
                        {isEdit && <div className="subtle" style={{ fontSize: 11.5 }}>Editing <strong>{hireDraft.id}</strong> (rev {hireDraft.expected_revision}) · fails safely if modified elsewhere.</div>}
                        <div className="grid-2" style={{ gap: 8 }}>
                          <div className="field"><label>Name</label><input value={hireDraft.name} onChange={(e) => setHireDraft({ ...hireDraft, name: e.target.value })} /></div>
                          <div className="field">
                            <label>Locked Capability Preset</label>
                            <select value={hireDraft.preset} disabled={lockedCanonical} onChange={(e) => setHireDraft({ ...hireDraft, preset: e.target.value })}>
                              {(staffData?.presets || []).map((p) => <option key={p.id} value={p.id}>{p.label}</option>)}
                            </select>
                          </div>
                        </div>
                        {!isEdit && (
                          <div className="field">
                            <label>Staff ID (lowercase slug)</label>
                            <input value={hireDraft.id} onChange={(e) => setHireDraft({ ...hireDraft, id: e.target.value.toLowerCase().replace(/[^a-z0-9_-]/g, "") })} />
                          </div>
                        )}
                        {preset && <div className="grid-2" style={{ gap: 8, fontSize: 12 }}><div><strong style={{ color: "var(--success)" }}>Can:</strong> {preset.can.join(" · ")}</div><div><strong style={{ color: "var(--warn)" }}>Cannot:</strong> {preset.cannot.join(" · ")}</div></div>}
                        <div className="field"><label>{isEdit ? "Instructions" : "Drafted Instructions"} (model cannot change permissions)</label><textarea rows={3} value={hireDraft.system_prompt} onChange={(e) => setHireDraft({ ...hireDraft, system_prompt: e.target.value })} /></div>
                        <div className="row" style={{ gap: 8 }}>
                          <button type="button" className="btn primary sm" disabled={busy !== null || !hireDraft.id.trim()} onClick={() => run("staff_hire", async () => {
                            try {
                              await apiSend(`/api/desk/staff/${encodeURIComponent(hireDraft.id)}`, "PUT", hireDraft);
                              setHireDraft(null); if (!isEdit) setHirePrompt("");
                            } finally { await loadStaff(); }
                          }, `${isEdit ? "Saved" : "Hired"} ${hireDraft.name} (read-only).`)}>{isEdit ? "Save Changes" : "Hire Staff"}</button>
                          <button type="button" className="btn ghost sm" onClick={() => setHireDraft(null)}>Cancel</button>
                        </div>
                      </div>
                    );
                  })()}
                  {staffData && staffData.staff.length > 0 && (
                    <div className="stack" style={{ gap: 6 }}>
                      {staffData.staff.map((s) => (
                        <div className="subcard between" key={s.id} style={{ gap: 10 }}>
                          <div style={{ minWidth: 0 }}>
                            <div className="row" style={{ gap: 6 }}><strong style={{ fontSize: 13 }}>{s.name}</strong><span className="pill" style={{ fontSize: 10.5 }}>{s.preset}</span>{s.read_only && <span className="pill ok" style={{ fontSize: 10.5 }}>Read only</span>}</div>
                            {s.description && <div className="subtle" style={{ fontSize: 12, marginTop: 2 }}>{s.description}</div>}
                          </div>
                          <div className="row" style={{ gap: 4, flexShrink: 0 }}>
                            {s.preset !== "custom" && s.revision != null && (
                              <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => setHireDraft({ id: s.id, name: s.name, description: s.description, system_prompt: s.system_prompt, preset: s.preset, expected_revision: s.revision! })}>Edit</button>
                            )}
                            <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => { if (!window.confirm(`Remove specialist "${s.name}"?`)) return; void run(`staff_del_${s.id}`, async () => {
                              const q = s.revision != null ? `?expected_revision=${encodeURIComponent(String(s.revision))}` : "";
                              try {
                                await apiSend(`/api/desk/staff/${encodeURIComponent(s.id)}${q}`, "DELETE");
                                if (hireDraft?.id === s.id) setHireDraft(null);
                              } finally { await loadStaff(); }
                            }, `Removed ${s.name}.`); }}>Remove</button>
                          </div>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              )}
            </Card>
          </>
          )}
          </div>
        )}

        {subTab === "models" && (
          <div className="stack" style={{ gap: 16 }}>
            {mode === "hub" && managedProxy?.enabled && (
                <Card
                  title="Hub Managed AI"
                  icon={<Sparkles size={16} />}
                  right={<span className="pill ok">Included</span>}
                  desc="Ready-to-use AI models provided by this Hub. You can also connect your own personal BYOK API keys below anytime."
                >
                  <div className="stack" style={{ gap: 10 }}>
                    {Array.isArray(managedProxy.models) && managedProxy.models.length > 0 && (
                      <div className="row" style={{ gap: 6, flexWrap: "wrap" }}>
                        {managedProxy.models.map((m) => <span className="pill mono" key={m}>{m}</span>)}
                      </div>
                    )}
                    <div className="subcard stack" style={{ marginTop: 0, gap: 10 }}>
                      <QuotaMeter label="Daily AI Quota" used={managedProxy.llm_used_today} limit={managedProxy.llm_daily_limit} />
                      {managedProxy.search_enabled && <QuotaMeter label="Daily Web Search Quota" used={managedProxy.search_used_today} limit={managedProxy.search_daily_limit} />}
                    </div>
                  </div>
                </Card>
            )}
            {!kagehaReachable ? (
              <div className="card between" style={{ gap: 12 }}>
                <div>
                  <div className="card-title"><Server size={16} style={{ color: "var(--warn)" }} /> Kageha Runtime Required</div>
                  <p className="muted" style={{ margin: "4px 0 0" }}>Connect your Kageha runtime first to add API keys, sign in with Codex, or configure local models.</p>
                </div>
                <button type="button" className="btn primary sm" onClick={() => onSubTabChange("runtime")}>Open Runtime Settings <ArrowRight size={13} /></button>
              </div>
            ) : (
              <>
                {vaultLocked && (
                  <div className="card between" style={{ borderColor: "var(--warn)" }}>
                    <div><div className="card-title"><Lock size={16} style={{ color: "var(--warn)" }} /> Kageha Vault Locked</div><div className="muted">Unlock Kageha's vault to load saved models &amp; keys.</div></div>
                    <button type="button" className="btn primary" disabled={busy !== null} onClick={() => run("unlock", async () => { await postSetup("unlock"); setLocalVaultLocked(false); await loadSetup(); await onUpdated(); }, "Vault unlocked.")}>Unlock Vault</button>
                  </div>
                )}
                {channelModels.length > 0 && <div className="banner"><span><code>YORI_CHANNEL_MODELS={channelModels.join(",")}</code> overrides the default model for channel turns.</span></div>}
                {envKeys.length > 0 && <div className="subcard subtle" style={{ fontSize: 12.5 }}>Environment keys detected for local runtime: <code>{envKeys.join(", ")}</code> (keys saved below are stored in Kageha’s encrypted vault).</div>}

                <Card title="Active Model" icon={<Cpu size={16} />} right={(
                  <div className="row">
                    <span className={`pill ${readyModels.length ? "ok" : "warn"} tabular`}>{readyModels.length} ready</span>
                    {readyModels.length > 0 && <button type="button" className="btn primary sm" onClick={onGoDesk}>Start Chatting <ArrowRight size={13} /></button>}
                    <button type="button" className="btn ghost sm" onClick={() => { void loadSetup(); if (mode === "hub") void loadManagedProxy(); }} disabled={busy !== null}><RefreshCw size={13} className={busy === "load" ? "spin" : ""} /> Reload</button>
                  </div>
                )}>
                  {!readyModels.length ? (
                    <p className="muted" style={{ margin: 0 }}>No ready models yet. Connect an API key, ChatGPT Codex sign-in, or local/OpenRouter endpoint below.</p>
                  ) : (
                    <form className="stack" onSubmit={(e) => { e.preventDefault(); void run("roles", async () => { await postSetup("roles", roles); await loadSetup(); await onUpdated(); }, "Saved model roles."); }}>
                      {roleSelect("default", "Default Model", "Auto (Kageha default ladder)")}
                      <details>
                        <summary className="subtle" style={{ cursor: "pointer", fontSize: 12.5 }}>Advanced role routing (Planner, Worker, Router)</summary>
                        <div className="grid-3" style={{ marginTop: 10 }}>{roleSelect("planner", "Planner Role", "Same as default")}{roleSelect("worker", "Worker Role", "Same as default")}{roleSelect("route", "Router Role (fast)", "Same as default")}</div>
                      </details>
                      <div className="between" style={{ flexWrap: "wrap", gap: 10 }}>
                        <div className="row">
                          <button type="submit" className="btn primary" disabled={busy !== null}>{busy === "roles" ? "Saving…" : "Save Model Selection"}</button>
                          <button type="button" className="btn" disabled={busy !== null} onClick={() => run("test_m", async () => {
                            const target = roles.default || readyModels[0]?.id || "";
                            const t0 = performance.now();
                            const res = await postSetup("test", { model_id: target, make_default: false, detailed: true });
                            const ms = Math.round(performance.now() - t0);
                            const ok = res.ok === true;
                            setTestReceipt({ ok, model: res.model_id || target, detail: ok ? (res.message || "OK") : (res.error || "Test did not confirm ok=true"), ms });
                            (ok ? onNotice : onError)(ok ? `Model OK: ${res.model_id || target} (${ms}ms).` : `Model test failed: ${res.error || "check key"}`);
                          })}>{busy === "test_m" ? "Testing…" : "Test Live"}</button>
                        </div>
                        <div className="row">
                          {([["Images", imageState, "Requires a ready image media provider"], ["Video", videoState, "Requires a ready video media provider"], ["Vision", visionState, "Requires a ready model reporting vision capability"]] as const).map(([lbl, st, tip]) => (
                            <span key={lbl} title={tip} className={`pill ${st === "ready" ? "ok" : st === "off" ? "warn" : ""}`}>{lbl}: {st === "ready" ? "Ready" : st === "off" ? "Off" : "Unknown"}</span>
                          ))}
                        </div>
                      </div>
                      {testReceipt && (
                        <div className="subcard between" style={{ borderColor: testReceipt.ok ? "var(--success)" : "var(--warn)" }}>
                          <span style={{ fontSize: 12.5 }}><strong>{testReceipt.ok ? "Verified" : "Test failed"}</strong> · <code>{testReceipt.model}</code>{testReceipt.ms ? ` (${testReceipt.ms}ms)` : ""}: {testReceipt.detail}</span>
                          <button type="button" className="btn ghost sm" onClick={() => setTestReceipt(null)}>Dismiss</button>
                        </div>
                      )}
                    </form>
                  )}
                </Card>

                <div className="grid-2" style={{ alignItems: "start" }}>
                  <Card title="Provider API Keys" icon={<KeyRound size={16} />} right={<a className="btn ghost sm" href={PROVIDERS[provider].consoleUrl} target="_blank" rel="noreferrer">Get Key <ExternalLink size={12} /></a>}>
                    <div className="row" style={{ marginBottom: 12 }}>
                      {(Object.keys(PROVIDERS) as BuiltinProvider[]).map((id) => (
                        <button key={id} type="button" className={`btn sm ${provider === id ? "primary" : ""}`} onClick={() => { setProvider(id); set("apiKey", ""); setKeyResult(null); }}>
                          {PROVIDERS[id].label}{isReady(id) && <Check size={12} />}
                        </button>
                      ))}
                    </div>
                    <form className="stack" onSubmit={(e) => {
                      e.preventDefault();
                      const key = val("apiKey").trim();
                      if (!key) return;
                      setKeyResult(null);
                      void run("key", async () => {
                        const outcomes: Array<{ label: string; ok: boolean; detail?: string }> = [];
                        const wantVerify = Boolean(f.verifyKey);
                        const keyRes = await postSetup<{ ok?: boolean; verified?: boolean; ready?: boolean; error?: string }>("key", {
                          provider, api_key: key, verify: wantVerify && PROVIDERS[provider].inlineVerify,
                        });
                        if (keyRes?.ok !== true) {
                          throw new Error(keyRes?.error || `Kageha did not confirm saving ${PROVIDERS[provider].label} key`);
                        }
                        outcomes.push({ label: `${PROVIDERS[provider].label} key saved in vault`, ok: true });
                        setKeyResult([...outcomes]);
                        set("apiKey", "");
                        let latest: ProviderSetup | null = null;
                        try {
                          latest = await api<ProviderSetup>("/api/desk/kageha/provider-setup");
                          applySetup(latest);
                        } catch (err: any) {
                          outcomes.push({ label: "Provider setup refresh failed", ok: false, detail: err.message });
                        }
                        if (provider === "gemini") {
                          if (wantVerify) {
                            const gModel = (latest?.models || []).find((m) => m.provider === "gemini" && m.ready)?.id;
                            if (gModel) {
                              try {
                                const tr = await postSetup("test", { model_id: gModel, make_default: false, detailed: true });
                                outcomes.push(tr.ok === true
                                  ? { label: `Chat verified (${gModel})`, ok: true }
                                  : { label: "Chat verification failed", ok: false, detail: tr.error || "Key saved, but test did not confirm ok=true." });
                              } catch (err: any) {
                                outcomes.push({ label: "Chat verification failed", ok: false, detail: err.message });
                              }
                            } else {
                              outcomes.push({ label: "Chat verification unavailable", ok: false, detail: "No ready Gemini chat model returned yet — test manually above." });
                            }
                          }
                          if (f.enableGeminiMedia !== false) {
                            try {
                              await postSetup("gemini-images", { api_key: key });
                              outcomes.push({ label: "Gemini image & video enabled", ok: true });
                            } catch (err: any) {
                              outcomes.push({ label: "Gemini media setup failed", ok: false, detail: err.message });
                            }
                          }
                        } else if (wantVerify) {
                          const confirmed = keyRes?.ok === true && keyRes?.verified !== false && (keyRes?.ready !== false);
                          outcomes.push(confirmed
                            ? { label: "Connection verified", ok: true }
                            : { label: "Verification unconfirmed", ok: false, detail: keyRes?.error || "Provider response did not confirm ok=true; click Test Live above." });
                        }
                        setKeyResult([...outcomes]);
                        await onUpdated();
                      });
                    }}>
                      <FieldList f={f} set={set} specs={[
                        { k: "apiKey", l: `${PROVIDERS[provider].label} API Key`, t: "password", ph: PROVIDERS[provider].placeholder, saved: isReady(provider) },
                        { k: "verifyKey", l: provider === "gemini" ? "Test live chat connection after saving" : "Verify key and auto-select default", t: "checkbox", def: true },
                        { k: "enableGeminiMedia", l: "Also enable Gemini image & video generation", t: "checkbox", def: true, when: provider === "gemini" },
                      ]} />
                      <button type="submit" className="btn primary sm" disabled={busy !== null || !val("apiKey").trim()}>
                        {busy === "key" ? (f.verifyKey ? "Saving & Verifying…" : "Saving…") : `Save ${PROVIDERS[provider].label} Key`}
                      </button>
                    </form>
                    {keyResult && (
                      <div className="subcard stack" style={{ marginTop: 10, gap: 4 }}>
                        {keyResult.map((o) => (
                          <div key={o.label} className="row" style={{ gap: 6, fontSize: 12.5 }}>
                            <span className={`pill ${o.ok ? "ok" : "warn"}`}>{o.ok ? "OK" : "Check"}</span>
                            <span>{o.label}{o.detail ? ` — ${o.detail}` : ""}</span>
                          </div>
                        ))}
                      </div>
                    )}
                    <div className="subcard between" style={{ marginTop: 14 }}>
                      <div>
                        <strong style={{ fontSize: 13 }}>ChatGPT Codex Sign-In</strong>
                        <div className="subtle">
                          {isReady("openai-codex-app")
                            ? "Connected via ChatGPT subscription"
                            : mode === "hub"
                              ? "Use your ChatGPT Plus / Pro subscription via one-time device code"
                              : "Use your ChatGPT Plus / Pro subscription"}
                        </div>
                      </div>
                      <div className="row">
                        <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("codex_in", async () => {
                          const r = await postSetup<{ authorization_url?: string; verification_url?: string; user_code?: string; mode?: string }>(
                            "codex/login",
                            mode === "hub" ? { device_auth: true } : {},
                          );
                          if (r.user_code && (r.verification_url || r.authorization_url)) {
                            setCodexDevice({ verification_url: r.verification_url || r.authorization_url || "", user_code: r.user_code });
                            setCodexUrl(null);
                            onNotice("Enter the one-time code on OpenAI to finish Codex sign-in.");
                          } else if (r.authorization_url) {
                            setCodexUrl(r.authorization_url);
                            setCodexDevice(null);
                            window.open(r.authorization_url, "_blank", "noopener,noreferrer");
                            onNotice("Codex sign-in opened. Return here or click Refresh once authorized.");
                          }
                        })}>{isReady("openai-codex-app") ? "Reconnect" : "Sign In"}</button>
                        <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("codex_ref", async () => { applySetup(await postSetup<ProviderSetup>("codex/refresh")); setCodexUrl(null); setCodexDevice(null); await onUpdated(); }, "Refreshed Codex models.")}>Refresh</button>
                      </div>
                    </div>
                    {codexDevice && (
                      <div className="subcard stack" style={{ marginTop: 8, gap: 10 }}>
                        <div className="between">
                          <strong style={{ fontSize: 13 }}>Finish ChatGPT Sign-In</strong>
                          <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => void run("codex_cancel", async () => {
                            await apiSend("/api/desk/kageha/provider-setup/codex/login", "DELETE");
                            setCodexDevice(null);
                          }, "Cancelled Codex sign-in.")}>Cancel</button>
                        </div>
                        <div className="subtle">1. Copy this one-time device code, then click Open OpenAI Sign-In and paste it:</div>
                        <CopyRow text={codexDevice.user_code} label="Codex device code" strong onNotice={onNotice} />
                        <div className="row" style={{ justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
                          <a className="btn primary sm" href={codexDevice.verification_url} target="_blank" rel="noreferrer">
                            Open OpenAI Sign-In <ExternalLink size={12} />
                          </a>
                          <span className="subtle" style={{ fontSize: 12 }}>Waiting for OpenAI approval… auto-detects once complete</span>
                        </div>
                      </div>
                    )}
                    {codexUrl && !codexDevice && <div className="subcard between" style={{ marginTop: 8 }}><span className="subtle">Popup blocked?</span><a className="btn sm" href={codexUrl} target="_blank" rel="noreferrer">Open Codex Sign-In <ExternalLink size={12} /></a></div>}
                  </Card>

                  <Card title="Local / Custom Endpoint" icon={<Server size={16} />}>
                    <div className="row" style={{ marginBottom: 10 }}>
                      {PRESETS.map((p) => (
                        <button key={p.provider} type="button" className={`btn sm ${val("cProv") === p.provider ? "primary" : ""}`} onClick={() => { set("cProv", p.provider); set("cUrl", p.url); set("cProto", p.protocol); setDiscovered([]); setDiscFilter(""); }}>{p.label}</button>
                      ))}
                    </div>
                    <form className="stack" onSubmit={(e) => {
                      e.preventDefault();
                      if (!val("cProv").trim() || !val("cUrl").trim() || !val("cModel").trim()) return;
                      void run("cep", async () => {
                        await postSetup("connect", { provider_name: val("cProv").trim(), base_url: val("cUrl").trim(), protocol: val("cProto", "openai_compat"), api_key: val("cKey").trim(), model: val("cModel").trim() });
                        set("cKey", ""); await loadSetup(); await onUpdated();
                      }, `Connected ${val("cProv")}/${val("cModel")}.`);
                    }}>
                      <div className="grid-2">
                        <FieldList f={f} set={set} specs={[
                          { k: "cProv", l: "Provider", def: defaultCustomPreset.provider, ph: "Provider" },
                          { k: "cProto", l: "Protocol", t: "select", def: defaultCustomPreset.protocol, opts: [["openai_compat", "OpenAI Chat"], ["openai_responses", "OpenAI Responses"], ["anthropic_compat", "Anthropic Messages"]] },
                          { k: "cUrl", l: "Base URL", ph: defaultCustomPreset.url },
                          { k: "cKey", l: activePreset?.needsKey ? "API Key (required)" : "API Key (optional)", t: "password", ph: activePreset?.needsKey ? "sk-or-v1-..." : "Optional for local models" },
                        ]} />
                      </div>
                      <div className="row">
                        <input style={{ flex: 1 }} placeholder="Model ID (or click Discover)" {...inp("cModel")} />
                        <button type="button" className="btn sm" disabled={busy !== null || !val("cUrl").trim()} onClick={() => run("disc", async () => {
                          const r = await postSetup<{ models?: Array<{ id: string }> }>("discover", { base_url: val("cUrl").trim(), api_key: val("cKey").trim(), protocol: val("cProto", "openai_compat") });
                          const ids = (r.models || []).map((m) => m.id);
                          setDiscovered(ids);
                          if (ids.length && !val("cModel")) set("cModel", ids[0]);
                          onNotice(ids.length ? `Discovered ${ids.length} model(s).` : val("cProv") === "ollama" ? "No models returned — ensure `ollama serve` is running and pull a model (`ollama pull llama3.2`)." : "No models returned.");
                        })}>Discover</button>
                      </div>
                      {discovered.length > 8 && <input placeholder={`Filter ${discovered.length} discovered models…`} value={discFilter} onChange={(e) => setDiscFilter(e.target.value)} />}
                      {filteredDiscovered.length > 0 && <div className="row" style={{ flexWrap: "wrap" }}>{filteredDiscovered.slice(0, 12).map((id) => <button key={id} type="button" className={`btn sm ${val("cModel") === id ? "primary" : ""}`} onClick={() => set("cModel", id)}>{id}</button>)}</div>}
                      <button type="submit" className="btn primary sm" disabled={busy !== null || !val("cModel").trim() || (Boolean(activePreset?.needsKey) && !val("cKey").trim())}>Connect Endpoint</button>
                    </form>
                  </Card>
                </div>

                <Card title="Web Search & Media Generation" icon={<Sparkles size={16} />} desc="Optional web search backend and standalone Gemini key for image & video generation.">
                  <div className="grid-2">
                    {setup?.search?.options ? (
                      <div className="row">
                        <select style={{ flex: 1 }} {...inp("search", "auto")}>{setup.search.options.map((o) => <option key={o.id} value={o.id}>{o.label}{o.ready ? " ✓" : ""}</option>)}</select>
                        <button type="button" className="btn sm" onClick={() => run("s_save", () => postSetup("search", { backend: val("search", "auto") }), "Saved search backend.")}>Save Search</button>
                      </div>
                    ) : <span className="subtle">Web search uses Kageha’s automatic default.</span>}
                    <div className="row">
                      <input style={{ flex: 1 }} type="password" placeholder={geminiImg ? "Gemini media key connected (paste to replace)" : "Optional Gemini Image/Video key"} {...inp("gImgKey")} />
                      <button type="button" className="btn sm" disabled={!val("gImgKey").trim()} onClick={() => run("gimg", async () => { await postSetup("gemini-images", { api_key: val("gImgKey").trim() }); set("gImgKey", ""); await loadSetup(); await onUpdated(); }, "Saved Gemini Media key.")}>Save</button>
                    </div>
                  </div>
                </Card>
              </>
            )}
          </div>
        )}

        {subTab === "usage" && (
          <div className="stack" style={{ gap: 16 }}>
            {allowance?.configured && (
              <Card title="Managed Usage Allowance" icon={<Shield size={16} />} right={<span className={`pill ${allowance.depleted ? "danger" : "ok"}`}>{allowance.depleted ? "Allowance reached" : `$${(allowance.remaining_cents / 100).toFixed(2)} remaining`}</span>}>
                {pillRow([
                  [`Limit $${(allowance.limit_cents / 100).toFixed(2)} ${allowance.currency}`, ""],
                  [`Settled $${(allowance.settled_cents / 100).toFixed(2)}`, ""],
                  [`Reserved $${(allowance.reserved_cents / 100).toFixed(2)}`, ""],
                  allowance.blocked_count > 0 && [`${allowance.blocked_count} paused waiting for capacity`, "warn"],
                  allowance.missing_cost_count > 0 && [`${allowance.missing_cost_count} call(s) missing provider cost`, "warn"],
                ])}
                <div className="subcard between" style={{ gap: 12 }}>
                  <div>
                    <strong style={{ fontSize: 13 }}>Personal-provider fallback</strong>
                    <p className="muted" style={{ margin: "4px 0 0", fontSize: 12 }}>Yori never switches to your personal provider keys silently. Turn this on only if you want paused &amp; new work to continue on your own provider credentials when managed allowance is exhausted.</p>
                  </div>
                  <button
                    type="button" className={`btn sm ${allowance.personal_fallback_consent ? "primary" : ""}`} disabled={busy !== null}
                    onClick={() => void run("alw_consent", async () => {
                      const next = !allowance.personal_fallback_consent;
                      const res = await apiSend<any>("/api/desk/allowance/consent", "POST", { personal_fallback_consent: next });
                      setAllowance(res?.allowance ?? allowance);
                      onNotice(next ? "Personal-provider fallback enabled." : "Personal-provider fallback disabled.");
                    })}
                  >{allowance.personal_fallback_consent ? "Enabled" : "Disabled"}</button>
                </div>
              </Card>
            )}
            <Card title="Usage, Cache Hit & Cost" icon={<BarChart3 size={16} />} right={<button type="button" className="btn sm" disabled={busy !== null} onClick={() => void loadUsage(true)}><RefreshCw size={13} /> Sync</button>}>
              {usage?.summary ? (
                <>
                  {pillRow([
                    [`${usage.summary.task_count} ${usage.summary.task_count === 1 ? "task" : "tasks"} · ${usage.summary.total_model_calls} ${usage.summary.total_model_calls === 1 ? "call" : "calls"}`, ""],
                    [`Avg ${formatTokens(usage.summary.avg_input_tokens_per_task)} in / ${formatTokens(usage.summary.avg_output_tokens_per_task)} out`, ""],
                    [`Cache ${usage.summary.cache_hit_rate_pct != null ? `${usage.summary.cache_hit_rate_pct.toFixed(1)}%` : "n/a"}`, "ok"],
                    [`Cost ${formatUsd(usage.summary.total_cost_usd)}${usage.summary.total_cost_usd != null && usage.summary.unpriced_task_count > 0 ? ` (+${usage.summary.unpriced_task_count} unpriced)` : ""}`, ""],
                    usage.summary.wasted_input_tokens > 0 && [`Failed ${formatTokens(usage.summary.wasted_input_tokens)} in`, "warn"],
                  ])}
                  <div className="stack" style={{ gap: 0 }}>
                    {(usage.tasks || []).map((t: any) => (
                      <div className="list-item between" key={t.id}>
                        <span style={{ fontSize: 13 }}>{t.prompt_preview || "(empty)"}</span>
                        <span className="subtle tabular" style={{ fontSize: 12 }}>{t.model_calls}c{t.usage_partial ? "*" : ""} · {formatTokens(t.input_tokens)} in{t.cache_hit_pct != null ? ` (${Math.round(t.cache_hit_pct)}%)` : ""} · {formatTokens(t.output_tokens)} out · {formatUsd(t.cost_usd)}</span>
                      </div>
                    ))}
                  </div>
                </>
              ) : <p className="muted" style={{ margin: 0 }}>Loading…</p>}
            </Card>
          </div>
        )}

        {subTab === "runtime" && (
          <div className="stack" style={{ gap: 16 }}>
            <Card title="Kageha Runtime & Diagnostics" icon={<Server size={16} />} right={(
              <div className="row">
                <span className={`pill ${kagehaReachable ? "ok" : "danger"}`}>{kagehaReachable ? "Connected" : runtimeStateLabel(readiness?.runtime.state)}</span>
                <button type="button" className="btn sm" disabled={busy !== null} onClick={() => run("rt_retry", async () => { await onUpdated(); }, "Refreshed runtime status.")}><RefreshCw size={13} /> Retry</button>
              </div>
            )}>
              {pillRow([
                [`Mode: ${mode}`, ""],
                readiness?.runtime.source && [`Source: ${readiness.runtime.source}`, ""],
                readiness?.diagnostics?.browser_state && readiness.diagnostics.browser_state !== "n/a" && [`Browser: ${readiness.diagnostics.browser_state}`, readiness.diagnostics.browser_state === "running" ? "ok" : "warn"],
                kagehaMeta?.capabilities && [`Recovery API: ${kagehaMeta.capabilities.replay_protection ? "Active" : "Legacy"}`, kagehaMeta.capabilities.replay_protection ? "ok" : "warn"],
                kagehaMeta?.capabilities?.voice_delegation && ["Voice Delegation", "ok"],
                kagehaMeta?.capabilities?.disclosure_scoping && ["Disclosure Scoping", "ok"],
              ], 14)}
              {(runtimeProbeErr || readiness?.runtime.error) && (
                <div className="subcard" role="alert" style={{ borderColor: "var(--warn)", marginBottom: 14, fontSize: 12.5 }}>
                  <strong>Connection detail:</strong> {runtimeProbeErr || readiness?.runtime.error}
                </div>
              )}
              {!kagehaReachable && (
                <div className="subcard stack" style={{ marginBottom: 16, gap: 8 }}>
                  <strong style={{ fontSize: 13 }}>How to connect Kageha</strong>
                  <p className="muted" style={{ margin: 0, fontSize: 12.5 }}>
                    Yori delegates AI models, memory, and tool execution to <a href="https://github.com/veerupandey/kageha" target="_blank" rel="noreferrer">Kageha</a> over HTTP.
                    {readiness?.diagnostics?.kageha_bin_detected ? " A local kageha-loop binary was detected — run diagnostics below to inspect why it did not start, or point to an existing Kageha URL." : " Install Kageha locally or enter the URL of an already-running Kageha server below."}
                  </p>
                  <CopyRow text="yori doctor" label="doctor command" onNotice={onNotice} />
                </div>
              )}
              {mode === "hub" ? (
                <p className="muted" style={{ margin: 0 }}>Runtime endpoints are managed by your Hub administrator.</p>
              ) : (
                <form className="stack" style={{ maxWidth: 520 }} onSubmit={(e) => {
                  e.preventDefault();
                  void run("k_conn", async () => {
                    const submittedUrl = val("kagehaUrl").trim();
                    const unchangedUrl = submittedUrl === (overview?.tenant.kageha_url || "").trim();
                    const payload: Record<string, unknown> = { kageha_token: val("kagehaTok").trim() || undefined };
                    if (!unchangedUrl || !overview?.tenant.kageha_url) payload.kageha_url = submittedUrl;
                    const res = await apiSend<{ kageha_reachable: boolean; probe_error?: string | null }>("/api/desk/kageha", "PUT", payload);
                    set("kagehaTok", "");
                    setRuntimeProbeErr(res.probe_error || null);
                    (res.kageha_reachable ? onNotice : onError)(res.kageha_reachable ? "Connected to Kageha runtime." : `Saved URL, but Kageha is unreachable${res.probe_error ? `: ${res.probe_error}` : "."}`);
                    await onUpdated();
                  });
                }}>
                  <FieldList f={f} set={set} specs={[{ k: "kagehaUrl", id: "rt-url", l: "Kageha URL", ph: "http://127.0.0.1:8787" }, { k: "kagehaTok", id: "rt-tok", l: "Kageha Bearer Token (blank keeps token for same URL; cleared when URL changes)", t: "password" }]} />
                  <div className="row" style={{ flexWrap: "wrap" }}>
                    <button type="submit" className="btn primary" disabled={busy !== null || !val("kagehaUrl").trim()}>Save &amp; Test Connection</button>
                    {readiness?.runtime.source === "configured" && readiness?.diagnostics?.kageha_bin_detected && (
                      <button type="button" className="btn" disabled={busy !== null} onClick={() => run("rt_reset", async () => {
                        const r = await apiSend<{ restart_note?: string }>("/api/desk/kageha", "PUT", { reset_to_managed: true });
                        onNotice(r.restart_note || "Switched back to local managed runtime.");
                        await onUpdated();
                      })}>Switch Back to Local Managed</button>
                    )}
                  </div>
                </form>
              )}
            </Card>
          </div>
        )}
      </div>
    </div>
  );
}
