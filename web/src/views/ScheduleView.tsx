import React, { useEffect, useRef, useState } from "react";
import {
  AlertTriangle, CalendarClock, ChevronDown, ChevronUp, Clock, Download, Eye, Globe,
  History, Link2, Pause, Pencil, Play, Plus, RefreshCw, Repeat, Sparkles, Trash2, Upload, X,
} from "lucide-react";
import { api, ApiError, apiSend, formatShortDateTime, makeClientRequestId, Readiness, ScheduleRun, useFields, watcherHealth } from "../api";
import { Card, FieldList, TabBar } from "../components/UiKit";
import { BUILTIN_RECIPES, decodeRecipeHash, encodeRecipeHash, interpolateRecipe, isValidHttpsUrl, parseRecipeJson, YoriRecipe } from "../recipes";

type ScheduleTab = "routines" | "watchers";
type ScheduleLifecycle = "active" | "paused" | "ended";
interface Props {
  timezone?: string; schedules: any[]; monitors: any[]; kagehaReachable: boolean;
  readiness?: Readiness | null; integrations?: any;
  incomingRecipeHash?: string | null; onConsumeIncomingRecipe?: () => void;
  onUpdated: () => Promise<void>; onNotice: (msg: string) => void; onError: (msg: string) => void;
}

const REQ_LABELS: Record<string, string> = {
  model: "Model",
  gmail: "Gmail",
  "google-calendar": "Calendar",
  "google-drive": "Drive",
  github: "GitHub",
  watcher: "Watcher",
};

function recipeBadges(
  recipe: YoriRecipe,
  kagehaReachable: boolean,
  readiness?: Readiness | null,
  integrations?: any,
): Array<{ label: string; tone: "ok" | "warn" }> {
  if (!kagehaReachable) return [{ label: "Offline", tone: "warn" }];
  const missing: Array<{ label: string; tone: "ok" | "warn" }> = [];
  if (readiness?.vault?.state === "locked" && (recipe.requires || []).some((r) => r !== "watcher")) {
    missing.push({ label: "Unlock Vault", tone: "warn" });
  }
  for (const req of recipe.requires || []) {
    if (req === "model") {
      if (readiness && readiness.chat?.state !== "ready") {
        missing.push({ label: "Connect Model", tone: "warn" });
      }
    } else if (req === "watcher") {
      // Kageha reachability already verified above.
    } else if (integrations) {
      const connected = Boolean(integrations?.providers?.[req]?.connected);
      if (!connected) {
        missing.push({ label: `Connect ${REQ_LABELS[req] || req}`, tone: "warn" });
      }
    }
  }
  return missing.length > 0 ? missing : [{ label: "Ready", tone: "ok" }];
}

const formatCadenceSecs = (secs?: number | null) =>
  !secs || !Number.isFinite(secs) ? "Periodic" : secs < 3600 ? `Every ${Math.max(1, Math.round(secs / 60))}m` : secs < 86400 ? `Every ${Math.round(secs / 3600)}h` : secs === 86400 ? "Daily" : `Every ${Math.round(secs / 86400)}d`;

const recipeMeta = (r: YoriRecipe) =>
  r.kind === "watcher" ? formatCadenceSecs(r.watcher_cadence_secs || 3600) : `${r.time || "08:00"} ${r.cadence || "daily"}`;

const CADENCE_OPTS: Array<[string, string]> = [["daily", "Daily"], ["weekdays", "Weekdays"], ["weekly", "Weekly"], ["monthly", "Monthly"], ["once", "One-time"]];
const KIND_OPTS: Array<[string, string]> = [["reminder", "Remind me"], ["task", "Run a task"]];
const WATCHER_CADENCES: Array<[string, string]> = [["900", "Every 15 min"], ["3600", "Every 1 hour"], ["21600", "Every 6 hours"], ["86400", "Daily"]];
const WATCHER_KINDS: Record<string, string> = { web_diff: "Web Watcher", email: "Email", calendar: "Calendar" };

const formatScheduleTs = (raw: unknown, tz: string) => formatShortDateTime(raw, tz);

function scheduleLifecycle(s: any): ScheduleLifecycle {
  if (s.lifecycle === "ended" || s.lifecycle === "paused" || s.lifecycle === "active") return s.lifecycle;
  if (s.paused === true || s.status === "paused") return "paused";
  if ((s.active === false && s.paused === false) || (s.active === false && s.timing?.cadence === "once" && !s.next_run_at)) return "ended";
  if (s.active === false && s.paused !== false && s.timing?.cadence !== "once") return "paused";
  return "active";
}

const extractRuns = (p: any): ScheduleRun[] =>
  [p?.runs, p?.schedule?.runs, p?.job?.runs, p?.status?.runs].find(Array.isArray) || [];

const needsStartDate = (cadence: string) => cadence === "once" || cadence === "weekly" || cadence === "monthly";

const scheduleToDraft = (s: any, fallbackDate: string) => ({
  name: s.name || "", kind: s.kind === "reminder" ? "reminder" : "task",
  cadence: s.timing?.cadence || "daily", time: s.timing?.time || "09:00",
  date: s.timing?.start_date || fallbackDate, instruction: s.instruction || "",
  revision: typeof s.revision === "number" ? s.revision : undefined,
});

const buildTiming = (cadence: string, time: string, date: string, tz: string, fallbackTime: string): Record<string, string> => ({
  cadence, time: time || fallbackTime, timezone: tz, ...(needsStartDate(cadence) ? { start_date: date } : {}),
});

function RoutineForm({
  values, setField, today, defaultTime, submitLabel, disabled, compact, onSubmit, onCancel,
}: {
  values: Record<string, any>; setField: (k: string, v: any) => void; today: string; defaultTime: string;
  submitLabel: string; disabled: boolean; compact?: boolean; onSubmit: (e: React.FormEvent) => void; onCancel?: () => void;
}) {
  const cadence = values.cadence || "daily";
  return (
    <form className={compact ? "subcard stack" : "stack"} style={compact ? { marginTop: 10, borderColor: "var(--accent)" } : undefined} onSubmit={onSubmit}>
      <div className="grid-2">
        <FieldList f={values} set={setField} specs={[
          { k: "name", l: "Name", ph: "e.g. Morning brief, Call dentist", required: compact },
          { k: "kind", l: "Type", t: "select", def: cadence === "once" ? "reminder" : "task", opts: KIND_OPTS },
          { k: "cadence", l: "Cadence", t: "select", def: "daily", opts: CADENCE_OPTS },
          { k: "date", l: "Start Date", t: "date", def: today, when: needsStartDate(cadence) },
          { k: "time", l: "Time (HH:MM)", t: "time", def: defaultTime },
        ]} />
      </div>
      <FieldList f={values} set={setField} specs={[{ k: "instruction", l: "Instruction", t: "textarea", ph: "What should Yori do or remind you about?", required: compact }]} />
      <div className="row">
        <button type="submit" className={`btn primary${compact ? " sm" : ""}`} disabled={disabled}>{submitLabel}</button>
        {onCancel && <button type="button" className={`btn ghost${compact ? " sm" : ""}`} onClick={onCancel}>{compact && <X size={12} />} Cancel</button>}
      </div>
    </form>
  );
}

export function ScheduleView({ timezone, schedules, monitors, kagehaReachable, readiness, integrations, incomingRecipeHash, onConsumeIncomingRecipe, onUpdated, onNotice, onError }: Props) {
  const [tab, setTab] = useState<ScheduleTab>("routines");
  const [showForm, setShowForm] = useState(false);
  const [statusFilter, setStatusFilter] = useState<"active" | "paused" | "ended" | "all">("active");
  const [showRecipes, setShowRecipes] = useState(() => schedules.length === 0);
  const [expandedInstr, setExpandedInstr] = useState<Record<string, boolean>>({});
  const [busy, setBusy] = useState<string | null>(null);
  const [conflictMsg, setConflictMsg] = useState<string | null>(null);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [editDraft, setEditDraft] = useState<Record<string, any> | null>(null);
  const [expandedHistory, setExpandedHistory] = useState<Record<string, boolean>>({});
  const [historyRuns, setHistoryRuns] = useState<Record<string, ScheduleRun[]>>({});
  const [historyLoading, setHistoryLoading] = useState<Record<string, boolean>>({});
  const [watchUrl, setWatchUrl] = useState("");
  const [watchCadence, setWatchCadence] = useState("3600");
  const [recipes, setRecipes] = useState<YoriRecipe[]>(() => BUILTIN_RECIPES);
  const [selectedRecipeId, setSelectedRecipeId] = useState<string | null>(BUILTIN_RECIPES[0]?.id ?? null);
  const [recipeParams, setRecipeParams] = useState<Record<string, Record<string, string>>>({});
  const [showImport, setShowImport] = useState(false);
  const [importRaw, setImportRaw] = useState("");
  const [importError, setImportError] = useState<string | null>(null);
  const createReqIdRef = useRef<string | null>(null);

  const { f, setF, val, set } = useFields({ kind: "task", cadence: "daily", time: "08:00" });
  const ownerTz = timezone || Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  const todayIso = () => {
    try { return new Intl.DateTimeFormat("en-CA", { timeZone: ownerTz, year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date()); }
    catch { return new Date().toISOString().slice(0, 10); }
  };

  const selectedRecipe = recipes.find((r) => r.id === selectedRecipeId) || recipes[0] || null;
  const activeParamValues = (r: YoriRecipe) => {
    const out: Record<string, string> = {};
    for (const p of r.params || []) {
      out[p.key] = recipeParams[r.id]?.[p.key] ?? p.defaultValue ?? "";
    }
    return out;
  };
  const setRecipeParam = (recipeId: string, key: string, value: string) =>
    setRecipeParams((prev) => ({ ...prev, [recipeId]: { ...(prev[recipeId] || {}), [key]: value } }));

  useEffect(() => {
    if (!incomingRecipeHash) return;
    onConsumeIncomingRecipe?.();
    const decoded = decodeRecipeHash(incomingRecipeHash);
    setTab("routines");
    setShowImport(true);
    if (!decoded.ok) {
      setImportError(decoded.error);
      onError(decoded.error);
      return;
    }
    setImportRaw(decoded.rawJson);
    setImportError(null);
    onNotice(`Loaded shared recipe "${decoded.recipe.title}" — review and click Validate & Import.`);
  }, [incomingRecipeHash, onConsumeIncomingRecipe, onError, onNotice]);

  const handleShareRecipeLink = (recipe: YoriRecipe) => {
    const resolved = interpolateRecipe(recipe, activeParamValues(recipe));
    const encoded = encodeRecipeHash(resolved);
    const url = `${window.location.origin}${window.location.pathname}#recipe=${encoded}`;
    if (navigator.clipboard?.writeText) {
      void navigator.clipboard.writeText(url).then(
        () => onNotice(`Copied share link for "${resolved.title}".`),
        () => onNotice(`Recipe link ready: ${url}`),
      );
    } else {
      onNotice(`Recipe link ready: ${url}`);
    }
  };

  const handleUseRecipe = (recipe: YoriRecipe) => {
    const vals = activeParamValues(recipe);
    const resolved = interpolateRecipe(recipe, vals);
    if (recipe.kind === "watcher") {
      const candidateUrl = (vals.url || resolved.watcher_url || "").trim();
      if (!candidateUrl || !isValidHttpsUrl(candidateUrl)) {
        return onError("Enter a valid https:// URL for this watcher recipe first.");
      }
      setWatchUrl(candidateUrl);
      setWatchCadence(String(resolved.watcher_cadence_secs || 3600));
      setTab("watchers");
      onNotice(`Loaded "${resolved.title}" URL into Watchers.`);
      return;
    }
    createReqIdRef.current = null;
    setF({
      name: resolved.title,
      kind: resolved.cadence === "once" ? "reminder" : "task",
      cadence: resolved.cadence || "daily",
      time: resolved.time || "08:00",
      date: todayIso(),
      instruction: resolved.instruction,
    });
    setTab("routines");
    setShowForm(true);
    onNotice(`Pre-filled routine from "${resolved.title}".`);
  };

  const handleExportRecipe = (recipe: YoriRecipe) => {
    const json = JSON.stringify(recipe, null, 2);
    try {
      const blob = new Blob([json], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `${recipe.id}.yori-recipe.json`;
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      onNotice(`Exported "${recipe.title}" JSON.`);
    } catch {
      navigator.clipboard?.writeText(json).then(
        () => onNotice(`Copied "${recipe.title}" JSON to clipboard.`),
        () => onError("Could not export recipe JSON."),
      );
    }
  };

  const applyImportedJson = (raw: string) => {
    setImportError(null);
    const res = parseRecipeJson(raw);
    if (!res.ok) {
      setImportError(res.error);
      return;
    }
    setRecipes((prev) => [res.recipe, ...prev.filter((r) => r.id !== res.recipe.id)]);
    setSelectedRecipeId(res.recipe.id);
    setImportRaw("");
    setShowImport(false);
    onNotice(`Imported recipe "${res.recipe.title}".`);
  };

  const handleImportFile = (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    e.target.value = "";
    if (!file) return;
    file.text().then((text) => applyImportedJson(text)).catch(() => setImportError("Could not read selected file."));
  };

  async function runSchedMutation(tag: string, fn: () => Promise<void>, okMsg?: string) {
    setBusy(tag); setConflictMsg(null);
    try { await fn(); if (okMsg) onNotice(okMsg); await onUpdated(); }
    catch (err: any) {
      if (err instanceof ApiError && err.status === 409) {
        setConflictMsg(err.message || "Changes detected elsewhere. Latest schedules reloaded — review your draft and save again.");
        await onUpdated();
      } else onError(err?.message || "Request failed");
    } finally { setBusy(null); }
  }

  const startEditing = (s: any) => {
    const id = String(s.id);
    if (editingId === id) { setEditingId(null); setEditDraft(null); return; }
    setEditingId(id);
    setEditDraft(scheduleToDraft(s, todayIso()));
  };

  const toggleHistory = async (s: any) => {
    const id = String(s.id);
    const nextOpen = !expandedHistory[id];
    setExpandedHistory((p) => ({ ...p, [id]: nextOpen }));
    if (!nextOpen) return;
    if (Array.isArray(s.runs) && !historyRuns[id]) setHistoryRuns((p) => ({ ...p, [id]: s.runs }));
    setHistoryLoading((p) => ({ ...p, [id]: true }));
    try {
      const runs = extractRuns(await api<any>(`/api/desk/schedules/${encodeURIComponent(id)}`));
      setHistoryRuns((p) => ({ ...p, [id]: runs.length ? runs : (Array.isArray(s.runs) ? s.runs : []) }));
    } catch { if (Array.isArray(s.runs)) setHistoryRuns((p) => ({ ...p, [id]: s.runs })); }
    finally { setHistoryLoading((p) => ({ ...p, [id]: false })); }
  };

  const handleAddWatcher = async (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = watchUrl.trim();
    if (!cleaned) return;
    if (!isValidHttpsUrl(cleaned)) return onError("Enter a valid https:// URL to watch.");
    await runSchedMutation("watch:add", async () => {
      await apiSend("/api/desk/kageha/monitoring", "POST", { source_kind: "web_diff", account_id: cleaned, enabled: true, cadence_secs: Number(watchCadence) || 3600 });
      setWatchUrl("");
    }, "Web watcher added.");
  };

  const cadence = val("cadence", "daily");
  const schedKind = val("kind", cadence === "once" ? "reminder" : "task");
  const counts = schedules.reduce((acc, s) => { acc[scheduleLifecycle(s)] += 1; return acc; }, { active: 0, paused: 0, ended: 0 });
  const visibleSchedules = statusFilter === "all" ? schedules : schedules.filter((s) => scheduleLifecycle(s) === statusFilter);
  const activeWatcherCount = monitors.filter((m) => m.enabled && m.supported !== false && m.status !== "unsupported").length;

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Schedule &amp; Routines</h1>
            <p className="view-subtitle">Reminders, recurring routines, and background watchers ({ownerTz}).</p>
          </div>
          {tab === "routines" && (
            <div className="row" style={{ gap: 6 }}>
              <button type="button" className="btn sm" onClick={() => setShowRecipes((v) => !v)}><Sparkles size={13} /> {showRecipes ? "Hide Recipes" : "Browse Recipes"}</button>
              <button type="button" className="btn primary sm" onClick={() => setShowForm((v) => !v)}><Plus size={14} /> {showForm ? "Close" : "New Routine"}</button>
            </div>
          )}
        </div>

        <TabBar label="Schedule sections" active={tab} onChange={setTab} items={[
          { id: "routines", label: "Routines & Reminders", icon: <Repeat size={14} />, extra: (counts.active + counts.paused) > 0 && <span className="pill tabular" style={{ padding: "1px 6px" }}>{counts.active + counts.paused}</span> },
          { id: "watchers", label: "Watchers", icon: <Eye size={14} />, extra: monitors.length > 0 && <span className={`pill tabular ${activeWatcherCount > 0 ? "ok" : ""}`} style={{ padding: "1px 6px" }}>{monitors.length}</span> },
        ]} />

        {tab === "routines" && (
          <div className="stack" style={{ gap: 16 }}>
            {conflictMsg && (
              <div className="banner" role="alert">
                <div className="banner-left"><AlertTriangle size={16} /><span>{conflictMsg}</span></div>
                <div className="row" style={{ gap: 6 }}>
                  {editingId && schedules.some((x) => String(x.id) === editingId) && (
                    <button type="button" className="btn sm primary" onClick={() => {
                      const latest = schedules.find((x) => String(x.id) === editingId);
                      if (latest) setEditDraft(scheduleToDraft(latest, todayIso()));
                      setConflictMsg(null);
                    }}>Reload latest</button>
                  )}
                  <button type="button" className="btn sm" onClick={() => setConflictMsg(null)}>Dismiss</button>
                </div>
              </div>
            )}

            {(showForm || !schedules.length) && (
              <Card title="New Routine or Reminder" icon={<CalendarClock size={16} />} style={showForm ? { borderColor: "var(--accent)" } : undefined}>
                <RoutineForm
                  values={f} setField={(k, v) => {
                    createReqIdRef.current = null;
                    if (k === "cadence") setF((p) => ({ ...p, cadence: v, ...(p.kind ? {} : { kind: v === "once" ? "reminder" : "task" }) }));
                    else set(k, v);
                  }} today={todayIso()} defaultTime="08:00"
                  submitLabel={busy === "sched:create" ? "Saving…" : schedKind === "reminder" ? "Schedule Reminder" : "Create Routine"}
                  disabled={busy !== null || !val("name").trim() || !val("instruction").trim()}
                  onCancel={showForm ? () => { createReqIdRef.current = null; setShowForm(false); } : undefined}
                  onSubmit={(e) => {
                    e.preventDefault();
                    if (!val("name").trim() || !val("instruction").trim()) return;
                    const timing = buildTiming(cadence, val("time", "08:00"), val("date") || todayIso(), ownerTz, "08:00");
                    if (!createReqIdRef.current) createReqIdRef.current = makeClientRequestId("sched-create");
                    const crid = createReqIdRef.current;
                    void runSchedMutation("sched:create", async () => {
                      await apiSend("/api/desk/schedules", "POST", { kind: schedKind, name: val("name").trim(), instruction: val("instruction").trim(), timing, client_request_id: crid });
                      createReqIdRef.current = null;
                      setF({ kind: "task", cadence: "daily", time: "08:00" }); setShowForm(false);
                    }, schedKind === "reminder" ? "Reminder scheduled." : "Routine created.");
                  }}
                />
              </Card>
            )}

            <Card
              title="Scheduled Routines & Reminders"
              icon={<Repeat size={16} />}
              right={(
                <div className="activity-filters" role="group" aria-label="Filter schedules" style={{ marginBottom: 0 }}>
                  {([["active", `Active (${counts.active})`], ["paused", `Paused (${counts.paused})`], ["ended", `Ended (${counts.ended})`], ["all", `All (${schedules.length})`]] as const).map(([k, lbl]) => (
                    <button key={k} type="button" className={`activity-filter-pill ${statusFilter === k ? "active" : ""}`} aria-pressed={statusFilter === k} onClick={() => setStatusFilter(k)}>{lbl}</button>
                  ))}
                </div>
              )}
            >
              {!visibleSchedules.length ? <p className="muted" style={{ margin: 0 }}>{schedules.length ? `No ${statusFilter} routines or reminders. Switch filter above to view ${counts.ended} ended items.` : "No routines or reminders yet. Browse recipes or create one to get started."}</p>
                : visibleSchedules.map((s: any, idx: number) => {
                  const id = String(s.id || idx);
                  const lifecycle = scheduleLifecycle(s);
                  const [isPaused, isEnded] = [lifecycle === "paused", lifecycle === "ended"];
                  const nextRun = formatScheduleTs(s.next_run_at ?? s.next, ownerTz);
                  const isEditing = editingId === id && editDraft !== null;
                  const histOpen = Boolean(expandedHistory[id]);
                  const runs: ScheduleRun[] = historyRuns[id] ?? (Array.isArray(s.runs) ? s.runs : []);
                  const hasRev = typeof s.revision === "number";
                  const revBody = hasRev ? { expected_revision: s.revision } : {};
                  const instr = String(s.instruction || "");
                  const instrLong = instr.length > 160;
                  const instrOpen = Boolean(expandedInstr[id]);

                  return (
                    <div className="list-item" key={id}>
                      <div className="between" style={{ alignItems: "flex-start" }}>
                        <div style={{ minWidth: 0, flex: 1 }}>
                          <div className="row" style={{ gap: 6 }}>
                            <strong>{s.name || id}</strong>
                            <span className={`pill ${isEnded ? "" : isPaused ? "warn" : "ok"}`}>{isEnded ? "Ended" : isPaused ? "Paused" : "Active"}</span>
                            {s.kind && <span className="pill">{s.kind === "reminder" ? "Reminder" : "Routine"}</span>}
                            <span className="pill tabular">{s.timing?.cadence || "scheduled"}{s.timing?.time ? ` · ${s.timing.time}` : ""}{s.timing?.start_date ? ` · ${s.timing.start_date}` : ""}</span>
                          </div>
                          {instr && (
                            <div className="subtle" style={{ marginTop: 4 }}>
                              {instrLong && !instrOpen ? `${instr.slice(0, 160).trimEnd()}…` : instr}
                              {instrLong && <button type="button" className="btn ghost sm" style={{ padding: "0 6px", marginLeft: 4 }} onClick={() => setExpandedInstr((p) => ({ ...p, [id]: !instrOpen }))}>{instrOpen ? "Show less" : "Show more"}</button>}
                            </div>
                          )}
                          {nextRun && lifecycle === "active" && <div className="subtle tabular" style={{ marginTop: 4 }}><Clock size={11} style={{ verticalAlign: "-1px", marginRight: 4 }} />Next run: {nextRun}</div>}
                        </div>

                        {s.id && (
                          <div className="row" style={{ gap: 5, flexShrink: 0 }}>
                            {!isEnded && (
                              <button type="button" className="btn sm" disabled={busy !== null} title="Run once now without changing future recurrence" onClick={() => void runSchedMutation(`run:${id}`, () => apiSend(`/api/desk/schedules/${encodeURIComponent(id)}/run`, "POST", { ...revBody, client_request_id: makeClientRequestId("sched-run") }), `Run requested for "${s.name || id}".`)}>
                                <Play size={12} /> {busy === `run:${id}` ? "Running…" : "Run now"}
                              </button>
                            )}
                            {!isEnded && (
                              <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void runSchedMutation(`toggle:${id}`, () => apiSend(`/api/desk/schedules/${encodeURIComponent(id)}/${isPaused ? "resume" : "pause"}`, "POST", { ...revBody, client_request_id: makeClientRequestId(`sched-${isPaused ? "resume" : "pause"}`) }), `${isPaused ? "Resumed" : "Paused"} "${s.name || id}".`)}>
                                {isPaused ? <><Play size={12} /> Resume</> : <><Pause size={12} /> Pause</>}
                              </button>
                            )}
                            {!isEnded && <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => startEditing(s)}><Pencil size={12} /> {isEditing ? "Cancel" : "Edit"}</button>}
                            <button type="button" className="btn ghost sm" aria-expanded={histOpen} onClick={() => void toggleHistory(s)}><History size={12} /> History {histOpen ? <ChevronUp size={12} /> : <ChevronDown size={12} />}</button>
                            <button type="button" className="btn ghost icon-only" title={hasRev ? "Delete schedule" : "Refresh to delete (missing revision)"} disabled={busy !== null || !hasRev} onClick={() => { if (!window.confirm(`Delete "${s.name || id}"?`)) return; void runSchedMutation(`del:${id}`, () => apiSend(`/api/desk/schedules/${encodeURIComponent(id)}?expected_revision=${encodeURIComponent(String(s.revision))}`, "DELETE"), "Schedule deleted."); }}><Trash2 size={14} /></button>
                          </div>
                        )}
                      </div>

                      {isEditing && editDraft && (
                        <RoutineForm
                          compact values={editDraft} setField={(k, v) => setEditDraft((p) => (p ? { ...p, [k]: v } : p))}
                          today={todayIso()} defaultTime="09:00"
                          submitLabel={busy === `edit:${id}` ? "Saving…" : typeof editDraft.revision === "number" ? "Save Changes" : "Refresh to Save"}
                          disabled={busy !== null || typeof editDraft.revision !== "number"}
                          onCancel={() => { setEditingId(null); setEditDraft(null); }}
                          onSubmit={(e) => {
                            e.preventDefault();
                            if (!editDraft.name?.trim() || !editDraft.instruction?.trim() || typeof editDraft.revision !== "number") return;
                            const timing = buildTiming(editDraft.cadence, editDraft.time, editDraft.date || todayIso(), s.timing?.timezone || ownerTz, "09:00");
                            void runSchedMutation(`edit:${id}`, async () => {
                              await apiSend(`/api/desk/schedules/${encodeURIComponent(id)}`, "PATCH", {
                                expected_revision: editDraft.revision,
                                client_request_id: makeClientRequestId("sched-edit"),
                                job: { kind: editDraft.kind || "task", name: editDraft.name.trim(), instruction: editDraft.instruction.trim(), timing },
                              });
                              setEditingId(null); setEditDraft(null);
                            }, `Updated "${editDraft.name.trim()}".`);
                          }}
                        />
                      )}

                      {histOpen && (
                        <div className="subcard" style={{ marginTop: 10 }}>
                          <div className="between" style={{ marginBottom: 6 }}><strong style={{ fontSize: 12 }}>Recent Runs</strong>{historyLoading[id] && <span className="subtle">Loading…</span>}</div>
                          {!runs.length ? <div className="subtle">No recorded runs yet.</div> : (
                            <div className="stack" style={{ gap: 0 }}>
                              {runs.map((r, ri) => {
                                const st = (r.status || "recorded").toLowerCase();
                                const tone = r.missed ? "warn" : ["completed", "ok", "delivered"].includes(st) ? "ok" : ["failed", "error"].includes(st) ? "danger" : "";
                                return (
                                  <div className="list-item between" key={`${id}-run-${ri}`} style={{ padding: "6px 0" }}>
                                    <div style={{ minWidth: 0 }}>
                                      <div className="row" style={{ gap: 6 }}>
                                        <span className="tabular" style={{ fontSize: 12.5, fontWeight: 500 }}>{r.due_local || formatScheduleTs(r.due, ownerTz) || "Scheduled run"}</span>
                                        <span className={`pill ${tone}`}>{r.status || "recorded"}</span>
                                        {r.missed && <span className="pill warn">Missed</span>}
                                        {r.silent && <span className="pill">Silent</span>}
                                      </div>
                                      {r.reason && <div className="subtle" style={{ marginTop: 2 }}>{r.reason}</div>}
                                    </div>
                                  </div>
                                );
                              })}
                            </div>
                          )}
                        </div>
                      )}
                    </div>
                  );
                })}
            </Card>

            {showRecipes && (
            <Card
              title="Recipe Gallery"
              icon={<Sparkles size={16} />}
              desc="Ready-made routine and watcher templates with live readiness checks."
              right={
                <button
                  type="button"
                  className="btn sm"
                  onClick={() => { setShowImport((v) => !v); setImportError(null); }}
                >
                  <Upload size={13} /> {showImport ? "Close Import" : "Import JSON"}
                </button>
              }
            >
              {showImport && (
                <div className="subcard stack" style={{ marginTop: 0, marginBottom: 12, borderColor: "var(--accent)" }}>
                  <div className="between">
                    <strong style={{ fontSize: 13 }}>Import Recipe JSON</strong>
                    <label className="btn ghost sm" style={{ cursor: "pointer" }}>
                      <Upload size={12} /> Choose File
                      <input type="file" accept=".json,application/json" style={{ display: "none" }} onChange={handleImportFile} />
                    </label>
                  </div>
                  <textarea
                    value={importRaw}
                    onChange={(e) => { setImportRaw(e.target.value); if (importError) setImportError(null); }}
                    placeholder='Paste JSON with "schema": "yori.recipe/v1" (HTTPS watcher URLs only, no credentials)'
                    style={{ minHeight: 96, fontFamily: "var(--font-mono)", fontSize: 12 }}
                  />
                  {importError && (
                    <div className="subtle" role="alert" style={{ color: "var(--danger)" }}>
                      {importError}
                    </div>
                  )}
                  <div className="row">
                    <button
                      type="button"
                      className="btn primary sm"
                      disabled={!importRaw.trim()}
                      onClick={() => applyImportedJson(importRaw)}
                    >
                      Validate &amp; Import
                    </button>
                    <button
                      type="button"
                      className="btn ghost sm"
                      onClick={() => { setShowImport(false); setImportError(null); }}
                    >
                      <X size={12} /> Cancel
                    </button>
                  </div>
                </div>
              )}

              <div className="recipe-grid">
                {recipes.map((recipe) => {
                  const selected = selectedRecipe?.id === recipe.id;
                  const badges = recipeBadges(recipe, kagehaReachable, readiness, integrations);
                  const values = activeParamValues(recipe);
                  return (
                    <div
                      key={recipe.id}
                      className={`recipe-card ${selected ? "selected" : ""}`}
                      onClick={() => setSelectedRecipeId(recipe.id)}
                    >
                      <div className="between" style={{ alignItems: "flex-start", gap: 8 }}>
                        <div style={{ minWidth: 0, flex: 1 }}>
                          <div className="row" style={{ gap: 6 }}>
                            <strong style={{ fontSize: 13.5 }}>{recipe.title}</strong>
                            <span className="pill tabular">{recipeMeta(recipe)}</span>
                          </div>
                          {recipe.summary && <div className="subtle" style={{ marginTop: 3 }}>{recipe.summary}</div>}
                        </div>
                        <div className="recipe-badge-row">
                          {badges.map((b) => <span key={b.label} className={`pill ${b.tone}`}>{b.label}</span>)}
                        </div>
                      </div>

                      {selected && recipe.params && recipe.params.length > 0 && (
                        <div className="stack" style={{ gap: 8 }} onClick={(e) => e.stopPropagation()}>
                          {recipe.params.map((p) => (
                            <div className="field" key={`${recipe.id}-${p.key}`}>
                              <label htmlFor={`recipe-${recipe.id}-${p.key}`}>{p.label}</label>
                              <input
                                id={`recipe-${recipe.id}-${p.key}`}
                                type={p.type === "url" ? "url" : p.type === "time" ? "time" : "text"}
                                placeholder={p.placeholder}
                                value={values[p.key] ?? ""}
                                onChange={(e) => setRecipeParam(recipe.id, p.key, e.target.value)}
                              />
                            </div>
                          ))}
                        </div>
                      )}

                      <div className="row" style={{ gap: 6 }} onClick={(e) => e.stopPropagation()}>
                        <button type="button" className="btn primary sm" onClick={() => handleUseRecipe(recipe)}>Use Recipe</button>
                        <button type="button" className="btn ghost sm" onClick={() => handleShareRecipeLink(recipe)}><Link2 size={12} /> Share Link</button>
                        <button type="button" className="btn ghost sm" onClick={() => handleExportRecipe(recipe)}><Download size={12} /> Export JSON</button>
                      </div>
                    </div>
                  );
                })}
              </div>
            </Card>
            )}
          </div>
        )}

        {tab === "watchers" && (
          <div className="stack" style={{ gap: 16 }}>
            {!kagehaReachable ? (
              <Card title="Watchers" icon={<Eye size={16} />}><p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime to add and inspect background watchers.</p></Card>
            ) : (
              <>
                <Card title="Add Web Watcher" icon={<Globe size={16} />} desc="Lightweight page checks that only wake Yori when content meaningfully changes; never bypasses CAPTCHAs.">
                  <form className="stack" onSubmit={(e) => void handleAddWatcher(e)}>
                    <div className="grid-2">
                      <div className="field"><label htmlFor="watcher-url">Web Page URL (https://)</label><input id="watcher-url" type="url" placeholder="https://status.example.com/incidents" value={watchUrl} onChange={(e) => setWatchUrl(e.target.value)} required /></div>
                      <div className="field"><label htmlFor="watcher-cadence">Check Cadence</label><select id="watcher-cadence" value={watchCadence} onChange={(e) => setWatchCadence(e.target.value)}>{WATCHER_CADENCES.map(([s, lbl]) => <option key={s} value={s}>{lbl}</option>)}</select></div>
                    </div>
                    <div className="row"><button type="submit" className="btn primary sm" disabled={busy !== null || !watchUrl.trim()}><Plus size={13} /> {busy === "watch:add" ? "Adding…" : "Add Web Watcher"}</button></div>
                  </form>
                </Card>

                <Card title="Active & Paused Watchers" icon={<Eye size={16} />} right={<span className="pill tabular">{monitors.length}</span>} desc="All web diff, email, and calendar watchers. Alerts pass through Yori's quiet hours and rate-limit safety gate.">
                  {!monitors.length ? <p className="muted" style={{ margin: 0 }}>No watchers configured yet. Add a web page above or enable Email/Calendar watch in Connections → Monitoring.</p>
                    : monitors.map((m: any, idx: number) => {
                      const health = watcherHealth(m);
                      const [lastChecked, nextCheck] = [formatScheduleTs(m.last_checked_at, ownerTz), formatScheduleTs(m.next_check_at, ownerTz)];
                      const key = `${m.source_kind}:${m.account_id || idx}`;
                      const kindLabel = WATCHER_KINDS[m.source_kind] || m.source_kind || "Watcher";
                      const isWebUrl = m.source_kind === "web_diff" && /^https?:\/\//i.test(String(m.account_id || ""));
                      return (
                        <div className="list-item" key={key}>
                          <div className="between" style={{ alignItems: "flex-start" }}>
                            <div style={{ minWidth: 0, flex: 1 }}>
                              <div className="row" style={{ gap: 6 }}>
                                <span className="pill accent">{kindLabel}</span>
                                <span className={`pill ${health.tone}`}>{health.label}</span>
                                <span className="pill tabular">{formatCadenceSecs(m.cadence_secs)}</span>
                              </div>
                              <div style={{ marginTop: 6, fontWeight: 600, fontSize: 13.5, wordBreak: "break-all" }}>
                                {isWebUrl ? <a href={m.account_id} target="_blank" rel="noreferrer" className="mono" style={{ fontSize: 12.5 }}>{m.account_id}</a> : <span>{m.resolved_email || m.account_id || "primary"}</span>}
                              </div>
                              <div className="subtle tabular" style={{ marginTop: 4 }}>Last checked: {lastChecked || "Never"}{m.last_result ? ` · Result: ${m.last_result}` : ""}{nextCheck && m.enabled ? ` · Next: ${nextCheck}` : ""}</div>
                              {m.last_error && <div className="subtle" role={health.label === "Error" ? "alert" : "note"} style={{ marginTop: 4, color: health.label === "Needs Browser" ? "var(--warn)" : "var(--danger)" }}>{health.label === "Needs Browser" ? `Needs browser verification: ${m.last_error}` : `Error: ${m.last_error}`}</div>}
                            </div>
                            {!health.unsupported && (
                              <div className="row" style={{ gap: 6, flexShrink: 0 }}>
                                <button type="button" className="btn sm" disabled={busy !== null || !m.enabled} title={!m.enabled ? "Resume watcher before checking" : undefined} onClick={() => {
                                  if (!m.enabled) return;
                                  void runSchedMutation(`wnow:${key}`, async () => {
                                    const res = await apiSend<any>("/api/desk/kageha/monitoring", "POST", { source_kind: m.source_kind, account_id: m.account_id || "primary", enabled: true, cadence_secs: m.cadence_secs || 3600, run_now: true });
                                    onNotice(`Checked ${kindLabel}: ${res?.checked_result || res?.last_result || "done"}.`);
                                  });
                                }}><RefreshCw size={12} className={busy === `wnow:${key}` ? "spin" : ""} /> {busy === `wnow:${key}` ? "Checking…" : "Check Now"}</button>
                                <button type="button" className={`btn sm ${m.enabled ? "" : "primary"}`} disabled={busy !== null} onClick={() => void runSchedMutation(`wtog:${key}`, () => apiSend("/api/desk/kageha/monitoring", "POST", { source_kind: m.source_kind, account_id: m.account_id || "primary", enabled: !m.enabled, cadence_secs: m.cadence_secs || 3600 }), m.enabled ? "Paused watcher." : "Resumed watcher.")}>
                                  {m.enabled ? <><Pause size={12} /> Pause</> : <><Play size={12} /> Resume</>}
                                </button>
                              </div>
                            )}
                          </div>
                        </div>
                      );
                    })}
                </Card>
              </>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
