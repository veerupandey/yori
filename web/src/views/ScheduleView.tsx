import React, { useState } from "react";
import {
  AlertTriangle, CalendarClock, ChevronDown, ChevronUp, Clock, Eye, Globe,
  History, Pause, Pencil, Play, Plus, RefreshCw, Repeat, Sparkles, Trash2, X,
} from "lucide-react";
import { api, ApiError, apiSend, makeClientRequestId, ScheduleRun, toMs, useFields } from "../api";
import { Card, FieldList, TabBar } from "../components/UiKit";

type ScheduleTab = "routines" | "watchers";

interface Props {
  timezone?: string;
  schedules: any[];
  monitors: any[];
  kagehaReachable: boolean;
  onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

const ROUTINE_TEMPLATES = [
  {
    id: "morning_brief",
    label: "Morning Brief",
    meta: "08:00 daily",
    name: "Morning Brief",
    cadence: "daily",
    time: "08:00",
    instruction: "Prepare my Morning Brief with Needs your decision, Today & deadlines, Handled & tracking, and any Coverage gaps. Stage any suggested replies without sending.",
  },
  {
    id: "weekly_review",
    label: "Weekly Review",
    meta: "09:00 weekly",
    name: "Weekly Review",
    cadence: "weekly",
    time: "09:00",
    instruction: "Review what was completed this week, summarize open follow-ups and commitments, and highlight top priorities for next week.",
  },
  {
    id: "inbox_triage",
    label: "Inbox Triage",
    meta: "08:30 weekdays",
    name: "Inbox Triage",
    cadence: "weekdays",
    time: "08:30",
    instruction: "Scan unread important messages, surface anything requiring my decision or reply, and stage concise draft replies without sending.",
  },
] as const;

const WATCHER_CADENCES: Array<[string, string]> = [
  ["900", "Every 15 min"],
  ["3600", "Every 1 hour"],
  ["21600", "Every 6 hours"],
  ["86400", "Daily"],
];

function formatScheduleTs(raw: unknown, tz: string): string | null {
  if (raw == null || raw === "") return null;
  let ms: number;
  if (typeof raw === "number") {
    ms = toMs(raw);
  } else {
    const parsed = Date.parse(String(raw));
    if (Number.isNaN(parsed)) return String(raw);
    ms = parsed;
  }
  try {
    return new Date(ms).toLocaleString([], {
      timeZone: tz,
      month: "short",
      day: "numeric",
      hour: "numeric",
      minute: "2-digit",
    });
  } catch {
    return new Date(ms).toLocaleString([], { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
  }
}

function formatCadenceSecs(secs?: number | null): string {
  if (!secs || !Number.isFinite(secs)) return "Periodic";
  if (secs < 3600) return `Every ${Math.max(1, Math.round(secs / 60))}m`;
  if (secs < 86400) return `Every ${Math.round(secs / 3600)}h`;
  return secs === 86400 ? "Daily" : `Every ${Math.round(secs / 86400)}d`;
}

function watcherHealth(m: any): { label: string; tone: string; unsupported: boolean } {
  if (m.supported === false || m.status === "unsupported") {
    return { label: "Unsupported", tone: "warn", unsupported: true };
  }
  if (!m.enabled) {
    return { label: "Paused", tone: "", unsupported: false };
  }
  if (m.needs_browser === true || m.last_result === "needs_browser") {
    return { label: "Needs Browser", tone: "warn", unsupported: false };
  }
  if (m.last_error) {
    return { label: "Error", tone: "danger", unsupported: false };
  }
  return { label: "Watching", tone: "ok", unsupported: false };
}

type ScheduleLifecycle = "active" | "paused" | "ended";

function scheduleLifecycle(s: any): ScheduleLifecycle {
  if (s.lifecycle === "ended") return "ended";
  if (s.lifecycle === "paused") return "paused";
  if (s.lifecycle === "active") return "active";
  if (s.paused === true || s.status === "paused") return "paused";
  if (
    (s.active === false && s.paused === false)
    || (s.active === false && s.timing?.cadence === "once" && !s.next_run_at)
  ) {
    return "ended";
  }
  if (s.active === false && s.paused !== false && s.timing?.cadence !== "once") {
    return "paused";
  }
  return "active";
}

function watcherKindLabel(kind: string): string {
  if (kind === "web_diff") return "Web Watcher";
  if (kind === "email") return "Email";
  if (kind === "calendar") return "Calendar";
  return kind || "Watcher";
}

function extractRuns(payload: any): ScheduleRun[] {
  if (Array.isArray(payload?.runs)) return payload.runs;
  if (Array.isArray(payload?.schedule?.runs)) return payload.schedule.runs;
  if (Array.isArray(payload?.job?.runs)) return payload.job.runs;
  if (Array.isArray(payload?.status?.runs)) return payload.status.runs;
  return [];
}

export function ScheduleView({
  timezone, schedules, monitors, kagehaReachable, onUpdated, onNotice, onError,
}: Props) {
  const [tab, setTab] = useState<ScheduleTab>("routines");
  const [showForm, setShowForm] = useState(false);
  const [busy, setBusy] = useState<string | null>(null);
  const [conflictMsg, setConflictMsg] = useState<string | null>(null);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [editDraft, setEditDraft] = useState<{
    name: string; cadence: string; time: string; date: string; instruction: string; revision?: number;
  } | null>(null);
  const [expandedHistory, setExpandedHistory] = useState<Record<string, boolean>>({});
  const [historyRuns, setHistoryRuns] = useState<Record<string, ScheduleRun[]>>({});
  const [historyLoading, setHistoryLoading] = useState<Record<string, boolean>>({});

  // Web watcher form state
  const [watchUrl, setWatchUrl] = useState("");
  const [watchCadence, setWatchCadence] = useState("3600");

  const { f, setF, val, set } = useFields({ cadence: "daily", time: "08:00" });

  const ownerTz = timezone || Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  const todayIso = () => {
    try {
      return new Intl.DateTimeFormat("en-CA", {
        timeZone: ownerTz, year: "numeric", month: "2-digit", day: "2-digit",
      }).format(new Date());
    } catch {
      return new Date().toISOString().slice(0, 10);
    }
  };

  const cadence = val("cadence", "daily");
  const needsDate = cadence === "once" || cadence === "weekly" || cadence === "monthly";

  async function runSchedMutation(tag: string, fn: () => Promise<void>, okMsg?: string) {
    setBusy(tag);
    setConflictMsg(null);
    try {
      await fn();
      if (okMsg) onNotice(okMsg);
      await onUpdated();
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409) {
        const msg = err.message || "This schedule changed elsewhere. Reloaded the latest revision — please review and try again.";
        setConflictMsg(msg);
        setEditingId(null);
        setEditDraft(null);
        await onUpdated();
      } else {
        onError(err?.message || "Request failed");
      }
    } finally {
      setBusy(null);
    }
  }

  const applyTemplate = (tpl: typeof ROUTINE_TEMPLATES[number]) => {
    setF({
      name: tpl.name,
      cadence: tpl.cadence,
      time: tpl.time,
      date: todayIso(),
      inst: tpl.instruction,
    });
    setShowForm(true);
  };

  const startEditing = (s: any) => {
    const id = String(s.id);
    if (editingId === id) {
      setEditingId(null);
      setEditDraft(null);
      return;
    }
    setEditingId(id);
    setEditDraft({
      name: s.name || "",
      cadence: s.timing?.cadence || "daily",
      time: s.timing?.time || "09:00",
      date: s.timing?.start_date || todayIso(),
      instruction: s.instruction || "",
      revision: typeof s.revision === "number" ? s.revision : undefined,
    });
  };

  const toggleHistory = async (s: any) => {
    const id = String(s.id);
    const nextOpen = !expandedHistory[id];
    setExpandedHistory((p) => ({ ...p, [id]: nextOpen }));
    if (!nextOpen) return;
    if (Array.isArray(s.runs) && !historyRuns[id]) {
      setHistoryRuns((p) => ({ ...p, [id]: s.runs }));
    }
    setHistoryLoading((p) => ({ ...p, [id]: true }));
    try {
      const detail = await api<any>(`/api/desk/schedules/${encodeURIComponent(id)}`);
      const runs = extractRuns(detail);
      setHistoryRuns((p) => ({ ...p, [id]: runs.length ? runs : (Array.isArray(s.runs) ? s.runs : []) }));
    } catch {
      if (Array.isArray(s.runs)) {
        setHistoryRuns((p) => ({ ...p, [id]: s.runs }));
      }
    } finally {
      setHistoryLoading((p) => ({ ...p, [id]: false }));
    }
  };

  const handleAddWatcher = async (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = watchUrl.trim();
    if (!cleaned) return;
    if (!/^https?:\/\/\S+/i.test(cleaned)) {
      onError("Enter a valid https:// URL to watch.");
      return;
    }
    await runSchedMutation("watch:add", async () => {
      await apiSend("/api/desk/kageha/monitoring", "POST", {
        source_kind: "web_diff",
        account_id: cleaned,
        enabled: true,
        cadence_secs: Number(watchCadence) || 3600,
      });
      setWatchUrl("");
    }, "Web watcher added.");
  };

  const activeWatcherCount = monitors.filter((m) => m.enabled && m.supported !== false && m.status !== "unsupported").length;

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Upcoming, Routines &amp; Watchers</h1>
            <p className="view-subtitle">Scheduled reminders, recurring routines, and conditional web or inbox watchers ({ownerTz}).</p>
          </div>
          {tab === "routines" && (
            <button type="button" className="btn primary sm" onClick={() => setShowForm((v) => !v)}>
              <Plus size={14} /> {showForm ? "Close" : "New Routine"}
            </button>
          )}
        </div>

        <TabBar
          label="Schedule sections"
          active={tab}
          onChange={setTab}
          items={[
            {
              id: "routines",
              label: "Routines & Reminders",
              icon: <Repeat size={14} />,
              extra: schedules.length > 0 && <span className="pill tabular" style={{ padding: "1px 6px" }}>{schedules.length}</span>,
            },
            {
              id: "watchers",
              label: "Watchers",
              icon: <Eye size={14} />,
              extra: monitors.length > 0 && <span className={`pill tabular ${activeWatcherCount > 0 ? "ok" : ""}`} style={{ padding: "1px 6px" }}>{monitors.length}</span>,
            },
          ]}
        />

        {tab === "routines" && (
          <div className="stack" style={{ gap: 16 }}>
            {conflictMsg && (
              <div className="banner" role="alert">
                <div className="banner-left">
                  <AlertTriangle size={16} />
                  <span>{conflictMsg}</span>
                </div>
                <button type="button" className="btn sm" onClick={() => setConflictMsg(null)}>Dismiss</button>
              </div>
            )}

            <div className="subcard" style={{ marginTop: 0 }}>
              <div className="between" style={{ marginBottom: 8 }}>
                <span className="row" style={{ gap: 6, fontSize: 12.5, fontWeight: 600 }}>
                  <Sparkles size={13} style={{ color: "var(--accent)" }} /> Make a Routine
                </span>
                <span className="subtle">One-click templates pre-fill the form below</span>
              </div>
              <div className="row" style={{ gap: 8 }}>
                {ROUTINE_TEMPLATES.map((tpl) => (
                  <button
                    key={tpl.id}
                    type="button"
                    className="template-chip"
                    onClick={() => applyTemplate(tpl)}
                  >
                    <strong>{tpl.label}</strong>
                    <span className="subtle tabular">{tpl.meta}</span>
                  </button>
                ))}
              </div>
            </div>

            {(showForm || !schedules.length) && (
              <Card
                title="New Routine or Reminder"
                icon={<CalendarClock size={16} />}
                style={showForm ? { borderColor: "var(--accent)" } : undefined}
              >
                <form
                  className="stack"
                  onSubmit={(e) => {
                    e.preventDefault();
                    if (!val("name").trim() || !val("inst").trim()) return;
                    const timing: Record<string, string> = {
                      cadence,
                      time: val("time", "08:00") || "08:00",
                      timezone: ownerTz,
                    };
                    if (needsDate) timing.start_date = val("date") || todayIso();
                    void runSchedMutation("sched:create", async () => {
                      await apiSend("/api/desk/schedules", "POST", {
                        name: val("name").trim(),
                        instruction: val("inst").trim(),
                        timing,
                        client_request_id: makeClientRequestId("sched-create"),
                      });
                      setF({ cadence: "daily", time: "08:00" });
                      setShowForm(false);
                    }, cadence === "once" ? "Reminder scheduled." : "Recurring routine created.");
                  }}
                >
                  <div className="grid-2">
                    <FieldList f={f} set={set} specs={[
                      { k: "name", l: "Name", ph: "e.g. Morning brief, Call dentist" },
                      {
                        k: "cadence", l: "Cadence", t: "select", def: "daily",
                        opts: [["daily", "Daily"], ["weekdays", "Weekdays"], ["weekly", "Weekly"], ["monthly", "Monthly"], ["once", "One-time reminder"]],
                      },
                      { k: "date", l: "Start Date", t: "date", def: todayIso(), when: needsDate },
                      { k: "time", l: "Time (HH:MM)", t: "time", def: "08:00" },
                    ]} />
                  </div>
                  <FieldList f={f} set={set} specs={[
                    { k: "inst", l: "Instruction", t: "textarea", ph: "What should Yori do or remind you about?" },
                  ]} />
                  <div className="row">
                    <button type="submit" className="btn primary" disabled={busy !== null || !val("name").trim() || !val("inst").trim()}>
                      {busy === "sched:create" ? "Saving…" : cadence === "once" ? "Schedule Reminder" : "Create Routine"}
                    </button>
                    {showForm && <button type="button" className="btn ghost" onClick={() => setShowForm(false)}>Cancel</button>}
                  </div>
                </form>
              </Card>
            )}

            <Card
              title="Scheduled Routines & Reminders"
              icon={<Repeat size={16} />}
              right={<span className="pill tabular">{schedules.length}</span>}
            >
              {!schedules.length ? (
                <p className="muted" style={{ margin: 0 }}>No routines or reminders yet. Pick a template above or create one to get started.</p>
              ) : (
                schedules.map((s: any, idx: number) => {
                  const id = String(s.id || idx);
                  const lifecycle = scheduleLifecycle(s);
                  const isPaused = lifecycle === "paused";
                  const isEnded = lifecycle === "ended";
                  const nextRun = formatScheduleTs(s.next_run_at ?? s.next, ownerTz);
                  const isEditing = editingId === id && editDraft !== null;
                  const histOpen = Boolean(expandedHistory[id]);
                  const runs: ScheduleRun[] = historyRuns[id] ?? (Array.isArray(s.runs) ? s.runs : []);
                  const editNeedsDate = editDraft
                    ? editDraft.cadence === "once" || editDraft.cadence === "weekly" || editDraft.cadence === "monthly"
                    : false;

                  return (
                    <div className="list-item" key={id}>
                      <div className="between" style={{ alignItems: "flex-start" }}>
                        <div style={{ minWidth: 0, flex: 1 }}>
                          <div className="row" style={{ gap: 6 }}>
                            <strong>{s.name || id}</strong>
                            <span className={`pill ${isEnded ? "" : isPaused ? "warn" : "ok"}`}>
                              {isEnded ? "Ended" : isPaused ? "Paused" : "Active"}
                            </span>
                            <span className="pill tabular">
                              {s.timing?.cadence || "scheduled"}
                              {s.timing?.time ? ` · ${s.timing.time}` : ""}
                              {s.timing?.start_date ? ` · ${s.timing.start_date}` : ""}
                            </span>
                            {s.revision != null && <span className="pill tabular">Rev {s.revision}</span>}
                          </div>
                          {s.instruction && <div className="subtle" style={{ marginTop: 4 }}>{s.instruction}</div>}
                          {nextRun && lifecycle === "active" && (
                            <div className="subtle tabular" style={{ marginTop: 4 }}>
                              <Clock size={11} style={{ verticalAlign: "-1px", marginRight: 4 }} />
                              Next run: {nextRun}
                            </div>
                          )}
                        </div>

                        {s.id && (
                          <div className="row" style={{ gap: 5, flexShrink: 0 }}>
                            <button
                              type="button"
                              className="btn sm"
                              disabled={busy !== null}
                              title="Run once now without changing future recurrence"
                              onClick={() => void runSchedMutation(`run:${id}`, async () => {
                                await apiSend(`/api/desk/schedules/${encodeURIComponent(id)}/run`, "POST", {
                                  ...(s.revision != null ? { expected_revision: s.revision } : {}),
                                  client_request_id: makeClientRequestId("sched-run"),
                                });
                              }, `Triggered "${s.name || id}" (recurrence preserved).`)}
                            >
                              <Play size={12} /> {busy === `run:${id}` ? "Running…" : "Run now"}
                            </button>

                            {!isEnded && (
                              <button
                                type="button"
                                className="btn sm"
                                disabled={busy !== null}
                                onClick={() => void runSchedMutation(`toggle:${id}`, async () => {
                                  const action = isPaused ? "resume" : "pause";
                                  await apiSend(`/api/desk/schedules/${encodeURIComponent(id)}/${action}`, "POST", {
                                    ...(s.revision != null ? { expected_revision: s.revision } : {}),
                                    client_request_id: makeClientRequestId(`sched-${action}`),
                                  });
                                }, isPaused ? `Resumed "${s.name || id}".` : `Paused "${s.name || id}".`)}
                              >
                                {isPaused ? <><Play size={12} /> Resume</> : <><Pause size={12} /> Pause</>}
                              </button>
                            )}

                            <button
                              type="button"
                              className="btn ghost sm"
                              disabled={busy !== null}
                              onClick={() => startEditing(s)}
                            >
                              <Pencil size={12} /> {isEditing ? "Cancel" : "Edit"}
                            </button>

                            <button
                              type="button"
                              className="btn ghost sm"
                              aria-expanded={histOpen}
                              onClick={() => void toggleHistory(s)}
                            >
                              <History size={12} /> History {histOpen ? <ChevronUp size={12} /> : <ChevronDown size={12} />}
                            </button>

                            <button
                              type="button"
                              className="btn ghost icon-only"
                              title="Delete schedule"
                              disabled={busy !== null}
                              onClick={() => void runSchedMutation(`del:${id}`, async () => {
                                const qs = s.revision != null ? `?expected_revision=${encodeURIComponent(String(s.revision))}` : "";
                                await apiSend(`/api/desk/schedules/${encodeURIComponent(id)}${qs}`, "DELETE");
                              }, "Schedule deleted.")}
                            >
                              <Trash2 size={14} />
                            </button>
                          </div>
                        )}
                      </div>

                      {isEditing && editDraft && (
                        <form
                          className="subcard stack"
                          style={{ marginTop: 10, borderColor: "var(--accent)" }}
                          onSubmit={(e) => {
                            e.preventDefault();
                            if (!editDraft.name.trim() || !editDraft.instruction.trim()) return;
                            const timing: Record<string, string> = {
                              cadence: editDraft.cadence,
                              time: editDraft.time || "09:00",
                              timezone: s.timing?.timezone || ownerTz,
                            };
                            if (editNeedsDate) timing.start_date = editDraft.date || todayIso();
                            void runSchedMutation(`edit:${id}`, async () => {
                              await apiSend(`/api/desk/schedules/${encodeURIComponent(id)}`, "PATCH", {
                                ...(editDraft.revision != null ? { expected_revision: editDraft.revision } : {}),
                                client_request_id: makeClientRequestId("sched-edit"),
                                job: {
                                  name: editDraft.name.trim(),
                                  instruction: editDraft.instruction.trim(),
                                  timing,
                                },
                              });
                              setEditingId(null);
                              setEditDraft(null);
                            }, `Updated "${editDraft.name.trim()}".`);
                          }}
                        >
                          <div className="grid-2">
                            <div className="field">
                              <label>Name</label>
                              <input value={editDraft.name} onChange={(e) => setEditDraft({ ...editDraft, name: e.target.value })} required />
                            </div>
                            <div className="field">
                              <label>Cadence</label>
                              <select value={editDraft.cadence} onChange={(e) => setEditDraft({ ...editDraft, cadence: e.target.value })}>
                                <option value="daily">Daily</option>
                                <option value="weekdays">Weekdays</option>
                                <option value="weekly">Weekly</option>
                                <option value="monthly">Monthly</option>
                                <option value="once">One-time reminder</option>
                              </select>
                            </div>
                            {editNeedsDate && (
                              <div className="field">
                                <label>Start Date</label>
                                <input type="date" value={editDraft.date} onChange={(e) => setEditDraft({ ...editDraft, date: e.target.value })} />
                              </div>
                            )}
                            <div className="field">
                              <label>Time (HH:MM)</label>
                              <input type="time" value={editDraft.time} onChange={(e) => setEditDraft({ ...editDraft, time: e.target.value })} />
                            </div>
                          </div>
                          <div className="field">
                            <label>Instruction</label>
                            <textarea value={editDraft.instruction} onChange={(e) => setEditDraft({ ...editDraft, instruction: e.target.value })} required />
                          </div>
                          <div className="row">
                            <button type="submit" className="btn primary sm" disabled={busy !== null}>
                              {busy === `edit:${id}` ? "Saving…" : "Save Changes"}
                            </button>
                            <button type="button" className="btn ghost sm" onClick={() => { setEditingId(null); setEditDraft(null); }}>
                              <X size={12} /> Cancel
                            </button>
                          </div>
                        </form>
                      )}

                      {histOpen && (
                        <div className="subcard" style={{ marginTop: 10 }}>
                          <div className="between" style={{ marginBottom: 6 }}>
                            <strong style={{ fontSize: 12 }}>Recent Runs</strong>
                            {historyLoading[id] && <span className="subtle">Loading…</span>}
                          </div>
                          {!runs.length ? (
                            <div className="subtle">No recorded runs yet.</div>
                          ) : (
                            <div className="stack" style={{ gap: 0 }}>
                              {runs.map((r, ri) => {
                                const dueText = r.due_local || formatScheduleTs(r.due, ownerTz) || "Scheduled run";
                                const status = (r.status || "recorded").toLowerCase();
                                const tone = r.missed
                                  ? "warn"
                                  : status === "completed" || status === "ok" || status === "delivered"
                                    ? "ok"
                                    : status === "failed" || status === "error"
                                      ? "danger"
                                      : "";
                                return (
                                  <div className="list-item between" key={`${id}-run-${ri}`} style={{ padding: "6px 0" }}>
                                    <div style={{ minWidth: 0 }}>
                                      <div className="row" style={{ gap: 6 }}>
                                        <span className="tabular" style={{ fontSize: 12.5, fontWeight: 500 }}>{dueText}</span>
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
                })
              )}
            </Card>
          </div>
        )}

        {tab === "watchers" && (
          <div className="stack" style={{ gap: 16 }}>
            {!kagehaReachable ? (
              <Card title="Watchers" icon={<Eye size={16} />}>
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime to add and inspect background watchers.</p>
              </Card>
            ) : (
              <>
                <Card
                  title="Add Web Watcher"
                  icon={<Globe size={16} />}
                  desc="Zero-token conditional HTTP checks (ETag / Last-Modified / content hash). Only wakes Yori when page text materially changes; never bypasses CAPTCHAs."
                >
                  <form className="stack" onSubmit={(e) => void handleAddWatcher(e)}>
                    <div className="grid-2">
                      <div className="field">
                        <label htmlFor="watcher-url">Web Page URL (https://)</label>
                        <input
                          id="watcher-url"
                          type="url"
                          placeholder="https://status.example.com/incidents"
                          value={watchUrl}
                          onChange={(e) => setWatchUrl(e.target.value)}
                          required
                        />
                      </div>
                      <div className="field">
                        <label htmlFor="watcher-cadence">Check Cadence</label>
                        <select id="watcher-cadence" value={watchCadence} onChange={(e) => setWatchCadence(e.target.value)}>
                          {WATCHER_CADENCES.map(([secs, lbl]) => <option key={secs} value={secs}>{lbl}</option>)}
                        </select>
                      </div>
                    </div>
                    <div className="row">
                      <button type="submit" className="btn primary sm" disabled={busy !== null || !watchUrl.trim()}>
                        <Plus size={13} /> {busy === "watch:add" ? "Adding…" : "Add Web Watcher"}
                      </button>
                    </div>
                  </form>
                </Card>

                <Card
                  title="Active & Paused Watchers"
                  icon={<Eye size={16} />}
                  right={<span className="pill tabular">{monitors.length}</span>}
                  desc="All web diff, email, and calendar watchers. Alerts pass through Yori's quiet hours and rate-limit safety gate."
                >
                  {!monitors.length ? (
                    <p className="muted" style={{ margin: 0 }}>No watchers configured yet. Add a web page above or enable Email/Calendar watch in Connections → Monitoring.</p>
                  ) : (
                    monitors.map((m: any, idx: number) => {
                      const health = watcherHealth(m);
                      const lastChecked = formatScheduleTs(m.last_checked_at, ownerTz);
                      const nextCheck = formatScheduleTs(m.next_check_at, ownerTz);
                      const key = `${m.source_kind}:${m.account_id || idx}`;
                      const isWeb = m.source_kind === "web_diff";
                      return (
                        <div className="list-item" key={key}>
                          <div className="between" style={{ alignItems: "flex-start" }}>
                            <div style={{ minWidth: 0, flex: 1 }}>
                              <div className="row" style={{ gap: 6 }}>
                                <span className="pill accent">{watcherKindLabel(m.source_kind)}</span>
                                <span className={`pill ${health.tone}`}>{health.label}</span>
                                <span className="pill tabular">{formatCadenceSecs(m.cadence_secs)}</span>
                              </div>
                              <div style={{ marginTop: 6, fontWeight: 600, fontSize: 13.5, wordBreak: "break-all" }}>
                                {isWeb && /^https?:\/\//i.test(String(m.account_id || "")) ? (
                                  <a href={m.account_id} target="_blank" rel="noreferrer" className="mono" style={{ fontSize: 12.5 }}>
                                    {m.account_id}
                                  </a>
                                ) : (
                                  <span>{m.resolved_email || m.account_id || "primary"}</span>
                                )}
                              </div>
                              <div className="subtle tabular" style={{ marginTop: 4 }}>
                                Last checked: {lastChecked || "Never"}
                                {m.last_result ? ` · Result: ${m.last_result}` : ""}
                                {nextCheck && m.enabled ? ` · Next: ${nextCheck}` : ""}
                              </div>
                              {m.last_error && (
                                <div
                                  className="subtle"
                                  role={health.label === "Error" ? "alert" : "note"}
                                  style={{ marginTop: 4, color: health.label === "Needs Browser" ? "var(--warn)" : "var(--danger)" }}
                                >
                                  {health.label === "Needs Browser" ? `Needs browser verification: ${m.last_error}` : `Error: ${m.last_error}`}
                                </div>
                              )}
                            </div>

                            <div className="row" style={{ gap: 6, flexShrink: 0 }}>
                              {!health.unsupported && (
                                <button
                                  type="button"
                                  className="btn sm"
                                  disabled={busy !== null || !m.enabled}
                                  title={!m.enabled ? "Resume watcher before checking" : undefined}
                                  onClick={() => {
                                    if (!m.enabled) return;
                                    void runSchedMutation(`wnow:${key}`, async () => {
                                      const res = await apiSend<any>("/api/desk/kageha/monitoring", "POST", {
                                        source_kind: m.source_kind,
                                        account_id: m.account_id || "primary",
                                        enabled: true,
                                        cadence_secs: m.cadence_secs || 3600,
                                        run_now: true,
                                      });
                                      onNotice(`Checked ${watcherKindLabel(m.source_kind)}: ${res?.checked_result || res?.last_result || "done"}.`);
                                    });
                                  }}
                                >
                                  <RefreshCw size={12} className={busy === `wnow:${key}` ? "spin" : ""} /> {busy === `wnow:${key}` ? "Checking…" : "Check Now"}
                                </button>
                              )}
                              {!health.unsupported && (
                                <button
                                  type="button"
                                  className={`btn sm ${m.enabled ? "" : "primary"}`}
                                  disabled={busy !== null}
                                  onClick={() => void runSchedMutation(`wtog:${key}`, async () => {
                                    await apiSend("/api/desk/kageha/monitoring", "POST", {
                                      source_kind: m.source_kind,
                                      account_id: m.account_id || "primary",
                                      enabled: !m.enabled,
                                      cadence_secs: m.cadence_secs || 3600,
                                    });
                                  }, m.enabled ? `Paused watcher.` : `Resumed watcher.`)}
                                >
                                  {m.enabled ? <><Pause size={12} /> Pause</> : <><Play size={12} /> Resume</>}
                                </button>
                              )}
                            </div>
                          </div>
                        </div>
                      );
                    })
                  )}
                </Card>
              </>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
