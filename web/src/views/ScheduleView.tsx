import React, { useState } from "react";
import { Bell, Calendar, CalendarPlus, Clock, Plus, Repeat, Trash2, Upload } from "lucide-react";
import { api, Overview } from "../api";

interface Props {
  overview: Overview | null;
  schedules: any[];
  onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

function toLocalDatetimeInput(date: Date): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

export function ScheduleView({ overview, schedules, onUpdated, onNotice, onError }: Props) {
  const [remTitle, setRemTitle] = useState("");
  const [remWhen, setRemWhen] = useState("");
  const [showRoutineForm, setShowRoutineForm] = useState(false);
  const [schedName, setSchedName] = useState("");
  const [schedInstruction, setSchedInstruction] = useState("");
  const [schedCadence, setSchedCadence] = useState<"daily" | "weekdays" | "weekly" | "monthly" | "once">("daily");
  const [schedTime, setSchedTime] = useState("09:00");
  const [showIcs, setShowIcs] = useState(false);
  const [icsText, setIcsText] = useState("");
  const [busy, setBusy] = useState<string | null>(null);

  async function run(tag: string, fn: () => Promise<void>, okMsg?: string) {
    setBusy(tag);
    try {
      await fn();
      if (okMsg) onNotice(okMsg);
      await onUpdated();
    } catch (err: any) {
      onError(err.message || "Request failed");
    } finally {
      setBusy(null);
    }
  }

  function applyPreset(kind: "1h" | "tonight" | "tomorrow") {
    const d = new Date();
    if (kind === "1h") {
      d.setHours(d.getHours() + 1);
    } else if (kind === "tonight") {
      d.setHours(20, 0, 0, 0);
      if (d.getTime() < Date.now()) d.setDate(d.getDate() + 1);
    } else {
      d.setDate(d.getDate() + 1);
      d.setHours(9, 0, 0, 0);
    }
    setRemWhen(toLocalDatetimeInput(d));
  }

  async function addReminder(e: React.FormEvent) {
    e.preventDefault();
    if (!remTitle.trim() || !remWhen) return;
    const dueMs = new Date(remWhen).getTime();
    if (Number.isNaN(dueMs)) return onError("Pick a valid date and time.");
    await run(
      "rem",
      async () => {
        await api("/api/desk/reminders", {
          method: "POST",
          body: JSON.stringify({ title: remTitle.trim(), due_at: dueMs }),
        });
        setRemTitle("");
        setRemWhen("");
      },
      "Reminder scheduled."
    );
  }

  async function addSchedule(e: React.FormEvent) {
    e.preventDefault();
    if (!schedName.trim() || !schedInstruction.trim()) return;
    const timing: Record<string, string> = {
      cadence: schedCadence,
      time: schedTime || "09:00",
      timezone: overview?.tenant.timezone || "UTC",
    };
    if (schedCadence === "once" || schedCadence === "weekly" || schedCadence === "monthly") {
      timing.start_date = new Date().toISOString().slice(0, 10);
    }
    await run(
      "sched",
      async () => {
        await api("/api/desk/schedules", {
          method: "POST",
          body: JSON.stringify({ name: schedName.trim(), instruction: schedInstruction.trim(), timing }),
        });
        setSchedName("");
        setSchedInstruction("");
        setShowRoutineForm(false);
      },
      "Recurring routine created."
    );
  }

  async function importIcs(e: React.FormEvent) {
    e.preventDefault();
    if (!icsText.trim()) return;
    await run("ics", async () => {
      const r = await api<{ imported: number }>("/api/desk/events/ics", {
        method: "POST",
        body: JSON.stringify({ ics: icsText }),
      });
      setIcsText("");
      setShowIcs(false);
      onNotice(`Imported ${r.imported} calendar event(s).`);
    });
  }

  const reminders = overview?.reminders || [];
  const events = overview?.events || [];

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Schedule &amp; Routines</h1>
            <p className="view-subtitle">
              One-off reminders, followed calendar events, and recurring autonomous routines ({overview?.tenant.timezone || "UTC"}).
            </p>
          </div>
          <div className="row">
            <button type="button" className="btn sm" onClick={() => setShowIcs((v) => !v)}>
              <Upload size={14} /> Import .ics
            </button>
            <button
              type="button"
              className="btn primary sm"
              onClick={() => setShowRoutineForm((v) => !v)}
            >
              <Plus size={14} /> New Routine
            </button>
          </div>
        </div>

        <div className="grid-2" style={{ alignItems: "start" }}>
          <div className="stack" style={{ gap: 16 }}>
            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <Bell size={16} style={{ color: "var(--accent)" }} />
                  Quick Reminder
                </h2>
              </div>
              <form onSubmit={addReminder} className="stack">
                <input
                  aria-label="Reminder title"
                  value={remTitle}
                  onChange={(e) => setRemTitle(e.target.value)}
                  placeholder="Call dentist, follow up with Alex…"
                />
                <div className="row">
                  <button type="button" className="btn sm" onClick={() => applyPreset("1h")}>
                    In 1 hr
                  </button>
                  <button type="button" className="btn sm" onClick={() => applyPreset("tonight")}>
                    Tonight 8 PM
                  </button>
                  <button type="button" className="btn sm" onClick={() => applyPreset("tomorrow")}>
                    Tomorrow 9 AM
                  </button>
                </div>
                <div className="row">
                  <input
                    style={{ flex: 1 }}
                    aria-label="Reminder time"
                    type="datetime-local"
                    value={remWhen}
                    onChange={(e) => setRemWhen(e.target.value)}
                  />
                  <button className="btn primary" type="submit" disabled={busy !== null || !remTitle.trim() || !remWhen}>
                    Schedule
                  </button>
                </div>
              </form>
            </div>

            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <Clock size={16} style={{ color: "var(--accent)" }} />
                  Upcoming Reminders
                </h2>
                <span className="pill tabular">{reminders.length}</span>
              </div>
              {!reminders.length ? (
                <p className="muted" style={{ margin: 0 }}>No reminders scheduled yet.</p>
              ) : (
                reminders.map((r) => (
                  <div className="list-item between" key={r.id}>
                    <div>
                      <div className="row" style={{ gap: 6 }}>
                        <strong>{r.title}</strong>
                        <span className={`pill ${r.status === "pending" ? "accent" : ""}`}>{r.status}</span>
                      </div>
                      <div className="subtle tabular" style={{ marginTop: 2 }}>
                        {new Date(r.due_at).toLocaleString([], {
                          weekday: "short",
                          month: "short",
                          day: "numeric",
                          hour: "numeric",
                          minute: "2-digit",
                        })}
                      </div>
                    </div>
                    {r.status === "pending" && (
                      <button
                        type="button"
                        className="btn ghost sm"
                        disabled={busy !== null}
                        onClick={() =>
                          run(`del:${r.id}`, () => api(`/api/desk/reminders/${r.id}`, { method: "DELETE" }), "Reminder cancelled.")
                        }
                      >
                        Cancel
                      </button>
                    )}
                  </div>
                ))
              )}
            </div>
          </div>

          <div className="stack" style={{ gap: 16 }}>
            {showRoutineForm && (
              <div className="card" style={{ marginBottom: 0, borderColor: "var(--accent)" }}>
                <div className="card-header">
                  <h2 className="card-title">
                    <Repeat size={16} style={{ color: "var(--accent)" }} />
                    Create Recurring Routine
                  </h2>
                </div>
                <form onSubmit={addSchedule} className="stack">
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="sched-name">Routine name</label>
                    <input
                      id="sched-name"
                      value={schedName}
                      onChange={(e) => setSchedName(e.target.value)}
                      placeholder="Morning executive brief"
                    />
                  </div>
                  <div className="row">
                    <select
                      aria-label="Cadence"
                      style={{ flex: 1 }}
                      value={schedCadence}
                      onChange={(e) => setSchedCadence(e.target.value as any)}
                    >
                      <option value="daily">Daily</option>
                      <option value="weekdays">Weekdays</option>
                      <option value="weekly">Weekly</option>
                      <option value="monthly">Monthly</option>
                      <option value="once">Once</option>
                    </select>
                    <input
                      aria-label="Time"
                      style={{ width: 130 }}
                      type="time"
                      value={schedTime}
                      onChange={(e) => setSchedTime(e.target.value)}
                    />
                  </div>
                  <div className="field" style={{ marginBottom: 0 }}>
                    <label htmlFor="sched-inst">Instruction for Yori</label>
                    <textarea
                      id="sched-inst"
                      value={schedInstruction}
                      onChange={(e) => setSchedInstruction(e.target.value)}
                      placeholder="Check today's calendar, urgent unread emails, and send a 3-bullet brief…"
                    />
                  </div>
                  <div className="row">
                    <button type="submit" className="btn primary" disabled={busy !== null}>
                      Create Routine
                    </button>
                    <button type="button" className="btn ghost" onClick={() => setShowRoutineForm(false)}>
                      Cancel
                    </button>
                  </div>
                </form>
              </div>
            )}

            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <Repeat size={16} style={{ color: "var(--accent)" }} />
                  Recurring Routines
                </h2>
                <span className="pill tabular">{schedules.length}</span>
              </div>
              {!schedules.length ? (
                <p className="muted" style={{ margin: 0 }}>
                  No recurring routines yet. Click <strong>New Routine</strong> to automate daily or weekly checks.
                </p>
              ) : (
                schedules.map((s: any, idx: number) => (
                  <div className="list-item between" key={s.id || idx}>
                    <div style={{ minWidth: 0, flex: 1 }}>
                      <div className="row" style={{ gap: 6 }}>
                        <strong>{s.name || s.id}</strong>
                        <span className={`pill ${s.active === false ? "warn" : "ok"}`}>
                          {s.timing?.cadence || "scheduled"}
                          {s.timing?.time ? ` · ${s.timing.time}` : ""}
                        </span>
                      </div>
                      {s.instruction && (
                        <div className="subtle" style={{ marginTop: 3 }}>
                          {s.instruction}
                        </div>
                      )}
                    </div>
                    {s.id && (
                      <button
                        type="button"
                        className="btn ghost icon-only"
                        title="Delete routine"
                        disabled={busy !== null}
                        onClick={() =>
                          run(
                            `del_s:${s.id}`,
                            () => api(`/api/desk/schedules/${encodeURIComponent(s.id)}`, { method: "DELETE" }),
                            "Routine deleted."
                          )
                        }
                      >
                        <Trash2 size={14} />
                      </button>
                    )}
                  </div>
                ))
              )}
            </div>

            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <Calendar size={16} style={{ color: "var(--accent)" }} />
                  Followed Calendar Events
                </h2>
                <span className="pill tabular">{events.length}</span>
              </div>
              {!events.length && !showIcs ? (
                <p className="muted" style={{ margin: 0 }}>
                  No followed events yet. Import an <code>.ics</code> invite or connect Google Calendar in Connections.
                </p>
              ) : (
                events.map((ev) => (
                  <div className="list-item" key={ev.id}>
                    <strong>{ev.title}</strong>
                    <div className="subtle tabular" style={{ marginTop: 2 }}>
                      {new Date(ev.start_at).toLocaleString()} ({ev.timezone})
                      {ev.location ? ` · ${ev.location}` : ""}
                    </div>
                  </div>
                ))
              )}

              {showIcs && (
                <form onSubmit={importIcs} className="subcard stack">
                  <div className="between">
                    <strong style={{ fontSize: 13 }}>
                      <CalendarPlus size={14} style={{ verticalAlign: "-2px", marginRight: 6 }} />
                      Import .ics Calendar Invite
                    </strong>
                    <label className="btn sm" style={{ cursor: "pointer" }}>
                      Choose .ics file
                      <input
                        type="file"
                        accept=".ics,text/calendar"
                        style={{ display: "none" }}
                        onChange={(e) => {
                          const file = e.target.files?.[0];
                          if (!file) return;
                          file.text().then(setIcsText).catch(() => {});
                        }}
                      />
                    </label>
                  </div>
                  <textarea
                    value={icsText}
                    onChange={(e) => setIcsText(e.target.value)}
                    placeholder="BEGIN:VCALENDAR..."
                  />
                  <div className="row">
                    <button type="submit" className="btn primary sm" disabled={busy !== null || !icsText.trim()}>
                      Import Events
                    </button>
                    <button type="button" className="btn ghost sm" onClick={() => setShowIcs(false)}>
                      Close
                    </button>
                  </div>
                </form>
              )}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
