import { useState } from "react";
import { Bell, Calendar, CalendarPlus, Clock, Plus, Repeat, Trash2, Upload } from "lucide-react";
import { apiSend, Overview, useRun } from "../api";

interface Props {
  overview: Overview | null;
  schedules: any[];
  onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

const toLocal = (d: Date) => {
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`;
};

export function ScheduleView({ overview, schedules, onUpdated, onNotice, onError }: Props) {
  const [remTitle, setRemTitle] = useState("");
  const [remWhen, setRemWhen] = useState("");
  const [showRoutine, setShowRoutine] = useState(false);
  const [schedName, setSchedName] = useState("");
  const [schedInst, setSchedInst] = useState("");
  const [schedCadence, setSchedCadence] = useState<"daily" | "weekdays" | "weekly" | "monthly" | "once">("daily");
  const [schedTime, setSchedTime] = useState("09:00");
  const [showIcs, setShowIcs] = useState(false);
  const [icsText, setIcsText] = useState("");
  const { busy, run } = useRun(onNotice, onError, onUpdated);

  function preset(kind: "1h" | "tonight" | "tomorrow") {
    const d = new Date();
    if (kind === "1h") d.setHours(d.getHours() + 1);
    else if (kind === "tonight") { d.setHours(20, 0, 0, 0); if (d.getTime() < Date.now()) d.setDate(d.getDate() + 1); }
    else { d.setDate(d.getDate() + 1); d.setHours(9, 0, 0, 0); }
    setRemWhen(toLocal(d));
  }

  const ownerTz = overview?.tenant.timezone || Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  const fmtOwnerDateTime = (ms: number, opts: Intl.DateTimeFormatOptions) => { try { return new Date(ms).toLocaleString([], { ...opts, timeZone: ownerTz }); } catch { return new Date(ms).toLocaleString([], opts); } };
  const ownerTodayIso = () => { try { return new Intl.DateTimeFormat("en-CA", { timeZone: ownerTz, year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date()); } catch { return new Date().toISOString().slice(0, 10); } };
  const reminders = overview?.reminders || [];
  const events = overview?.events || [];

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Schedule &amp; Routines</h1>
            <p className="view-subtitle">Reminders, calendar events, and recurring autonomous routines ({overview?.tenant.timezone || "UTC"}).</p>
          </div>
          <div className="row">
            <button type="button" className="btn sm" onClick={() => setShowIcs((v) => !v)}><Upload size={14} /> Import .ics</button>
            <button type="button" className="btn primary sm" onClick={() => setShowRoutine((v) => !v)}><Plus size={14} /> New Routine</button>
          </div>
        </div>

        <div className="grid-2" style={{ alignItems: "start" }}>
          <div className="stack" style={{ gap: 16 }}>
            <div className="card">
              <div className="card-header"><h2 className="card-title"><Bell size={16} style={{ color: "var(--accent)" }} /> Quick Reminder</h2></div>
              <form className="stack" onSubmit={(e) => {
                e.preventDefault();
                if (!remTitle.trim() || !remWhen) return;
                const dueMs = new Date(remWhen).getTime();
                if (Number.isNaN(dueMs)) return onError("Pick a valid date and time.");
                void run("rem", async () => { await apiSend("/api/desk/reminders", "POST", { title: remTitle.trim(), due_at: dueMs }); setRemTitle(""); setRemWhen(""); }, "Reminder scheduled.");
              }}>
                <input aria-label="Reminder title" value={remTitle} onChange={(e) => setRemTitle(e.target.value)} placeholder="Call dentist, follow up with Alex…" />
                <div className="row">
                  <button type="button" className="btn sm" onClick={() => preset("1h")}>In 1 hr</button>
                  <button type="button" className="btn sm" onClick={() => preset("tonight")}>Tonight 8 PM</button>
                  <button type="button" className="btn sm" onClick={() => preset("tomorrow")}>Tomorrow 9 AM</button>
                </div>
                <div className="row">
                  <input style={{ flex: 1 }} aria-label="Reminder time" type="datetime-local" value={remWhen} onChange={(e) => setRemWhen(e.target.value)} />
                  <button className="btn primary" type="submit" disabled={busy !== null || !remTitle.trim() || !remWhen}>Schedule</button>
                </div>
              </form>
            </div>

            <div className="card">
              <div className="card-header"><h2 className="card-title"><Clock size={16} style={{ color: "var(--accent)" }} /> Upcoming Reminders</h2><span className="pill tabular">{reminders.length}</span></div>
              {!reminders.length ? <p className="muted" style={{ margin: 0 }}>No reminders scheduled yet.</p> : reminders.map((r) => (
                <div className="list-item between" key={r.id}>
                  <div>
                    <div className="row" style={{ gap: 6 }}><strong>{r.title}</strong><span className={`pill ${r.status === "pending" ? "accent" : ""}`}>{r.status}</span></div>
                    <div className="subtle tabular" style={{ marginTop: 2 }}>{fmtOwnerDateTime(r.due_at, { weekday: "short", month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })}</div>
                  </div>
                  {r.status === "pending" && <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => run(`dr:${r.id}`, () => apiSend(`/api/desk/reminders/${r.id}`, "DELETE"), "Reminder cancelled.")}>Cancel</button>}
                </div>
              ))}
            </div>
          </div>

          <div className="stack" style={{ gap: 16 }}>
            {showRoutine && (
              <div className="card" style={{ borderColor: "var(--accent)" }}>
                <div className="card-header"><h2 className="card-title"><Repeat size={16} style={{ color: "var(--accent)" }} /> Create Recurring Routine</h2></div>
                <form className="stack" onSubmit={(e) => {
                  e.preventDefault();
                  if (!schedName.trim() || !schedInst.trim()) return;
                  const timing: Record<string, string> = { cadence: schedCadence, time: schedTime || "09:00", timezone: ownerTz };
                  if (schedCadence === "once" || schedCadence === "weekly" || schedCadence === "monthly") timing.start_date = ownerTodayIso();
                  void run("sched", async () => { await apiSend("/api/desk/schedules", "POST", { name: schedName.trim(), instruction: schedInst.trim(), timing }); setSchedName(""); setSchedInst(""); setShowRoutine(false); }, "Recurring routine created.");
                }}>
                  <input value={schedName} onChange={(e) => setSchedName(e.target.value)} placeholder="Routine name (e.g. Morning brief)" />
                  <div className="row">
                    <select aria-label="Cadence" style={{ flex: 1 }} value={schedCadence} onChange={(e) => setSchedCadence(e.target.value as any)}>
                      <option value="daily">Daily</option><option value="weekdays">Weekdays</option><option value="weekly">Weekly</option><option value="monthly">Monthly</option><option value="once">Once</option>
                    </select>
                    <input aria-label="Time" style={{ width: 130 }} type="time" value={schedTime} onChange={(e) => setSchedTime(e.target.value)} />
                  </div>
                  <textarea value={schedInst} onChange={(e) => setSchedInst(e.target.value)} placeholder="Instruction for Yori…" />
                  <div className="row"><button type="submit" className="btn primary" disabled={busy !== null}>Create Routine</button><button type="button" className="btn ghost" onClick={() => setShowRoutine(false)}>Cancel</button></div>
                </form>
              </div>
            )}

            <div className="card">
              <div className="card-header"><h2 className="card-title"><Repeat size={16} style={{ color: "var(--accent)" }} /> Recurring Routines</h2><span className="pill tabular">{schedules.length}</span></div>
              {!schedules.length ? <p className="muted" style={{ margin: 0 }}>No recurring routines yet.</p> : schedules.map((s: any, idx: number) => (
                <div className="list-item between" key={s.id || idx}>
                  <div style={{ minWidth: 0, flex: 1 }}>
                    <div className="row" style={{ gap: 6 }}><strong>{s.name || s.id}</strong><span className={`pill ${s.active === false ? "warn" : "ok"}`}>{s.timing?.cadence || "scheduled"}{s.timing?.time ? ` · ${s.timing.time}` : ""}</span></div>
                    {s.instruction && <div className="subtle" style={{ marginTop: 3 }}>{s.instruction}</div>}
                  </div>
                  {s.id && <button type="button" className="btn ghost icon-only" title="Delete routine" disabled={busy !== null} onClick={() => run(`ds:${s.id}`, () => apiSend(`/api/desk/schedules/${encodeURIComponent(s.id)}`, "DELETE"), "Routine deleted.")}><Trash2 size={14} /></button>}
                </div>
              ))}
            </div>

            <div className="card">
              <div className="card-header"><h2 className="card-title"><Calendar size={16} style={{ color: "var(--accent)" }} /> Followed Calendar Events</h2><span className="pill tabular">{events.length}</span></div>
              {!events.length && !showIcs ? <p className="muted" style={{ margin: 0 }}>No followed events yet. Import an <code>.ics</code> invite or connect Google Calendar.</p> : events.map((ev) => (
                <div className="list-item" key={ev.id}>
                  <strong>{ev.title}</strong>
                  <div className="subtle tabular" style={{ marginTop: 2 }}>{fmtOwnerDateTime(ev.start_at, { weekday: "short", month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })} ({ev.timezone}){ev.location ? ` · ${ev.location}` : ""}</div>
                </div>
              ))}
              {showIcs && (
                <form className="subcard stack" onSubmit={(e) => {
                  e.preventDefault();
                  if (!icsText.trim()) return;
                  void run("ics", async () => { const r = await apiSend<{ imported: number }>("/api/desk/events/ics", "POST", { ics: icsText }); setIcsText(""); setShowIcs(false); onNotice(`Imported ${r.imported} event(s).`); });
                }}>
                  <div className="between">
                    <strong style={{ fontSize: 13 }}><CalendarPlus size={14} style={{ verticalAlign: "-2px", marginRight: 6 }} /> Import .ics Invite</strong>
                    <label className="btn sm" style={{ cursor: "pointer" }}>Choose .ics<input type="file" accept=".ics,text/calendar" style={{ display: "none" }} onChange={(e) => { e.target.files?.[0]?.text().then(setIcsText).catch(() => {}); }} /></label>
                  </div>
                  <textarea value={icsText} onChange={(e) => setIcsText(e.target.value)} placeholder="BEGIN:VCALENDAR..." />
                  <div className="row"><button type="submit" className="btn primary sm" disabled={busy !== null || !icsText.trim()}>Import</button><button type="button" className="btn ghost sm" onClick={() => setShowIcs(false)}>Close</button></div>
                </form>
              )}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
