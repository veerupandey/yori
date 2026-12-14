import { useState } from "react";
import { CalendarClock, Plus, Repeat, Trash2 } from "lucide-react";
import { apiSend, useFields, useRun } from "../api";
import { Card, FieldList } from "../components/UiKit";

interface Props {
  timezone?: string; schedules: any[]; onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void; onError: (msg: string) => void;
}

export function ScheduleView({ timezone, schedules, onUpdated, onNotice, onError }: Props) {
  const [showForm, setShowForm] = useState(false);
  const { f, setF, val, set } = useFields({ cadence: "daily", time: "09:00" });
  const { busy, run } = useRun(onNotice, onError, onUpdated);

  const ownerTz = timezone || Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  const todayIso = () => {
    try { return new Intl.DateTimeFormat("en-CA", { timeZone: ownerTz, year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date()); }
    catch { return new Date().toISOString().slice(0, 10); }
  };
  const cadence = val("cadence", "daily");
  const needsDate = cadence === "once" || cadence === "weekly" || cadence === "monthly";

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Schedule &amp; Routines</h1>
            <p className="view-subtitle">Scheduled reminders and recurring autonomous routines ({ownerTz}).</p>
          </div>
          <button type="button" className="btn primary sm" onClick={() => setShowForm((v) => !v)}>
            <Plus size={14} /> {showForm ? "Close" : "New Schedule"}
          </button>
        </div>

        <div className="stack" style={{ gap: 16 }}>
          {(showForm || !schedules.length) && (
            <Card title="New Schedule or Reminder" icon={<CalendarClock size={16} />} style={showForm ? { borderColor: "var(--accent)" } : undefined}>
              <form className="stack" onSubmit={(e) => {
                e.preventDefault();
                if (!val("name").trim() || !val("inst").trim()) return;
                const timing: Record<string, string> = { cadence, time: val("time", "09:00") || "09:00", timezone: ownerTz };
                if (needsDate) timing.start_date = val("date") || todayIso();
                void run("sched", async () => {
                  await apiSend("/api/desk/schedules", "POST", { name: val("name").trim(), instruction: val("inst").trim(), timing });
                  setF({ cadence: "daily", time: "09:00" }); setShowForm(false);
                }, cadence === "once" ? "Reminder scheduled." : "Recurring routine created.");
              }}>
                <div className="grid-2">
                  <FieldList f={f} set={set} specs={[
                    { k: "name", l: "Name", ph: "e.g. Morning brief, Call dentist" },
                    { k: "cadence", l: "Cadence", t: "select", def: "daily", opts: [["daily", "Daily"], ["weekdays", "Weekdays"], ["weekly", "Weekly"], ["monthly", "Monthly"], ["once", "One-time reminder"]] },
                    { k: "date", l: "Start Date", t: "date", def: todayIso(), when: needsDate },
                    { k: "time", l: "Time (HH:MM)", t: "time", def: "09:00" },
                  ]} />
                </div>
                <FieldList f={f} set={set} specs={[{ k: "inst", l: "Instruction", t: "textarea", ph: "What should Yori do or remind you about?" }]} />
                <div className="row">
                  <button type="submit" className="btn primary" disabled={busy !== null || !val("name").trim() || !val("inst").trim()}>
                    {cadence === "once" ? "Schedule Reminder" : "Create Routine"}
                  </button>
                  {showForm && <button type="button" className="btn ghost" onClick={() => setShowForm(false)}>Cancel</button>}
                </div>
              </form>
            </Card>
          )}

          <Card title="Scheduled Routines & Reminders" icon={<Repeat size={16} />} right={<span className="pill tabular">{schedules.length}</span>}>
            {!schedules.length ? (
              <p className="muted" style={{ margin: 0 }}>No schedules or reminders yet. Create one above or ask Yori in Desk.</p>
            ) : schedules.map((s: any, idx: number) => (
              <div className="list-item between" key={s.id || idx}>
                <div style={{ minWidth: 0, flex: 1 }}>
                  <div className="row" style={{ gap: 6 }}>
                    <strong>{s.name || s.id}</strong>
                    <span className={`pill ${s.active === false ? "warn" : "ok"}`}>
                      {s.timing?.cadence || "scheduled"}{s.timing?.time ? ` · ${s.timing.time}` : ""}{s.timing?.start_date ? ` · ${s.timing.start_date}` : ""}
                    </span>
                  </div>
                  {s.instruction && <div className="subtle" style={{ marginTop: 3 }}>{s.instruction}</div>}
                </div>
                {s.id && (
                  <button type="button" className="btn ghost icon-only" title="Delete schedule" disabled={busy !== null} onClick={() => run(`ds:${s.id}`, () => apiSend(`/api/desk/schedules/${encodeURIComponent(s.id)}`, "DELETE"), "Schedule deleted.")}>
                    <Trash2 size={14} />
                  </button>
                )}
              </div>
            ))}
          </Card>
        </div>
      </div>
    </div>
  );
}
