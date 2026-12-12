import React, { useEffect, useRef, useState } from "react";
import { api, Overview, OwnerProfile } from "./api";
import { ChannelsPanel } from "./ChannelsPanel";
import { IntegrationsPanel } from "./IntegrationsPanel";
import { MemoryPanel } from "./MemoryPanel";
import { ModelsPanel } from "./ModelsPanel";
import { OwnerControlsPanel } from "./OwnerControlsPanel";

type Tab = "today" | "connections" | "memory" | "you";
type TodayView = "chat" | "schedules" | "files";

function deliveryBadgeClass(state: string): string {
  if (state === "accepted" || state === "delivered") return "badge active";
  if (state === "held" || state === "unconfirmed" || state === "queued" || state === "sending") {
    return "badge waiting";
  }
  return "badge danger";
}

export default function App() {
  const [auth, setAuth] = useState<{ authenticated: boolean; mode: "local" | "hub" } | null>(null);
  const [tab, setTab] = useState<Tab>("today");
  const [todayView, setTodayView] = useState<TodayView>("chat");
  const [overview, setOverview] = useState<Overview | null>(null);
  const [profile, setProfile] = useState<OwnerProfile>({});
  const [channels, setChannels] = useState<Record<string, any>>({});
  const [files, setFiles] = useState<any[]>([]);
  const [schedules, setSchedules] = useState<any[]>([]);
  const [responsibilities, setResponsibilities] = useState<any[]>([]);
  const [monitors, setMonitors] = useState<any[]>([]);
  const [grants, setGrants] = useState<any[]>([]);
  const [suggestions, setSuggestions] = useState<any[]>([]);
  const [skills, setSkills] = useState<any[]>([]);
  const [kagehaMeta, setKagehaMeta] = useState<any>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [staleScreen, setStaleScreen] = useState(false);

  // Composer & form state
  const [draft, setDraft] = useState("");
  const [attachedTokens, setAttachedTokens] = useState<string[]>([]);
  const [questionDrafts, setQuestionDrafts] = useState<Record<string, string>>({});
  const [sending, setSending] = useState(false);
  const [remTitle, setRemTitle] = useState("");
  const [remWhen, setRemWhen] = useState("");
  const [icsText, setIcsText] = useState("");
  const [schedName, setSchedName] = useState("");
  const [schedInstruction, setSchedInstruction] = useState("");
  const [schedCadence, setSchedCadence] = useState<"daily" | "weekdays" | "weekly" | "monthly" | "once">("daily");
  const [schedTime, setSchedTime] = useState("09:00");
  const dirtyProfile = useRef(false);
  const dirtySettings = useRef(false);
  const [inviteCode, setInviteCode] = useState("");
  const [kagehaReachable, setKagehaReachable] = useState<boolean>(true);
  const [kagehaUrlInput, setKagehaUrlInput] = useState("http://127.0.0.1:8787");
  const [kagehaTokenInput, setKagehaTokenInput] = useState("");
  const [publicUrl, setPublicUrl] = useState(window.location.origin);
  const [integrations, setIntegrations] = useState<Record<string, any>>({});
  const [liveConnected, setLiveConnected] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [showAdvanced, setShowAdvanced] = useState(false);
  const [checklistDismissed, setChecklistDismissed] = useState<boolean>(
    () => localStorage.getItem("yori_checklist_dismissed") === "1"
  );

  useEffect(() => {
    bootstrap();
  }, []);

  useEffect(() => {
    if (!auth?.authenticated) return;
    const es = new EventSource("/api/desk/stream", { withCredentials: true });
    es.addEventListener("ready", () => {
      setLiveConnected(true);
      setStaleScreen(false);
    });
    es.addEventListener("inbound", () => refreshAll());
    es.addEventListener("update", () => refreshAll());
    es.onerror = () => {
      setLiveConnected(false);
      setStaleScreen(true);
    };
    const onFocus = () => refreshAll();
    window.addEventListener("online", onFocus);
    return () => {
      window.removeEventListener("online", onFocus);
      es.close();
      setLiveConnected(false);
    };
  }, [auth?.authenticated]);

  async function bootstrap() {
    setError(null);
    const hash = new URLSearchParams(window.location.hash.replace(/^#/, ""));
    const magic = hash.get("magic");
    const invite = hash.get("invite");

    try {
      if (magic) {
        await api("/api/auth/magic", { method: "POST", body: JSON.stringify({ token: magic }) });
        window.history.replaceState(null, "", window.location.pathname);
      } else if (invite) {
        await api("/api/auth/invite", { method: "POST", body: JSON.stringify({ code: invite }) });
        window.history.replaceState(null, "", window.location.pathname);
      }
      const me = await api<{ authenticated: boolean; mode: "local" | "hub" }>("/api/auth/me");
      setAuth(me);
      if (me.authenticated) {
        await refreshAll();
      }
    } catch (e: any) {
      setError(e.message);
      const fallback = await api<{ authenticated: boolean; mode: "local" | "hub" }>("/api/auth/me").catch(() => ({
        authenticated: false,
        mode: "local" as const,
      }));
      setAuth(fallback);
    }
  }

  async function refreshAll() {
    try {
      const [ov, health] = await Promise.all([
        api<Overview>("/api/desk/overview"),
        api<{ kageha_reachable?: boolean }>("/health").catch(() => ({ kageha_reachable: false })),
      ]);
      setOverview((prev) =>
        dirtySettings.current && prev ? { ...ov, tenant: prev.tenant } : ov
      );
      setKagehaReachable(Boolean(health.kageha_reachable));
      setStaleScreen(false);
      if (ov.tenant?.kageha_url) setKagehaUrlInput(ov.tenant.kageha_url);
      if (ov.tenant?.public_url) setPublicUrl(ov.tenant.public_url);

      const [prof, ch, fl, sc, intg, resp, mon, grt, sug, sk, meta] = await Promise.allSettled([
        api<{ profile: OwnerProfile | null }>("/api/desk/profile"),
        api<{ channels: Record<string, any>; public_url?: string }>("/api/desk/channels"),
        api<{ files: any[] }>("/api/desk/files"),
        api<{ jobs?: any[]; schedules?: any[] }>("/api/desk/schedules"),
        api<any>("/api/desk/integrations"),
        api<{ responsibilities?: any[] }>("/api/desk/kageha/responsibilities"),
        api<{ monitors?: any[] }>("/api/desk/kageha/monitoring"),
        api<{ grants?: any[] }>("/api/desk/kageha/grants"),
        api<{ suggestions?: any[] }>("/api/desk/kageha/grants/suggestions"),
        api<{ skills?: any[] }>("/api/desk/kageha/extensions/skills"),
        api<any>("/api/desk/kageha/meta"),
      ]);
      if (prof.status === "fulfilled" && prof.value.profile && !dirtyProfile.current) {
        setProfile(prof.value.profile);
      }
      if (ch.status === "fulfilled") {
        setChannels(ch.value.channels || {});
        if (ch.value.public_url) setPublicUrl(ch.value.public_url);
      }
      if (fl.status === "fulfilled") setFiles(fl.value.files || []);
      if (sc.status === "fulfilled") {
        const list = Array.isArray(sc.value) ? sc.value : sc.value.jobs || sc.value.schedules || [];
        setSchedules(list);
      }
      if (intg.status === "fulfilled") {
        setIntegrations(intg.value || {});
        if (intg.value?.public_url) setPublicUrl(intg.value.public_url);
      }
      if (resp.status === "fulfilled") setResponsibilities(resp.value.responsibilities || []);
      if (mon.status === "fulfilled") setMonitors(mon.value.monitors || []);
      if (grt.status === "fulfilled") setGrants(grt.value.grants || []);
      if (sug.status === "fulfilled") setSuggestions(sug.value.suggestions || []);
      if (sk.status === "fulfilled") setSkills(sk.value.skills || []);
      if (meta.status === "fulfilled") setKagehaMeta(meta.value || null);
    } catch (e: any) {
      setError(e.message);
    }
  }

  async function localSignIn() {
    setError(null);
    try {
      await api("/api/auth/local", { method: "POST", body: JSON.stringify({}) });
      setAuth({ authenticated: true, mode: "local" });
      await refreshAll();
    } catch (e: any) {
      setError(e.message);
    }
  }

  async function redeemInvite(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    try {
      await api("/api/auth/invite", { method: "POST", body: JSON.stringify({ code: inviteCode.trim() }) });
      setAuth({ authenticated: true, mode: "hub" });
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function sendDeskMessage(e: React.FormEvent) {
    e.preventDefault();
    if (!draft.trim() || sending) return;
    setSending(true);
    setError(null);
    setNotice(null);
    try {
      await api("/api/desk/send", {
        method: "POST",
        body: JSON.stringify({
          text: draft.trim(),
          client_send_id: `desk-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
          media: attachedTokens.map((token) => ({ token })),
        }),
      });
      setDraft("");
      setAttachedTokens([]);
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    } finally {
      setSending(false);
    }
  }

  async function answerQuestion(questionId: string, sessionId: string, threadId: string, skip = false) {
    const answer = (questionDrafts[threadId] || "").trim();
    if (!skip && !answer) return;
    setError(null);
    setNotice(null);
    try {
      await api("/api/desk/questions", {
        method: "POST",
        body: JSON.stringify({
          question_id: questionId,
          session_id: sessionId,
          thread_id: threadId,
          answer: skip ? undefined : answer,
          skip,
        }),
      });
      setQuestionDrafts((prev) => ({ ...prev, [threadId]: "" }));
      setNotice(skip ? "Skipped question." : "Answer sent.");
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function decideApproval(approvalId: string, decision: "approve" | "deny", sessionId: string, threadId: string) {
    setError(null);
    try {
      await api("/api/desk/approvals", {
        method: "POST",
        body: JSON.stringify({ approval_id: approvalId, decision, session_id: sessionId, thread_id: threadId }),
      });
      setNotice(decision === "approve" ? "Approved." : "Denied.");
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function controlThread(threadId: string, action: "pause" | "resume" | "stop") {
    setError(null);
    try {
      await api(`/api/desk/threads/${threadId}/control`, {
        method: "POST",
        body: JSON.stringify({ action }),
      });
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function addReminder(e: React.FormEvent) {
    e.preventDefault();
    if (!remTitle.trim() || !remWhen) return;
    const dueMs = new Date(remWhen).getTime();
    if (Number.isNaN(dueMs)) return setError("Pick a valid date and time.");
    setError(null);
    try {
      await api("/api/desk/reminders", {
        method: "POST",
        body: JSON.stringify({ title: remTitle.trim(), due_at: dueMs }),
      });
      setRemTitle("");
      setRemWhen("");
      setNotice("Reminder scheduled.");
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function cancelReminder(id: string) {
    setError(null);
    setNotice(null);
    try {
      await api(`/api/desk/reminders/${id}`, { method: "DELETE" });
      setNotice("Reminder cancelled.");
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function addSchedule(e: React.FormEvent) {
    e.preventDefault();
    if (!schedName.trim() || !schedInstruction.trim()) return;
    setError(null);
    setNotice(null);
    try {
      const timing: Record<string, string> = {
        cadence: schedCadence,
        time: schedTime || "09:00",
        timezone: overview?.tenant.timezone || "UTC",
      };
      if (schedCadence === "once" || schedCadence === "weekly" || schedCadence === "monthly") {
        timing.start_date = new Date().toISOString().slice(0, 10);
      }
      await api("/api/desk/schedules", {
        method: "POST",
        body: JSON.stringify({
          name: schedName.trim(),
          instruction: schedInstruction.trim(),
          timing,
        }),
      });
      setSchedName("");
      setSchedInstruction("");
      setNotice("Recurring schedule created in Kageha.");
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function deleteSchedule(id: string) {
    setError(null);
    setNotice(null);
    try {
      await api(`/api/desk/schedules/${encodeURIComponent(id)}`, { method: "DELETE" });
      setNotice("Schedule deleted.");
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function importIcs(e: React.FormEvent) {
    e.preventDefault();
    if (!icsText.trim()) return;
    try {
      const r = await api<{ imported: number }>("/api/desk/events/ics", {
        method: "POST",
        body: JSON.stringify({ ics: icsText }),
      });
      setIcsText("");
      setNotice(`Imported ${r.imported} calendar event(s).`);
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function saveTenantSettings(e: React.FormEvent) {
    e.preventDefault();
    if (!overview) return;
    setError(null);
    setNotice(null);
    try {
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
      setNotice("Preferences & quiet hours saved.");
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function saveKagehaConnection(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    setNotice(null);
    try {
      const res = await api<{ kageha_reachable: boolean }>("/api/desk/kageha", {
        method: "PUT",
        body: JSON.stringify({
          kageha_url: kagehaUrlInput.trim(),
          kageha_token: kagehaTokenInput.trim() || undefined,
        }),
      });
      setKagehaReachable(res.kageha_reachable);
      setNotice(
        res.kageha_reachable
          ? "Connected to Kageha runtime."
          : "Saved Kageha URL, but Kageha is not reachable yet."
      );
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function handleFileUpload(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0];
    if (!file) return;
    setUploading(true);
    setError(null);
    try {
      const form = new FormData();
      form.append("file", file);
      const res = await fetch("/api/desk/files", {
        method: "POST",
        credentials: "include",
        body: form,
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.error || "Upload failed");
      setNotice(`Uploaded ${file.name}.`);
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    } finally {
      setUploading(false);
      e.target.value = "";
    }
  }

  async function removeFile(token: string) {
    setError(null);
    try {
      await api(`/api/desk/files/${token}`, { method: "DELETE" });
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  function dismissChecklist() {
    localStorage.setItem("yori_checklist_dismissed", "1");
    setChecklistDismissed(true);
  }

  if (!auth) {
    return (
      <div className="app">
        <p className="muted" role="status">Connecting to Yori…</p>
      </div>
    );
  }

  if (!auth.authenticated) {
    return (
      <main className="app">
        <div className="topbar">
          <div className="brand">Yori <span>personal assistant</span></div>
        </div>
        {error && <div className="error" role="alert">{error}</div>}
        <div className="card">
          <h2>Start with Yori</h2>
          <p className="muted">
            {auth.mode === "local"
              ? "Sign in locally to start your first conversation right away, then verify a messaging channel when ready."
              : "Enter your single-use invitation code to activate your personal assistant."}
          </p>
          {auth.mode === "local" ? (
            <button className="primary" onClick={localSignIn}>Start Locally</button>
          ) : (
            <form onSubmit={redeemInvite} className="stack">
              <label htmlFor="invite-code" className="muted">Invitation code</label>
              <input
                id="invite-code"
                value={inviteCode}
                onChange={(e) => setInviteCode(e.target.value)}
                placeholder="Paste invitation code"
                autoComplete="one-time-code"
              />
              <button className="primary" type="submit">Redeem Invite</button>
            </form>
          )}
        </div>
      </main>
    );
  }

  const pendingDecisions = overview?.pending_decisions || [];
  const deliveries = overview?.deliveries || [];
  const verifiedLinks = overview?.links || [];
  const activeLinkCount = verifiedLinks.filter((l) => l.status === "active").length;
  const hasConversation = Boolean(overview?.messages?.length);

  return (
    <div className="app">
      <header className="topbar">
        <div className="brand">
          Yori <span>{auth.mode === "hub" ? "managed" : "local"}</span>
        </div>
        <div className="row">
          <span
            className={`badge ${liveConnected ? "active" : "waiting"}`}
            aria-label={liveConnected ? "Live connection active" : "Disconnected from live updates"}
          >
            {liveConnected ? "Live" : "Reconnecting"}
          </span>
          <button type="button" onClick={refreshAll} aria-label="Refresh and sync state">
            Sync
          </button>
        </div>
      </header>

      {staleScreen && (
        <div className="callout warn" role="alert" style={{ marginBottom: 12 }}>
          <div className="between">
            <span>Connection interrupted—some items may be stale.</span>
            <button type="button" className="primary" onClick={refreshAll}>Reconnect &amp; Sync</button>
          </div>
        </div>
      )}
      {!kagehaReachable && (
        <div className="callout warn" role="alert" style={{ marginBottom: 12 }}>
          <div className="between">
            <span>Kageha runtime is unreachable. Open You → Advanced to inspect connection diagnostics.</span>
            <button
              type="button"
              onClick={() => {
                setTab("you");
                setShowAdvanced(true);
              }}
            >
              Diagnostics
            </button>
          </div>
        </div>
      )}
      {error && <div className="error" role="alert">{error}</div>}
      {notice && <div className="notice" role="status">{notice}</div>}

      {tab === "today" && (
        <main aria-label="Today">
          {!checklistDismissed && (!hasConversation || activeLinkCount === 0) && (
            <div className="card" aria-label="Getting started">
              <div className="between" style={{ marginBottom: 8 }}>
                <h2 style={{ margin: 0 }}>Quick Start</h2>
                <button type="button" onClick={dismissChecklist}>Dismiss</button>
              </div>
              <div className="stack">
                <div className="between">
                  <span>1. Start your first conversation below {hasConversation ? "✓" : ""}</span>
                  <span className={`badge ${hasConversation ? "active" : "waiting"}`}>
                    {hasConversation ? "Done" : "Ready"}
                  </span>
                </div>
                <div className="between">
                  <span>2. Verify a messaging channel &amp; test ping {activeLinkCount > 0 ? "✓" : ""}</span>
                  <button type="button" onClick={() => setTab("connections")}>
                    {activeLinkCount > 0 ? "Manage" : "Verify Channel"}
                  </button>
                </div>
                <div className="between">
                  <span>3. Optional: connect email/calendar &amp; choose monitoring</span>
                  <button type="button" onClick={() => setTab("connections")}>Connections</button>
                </div>
              </div>
            </div>
          )}

          <div className="subtabs" role="tablist" aria-label="Today views">
            <button
              type="button"
              role="tab"
              aria-selected={todayView === "chat"}
              className={todayView === "chat" ? "active" : ""}
              onClick={() => setTodayView("chat")}
            >
              Overview &amp; Chat
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={todayView === "schedules"}
              className={todayView === "schedules" ? "active" : ""}
              onClick={() => setTodayView("schedules")}
            >
              Checks &amp; Schedules ({(overview?.reminders.length || 0) + schedules.length})
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={todayView === "files"}
              className={todayView === "files" ? "active" : ""}
              onClick={() => setTodayView("files")}
            >
              Files ({files.length})
            </button>
          </div>

          {todayView === "chat" && (
            <>
              <div className="card" aria-label="Ask Yori">
                <h2>Ask Yori</h2>
                <form onSubmit={sendDeskMessage} className="stack">
                  <textarea
                    aria-label="Message to Yori"
                    value={draft}
                    onChange={(e) => setDraft(e.target.value)}
                    placeholder="Ask Yori to research, coordinate, draft, schedule, or follow up…"
                    onKeyDown={(e) => {
                      if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
                        e.preventDefault();
                        sendDeskMessage(e as any);
                      }
                    }}
                  />
                  <div className="between">
                    <label style={{ cursor: "pointer" }}>
                      <span className="badge working" style={{ padding: "6px 10px" }}>
                        {uploading ? "Uploading…" : "+ Attach"}
                      </span>
                      <input type="file" onChange={handleFileUpload} disabled={uploading} style={{ display: "none" }} />
                    </label>
                    <button className="primary" type="submit" disabled={sending || !draft.trim()}>
                      {sending ? "Working…" : "Send"}
                    </button>
                  </div>
                </form>
              </div>

              {pendingDecisions.length > 0 && (
                <div className="card" aria-label="Decisions waiting on you">
                  <h2>Decisions Waiting on You ({pendingDecisions.length})</h2>
                  {pendingDecisions.map((d) => {
                    const expStr = d.expires_at ? new Date(d.expires_at > 1e11 ? d.expires_at : d.expires_at * 1000).toLocaleString() : "No expiry";
                    return (
                      <div className="item" key={d.id}>
                        <div className="between" style={{ marginBottom: 6 }}>
                          <strong>{d.kind === "approval" ? "Approval" : d.kind === "browser_handoff" ? "Browser Handoff" : "Question"} · {d.decision_id}</strong>
                          <span className="badge waiting">Expires: {expStr}</span>
                        </div>
                        <p style={{ margin: "4px 0 8px" }}>{d.detail || "Review details before approving."}</p>
                        <div className="muted" style={{ marginBottom: 8 }}>
                          Session: <code>{d.kageha_session_id}</code>
                        </div>
                        {d.kind === "approval" && (
                          <div className="row">
                            <button
                              type="button"
                              className="primary"
                              onClick={() => decideApproval(d.decision_id, "approve", d.kageha_session_id, d.thread_id)}
                            >
                              Approve
                            </button>
                            <button
                              type="button"
                              className="danger"
                              onClick={() => decideApproval(d.decision_id, "deny", d.kageha_session_id, d.thread_id)}
                            >
                              Deny
                            </button>
                          </div>
                        )}
                        {d.kind === "browser_handoff" && overview && (
                          <a
                            className="btn-link"
                            href={`${overview.tenant.kageha_url}/?session=${d.kageha_session_id}&focus=browser&surface=browser`}
                            target="_blank"
                            rel="noreferrer"
                          >
                            Open Verification Handoff
                          </a>
                        )}
                        {d.kind === "question" && (
                          <div className="row">
                            <input
                              style={{ flex: 1 }}
                              aria-label={`Reply to question ${d.decision_id}`}
                              value={questionDrafts[d.thread_id] || ""}
                              onChange={(e) =>
                                setQuestionDrafts((prev) => ({ ...prev, [d.thread_id]: e.target.value }))
                              }
                              placeholder="Type your answer…"
                            />
                            <button
                              type="button"
                              className="primary"
                              onClick={() => answerQuestion(d.decision_id, d.kageha_session_id, d.thread_id, false)}
                            >
                              Reply
                            </button>
                            <button
                              type="button"
                              onClick={() => answerQuestion(d.decision_id, d.kageha_session_id, d.thread_id, true)}
                            >
                              Skip
                            </button>
                          </div>
                        )}
                      </div>
                    );
                  })}
                </div>
              )}

              <div className="card" aria-label="Active work and next checks">
                <h2>Active Work &amp; Next Checks</h2>
                {!overview?.threads.length && !responsibilities.length ? (
                  <p className="muted">Nothing active yet. Send a message above to begin.</p>
                ) : (
                  <>
                    {(overview?.threads || []).map((t) => {
                      const approvalId = t.waiting_for?.startsWith("approval:")
                        ? t.waiting_for.slice("approval:".length)
                        : null;
                      const questionId = t.waiting_for?.startsWith("question:")
                        ? t.waiting_for.slice("question:".length)
                        : null;
                      return (
                        <div className="item" key={t.id}>
                          <div className="between" style={{ marginBottom: 6 }}>
                            <div>
                              <strong>{t.title || "Conversation"}</strong>{" "}
                              <span className={`badge ${t.state === "waiting" ? "waiting" : t.state === "working" ? "working" : ""}`}>
                                Task: {t.state}
                              </span>
                            </div>
                            <span className="muted">{t.channel_id}</span>
                          </div>
                          {questionId && (
                            <div className="row" style={{ marginBottom: 8 }}>
                              <input
                                style={{ flex: 1 }}
                                value={questionDrafts[t.id] || ""}
                                onChange={(e) =>
                                  setQuestionDrafts((prev) => ({ ...prev, [t.id]: e.target.value }))
                                }
                                placeholder="Reply to Yori's question…"
                              />
                              <button
                                type="button"
                                className="primary"
                                onClick={() => answerQuestion(questionId, t.kageha_session_id, t.id, false)}
                              >
                                Send
                              </button>
                            </div>
                          )}
                          <div className="row">
                            {approvalId && (
                              <>
                                <button
                                  type="button"
                                  className="primary"
                                  onClick={() => decideApproval(approvalId, "approve", t.kageha_session_id, t.id)}
                                >
                                  Approve
                                </button>
                                <button
                                  type="button"
                                  className="danger"
                                  onClick={() => decideApproval(approvalId, "deny", t.kageha_session_id, t.id)}
                                >
                                  Deny
                                </button>
                              </>
                            )}
                            {t.waiting_for === "browser_handoff" && overview && (
                              <a
                                className="btn-link"
                                href={`${overview.tenant.kageha_url}/?session=${t.kageha_session_id}&focus=browser&surface=browser`}
                                target="_blank"
                                rel="noreferrer"
                              >
                                Open Browser Handoff
                              </a>
                            )}
                            {t.state === "paused" ? (
                              <button type="button" onClick={() => controlThread(t.id, "resume")}>Resume</button>
                            ) : (
                              <button type="button" onClick={() => controlThread(t.id, "pause")}>Pause</button>
                            )}
                            <button type="button" onClick={() => controlThread(t.id, "stop")}>Cancel</button>
                          </div>
                        </div>
                      );
                    })}
                    {responsibilities.map((r: any) => (
                      <div className="item between" key={r.id}>
                        <div>
                          <strong>{r.title}</strong> <span className="badge working">{r.state}</span>
                          <div className="muted">
                            {r.wakeup_at
                              ? `Next check: ${new Date(r.wakeup_at * 1000).toLocaleString()}`
                              : "Event-driven (no timer queued)"}
                            {r.monitoring_source ? ` · ${r.monitoring_source}` : ""}
                          </div>
                        </div>
                        <span className="badge">Rev {r.revision}</span>
                      </div>
                    ))}
                  </>
                )}
              </div>

              {deliveries.length > 0 && (
                <div className="card" aria-label="Delivery receipts">
                  <h2>Channel Delivery Status (Separate from Task Completion)</h2>
                  {deliveries.slice(0, 8).map((d) => (
                    <div className="item between" key={d.id}>
                      <div>
                        <strong>{d.channel_id}</strong> → <code>{d.peer_id}</code> ({d.category})
                        <div className="muted">
                          {new Date(d.created_at).toLocaleTimeString()}
                          {d.provider_receipt ? ` · receipt ${d.provider_receipt}` : ""}
                          {d.suppression_reason ? ` · ${d.suppression_reason}` : ""}
                        </div>
                      </div>
                      <span className={deliveryBadgeClass(d.delivery_state)}>
                        Delivery: {d.delivery_state}
                      </span>
                    </div>
                  ))}
                </div>
              )}

              <div className="card" aria-label="Recent messages">
                <h2>Recent Conversation</h2>
                {!overview?.messages.length ? (
                  <p className="muted">No messages yet.</p>
                ) : (
                  [...overview.messages].reverse().slice(-15).map((m) => (
                    <div className={`msg ${m.direction}`} key={m.id}>
                      {m.body && <div>{m.body}</div>}
                      {Array.isArray(m.media) && m.media.length > 0 && (
                        <div className="msg-media">
                          {m.media.map((item, idx) => {
                            const src =
                              item.desk_url ||
                              (item.token ? `/api/desk/files/${item.token}` : item.url || "");
                            if (!src) return null;
                            const name = item.name || "attachment";
                            const mime = (item.mime_type || "").toLowerCase();
                            const lower = name.toLowerCase();
                            const isImg = mime.startsWith("image/") || /\.(png|jpe?g|webp|gif)$/.test(lower);
                            const isVid = mime.startsWith("video/") || /\.(mp4|mov|webm)$/.test(lower);
                            if (isImg) {
                              return (
                                <a key={idx} href={src} target="_blank" rel="noreferrer" title={name}>
                                  <img className="msg-thumb" src={src} alt={name} loading="lazy" />
                                </a>
                              );
                            }
                            if (isVid) {
                              return <video key={idx} className="msg-video" src={src} controls playsInline />;
                            }
                            return (
                              <a key={idx} className="btn-link" href={src} target="_blank" rel="noreferrer">
                                {name}
                              </a>
                            );
                          })}
                        </div>
                      )}
                    </div>
                  ))
                )}
              </div>
            </>
          )}

          {todayView === "schedules" && overview && (
            <>
              <div className="card">
                <h2>New Reminder</h2>
                <form onSubmit={addReminder}>
                  <div className="field">
                    <label htmlFor="rem-title">What should I remind you about?</label>
                    <input id="rem-title" value={remTitle} onChange={(e) => setRemTitle(e.target.value)} placeholder="Call dentist" />
                  </div>
                  <div className="field">
                    <label htmlFor="rem-when">When</label>
                    <input id="rem-when" type="datetime-local" value={remWhen} onChange={(e) => setRemWhen(e.target.value)} />
                  </div>
                  <button className="primary" type="submit">Add Reminder</button>
                </form>
              </div>

              <div className="card">
                <h2>Reminders</h2>
                {!overview.reminders.length ? (
                  <p className="muted">No reminders scheduled.</p>
                ) : (
                  overview.reminders.map((r) => (
                    <div className="item between" key={r.id}>
                      <div>
                        <div><strong>{r.title}</strong> <span className="badge">{r.status}</span></div>
                        <div className="muted">{new Date(r.due_at).toLocaleString()}</div>
                      </div>
                      {r.status === "pending" && (
                        <button type="button" onClick={() => cancelReminder(r.id)}>Cancel</button>
                      )}
                    </div>
                  ))
                )}
              </div>

              <div className="card">
                <h2>Followed Calendar Events &amp; ICS Import</h2>
                {overview.events.map((ev) => (
                  <div className="item" key={ev.id}>
                    <strong>{ev.title}</strong>
                    <div className="muted">
                      {new Date(ev.start_at).toLocaleString()} ({ev.timezone}){ev.location ? ` · ${ev.location}` : ""}
                    </div>
                  </div>
                ))}
                <form onSubmit={importIcs} style={{ marginTop: 12 }}>
                  <div className="field">
                    <label htmlFor="ics-text">Paste .ics invite text</label>
                    <textarea id="ics-text" value={icsText} onChange={(e) => setIcsText(e.target.value)} placeholder="BEGIN:VCALENDAR..." />
                  </div>
                  <button type="submit">Import ICS</button>
                </form>
              </div>

              <div className="card">
                <h2>Recurring Checks &amp; Schedules</h2>
                {!schedules.length ? (
                  <p className="muted">No recurring schedules configured.</p>
                ) : (
                  schedules.map((s: any, idx: number) => (
                    <div className="item between" key={s.id || idx}>
                      <div>
                        <strong>{s.name || s.id}</strong>
                        <div className="muted">{s.timing?.cadence || "scheduled"} · {s.active === false ? "paused" : "active"}</div>
                      </div>
                      {s.id && <button type="button" onClick={() => deleteSchedule(s.id)}>Delete</button>}
                    </div>
                  ))
                )}
                <form onSubmit={addSchedule} style={{ marginTop: 12 }}>
                  <div className="row" style={{ marginBottom: 8 }}>
                    <input
                      style={{ flex: 1 }}
                      aria-label="Schedule name"
                      value={schedName}
                      onChange={(e) => setSchedName(e.target.value)}
                      placeholder="Schedule name (e.g. Morning brief)"
                    />
                    <select
                      aria-label="Schedule cadence"
                      style={{ width: "auto" }}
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
                      aria-label="Schedule time"
                      style={{ width: "auto" }}
                      type="time"
                      value={schedTime}
                      onChange={(e) => setSchedTime(e.target.value)}
                    />
                  </div>
                  <div className="row">
                    <input
                      style={{ flex: 1 }}
                      aria-label="Schedule instruction"
                      value={schedInstruction}
                      onChange={(e) => setSchedInstruction(e.target.value)}
                      placeholder="Instruction for Yori to run…"
                    />
                    <button className="primary" type="submit">Add Schedule</button>
                  </div>
                </form>
              </div>
            </>
          )}

          {todayView === "files" && (
            <div className="card" aria-label="Files shelf">
              <div className="between" style={{ marginBottom: 12 }}>
                <h2 style={{ margin: 0 }}>Files &amp; Deliverables</h2>
                <label style={{ cursor: "pointer" }}>
                  <span className="badge working" style={{ padding: "6px 12px" }}>
                    {uploading ? "Uploading…" : "+ Upload File"}
                  </span>
                  <input type="file" onChange={handleFileUpload} disabled={uploading} style={{ display: "none" }} />
                </label>
              </div>
              {!files.length ? (
                <p className="muted">No shared files or deliverables yet.</p>
              ) : (
                files.map((f) => {
                  const fileUrl = f.url || `/api/desk/files/${f.token}`;
                  const isImg = String(f.mime_type || "").startsWith("image/");
                  return (
                    <div className="item between" key={f.token}>
                      <div className="row" style={{ flex: 1 }}>
                        {isImg && (
                          <a href={fileUrl} target="_blank" rel="noreferrer">
                            <img className="file-thumb" src={fileUrl} alt={f.filename} loading="lazy" />
                          </a>
                        )}
                        <div>
                          <strong>{f.filename}</strong>
                          <div className="muted">{f.mime_type} · {(f.size_bytes / 1024).toFixed(1)} KB</div>
                        </div>
                      </div>
                      <div className="row">
                        <a className="btn-link" href={fileUrl} download={f.filename}>Download</a>
                        <button type="button" onClick={() => removeFile(f.token)}>Delete</button>
                      </div>
                    </div>
                  );
                })
              )}
            </div>
          )}
        </main>
      )}

      {tab === "connections" && (
        <main aria-label="Connections">
          <OwnerControlsPanel
            links={verifiedLinks}
            preferredLinkId={overview?.preferred_link_id || null}
            monitors={monitors}
            kagehaReachable={kagehaReachable}
            onUpdated={refreshAll}
            onNotice={(m) => {
              setError(null);
              setNotice(m);
            }}
            onError={(m) => setError(m || null)}
          />
          <ChannelsPanel
            mode={auth.mode}
            channels={channels}
            publicUrl={publicUrl}
            onUpdated={refreshAll}
            onNotice={(m) => {
              setError(null);
              setNotice(m);
            }}
            onError={(m) => setError(m || null)}
          />
          <IntegrationsPanel
            kagehaReachable={kagehaReachable}
            integrations={integrations}
            publicUrl={publicUrl}
            onUpdated={refreshAll}
            onNotice={(m) => {
              setError(null);
              setNotice(m);
            }}
            onError={(m) => setError(m || null)}
            onGoModels={() => {
              setTab("you");
              setShowAdvanced(true);
            }}
          />
        </main>
      )}

      {tab === "memory" && (
        <main aria-label="Memory">
          <MemoryPanel
            profile={profile}
            setProfile={setProfile}
            dirtyProfile={dirtyProfile}
            grants={grants}
            suggestions={suggestions}
            skills={skills}
            kagehaReachable={kagehaReachable}
            onUpdated={refreshAll}
            onNotice={(m) => {
              setError(null);
              setNotice(m);
            }}
            onError={(m) => setError(m || null)}
          />
        </main>
      )}

      {tab === "you" && overview && (
        <main aria-label="You">
          <div className="card">
            <h2>Quiet Hours, Brief &amp; Autonomy</h2>
            <form onSubmit={saveTenantSettings}>
              <div className="field">
                <label htmlFor="you-tz">Timezone (IANA)</label>
                <input
                  id="you-tz"
                  value={overview.tenant.timezone}
                  onChange={(e) => {
                    dirtySettings.current = true;
                    setOverview({ ...overview, tenant: { ...overview.tenant, timezone: e.target.value } });
                  }}
                />
              </div>
              <div className="row" style={{ marginBottom: 10 }}>
                <div style={{ flex: 1 }}>
                  <label htmlFor="q-start" className="muted">Quiet start hour (0–23)</label>
                  <input
                    id="q-start"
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
                <div style={{ flex: 1 }}>
                  <label htmlFor="q-end" className="muted">Quiet end hour (0–23)</label>
                  <input
                    id="q-end"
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
                <div style={{ flex: 1 }}>
                  <label htmlFor="d-hour" className="muted">Daily digest hour</label>
                  <input
                    id="d-hour"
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
              <div className="field">
                <label htmlFor="you-autonomy">Assistant Autonomy</label>
                <select
                  id="you-autonomy"
                  value={overview.tenant.autonomy || "full"}
                  onChange={(e) => {
                    dirtySettings.current = true;
                    setOverview({
                      ...overview,
                      tenant: { ...overview.tenant, autonomy: e.target.value as any },
                    });
                  }}
                >
                  <option value="full">Full autonomy (recommended — works freely, checks real external boundaries)</option>
                  <option value="auto_review">Routine autonomy (reviews sensitive external actions)</option>
                  <option value="ask">Ask before mutations</option>
                </select>
              </div>
              <button className="primary" type="submit">Save Preferences</button>
            </form>
          </div>

          <div className="card">
            <details
              className="advanced-panel"
              open={showAdvanced}
              onToggle={(e) => setShowAdvanced((e.target as HTMLDetailsElement).open)}
            >
              <summary>Advanced: Providers, Models &amp; Runtime Diagnostics</summary>
              <div style={{ marginTop: 14 }}>
                <ModelsPanel
                  kagehaReachable={kagehaReachable}
                  onUpdated={refreshAll}
                  onNotice={(m) => {
                    setError(null);
                    setNotice(m);
                  }}
                  onError={(m) => setError(m || null)}
                />

                <div className="card" style={{ marginTop: 12 }}>
                  <h2>Kageha Runtime &amp; Diagnostics</h2>
                  <p className="muted">
                    Status: <strong>{kagehaReachable ? "Connected" : "Unreachable"}</strong> · Mode: {auth.mode}
                    {kagehaMeta?.capabilities
                      ? ` · Recovery API: ${kagehaMeta.capabilities.replay_protection ? "Active" : "Legacy"}`
                      : ""}
                  </p>
                  <form onSubmit={saveKagehaConnection}>
                    <div className="field">
                      <label htmlFor="k-url">Kageha URL</label>
                      <input id="k-url" value={kagehaUrlInput} onChange={(e) => setKagehaUrlInput(e.target.value)} />
                    </div>
                    <div className="field">
                      <label htmlFor="k-tok">Kageha Token (leave blank to keep current)</label>
                      <input
                        id="k-tok"
                        type="password"
                        value={kagehaTokenInput}
                        onChange={(e) => setKagehaTokenInput(e.target.value)}
                      />
                    </div>
                    <button type="submit">Update Runtime Connection</button>
                  </form>
                </div>
              </div>
            </details>
          </div>
        </main>
      )}

      <nav className="tabbar" role="tablist" aria-label="Main navigation">
        {(
          [
            { id: "today", label: "Today" },
            { id: "connections", label: "Connections" },
            { id: "memory", label: "Memory" },
            { id: "you", label: "You" },
          ] as { id: Tab; label: string }[]
        ).map((item) => (
          <button
            key={item.id}
            type="button"
            role="tab"
            aria-selected={tab === item.id}
            className={tab === item.id ? "active" : ""}
            onClick={() => {
              setError(null);
              setNotice(null);
              setTab(item.id);
            }}
          >
            {item.label}
          </button>
        ))}
      </nav>
    </div>
  );
}
