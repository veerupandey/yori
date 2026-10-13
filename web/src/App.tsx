import React, { useEffect, useRef, useState } from "react";
import { api, Overview, OwnerProfile } from "./api";
import { ChannelsPanel } from "./ChannelsPanel";
import { IntegrationsPanel } from "./IntegrationsPanel";
import { ModelsPanel } from "./ModelsPanel";

type Tab = "desk" | "models" | "schedule" | "profile" | "channels" | "files";

export default function App() {
  const [auth, setAuth] = useState<{ authenticated: boolean; mode: "local" | "hub" } | null>(null);
  const [tab, setTab] = useState<Tab>("desk");
  const [overview, setOverview] = useState<Overview | null>(null);
  const [profile, setProfile] = useState<OwnerProfile>({});
  const [channels, setChannels] = useState<Record<string, any>>({});
  const [files, setFiles] = useState<any[]>([]);
  const [schedules, setSchedules] = useState<any[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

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
  const [checklistDismissed, setChecklistDismissed] = useState<boolean>(
    () => localStorage.getItem("yori_checklist_dismissed") === "1"
  );

  useEffect(() => {
    bootstrap();
  }, []);

  useEffect(() => {
    if (!auth?.authenticated) return;
    const es = new EventSource("/api/desk/stream", { withCredentials: true });
    es.addEventListener("ready", () => setLiveConnected(true));
    es.addEventListener("inbound", () => refreshAll());
    es.addEventListener("update", () => refreshAll());
    es.onerror = () => setLiveConnected(false);
    return () => {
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
      if (ov.tenant?.kageha_url) setKagehaUrlInput(ov.tenant.kageha_url);
      if (ov.tenant?.public_url) setPublicUrl(ov.tenant.public_url);
      const [prof, ch, fl, sc, intg] = await Promise.allSettled([
        api<{ profile: OwnerProfile | null }>("/api/desk/profile"),
        api<{ channels: Record<string, any>; public_url?: string }>("/api/desk/channels"),
        api<{ files: any[] }>("/api/desk/files"),
        api<{ jobs?: any[]; schedules?: any[] }>("/api/desk/schedules"),
        api<any>("/api/desk/integrations"),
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
        const list = Array.isArray(sc.value)
          ? sc.value
          : sc.value.jobs || sc.value.schedules || [];
        setSchedules(list);
      }
      if (intg.status === "fulfilled") {
        setIntegrations(intg.value || {});
        if (intg.value?.public_url) setPublicUrl(intg.value.public_url);
      }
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

  async function answerQuestion(
    questionId: string,
    sessionId: string,
    threadId: string,
    skip = false
  ) {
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

  async function clearProfile() {
    setError(null);
    setNotice(null);
    try {
      await api("/api/desk/profile", { method: "DELETE" });
      dirtyProfile.current = false;
      setProfile({});
      setNotice("Owner profile cleared.");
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

  async function saveProfile(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    setNotice(null);
    try {
      await api("/api/desk/profile", {
        method: "PUT",
        body: JSON.stringify({
          ...profile,
          name: profile.name || undefined,
          timezone: profile.timezone || undefined,
          communication: profile.communication || undefined,
          notes: profile.notes || undefined,
        }),
      });
      dirtyProfile.current = false;
      setNotice("Owner profile saved to Kageha.");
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
        }),
      });
      dirtySettings.current = false;
      setNotice("Delivery settings saved.");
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
          ? "Connected to Kageha engine."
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
    return <div className="app"><p className="muted">Connecting to Yori…</p></div>;
  }

  if (!auth.authenticated) {
    return (
      <div className="app">
        <div className="topbar">
          <div className="brand">Yori <span>powered by Kageha</span></div>
        </div>
        {error && <div className="error">{error}</div>}
        <div className="card">
          <h2>Sign in to Owner Desk</h2>
          {auth.mode === "local" ? (
            <>
              <p className="muted">Running in local single-owner mode.</p>
              <button className="primary" onClick={localSignIn}>Open Local Owner Desk</button>
            </>
          ) : (
            <form onSubmit={redeemInvite}>
              <div className="field">
                <label>Invite code</label>
                <input
                  value={inviteCode}
                  onChange={(e) => setInviteCode(e.target.value)}
                  placeholder="Paste your invite code"
                />
              </div>
              <button className="primary" type="submit">Sign In</button>
            </form>
          )}
        </div>
      </div>
    );
  }

  return (
    <div className="app">
      <div className="topbar">
        <div className="brand">
          Yori <span>powered by Kageha</span>
        </div>
        <div className="row">
          <span className={`badge ${liveConnected ? "working" : ""}`}>
            {liveConnected ? "Live" : "Syncing"}
          </span>
          <button onClick={refreshAll}>Refresh</button>
        </div>
      </div>

      {error && <div className="error">{error}</div>}
      {notice && <div className="notice">{notice}</div>}

      {!kagehaReachable && (
        <div className="card" style={{ borderColor: "var(--warn)" }}>
          <h2>Connect Kageha Engine</h2>
          <p className="muted">
            Yori is running, but could not reach Kageha yet. Point to a running Kageha URL below, or install{" "}
            <a href="https://github.com/veerupandey/kageha" target="_blank" rel="noreferrer">
              veerupandey/kageha
            </a>{" "}
            and restart Yori.
          </p>
          <form onSubmit={saveKagehaConnection}>
            <div className="field">
              <label>Kageha URL</label>
              <input
                value={kagehaUrlInput}
                onChange={(e) => setKagehaUrlInput(e.target.value)}
                placeholder="http://127.0.0.1:8787"
              />
            </div>
            <div className="field">
              <label>Kageha Bearer Token (optional)</label>
              <input
                type="password"
                value={kagehaTokenInput}
                onChange={(e) => setKagehaTokenInput(e.target.value)}
                placeholder="Paste KAGEHA_SERVER_TOKEN"
              />
            </div>
            <button className="primary" type="submit">Save &amp; Test Connection</button>
          </form>
        </div>
      )}

      {kagehaReachable && integrations.models && !(integrations.models.ready?.length) && tab !== "models" && (
        <div className="card" style={{ borderColor: "var(--warn)" }}>
          <div className="between">
            <div>
              <h2 style={{ margin: "0 0 4px" }}>Configure an AI Model</h2>
              <p className="muted" style={{ margin: 0 }}>
                Kageha is connected, but no LLM provider is ready yet. Add OpenAI, Anthropic, Gemini, Ollama, or Codex in 30 seconds.
              </p>
            </div>
            <button className="primary" type="button" onClick={() => setTab("models")}>
              Configure Models
            </button>
          </div>
        </div>
      )}

      {tab === "models" && (
        <ModelsPanel
          kagehaReachable={kagehaReachable}
          autonomy={overview?.tenant.autonomy || "full"}
          channelModels={integrations.models?.channel_models || []}
          mediaProviders={integrations.media_providers || {}}
          readyModelInfos={integrations.models?.ready || []}
          onUpdated={refreshAll}
          onNotice={(m) => {
            setError(null);
            setNotice(m);
          }}
          onError={(m) => setError(m || null)}
        />
      )}

      {tab === "desk" && (
        <>
          {!checklistDismissed && (() => {
            const hasModel = Boolean(integrations.models?.ready?.length);
            const hasHttps = publicUrl.startsWith("https://");
            const hasChannel = Boolean(
              channels.linq?.configured ||
                channels.mac_imessage?.local_enabled ||
                channels.telegram?.configured ||
                channels.twilio_sms?.configured ||
                channels.twilio_whatsapp?.configured ||
                channels.whatsapp_qr?.connected
            );
            const hasAccount = Boolean(
              Object.values(integrations.providers || {}).some((p: any) => p?.connected) ||
                (integrations.social?.accounts?.length || 0) > 0 ||
                (integrations.shopify?.stores?.length || 0) > 0 ||
                (integrations.mcp?.servers?.length || 0) > 0
            );
            const items = [
              { done: kagehaReachable, label: "Kageha engine connected", action: null as Tab | null, cta: "" },
              { done: hasModel, label: "AI model ready", action: "models" as Tab, cta: "Models" },
              { done: hasHttps, label: "Public HTTPS URL / tunnel ready (Linq, Instagram, Shopify)", action: "channels" as Tab, cta: "Setup HTTPS" },
              { done: hasChannel, label: "Messaging channel configured (iMessage / Linq / Telegram)", action: "channels" as Tab, cta: "Channels" },
              { done: hasAccount, label: "Connected account added (Gmail, Instagram, Shopify, MCP)", action: "channels" as Tab, cta: "Accounts" },
            ];
            const doneCount = items.filter((i) => i.done).length;
            if (doneCount === items.length) return null;
            return (
              <div className="card">
                <div className="between" style={{ marginBottom: 10 }}>
                  <div>
                    <h2 style={{ margin: 0 }}>First-Run Setup ({doneCount}/{items.length})</h2>
                  </div>
                  <button type="button" onClick={dismissChecklist}>Dismiss</button>
                </div>
                <div className="checklist">
                  {items.map((item) => (
                    <div className="checkrow" key={item.label}>
                      <div className="row" style={{ flex: 1 }}>
                        <span className={`checkdot ${item.done ? "done" : ""}`}>
                          {item.done ? "✓" : ""}
                        </span>
                        <span style={{ fontSize: 13 }}>{item.label}</span>
                      </div>
                      {!item.done && item.action && (
                        <button type="button" onClick={() => setTab(item.action!)}>
                          {item.cta}
                        </button>
                      )}
                    </div>
                  ))}
                </div>
              </div>
            );
          })()}

          <div className="card">
            <form onSubmit={sendDeskMessage}>
              <div className="row">
                <input
                  style={{ flex: 1 }}
                  value={draft}
                  onChange={(e) => setDraft(e.target.value)}
                  placeholder="Ask Yori anything, or type stop / status / reminders…"
                  disabled={sending}
                />
                <button className="primary" type="submit" disabled={sending}>
                  {sending ? "Working…" : "Send"}
                </button>
              </div>
              {files.length > 0 && (
                <div className="row" style={{ marginTop: 8 }}>
                  <select
                    style={{ maxWidth: 260 }}
                    value=""
                    onChange={(e) => {
                      const tok = e.target.value;
                      if (tok && !attachedTokens.includes(tok)) {
                        setAttachedTokens([...attachedTokens, tok]);
                      }
                    }}
                  >
                    <option value="">+ Attach file from Files Shelf…</option>
                    {files.map((f) => (
                      <option key={f.token} value={f.token}>
                        {f.filename}
                      </option>
                    ))}
                  </select>
                  {attachedTokens.map((tok) => {
                    const file = files.find((f) => f.token === tok);
                    return (
                      <button
                        key={tok}
                        type="button"
                        style={{ fontSize: 12, padding: "4px 8px" }}
                        onClick={() => setAttachedTokens(attachedTokens.filter((t) => t !== tok))}
                      >
                        {file?.filename || tok.slice(0, 8)} ×
                      </button>
                    );
                  })}
                </div>
              )}
            </form>
          </div>

          <div className="card">
            <h2>Active Topics</h2>
            {!overview?.threads.length ? (
              <p className="muted">No active topics yet. Text Yori from any channel or above.</p>
            ) : (
              overview.threads.map((t) => {
                const approvalId = t.waiting_for?.startsWith("approval:")
                  ? t.waiting_for.slice("approval:".length)
                  : null;
                const questionId = t.waiting_for?.startsWith("question:")
                  ? t.waiting_for.slice("question:".length)
                  : null;
                return (
                  <div className="item" key={t.id}>
                    <div className="between">
                      <strong>{t.title || "Conversation"}</strong>
                      <span className={`badge ${t.state}`}>{t.state}</span>
                    </div>
                    <div className="muted" style={{ margin: "4px 0 8px" }}>
                      {t.channel_id} · {new Date(t.updated_at).toLocaleString()}
                    </div>
                    {questionId && (
                      <div className="row" style={{ marginBottom: 8 }}>
                        <input
                          style={{ flex: 1 }}
                          value={questionDrafts[t.id] || ""}
                          onChange={(e) =>
                            setQuestionDrafts((prev) => ({ ...prev, [t.id]: e.target.value }))
                          }
                          placeholder="Type your answer to Kageha's question…"
                        />
                        <button
                          className="primary"
                          type="button"
                          onClick={() => answerQuestion(questionId, t.kageha_session_id, t.id, false)}
                        >
                          Answer
                        </button>
                        <button
                          type="button"
                          onClick={() => answerQuestion(questionId, t.kageha_session_id, t.id, true)}
                        >
                          Skip
                        </button>
                      </div>
                    )}
                    <div className="row">
                      {approvalId && (
                        <>
                          <button
                            className="primary"
                            onClick={() => decideApproval(approvalId, "approve", t.kageha_session_id, t.id)}
                          >
                            Approve
                          </button>
                          <button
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
                        <button onClick={() => controlThread(t.id, "resume")}>Resume</button>
                      ) : (
                        <button onClick={() => controlThread(t.id, "pause")}>Pause</button>
                      )}
                      <button onClick={() => controlThread(t.id, "stop")}>Stop</button>
                    </div>
                  </div>
                );
              })
            )}
          </div>

          <div className="card">
            <h2>Recent Messages</h2>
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
                        const isImg =
                          mime.startsWith("image/") ||
                          /\.(png|jpe?g|webp|gif)$/.test(lower);
                        const isVid =
                          mime.startsWith("video/") ||
                          /\.(mp4|mov|webm)$/.test(lower);
                        if (isImg) {
                          return (
                            <a key={idx} href={src} target="_blank" rel="noreferrer" title={name}>
                              <img className="msg-thumb" src={src} alt={name} loading="lazy" />
                            </a>
                          );
                        }
                        if (isVid) {
                          return (
                            <video key={idx} className="msg-video" src={src} controls playsInline />
                          );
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

      {tab === "schedule" && overview && (
        <>
          <div className="card">
            <h2>New Reminder</h2>
            <form onSubmit={addReminder}>
              <div className="field">
                <label>What should I remind you about?</label>
                <input value={remTitle} onChange={(e) => setRemTitle(e.target.value)} placeholder="Call dentist" />
              </div>
              <div className="field">
                <label>When</label>
                <input type="datetime-local" value={remWhen} onChange={(e) => setRemWhen(e.target.value)} />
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
                    <button onClick={() => cancelReminder(r.id)}>Cancel</button>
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
                <label>Paste .ics invite text</label>
                <textarea value={icsText} onChange={(e) => setIcsText(e.target.value)} placeholder="BEGIN:VCALENDAR..." />
              </div>
              <button type="submit">Import ICS</button>
            </form>
          </div>

          <div className="card">
            <h2>Kageha Recurring Schedules</h2>
            {!schedules.length ? (
              <p className="muted">No recurring Kageha schedules configured.</p>
            ) : (
              schedules.map((s: any, idx: number) => (
                <div className="item between" key={s.id || idx}>
                  <div>
                    <strong>{s.name || s.id}</strong>
                    <div className="muted">{s.timing?.cadence || "scheduled"} · {s.active === false ? "paused" : "active"}</div>
                  </div>
                  {s.id && (
                    <button type="button" onClick={() => deleteSchedule(s.id)}>Delete</button>
                  )}
                </div>
              ))
            )}
            <form onSubmit={addSchedule} style={{ marginTop: 12 }}>
              <div className="row" style={{ marginBottom: 8 }}>
                <input
                  style={{ flex: 1 }}
                  value={schedName}
                  onChange={(e) => setSchedName(e.target.value)}
                  placeholder="Schedule name (e.g. Morning inbox triage)"
                />
                <select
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
                  style={{ width: "auto" }}
                  type="time"
                  value={schedTime}
                  onChange={(e) => setSchedTime(e.target.value)}
                />
              </div>
              <div className="row">
                <input
                  style={{ flex: 1 }}
                  value={schedInstruction}
                  onChange={(e) => setSchedInstruction(e.target.value)}
                  placeholder="Instruction for Kageha to run…"
                />
                <button className="primary" type="submit">Add Schedule</button>
              </div>
            </form>
          </div>

          <div className="card">
            <h2>Quiet Hours &amp; Daily Brief</h2>
            <form onSubmit={saveTenantSettings}>
              <div className="field">
                <label>Timezone (IANA)</label>
                <input
                  value={overview.tenant.timezone}
                  onChange={(e) => {
                    dirtySettings.current = true;
                    setOverview({ ...overview, tenant: { ...overview.tenant, timezone: e.target.value } });
                  }}
                />
              </div>
              <div className="row" style={{ marginBottom: 10 }}>
                <div style={{ flex: 1 }}>
                  <label className="muted">Quiet start hour (0–23)</label>
                  <input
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
                  <label className="muted">Quiet end hour (0–23)</label>
                  <input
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
                  <label className="muted">Daily digest hour</label>
                  <input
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
              <button className="primary" type="submit">Save Delivery Policy</button>
            </form>
          </div>
        </>
      )}

      {tab === "profile" && (
        <div className="card">
          <h2>Owner Profile (Synced to Kageha)</h2>
          <p className="muted">
            Injected concisely into every Kageha turn. Never store passwords or API keys here.
          </p>
          <form onSubmit={saveProfile}>
            <div className="field">
              <label>Name</label>
              <input
                value={profile.name || ""}
                onChange={(e) => {
                  dirtyProfile.current = true;
                  setProfile({ ...profile, name: e.target.value });
                }}
              />
            </div>
            <div className="field">
              <label>Home Timezone</label>
              <input
                value={profile.timezone || ""}
                onChange={(e) => {
                  dirtyProfile.current = true;
                  setProfile({ ...profile, timezone: e.target.value });
                }}
                placeholder="America/Toronto"
              />
            </div>
            <div className="field">
              <label>Communication Style</label>
              <input
                value={profile.communication || ""}
                onChange={(e) => {
                  dirtyProfile.current = true;
                  setProfile({ ...profile, communication: e.target.value });
                }}
                placeholder="Concise, direct, no filler"
              />
            </div>
            <div className="field">
              <label>Durable Preferences &amp; Notes</label>
              <textarea
                value={profile.notes || ""}
                onChange={(e) => {
                  dirtyProfile.current = true;
                  setProfile({ ...profile, notes: e.target.value });
                }}
                placeholder="Dietary preferences, travel defaults, frequent contacts…"
              />
            </div>
            <div className="row">
              <button className="primary" type="submit">Save Profile</button>
              <button type="button" onClick={clearProfile}>Clear Profile</button>
            </div>
          </form>
        </div>
      )}

      {tab === "channels" && (
        <>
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
            onGoModels={() => setTab("models")}
          />
        </>
      )}

      {tab === "files" && (
        <div className="card">
          <div className="between" style={{ marginBottom: 12 }}>
            <h2 style={{ margin: 0 }}>Files Shelf</h2>
            <label style={{ cursor: "pointer" }}>
              <span className="badge working" style={{ padding: "6px 12px" }}>
                {uploading ? "Uploading…" : "+ Upload File"}
              </span>
              <input type="file" onChange={handleFileUpload} disabled={uploading} style={{ display: "none" }} />
            </label>
          </div>
          {!files.length ? (
            <p className="muted">No shared files or deliverables yet. Upload a file above (up to 10 MB).</p>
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
                    <a className="btn-link" href={fileUrl} download={f.filename}>
                      Download
                    </a>
                    <button type="button" onClick={() => removeFile(f.token)}>Delete</button>
                  </div>
                </div>
              );
            })
          )}
        </div>
      )}

      <nav className="tabbar">
        {(["desk", "models", "schedule", "profile", "channels", "files"] as Tab[]).map((t) => (
          <button
            key={t}
            className={tab === t ? "active" : ""}
            onClick={() => {
              setError(null);
              setNotice(null);
              setTab(t);
            }}
          >
            {t[0].toUpperCase() + t.slice(1)}
          </button>
        ))}
      </nav>
    </div>
  );
}
