import React, { useEffect, useState } from "react";
import { api, Overview, OwnerProfile } from "./api";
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
  const [sending, setSending] = useState(false);
  const [remTitle, setRemTitle] = useState("");
  const [remWhen, setRemWhen] = useState("");
  const [icsText, setIcsText] = useState("");
  const [inviteCode, setInviteCode] = useState("");
  const [bridgeToken, setBridgeToken] = useState<string | null>(null);
  const [kagehaReachable, setKagehaReachable] = useState<boolean>(true);
  const [kagehaUrlInput, setKagehaUrlInput] = useState("http://127.0.0.1:8787");
  const [kagehaTokenInput, setKagehaTokenInput] = useState("");
  const [integrations, setIntegrations] = useState<{
    providers?: Record<string, any>;
    mcp?: { servers?: any[] };
    models?: { default?: string; ready?: any[] };
  }>({});
  const [liveConnected, setLiveConnected] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [testTarget, setTestTarget] = useState<Record<string, string>>({});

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
      setAuth({ authenticated: false, mode: "local" });
    }
  }

  async function refreshAll() {
    try {
      const [ov, health] = await Promise.all([
        api<Overview>("/api/desk/overview"),
        api<{ kageha_reachable?: boolean }>("/health").catch(() => ({ kageha_reachable: false })),
      ]);
      setOverview(ov);
      setKagehaReachable(Boolean(health.kageha_reachable));
      if (ov.tenant?.kageha_url) setKagehaUrlInput(ov.tenant.kageha_url);
      const [prof, ch, fl, sc, intg] = await Promise.allSettled([
        api<{ profile: OwnerProfile | null }>("/api/desk/profile"),
        api<{ channels: Record<string, any> }>("/api/desk/channels"),
        api<{ files: any[] }>("/api/desk/files"),
        api<{ schedules?: any[] }>("/api/desk/schedules"),
        api<any>("/api/desk/integrations"),
      ]);
      if (prof.status === "fulfilled" && prof.value.profile) setProfile(prof.value.profile);
      if (ch.status === "fulfilled") setChannels(ch.value.channels || {});
      if (fl.status === "fulfilled") setFiles(fl.value.files || []);
      if (sc.status === "fulfilled") {
        const list = Array.isArray(sc.value) ? sc.value : sc.value.schedules || [];
        setSchedules(list);
      }
      if (intg.status === "fulfilled") setIntegrations(intg.value || {});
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
    try {
      await api("/api/desk/send", { method: "POST", body: JSON.stringify({ text: draft.trim() }) });
      setDraft("");
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    } finally {
      setSending(false);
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
    await api(`/api/desk/reminders/${id}`, { method: "DELETE" });
    await refreshAll();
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
    try {
      await api("/api/desk/profile", {
        method: "PUT",
        body: JSON.stringify({
          name: profile.name || undefined,
          timezone: profile.timezone || undefined,
          communication: profile.communication || undefined,
          notes: profile.notes || undefined,
        }),
      });
      setNotice("Owner profile saved to Kageha.");
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function saveTenantSettings(e: React.FormEvent) {
    e.preventDefault();
    if (!overview) return;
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

  async function disconnectIntegration(provider: string) {
    setError(null);
    try {
      await api(`/api/desk/kageha/integrations/${provider}/disconnect`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      setNotice(`Disconnected ${provider}.`);
      await refreshAll();
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function pingChannel(channel: string) {
    setError(null);
    setNotice(null);
    try {
      await api("/api/desk/channels/test", {
        method: "POST",
        body: JSON.stringify({ channel, to: testTarget[channel] || "" }),
      });
      setNotice(`Test ping sent via ${channel}.`);
    } catch (err: any) {
      setError(err.message);
    }
  }

  async function generateBridgeToken() {
    try {
      const res = await api<{ bridge_token: string; hub_url: string }>("/api/hub/bridge/token", {
        method: "POST",
      });
      setBridgeToken(`YORI_HUB_URL=${res.hub_url} YORI_BRIDGE_TOKEN=${res.bridge_token} yori mac-bridge`);
    } catch (err: any) {
      setError(err.message);
    }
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
          <div className="card">
            <form onSubmit={sendDeskMessage} className="row">
              <input
                value={draft}
                onChange={(e) => setDraft(e.target.value)}
                placeholder="Ask Yori anything, or type stop / status / reminders…"
                disabled={sending}
              />
              <button className="primary" type="submit" disabled={sending}>
                {sending ? "Working…" : "Send"}
              </button>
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
                return (
                  <div className="item" key={t.id}>
                    <div className="between">
                      <strong>{t.title || "Conversation"}</strong>
                      <span className={`badge ${t.state}`}>{t.state}</span>
                    </div>
                    <div className="muted" style={{ margin: "4px 0 8px" }}>
                      {t.channel_id} · {new Date(t.updated_at).toLocaleString()}
                    </div>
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
                          href={`${overview.tenant.kageha_url}/?session=${t.kageha_session_id}&focus=browser&surface=browser`}
                          target="_blank"
                          rel="noreferrer"
                        >
                          <button className="primary" type="button">Open Browser Handoff</button>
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
                  {m.body}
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
                <div className="item" key={s.id || idx}>
                  <strong>{s.name || s.id}</strong>
                  <div className="muted">{s.timing?.cadence || "scheduled"} · {s.active === false ? "paused" : "active"}</div>
                </div>
              ))
            )}
          </div>

          <div className="card">
            <h2>Quiet Hours &amp; Daily Brief</h2>
            <form onSubmit={saveTenantSettings}>
              <div className="field">
                <label>Timezone (IANA)</label>
                <input
                  value={overview.tenant.timezone}
                  onChange={(e) =>
                    setOverview({ ...overview, tenant: { ...overview.tenant, timezone: e.target.value } })
                  }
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
                    onChange={(e) =>
                      setOverview({ ...overview, tenant: { ...overview.tenant, quiet_start: Number(e.target.value) } })
                    }
                  />
                </div>
                <div style={{ flex: 1 }}>
                  <label className="muted">Quiet end hour (0–23)</label>
                  <input
                    type="number"
                    min={0}
                    max={23}
                    value={overview.tenant.quiet_end}
                    onChange={(e) =>
                      setOverview({ ...overview, tenant: { ...overview.tenant, quiet_end: Number(e.target.value) } })
                    }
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
                    onChange={(e) =>
                      setOverview({
                        ...overview,
                        tenant: {
                          ...overview.tenant,
                          digest_hour: e.target.value === "" ? null : Number(e.target.value),
                        },
                      })
                    }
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
              <input value={profile.name || ""} onChange={(e) => setProfile({ ...profile, name: e.target.value })} />
            </div>
            <div className="field">
              <label>Home Timezone</label>
              <input
                value={profile.timezone || ""}
                onChange={(e) => setProfile({ ...profile, timezone: e.target.value })}
                placeholder="America/Toronto"
              />
            </div>
            <div className="field">
              <label>Communication Style</label>
              <input
                value={profile.communication || ""}
                onChange={(e) => setProfile({ ...profile, communication: e.target.value })}
                placeholder="Concise, direct, no filler"
              />
            </div>
            <div className="field">
              <label>Durable Preferences &amp; Notes</label>
              <textarea
                value={profile.notes || ""}
                onChange={(e) => setProfile({ ...profile, notes: e.target.value })}
                placeholder="Dietary preferences, travel defaults, frequent contacts…"
              />
            </div>
            <button className="primary" type="submit">Save Profile</button>
          </form>
        </div>
      )}

      {tab === "channels" && (
        <>
          <div className="card">
            <h2>Connected Channels &amp; Test Ping</h2>
            {Object.entries(channels).map(([name, info]) => (
              <div className="item" key={name}>
                <div className="between" style={{ marginBottom: 6 }}>
                  <strong>{name}</strong>
                  <span className="badge">
                    {info.connected ? "connected" : info.configured ? "configured" : "not configured"}
                  </span>
                </div>
                <div className="row">
                  <input
                    style={{ flex: 1 }}
                    value={testTarget[name] || ""}
                    onChange={(e) => setTestTarget({ ...testTarget, [name]: e.target.value })}
                    placeholder={name === "telegram" ? "Chat ID (optional if allowlisted)" : "Phone / handle / chat ID"}
                  />
                  <button type="button" onClick={() => pingChannel(name)}>Send Test Ping</button>
                </div>
              </div>
            ))}
            {channels.whatsapp_qr?.qrDataUrl && (
              <div style={{ marginTop: 12 }}>
                <p className="muted">Scan with WhatsApp Linked Devices:</p>
                <img src={channels.whatsapp_qr.qrDataUrl} alt="WhatsApp QR" style={{ maxWidth: 220, borderRadius: 10 }} />
              </div>
            )}
          </div>

          <div className="card">
            <h2>Kageha Integrations &amp; Models</h2>
            {integrations.providers &&
              Object.entries(integrations.providers).map(([provider, status]) => (
                <div className="item between" key={provider}>
                  <div>
                    <strong>{provider}</strong>
                    <div className="muted">
                      {status?.connected ? "Connected in Kageha" : "Not connected"}
                    </div>
                  </div>
                  <div className="row">
                    {status?.connected ? (
                      <button type="button" onClick={() => disconnectIntegration(provider)}>Disconnect</button>
                    ) : (
                      <a href={`/api/desk/kageha/integrations/${provider}/sign-in`}>
                        <button className="primary" type="button">Connect</button>
                      </a>
                    )}
                  </div>
                </div>
              ))}
            <div className="item between">
              <div>
                <strong>Ready AI Models ({integrations.models?.ready?.length || 0})</strong>
                <div className="muted">
                  {integrations.models?.default
                    ? `Default: ${integrations.models.default}`
                    : "No AI model configured yet."}
                </div>
              </div>
              <button className="primary" type="button" onClick={() => setTab("models")}>
                Configure Models
              </button>
            </div>
            <div className="item">
              <strong>MCP Servers ({integrations.mcp?.servers?.length || 0})</strong>
              <div className="muted">
                {integrations.mcp?.servers?.length
                  ? integrations.mcp.servers.map((s: any) => s.name || s.id).join(", ")
                  : "No external MCP servers configured in Kageha."}
              </div>
            </div>
          </div>

          <div className="card">
            <h2>Mac Messages Bridge</h2>
            <p className="muted">Connect Messages.app on your Mac to a remote Yori Hub (for local Mac, set YORI_MAC_MESSAGES=1).</p>
            <button className="primary" onClick={generateBridgeToken}>Generate Bridge Command</button>
            {bridgeToken && (
              <pre style={{ overflowX: "auto", background: "var(--surface-alt)", padding: 10, borderRadius: 8, fontSize: 12 }}>
                {bridgeToken}
              </pre>
            )}
          </div>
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
            files.map((f) => (
              <div className="item between" key={f.token}>
                <div>
                  <strong>{f.filename}</strong>
                  <div className="muted">{f.mime_type} · {(f.size_bytes / 1024).toFixed(1)} KB</div>
                </div>
                <div className="row">
                  <a href={f.url || `/api/desk/files/${f.token}`} download={f.filename}>
                    <button type="button">Download</button>
                  </a>
                  <button type="button" onClick={() => removeFile(f.token)}>Delete</button>
                </div>
              </div>
            ))
          )}
        </div>
      )}

      <nav className="tabbar">
        {(["desk", "models", "schedule", "profile", "channels", "files"] as Tab[]).map((t) => (
          <button key={t} className={tab === t ? "active" : ""} onClick={() => setTab(t)}>
            {t[0].toUpperCase() + t.slice(1)}
          </button>
        ))}
      </nav>
    </div>
  );
}
