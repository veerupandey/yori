import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Brain, CalendarClock, Cpu, FolderOpen, Globe, Mail, MessageCircle,
  MessageSquare, Moon, PhoneCall, Plug, RefreshCw, Settings, Sun,
} from "lucide-react";
import { api, ApiError, apiSend, FileItem, NavSpace, Overview, OwnerProfile, Readiness, ThemeMode } from "./api";
import { AppShell } from "./components/AppShell";
import { AuthScreen } from "./components/AuthScreen";
import { CommandAction, CommandPalette } from "./components/CommandPalette";
import { ToastItem, ToastStack } from "./components/Toast";
import { ConnectionsSubTab, ConnectionsView } from "./views/ConnectionsView";
import { DeskView } from "./views/DeskView";
import { FilesView } from "./views/FilesView";
import { MemoryView } from "./views/MemoryView";
import { ScheduleView } from "./views/ScheduleView";
import { SettingsSubTab, SettingsView } from "./views/SettingsView";

type AuthState = { authenticated: boolean; mode: "local" | "hub"; tenant_id?: string };

export default function App() {
  const [auth, setAuth] = useState<AuthState | null>(null);
  const [authError, setAuthError] = useState<string | null>(null);

  useEffect(() => {
    (async () => {
      setAuthError(null);
      const hash = new URLSearchParams(window.location.hash.replace(/^#/, ""));
      const onLoopback = ["127.0.0.1", "localhost", "::1", "[::1]"].includes(window.location.hostname);
      try {
        const [magic, invite] = [hash.get("magic"), hash.get("invite")];
        if (magic || invite) {
          await apiSend(magic ? "/api/auth/magic" : "/api/auth/invite", "POST", magic ? { token: magic } : { code: invite });
          window.history.replaceState(null, "", window.location.pathname);
        }
        setAuth(await api<AuthState>("/api/auth/me"));
      } catch (e: any) {
        const msg = e instanceof ApiError && e.status === 401 && onLoopback && /already used/i.test(e.message)
          ? "That one-time sign-in link was already used — click below to open your local Personal Desk."
          : e.message;
        setAuthError(msg);
        setAuth(await api<AuthState>("/api/auth/me").catch(() => ({ authenticated: false, mode: "local" as const })));
      }
    })();
  }, []);

  const signIn = async (path: string, body: unknown, mode: "local" | "hub"): Promise<boolean> => {
    setAuthError(null);
    try {
      const res = await apiSend<{ tenant_id?: string }>(path, "POST", body);
      setAuth({ authenticated: true, mode, tenant_id: res.tenant_id || "default" });
      return true;
    } catch (e: any) {
      setAuthError(e.message);
      return false;
    }
  };

  if (!auth) return <div className="auth-screen"><div className="muted" role="status">Connecting to Yori…</div></div>;
  if (!auth.authenticated) {
    return (
      <AuthScreen
        mode={auth.mode} error={authError}
        onLocalSignIn={(token) => signIn("/api/auth/local", token ? { token } : {}, "local")}
        onRedeemInvite={(code) => signIn("/api/auth/invite", { code }, "hub")}
      />
    );
  }

  // Tenant-keyed subtree guarantees zero cross-tenant state retention across Hub sign-ins/logouts or cross-tab switches.
  return (
    <AuthenticatedDesk
      key={auth.tenant_id || "default"}
      tenantId={auth.tenant_id || "default"}
      mode={auth.mode}
      onSessionExpired={() => setAuth({ authenticated: false, mode: auth.mode })}
      onTenantChanged={(nextId) => setAuth({ authenticated: true, mode: auth.mode, tenant_id: nextId })}
    />
  );
}

function AuthenticatedDesk({ tenantId, mode, onSessionExpired, onTenantChanged }: {
  tenantId: string; mode: "local" | "hub"; onSessionExpired: () => void; onTenantChanged: (nextId: string) => void;
}) {
  const [space, setSpace] = useState<NavSpace>("desk");
  const [connSubTab, setConnSubTab] = useState<ConnectionsSubTab>("messaging");
  const [connDrawer, setConnDrawer] = useState<string | null>(null);
  const [settingsSubTab, setSettingsSubTab] = useState<SettingsSubTab>("preferences");
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [theme, setTheme] = useState<ThemeMode>(() => (localStorage.getItem("yori_theme") as ThemeMode) || "system");

  const [overview, setOverview] = useState<Overview | null>(null);
  const [readiness, setReadiness] = useState<Readiness | null>(null);
  const [profile, setProfile] = useState<OwnerProfile>({});
  const [channels, setChannels] = useState<Record<string, any>>({});
  const [files, setFiles] = useState<FileItem[]>([]);
  const [schedules, setSchedules] = useState<any[]>([]);
  const [responsibilities, setResponsibilities] = useState<any[]>([]);
  const [monitors, setMonitors] = useState<any[]>([]);
  const [grants, setGrants] = useState<any[]>([]);
  const [suggestions, setSuggestions] = useState<any[]>([]);
  const [skills, setSkills] = useState<any[]>([]);
  const [kagehaMeta, setKagehaMeta] = useState<any>(null);
  const [integrations, setIntegrations] = useState<Record<string, any>>({});
  const [publicUrl, setPublicUrl] = useState(window.location.origin);
  const [liveConnected, setLiveConnected] = useState(false);
  const [streamOffline, setStreamOffline] = useState(false);
  const [syncing, setSyncing] = useState(false);

  const [draft, setDraft] = useState("");
  const [attachedFiles, setAttachedFiles] = useState<FileItem[]>([]);
  const [uploading, setUploading] = useState(false);
  const [sending, setSending] = useState(false);
  const [acceptedSends, setAcceptedSends] = useState<Array<{ requestId: string; clientSendId: string; text: string; createdAt: number }>>([]);
  const dirtyProfile = useRef(false);
  const dirtySettings = useRef(false);
  const coreSeq = useRef(0);
  const ovSeq = useRef(0);
  const spaceSeq = useRef(0);
  const draftKeyRef = useRef<{ sig: string; id: string } | null>(null);
  const draftRef = useRef(draft);
  const attachedRef = useRef(attachedFiles);
  draftRef.current = draft;
  attachedRef.current = attachedFiles;
  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const toastSeq = useRef(1);

  const pushToast = useCallback((kind: "ok" | "error", text: string) => {
    if (!text) return;
    const id = toastSeq.current++;
    setToasts((p) => [...(kind === "ok" ? p.filter((t) => t.kind !== "error") : p).slice(-3), { id, kind, text }]);
    if (kind === "ok") setTimeout(() => setToasts((p) => p.filter((t) => t.id !== id)), 4500);
  }, []);
  const onNotice = useCallback((m: string) => pushToast("ok", m), [pushToast]);
  const onError = useCallback((m: string) => pushToast("error", m), [pushToast]);

  const kagehaReachable = readiness ? readiness.runtime.reachable : true;
  const vaultLocked = readiness?.vault.state === "locked";

  useEffect(() => { document.documentElement.setAttribute("data-theme", theme); localStorage.setItem("yori_theme", theme); }, [theme]);

  useEffect(() => {
    const applyHash = () => {
      const raw = window.location.hash.replace(/^#/, "").trim();
      if (!raw || raw.includes("=")) return;
      const [head, sub, third] = raw.split("/").filter(Boolean);
      if (head === "desk" || head === "schedule" || head === "files" || head === "memory") setSpace(head);
      else if (head === "connections") {
        setSpace("connections");
        if (sub === "messaging" || sub === "apps" || sub === "monitoring") setConnSubTab(sub);
        else if (sub === "mcp" && third) { setConnSubTab("apps"); setConnDrawer(`mcp_keys:${decodeURIComponent(third)}`); }
      } else if (head === "settings") {
        setSpace("settings");
        if (sub === "preferences" || sub === "models" || sub === "usage" || sub === "runtime") setSettingsSubTab(sub);
      }
    };
    applyHash();
    window.addEventListener("hashchange", applyHash);
    return () => window.removeEventListener("hashchange", applyHash);
  }, []);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") { e.preventDefault(); setPaletteOpen((v) => !v); } };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const applyOverview = useCallback((ov: Overview) => {
    // Guard against cross-tab Hub session switches: remount cleanly before rendering another tenant's data.
    if (ov.tenant?.id && ov.tenant.id !== tenantId) {
      onTenantChanged(ov.tenant.id);
      return false;
    }
    setOverview((prev) => (dirtySettings.current && prev ? { ...ov, tenant: prev.tenant } : ov));
    if (ov.tenant?.public_url) setPublicUrl(ov.tenant.public_url);
    const knownReqIds = new Set((ov.pending_requests || []).map((r) => r.id));
    const knownClientIds = new Set((ov.pending_requests || []).map((r) => r.client_send_id).filter(Boolean));
    const settledInMsgs = (ov.messages || []).filter((m) => m.direction === "in" && m.channel_id === "desk");
    const now = Date.now();
    // Drop optimistic entries once authoritative overview reflects the request or settled inbound message.
    setAcceptedSends((prev) => prev.filter((s) =>
      !knownReqIds.has(s.requestId)
      && !knownClientIds.has(s.clientSendId)
      && !settledInMsgs.some((m) => m.body === s.text && m.created_at >= s.createdAt - 5000)
      && now - s.createdAt < 10_000,
    ));
    return true;
  }, [onTenantChanged, tenantId]);

  const refreshSpace = useCallback(async (target: NavSpace, reachable: boolean) => {
    const seq = ++spaceSeq.current;
    const tasks: Array<[string, (d: any) => void]> = [];
    if (target === "desk") {
      if (reachable) {
        tasks.push(["/api/desk/profile", (d) => { if (d.profile && !dirtyProfile.current) setProfile(d.profile); }]);
        tasks.push(["/api/desk/kageha/responsibilities", (d) => setResponsibilities(d.responsibilities || [])]);
      }
    } else if (target === "schedule") {
      if (reachable) tasks.push(["/api/desk/schedules", (d) => setSchedules(Array.isArray(d) ? d : d.jobs || d.schedules || [])]);
    } else if (target === "files") {
      tasks.push(["/api/desk/files", (d) => setFiles(d.files || [])]);
    } else if (target === "connections") {
      tasks.push(["/api/desk/channels", (d) => { setChannels(d.channels || {}); if (d.public_url) setPublicUrl(d.public_url); }]);
      if (reachable) {
        tasks.push(["/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); }]);
        tasks.push(["/api/desk/kageha/monitoring", (d) => setMonitors(d.monitors || [])]);
      }
    } else if (target === "memory") {
      if (reachable) {
        tasks.push(["/api/desk/profile", (d) => { if (d.profile && !dirtyProfile.current) setProfile(d.profile); }]);
        tasks.push(["/api/desk/kageha/grants", (d) => setGrants(d.grants || [])]);
        tasks.push(["/api/desk/kageha/grants/suggestions", (d) => setSuggestions(d.suggestions || [])]);
        tasks.push(["/api/desk/kageha/extensions/skills", (d) => setSkills(d.skills || [])]);
      }
    } else if (target === "settings") {
      if (reachable) {
        tasks.push(["/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); }]);
        tasks.push(["/api/desk/kageha/meta", (d) => setKagehaMeta(d || null)]);
      }
    }
    await Promise.allSettled(tasks.map(([path, apply]) => api<any>(path).then((d) => { if (seq === spaceSeq.current) apply(d); })));
  }, []);

  // Fast SQLite-only overview refresh (never blocked by Kageha's 4s readiness probe).
  const refreshOverviewOnly = useCallback(async () => {
    const seq = ++ovSeq.current;
    try {
      const ov = await api<Overview>("/api/desk/overview");
      if (seq !== ovSeq.current) return;
      applyOverview(ov);
    } catch (e: any) {
      if (e instanceof ApiError && e.status === 401) onSessionExpired();
    }
  }, [applyOverview, onSessionExpired]);

  const refreshCore = useCallback(async (alsoLoadSpace?: NavSpace) => {
    const seq = ++coreSeq.current;
    const oSeq = ++ovSeq.current;
    setSyncing(true);
    try {
      const ovP = api<Overview>("/api/desk/overview").then((ov) => (oSeq === ovSeq.current ? applyOverview(ov) : true));
      const rdP = api<Readiness>("/api/desk/readiness");
      const [ovOk, rd] = await Promise.all([ovP, rdP]);
      if (seq !== coreSeq.current || !ovOk) return;
      setReadiness(rd);
      if (alsoLoadSpace) void refreshSpace(alsoLoadSpace, rd.runtime.reachable);
    } catch (e: any) {
      if (e instanceof ApiError && e.status === 401) onSessionExpired();
      else onError(e.message || "Failed to sync state");
    } finally {
      if (seq === coreSeq.current) setSyncing(false);
    }
  }, [applyOverview, onError, onSessionExpired, refreshSpace]);

  const refreshAll = useCallback(async () => { await refreshCore(space); }, [refreshCore, space]);

  useEffect(() => { void refreshCore("desk"); }, [refreshCore]);
  useEffect(() => {
    if (readiness) void refreshSpace(space, readiness.runtime.reachable);
  }, [space, readiness?.runtime.reachable, refreshSpace]);

  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | null = null;
    const scheduleRefresh = () => {
      if (timer) return;
      timer = setTimeout(() => { timer = null; void refreshOverviewOnly(); }, 180);
    };
    const es = new EventSource("/api/desk/stream", { withCredentials: true });
    // Always sync authoritative state on SSE ready (initial connect or reconnect after drop).
    es.addEventListener("ready", () => { setLiveConnected(true); setStreamOffline(false); void refreshCore(); });
    es.addEventListener("inbound", scheduleRefresh);
    es.addEventListener("update", scheduleRefresh);
    es.onerror = () => { setLiveConnected(false); setStreamOffline(true); };
    const onOnline = () => void refreshCore(space);
    window.addEventListener("online", onOnline);
    return () => { if (timer) clearTimeout(timer); window.removeEventListener("online", onOnline); es.close(); setLiveConnected(false); };
  }, [refreshCore, refreshOverviewOnly, space]);

  // Non-overlapping bounded overview polling while any Desk request or in-flight Desk delivery is settling.
  const hasPendingSend = acceptedSends.length > 0
    || Boolean((overview?.pending_requests || []).some((r) => r.admission_state !== "rejected"))
    || Boolean((overview?.deliveries || []).slice(0, 6).some((d) => d.channel_id === "desk" && (d.delivery_state === "queued" || d.delivery_state === "sending")));
  useEffect(() => {
    if (!hasPendingSend) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const tick = async () => {
      await refreshOverviewOnly();
      if (!cancelled) timer = setTimeout(() => void tick(), 2000);
    };
    timer = setTimeout(() => void tick(), 2000);
    return () => { cancelled = true; if (timer) clearTimeout(timer); };
  }, [hasPendingSend, refreshOverviewOnly]);

  async function uploadFile(file: File): Promise<FileItem | null> {
    setUploading(true);
    try {
      const form = new FormData(); form.append("file", file);
      const res = await fetch("/api/desk/files", { method: "POST", credentials: "include", body: form });
      const d = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(d.error || "Upload failed");
      const f = d.file || d;
      const uploaded: FileItem = { token: d.token || f.token, filename: d.filename || f.filename || file.name, mime_type: d.mime_type || f.mime_type || file.type || "application/octet-stream", size_bytes: d.size_bytes || f.size_bytes || file.size, url: d.url || f.url };
      onNotice(`Uploaded ${uploaded.filename}.`); await refreshSpace("files", kagehaReachable);
      return uploaded.token ? uploaded : null;
    } catch (err: any) { onError(err.message); return null; }
    finally { setUploading(false); }
  }

  async function sendDeskMessage(e?: React.FormEvent) {
    e?.preventDefault();
    const text = draft.trim() || (attachedFiles.length ? "(attached file)" : "");
    if (!text || sending) return;
    const filesSnap = [...attachedFiles];
    const sig = `${text}::${filesSnap.map((f) => f.token).join(",")}`;
    if (!draftKeyRef.current || draftKeyRef.current.sig !== sig) {
      draftKeyRef.current = { sig, id: `desk-${Date.now()}-${Math.random().toString(36).slice(2, 8)}` };
    }
    const clientSendId = draftKeyRef.current.id;
    setSending(true);
    try {
      const res = await apiSend<{ ok?: boolean; request_id?: string }>("/api/desk/send", "POST", {
        text, async: true, client_send_id: clientSendId,
        media: filesSnap.map((f) => ({ token: f.token })),
      });
      draftKeyRef.current = null;
      if (res.request_id) {
        setAcceptedSends((prev) => prev.some((s) => s.requestId === res.request_id) ? prev : [...prev, { requestId: res.request_id!, clientSendId, text, createdAt: Date.now() }]);
      }
      if (draftRef.current.trim() === draft.trim()) setDraft("");
      if (attachedRef.current.map((f) => f.token).join(",") === filesSnap.map((f) => f.token).join(",")) setAttachedFiles([]);
      await refreshOverviewOnly();
    } catch (err: any) {
      if (err instanceof ApiError && err.data?.code) {
        draftKeyRef.current = null;
        void refreshCore();
      }
      onError(err.message);
    } finally {
      setSending(false);
    }
  }

  async function runAction(fn: () => Promise<unknown>, okMsg?: string) {
    try { await fn(); if (okMsg) onNotice(okMsg); await refreshAll(); } catch (err: any) { onError(err.message); }
  }

  const activeModel: string | null = readiness?.chat.default_model || integrations?.models?.default || null;
  const readyModelCount: number | null = readiness ? readiness.chat.ready_count : null;
  const openSettings = (tab: SettingsSubTab) => { setSpace("settings"); setSettingsSubTab(tab); };
  const openConn = (tab: ConnectionsSubTab, drawer?: string) => { setSpace("connections"); setConnSubTab(tab); if (drawer) setConnDrawer(drawer); };

  const commandActions: CommandAction[] = useMemo(() => ([
    ["n-desk", "Go to Desk", "Navigate", <MessageSquare size={15} />, () => setSpace("desk")],
    ["n-sched", "Go to Schedule & Routines", "Navigate", <CalendarClock size={15} />, () => setSpace("schedule")],
    ["n-files", "Go to Files & Deliverables", "Navigate", <FolderOpen size={15} />, () => setSpace("files")],
    ["n-conn", "Go to Connections", "Navigate", <Plug size={15} />, () => setSpace("connections")],
    ["n-mem", "Go to Memory & Boundaries", "Navigate", <Brain size={15} />, () => setSpace("memory")],
    ["n-mod", "Configure AI Models & Providers", "Settings", <Cpu size={15} />, () => openSettings("models")],
    ["n-pref", "Quiet Hours & Autonomy Settings", "Settings", <Settings size={15} />, () => openSettings("preferences")],
    ["a-link", "Connect or Verify a Messaging Channel", "Action", <MessageCircle size={15} />, () => openConn("messaging")],
    ["a-gm", "Connect or Manage Gmail", "Action", <Mail size={15} />, () => openConn("apps", "gmail")],
    ["a-vc", "Start a Delegated Voice Call", "Action", <PhoneCall size={15} />, () => openConn("monitoring")],
    ["a-tun", "Manage Public HTTPS Tunnel", "Action", <Globe size={15} />, () => { setSpace("connections"); setConnDrawer("tunnel"); }],
    ["a-sync", "Sync State Now", "Action", <RefreshCw size={15} />, () => void refreshAll()],
    ["t-dark", "Switch to Sumi Dark Theme", "Appearance", <Moon size={15} />, () => setTheme("dark")],
    ["t-light", "Switch to Washi Light Theme", "Appearance", <Sun size={15} />, () => setTheme("light")],
  ] as Array<[string, string, string, React.ReactNode, () => void]>).map(([id, label, group, icon, run]) => ({ id, label, group, icon, run })), [refreshAll]);

  return (
    <>
      <AppShell
        space={space} onSelectSpace={setSpace} mode={mode} settingsSubTab={settingsSubTab} liveConnected={liveConnected} syncing={syncing}
        onSync={() => void refreshAll()} theme={theme} onThemeChange={setTheme} onOpenPalette={() => setPaletteOpen(true)}
        onOpenModels={() => openSettings("models")} onOpenDiagnostics={() => openSettings("runtime")}
        activeModel={activeModel} readyModelCount={readyModelCount} pendingCount={overview?.pending_decisions?.length || 0}
        scheduleCount={schedules.length} fileCount={files.length} streamOffline={streamOffline} kagehaReachable={kagehaReachable}
        vaultLocked={vaultLocked}
        onUnlockVault={() => void runAction(() => apiSend("/api/desk/kageha/provider-setup/unlock", "POST"), "Kageha credential vault unlocked.")}
      >
        {space === "desk" && (
          <DeskView
            overview={overview} readiness={readiness} profile={profile} responsibilities={responsibilities} activeModel={activeModel}
            acceptedSends={acceptedSends} draft={draft} setDraft={setDraft} attachedFiles={attachedFiles}
            onRemoveAttachment={(tok) => setAttachedFiles((p) => p.filter((f) => f.token !== tok))}
            onUploadAndAttach={async (file) => { const up = await uploadFile(file); if (up) setAttachedFiles((p) => (p.some((f) => f.token === up.token) ? p : [...p, up])); }}
            uploading={uploading} sending={sending} onSend={sendDeskMessage}
            onDecideApproval={(id, decision, sid, tid) => runAction(() => apiSend("/api/desk/approvals", "POST", { approval_id: id, decision, session_id: sid, thread_id: tid }), decision === "approve" ? "Approved." : "Denied.")}
            onAnswerQuestion={(id, sid, tid, answer, skip = false) => runAction(() => apiSend("/api/desk/questions", "POST", { question_id: id, session_id: sid, thread_id: tid, answer: skip ? undefined : answer, skip }), skip ? "Skipped question." : "Answer sent.")}
            onControlThread={(tid, action) => runAction(() => apiSend(`/api/desk/threads/${tid}/control`, "POST", { action }))}
            onOpenModels={() => openSettings("models")} onOpenRuntime={() => openSettings("runtime")}
            onUnlockVault={() => void runAction(() => apiSend("/api/desk/kageha/provider-setup/unlock", "POST"), "Kageha credential vault unlocked.")}
            onRetryReadiness={() => void refreshCore("desk")}
            onOpenUsage={() => openSettings("usage")} onGoConnections={() => openConn("messaging")}
          />
        )}
        {space === "schedule" && <ScheduleView timezone={overview?.tenant.timezone} schedules={schedules} onUpdated={refreshAll} onNotice={onNotice} onError={onError} />}
        {space === "files" && (
          <FilesView
            files={files} uploading={uploading} onUpload={uploadFile}
            onDelete={(tok) => runAction(() => apiSend(`/api/desk/files/${tok}`, "DELETE"), "File removed.")}
            onAttachToDesk={(f) => { setAttachedFiles((p) => (p.some((x) => x.token === f.token) ? p : [...p, f])); setSpace("desk"); onNotice(`Attached ${f.filename} to Desk.`); }}
          />
        )}
        {space === "connections" && (
          <ConnectionsView
            mode={mode} subTab={connSubTab} onSubTabChange={setConnSubTab} externalDrawer={connDrawer}
            onClearExternalDrawer={() => setConnDrawer(null)} links={overview?.links || []}
            preferredLinkId={overview?.preferred_link_id || null} monitors={monitors} channels={channels}
            integrations={integrations} publicUrl={publicUrl} kagehaReachable={kagehaReachable}
            onUpdated={refreshAll} onNotice={onNotice} onError={onError}
          />
        )}
        {space === "memory" && (
          <MemoryView
            profile={profile} setProfile={setProfile} dirtyProfile={dirtyProfile} grants={grants}
            suggestions={suggestions} skills={skills} kagehaReachable={kagehaReachable}
            onUpdated={refreshAll} onNotice={onNotice} onError={onError}
          />
        )}
        {space === "settings" && (
          <SettingsView
            subTab={settingsSubTab} onSubTabChange={setSettingsSubTab} overview={overview} setOverview={setOverview}
            readiness={readiness} dirtySettings={dirtySettings} mode={mode} kagehaReachable={kagehaReachable}
            kagehaMeta={kagehaMeta} integrations={integrations} onUpdated={refreshAll} onGoDesk={() => setSpace("desk")}
            onNotice={onNotice} onError={onError}
          />
        )}
      </AppShell>
      <CommandPalette open={paletteOpen} actions={commandActions} onClose={() => setPaletteOpen(false)} />
      <ToastStack items={toasts} onDismiss={(id) => setToasts((p) => p.filter((t) => t.id !== id))} />
    </>
  );
}
