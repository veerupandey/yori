import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Brain, CalendarClock, Cpu, FolderOpen, Globe, Mail, MessageCircle,
  MessageSquare, Moon, PhoneCall, Plug, RefreshCw, Settings, Sun,
} from "lucide-react";
import { api, apiSend, FileItem, NavSpace, Overview, OwnerProfile, ThemeMode } from "./api";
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

export default function App() {
  const [auth, setAuth] = useState<{ authenticated: boolean; mode: "local" | "hub" } | null>(null);
  const [authError, setAuthError] = useState<string | null>(null);
  const [space, setSpace] = useState<NavSpace>("desk");
  const [connSubTab, setConnSubTab] = useState<ConnectionsSubTab>("messaging");
  const [connDrawer, setConnDrawer] = useState<string | null>(null);
  const [settingsSubTab, setSettingsSubTab] = useState<SettingsSubTab>("preferences");
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [theme, setTheme] = useState<ThemeMode>(() => (localStorage.getItem("yori_theme") as ThemeMode) || "system");

  const [overview, setOverview] = useState<Overview | null>(null);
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
  const [kagehaReachable, setKagehaReachable] = useState(true);
  const [publicUrl, setPublicUrl] = useState(window.location.origin);
  const [liveConnected, setLiveConnected] = useState(false);
  const [staleScreen, setStaleScreen] = useState(false);
  const [syncing, setSyncing] = useState(false);

  const [draft, setDraft] = useState("");
  const [attachedFiles, setAttachedFiles] = useState<FileItem[]>([]);
  const [uploading, setUploading] = useState(false);
  const [sending, setSending] = useState(false);
  const dirtyProfile = useRef(false);
  const dirtySettings = useRef(false);
  const [checklistDismissed, setChecklistDismissed] = useState(() => localStorage.getItem("yori_checklist_dismissed") === "1");
  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const toastSeq = useRef(1);

  const pushToast = useCallback((kind: "ok" | "error", text: string) => {
    if (!text) return;
    const id = toastSeq.current++;
    setToasts((p) => [...p.slice(-3), { id, kind, text }]);
    if (kind === "ok") setTimeout(() => setToasts((p) => p.filter((t) => t.id !== id)), 4500);
  }, []);
  const onNotice = useCallback((m: string) => pushToast("ok", m), [pushToast]);
  const onError = useCallback((m: string) => pushToast("error", m), [pushToast]);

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

  const refreshAll = useCallback(async () => {
    setSyncing(true);
    try {
      const [ov, health] = await Promise.all([api<Overview>("/api/desk/overview"), api<{ kageha_reachable?: boolean }>("/health").catch(() => ({ kageha_reachable: false }))]);
      setOverview((prev) => (dirtySettings.current && prev ? { ...ov, tenant: prev.tenant } : ov));
      setKagehaReachable(Boolean(health.kageha_reachable));
      setStaleScreen(false);
      if (ov.tenant?.public_url) setPublicUrl(ov.tenant.public_url);
      const tasks: Array<[string, (d: any) => void]> = [
        ["/api/desk/profile", (d) => { if (d.profile && !dirtyProfile.current) setProfile(d.profile); }],
        ["/api/desk/channels", (d) => { setChannels(d.channels || {}); if (d.public_url) setPublicUrl(d.public_url); }],
        ["/api/desk/files", (d) => setFiles(d.files || [])],
        ["/api/desk/schedules", (d) => setSchedules(Array.isArray(d) ? d : d.jobs || d.schedules || [])],
        ["/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); }],
        ["/api/desk/kageha/responsibilities", (d) => setResponsibilities(d.responsibilities || [])],
        ["/api/desk/kageha/monitoring", (d) => setMonitors(d.monitors || [])],
        ["/api/desk/kageha/grants", (d) => setGrants(d.grants || [])],
        ["/api/desk/kageha/grants/suggestions", (d) => setSuggestions(d.suggestions || [])],
        ["/api/desk/kageha/extensions/skills", (d) => setSkills(d.skills || [])],
        ["/api/desk/kageha/meta", (d) => setKagehaMeta(d || null)],
      ];
      const settled = await Promise.allSettled(tasks.map(([path, apply]) => api<any>(path).then(apply)));
      if (settled.some((r) => r.status === "rejected") && health.kageha_reachable) setStaleScreen(true);
    } catch (e: any) { onError(e.message || "Failed to sync state"); }
    finally { setSyncing(false); }
  }, [onError]);

  useEffect(() => {
    (async () => {
      setAuthError(null);
      const hash = new URLSearchParams(window.location.hash.replace(/^#/, ""));
      try {
        const [magic, invite] = [hash.get("magic"), hash.get("invite")];
        if (magic || invite) {
          await apiSend(magic ? "/api/auth/magic" : "/api/auth/invite", "POST", magic ? { token: magic } : { code: invite });
          window.history.replaceState(null, "", window.location.pathname);
        }
        const me = await api<{ authenticated: boolean; mode: "local" | "hub" }>("/api/auth/me");
        setAuth(me);
        if (me.authenticated) await refreshAll();
      } catch (e: any) {
        setAuthError(e.message);
        setAuth(await api<{ authenticated: boolean; mode: "local" | "hub" }>("/api/auth/me").catch(() => ({ authenticated: false, mode: "local" as const })));
      }
    })();
  }, [refreshAll]);

  useEffect(() => {
    if (!auth?.authenticated) return;
    const es = new EventSource("/api/desk/stream", { withCredentials: true });
    es.addEventListener("ready", () => { setLiveConnected(true); setStaleScreen(false); });
    es.addEventListener("inbound", () => void refreshAll());
    es.addEventListener("update", () => void refreshAll());
    es.onerror = () => { setLiveConnected(false); setStaleScreen(true); };
    const onOnline = () => void refreshAll();
    window.addEventListener("online", onOnline);
    return () => { window.removeEventListener("online", onOnline); es.close(); setLiveConnected(false); };
  }, [auth?.authenticated, refreshAll]);

  async function uploadFile(file: File): Promise<FileItem | null> {
    setUploading(true);
    try {
      const form = new FormData(); form.append("file", file);
      const res = await fetch("/api/desk/files", { method: "POST", credentials: "include", body: form });
      const d = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(d.error || "Upload failed");
      const f = d.file || d;
      const uploaded: FileItem = { token: d.token || f.token, filename: d.filename || f.filename || file.name, mime_type: d.mime_type || f.mime_type || file.type || "application/octet-stream", size_bytes: d.size_bytes || f.size_bytes || file.size, url: d.url || f.url };
      onNotice(`Uploaded ${uploaded.filename}.`); await refreshAll();
      return uploaded.token ? uploaded : null;
    } catch (err: any) { onError(err.message); return null; }
    finally { setUploading(false); }
  }

  async function sendDeskMessage(e?: React.FormEvent) {
    e?.preventDefault();
    if ((!draft.trim() && !attachedFiles.length) || sending) return;
    setSending(true);
    try {
      await apiSend("/api/desk/send", "POST", { text: draft.trim() || "(attached file)", client_send_id: `desk-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`, media: attachedFiles.map((f) => ({ token: f.token })) });
      setDraft(""); setAttachedFiles([]); await refreshAll();
    } catch (err: any) { onError(err.message); }
    finally { setSending(false); }
  }

  async function runAction(fn: () => Promise<unknown>, okMsg?: string) {
    try { await fn(); if (okMsg) onNotice(okMsg); await refreshAll(); } catch (err: any) { onError(err.message); }
  }

  const activeModel: string | null = integrations?.models?.default || integrations?.models?.default_model || integrations?.models?.roles?.default || null;
  const readyModelCount: number | null = Array.isArray(integrations?.models?.ready) ? integrations.models.ready.length : null;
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
    ["a-link", "Verify a New Messaging Channel", "Action", <MessageCircle size={15} />, () => openConn("messaging", "verify_link")],
    ["a-gm", "Connect or Manage Gmail", "Action", <Mail size={15} />, () => openConn("apps", "gmail")],
    ["a-vc", "Start a Delegated Voice Call", "Action", <PhoneCall size={15} />, () => openConn("monitoring")],
    ["a-tun", "Manage Public HTTPS Tunnel", "Action", <Globe size={15} />, () => { setSpace("connections"); setConnDrawer("tunnel"); }],
    ["a-sync", "Sync State Now", "Action", <RefreshCw size={15} />, () => void refreshAll()],
    ["t-dark", "Switch to Sumi Dark Theme", "Appearance", <Moon size={15} />, () => setTheme("dark")],
    ["t-light", "Switch to Washi Light Theme", "Appearance", <Sun size={15} />, () => setTheme("light")],
  ] as Array<[string, string, string, React.ReactNode, () => void]>).map(([id, label, group, icon, run]) => ({ id, label, group, icon, run })), [refreshAll]);

  const signIn = async (path: string, body: unknown, mode: "local" | "hub"): Promise<boolean> => {
    setAuthError(null);
    try { await apiSend(path, "POST", body); setAuth({ authenticated: true, mode }); await refreshAll(); return true; }
    catch (e: any) { setAuthError(e.message); return false; }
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

  return (
    <>
      <AppShell
        space={space} onSelectSpace={setSpace} mode={auth.mode} liveConnected={liveConnected} syncing={syncing}
        onSync={() => void refreshAll()} theme={theme} onThemeChange={setTheme} onOpenPalette={() => setPaletteOpen(true)}
        onOpenModels={() => openSettings("models")} onOpenDiagnostics={() => openSettings("runtime")}
        activeModel={activeModel} readyModelCount={readyModelCount} pendingCount={overview?.pending_decisions?.length || 0}
        scheduleCount={schedules.length} fileCount={files.length} staleScreen={staleScreen} kagehaReachable={kagehaReachable}
        vaultLocked={Boolean(integrations?.models?.credentials_locked)}
        onUnlockVault={() => void runAction(() => apiSend("/api/desk/kageha/provider-setup/unlock", "POST"), "Kageha credential vault unlocked.")}
      >
        {space === "desk" && (
          <DeskView
            overview={overview} profile={profile} responsibilities={responsibilities} activeModel={activeModel} readyModelCount={readyModelCount}
            draft={draft} setDraft={setDraft} attachedFiles={attachedFiles}
            onRemoveAttachment={(tok) => setAttachedFiles((p) => p.filter((f) => f.token !== tok))}
            onUploadAndAttach={async (file) => { const up = await uploadFile(file); if (up) setAttachedFiles((p) => (p.some((f) => f.token === up.token) ? p : [...p, up])); }}
            uploading={uploading} sending={sending} onSend={sendDeskMessage}
            onDecideApproval={(id, decision, sid, tid) => runAction(() => apiSend("/api/desk/approvals", "POST", { approval_id: id, decision, session_id: sid, thread_id: tid }), decision === "approve" ? "Approved." : "Denied.")}
            onAnswerQuestion={(id, sid, tid, answer, skip = false) => runAction(() => apiSend("/api/desk/questions", "POST", { question_id: id, session_id: sid, thread_id: tid, answer: skip ? undefined : answer, skip }), skip ? "Skipped question." : "Answer sent.")}
            onControlThread={(tid, action) => runAction(() => apiSend(`/api/desk/threads/${tid}/control`, "POST", { action }))}
            onOpenModels={() => openSettings("models")} onOpenUsage={() => openSettings("usage")} onGoConnections={() => openConn("messaging", "verify_link")}
            checklistDismissed={checklistDismissed} onDismissChecklist={() => { localStorage.setItem("yori_checklist_dismissed", "1"); setChecklistDismissed(true); }}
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
            mode={auth.mode} subTab={connSubTab} onSubTabChange={setConnSubTab} externalDrawer={connDrawer}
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
            dirtySettings={dirtySettings} mode={auth.mode} kagehaReachable={kagehaReachable}
            kagehaMeta={kagehaMeta} integrations={integrations} onUpdated={refreshAll} onNotice={onNotice} onError={onError}
          />
        )}
      </AppShell>
      <CommandPalette open={paletteOpen} actions={commandActions} onClose={() => setPaletteOpen(false)} />
      <ToastStack items={toasts} onDismiss={(id) => setToasts((p) => p.filter((t) => t.id !== id))} />
    </>
  );
}
