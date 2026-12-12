import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Brain,
  CalendarClock,
  Cpu,
  FolderOpen,
  Globe,
  Mail,
  MessageCircle,
  MessageSquare,
  Moon,
  PhoneCall,
  Plug,
  RefreshCw,
  Settings,
  Sun,
} from "lucide-react";
import { api, FileItem, NavSpace, Overview, OwnerProfile, ThemeMode } from "./api";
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

  const [theme, setTheme] = useState<ThemeMode>(
    () => (localStorage.getItem("yori_theme") as ThemeMode) || "system"
  );

  // Core synced state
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

  // Desk composer state
  const [draft, setDraft] = useState("");
  const [attachedFiles, setAttachedFiles] = useState<FileItem[]>([]);
  const [uploading, setUploading] = useState(false);
  const [sending, setSending] = useState(false);

  // Dirty form refs + checklist dismissal + toasts
  const dirtyProfile = useRef(false);
  const dirtySettings = useRef(false);
  const [checklistDismissed, setChecklistDismissed] = useState<boolean>(
    () => localStorage.getItem("yori_checklist_dismissed") === "1"
  );
  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const toastSeq = useRef(1);

  const pushToast = useCallback((kind: "ok" | "error", text: string) => {
    if (!text) return;
    const id = toastSeq.current++;
    setToasts((prev) => [...prev.slice(-3), { id, kind, text }]);
    if (kind === "ok") {
      setTimeout(() => {
        setToasts((prev) => prev.filter((t) => t.id !== id));
      }, 4500);
    }
  }, []);

  const onNotice = useCallback((msg: string) => pushToast("ok", msg), [pushToast]);
  const onError = useCallback((msg: string) => pushToast("error", msg), [pushToast]);

  // Apply theme to <html data-theme="...">
  useEffect(() => {
    document.documentElement.setAttribute("data-theme", theme);
    localStorage.setItem("yori_theme", theme);
  }, [theme]);

  // Deep-link hash routing (#connections/apps, #connections/mcp/<name>, #memory, #settings/models, etc.)
  useEffect(() => {
    const applyHash = () => {
      const raw = window.location.hash.replace(/^#/, "").trim();
      if (!raw || raw.includes("=")) return;
      const parts = raw.split("/").filter(Boolean);
      const [head, sub, third] = parts;
      if (head === "desk" || head === "schedule" || head === "files" || head === "memory") {
        setSpace(head);
      } else if (head === "connections") {
        setSpace("connections");
        if (sub === "messaging" || sub === "apps" || sub === "monitoring") {
          setConnSubTab(sub);
        } else if (sub === "mcp" && third) {
          setConnSubTab("apps");
          setConnDrawer(`mcp_keys:${decodeURIComponent(third)}`);
        }
      } else if (head === "settings") {
        setSpace("settings");
        if (sub === "preferences" || sub === "models" || sub === "runtime") {
          setSettingsSubTab(sub);
        }
      }
    };
    applyHash();
    window.addEventListener("hashchange", applyHash);
    return () => window.removeEventListener("hashchange", applyHash);
  }, []);

  // Cmd+K / Ctrl+K shortcut for Command Palette
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setPaletteOpen((v) => !v);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const refreshAll = useCallback(async () => {
    setSyncing(true);
    try {
      const [ov, health] = await Promise.all([
        api<Overview>("/api/desk/overview"),
        api<{ kageha_reachable?: boolean }>("/health").catch(() => ({ kageha_reachable: false })),
      ]);
      setOverview((prev) => (dirtySettings.current && prev ? { ...ov, tenant: prev.tenant } : ov));
      setKagehaReachable(Boolean(health.kageha_reachable));
      setStaleScreen(false);
      if (ov.tenant?.public_url) setPublicUrl(ov.tenant.public_url);

      const [prof, ch, fl, sc, intg, resp, mon, grt, sug, sk, meta] = await Promise.allSettled([
        api<{ profile: OwnerProfile | null }>("/api/desk/profile"),
        api<{ channels: Record<string, any>; public_url?: string }>("/api/desk/channels"),
        api<{ files: FileItem[] }>("/api/desk/files"),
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
        setSchedules(Array.isArray(sc.value) ? sc.value : sc.value.jobs || sc.value.schedules || []);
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
      onError(e.message || "Failed to sync state");
    } finally {
      setSyncing(false);
    }
  }, [onError]);

  // Auth bootstrap
  useEffect(() => {
    async function bootstrap() {
      setAuthError(null);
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
        if (me.authenticated) await refreshAll();
      } catch (e: any) {
        setAuthError(e.message);
        const fallback = await api<{ authenticated: boolean; mode: "local" | "hub" }>("/api/auth/me").catch(() => ({
          authenticated: false,
          mode: "local" as const,
        }));
        setAuth(fallback);
      }
    }
    void bootstrap();
  }, [refreshAll]);

  // Live SSE event stream
  useEffect(() => {
    if (!auth?.authenticated) return;
    const es = new EventSource("/api/desk/stream", { withCredentials: true });
    es.addEventListener("ready", () => {
      setLiveConnected(true);
      setStaleScreen(false);
    });
    es.addEventListener("inbound", () => void refreshAll());
    es.addEventListener("update", () => void refreshAll());
    es.onerror = () => {
      setLiveConnected(false);
      setStaleScreen(true);
    };
    const onOnline = () => void refreshAll();
    window.addEventListener("online", onOnline);
    return () => {
      window.removeEventListener("online", onOnline);
      es.close();
      setLiveConnected(false);
    };
  }, [auth?.authenticated, refreshAll]);

  async function uploadFile(file: File): Promise<FileItem | null> {
    setUploading(true);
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
      const uploaded: FileItem = {
        token: data.token || data.file?.token,
        filename: data.filename || data.file?.filename || file.name,
        mime_type: data.mime_type || data.file?.mime_type || file.type || "application/octet-stream",
        size_bytes: data.size_bytes || data.file?.size_bytes || file.size,
        url: data.url || data.file?.url,
      };
      onNotice(`Uploaded ${uploaded.filename}.`);
      await refreshAll();
      return uploaded.token ? uploaded : null;
    } catch (err: any) {
      onError(err.message);
      return null;
    } finally {
      setUploading(false);
    }
  }

  async function sendDeskMessage(e?: React.FormEvent) {
    e?.preventDefault();
    if ((!draft.trim() && attachedFiles.length === 0) || sending) return;
    setSending(true);
    try {
      await api("/api/desk/send", {
        method: "POST",
        body: JSON.stringify({
          text: draft.trim() || "(attached file)",
          client_send_id: `desk-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
          media: attachedFiles.map((f) => ({ token: f.token })),
        }),
      });
      setDraft("");
      setAttachedFiles([]);
      await refreshAll();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setSending(false);
    }
  }

  async function runAction(fn: () => Promise<void>, okMsg?: string) {
    try {
      await fn();
      if (okMsg) onNotice(okMsg);
      await refreshAll();
    } catch (err: any) {
      onError(err.message);
    }
  }

  const activeModel: string | null =
    integrations?.models?.default ||
    integrations?.models?.default_model ||
    integrations?.models?.roles?.default ||
    null;

  const commandActions: CommandAction[] = useMemo(
    () => [
      { id: "nav-desk", label: "Go to Desk", group: "Navigate", icon: <MessageSquare size={15} />, run: () => setSpace("desk") },
      { id: "nav-schedule", label: "Go to Schedule & Routines", group: "Navigate", icon: <CalendarClock size={15} />, run: () => setSpace("schedule") },
      { id: "nav-files", label: "Go to Files & Deliverables", group: "Navigate", icon: <FolderOpen size={15} />, run: () => setSpace("files") },
      { id: "nav-conn", label: "Go to Connections", group: "Navigate", icon: <Plug size={15} />, run: () => setSpace("connections") },
      { id: "nav-mem", label: "Go to Memory & Boundaries", group: "Navigate", icon: <Brain size={15} />, run: () => setSpace("memory") },
      {
        id: "nav-models",
        label: "Configure AI Models & Providers",
        group: "Settings",
        icon: <Cpu size={15} />,
        run: () => {
          setSpace("settings");
          setSettingsSubTab("models");
        },
      },
      {
        id: "nav-prefs",
        label: "Quiet Hours & Autonomy Settings",
        group: "Settings",
        icon: <Settings size={15} />,
        run: () => {
          setSpace("settings");
          setSettingsSubTab("preferences");
        },
      },
      {
        id: "act-link",
        label: "Verify a New Messaging Channel",
        group: "Action",
        icon: <MessageCircle size={15} />,
        run: () => {
          setSpace("connections");
          setConnSubTab("messaging");
          setConnDrawer("verify_link");
        },
      },
      {
        id: "act-gmail",
        label: "Connect or Manage Gmail",
        group: "Action",
        icon: <Mail size={15} />,
        run: () => {
          setSpace("connections");
          setConnSubTab("apps");
          setConnDrawer("gmail");
        },
      },
      {
        id: "act-voice",
        label: "Start a Delegated Voice Call",
        group: "Action",
        icon: <PhoneCall size={15} />,
        run: () => {
          setSpace("connections");
          setConnSubTab("monitoring");
        },
      },
      {
        id: "act-tunnel",
        label: "Manage Public HTTPS Tunnel",
        group: "Action",
        icon: <Globe size={15} />,
        run: () => {
          setSpace("connections");
          setConnDrawer("tunnel");
        },
      },
      { id: "act-sync", label: "Sync State Now", group: "Action", icon: <RefreshCw size={15} />, run: () => void refreshAll() },
      {
        id: "act-theme-dark",
        label: "Switch to Sumi Dark Theme",
        group: "Appearance",
        icon: <Moon size={15} />,
        run: () => setTheme("dark"),
      },
      {
        id: "act-theme-light",
        label: "Switch to Washi Light Theme",
        group: "Appearance",
        icon: <Sun size={15} />,
        run: () => setTheme("light"),
      },
    ],
    [refreshAll]
  );

  if (!auth) {
    return (
      <div className="auth-screen">
        <div className="muted" role="status">Connecting to Yori…</div>
      </div>
    );
  }

  if (!auth.authenticated) {
    return (
      <AuthScreen
        mode={auth.mode}
        error={authError}
        onLocalSignIn={async () => {
          setAuthError(null);
          try {
            await api("/api/auth/local", { method: "POST", body: "{}" });
            setAuth({ authenticated: true, mode: "local" });
            await refreshAll();
          } catch (e: any) {
            setAuthError(e.message);
          }
        }}
        onRedeemInvite={async (code) => {
          setAuthError(null);
          try {
            await api("/api/auth/invite", { method: "POST", body: JSON.stringify({ code }) });
            setAuth({ authenticated: true, mode: "hub" });
            await refreshAll();
          } catch (e: any) {
            setAuthError(e.message);
          }
        }}
      />
    );
  }

  const pendingCount = overview?.pending_decisions?.length || 0;
  const scheduleCount = (overview?.reminders.length || 0) + schedules.length;

  return (
    <>
      <AppShell
        space={space}
        onSelectSpace={setSpace}
        mode={auth.mode}
        liveConnected={liveConnected}
        syncing={syncing}
        onSync={() => void refreshAll()}
        theme={theme}
        onThemeChange={setTheme}
        onOpenPalette={() => setPaletteOpen(true)}
        onOpenModels={() => {
          setSpace("settings");
          setSettingsSubTab("models");
        }}
        onOpenDiagnostics={() => {
          setSpace("settings");
          setSettingsSubTab("runtime");
        }}
        activeModel={activeModel}
        pendingCount={pendingCount}
        scheduleCount={scheduleCount}
        fileCount={files.length}
        staleScreen={staleScreen}
        kagehaReachable={kagehaReachable}
        vaultLocked={Boolean(integrations?.models?.credentials_locked)}
        onUnlockVault={() =>
          void runAction(
            () => api("/api/desk/kageha/provider-setup/unlock", { method: "POST", body: "{}" }),
            "Kageha credential vault unlocked."
          )
        }
      >
        {space === "desk" && (
          <DeskView
            overview={overview}
            profile={profile}
            responsibilities={responsibilities}
            activeModel={activeModel}
            draft={draft}
            setDraft={setDraft}
            attachedFiles={attachedFiles}
            onRemoveAttachment={(tok) => setAttachedFiles((prev) => prev.filter((f) => f.token !== tok))}
            onUploadAndAttach={async (file) => {
              const uploaded = await uploadFile(file);
              if (uploaded) {
                setAttachedFiles((prev) => (prev.some((f) => f.token === uploaded.token) ? prev : [...prev, uploaded]));
              }
            }}
            uploading={uploading}
            sending={sending}
            onSend={sendDeskMessage}
            onDecideApproval={(approvalId, decision, sessionId, threadId) =>
              runAction(
                () =>
                  api("/api/desk/approvals", {
                    method: "POST",
                    body: JSON.stringify({ approval_id: approvalId, decision, session_id: sessionId, thread_id: threadId }),
                  }),
                decision === "approve" ? "Approved." : "Denied."
              )
            }
            onAnswerQuestion={(questionId, sessionId, threadId, answer, skip = false) =>
              runAction(
                () =>
                  api("/api/desk/questions", {
                    method: "POST",
                    body: JSON.stringify({
                      question_id: questionId,
                      session_id: sessionId,
                      thread_id: threadId,
                      answer: skip ? undefined : answer,
                      skip,
                    }),
                  }),
                skip ? "Skipped question." : "Answer sent."
              )
            }
            onControlThread={(threadId, action) =>
              runAction(() =>
                api(`/api/desk/threads/${threadId}/control`, {
                  method: "POST",
                  body: JSON.stringify({ action }),
                })
              )
            }
            onGoConnections={() => {
              setSpace("connections");
              setConnSubTab("messaging");
              setConnDrawer("verify_link");
            }}
            checklistDismissed={checklistDismissed}
            onDismissChecklist={() => {
              localStorage.setItem("yori_checklist_dismissed", "1");
              setChecklistDismissed(true);
            }}
          />
        )}

        {space === "schedule" && (
          <ScheduleView
            overview={overview}
            schedules={schedules}
            onUpdated={refreshAll}
            onNotice={onNotice}
            onError={onError}
          />
        )}

        {space === "files" && (
          <FilesView
            files={files}
            uploading={uploading}
            onUpload={uploadFile}
            onDelete={(token) =>
              runAction(() => api(`/api/desk/files/${token}`, { method: "DELETE" }), "File removed.")
            }
            onAttachToDesk={(f) => {
              setAttachedFiles((prev) => (prev.some((x) => x.token === f.token) ? prev : [...prev, f]));
              setSpace("desk");
              onNotice(`Attached ${f.filename} to Desk composer.`);
            }}
          />
        )}

        {space === "connections" && (
          <ConnectionsView
            mode={auth.mode}
            subTab={connSubTab}
            onSubTabChange={setConnSubTab}
            externalDrawer={connDrawer}
            onClearExternalDrawer={() => setConnDrawer(null)}
            links={overview?.links || []}
            preferredLinkId={overview?.preferred_link_id || null}
            monitors={monitors}
            channels={channels}
            integrations={integrations}
            publicUrl={publicUrl}
            kagehaReachable={kagehaReachable}
            onUpdated={refreshAll}
            onNotice={onNotice}
            onError={onError}
          />
        )}

        {space === "memory" && (
          <MemoryView
            profile={profile}
            setProfile={setProfile}
            dirtyProfile={dirtyProfile}
            grants={grants}
            suggestions={suggestions}
            skills={skills}
            kagehaReachable={kagehaReachable}
            onUpdated={refreshAll}
            onNotice={onNotice}
            onError={onError}
          />
        )}

        {space === "settings" && (
          <SettingsView
            subTab={settingsSubTab}
            onSubTabChange={setSettingsSubTab}
            overview={overview}
            setOverview={setOverview}
            dirtySettings={dirtySettings}
            mode={auth.mode}
            kagehaReachable={kagehaReachable}
            kagehaMeta={kagehaMeta}
            integrations={integrations}
            onUpdated={refreshAll}
            onNotice={onNotice}
            onError={onError}
          />
        )}
      </AppShell>

      <CommandPalette open={paletteOpen} actions={commandActions} onClose={() => setPaletteOpen(false)} />
      <ToastStack items={toasts} onDismiss={(id) => setToasts((prev) => prev.filter((t) => t.id !== id))} />
    </>
  );
}
