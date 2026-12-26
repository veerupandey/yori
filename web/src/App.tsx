import React, { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Brain, CalendarClock, Cpu, FolderOpen, Globe, Mail, MessageCircle,
  MessageSquare, Moon, PhoneCall, Plug, RefreshCw, Settings, Shield, Sun,
} from "lucide-react";
import {
  ActiveStaffWorker, api, ApiError, apiSend, ContinuityMemory, DeskMessage, FileItem, LivePlan, makeClientRequestId,
  MessageCursor, MessagesPage, NavSpace, Overview, OwnerProfile, PendingDecision, Readiness,
  ShareDraftResponse, ThemeMode, WorkInbox,
} from "./api";
import { AppShell } from "./components/AppShell";
import { AuthScreen } from "./components/AuthScreen";
import type { CommandAction } from "./components/CommandPalette";
import { ApprovalResult, ApprovalScope, DecisionUiState } from "./components/DecisionCard";
import { ToastItem, ToastStack } from "./components/Toast";
import type { ConnectionsSubTab } from "./views/ConnectionsView";
import { DeskView, EscalateReasoningEffort, WorkInboxStatus } from "./views/DeskView";
import type { SettingsSubTab } from "./views/SettingsView";

const CommandPalette = lazy(() => import("./components/CommandPalette").then((m) => ({ default: m.CommandPalette })));
const ConnectionsView = lazy(() => import("./views/ConnectionsView").then((m) => ({ default: m.ConnectionsView })));
const FilesView = lazy(() => import("./views/FilesView").then((m) => ({ default: m.FilesView })));
const MemoryView = lazy(() => import("./views/MemoryView").then((m) => ({ default: m.MemoryView })));
const ScheduleView = lazy(() => import("./views/ScheduleView").then((m) => ({ default: m.ScheduleView })));
const SettingsView = lazy(() => import("./views/SettingsView").then((m) => ({ default: m.SettingsView })));

const viewFallback = <div className="muted" style={{ padding: 24 }}>Loading…</div>;

type AuthState = { authenticated: boolean; mode: "local" | "hub"; tenant_id?: string };
interface AuthSecuritySummary {
  slug: string;
  has_password: boolean;
  active_sessions: number;
  sessions: Array<{ id: string; last_seen_at: number; expires_at: number; is_current: boolean }>;
}
const MainView = ({ label, children }: { label: string; children: React.ReactNode }) => (
  <main style={{ display: "contents" }} aria-label={label}>{children}</main>
);

function parseHashQuery(rawHash: string): { path: string; params: URLSearchParams | null } {
  const qIdx = rawHash.indexOf("?");
  if (qIdx >= 0) return { path: rawHash.slice(0, qIdx), params: new URLSearchParams(rawHash.slice(qIdx + 1)) };
  if (rawHash.startsWith("share_draft=")) return { path: "desk", params: new URLSearchParams(rawHash) };
  return { path: rawHash, params: null };
}

export default function App() {
  const [auth, setAuth] = useState<AuthState | null>(null);
  const [authError, setAuthError] = useState<string | null>(null);
  const [authInitialTab, setAuthInitialTab] = useState<"signin" | "invite">("signin");

  useEffect(() => {
    (async () => {
      setAuthError(null);
      const hash = new URLSearchParams(window.location.hash.replace(/^#/, ""));
      const onLoopback = ["127.0.0.1", "localhost", "::1", "[::1]"].includes(window.location.hostname);
      const [magic, invite, pair] = [hash.get("magic"), hash.get("invite"), hash.get("pair")];
      try {
        if (pair) {
          await apiSend("/api/auth/pair", "POST", { code: pair });
          window.history.replaceState(null, "", window.location.pathname);
        } else if (magic || invite) {
          await apiSend(magic ? "/api/auth/magic" : "/api/auth/invite", "POST", magic ? { token: magic } : { code: invite });
          window.history.replaceState(null, "", window.location.pathname);
        }
        setAuth(await api<AuthState>("/api/auth/me"));
      } catch (e: any) {
        if (invite || pair) {
          setAuthInitialTab("invite");
          window.history.replaceState(null, "", window.location.pathname);
        }
        setAuthError(e instanceof ApiError && e.status === 401 && onLoopback && /already used/i.test(e.message)
          ? "That one-time sign-in link was already used — click below to open your local Personal Desk." : e.message);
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
    } catch (e: any) { setAuthError(e.message); return false; }
  };

  if (!auth) return <div className="auth-screen"><div className="muted" role="status">Connecting to Yori…</div></div>;
  if (!auth.authenticated) {
    return (
      <AuthScreen
        mode={auth.mode}
        error={authError}
        initialTab={authInitialTab}
        onLocalSignIn={(token) => signIn("/api/auth/local", token ? { token } : {}, "local")}
        onPasswordSignIn={(slug, password) => signIn("/api/auth/login", { slug, password }, "hub")}
        onRedeemInvite={(code) => signIn("/api/auth/invite", { code }, "hub")}
        onRedeemPair={(code) => signIn("/api/auth/pair", { code }, "hub")}
      />
    );
  }

  return (
    <AuthenticatedDesk
      key={auth.tenant_id || "default"} tenantId={auth.tenant_id || "default"} mode={auth.mode}
      onSessionExpired={() => { setAuthInitialTab("signin"); setAuth({ authenticated: false, mode: auth.mode }); }}
      onTenantChanged={(nextId) => setAuth({ authenticated: true, mode: auth.mode, tenant_id: nextId })}
    />
  );
}

function AuthenticatedDesk({ tenantId, mode, onSessionExpired, onTenantChanged }: {
  tenantId: string; mode: "local" | "hub"; onSessionExpired: () => void; onTenantChanged: (nextId: string) => void;
}) {
  const [space, setSpace] = useState<NavSpace>("desk");
  const [activeThreadId, setActiveThreadId] = useState<string | null>(null);
  const [connSubTab, setConnSubTab] = useState<ConnectionsSubTab>("messaging");
  const [connDrawer, setConnDrawer] = useState<string | null>(null);
  const [incomingRecipeHash, setIncomingRecipeHash] = useState<string | null>(null);
  const [settingsSubTab, setSettingsSubTab] = useState<SettingsSubTab>("preferences");
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [theme, setTheme] = useState<ThemeMode>(() => (localStorage.getItem("yori_theme") as ThemeMode) || "system");

  const [overview, setOverview] = useState<Overview | null>(null);
  const [readiness, setReadiness] = useState<Readiness | null>(null);
  const [security, setSecurity] = useState<AuthSecuritySummary | null>(null);
  const [securityNudgeDismissed, setSecurityNudgeDismissed] = useState(false);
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
  const [workInbox, setWorkInbox] = useState<WorkInbox | null>(null);
  const [workInboxStatus, setWorkInboxStatus] = useState<WorkInboxStatus>("loading");
  const [livePlans, setLivePlans] = useState<Record<string, LivePlan>>({});
  const [staffWorkers, setStaffWorkers] = useState<Record<string, ActiveStaffWorker[]>>({});
  const staffGenRef = useRef(0);
  const [steeringStates, setSteeringStates] = useState<Record<string, "queued" | "applied" | "unconfirmed">>({});
  const [decisionUi, setDecisionUi] = useState<Record<string, DecisionUiState>>({});

  const [messageMap, setMessageMap] = useState<Record<string, DeskMessage>>({});
  const [earlierLoadSeq, setEarlierLoadSeq] = useState(0);
  const [hasMoreMessages, setHasMoreMessages] = useState(false);
  const [nextBefore, setNextBefore] = useState<MessageCursor | null>(null);
  const [loadingEarlier, setLoadingEarlier] = useState(false);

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
  const [coreSeq, ovSeq, spaceSeq, threadGenRef] = [useRef(0), useRef(0), useRef(0), useRef(0)];
  const activeThreadRef = useRef<string | null>(null);
  const hasLoadedOlderRef = useRef(false);
  const draftKeyRef = useRef<{ sig: string; id: string } | null>(null);
  const consumedShareDraftsRef = useRef<Set<string>>(new Set());
  const inFlightShareDraftsRef = useRef<Set<string>>(new Set());
  const draftRef = useRef(draft);
  const attachedRef = useRef(attachedFiles);
  activeThreadRef.current = activeThreadId;
  draftRef.current = draft;
  attachedRef.current = attachedFiles;

  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const toastSeq = useRef(1);
  const [draftProvenance, setDraftProvenance] = useState<string | null>(null);

  const pushToast = useCallback((kind: "ok" | "error", text: string, action?: ToastItem["action"]) => {
    if (!text) return;
    const id = toastSeq.current++;
    setToasts((p) => [...(kind === "ok" ? p.filter((t) => t.kind !== "error") : p).slice(-3), { id, kind, text, action }]);
    if (kind === "ok") setTimeout(() => setToasts((p) => p.filter((t) => t.id !== id)), action ? 8000 : 4500);
  }, []);
  const onNotice = useCallback((m: string, action?: ToastItem["action"]) => pushToast("ok", m, action), [pushToast]);
  const onError = useCallback((m: string) => pushToast("error", m), [pushToast]);

  const kagehaReachable = readiness ? readiness.runtime.reachable : true;
  const vaultLocked = readiness?.vault.state === "locked";
  const mergedMessages = useMemo(() => Object.values(messageMap).sort((a, b) => (a.created_at - b.created_at) || a.id.localeCompare(b.id)), [messageMap]);

  useEffect(() => { document.documentElement.setAttribute("data-theme", theme); localStorage.setItem("yori_theme", theme); }, [theme]);

  const resetForThread = useCallback((nextTid: string | null) => {
    threadGenRef.current += 1;
    setActiveThreadId(nextTid);
    activeThreadRef.current = nextTid;
    hasLoadedOlderRef.current = false;
    setMessageMap({}); setHasMoreMessages(false); setNextBefore(null); setLoadingEarlier(false);
  }, []);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") { e.preventDefault(); setPaletteOpen((v) => !v); } };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const overviewUrl = useCallback((tid: string | null) => {
    const params = new URLSearchParams({ limit: "40" });
    if (tid) params.set("thread_id", tid);
    return `/api/desk/overview?${params}`;
  }, []);

  const clearDecisionUi = (id: string) => setDecisionUi((p) => { const next = { ...p }; delete next[id]; return next; });

  const applyOverview = useCallback((ov: Overview, gen: number) => {
    if (gen !== threadGenRef.current) return false;
    if (ov.tenant?.id && ov.tenant.id !== tenantId) { onTenantChanged(ov.tenant.id); return false; }
    setOverview((prev) => (dirtySettings.current && prev ? { ...ov, tenant: prev.tenant } : ov));
    if (ov.tenant?.public_url) setPublicUrl(ov.tenant.public_url);

    const headMsgs = Array.isArray(ov.messages) ? ov.messages : [];
    setMessageMap((prev) => { const next = { ...prev }; for (const m of headMsgs) next[m.id] = m; return next; });
    if (!hasLoadedOlderRef.current) { setHasMoreMessages(Boolean(ov.has_more_messages)); setNextBefore(ov.next_before || null); }

    const activeDecIds = new Set((ov.pending_decisions || []).map((d) => d.id));
    setDecisionUi((prev) => {
      const entries = Object.entries(prev).filter(([id]) => activeDecIds.has(id));
      return entries.length === Object.keys(prev).length ? prev : Object.fromEntries(entries);
    });

    if (ov.live_plans) {
      setLivePlans((prev) => {
        const next: Record<string, LivePlan> = {};
        for (const [tid, plan] of Object.entries(ov.live_plans || {})) {
          const cur = prev[tid];
          next[tid] = !cur || cur.turn_id !== plan.turn_id || plan.revision >= cur.revision ? plan : cur;
        }
        return next;
      });
    }
    if (ov.staff_workers && ((ov.staff_gen ?? 0) > staffGenRef.current || staffGenRef.current === 0)) {
      staffGenRef.current = ov.staff_gen ?? staffGenRef.current;
      setStaffWorkers(ov.staff_workers);
    }
    const knownReqIds = new Set((ov.pending_requests || []).map((r) => r.id));
    const knownClientIds = new Set((ov.pending_requests || []).map((r) => r.client_send_id).filter(Boolean));
    const settledInMsgs = headMsgs.filter((m) => m.direction === "in" && m.channel_id === "desk");
    const now = Date.now();
    setAcceptedSends((prev) => prev.filter((s) =>
      !knownReqIds.has(s.requestId) && !knownClientIds.has(s.clientSendId)
      && !settledInMsgs.some((m) => m.body === s.text && m.created_at >= s.createdAt - 5000) && now - s.createdAt < 10_000,
    ));
    return true;
  }, [onTenantChanged, tenantId]);

  const refreshSpace = useCallback(async (target: NavSpace, reachable: boolean) => {
    const seq = ++spaceSeq.current;
    const tasks: Array<Promise<void>> = [];
    const load = (path: string, apply: (d: any) => void) =>
      tasks.push(api<any>(path).then((d) => { if (seq === spaceSeq.current) apply(d); }).catch(() => {}));

    if (target === "desk" || target === "connections") {
      load("/api/desk/channels", (d) => { setChannels(d.channels || {}); if (d.public_url) setPublicUrl(d.public_url); });
    }
    if (target === "files") load("/api/desk/files", (d) => setFiles(d.files || []));
    if (target === "desk") {
      if (reachable) {
        load("/api/desk/profile", (d) => { if (d.profile && !dirtyProfile.current) setProfile(d.profile); });
        load("/api/desk/kageha/responsibilities", (d) => setResponsibilities(d.responsibilities || []));
        tasks.push(
          api<WorkInbox>("/api/desk/kageha/work-inbox")
            .then((d) => {
              if (seq !== spaceSeq.current) return;
              const valid = Boolean(d && Array.isArray(d.attention) && Array.isArray(d.results) && Array.isArray(d.surfaces) && typeof d.phone_available === "boolean");
              setWorkInbox(valid ? d : null);
              setWorkInboxStatus(valid ? "ok" : "unsupported");
            })
            .catch((err: any) => {
              if (seq !== spaceSeq.current) return;
              setWorkInbox(null);
              setWorkInboxStatus(err instanceof ApiError && err.status === 404 ? "unsupported" : "error");
            }),
        );
      } else { setWorkInbox(null); setWorkInboxStatus("unavailable"); }
    } else if (reachable) {
      if (target === "schedule") {
        load("/api/desk/schedules", (d) => setSchedules(Array.isArray(d) ? d : d.jobs || d.schedules || []));
        load("/api/desk/kageha/monitoring", (d) => setMonitors(d.monitors || []));
        load("/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); });
      } else if (target === "connections") {
        load("/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); });
        load("/api/desk/kageha/monitoring", (d) => setMonitors(d.monitors || []));
      } else if (target === "memory") {
        load("/api/desk/profile", (d) => { if (d.profile && !dirtyProfile.current) setProfile(d.profile); });
        load("/api/desk/kageha/grants", (d) => setGrants(d.grants || []));
        load("/api/desk/kageha/grants/suggestions", (d) => setSuggestions(d.suggestions || []));
        load("/api/desk/kageha/extensions/skills", (d) => setSkills(d.skills || []));
      } else if (target === "settings") {
        load("/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); });
        load("/api/desk/kageha/meta", (d) => setKagehaMeta(d || null));
      }
    }
    await Promise.allSettled(tasks);
  }, []);

  const refreshOverviewOnly = useCallback(async (overrideTid?: string | null) => {
    const [seq, gen] = [++ovSeq.current, threadGenRef.current];
    try {
      const ov = await api<Overview>(overviewUrl(overrideTid !== undefined ? overrideTid : activeThreadRef.current));
      return seq === ovSeq.current && gen === threadGenRef.current ? applyOverview(ov, gen) : false;
    } catch (e: any) {
      if (e instanceof ApiError && e.status === 401) onSessionExpired();
      return false;
    }
  }, [applyOverview, onSessionExpired, overviewUrl]);

  const refreshCore = useCallback(async (alsoLoadSpace?: NavSpace): Promise<boolean> => {
    const [seq, oSeq, gen] = [++coreSeq.current, ++ovSeq.current, threadGenRef.current];
    setSyncing(true);
    try {
      const [ovOk, rd] = await Promise.all([
        api<Overview>(overviewUrl(activeThreadRef.current)).then((ov) => (oSeq === ovSeq.current && gen === threadGenRef.current ? applyOverview(ov, gen) : true)),
        api<Readiness>("/api/desk/readiness"),
      ]);
      if (seq !== coreSeq.current || !ovOk) return false;
      setReadiness(rd);
      if (alsoLoadSpace) await refreshSpace(alsoLoadSpace, rd.runtime.reachable);
      return true;
    } catch (e: any) {
      if (e instanceof ApiError && e.status === 401) onSessionExpired();
      else onError(e.message || "Failed to sync state");
      return false;
    } finally { if (seq === coreSeq.current) setSyncing(false); }
  }, [applyOverview, onError, onSessionExpired, overviewUrl, refreshSpace]);

  const refreshSecurity = useCallback(async () => {
    if (mode !== "hub") return;
    try {
      setSecurity(await api<AuthSecuritySummary>("/api/desk/auth/security"));
    } catch { /* ignore when unavailable */ }
  }, [mode]);

  const refreshAll = useCallback(async () => {
    await Promise.all([refreshCore(space), mode === "hub" ? refreshSecurity() : Promise.resolve()]);
  }, [mode, refreshCore, refreshSecurity, space]);

  const consumeShareDraft = useCallback(async () => {
    const searchParams = new URLSearchParams(window.location.search);
    const { params: hashParams } = parseHashQuery(window.location.hash.replace(/^#/, ""));
    const draftId = (searchParams.get("share_draft") || hashParams?.get("share_draft") || "").trim();
    if (!draftId) return;

    const clearShareDraftParam = () => {
      const sp = new URLSearchParams(window.location.search);
      const cur = parseHashQuery(window.location.hash.replace(/^#/, ""));
      let changed = false;
      if (sp.get("share_draft") === draftId) { sp.delete("share_draft"); changed = true; }
      if (cur.params?.get("share_draft") === draftId) { cur.params.delete("share_draft"); changed = true; }
      if (!changed) return;
      const [nextSearch, nextHq] = [sp.toString(), cur.params?.toString() || ""];
      window.history.replaceState(null, "", `${window.location.pathname}${nextSearch ? `?${nextSearch}` : ""}#${cur.path || "desk"}${nextHq ? `?${nextHq}` : ""}`);
    };

    if (consumedShareDraftsRef.current.has(draftId)) { clearShareDraftParam(); return; }
    if (inFlightShareDraftsRef.current.has(draftId)) return;
    inFlightShareDraftsRef.current.add(draftId);
    setSpace("desk");

    try {
      const data = await api<ShareDraftResponse>(`/api/desk/share-draft/${encodeURIComponent(draftId)}`);
      const sharedText = typeof data?.text === "string" ? data.text.trim() : "";
      const sharedFiles: FileItem[] = Array.isArray(data?.files)
        ? data.files.filter((f) => Boolean(f?.token)).map((f) => ({
            token: f.token, filename: f.filename || f.name || "shared-file",
            mime_type: f.mime_type || "application/octet-stream", size_bytes: typeof f.size_bytes === "number" ? f.size_bytes : 0,
            url: f.url || f.desk_url, provenance: "share_target",
          }))
        : [];
      if (sharedText) { setDraft((prev) => (prev.trim() ? `${prev.trimEnd()}\n\n${sharedText}` : sharedText)); setDraftProvenance("share_target"); }
      if (sharedFiles.length) {
        setDraftProvenance("share_target");
        setAttachedFiles((prev) => {
          const seen = new Set(prev.map((x) => x.token));
          return [...prev, ...sharedFiles.filter((f) => !seen.has(f.token) && Boolean(seen.add(f.token)))];
        });
      }
      consumedShareDraftsRef.current.add(draftId);
      clearShareDraftParam();
      onNotice("Shared draft loaded — review and send when ready.");
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 404) { consumedShareDraftsRef.current.add(draftId); clearShareDraftParam(); }
      onError(err?.message || "Shared draft expired or could not be loaded.");
    } finally { inFlightShareDraftsRef.current.delete(draftId); }
  }, [onError, onNotice]);

  useEffect(() => {
    const applyHash = (fromEvent: boolean) => {
      void consumeShareDraft();
      const raw = parseHashQuery(window.location.hash.replace(/^#/, "").trim()).path.trim();
      if (!raw || raw.includes("=")) return;
      const [head, sub, third] = raw.split("/").filter(Boolean);
      if (head === "desk") {
        setSpace("desk");
        const nextTid = sub === "t" && third ? decodeURIComponent(third) : null;
        if (nextTid !== activeThreadRef.current) { resetForThread(nextTid); if (fromEvent) void refreshOverviewOnly(nextTid); }
      } else if (head === "schedule" || head === "files" || head === "memory") {
        setSpace(head);
      } else if (head === "connections") {
        setSpace("connections");
        if (sub === "messaging" || sub === "apps" || sub === "monitoring") setConnSubTab(sub);
        else if (sub === "mcp" && third) { setConnSubTab("apps"); setConnDrawer(`mcp_keys:${decodeURIComponent(third)}`); }
      } else if (head === "settings") {
        setSpace("settings");
        if (sub === "preferences" || sub === "models" || sub === "usage" || sub === "runtime") setSettingsSubTab(sub);
      }
    };
    applyHash(false);
    const onHash = () => applyHash(true);
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, [consumeShareDraft, refreshOverviewOnly, resetForThread]);

  useEffect(() => { void refreshCore("desk"); }, [refreshCore]);
  useEffect(() => { if (mode === "hub") void refreshSecurity(); }, [mode, refreshSecurity]);
  useEffect(() => { if (mode === "hub" && space === "settings") void refreshSecurity(); }, [mode, space, refreshSecurity]);
  useEffect(() => { if (readiness) void refreshSpace(space, readiness.runtime.reachable); }, [space, readiness?.runtime.reachable, refreshSpace]);

  const selectThread = useCallback((tid: string | null) => {
    resetForThread(tid);
    const targetHash = tid ? `#desk/t/${encodeURIComponent(tid)}` : "#desk";
    if (window.location.hash !== targetHash) window.history.replaceState(null, "", `${window.location.pathname}${targetHash}`);
    void refreshOverviewOnly(tid);
  }, [refreshOverviewOnly, resetForThread]);

  const loadEarlierMessages = useCallback(async () => {
    if (!nextBefore || loadingEarlier) return;
    const [gen, tid] = [threadGenRef.current, activeThreadRef.current];
    setLoadingEarlier(true);
    try {
      const params = new URLSearchParams({ limit: "40", before_ts: String(nextBefore.created_at), before_id: nextBefore.id });
      if (tid) params.set("thread_id", tid);
      const page = await api<MessagesPage>(`/api/desk/messages?${params}`);
      if (gen !== threadGenRef.current) return;
      hasLoadedOlderRef.current = true;
      setMessageMap((prev) => { const next = { ...prev }; for (const m of page.messages || []) if (!next[m.id]) next[m.id] = m; return next; });
      setEarlierLoadSeq((s) => s + 1);
      setHasMoreMessages(Boolean(page.has_more));
      setNextBefore(page.next_before || null);
    } catch (err: any) { if (gen === threadGenRef.current) onError(err.message || "Failed to load earlier messages"); }
    finally { if (gen === threadGenRef.current) setLoadingEarlier(false); }
  }, [loadingEarlier, nextBefore, onError]);

  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | null = null;
    const scheduleRefresh = () => { if (!timer) timer = setTimeout(() => { timer = null; void refreshOverviewOnly(); }, 180); };
    const es = new EventSource("/api/desk/stream", { withCredentials: true });
    es.addEventListener("ready", () => { staffGenRef.current = 0; setStaffWorkers({}); setLiveConnected(true); setStreamOffline(false); void refreshCore(space); });
    es.addEventListener("inbound", scheduleRefresh);
    es.addEventListener("update", scheduleRefresh);
    es.addEventListener("task_plan", (ev: MessageEvent) => {
      try {
        const p = JSON.parse(ev.data) as LivePlan;
        if (!p?.thread_id) return;
        setLivePlans((prev) => {
          const next = { ...prev };
          if (p.cleared) { delete next[p.thread_id]; return next; }
          const cur = prev[p.thread_id];
          if (!cur || cur.turn_id !== p.turn_id || (p.revision ?? 0) >= (cur.revision ?? 0)) next[p.thread_id] = p;
          return next;
        });
      } catch { /* ignore malformed SSE payload */ }
    });
    es.addEventListener("staff_workers", (ev: MessageEvent) => {
      try {
        const d = JSON.parse(ev.data) as { thread_id?: string; workers?: ActiveStaffWorker[]; gen?: number };
        if (!d?.thread_id) return;
        if (typeof d.gen === "number") {
          if (d.gen <= staffGenRef.current) return;
          staffGenRef.current = d.gen;
        }
        setStaffWorkers((prev) => {
          const tid = d.thread_id!;
          if (!d.workers?.length) {
            if (!(tid in prev)) return prev;
            const next = { ...prev }; delete next[tid]; return next;
          }
          return { ...prev, [tid]: d.workers };
        });
      } catch { /* ignore malformed SSE payload */ }
    });
    es.addEventListener("steering", (ev: MessageEvent) => {
      try {
        const p = JSON.parse(ev.data) as { request_id?: string; state?: "queued" | "applied" | "unconfirmed" };
        if (p?.request_id && p.state) { setSteeringStates((prev) => ({ ...prev, [p.request_id!]: p.state! })); scheduleRefresh(); }
      } catch { /* ignore malformed SSE payload */ }
    });
    es.onerror = () => { setLiveConnected(false); setStreamOffline(true); };
    const onOnline = () => void refreshCore(space);
    window.addEventListener("online", onOnline);
    return () => { if (timer) clearTimeout(timer); window.removeEventListener("online", onOnline); es.close(); setLiveConnected(false); };
  }, [refreshCore, refreshOverviewOnly, space]);

  const hasPendingSend = acceptedSends.length > 0
    || Boolean((overview?.pending_requests || []).some((r) => r.admission_state !== "rejected"))
    || Boolean((overview?.deliveries || []).slice(0, 6).some((d) => d.channel_id === "desk" && (d.delivery_state === "queued" || d.delivery_state === "sending")));

  useEffect(() => {
    if (!hasPendingSend) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const tick = async () => { await refreshOverviewOnly(); if (!cancelled) timer = setTimeout(() => void tick(), 2000); };
    timer = setTimeout(() => void tick(), 2000);
    return () => { cancelled = true; if (timer) clearTimeout(timer); };
  }, [hasPendingSend, refreshOverviewOnly]);

  async function uploadFile(file: File, opts?: { ephemeral?: boolean }): Promise<FileItem | null> {
    setUploading(true);
    try {
      const form = new FormData(); form.append("file", file);
      const endpoint = opts?.ephemeral ? "/api/desk/files?ephemeral=1" : "/api/desk/files";
      const res = await fetch(endpoint, { method: "POST", credentials: "include", body: form });
      const d = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(d.error || "Upload failed");
      const first = Array.isArray(d.files) ? d.files[0] : (d.file || d);
      const uploaded: FileItem = {
        token: first?.token || d.token,
        filename: first?.filename || d.filename || file.name,
        mime_type: first?.mime_type || d.mime_type || file.type || "application/octet-stream",
        size_bytes: first?.size_bytes || d.size_bytes || file.size,
        url: first?.url || d.url,
        ...(opts?.ephemeral ? { ephemeral: true, ephemeral_audio: true } : {}),
      };
      if (!opts?.ephemeral) onNotice(`Uploaded ${uploaded.filename}.`);
      await refreshSpace("files", kagehaReachable);
      return uploaded.token ? uploaded : null;
    } catch (err: any) { onError(err.message); return null; }
    finally { setUploading(false); }
  }

  async function sendDeskMessage(
    e?: React.FormEvent,
    opts?: { textOverride?: string; extraFiles?: FileItem[]; ephemeralAudio?: boolean; contentProvenance?: string },
  ) {
    e?.preventDefault();
    const filesSnap = [...attachedFiles, ...(opts?.extraFiles || [])];
    const baseText = opts?.textOverride !== undefined ? opts.textOverride : draft;
    const text = baseText.trim() || (filesSnap.length ? "(attached file)" : "");
    if (!text || sending) return;
    const prov = opts?.contentProvenance || draftProvenance || (filesSnap.some((f) => f.provenance === "share_target") ? "share_target" : null);
    const sig = `${activeThreadId || ""}::${text}::${filesSnap.map((f) => f.token).join(",")}::${Boolean(opts?.ephemeralAudio)}`;
    if (!draftKeyRef.current || draftKeyRef.current.sig !== sig) draftKeyRef.current = { sig, id: makeClientRequestId("desk") };
    const clientSendId = draftKeyRef.current.id;
    setSending(true);
    try {
      const res = await apiSend<{ request_id?: string }>("/api/desk/send", "POST", {
        text,
        async: true,
        client_send_id: clientSendId,
        ...(activeThreadId ? { thread_id: activeThreadId } : {}),
        ...(opts?.ephemeralAudio ? { ephemeral_audio: true } : {}),
        ...(prov ? { content_provenance: prov } : {}),
        media: filesSnap.map((f) => ({
          token: f.token,
          mime_type: f.mime_type,
          name: f.filename,
          ...(f.provenance ? { provenance: f.provenance } : {}),
          ...(f.ephemeral_audio || opts?.ephemeralAudio ? { ephemeral_audio: true } : {}),
        })),
      });
      draftKeyRef.current = null;
      if (res.request_id) setAcceptedSends((prev) => prev.some((s) => s.requestId === res.request_id) ? prev : [...prev, { requestId: res.request_id!, clientSendId, text, createdAt: Date.now() }]);
      if (draftRef.current.trim() === draft.trim()) { setDraft(""); setDraftProvenance(null); }
      if (attachedRef.current.map((f) => f.token).join(",") === attachedFiles.map((f) => f.token).join(",")) setAttachedFiles([]);
      await refreshOverviewOnly();
    } catch (err: any) {
      if (err instanceof ApiError && err.data?.code) { draftKeyRef.current = null; void refreshCore(); }
      onError(err.message);
    } finally { setSending(false); }
  }

  async function runAction(fn: () => Promise<unknown>, okMsg?: string) {
    try { await fn(); if (okMsg) onNotice(okMsg); await refreshAll(); } catch (err: any) { onError(err.message); }
  }

  async function decideApproval(d: PendingDecision, decision: "approve" | "deny", scope: ApprovalScope = "once"): Promise<ApprovalResult> {
    setDecisionUi((p) => ({ ...p, [d.id]: { busy: decision } }));
    const approvalId = d.decision_id || d.id;
    try {
      const data = await apiSend<{ scope?: string; allowlisted?: boolean }>(`/api/desk/approvals/${encodeURIComponent(approvalId)}`, "POST", {
        decision, scope, ...(d.expected_revision != null ? { expected_revision: d.expected_revision } : {}),
        approval_id: approvalId, session_id: d.kageha_session_id, thread_id: d.thread_id,
      });
      clearDecisionUi(d.id);
      if (decision === "deny") { onNotice("Denied."); await refreshAll(); return { ok: true, allowlisted: false }; }
      const eff = data?.scope;
      if (eff !== "once" && eff !== "session" && eff !== "full") {
        const msg = "Approval receipt missing effective scope — refresh to confirm.";
        onError(msg); await refreshAll(); return { ok: false, error: msg };
      }
      const allowlisted = Boolean(data?.allowlisted);
      onNotice(eff === "full" ? (allowlisted ? "Approved · always." : "Approved · once (standing rule not saved).") : `Approved · ${eff}.`);
      await refreshAll();
      return { ok: true, scope: eff, allowlisted };
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409) {
        const msg = err.message || "Updated elsewhere — refresh to see latest.";
        setDecisionUi((p) => ({ ...p, [d.id]: { conflict: msg } }));
        return { ok: false, conflict: true, error: msg };
      }
      clearDecisionUi(d.id);
      onError(err.message || "Approval failed");
      return { ok: false, error: err.message };
    }
  }

  const normMemoryLine = (s: string) =>
    s.replace(/^[-*•]\s+/, "").replace(/[^\w\s]/g, "").replace(/\s+/g, " ").trim().toLowerCase();

  async function appendGlobalMemoryLine(rawLine: string, opts?: { onUndo?: () => void }): Promise<boolean> {
    const clean = rawLine.replace(/\s+/g, " ").trim().replace(/^[-*•]\s+/, "");
    if (!clean) return false;
    const snippet = clean.length > 220 ? `${clean.slice(0, 217).trimEnd()}…` : clean;
    try {
      const cur = await api<ContinuityMemory>("/api/desk/kageha/continuity/memory");
      const content = typeof cur?.global_memory === "string" ? cur.global_memory : undefined;
      const revision = typeof cur?.global_revision === "string" && cur.global_revision.length > 0 ? cur.global_revision : null;
      if (content === undefined || !revision) { onError("Active memory revision guard is unavailable on this Kageha runtime."); return false; }
      const targetNorm = normMemoryLine(snippet);
      const alreadyExists = content.split(/\r?\n/).some((line) => normMemoryLine(line) === targetNorm);
      if (alreadyExists) {
        onNotice("Already in active memory (memory.md).");
        return true;
      }
      const nextContent = content.trimEnd() ? `${content.trimEnd()}\n- ${snippet}\n` : `- ${snippet}\n`;
      const putRes = await apiSend<ContinuityMemory>("/api/desk/kageha/continuity/memory", "PUT", {
        scope: "global", content: nextContent, expected_revision: revision,
      });
      let nextRev = typeof putRes?.global_revision === "string" && putRes.global_revision.length > 0 ? putRes.global_revision : null;
      if (!nextRev) {
        const after = await api<ContinuityMemory>("/api/desk/kageha/continuity/memory").catch(() => null);
        nextRev = typeof after?.global_revision === "string" && after.global_revision.length > 0 ? after.global_revision : null;
      }
      onNotice(
        "Saved to active memory (memory.md).",
        nextRev
          ? {
              label: "Undo remember",
              onClick: () => {
                void (async () => {
                  try {
                    await apiSend("/api/desk/kageha/continuity/memory", "PUT", {
                      scope: "global", content, expected_revision: nextRev,
                    });
                    opts?.onUndo?.();
                    onNotice("Reverted active memory (memory.md).");
                  } catch (e: any) {
                    onError(e instanceof ApiError && e.status === 409
                      ? "memory.md changed elsewhere — open Memory → Active Memory to review."
                      : (e?.message || "Could not undo memory change."));
                  }
                })();
              },
            }
          : undefined,
      );
      return true;
    } catch (err: any) {
      onError(err instanceof ApiError && err.status === 409
        ? "Active memory changed elsewhere (409 conflict) — please retry or edit in Memory → Active Memory."
        : (err?.message || "Failed to save to active memory."));
      return false;
    }
  }

  async function rememberDeskMessage(m: DeskMessage, onUndo?: () => void): Promise<boolean> {
    return appendGlobalMemoryLine(m.body || "", { onUndo });
  }

  async function cancelOutboxDelivery(outboxId: string): Promise<void> {
    try {
      const res = await apiSend<{ message?: string }>(`/api/desk/outbox/${encodeURIComponent(outboxId)}/cancel`, "POST");
      onNotice(res?.message || "Cancelled before send.");
      await refreshOverviewOnly();
    } catch (err: any) {
      onError(err?.message || "Could not cancel delivery.");
      await refreshOverviewOnly();
    }
  }

  async function thinkHarderOnPrompt(replayMessageId: string, threadId: string, effort: EscalateReasoningEffort): Promise<void> {
    if (!replayMessageId || sending) return;
    const clientSendId = makeClientRequestId("desk-think");
    setSending(true);
    try {
      const res = await apiSend<{ request_id?: string }>("/api/desk/send", "POST", {
        replay_message_id: replayMessageId, async: true, client_send_id: clientSendId, thread_id: threadId, reasoning_effort: effort,
      });
      if (res.request_id) setAcceptedSends((prev) => prev.some((s) => s.requestId === res.request_id) ? prev : [...prev, { requestId: res.request_id!, clientSendId, text: `Re-running (${effort})…`, createdAt: Date.now() }]);
      onNotice(`Re-running with ${effort} reasoning effort.`);
      await refreshOverviewOnly();
    } catch (err: any) { onError(err?.message || `Failed to re-run with ${effort} reasoning effort`); }
    finally { setSending(false); }
  }

  async function runDecisionAction(id: string, busyState: DecisionUiState["busy"], fn: () => Promise<unknown>, okMsg: string, errFallback: string): Promise<boolean> {
    setDecisionUi((p) => ({ ...p, [id]: { ...p[id], busy: busyState } }));
    try { await fn(); clearDecisionUi(id); onNotice(okMsg); await refreshAll(); return true; }
    catch (err: any) { setDecisionUi((p) => ({ ...p, [id]: { ...p[id], busy: undefined } })); onError(err.message || errFallback); return false; }
  }

  const answerQuestion = (d: PendingDecision, answer: string, skip = false) =>
    runDecisionAction(d.id, skip ? "skip" : "reply", () => apiSend("/api/desk/questions", "POST", { question_id: d.decision_id, session_id: d.kageha_session_id, thread_id: d.thread_id, answer: skip ? undefined : answer, skip }), skip ? "Skipped question." : "Answer sent.", "Failed to send answer");

  const resumeBrowserHandoff = (d: PendingDecision) =>
    runDecisionAction(d.id, "resume", () => apiSend(`/api/desk/threads/${encodeURIComponent(d.thread_id)}/control`, "POST", { action: "resume" }), "Resumed task after browser handoff.", "Failed to resume thread");

  async function refreshDecision(decisionId?: string): Promise<boolean> {
    if (decisionId) setDecisionUi((p) => ({ ...p, [decisionId]: { ...p[decisionId], busy: "refresh" } }));
    const ok = await refreshCore("desk");
    if (decisionId) setDecisionUi((p) => { const cur = p[decisionId]; if (!cur) return p; if (ok) { const next = { ...p }; delete next[decisionId]; return next; } return { ...p, [decisionId]: { ...cur, busy: undefined } }; });
    return ok;
  }

  const activeModel: string | null = readiness?.chat.default_model || integrations?.models?.default || null;
  const readyModelCount: number | null = readiness ? readiness.chat.ready_count : null;
  const delegatedVoiceReady = channels?.twilio_voice?.delegated_voice_ready === true;
  const activeSessionId = useMemo(() => {
    const threads = overview?.threads || [];
    return (activeThreadId ? threads.find((t) => t.id === activeThreadId) : threads[0])?.kageha_session_id || null;
  }, [activeThreadId, overview?.threads]);
  const openSettings = (tab: SettingsSubTab) => { setSpace("settings"); setSettingsSubTab(tab); };
  const openConn = (tab: ConnectionsSubTab, drawer?: string) => { setSpace("connections"); setConnSubTab(tab); if (drawer) setConnDrawer(drawer); };

  const commandActions: CommandAction[] = useMemo(() => {
    const items: Array<[string, string, string, React.ReactNode, () => void]> = [
      ["n-desk", "Go to Desk", "Navigate", <MessageSquare size={15} />, () => setSpace("desk")],
      ["n-sched", "Go to Schedule & Routines", "Navigate", <CalendarClock size={15} />, () => setSpace("schedule")],
      ["n-files", "Go to Files & Deliverables", "Navigate", <FolderOpen size={15} />, () => setSpace("files")],
      ["n-conn", "Go to Connections", "Navigate", <Plug size={15} />, () => setSpace("connections")],
      ["n-mem", "Go to Memory & Boundaries", "Navigate", <Brain size={15} />, () => setSpace("memory")],
      ["n-mod", "Configure AI Models & Providers", "Settings", <Cpu size={15} />, () => openSettings("models")],
      ["n-pref", "Quiet Hours & Autonomy Settings", "Settings", <Settings size={15} />, () => openSettings("preferences")],
      ["a-link", "Connect or Verify a Messaging Channel", "Action", <MessageCircle size={15} />, () => openConn("messaging")],
      ["a-gm", "Connect or Manage Gmail", "Action", <Mail size={15} />, () => openConn("apps", "gmail")],
      ...(delegatedVoiceReady ? [["a-vc", "Start a Delegated Voice Call", "Action", <PhoneCall size={15} />, () => openConn("monitoring")] as [string, string, string, React.ReactNode, () => void]] : []),
      ["a-tun", "Manage Public HTTPS Tunnel", "Action", <Globe size={15} />, () => { setSpace("connections"); setConnDrawer("tunnel"); }],
      ["a-sync", "Sync State Now", "Action", <RefreshCw size={15} />, () => void refreshAll()],
      ["t-dark", "Switch to Sumi Dark Theme", "Appearance", <Moon size={15} />, () => setTheme("dark")],
      ["t-light", "Switch to Washi Light Theme", "Appearance", <Sun size={15} />, () => setTheme("light")],
    ];
    return items.map(([id, label, group, icon, run]) => ({ id, label, group, icon, run }));
  }, [delegatedVoiceReady, refreshAll]);

  const unlockVault = () => void runAction(() => apiSend("/api/desk/kageha/provider-setup/unlock", "POST"), "Kageha credential vault unlocked.");

  useEffect(() => {
    const checkRecipeHash = () => {
      const raw = window.location.hash.replace(/^#/, "");
      const m = raw.match(/(?:^|[&?])recipe=([^&]+)/);
      if (!m?.[1]) return;
      setIncomingRecipeHash(decodeURIComponent(m[1]));
      setSpace("schedule");
      window.history.replaceState(null, "", `${window.location.pathname}${window.location.search}#schedule`);
    };
    checkRecipeHash();
    window.addEventListener("hashchange", checkRecipeHash);
    return () => window.removeEventListener("hashchange", checkRecipeHash);
  }, []);

  const quietHoursUntil = useMemo(() => {
    const t = overview?.tenant;
    if (!t || t.quiet_start === t.quiet_end) return null;
    try {
      const hourStr = new Intl.DateTimeFormat("en-US", { timeZone: t.timezone || "UTC", hour: "numeric", hour12: false }).format(new Date());
      const h = Number(hourStr) % 24;
      const inQuiet = t.quiet_start < t.quiet_end ? h >= t.quiet_start && h < t.quiet_end : h >= t.quiet_start || h < t.quiet_end;
      if (!inQuiet) return null;
      const end = t.quiet_end % 24;
      const suffix = end >= 12 ? "PM" : "AM";
      const h12 = end % 12 === 0 ? 12 : end % 12;
      return `${h12}:00 ${suffix}`;
    } catch { return null; }
  }, [overview?.tenant]);

  const yoriStatus = useMemo<"calm" | "working" | "waiting">(() => {
    if ((overview?.pending_decisions?.length || 0) > 0) return "waiting";
    const anyWorking = Boolean(
      overview?.threads?.some((t) => t.state === "working")
      || Object.values(staffWorkers).some((list) => list.some((w) => w.state === "running" || w.state === "working")),
    );
    return anyWorking ? "working" : "calm";
  }, [overview?.pending_decisions?.length, overview?.threads, staffWorkers]);

  return (
    <>
      <AppShell
        space={space} onSelectSpace={setSpace} mode={mode} settingsSubTab={settingsSubTab} liveConnected={liveConnected} syncing={syncing}
        onSync={() => void refreshAll()} theme={theme} onThemeChange={setTheme} onOpenPalette={() => setPaletteOpen(true)}
        onOpenModels={() => openSettings("models")} onOpenDiagnostics={() => openSettings("runtime")}
        activeModel={activeModel} readyModelCount={readyModelCount} pendingCount={overview?.pending_decisions?.length || 0}
        scheduleCount={schedules.length} fileCount={files.length} yoriStatus={yoriStatus} quietHoursUntil={quietHoursUntil}
        streamOffline={streamOffline} kagehaReachable={kagehaReachable}
        vaultLocked={vaultLocked} onUnlockVault={unlockVault}
      >
        {mode === "hub" && security && !security.has_password && !securityNudgeDismissed && (
          <div className="banners">
            <div className="banner" role="status">
              <div className="banner-left">
                <Shield size={16} />
                <span>Secure your Personal Desk — set a password so you can sign in on any browser or device without needing another invite link.</span>
              </div>
              <div className="row" style={{ gap: 6, flexShrink: 0 }}>
                <button
                  type="button"
                  className="btn sm primary"
                  onClick={() => { setSpace("settings"); setSettingsSubTab("preferences"); }}
                >
                  Set Password
                </button>
                <button
                  type="button"
                  className="btn ghost sm icon-only"
                  aria-label="Dismiss security reminder"
                  title="Dismiss"
                  onClick={() => setSecurityNudgeDismissed(true)}
                  style={{ fontSize: 16, lineHeight: 1 }}
                >
                  ×
                </button>
              </div>
            </div>
          </div>
        )}
        {space === "desk" && (
          <DeskView
            overview={overview} readiness={readiness} profile={profile} responsibilities={responsibilities}
            activeModel={activeModel} acceptedSends={acceptedSends} kagehaReachable={kagehaReachable}
            workInbox={workInbox} workInboxStatus={workInboxStatus} livePlans={livePlans} staffWorkers={staffWorkers} steeringStates={steeringStates}
            decisionUi={decisionUi} activeThreadId={activeThreadId} onSelectThread={selectThread}
            messages={mergedMessages} earlierLoadSeq={earlierLoadSeq} hasMoreMessages={hasMoreMessages} loadingEarlier={loadingEarlier}
            onLoadEarlierMessages={loadEarlierMessages} draft={draft} setDraft={setDraft} attachedFiles={attachedFiles}
            onRemoveAttachment={(tok) => setAttachedFiles((p) => p.filter((f) => f.token !== tok))}
            onUploadAndAttach={async (file) => { const up = await uploadFile(file); if (up) setAttachedFiles((p) => (p.some((f) => f.token === up.token) ? p : [...p, up])); }}
            onUploadFile={uploadFile}
            uploading={uploading} sending={sending} onSend={sendDeskMessage}
            onDecideApproval={decideApproval} onAnswerQuestion={answerQuestion} onResumeBrowser={resumeBrowserHandoff}
            onRefreshDesk={refreshDecision} onRememberMessage={rememberDeskMessage} onSaveMemoryNote={appendGlobalMemoryLine}
            onCancelOutbox={cancelOutboxDelivery} onThinkHarder={thinkHarderOnPrompt}
            onControlThread={(tid, action) => runAction(() => apiSend(`/api/desk/threads/${tid}/control`, "POST", { action }))}
            onStopStaffWorker={(tid, w) => runAction(async () => {
              const res = await apiSend<{ status?: string }>(`/api/desk/threads/${tid}/staff/${encodeURIComponent(w.id)}/stop`, "POST", {
                ...(w.revision != null ? { expected_revision: w.revision } : {}),
                ...(w.turn_id ? { expected_turn_id: w.turn_id } : {}),
              });
              const msg = res?.status === "stopped" ? "Staff worker stopped."
                : res?.status === "stopping" ? "Stopping staff worker…"
                : res?.status === "already_finished" ? "Staff worker had already finished."
                : "Stop sent (couldn't confirm termination yet).";
              onNotice(msg);
            })}
            onOpenModels={() => openSettings("models")} onOpenRuntime={() => openSettings("runtime")} onUnlockVault={unlockVault}
            onRetryReadiness={() => void refreshCore("desk")} onOpenUsage={() => openSettings("usage")}
            onGoConnections={(tab) => openConn(tab || "messaging")}
            onOpenPalette={() => setPaletteOpen(true)} onGoSchedule={() => setSpace("schedule")}
          />
        )}
        {space !== "desk" && (
          <Suspense fallback={viewFallback}>
            {space === "schedule" && <MainView label="Schedule and Routines"><ScheduleView timezone={overview?.tenant.timezone} schedules={schedules} monitors={monitors} kagehaReachable={kagehaReachable} readiness={readiness} integrations={integrations} incomingRecipeHash={incomingRecipeHash} onConsumeIncomingRecipe={() => setIncomingRecipeHash(null)} onUpdated={refreshAll} onNotice={onNotice} onError={onError} /></MainView>}
            {space === "files" && <MainView label="Files and Deliverables"><FilesView files={files} uploading={uploading} onUpload={uploadFile} onDelete={(tok) => runAction(() => apiSend(`/api/desk/files/${tok}`, "DELETE"), "File removed.")} onAttachToDesk={(f) => { setAttachedFiles((p) => (p.some((x) => x.token === f.token) ? p : [...p, f])); setSpace("desk"); onNotice(`Attached ${f.filename} to Desk.`); }} /></MainView>}
            {space === "connections" && <MainView label="Connections"><ConnectionsView mode={mode} subTab={connSubTab} onSubTabChange={setConnSubTab} externalDrawer={connDrawer} onClearExternalDrawer={() => setConnDrawer(null)} links={overview?.links || []} preferredLinkId={overview?.preferred_link_id || null} monitors={monitors} channels={channels} integrations={integrations} publicUrl={publicUrl} kagehaReachable={kagehaReachable} onUpdated={refreshAll} onNotice={onNotice} onError={onError} /></MainView>}
            {space === "memory" && <MainView label="Memory and Boundaries"><MemoryView profile={profile} setProfile={setProfile} dirtyProfile={dirtyProfile} grants={grants} suggestions={suggestions} skills={skills} kagehaReachable={kagehaReachable} activeSessionId={activeSessionId} onUpdated={refreshAll} onNotice={onNotice} onError={onError} /></MainView>}
            {space === "settings" && <MainView label="Settings"><SettingsView subTab={settingsSubTab} onSubTabChange={setSettingsSubTab} overview={overview} setOverview={setOverview} readiness={readiness} dirtySettings={dirtySettings} mode={mode} kagehaReachable={kagehaReachable} kagehaMeta={kagehaMeta} integrations={integrations} onUpdated={refreshAll} onGoDesk={() => setSpace("desk")} onNotice={onNotice} onError={onError} /></MainView>}
          </Suspense>
        )}
      </AppShell>
      {paletteOpen && (
        <Suspense fallback={null}>
          <CommandPalette open={paletteOpen} actions={commandActions} onClose={() => setPaletteOpen(false)} onJumpToThread={(tid) => { setSpace("desk"); selectThread(tid); }} />
        </Suspense>
      )}
      <ToastStack items={toasts} onDismiss={(id) => setToasts((p) => p.filter((t) => t.id !== id))} />
    </>
  );
}
