import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Brain, CalendarClock, Cpu, FolderOpen, Globe, Mail, MessageCircle,
  MessageSquare, Moon, PhoneCall, Plug, RefreshCw, Settings, Sun,
} from "lucide-react";
import {
  api, ApiError, apiSend, ContinuityMemory, DeskMessage, FileItem, LivePlan, makeClientRequestId,
  MessageCursor, MessagesPage, NavSpace, Overview, OwnerProfile, PendingDecision, Readiness,
  ShareDraftResponse, ThemeMode, WorkInbox,
} from "./api";
import { AppShell } from "./components/AppShell";
import { AuthScreen } from "./components/AuthScreen";
import { CommandAction, CommandPalette } from "./components/CommandPalette";
import { ApprovalResult, ApprovalScope, DecisionUiState } from "./components/DecisionCard";
import { ToastItem, ToastStack } from "./components/Toast";
import { ConnectionsSubTab, ConnectionsView } from "./views/ConnectionsView";
import { DeskView, EscalateReasoningEffort, WorkInboxStatus } from "./views/DeskView";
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
  const [activeThreadId, setActiveThreadId] = useState<string | null>(null);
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
  const [workInbox, setWorkInbox] = useState<WorkInbox | null>(null);
  const [workInboxStatus, setWorkInboxStatus] = useState<WorkInboxStatus>("loading");
  const [livePlans, setLivePlans] = useState<Record<string, LivePlan>>({});
  const [steeringStates, setSteeringStates] = useState<Record<string, "queued" | "applied" | "unconfirmed">>({});
  const [decisionUi, setDecisionUi] = useState<Record<string, DecisionUiState>>({});

  // Deduplicated message store for the current thread generation (preserves loaded history across head refreshes).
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
  const coreSeq = useRef(0);
  const ovSeq = useRef(0);
  const spaceSeq = useRef(0);
  const threadGenRef = useRef(0);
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

  const mergedMessages = useMemo(
    () => Object.values(messageMap).sort((a, b) => (a.created_at - b.created_at) || a.id.localeCompare(b.id)),
    [messageMap],
  );

  useEffect(() => { document.documentElement.setAttribute("data-theme", theme); localStorage.setItem("yori_theme", theme); }, [theme]);

  const resetForThread = useCallback((nextTid: string | null) => {
    threadGenRef.current += 1;
    setActiveThreadId(nextTid);
    activeThreadRef.current = nextTid;
    hasLoadedOlderRef.current = false;
    setMessageMap({});
    setHasMoreMessages(false);
    setNextBefore(null);
    setLoadingEarlier(false);
  }, []);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") { e.preventDefault(); setPaletteOpen((v) => !v); } };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const overviewUrl = useCallback((tid: string | null) => {
    const params = new URLSearchParams({ limit: "40" });
    if (tid) params.set("thread_id", tid);
    return `/api/desk/overview?${params.toString()}`;
  }, []);

  const applyOverview = useCallback((ov: Overview, gen: number) => {
    if (gen !== threadGenRef.current) return false;
    if (ov.tenant?.id && ov.tenant.id !== tenantId) {
      onTenantChanged(ov.tenant.id);
      return false;
    }
    setOverview((prev) => (dirtySettings.current && prev ? { ...ov, tenant: prev.tenant } : ov));
    if (ov.tenant?.public_url) setPublicUrl(ov.tenant.public_url);

    // Merge head page into deduplicated map so older loaded messages and displaced head messages are preserved.
    const headMsgs = Array.isArray(ov.messages) ? ov.messages : [];
    setMessageMap((prev) => {
      const next = { ...prev };
      for (const m of headMsgs) next[m.id] = m;
      return next;
    });

    if (!hasLoadedOlderRef.current) {
      setHasMoreMessages(Boolean(ov.has_more_messages));
      setNextBefore(ov.next_before || null);
    }

    // Prune lifted decision UI state for decisions that are no longer pending.
    const activeDecIds = new Set((ov.pending_decisions || []).map((d) => d.id));
    setDecisionUi((prev) => {
      let changed = false;
      const next: Record<string, DecisionUiState> = {};
      for (const [id, st] of Object.entries(prev)) {
        if (activeDecIds.has(id)) next[id] = st;
        else changed = true;
      }
      return changed ? next : prev;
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
    const knownReqIds = new Set((ov.pending_requests || []).map((r) => r.id));
    const knownClientIds = new Set((ov.pending_requests || []).map((r) => r.client_send_id).filter(Boolean));
    const settledInMsgs = headMsgs.filter((m) => m.direction === "in" && m.channel_id === "desk");
    const now = Date.now();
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
    const tasks: Array<Promise<void>> = [];
    const fetchAndApply = (path: string, apply: (d: any) => void) =>
      api<any>(path).then((d) => { if (seq === spaceSeq.current) apply(d); }).catch(() => {});

    if (target === "desk") {
      tasks.push(fetchAndApply("/api/desk/channels", (d) => { setChannels(d.channels || {}); if (d.public_url) setPublicUrl(d.public_url); }));
      if (reachable) {
        tasks.push(fetchAndApply("/api/desk/profile", (d) => { if (d.profile && !dirtyProfile.current) setProfile(d.profile); }));
        tasks.push(fetchAndApply("/api/desk/kageha/responsibilities", (d) => setResponsibilities(d.responsibilities || [])));
        tasks.push(
          api<WorkInbox>("/api/desk/kageha/work-inbox")
            .then((d) => {
              if (seq !== spaceSeq.current) return;
              const valid = Boolean(
                d
                && Array.isArray(d.attention)
                && Array.isArray(d.results)
                && Array.isArray(d.surfaces)
                && typeof d.phone_available === "boolean",
              );
              if (valid) {
                setWorkInbox(d);
                setWorkInboxStatus("ok");
              } else {
                setWorkInbox(null);
                setWorkInboxStatus("unsupported");
              }
            })
            .catch((err: any) => {
              if (seq !== spaceSeq.current) return;
              setWorkInbox(null);
              if (err instanceof ApiError && err.status === 404) setWorkInboxStatus("unsupported");
              else setWorkInboxStatus("error");
            }),
        );
      } else {
        setWorkInbox(null);
        setWorkInboxStatus("unavailable");
      }
    } else if (target === "schedule") {
      if (reachable) {
        tasks.push(fetchAndApply("/api/desk/schedules", (d) => setSchedules(Array.isArray(d) ? d : d.jobs || d.schedules || [])));
        tasks.push(fetchAndApply("/api/desk/kageha/monitoring", (d) => setMonitors(d.monitors || [])));
      }
    } else if (target === "files") {
      tasks.push(fetchAndApply("/api/desk/files", (d) => setFiles(d.files || [])));
    } else if (target === "connections") {
      tasks.push(fetchAndApply("/api/desk/channels", (d) => { setChannels(d.channels || {}); if (d.public_url) setPublicUrl(d.public_url); }));
      if (reachable) {
        tasks.push(fetchAndApply("/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); }));
        tasks.push(fetchAndApply("/api/desk/kageha/monitoring", (d) => setMonitors(d.monitors || [])));
      }
    } else if (target === "memory") {
      if (reachable) {
        tasks.push(fetchAndApply("/api/desk/profile", (d) => { if (d.profile && !dirtyProfile.current) setProfile(d.profile); }));
        tasks.push(fetchAndApply("/api/desk/kageha/grants", (d) => setGrants(d.grants || [])));
        tasks.push(fetchAndApply("/api/desk/kageha/grants/suggestions", (d) => setSuggestions(d.suggestions || [])));
        tasks.push(fetchAndApply("/api/desk/kageha/extensions/skills", (d) => setSkills(d.skills || [])));
      }
    } else if (target === "settings") {
      if (reachable) {
        tasks.push(fetchAndApply("/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); }));
        tasks.push(fetchAndApply("/api/desk/kageha/meta", (d) => setKagehaMeta(d || null)));
      }
    }
    await Promise.allSettled(tasks);
  }, []);

  const refreshOverviewOnly = useCallback(async (overrideTid?: string | null) => {
    const seq = ++ovSeq.current;
    const gen = threadGenRef.current;
    const tid = overrideTid !== undefined ? overrideTid : activeThreadRef.current;
    try {
      const ov = await api<Overview>(overviewUrl(tid));
      if (seq !== ovSeq.current || gen !== threadGenRef.current) return false;
      return applyOverview(ov, gen);
    } catch (e: any) {
      if (e instanceof ApiError && e.status === 401) onSessionExpired();
      return false;
    }
  }, [applyOverview, onSessionExpired, overviewUrl]);

  const refreshCore = useCallback(async (alsoLoadSpace?: NavSpace): Promise<boolean> => {
    const seq = ++coreSeq.current;
    const oSeq = ++ovSeq.current;
    const gen = threadGenRef.current;
    setSyncing(true);
    try {
      const ovP = api<Overview>(overviewUrl(activeThreadRef.current)).then((ov) => (oSeq === ovSeq.current && gen === threadGenRef.current ? applyOverview(ov, gen) : true));
      const rdP = api<Readiness>("/api/desk/readiness");
      const [ovOk, rd] = await Promise.all([ovP, rdP]);
      if (seq !== coreSeq.current || !ovOk) return false;
      setReadiness(rd);
      if (alsoLoadSpace) await refreshSpace(alsoLoadSpace, rd.runtime.reachable);
      return true;
    } catch (e: any) {
      if (e instanceof ApiError && e.status === 401) onSessionExpired();
      else onError(e.message || "Failed to sync state");
      return false;
    } finally {
      if (seq === coreSeq.current) setSyncing(false);
    }
  }, [applyOverview, onError, onSessionExpired, overviewUrl, refreshSpace]);

  const refreshAll = useCallback(async () => { await refreshCore(space); }, [refreshCore, space]);

  const consumeShareDraft = useCallback(async () => {
    const searchParams = new URLSearchParams(window.location.search);
    const rawHash = window.location.hash.replace(/^#/, "");
    const qIdx = rawHash.indexOf("?");
    const hashParams = qIdx >= 0
      ? new URLSearchParams(rawHash.slice(qIdx + 1))
      : rawHash.startsWith("share_draft=")
        ? new URLSearchParams(rawHash)
        : null;

    const draftId = (searchParams.get("share_draft") || hashParams?.get("share_draft") || "").trim();
    if (!draftId) return;

    const clearShareDraftParam = () => {
      const sp = new URLSearchParams(window.location.search);
      const curRawHash = window.location.hash.replace(/^#/, "");
      const curQIdx = curRawHash.indexOf("?");
      const curHashPath = curQIdx >= 0 ? curRawHash.slice(0, curQIdx) : curRawHash;
      const curHashParams = curQIdx >= 0
        ? new URLSearchParams(curRawHash.slice(curQIdx + 1))
        : curRawHash.startsWith("share_draft=")
          ? new URLSearchParams(curRawHash)
          : null;

      let changed = false;
      if (sp.get("share_draft") === draftId) {
        sp.delete("share_draft");
        changed = true;
      }
      if (curHashParams && curHashParams.get("share_draft") === draftId) {
        curHashParams.delete("share_draft");
        changed = true;
      }
      if (!changed) return;

      const nextSearch = sp.toString();
      const nextHashQuery = curHashParams ? curHashParams.toString() : "";
      const normalizedHashPath = curRawHash.startsWith("share_draft=") ? "desk" : (curHashPath || "desk");
      const nextHash = `#${normalizedHashPath}${nextHashQuery ? `?${nextHashQuery}` : ""}`;
      window.history.replaceState(null, "", `${window.location.pathname}${nextSearch ? `?${nextSearch}` : ""}${nextHash}`);
    };

    if (consumedShareDraftsRef.current.has(draftId)) {
      clearShareDraftParam();
      return;
    }
    if (inFlightShareDraftsRef.current.has(draftId)) return;
    inFlightShareDraftsRef.current.add(draftId);
    setSpace("desk");

    try {
      const data = await api<ShareDraftResponse>(`/api/desk/share-draft/${encodeURIComponent(draftId)}`);
      const sharedText = typeof data?.text === "string" ? data.text.trim() : "";
      const sharedFiles: FileItem[] = Array.isArray(data?.files)
        ? data.files
            .filter((f) => Boolean(f && f.token))
            .map((f) => ({
              token: f.token,
              filename: f.filename || f.name || "shared-file",
              mime_type: f.mime_type || "application/octet-stream",
              size_bytes: typeof f.size_bytes === "number" ? f.size_bytes : 0,
              url: f.url || f.desk_url,
            }))
        : [];
      if (sharedText) {
        setDraft((prev) => (prev.trim() ? `${prev.trimEnd()}\n\n${sharedText}` : sharedText));
      }
      if (sharedFiles.length > 0) {
        setAttachedFiles((prev) => {
          const seen = new Set(prev.map((x) => x.token));
          const merged = [...prev];
          for (const f of sharedFiles) {
            if (!seen.has(f.token)) {
              seen.add(f.token);
              merged.push(f);
            }
          }
          return merged;
        });
      }
      consumedShareDraftsRef.current.add(draftId);
      clearShareDraftParam();
      onNotice("Shared draft loaded — review and send when ready.");
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 404) {
        consumedShareDraftsRef.current.add(draftId);
        clearShareDraftParam();
      }
      onError(err?.message || "Shared draft expired or could not be loaded.");
    } finally {
      inFlightShareDraftsRef.current.delete(draftId);
    }
  }, [onError, onNotice]);

  useEffect(() => {
    const applyHash = (fromEvent: boolean) => {
      void consumeShareDraft();
      const rawFull = window.location.hash.replace(/^#/, "").trim();
      const qIdx = rawFull.indexOf("?");
      const raw = (qIdx >= 0 ? rawFull.slice(0, qIdx) : rawFull).trim();
      if (!raw || raw.includes("=")) return;
      const [head, sub, third] = raw.split("/").filter(Boolean);
      if (head === "desk") {
        setSpace("desk");
        const nextTid = sub === "t" && third ? decodeURIComponent(third) : null;
        if (nextTid !== activeThreadRef.current) {
          resetForThread(nextTid);
          if (fromEvent) void refreshOverviewOnly(nextTid);
        }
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
  useEffect(() => {
    if (readiness) void refreshSpace(space, readiness.runtime.reachable);
  }, [space, readiness?.runtime.reachable, refreshSpace]);

  const selectThread = useCallback((tid: string | null) => {
    resetForThread(tid);
    const targetHash = tid ? `#desk/t/${encodeURIComponent(tid)}` : "#desk";
    if (window.location.hash !== targetHash) {
      window.history.replaceState(null, "", `${window.location.pathname}${targetHash}`);
    }
    void refreshOverviewOnly(tid);
  }, [refreshOverviewOnly, resetForThread]);

  const loadEarlierMessages = useCallback(async () => {
    if (!nextBefore || loadingEarlier) return;
    const gen = threadGenRef.current;
    const tid = activeThreadRef.current;
    setLoadingEarlier(true);
    try {
      const params = new URLSearchParams({
        limit: "40",
        before_ts: String(nextBefore.created_at),
        before_id: nextBefore.id,
      });
      if (tid) params.set("thread_id", tid);
      const page = await api<MessagesPage>(`/api/desk/messages?${params.toString()}`);
      if (gen !== threadGenRef.current) return;
      const batch = Array.isArray(page.messages) ? page.messages : [];
      hasLoadedOlderRef.current = true;
      setMessageMap((prev) => {
        const next = { ...prev };
        for (const m of batch) {
          if (!next[m.id]) next[m.id] = m;
        }
        return next;
      });
      setEarlierLoadSeq((s) => s + 1);
      setHasMoreMessages(Boolean(page.has_more));
      setNextBefore(page.next_before || null);
    } catch (err: any) {
      if (gen === threadGenRef.current) onError(err.message || "Failed to load earlier messages");
    } finally {
      if (gen === threadGenRef.current) setLoadingEarlier(false);
    }
  }, [loadingEarlier, nextBefore, onError]);

  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | null = null;
    const scheduleRefresh = () => {
      if (timer) return;
      timer = setTimeout(() => { timer = null; void refreshOverviewOnly(); }, 180);
    };
    const es = new EventSource("/api/desk/stream", { withCredentials: true });
    es.addEventListener("ready", () => { setLiveConnected(true); setStreamOffline(false); void refreshCore(space); });
    es.addEventListener("inbound", scheduleRefresh);
    es.addEventListener("update", scheduleRefresh);
    es.addEventListener("task_plan", (ev: MessageEvent) => {
      try {
        const payload = JSON.parse(ev.data) as LivePlan;
        if (!payload?.thread_id) return;
        setLivePlans((prev) => {
          const next = { ...prev };
          if (payload.cleared) {
            delete next[payload.thread_id];
            return next;
          }
          const cur = prev[payload.thread_id];
          if (!cur || cur.turn_id !== payload.turn_id || (payload.revision ?? 0) >= (cur.revision ?? 0)) {
            next[payload.thread_id] = payload;
          }
          return next;
        });
      } catch { /* ignore malformed SSE payload */ }
    });
    es.addEventListener("steering", (ev: MessageEvent) => {
      try {
        const payload = JSON.parse(ev.data) as { thread_id?: string; request_id?: string; state?: "queued" | "applied" | "unconfirmed" };
        if (payload?.request_id && payload.state) {
          setSteeringStates((prev) => ({ ...prev, [payload.request_id!]: payload.state! }));
          scheduleRefresh();
        }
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
    const sig = `${activeThreadId || ""}::${text}::${filesSnap.map((f) => f.token).join(",")}`;
    if (!draftKeyRef.current || draftKeyRef.current.sig !== sig) {
      draftKeyRef.current = { sig, id: `desk-${Date.now()}-${Math.random().toString(36).slice(2, 8)}` };
    }
    const clientSendId = draftKeyRef.current.id;
    setSending(true);
    try {
      const res = await apiSend<{ ok?: boolean; request_id?: string }>("/api/desk/send", "POST", {
        text, async: true, client_send_id: clientSendId,
        ...(activeThreadId ? { thread_id: activeThreadId } : {}),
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

  async function decideApproval(d: PendingDecision, decision: "approve" | "deny", scope: ApprovalScope = "once"): Promise<ApprovalResult> {
    setDecisionUi((p) => ({ ...p, [d.id]: { busy: decision } }));
    const approvalId = d.decision_id || d.id;
    try {
      const data = await apiSend<{ ok?: boolean; scope?: string; allowlisted?: boolean }>(
        `/api/desk/approvals/${encodeURIComponent(approvalId)}`,
        "POST",
        {
          decision,
          scope,
          ...(d.expected_revision != null ? { expected_revision: d.expected_revision } : {}),
          approval_id: approvalId,
          session_id: d.kageha_session_id,
          thread_id: d.thread_id,
        },
      );
      if (decision === "deny") {
        setDecisionUi((p) => { const next = { ...p }; delete next[d.id]; return next; });
        onNotice("Denied.");
        await refreshAll();
        return { ok: true, allowlisted: false };
      }
      const eff = data?.scope;
      if (eff !== "once" && eff !== "session" && eff !== "full") {
        const msg = "Approval receipt missing effective scope — refresh to confirm.";
        setDecisionUi((p) => { const next = { ...p }; delete next[d.id]; return next; });
        onError(msg);
        await refreshAll();
        return { ok: false, error: msg };
      }
      const allowlisted = Boolean(data?.allowlisted);
      const notice = eff === "full"
        ? (allowlisted ? "Approved · always." : "Approved · once (standing rule not saved).")
        : `Approved · ${eff}.`;
      setDecisionUi((p) => { const next = { ...p }; delete next[d.id]; return next; });
      onNotice(notice);
      await refreshAll();
      return { ok: true, scope: eff, allowlisted };
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409) {
        const msg = err.message || "Updated elsewhere — refresh to see latest.";
        setDecisionUi((p) => ({ ...p, [d.id]: { conflict: msg } }));
        return { ok: false, conflict: true, error: msg };
      }
      setDecisionUi((p) => { const next = { ...p }; delete next[d.id]; return next; });
      onError(err.message || "Approval failed");
      return { ok: false, error: err.message };
    }
  }

  async function rememberDeskMessage(m: DeskMessage): Promise<boolean> {
    const raw = (m.body || "").replace(/\s+/g, " ").trim().replace(/^[-*•]\s+/, "");
    if (!raw) return false;
    const snippet = raw.length > 220 ? `${raw.slice(0, 217).trimEnd()}…` : raw;
    try {
      const cur = await api<ContinuityMemory>("/api/desk/kageha/continuity/memory");
      const content = typeof cur?.global_memory === "string" ? cur.global_memory : undefined;
      const revision = typeof cur?.global_revision === "string" && cur.global_revision.length > 0 ? cur.global_revision : null;
      if (content === undefined || !revision) {
        onError("Active memory revision guard is unavailable on this Kageha runtime.");
        return false;
      }
      const nextContent = content.trimEnd() ? `${content.trimEnd()}\n- ${snippet}\n` : `- ${snippet}\n`;
      await apiSend("/api/desk/kageha/continuity/memory", "PUT", {
        scope: "global",
        content: nextContent,
        expected_revision: revision,
      });
      onNotice("Saved to active memory (memory.md).");
      return true;
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409) {
        onError("Active memory changed elsewhere (409 conflict) — please retry or edit in Memory → Active Memory.");
      } else {
        onError(err?.message || "Failed to save to active memory.");
      }
      return false;
    }
  }

  async function thinkHarderOnPrompt(replayMessageId: string, threadId: string, effort: EscalateReasoningEffort): Promise<void> {
    if (!replayMessageId || sending) return;
    const clientSendId = makeClientRequestId("desk-think");
    setSending(true);
    try {
      const res = await apiSend<{ ok?: boolean; request_id?: string }>("/api/desk/send", "POST", {
        replay_message_id: replayMessageId,
        async: true,
        client_send_id: clientSendId,
        thread_id: threadId,
        reasoning_effort: effort,
      });
      if (res.request_id) {
        setAcceptedSends((prev) => prev.some((s) => s.requestId === res.request_id) ? prev : [...prev, { requestId: res.request_id!, clientSendId, text: `Re-running (${effort})…`, createdAt: Date.now() }]);
      }
      onNotice(`Re-running with ${effort} reasoning effort.`);
      await refreshOverviewOnly();
    } catch (err: any) {
      onError(err?.message || `Failed to re-run with ${effort} reasoning effort`);
    } finally {
      setSending(false);
    }
  }

  async function answerQuestion(d: PendingDecision, answer: string, skip = false): Promise<boolean> {
    setDecisionUi((p) => ({ ...p, [d.id]: { ...p[d.id], busy: skip ? "skip" : "reply" } }));
    try {
      await apiSend("/api/desk/questions", "POST", {
        question_id: d.decision_id,
        session_id: d.kageha_session_id,
        thread_id: d.thread_id,
        answer: skip ? undefined : answer,
        skip,
      });
      setDecisionUi((p) => { const next = { ...p }; delete next[d.id]; return next; });
      onNotice(skip ? "Skipped question." : "Answer sent.");
      await refreshAll();
      return true;
    } catch (err: any) {
      setDecisionUi((p) => ({ ...p, [d.id]: { ...p[d.id], busy: undefined } }));
      onError(err.message || "Failed to send answer");
      return false;
    }
  }

  async function resumeBrowserHandoff(d: PendingDecision): Promise<boolean> {
    setDecisionUi((p) => ({ ...p, [d.id]: { ...p[d.id], busy: "resume" } }));
    try {
      await apiSend(`/api/desk/threads/${encodeURIComponent(d.thread_id)}/control`, "POST", { action: "resume" });
      setDecisionUi((p) => { const next = { ...p }; delete next[d.id]; return next; });
      onNotice("Resumed task after browser handoff.");
      await refreshAll();
      return true;
    } catch (err: any) {
      setDecisionUi((p) => ({ ...p, [d.id]: { ...p[d.id], busy: undefined } }));
      onError(err.message || "Failed to resume thread");
      return false;
    }
  }

  async function refreshDecision(decisionId?: string): Promise<boolean> {
    if (decisionId) {
      setDecisionUi((p) => ({ ...p, [decisionId]: { ...p[decisionId], busy: "refresh" } }));
    }
    const ok = await refreshCore("desk");
    if (decisionId) {
      setDecisionUi((p) => {
        const cur = p[decisionId];
        if (!cur) return p;
        if (ok) {
          const next = { ...p };
          delete next[decisionId];
          return next;
        }
        return { ...p, [decisionId]: { ...cur, busy: undefined } };
      });
    }
    return ok;
  }

  const activeModel: string | null = readiness?.chat.default_model || integrations?.models?.default || null;
  const readyModelCount: number | null = readiness ? readiness.chat.ready_count : null;
  const delegatedVoiceReady = channels?.twilio_voice?.delegated_voice_ready === true;
  const activeSessionId = useMemo(() => {
    const threads = overview?.threads || [];
    const current = activeThreadId ? threads.find((t) => t.id === activeThreadId) : threads[0];
    return current?.kageha_session_id || null;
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
    ];
    if (delegatedVoiceReady) {
      items.push(["a-vc", "Start a Delegated Voice Call", "Action", <PhoneCall size={15} />, () => openConn("monitoring")]);
    }
    items.push(
      ["a-tun", "Manage Public HTTPS Tunnel", "Action", <Globe size={15} />, () => { setSpace("connections"); setConnDrawer("tunnel"); }],
      ["a-sync", "Sync State Now", "Action", <RefreshCw size={15} />, () => void refreshAll()],
      ["t-dark", "Switch to Sumi Dark Theme", "Appearance", <Moon size={15} />, () => setTheme("dark")],
      ["t-light", "Switch to Washi Light Theme", "Appearance", <Sun size={15} />, () => setTheme("light")],
    );
    return items.map(([id, label, group, icon, run]) => ({ id, label, group, icon, run }));
  }, [delegatedVoiceReady, refreshAll]);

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
            overview={overview} readiness={readiness} profile={profile} responsibilities={responsibilities}
            activeModel={activeModel} acceptedSends={acceptedSends} kagehaReachable={kagehaReachable}
            workInbox={workInbox} workInboxStatus={workInboxStatus} livePlans={livePlans} steeringStates={steeringStates}
            decisionUi={decisionUi}
            activeThreadId={activeThreadId} onSelectThread={selectThread}
            messages={mergedMessages} earlierLoadSeq={earlierLoadSeq} hasMoreMessages={hasMoreMessages} loadingEarlier={loadingEarlier}
            onLoadEarlierMessages={loadEarlierMessages}
            draft={draft} setDraft={setDraft} attachedFiles={attachedFiles}
            onRemoveAttachment={(tok) => setAttachedFiles((p) => p.filter((f) => f.token !== tok))}
            onUploadAndAttach={async (file) => { const up = await uploadFile(file); if (up) setAttachedFiles((p) => (p.some((f) => f.token === up.token) ? p : [...p, up])); }}
            uploading={uploading} sending={sending} onSend={sendDeskMessage}
            onDecideApproval={decideApproval} onAnswerQuestion={answerQuestion} onResumeBrowser={resumeBrowserHandoff}
            onRefreshDesk={refreshDecision}
            onRememberMessage={rememberDeskMessage}
            onThinkHarder={thinkHarderOnPrompt}
            onControlThread={(tid, action) => runAction(() => apiSend(`/api/desk/threads/${tid}/control`, "POST", { action }))}
            onOpenModels={() => openSettings("models")} onOpenRuntime={() => openSettings("runtime")}
            onUnlockVault={() => void runAction(() => apiSend("/api/desk/kageha/provider-setup/unlock", "POST"), "Kageha credential vault unlocked.")}
            onRetryReadiness={() => void refreshCore("desk")}
            onOpenUsage={() => openSettings("usage")} onGoConnections={(tab) => openConn(tab || "messaging")}
          />
        )}
        {space === "schedule" && (
          <main style={{ display: "contents" }} aria-label="Schedule and Routines">
            <ScheduleView
              timezone={overview?.tenant.timezone}
              schedules={schedules}
              monitors={monitors}
              kagehaReachable={kagehaReachable}
              onUpdated={refreshAll}
              onNotice={onNotice}
              onError={onError}
            />
          </main>
        )}
        {space === "files" && (
          <main style={{ display: "contents" }} aria-label="Files and Deliverables">
            <FilesView
              files={files} uploading={uploading} onUpload={uploadFile}
              onDelete={(tok) => runAction(() => apiSend(`/api/desk/files/${tok}`, "DELETE"), "File removed.")}
              onAttachToDesk={(f) => { setAttachedFiles((p) => (p.some((x) => x.token === f.token) ? p : [...p, f])); setSpace("desk"); onNotice(`Attached ${f.filename} to Desk.`); }}
            />
          </main>
        )}
        {space === "connections" && (
          <main style={{ display: "contents" }} aria-label="Connections">
            <ConnectionsView
              mode={mode} subTab={connSubTab} onSubTabChange={setConnSubTab} externalDrawer={connDrawer}
              onClearExternalDrawer={() => setConnDrawer(null)} links={overview?.links || []}
              preferredLinkId={overview?.preferred_link_id || null} monitors={monitors} channels={channels}
              integrations={integrations} publicUrl={publicUrl} kagehaReachable={kagehaReachable}
              onUpdated={refreshAll} onNotice={onNotice} onError={onError}
            />
          </main>
        )}
        {space === "memory" && (
          <main style={{ display: "contents" }} aria-label="Memory and Boundaries">
            <MemoryView
              profile={profile} setProfile={setProfile} dirtyProfile={dirtyProfile} grants={grants}
              suggestions={suggestions} skills={skills} kagehaReachable={kagehaReachable}
              activeSessionId={activeSessionId}
              onUpdated={refreshAll} onNotice={onNotice} onError={onError}
            />
          </main>
        )}
        {space === "settings" && (
          <main style={{ display: "contents" }} aria-label="Settings">
            <SettingsView
              subTab={settingsSubTab} onSubTabChange={setSettingsSubTab} overview={overview} setOverview={setOverview}
              readiness={readiness} dirtySettings={dirtySettings} mode={mode} kagehaReachable={kagehaReachable}
              kagehaMeta={kagehaMeta} integrations={integrations} onUpdated={refreshAll} onGoDesk={() => setSpace("desk")}
              onNotice={onNotice} onError={onError}
            />
          </main>
        )}
      </AppShell>
      <CommandPalette open={paletteOpen} actions={commandActions} onClose={() => setPaletteOpen(false)} />
      <ToastStack items={toasts} onDismiss={(id) => setToasts((p) => p.filter((t) => t.id !== id))} />
    </>
  );
}
