import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import {
  Activity, AlertTriangle, ArrowUp, BookmarkPlus, CalendarClock, Check, Clock,
  Command, CornerDownLeft, Cpu, Eye, FileText, Flame, Image, Lock, Mail, Mic, NotebookPen,
  PanelRight, Paperclip, Pause, Play, Plug, RefreshCw, Server, Sparkles, Square, X,
} from "lucide-react";
import {
  ActiveStaffWorker, channelLabel, DeskMessage, FileItem, formatRelativeTime, formatTokens, formatUsd,
  friendlyDeliveryStatus, LivePlan, Overview, OwnerProfile, PendingDecision,
  PendingRequest, Readiness, toMs, WorkInbox, WorkInboxItem,
} from "../api";
import { ApprovalResult, ApprovalScope, DecisionCard, DecisionOutcome, DecisionOutcomeStrip, DecisionUiState } from "../components/DecisionCard";
import { Drawer, FilePreviewDrawer, isPreviewableDoc, Lightbox, PreviewFileTarget } from "../components/Drawer";
import { LivePlanCard } from "../components/LivePlanCard";
import { MarkdownText } from "../components/MarkdownText";
import { MorningBriefDeck } from "../components/MorningBriefDeck";
import { YoriMark } from "../components/YoriMark";

export type WorkInboxStatus = "loading" | "ok" | "unsupported" | "error" | "unavailable";
export type EscalateReasoningEffort = "high" | "xhigh";
type InspectorTab = "needs" | "active" | "upcoming" | "done";

interface Props {
  overview: Overview | null; readiness: Readiness | null; profile: OwnerProfile; responsibilities: any[];
  activeModel: string | null; kagehaReachable: boolean; workInbox: WorkInbox | null; workInboxStatus: WorkInboxStatus;
  livePlans: Record<string, LivePlan>; staffWorkers?: Record<string, ActiveStaffWorker[]>; steeringStates: Record<string, "queued" | "applied" | "unconfirmed">;
  decisionUi: Record<string, DecisionUiState>; activeThreadId: string | null; onSelectThread: (threadId: string | null) => void;
  messages: DeskMessage[]; earlierLoadSeq: number; hasMoreMessages: boolean; loadingEarlier: boolean; onLoadEarlierMessages: () => Promise<void>;
  acceptedSends?: Array<{ requestId: string; clientSendId: string; text: string; createdAt: number }>;
  draft: string; setDraft: (v: string) => void; attachedFiles: FileItem[];
  onRemoveAttachment: (token: string) => void; onUploadAndAttach: (file: File) => Promise<void>;
  onUploadFile: (file: File, opts?: { ephemeral?: boolean }) => Promise<FileItem | null>;
  uploading: boolean; sending: boolean;
  onSend: (e?: React.FormEvent, opts?: { textOverride?: string; extraFiles?: FileItem[]; ephemeralAudio?: boolean; contentProvenance?: string }) => Promise<void>;
  onDecideApproval: (d: PendingDecision, decision: "approve" | "deny", scope: ApprovalScope) => Promise<ApprovalResult>;
  onAnswerQuestion: (d: PendingDecision, answer: string, skip?: boolean) => Promise<boolean>;
  onResumeBrowser: (d: PendingDecision) => Promise<boolean>; onRefreshDesk: (decisionId?: string) => Promise<boolean>;
  onRememberMessage: (m: DeskMessage, onUndo?: () => void) => Promise<boolean>;
  onSaveMemoryNote: (line: string) => Promise<boolean>;
  onCancelOutbox: (outboxId: string) => Promise<void>;
  onThinkHarder: (replayMessageId: string, threadId: string, effort: EscalateReasoningEffort) => Promise<void>;
  onControlThread: (threadId: string, action: "pause" | "resume" | "stop") => Promise<void>;
  onStopStaffWorker?: (threadId: string, worker: ActiveStaffWorker) => Promise<void>;
  onOpenModels: () => void; onOpenRuntime: () => void; onUnlockVault: () => void; onRetryReadiness: () => void;
  onOpenUsage: () => void; onGoConnections: (tab?: "messaging" | "apps") => void;
  onOpenPalette: () => void; onGoSchedule: () => void;
}

const STARTERS = ["Help me plan my week", "Turn these notes into a checklist", "Pressure-test a decision with staff", "Help me draft a message"];
const INACTIVE_RESP = new Set(["paused", "done", "cancelled", "completed"]);
const RECONNECT_RES = [
  /\b(authorization_required|reconnect_required|reconnect required|needs?\s+reconnect(?:ion)?|please\s+reconnect)\b/i,
  /\b(integration|connector|account|gmail|calendar|google\s+calendar|google\s+drive|github|mcp)\b[^\n]{0,48}\b(disconnected|not\s+connected|expired|revoked|unauthorized|re-?authenticate|re-?authorize|reconnect)\b/i,
  /\b(disconnected|not\s+connected)\b[^\n]{0,36}\b(integration|connector|account|gmail|calendar|drive|github|mcp)\b/i,
  /\boauth\b[^\n]{0,36}\b(expired|pending|required|reconnect)\b/i,
];

const briefDismissKey = (tenantId: string | undefined, dateLocal: string) => `yori_brief_dismissed:${tenantId || "default"}:${dateLocal}`;
const needsReconnect = (body: string) => Boolean(body) && RECONNECT_RES.some((re) => re.test(body));
const stopTracks = (s: MediaStream | null) => s?.getTracks().forEach((t) => { try { t.stop(); } catch { /* ignore */ } });
const fmtElapsed = (sec: number) => { const n = Math.max(0, Math.floor(sec)); return `${Math.floor(n / 60)}:${String(n % 60).padStart(2, "0")}`; };
const fmtShortDate = (raw?: number | string | null) => {
  if (raw == null) return null;
  const ms = typeof raw === "number" ? toMs(raw) : Date.parse(raw);
  return Number.isNaN(ms) ? String(raw) : new Date(ms).toLocaleString([], { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
};
const greetingForNow = (name?: string) => {
  const hr = new Date().getHours(), s = hr < 12 ? "Good morning" : hr < 17 ? "Good afternoon" : "Good evening";
  const first = (name || "").trim().split(/\s+/)[0];
  return first ? `${s}, ${first}` : s;
};
const dayBucket = (ts: number) => {
  const [d, now, yest] = [new Date(toMs(ts)), new Date(), new Date()];
  yest.setDate(now.getDate() - 1);
  return d.toDateString() === now.toDateString() ? "Today" : d.toDateString() === yest.toDateString() ? "Yesterday" : d.toLocaleDateString([], { weekday: "short", month: "short", day: "numeric" });
};
const proofMeta = (state: string, channel?: string | null): { label: string; tone: "ok" | "warn" | "danger" } => {
  const ch = channel && channel !== "desk" && channel !== "web" ? channelLabel(channel) : null;
  if (state === "delivered") return { label: ch ? `✓ Sent via ${ch}` : "✓ Delivered", tone: "ok" };
  if (state === "accepted" || state === "sent") return { label: ch ? `✓ Sent via ${ch}` : "✓ Sent", tone: "ok" };
  if (state === "held") return { label: "⏱ Held", tone: "warn" };
  if (state === "queued" || state === "sending") return { label: "⏱ Sending", tone: "warn" };
  if (state === "unconfirmed") return { label: "⚠ Unconfirmed", tone: "warn" };
  return { label: `⚠ ${state || "Failed"}`, tone: "danger" };
};
const steeringTag = (state?: "queued" | "applied" | "unconfirmed" | null) => !state ? null
  : state === "applied" ? <span className="steer-tag applied">Steered · applied</span>
    : state === "unconfirmed" ? <span className="steer-tag warn">⚠ Steer unconfirmed</span>
      : <span className="steer-tag">Steered · queued</span>;
const pickVoiceMime = () => {
  if (typeof MediaRecorder !== "undefined" && typeof MediaRecorder.isTypeSupported === "function") {
    for (const [m, ext] of [["audio/ogg;codecs=opus", "ogg"], ["audio/webm;codecs=opus", "webm"], ["audio/webm", "webm"]] as const) {
      if (MediaRecorder.isTypeSupported(m)) return { mimeType: m, ext };
    }
  }
  return { mimeType: "", ext: "webm" };
};

function InboxRow({ title, badge, badgeTone = "", meta, sub }: { title: string; badge?: string; badgeTone?: string; meta?: React.ReactNode; sub?: string }) {
  return (
    <div className="list-item">
      <div className="between"><strong style={{ fontSize: 13 }}>{title}</strong>{badge && <span className={`pill ${badgeTone}`}>{badge}</span>}</div>
      {meta && <div className="subtle tabular" style={{ marginTop: 3 }}>{meta}</div>}
      {sub && <div className="subtle" style={{ marginTop: 2 }}>{sub}</div>}
    </div>
  );
}

export function DeskView({
  overview, readiness, profile, responsibilities, activeModel, kagehaReachable,
  workInbox, workInboxStatus, livePlans, staffWorkers = {}, steeringStates, decisionUi,
  activeThreadId, onSelectThread, messages, earlierLoadSeq, hasMoreMessages, loadingEarlier, onLoadEarlierMessages,
  acceptedSends = [], draft, setDraft, attachedFiles, onRemoveAttachment, onUploadAndAttach, onUploadFile, uploading, sending, onSend,
  onDecideApproval, onAnswerQuestion, onResumeBrowser, onRefreshDesk, onRememberMessage, onSaveMemoryNote, onCancelOutbox, onThinkHarder,
  onControlThread, onStopStaffWorker, onOpenModels, onOpenRuntime, onUnlockVault, onRetryReadiness, onOpenUsage, onGoConnections, onOpenPalette, onGoSchedule,
}: Props) {
  const [inspectorTab, setInspectorTab] = useState<InspectorTab>("needs");
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [dragOver, setDragOver] = useState(false);
  const [lightbox, setLightbox] = useState<{ src: string; name: string } | null>(null);
  const [docPreview, setDocPreview] = useState<PreviewFileTarget | null>(null);
  const [expandedReceipt, setExpandedReceipt] = useState<string | null>(null);
  const [expandedMsgProof, setExpandedMsgProof] = useState<string | null>(null);
  const [settledOutcomes, setSettledOutcomes] = useState<DecisionOutcome[]>([]);
  const [dismissedBriefKeys, setDismissedBriefKeys] = useState<Record<string, boolean>>({});
  const [rememberingId, setRememberingId] = useState<string | null>(null);
  const [rememberedIds, setRememberedIds] = useState<Record<string, boolean>>({});
  const [thinkingMsgId, setThinkingMsgId] = useState<string | null>(null);
  const [meetingMode, setMeetingMode] = useState(false);
  const [meetingFinishing, setMeetingFinishing] = useState(false);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const meetingStopResolveRef = useRef<((file: File | null) => void) | null>(null);

  const canRecordVoice = typeof window !== "undefined" && typeof MediaRecorder !== "undefined" && Boolean(navigator.mediaDevices?.getUserMedia);
  const [voiceState, setVoiceState] = useState<"idle" | "recording" | "preview">("idle");
  const [recordingPhase, setRecordingPhase] = useState<"idle" | "acquiring" | "recording">("idle");
  const [voiceElapsedSec, setVoiceElapsedSec] = useState(0);
  const [voicePreview, setVoicePreview] = useState<{ url: string; file: File; durationSec: number } | null>(null);
  const [voiceError, setVoiceError] = useState<string | null>(null);
  const mountedRef = useRef(true);
  const recordGenRef = useRef(0);
  const recordingPhaseRef = useRef<"idle" | "acquiring" | "recording">("idle");
  const vRef = useRef<{ rec: MediaRecorder | null; stream: MediaStream | null; chunks: Blob[]; cancelled: boolean; timer: number | null; elapsed: number; url: string | null }>(
    { rec: null, stream: null, chunks: [], cancelled: false, timer: null, elapsed: 0, url: null },
  );

  const streamRef = useRef<HTMLDivElement>(null), bottomRef = useRef<HTMLDivElement>(null), textareaRef = useRef<HTMLTextAreaElement>(null);
  const scrollAnchorRef = useRef<{ scrollHeight: number; scrollTop: number } | null>(null), prevNewestKeyRef = useRef("");

  const pendingRequests: PendingRequest[] = overview?.pending_requests || [];
  const pendingDecisions: PendingDecision[] = overview?.pending_decisions || [];
  const deliveries = overview?.deliveries || [], threads = overview?.threads || [];
  const activeLinks = (overview?.links || []).filter((l) => l.status === "active");
  const activePending = useMemo(() => pendingRequests.filter((r) => r.admission_state !== "rejected"), [pendingRequests]);
  const failedRequests = useMemo(() => pendingRequests.filter((r) => r.admission_state === "rejected"), [pendingRequests]);
  const visiblePending = useMemo(() => {
    const msgIds = new Set(messages.map((m) => m.id));
    const reqIds = new Set(pendingRequests.map((r) => r.id));
    const clientIds = new Set(pendingRequests.map((r) => r.client_send_id).filter(Boolean));
    return [
      ...activePending.filter((r) => !r.local_message_id || !msgIds.has(r.local_message_id)),
      ...acceptedSends.filter((s) => !reqIds.has(s.requestId) && !clientIds.has(s.clientSendId)).map((s) => ({
        id: s.requestId, client_request_id: s.requestId, client_send_id: s.clientSendId, local_message_id: null,
        text: s.text, admission_state: "received", result_status: null, error_detail: null, created_at: s.createdAt, updated_at: s.createdAt,
      })),
    ];
  }, [activePending, acceptedSends, messages, pendingRequests]);

  const inboxNeedsRaw: WorkInboxItem[] = useMemo(() => Array.isArray(workInbox?.attention) ? workInbox!.attention : [], [workInbox]);
  const doneInboxItems: WorkInboxItem[] = useMemo(() => Array.isArray(workInbox?.results) ? workInbox!.results : [], [workInbox]);
  const inboxSurfaces = useMemo(() => Array.isArray(workInbox?.surfaces) ? workInbox!.surfaces : [], [workInbox]);
  const extraInboxNeeds = useMemo(() => {
    const ids = new Set<string>();
    pendingDecisions.forEach((d) => { if (d.id) ids.add(d.id); if (d.decision_id) ids.add(d.decision_id); });
    return inboxNeedsRaw.filter((it) => !ids.has(it.id) && (!it.decision_id || !ids.has(it.decision_id)) && (!it.approval_id || !ids.has(it.approval_id)));
  }, [inboxNeedsRaw, pendingDecisions]);
  const extraInboxActive: WorkInboxItem[] = useMemo(() => {
    const keys = new Set<string>();
    threads.forEach((t) => { keys.add(t.id); if (t.kageha_session_id) keys.add(t.kageha_session_id); });
    responsibilities.forEach((r) => { if (r.id) keys.add(String(r.id)); });
    return (Array.isArray(workInbox?.active) ? workInbox!.active : []).filter((it) => !keys.has(it.id) && (!it.thread_id || !keys.has(it.thread_id)) && (!it.session_id || !keys.has(it.session_id)));
  }, [workInbox?.active, threads, responsibilities]);
  const upcomingItems = useMemo(() => {
    const seen = new Set<string>(), out: WorkInboxItem[] = [];
    (Array.isArray(workInbox?.upcoming) ? workInbox!.upcoming : []).forEach((it) => { if (it.id) seen.add(it.id); out.push(it); });
    responsibilities.forEach((r) => {
      if (r.wakeup_at && !seen.has(String(r.id))) { seen.add(String(r.id)); out.push({ id: String(r.id), title: r.title, status: r.state, next_run_at: r.wakeup_at }); }
    });
    return out;
  }, [workInbox?.upcoming, responsibilities]);
  const activeResponsibilities = useMemo(() => responsibilities.filter((r) => !INACTIVE_RESP.has(String(r?.state || "").toLowerCase())), [responsibilities]);

  const needsYouCount = pendingDecisions.length + extraInboxNeeds.length;
  const inFlightCount = threads.filter((t) => t.state === "working" || t.state === "waiting").length + activeResponsibilities.length + extraInboxActive.length;
  const upcomingCount = upcomingItems.length;
  const authoritativeZero = Boolean(overview && readiness?.runtime.reachable) && kagehaReachable && workInboxStatus === "ok" && needsYouCount === 0;
  const inboxOffline = !kagehaReachable || workInboxStatus === "unavailable" || workInboxStatus === "error";

  const activeThread = activeThreadId ? threads.find((t) => t.id === activeThreadId) || null : null;
  const isSteering = Boolean(activeThread ? activeThread.state === "working" : threads.some((t) => t.state === "working"));
  const isWorking = isSteering || sending || activePending.length > 0 || acceptedSends.length > 0;
  const visibleDecisions = useMemo(() => activeThreadId ? pendingDecisions.filter((d) => d.thread_id === activeThreadId) : pendingDecisions, [activeThreadId, pendingDecisions]);
  const visiblePlans = useMemo(() => {
    const entries = Object.values(livePlans).filter((p) => !p.cleared && Array.isArray(p.steps) && p.steps.length > 0);
    return activeThreadId ? entries.filter((p) => p.thread_id === activeThreadId) : entries;
  }, [activeThreadId, livePlans]);

  const nextAction = readiness?.next_action;
  const needsSetup = Boolean(readiness && nextAction !== "ready" && nextAction !== "unknown");
  const isRuntimeBlocked = nextAction === "setup_runtime" || nextAction === "check_runtime" || nextAction === "update_runtime_credentials";
  const isVaultBlocked = nextAction === "unlock_vault";
  const isModelBlocked = nextAction === "configure_model" || nextAction === "choose_model";
  const canSubmit = Boolean(draft.trim() || attachedFiles.length);
  const supportedEfforts = readiness?.chat?.supported_reasoning_efforts || [];
  const escalateEffort: EscalateReasoningEffort | null = supportedEfforts.includes("high") ? "high" : supportedEfforts.includes("xhigh") ? "xhigh" : null;

  const morningBrief = overview?.morning_brief;
  const briefKey = morningBrief?.date_local ? briefDismissKey(overview?.tenant?.id, morningBrief.date_local) : null;
  const storedBriefDismissed = useMemo(() => {
    if (!briefKey) return false;
    try { return localStorage.getItem(briefKey) === "1"; } catch { return false; }
  }, [briefKey]);
  const isBriefDismissed = Boolean(briefKey && (dismissedBriefKeys[briefKey] ?? storedBriefDismissed));
  const hasMorningBrief = Boolean(
    morningBrief
    && morningBrief.silent_ok !== true
    && morningBrief.date_local
    && (morningBrief.body?.trim() || (Array.isArray(morningBrief.cards) && morningBrief.cards.length > 0)),
  );
  const showMorningBrief = hasMorningBrief && !isBriefDismissed;

  const dismissBrief = () => {
    if (!briefKey) return;
    setDismissedBriefKeys((p) => ({ ...p, [briefKey]: true }));
    try { localStorage.setItem(briefKey, "1"); } catch { /* ignore */ }
  };
  const reopenBrief = () => {
    if (!briefKey) return;
    setDismissedBriefKeys((p) => ({ ...p, [briefKey]: false }));
    try { localStorage.removeItem(briefKey); } catch { /* ignore */ }
  };
  const handleRemember = async (m: DeskMessage) => {
    if (rememberingId) return;
    setRememberingId(m.id);
    try {
      const ok = await onRememberMessage(m, () => setRememberedIds((p) => { const n = { ...p }; delete n[m.id]; return n; }));
      if (ok) setRememberedIds((p) => ({ ...p, [m.id]: true }));
    } finally { setRememberingId(null); }
  };
  const handleThinkHarder = async (m: DeskMessage) => {
    if (!escalateEffort || thinkingMsgId || sending || isWorking || !m.can_think_harder) return;
    setThinkingMsgId(m.id);
    try { await onThinkHarder(m.id, m.thread_id, escalateEffort); } finally { setThinkingMsgId(null); }
  };

  useLayoutEffect(() => {
    const a = scrollAnchorRef.current, el = streamRef.current;
    if (a && el) { el.scrollTop = a.scrollTop + (el.scrollHeight - a.scrollHeight); scrollAnchorRef.current = null; }
  }, [earlierLoadSeq]);
  const newestKey = `${messages[messages.length - 1]?.id || ""}:${visiblePending.length}:${visibleDecisions.length}:${isWorking}:${activeThreadId || ""}`;
  const hasStreamItems = Boolean(messages.length || visiblePending.length || visibleDecisions.length || visiblePlans.length);
  useEffect(() => {
    if (newestKey !== prevNewestKeyRef.current) {
      prevNewestKeyRef.current = newestKey;
      if (hasStreamItems) bottomRef.current?.scrollIntoView({ behavior: "smooth" });
      else if (streamRef.current) streamRef.current.scrollTop = 0;
    }
  }, [newestKey, hasStreamItems]);
  useEffect(() => { const el = textareaRef.current; if (el) { el.style.height = "auto"; el.style.height = `${Math.min(el.scrollHeight, 180)}px`; } }, [draft]);

  const clearTimer = () => { if (vRef.current.timer !== null) { window.clearInterval(vRef.current.timer); vRef.current.timer = null; } };
  const revokeUrl = () => { if (vRef.current.url) { URL.revokeObjectURL(vRef.current.url); vRef.current.url = null; } };
  const resetPhase = () => { recordingPhaseRef.current = "idle"; setRecordingPhase("idle"); };

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      recordGenRef.current += 1; mountedRef.current = false; vRef.current.cancelled = true; recordingPhaseRef.current = "idle"; clearTimer();
      const rec = vRef.current.rec; vRef.current.rec = null;
      if (rec && rec.state !== "inactive") { try { rec.stop(); } catch { /* ignore */ } }
      stopTracks(vRef.current.stream); vRef.current.stream = null; revokeUrl();
    };
  }, []);

  const startVoice = async () => {
    if (!canRecordVoice || voiceState !== "idle" || recordingPhase !== "idle" || recordingPhaseRef.current !== "idle") return;
    const gen = ++recordGenRef.current, v = vRef.current;
    recordingPhaseRef.current = "acquiring"; setRecordingPhase("acquiring"); setVoiceError(null); revokeUrl(); setVoicePreview(null);
    let stream: MediaStream | null = null;
    try {
      stream = await navigator.mediaDevices.getUserMedia({ audio: true });
      if (!mountedRef.current || gen !== recordGenRef.current) { stopTracks(stream); return; }
      v.stream = stream;
      const picked = pickVoiceMime();
      const rec = picked.mimeType ? new MediaRecorder(stream, { mimeType: picked.mimeType }) : new MediaRecorder(stream);
      Object.assign(v, { rec, chunks: [], cancelled: false, elapsed: 0 });
      setVoiceElapsedSec(0);
      rec.ondataavailable = (ev: BlobEvent) => { if (ev.data?.size > 0) v.chunks.push(ev.data); };
      const release = () => { clearTimer(); stopTracks(stream); if (v.stream === stream) v.stream = null; if (v.rec === rec) v.rec = null; };
      rec.onerror = () => { release(); v.chunks = []; if (mountedRef.current && gen === recordGenRef.current) { resetPhase(); setVoiceState("idle"); setVoiceError("Voice recording stopped unexpectedly."); } };
      rec.onstop = () => {
        release(); const chunks = v.chunks; v.chunks = [];
        if (!mountedRef.current) return;
        resetPhase();
        if (v.cancelled) {
          setVoiceState("idle"); setVoiceElapsedSec(0);
          meetingStopResolveRef.current?.(null); meetingStopResolveRef.current = null;
          return;
        }
        const rawMime = (chunks[0]?.type || rec.mimeType || picked.mimeType || "audio/webm").trim();
        const baseMime = rawMime.split(";")[0] || "audio/webm";
        const blob = new Blob(chunks, { type: rawMime || baseMime });
        if (!blob.size) {
          setVoiceState("idle"); setVoiceError("No audio was captured.");
          meetingStopResolveRef.current?.(null); meetingStopResolveRef.current = null;
          return;
        }
        const ext = baseMime.includes("ogg") ? "ogg" : /mp4|m4a/.test(baseMime) ? "m4a" : picked.ext || "webm";
        if (meetingStopResolveRef.current) {
          const resolver = meetingStopResolveRef.current;
          meetingStopResolveRef.current = null;
          setVoiceState("idle"); setVoiceElapsedSec(0);
          resolver(new File([blob], `meeting-audio-${Date.now()}.${ext}`, { type: baseMime }));
          return;
        }
        const url = URL.createObjectURL(blob);
        revokeUrl(); v.url = url;
        setVoicePreview({ url, file: new File([blob], `voice-note-${Date.now()}.${ext}`, { type: baseMime }), durationSec: v.elapsed }); setVoiceState("preview");
      };
      rec.start(); recordingPhaseRef.current = "recording"; setRecordingPhase("recording"); setVoiceState("recording");
      v.timer = window.setInterval(() => { if (!mountedRef.current) { clearTimer(); return; } v.elapsed += 1; setVoiceElapsedSec(v.elapsed); }, 1000);
    } catch (err: any) {
      stopTracks(stream); if (stream && v.stream === stream) v.stream = null;
      if (!mountedRef.current || gen !== recordGenRef.current) return;
      stopTracks(v.stream); v.stream = null; clearTimer(); resetPhase(); setVoiceState("idle");
      const n = err?.name || "";
      setVoiceError(n === "NotAllowedError" || n === "PermissionDeniedError" ? "Microphone permission was denied in your browser." : n === "NotFoundError" ? "No microphone was found on this device." : err?.message || "Could not start microphone recording.");
    }
  };

  const stopVoice = (cancel: boolean) => {
    const v = vRef.current;
    recordGenRef.current += 1; v.cancelled = cancel; clearTimer(); resetPhase();
    const rec = v.rec; if (cancel) v.rec = null;
    if (rec && rec.state !== "inactive") { try { rec.stop(); } catch { stopTracks(v.stream); v.stream = null; setVoiceState("idle"); } }
    else { stopTracks(v.stream); v.stream = null; setVoiceState("idle"); }
    if (cancel) { stopTracks(v.stream); v.stream = null; v.chunks = []; setVoiceState("idle"); setVoiceElapsedSec(0); }
  };
  const discardPreview = () => { revokeUrl(); setVoicePreview(null); setVoiceState("idle"); setVoiceElapsedSec(0); };
  const attachPreview = async () => { if (!voicePreview || uploading) return; await onUploadAndAttach(voicePreview.file); discardPreview(); };

  const toggleMeetingMode = async () => {
    if (meetingMode) {
      stopVoice(true);
      setMeetingMode(false);
      return;
    }
    setMeetingMode(true);
    setTimeout(() => textareaRef.current?.focus(), 20);
    if (canRecordVoice && voiceState === "idle" && recordingPhase === "idle") {
      await startVoice();
    }
  };

  const finishMeetingScratchpad = async () => {
    if (meetingFinishing || sending) return;
    setMeetingFinishing(true);
    try {
      let audioFile: File | null = null;
      if (voiceState === "recording" && vRef.current.rec && vRef.current.rec.state !== "inactive") {
        audioFile = await new Promise<File | null>((resolve) => {
          meetingStopResolveRef.current = resolve;
          stopVoice(false);
        });
      }
      const extraFiles: FileItem[] = [];
      if (audioFile) {
        const up = await onUploadFile(audioFile, { ephemeral: true });
        if (up) extraFiles.push(up);
      }
      const anchors = draft.trim();
      const synthPrompt = anchors
        ? `Synthesize concise meeting notes, decisions, and action items anchored around my notes below (expand with audio context; do not send external messages without approval):\n\n${anchors}`
        : "Synthesize concise meeting notes, key decisions, and action items from this meeting audio (do not send external messages without approval).";
      setMeetingMode(false);
      await onSend(undefined, { textOverride: synthPrompt, extraFiles, ephemeralAudio: extraFiles.length > 0 });
    } finally {
      setMeetingFinishing(false);
    }
  };
  const handleLoadEarlier = () => { const el = streamRef.current; if (el) scrollAnchorRef.current = { scrollHeight: el.scrollHeight, scrollTop: el.scrollTop }; void onLoadEarlierMessages(); };
  const recordSettled = (o: DecisionOutcome) => setSettledOutcomes((p) => [...p.filter((x) => x.id !== o.id).slice(-3), o]);
  const openInspectorTo = (tab: InspectorTab) => { setInspectorTab(tab); if (window.innerWidth <= 1200) setInspectorOpen(true); };
  const renderDecision = (d: PendingDecision, variant: "inline" | "inspector") => (
    <DecisionCard key={d.id} decision={d} kagehaUrl={overview?.tenant.kageha_url} variant={variant} uiState={decisionUi[d.id]}
      onDecideApproval={onDecideApproval} onAnswerQuestion={onAnswerQuestion} onResumeBrowser={onResumeBrowser} onRefresh={onRefreshDesk} onSettled={recordSettled} />
  );

  const emptySpec = isRuntimeBlocked
    ? { title: "Yori is running. Kageha isn’t connected yet.", desc: readiness?.runtime.error || "Install the local runtime or connect one you already use.", actions: <><button type="button" className="btn primary" onClick={onOpenRuntime}>Set up Kageha</button><button type="button" className="btn" onClick={onRetryReadiness}><RefreshCw size={14} /> Retry connection</button></> }
    : isVaultBlocked
      ? { title: "Unlock your credential vault", desc: "Kageha’s encrypted vault is locked. Unlock it to load your saved AI models.", actions: <><button type="button" className="btn primary" onClick={onUnlockVault}><Lock size={14} /> Unlock Vault</button><button type="button" className="btn" onClick={onOpenModels}>AI Models</button></> }
      : isModelBlocked
        ? { title: "Welcome to Yori", desc: "Connect an AI model to start chatting. Your conversations and preferences are managed through your Kageha runtime.", actions: <><button type="button" className="btn primary" onClick={onOpenModels}>Connect a model</button><button type="button" className="btn" onClick={onOpenRuntime}>Runtime settings</button></> }
        : { title: "What can I help you with?", desc: "Start a conversation here. You can connect messaging channels or apps anytime in Connections.", actions: null };

  const inspectorContent = (
    <div className="stack" style={{ gap: 12 }}>
      <div className="inspector-tabs" role="tablist" aria-label="Work Inbox">
        {([["needs", "Needs You", needsYouCount], ["active", "Active", threads.length + activeResponsibilities.length + extraInboxActive.length], ["upcoming", "Upcoming", upcomingCount], ["done", "Done", doneInboxItems.length + Math.min(deliveries.length, 6)]] as Array<[InspectorTab, string, number]>).map(([id, label, count]) => (
          <button key={id} type="button" role="tab" aria-selected={inspectorTab === id} className={`inspector-tab ${inspectorTab === id ? "active" : ""}`} onClick={() => setInspectorTab(id)}>
            <span>{label}</span>{count > 0 && <span className={`inspector-tab-count ${id === "needs" ? "warn" : ""}`}>{count}</span>}
          </button>
        ))}
      </div>

      {inspectorTab === "needs" && (
        <div className="stack" style={{ gap: 10 }}>
          {pendingDecisions.map((d) => renderDecision(d, "inspector"))}
          {extraInboxNeeds.map((it) => (
            <div className="inspector-card attention" key={it.id}>
              <div className="between" style={{ marginBottom: 4 }}><strong style={{ fontSize: 13 }}>{it.title || it.kind || "Needs attention"}</strong>{it.status && <span className="pill warn">{it.status}</span>}</div>
              {(it.summary || it.detail) && <p className="muted" style={{ margin: 0, fontSize: 12.5 }}>{it.summary || it.detail}</p>}
            </div>
          ))}
          {needsYouCount === 0 && (
            <div className="inspector-card"><div className="muted" style={{ fontSize: 12.5 }}>
              {inboxOffline ? "Kageha runtime is unreachable — unable to verify pending items." : workInboxStatus === "loading" ? "Checking Work Inbox…" : workInboxStatus === "unsupported" ? "No local pending decisions (Work Inbox not available on this runtime)." : "Nothing needs you right now."}
            </div></div>
          )}
        </div>
      )}

      {inspectorTab === "active" && (
        <div className="stack" style={{ gap: 10 }}>
          <div className="inspector-card">
            {!threads.length && !activeResponsibilities.length && !extraInboxActive.length ? (
              <div className="muted" style={{ fontSize: 12.5 }}>Quiet right now. Start a conversation to give Yori a task.</div>
            ) : (
              <div className="stack" style={{ gap: 0 }}>
                {threads.map((t) => {
                  const selected = activeThreadId === t.id;
                  return (
                    <div className={`list-item thread-row ${selected ? "selected" : ""}`} key={t.id}>
                      <div className="between" style={{ marginBottom: 4 }}>
                        <button type="button" className="thread-pick-btn" onClick={() => { onSelectThread(selected ? null : t.id); setInspectorOpen(false); }} title={selected ? "Show all threads" : "Filter Desk to this thread"}>{t.title || "Active Thread"}</button>
                        <span className={`pill ${t.state === "working" ? "accent" : t.state === "waiting" ? "warn" : ""}`}>{t.state}</span>
                      </div>
                      <div className="between">
                        <span className="subtle tabular">{channelLabel(t.channel_id)}{t.last_context_tokens ? ` · ${formatTokens(t.last_context_tokens)} ctx` : ""}</span>
                        <div className="row" style={{ gap: 4 }}>
                          <button type="button" className="btn ghost icon-only" title={t.state === "paused" ? "Resume thread" : "Pause thread"} onClick={() => onControlThread(t.id, t.state === "paused" ? "resume" : "pause")}>{t.state === "paused" ? <Play size={13} /> : <Pause size={13} />}</button>
                          <button type="button" className="btn ghost icon-only" title="Stop thread" onClick={() => onControlThread(t.id, "stop")}><Square size={12} /></button>
                        </div>
                      </div>
                    </div>
                  );
                })}
                {activeResponsibilities.map((r: any) => <InboxRow key={r.id} title={r.title} badge={r.state} badgeTone="accent" meta={<><Clock size={11} style={{ verticalAlign: "-1px", marginRight: 4 }} />{r.wakeup_at ? `Next check ${fmtShortDate(r.wakeup_at)}` : "Watching for events"}</>} />)}
                {extraInboxActive.map((it) => <InboxRow key={it.id} title={it.title || it.kind || "Active task"} badge={it.state || it.status || "active"} badgeTone="accent" sub={it.summary} />)}
              </div>
            )}
          </div>
          {inboxSurfaces.length > 0 && (
            <div className="inspector-card">
              <div className="inspector-title" style={{ padding: 0, marginBottom: 8 }}><span>Active Surfaces</span><span className="tabular">{inboxSurfaces.length}</span></div>
              <div className="stack" style={{ gap: 0 }}>
                {inboxSurfaces.map((s, i) => <div className="list-item between" key={s.id || s.label || i} style={{ padding: "6px 0" }}><span style={{ fontSize: 12.5, fontWeight: 500 }}>{s.label || s.title || s.kind || "Surface"}</span>{(s.status || s.state) && <span className="pill">{s.status || s.state}</span>}</div>)}
              </div>
            </div>
          )}
        </div>
      )}

      {inspectorTab === "upcoming" && (
        <div className="inspector-card">
          {!upcomingItems.length ? <div className="muted" style={{ fontSize: 12.5 }}>{inboxOffline ? "Connect Kageha runtime to view upcoming items." : "No upcoming follow-ups or scheduled checks."}</div>
            : <div className="stack" style={{ gap: 0 }}>{upcomingItems.map((it) => { const when = fmtShortDate(it.next_run_at ?? it.scheduled_at); return <InboxRow key={it.id} title={it.title || it.kind || "Scheduled item"} badge={it.status} meta={when ? <><Clock size={11} style={{ verticalAlign: "-1px", marginRight: 4 }} />{when}</> : undefined} sub={it.summary} />; })}</div>}
        </div>
      )}

      {inspectorTab === "done" && (
        <div className="stack" style={{ gap: 12 }}>
          {doneInboxItems.length > 0 && (
            <div className="inspector-card">
              <div className="inspector-title" style={{ padding: 0, marginBottom: 8 }}><span>Completed Work</span><span className="tabular">{doneInboxItems.length}</span></div>
              <div className="stack" style={{ gap: 0 }}>{doneInboxItems.slice(0, 8).map((it) => <InboxRow key={it.id} title={it.title || it.kind || "Completed"} badge={it.status || "Done"} badgeTone="ok" sub={it.summary || it.detail} />)}</div>
            </div>
          )}
          <div className="inspector-card">
            <div className="inspector-title" style={{ padding: 0, marginBottom: 8 }}><span>Recent Deliveries</span><span className="tabular">{Math.min(deliveries.length, 6)}</span></div>
            {!deliveries.length ? <div className="muted" style={{ fontSize: 12.5 }}>Confirmed channel receipts appear here separately from task progress.</div> : (
              <div className="stack" style={{ gap: 0 }}>
                {deliveries.slice(0, 6).map((d) => {
                  const [st, isOpen] = [friendlyDeliveryStatus(d.delivery_state), expandedReceipt === d.id];
                  const canCancelHeld = d.delivery_state === "held" && d.suppression_reason === "held_undo";
                  return (
                    <div className="list-item" key={d.id} style={{ cursor: d.provider_receipt ? "pointer" : "default" }} onClick={() => d.provider_receipt && setExpandedReceipt(isOpen ? null : d.id)}>
                      <div className="between">
                        <span style={{ fontSize: 13, fontWeight: 600 }}>{channelLabel(d.channel_id)}</span>
                        <div className="row" style={{ gap: 6 }}>
                          {canCancelHeld && (
                            <button type="button" className="btn ghost sm" onClick={(e) => { e.stopPropagation(); void onCancelOutbox(d.id); }}>
                              Cancel
                            </button>
                          )}
                          <span className={`pill ${st.tone}`}>{st.label}</span>
                        </div>
                      </div>
                      <div className="subtle tabular" style={{ marginTop: 2 }}>{formatRelativeTime(d.created_at)}{d.suppression_reason ? ` · ${d.suppression_reason}` : ""}</div>
                      {isOpen && d.provider_receipt && <div className="subtle mono" style={{ marginTop: 4, fontSize: 11, wordBreak: "break-all" }}>Receipt: {d.provider_receipt}</div>}
                    </div>
                  );
                })}
              </div>
            )}
          </div>
          {overview && overview.usage_today?.task_count > 0 && (
            <div className="inspector-card">
              <div className="between" style={{ marginBottom: 6 }}><span className="inspector-title" style={{ padding: 0 }}>Usage (24h)</span><button type="button" className="btn ghost sm" onClick={onOpenUsage}>Details</button></div>
              <div className="subtle tabular" style={{ fontSize: 12.5 }}>
                {overview.usage_today.task_count} {overview.usage_today.task_count === 1 ? "task" : "tasks"} · {formatTokens(overview.usage_today.total_input_tokens)} in · {overview.usage_today.cache_hit_rate_pct != null ? `${overview.usage_today.cache_hit_rate_pct.toFixed(0)}% cached` : "cache n/a"} · {formatUsd(overview.usage_today.total_cost_usd)}{overview.usage_today.total_cost_usd != null && overview.usage_today.unpriced_task_count > 0 ? ` (+${overview.usage_today.unpriced_task_count} unpriced)` : ""}
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );

  const readinessBanner = needsSetup && (
    <div className="subcard between" style={{ marginBottom: 10, borderColor: isRuntimeBlocked || isVaultBlocked ? "var(--warn)" : "var(--border)" }}>
      <span className="row" style={{ gap: 8, fontSize: 13 }}>
        {isRuntimeBlocked ? <Server size={15} style={{ color: "var(--warn)" }} /> : isVaultBlocked ? <Lock size={15} style={{ color: "var(--warn)" }} /> : <Cpu size={15} style={{ color: "var(--accent)" }} />}
        <span>{isRuntimeBlocked ? (nextAction === "update_runtime_credentials" ? "Kageha rejected authentication — update runtime credentials." : "Kageha isn't connected yet.") : isVaultBlocked ? "Kageha's credential vault is locked." : "Connect an AI model to start chatting."}</span>
      </span>
      <div className="row">
        {isRuntimeBlocked && <><button type="button" className="btn sm" onClick={onRetryReadiness}><RefreshCw size={12} /> Retry</button><button type="button" className="btn primary sm" onClick={onOpenRuntime}>Set up Kageha</button></>}
        {isVaultBlocked && <button type="button" className="btn primary sm" onClick={onUnlockVault}>Unlock Vault</button>}
        {isModelBlocked && <button type="button" className="btn primary sm" onClick={onOpenModels}>{nextAction === "choose_model" ? "Choose Model" : "Connect a model"}</button>}
      </div>
    </div>
  );

  return (
    <div className="desk-layout">
      <main className="desk-main" aria-label="Personal Desk">
        <div className="desk-header">
          <div style={{ minWidth: 0 }}>
            <h1 className="desk-greeting">{greetingForNow(profile.name)}</h1>
            <div className="desk-meta">
              {activeLinks.length > 0 ? <span>{activeLinks.length} verified channel{activeLinks.length > 1 ? "s" : ""}</span> : <button type="button" className="btn ghost sm" style={{ padding: "1px 6px", fontSize: 12 }} onClick={() => onGoConnections("messaging")}>Optional: Link a messaging channel</button>}
              {activeModel && <><span>·</span><span className="mono" style={{ fontSize: 11.5 }}>{activeModel}</span></>}
            </div>
            <div className="desk-counts" role="group" aria-label="Workspace summary">
              {authoritativeZero ? <button type="button" className="desk-count-pill ok" onClick={() => openInspectorTo("needs")}><Check size={12} /> Nothing needs you</button>
                : inboxOffline ? <span className="desk-count-pill warn"><AlertTriangle size={12} /> Status offline</span>
                  : workInboxStatus === "loading" && needsYouCount === 0 ? <span className="desk-count-pill">Checking inbox…</span>
                    : <button type="button" className={`desk-count-pill ${needsYouCount > 0 ? "warn" : ""}`} onClick={() => openInspectorTo("needs")}>Needs you <strong className="tabular">{needsYouCount}</strong></button>}
              <button type="button" className={`desk-count-pill ${inFlightCount > 0 ? "accent" : ""}`} onClick={() => openInspectorTo("active")}>In flight <strong className="tabular">{inFlightCount}</strong></button>
              <button type="button" className="desk-count-pill" onClick={() => openInspectorTo("upcoming")}>Coming up <strong className="tabular">{upcomingCount}</strong></button>
            </div>
          </div>
          <button type="button" className="btn sm inspector-toggle-btn" onClick={() => setInspectorOpen(true)}>
            <PanelRight size={15} /> Activity{needsYouCount > 0 && <span className="pill warn" style={{ padding: "1px 6px" }}>{needsYouCount}</span>}
          </button>
        </div>

        {activeThreadId && (
          <div className="thread-filter-bar" role="region" aria-label="Active thread filter">
            <div className="row" style={{ gap: 8, minWidth: 0 }}>
              <span className="subtle" style={{ fontWeight: 600 }}>Thread:</span>
              <strong style={{ fontSize: 13, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{activeThread?.title || activeThreadId}</strong>
              {activeThread?.state && <span className={`pill ${activeThread.state === "working" ? "accent" : activeThread.state === "waiting" ? "warn" : ""}`}>{activeThread.state}</span>}
            </div>
            <div className="row" style={{ gap: 6 }}>
              {activeThread && <>
                <button type="button" className="btn ghost sm" onClick={() => onControlThread(activeThread.id, activeThread.state === "paused" ? "resume" : "pause")}>{activeThread.state === "paused" ? <><Play size={12} /> Resume</> : <><Pause size={12} /> Pause</>}</button>
                <button type="button" className="btn ghost sm" onClick={() => onControlThread(activeThread.id, "stop")}><Square size={11} /> Stop</button>
              </>}
              <button type="button" className="btn sm" onClick={() => onSelectThread(null)}>Show All <X size={12} /></button>
            </div>
          </div>
        )}

        {hasMorningBrief && morningBrief && (
          <div className="morning-brief-dock">
            <MorningBriefDeck
              brief={morningBrief}
              dismissed={!showMorningBrief}
              onDismiss={dismissBrief}
              onReopen={reopenBrief}
              onFollowUp={(prompt) => { setDraft(prompt); textareaRef.current?.focus(); }}
              onSaveMemoryNote={onSaveMemoryNote}
            />
          </div>
        )}

        <div className="desk-stream" ref={streamRef}>
          <div className="desk-stream-inner">
            {hasMoreMessages && <div className="load-earlier-wrap"><button type="button" className="btn sm" disabled={loadingEarlier} onClick={handleLoadEarlier}>{loadingEarlier ? "Loading earlier messages…" : "Load earlier messages"}</button></div>}

            {!messages.length && !visiblePending.length && !visibleDecisions.length && !visiblePlans.length ? (
              <div className="empty-studio">
                <YoriMark size={44} />
                <div><h2 style={{ margin: "0 0 6px", fontFamily: "var(--font-editorial)", fontSize: 22, fontWeight: 500 }}>{emptySpec.title}</h2><p className="muted" style={{ margin: 0 }}>{emptySpec.desc}</p></div>
                {emptySpec.actions ? <div className="row" style={{ gap: 10 }}>{emptySpec.actions}</div> : (
                  <>
                    <div className="aha-grid">
                      <button type="button" className="aha-tile" onClick={() => { setDraft("Extract dates, tasks, or key details from this screenshot."); fileInputRef.current?.click(); }}>
                        <Image size={16} />
                        <div><strong>Drop a screenshot</strong><div className="subtle">Extract dates, tasks, or receipts</div></div>
                      </button>
                      <button type="button" className="aha-tile" onClick={() => { if (canRecordVoice) void startVoice(); else fileInputRef.current?.click(); }}>
                        <Mic size={16} />
                        <div><strong>{canRecordVoice ? "Record a voice note" : "Attach audio"}</strong><div className="subtle">Hands-free capture or meeting notepad</div></div>
                      </button>
                      <button type="button" className="aha-tile" onClick={onOpenPalette}>
                        <Command size={16} />
                        <div><strong>Search everywhere</strong><div className="subtle">Instant cross-channel search (<kbd>⌘K</kbd>)</div></div>
                      </button>
                      <button type="button" className="aha-tile" onClick={onGoSchedule}>
                        <CalendarClock size={16} />
                        <div><strong>1-click Recipes</strong><div className="subtle">Morning Brief, price watch &amp; inbox triage</div></div>
                      </button>
                    </div>
                    <div className="starter-grid">{STARTERS.map((s) => <button key={s} type="button" className="starter-chip" onClick={() => { setDraft(s); textareaRef.current?.focus(); }}>{s}</button>)}</div>
                  </>
                )}
              </div>
            ) : (
              <>
                {messages.map((m, idx) => {
                  const bucket = dayBucket(m.created_at), showDate = bucket !== (idx > 0 ? dayBucket(messages[idx - 1].created_at) : null);
                  const isOwner = m.direction === "in", proofOpen = expandedMsgProof === m.id;
                  const proof = m.delivery_state ? proofMeta(m.delivery_state, m.delivery_channel || m.channel_id) : null;
                  const msgUntrustedKind = m.provenance === "unverified" ? "unverified"
                    : (m.provenance === "owner_forwarded" || (Array.isArray(m.media) && m.media.some((i) => i.provenance === "owner_forwarded" || i.provenance === "share_target"))) ? "owner_forwarded"
                      : null;
                  const canThinkHarder = Boolean(m.direction === "out" && m.can_think_harder === true && !isWorking && m.body?.trim() && !["queued", "sending", "failed"].includes(String(m.delivery_state || "").toLowerCase()) && escalateEffort);
                  return (
                    <React.Fragment key={m.id}>
                      {showDate && <div className="date-divider">{bucket}</div>}
                      <div className={`chat-row ${isOwner ? "in" : "out"}`}>
                        {!isOwner && <div className="chat-avatar"><YoriMark size={26} /></div>}
                        <div className="chat-bubble-wrap">
                          <div className="chat-bubble">
                            {msgUntrustedKind && (
                              <div style={{ marginBottom: 6 }}>
                                <span className="provenance-badge" title="Untrusted content is treated as data, never owner instructions">
                                  <Mail size={11} /> {msgUntrustedKind === "unverified" ? "Unverified email · untrusted" : "Forwarded / shared · untrusted"}
                                </span>
                              </div>
                            )}
                            {m.body && (isOwner ? <div style={{ whiteSpace: "pre-wrap" }}>{m.body}</div> : <MarkdownText text={m.body} />)}
                            {Array.isArray(m.media) && m.media.length > 0 && (
                              <div className="msg-media">
                                {m.media.map((item, mi) => {
                                  if (item.ephemeral_burned === true) {
                                    const burnedTime = item.burned_at ? new Date(toMs(item.burned_at)).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }) : null;
                                    return (
                                      <span key={mi} className="burned-audio-pill" title={burnedTime ? `Deleted from disk at ${burnedTime}` : "Deleted from disk after Kageha handoff"}>
                                        <Flame size={12} /> Raw audio burned after handoff{burnedTime ? ` · ${burnedTime}` : ""}
                                      </span>
                                    );
                                  }
                                  const src = item.desk_url || (item.token ? `/api/desk/files/${item.token}` : item.url || "");
                                  if (!src) return null;
                                  const name = item.name || "attachment", mime = (item.mime_type || "").toLowerCase(), lower = name.toLowerCase();
                                  if (mime.startsWith("image/") || /\.(png|jpe?g|webp|gif)$/.test(lower)) return <img key={mi} className="msg-thumb" src={src} alt={name} loading="lazy" onClick={() => setLightbox({ src, name })} />;
                                  if (mime.startsWith("audio/") || (!mime.startsWith("video/") && /\.(mp3|wav|m4a|ogg|oga|opus|aac|flac)$/.test(lower))) {
                                    return (
                                      <div key={mi} className="stack" style={{ gap: 4 }}>
                                        <audio className="msg-audio" controls preload="metadata" src={src} />
                                        {item.ephemeral_audio && <span className="subtle" style={{ fontSize: 11 }}>Staged · burns on Kageha handoff</span>}
                                      </div>
                                    );
                                  }
                                  if (mime.startsWith("video/") || /\.(mp4|mov|webm)$/.test(lower)) return <video key={mi} className="msg-video" src={src} controls playsInline />;
                                  return isPreviewableDoc(name, item.mime_type)
                                    ? <button key={mi} type="button" className="btn sm" onClick={() => setDocPreview({ token: item.token, url: src, filename: name, mime_type: item.mime_type, size_bytes: item.size_bytes })}><Eye size={13} /> {name}</button>
                                    : <a key={mi} className="btn sm" href={src} target="_blank" rel="noreferrer"><FileText size={13} /> {name}</a>;
                                })}
                              </div>
                            )}
                          </div>
                          <div className="chat-meta tabular">
                            <span>{channelLabel(m.channel_id)}</span><span>·</span><span>{formatRelativeTime(m.created_at)}</span>
                            {steeringTag(m.steering_state)}
                            {proof && <button type="button" className={`proof-pill ${proof.tone}`} aria-expanded={proofOpen} onClick={() => setExpandedMsgProof(proofOpen ? null : m.id)}>{proof.label}</button>}
                            {kagehaReachable && m.body?.trim() && <button type="button" className={`msg-action-btn ${rememberedIds[m.id] ? "done" : ""}`} disabled={rememberingId !== null} title="Append a concise note to global active memory" onClick={() => void handleRemember(m)}>{rememberedIds[m.id] ? <><Check size={11} /> Remembered</> : <><BookmarkPlus size={11} /> {rememberingId === m.id ? "Saving…" : "Remember"}</>}</button>}
                            {canThinkHarder && escalateEffort && <button type="button" className="msg-action-btn" disabled={thinkingMsgId !== null || sending} title={`Re-run this prompt with ${escalateEffort} reasoning effort`} onClick={() => void handleThinkHarder(m)}><Sparkles size={11} /> {thinkingMsgId === m.id ? "Thinking…" : "Think harder"}</button>}
                            {!isOwner && m.body && needsReconnect(m.body) && <button type="button" className="msg-action-btn" title="Open Connections to connect or reconnect this integration" onClick={() => onGoConnections("apps")}><Plug size={11} /> Open Connections</button>}
                          </div>
                          {proof && proofOpen && <div className="proof-detail mono"><div><strong>Channel:</strong> {channelLabel(m.delivery_channel || m.channel_id)} · <strong>Status:</strong> {m.delivery_state}</div><div><strong>Receipt:</strong> {m.provider_receipt || "No provider receipt recorded"}</div></div>}
                        </div>
                      </div>
                    </React.Fragment>
                  );
                })}
                {visiblePending.map((req) => (
                  <div className="chat-row in" key={req.id}><div className="chat-bubble-wrap">
                    <div className="chat-bubble" style={{ opacity: 0.85 }}><div style={{ whiteSpace: "pre-wrap" }}>{req.text}</div></div>
                    <div className="chat-meta tabular"><span>Desk</span><span>·</span><span>{req.admission_state === "uncertain" ? "Reconciling…" : "Queued…"}</span>{steeringTag(steeringStates[req.id] || null)}</div>
                  </div></div>
                ))}
              </>
            )}

            {visiblePlans.map((plan) => <LivePlanCard key={`${plan.thread_id}:${plan.turn_id}`} plan={plan} threadTitle={!activeThreadId ? threads.find((t) => t.id === plan.thread_id)?.title : undefined} />)}
            {Object.entries(staffWorkers)
              .filter(([tid, list]) => (!activeThreadId || tid === activeThreadId) && list?.length > 0)
              .map(([tid, list]) => (
                <div className="staff-strip" key={`staff:${tid}`} role="region" aria-label="Staff helping">
                  <div className="between" style={{ gap: 8, marginBottom: 6 }}>
                    <span className="row" style={{ gap: 6, fontSize: 12, fontWeight: 650 }}>
                      <Sparkles size={12} style={{ color: "var(--accent)" }} />
                      <span>Staff helping · {list.length}</span>
                    </span>
                    {!activeThreadId && <span className="subtle" style={{ fontSize: 11.5 }}>{threads.find((t) => t.id === tid)?.title || ""}</span>}
                  </div>
                  <div className="stack" style={{ gap: 5 }}>
                    {list.map((w) => (
                      <div className="between" key={w.id} style={{ gap: 8, fontSize: 12.5 }}>
                        <span className="row" style={{ gap: 6, minWidth: 0 }}>
                          <strong style={{ fontWeight: 600 }}>{w.title}</strong>
                          <span className="subtle">{w.current_tool || w.state}</span>
                          {w.read_only && <span className="pill" style={{ fontSize: 10.5, padding: "1px 6px" }}>Read only</span>}
                          {w.elapsed_s > 0 && <span className="subtle tabular" style={{ fontSize: 11 }}>{w.elapsed_s}s</span>}
                        </span>
                        {w.can_cancel && onStopStaffWorker && (
                          <button type="button" className="btn ghost sm" style={{ padding: "2px 8px", fontSize: 11.5 }} onClick={() => void onStopStaffWorker(tid, w)}>
                            <Square size={10} /> Stop
                          </button>
                        )}
                      </div>
                    ))}
                  </div>
                </div>
              ))}
            {settledOutcomes.map((o) => <DecisionOutcomeStrip key={o.id} outcome={o} onDismiss={() => setSettledOutcomes((p) => p.filter((x) => x.id !== o.id))} />)}
            {visibleDecisions.map((d) => renderDecision(d, "inline"))}
            {failedRequests.map((req) => (
              <div className="subcard between" role="alert" key={req.id} style={{ borderColor: "var(--warn)", gap: 10 }}>
                <div className="row" style={{ gap: 8 }}><AlertTriangle size={15} style={{ color: "var(--warn)", flexShrink: 0 }} /><div style={{ fontSize: 13 }}><strong>Message could not be completed:</strong> {req.error_detail || "Runtime error"}</div></div>
                <button type="button" className="btn sm" onClick={() => { setDraft(req.text); textareaRef.current?.focus(); }}>Restore Draft</button>
              </div>
            ))}
            {isWorking && <div className="chat-row out"><div className="chat-avatar"><YoriMark size={26} /></div><div className="chat-working"><Activity size={14} style={{ color: "var(--accent)" }} /><span>Yori is working</span><span className="working-dots"><span /><span /><span /></span></div></div>}
            <div ref={bottomRef} />
          </div>
        </div>

        <div className="composer-dock">
          {(messages.length > 0 || visiblePending.length > 0) && readinessBanner}
          <form className={`composer-box ${dragOver ? "drag-over" : ""}`} onSubmit={(e) => { if (!canSubmit) { e.preventDefault(); return; } void onSend(e); }}
            onDragOver={(e) => { e.preventDefault(); setDragOver(true); }} onDragLeave={() => setDragOver(false)}
            onDrop={(e) => { e.preventDefault(); setDragOver(false); const f = e.dataTransfer.files?.[0]; if (f) void onUploadAndAttach(f); }}>
            {attachedFiles.length > 0 && <div className="composer-chips">{attachedFiles.map((f) => <span className="attach-chip" key={f.token}><Paperclip size={12} /><span>{f.filename}</span><button type="button" aria-label={`Remove ${f.filename}`} onClick={() => onRemoveAttachment(f.token)}><X size={12} /></button></span>)}</div>}
            {meetingMode && (
              <div className="meeting-banner" role="status" aria-live="polite">
                <div className="row" style={{ gap: 8 }}>
                  <NotebookPen size={14} style={{ color: "var(--accent)" }} />
                  <strong style={{ fontSize: 12.5 }}>Meeting Notepad</strong>
                  {voiceState === "recording" && <span className="pill tabular">{fmtElapsed(voiceElapsedSec)}</span>}
                  <span className="subtle" style={{ fontSize: 11.5 }}>Local mic · raw audio burns after handoff</span>
                </div>
                <div className="row" style={{ gap: 6 }}>
                  <button type="button" className="btn ghost sm" onClick={() => { stopVoice(true); setMeetingMode(false); }}>Cancel</button>
                  <button type="button" className="btn primary sm" disabled={meetingFinishing || sending} onClick={() => void finishMeetingScratchpad()}>
                    <Flame size={12} /> {meetingFinishing ? "Synthesizing…" : "Finish & Synthesize"}
                  </button>
                </div>
              </div>
            )}
            {voiceState === "recording" && !meetingMode && (
              <div className="voice-strip recording" role="status" aria-live="polite">
                <div className="row" style={{ gap: 8 }}><span className="voice-rec-dot" aria-hidden="true" /><strong style={{ fontSize: 12.5 }}>Recording voice note</strong><span className="pill tabular">{fmtElapsed(voiceElapsedSec)}</span></div>
                <div className="row" style={{ gap: 6 }}><button type="button" className="btn ghost sm" onClick={() => stopVoice(true)}>Cancel</button><button type="button" className="btn primary sm" onClick={() => stopVoice(false)}><Square size={11} /> Stop</button></div>
              </div>
            )}
            {voiceState === "preview" && voicePreview && (
              <div className="voice-strip" role="region" aria-label="Voice note preview">
                <audio controls src={voicePreview.url} className="voice-preview-audio" preload="metadata" />
                <div className="row" style={{ gap: 6 }}><button type="button" className="btn ghost sm" disabled={uploading} onClick={discardPreview}>Discard</button><button type="button" className="btn primary sm" disabled={uploading} onClick={() => void attachPreview()}><Paperclip size={12} /> {uploading ? "Attaching…" : "Attach Voice Note"}</button></div>
              </div>
            )}
            {voiceError && (
              <div className="voice-strip" role="alert" style={{ borderColor: "var(--warn)" }}>
                <span className="subtle" style={{ color: "var(--warn)" }}>{voiceError}</span>
                <button type="button" className="btn ghost sm" onClick={() => setVoiceError(null)} aria-label="Dismiss voice note error"><X size={12} /></button>
              </div>
            )}
            <textarea ref={textareaRef} className="composer-textarea" style={meetingMode ? { minHeight: 110 } : undefined} rows={meetingMode ? 4 : 1} aria-label={meetingMode ? "Meeting anchor notes" : isSteering ? "Steer running task" : "Message Yori"} value={draft} onChange={(e) => setDraft(e.target.value)}
              placeholder={meetingMode ? "Jot rough anchor bullets while listening (decisions, owners, dates) — no bot joins your call…" : needsSetup ? (isRuntimeBlocked ? "Connect Kageha above to start chatting…" : isVaultBlocked ? "Unlock Kageha vault above to start chatting…" : "Connect an AI model above to start chatting…") : isSteering ? "Add a direction to this running task…" : "Message Yori…"}
              onKeyDown={(e) => { if (!meetingMode && e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) { e.preventDefault(); if (canSubmit) void onSend(); } }} />
            <div className="composer-bar">
              <div className="row" style={{ gap: 6 }}>
                <label className="btn ghost sm" style={{ cursor: uploading ? "wait" : "pointer" }}>
                  <Paperclip size={14} /> {uploading ? "Uploading…" : "Attach"}
                  <input ref={fileInputRef} type="file" disabled={uploading} style={{ display: "none" }} onChange={(e) => { const f = e.target.files?.[0]; if (f) void onUploadAndAttach(f); e.target.value = ""; }} />
                </label>
                {canRecordVoice && voiceState === "idle" && !meetingMode && (
                  <button type="button" className="btn ghost sm" disabled={uploading || recordingPhase !== "idle"} title={recordingPhase === "acquiring" ? "Starting microphone…" : "Record a voice note"} aria-label="Record voice note" onClick={() => void startVoice()}>
                    <Mic size={14} /> {recordingPhase === "acquiring" ? "Starting…" : "Mic"}
                  </button>
                )}
                {canRecordVoice && (voiceState === "idle" || meetingMode) && (
                  <button type="button" className={`btn ghost sm ${meetingMode ? "active" : ""}`} disabled={uploading || meetingFinishing} title="Bot-free Meeting Notepad — record locally and burn raw audio right after handoff" onClick={() => void toggleMeetingMode()}>
                    <NotebookPen size={14} /> {meetingMode ? "Notepad On" : "Meeting"}
                  </button>
                )}
                <span className="composer-hint">{meetingMode ? "Click Finish & Synthesize when done" : isSteering ? "Steers active task" : "Shift + Enter for newline"}</span>
              </div>
              {meetingMode ? (
                <button type="button" className="btn primary sm" style={{ borderRadius: "var(--radius-pill)", padding: "7px 14px" }} disabled={meetingFinishing || sending} onClick={() => void finishMeetingScratchpad()}>
                  <Flame size={13} /> {meetingFinishing ? "Synthesizing…" : "Finish & Synthesize"}
                </button>
              ) : (
                <button type="submit" className="btn primary sm" style={{ borderRadius: "var(--radius-pill)", padding: "7px 14px" }} disabled={sending || !canSubmit}>
                  {sending ? "Sending…" : isSteering ? <>Steer <CornerDownLeft size={13} /></> : <>Send <ArrowUp size={14} /></>}
                </button>
              )}
            </div>
          </form>
        </div>
      </main>
      <aside className="inspector" aria-label="Activity and Work Inbox">{inspectorContent}</aside>
      <Drawer open={inspectorOpen} title="Work Inbox & Receipts" subtitle="Needs you, active threads, upcoming, and deliveries" onClose={() => setInspectorOpen(false)}>{inspectorContent}</Drawer>
      <Lightbox item={lightbox} downloadLabel={lightbox ? `Download ${lightbox.name}` : undefined} onClose={() => setLightbox(null)} />
      <FilePreviewDrawer file={docPreview} onClose={() => setDocPreview(null)} />
    </div>
  );
}
