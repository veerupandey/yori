import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import {
  Activity, AlertTriangle, ArrowUp, BookmarkPlus, CalendarClock, Check, Clock,
  Command, Copy, CornerDownLeft, Cpu, Download, Eye, FileText, Flame, Image, Lock, Mail, Mic, NotebookPen,
  PanelRight, Paperclip, Pause, Pencil, Play, Plug, Plus, RefreshCw, Search, Server, Sparkles, Square, X,
} from "lucide-react";
import {
  ActiveStaffWorker, apiSend, channelLabel, DeskMessage, FileItem, formatRelativeTime, formatShortDateTime,
  formatTokens, formatUsd, friendlyDeliveryStatus, friendlyModelName, isActivePendingRequest, isSettledUnconfirmedSteer, LivePlan, Overview, OwnerProfile,
  PendingDecision, PendingRequest, Readiness, rustTrim, toMs, WorkInbox, WorkInboxItem,
} from "../api";
import { ApprovalResult, ApprovalScope, DecisionCard, DecisionOutcome, DecisionOutcomeStrip, DecisionUiState } from "../components/DecisionCard";
import { Drawer, FilePreviewDrawer, isPreviewableDoc, Lightbox, PreviewFileTarget } from "../components/Drawer";
import { LiveBrowserDrawer } from "../components/LiveBrowserDrawer";
import { LivePlanCard } from "../components/LivePlanCard";
import { MarkdownText } from "../components/MarkdownText";
import { MorningBriefDeck } from "../components/MorningBriefDeck";
import { YoriMark } from "../components/YoriMark";
import { VoiceCaptureController, VoiceCapturePhase } from "../voiceCapture";

export type WorkInboxStatus = "loading" | "ok" | "unsupported" | "error" | "unavailable";
export type EscalateReasoningEffort = "high" | "xhigh";
export type RejectedDraftRecord = {
  id: string;
  threadId: string | null;
  newDraftId: string | null;
  text: string;
  admissionState?: string;
  errorDetail: string;
  createdAt: number;
};
export type MeetingAudioRecord = {
  recordingId: string;
  file: File;
  uploaded?: FileItem;
  uploadedAt?: number;
  origin: { threadId: string | null; isNewDraft: boolean };
};
export type MeetingRecoveryPayload = {
  sourceRequestId?: string;
  notes: string;
  audio: MeetingAudioRecord | null;
  origin: { threadId: string | null; isNewDraft: boolean };
  error?: string;
};
type InspectorTab = "needs" | "active" | "upcoming" | "done";

interface Props {
  overview: Overview | null; readiness: Readiness | null; profile: OwnerProfile; responsibilities: any[];
  activeModel: string | null; kagehaReachable: boolean; workInbox: WorkInbox | null; workInboxStatus: WorkInboxStatus;
  livePlans: Record<string, LivePlan>; staffWorkers?: Record<string, ActiveStaffWorker[]>; steeringStates: Record<string, "queued" | "applied" | "unconfirmed">;
  decisionUi: Record<string, DecisionUiState>; activeThreadId: string | null; newDraftMode?: boolean; newDraftId?: string | null; newDraftReqId?: string | null; onSelectThread: (threadId: string | null) => void;
  messages: DeskMessage[]; earlierLoadSeq: number; hasMoreMessages: boolean; loadingEarlier: boolean; onLoadEarlierMessages: () => Promise<void>;
  acceptedSends?: Array<{ requestId: string; clientSendId: string; threadId: string | null; text: string; createdAt: number }>;
  draft: string; setDraft: (v: string) => void; onReplaceDraft?: (v: string) => void; attachedFiles: FileItem[];
  onRemoveAttachment: (token: string) => void; onUploadAndAttach: (file: File) => Promise<boolean>;
  onUploadAndAttachBatch?: (files: File[]) => Promise<void>;
  onUploadFile: (file: File, opts?: { ephemeral?: boolean; signal?: AbortSignal }) => Promise<FileItem | null>;
  uploading: boolean; sending: boolean;
  onSend: (e?: React.FormEvent, opts?: {
    textOverride?: string; extraFiles?: FileItem[]; filesOverride?: FileItem[]; contentProvenance?: string;
    reasoningEffort?: string | null; targetThreadIdOverride?: string | null; forceNewDraft?: boolean;
    meetingRecovery?: MeetingRecoveryPayload;
  }) => Promise<boolean>;
  recoveredMeetings?: MeetingRecoveryPayload[];
  rejectedDrafts?: RejectedDraftRecord[];
  suppressedFailedIds?: Record<string, boolean>;
  deletedFileEvent?: { token: string; seq: number } | null;
  onDequeueRecoveredMeeting?: () => void;
  onDiscardMeetingAudio?: (opts: { recordingId?: string; token?: string; sourceRequestId?: string; removeWhole?: boolean }) => void;
  onDismissRecoveredMeeting?: (item: MeetingRecoveryPayload) => void;
  onDismissFailedRequest?: (reqId: string) => void;
  onRestoreFailedRequest?: (req: PendingRequest) => void;
  onNewThread: () => void; onRenameThread: (threadId: string, title: string) => Promise<boolean>;
  onDecideApproval: (d: PendingDecision, decision: "approve" | "deny", scope: ApprovalScope) => Promise<ApprovalResult>;
  onAnswerQuestion: (d: PendingDecision, answer: string, skip?: boolean, answers?: Record<string, unknown>) => Promise<boolean>;
  onResumeBrowser: (d: PendingDecision) => Promise<boolean>; onRefreshDesk: (decisionId?: string) => Promise<boolean>;
  onRememberMessage: (m: DeskMessage, onUndo?: () => void) => Promise<boolean>;
  onSaveMemoryNote: (line: string) => Promise<boolean>;
  onCancelOutbox: (outboxId: string) => Promise<void>;
  onThinkHarder: (replayMessageId: string, threadId: string, effort: EscalateReasoningEffort) => Promise<void>;
  onControlThread: (threadId: string, action: "pause" | "resume" | "stop") => Promise<void>;
  onStopStaffWorker?: (threadId: string, worker: ActiveStaffWorker) => Promise<void>;
  onOpenModels: () => void; onOpenRuntime: () => void; onUnlockVault: () => void; onRetryReadiness: () => void;
  onOpenUsage: () => void; onGoConnections: (tab?: "messaging" | "apps") => void; onGoMemory: () => void;
  onOpenPalette: () => void; onGoSchedule: () => void;
}

const STARTERS = ["Help me plan today", "Turn these notes into a checklist", "Remind me tomorrow morning", "Help me draft a message"];
const INACTIVE_RESP = new Set(["paused", "done", "cancelled", "completed"]);
const RECONNECT_RES = [
  /\b(authorization_required|reconnect_required|reconnect required|needs?\s+reconnect(?:ion)?|please\s+reconnect)\b/i,
  /\b(integration|connector|account|gmail|calendar|google\s+calendar|google\s+drive|github|mcp)\b[^\n]{0,48}\b(disconnected|not\s+connected|expired|revoked|unauthorized|re-?authenticate|re-?authorize|reconnect)\b/i,
  /\b(disconnected|not\s+connected)\b[^\n]{0,36}\b(integration|connector|account|gmail|calendar|drive|github|mcp)\b/i,
  /\boauth\b[^\n]{0,36}\b(expired|pending|required|reconnect)\b/i,
];

const briefDismissKey = (tenantId: string | undefined, dateLocal: string) => `yori_brief_dismissed:${tenantId || "default"}:${dateLocal}`;
const needsReconnect = (body: string) => Boolean(body) && RECONNECT_RES.some((re) => re.test(body));
const fmtElapsed = (sec: number) => { const n = Math.max(0, Math.floor(sec)); return `${Math.floor(n / 60)}:${String(n % 60).padStart(2, "0")}`; };
const fmtShortDate = (raw?: number | string | null) => formatShortDateTime(raw);
const greetingForNow = (name?: unknown) => {
  const hr = new Date().getHours(), s = hr < 12 ? "Good morning" : hr < 17 ? "Good afternoon" : "Good evening";
  const first = (typeof name === "string" ? name : "").trim().split(/\s+/)[0];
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
  activeThreadId, newDraftMode = false, newDraftId = null, newDraftReqId = null, onSelectThread, messages, earlierLoadSeq, hasMoreMessages, loadingEarlier, onLoadEarlierMessages,
  acceptedSends = [], draft, setDraft, onReplaceDraft, attachedFiles, onRemoveAttachment, onUploadAndAttach, onUploadAndAttachBatch, onUploadFile, uploading, sending, onSend,
  recoveredMeetings = [], rejectedDrafts = [], suppressedFailedIds = {}, deletedFileEvent = null, onDequeueRecoveredMeeting, onDiscardMeetingAudio, onDismissRecoveredMeeting, onDismissFailedRequest, onRestoreFailedRequest,
  onNewThread, onRenameThread,
  onDecideApproval, onAnswerQuestion, onResumeBrowser, onRefreshDesk, onRememberMessage, onSaveMemoryNote, onCancelOutbox, onThinkHarder,
  onControlThread, onStopStaffWorker, onOpenModels, onOpenRuntime, onUnlockVault, onRetryReadiness, onOpenUsage, onGoConnections, onGoMemory, onOpenPalette, onGoSchedule,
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
  const [copiedId, setCopiedId] = useState<string | null>(null);
  const [thinkingMsgId, setThinkingMsgId] = useState<string | null>(null);
  const [reasoningEffort, setReasoningEffort] = useState<string>("");
  const [threadQuery, setThreadQuery] = useState("");
  const [watchLiveTid, setWatchLiveTid] = useState<string | null>(null);
  const [renamingTid, setRenamingTid] = useState<string | null>(null);
  const [renameDraft, setRenameDraft] = useState("");
  const [renameBusy, setRenameBusy] = useState(false);
  const [onboardingDismissed, setOnboardingDismissed] = useState(() => { try { return localStorage.getItem("yori_onboard_dismissed") === "1"; } catch { return false; } });
  const [meetingMode, setMeetingMode] = useState(false);
  const [meetingNotes, setMeetingNotes] = useState("");
  const [meetingFinishing, setMeetingFinishing] = useState(false);
  const [meetingSizeWarn, setMeetingSizeWarn] = useState<string | null>(null);
  const [meetingPendingAudio, setMeetingPendingAudio] = useState<MeetingAudioRecord | null>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const meetingModeRef = useRef(false);
  const finishAwaitingRef = useRef(false);
  const meetingGenRef = useRef(0);
  const meetingAbortRef = useRef<AbortController | null>(null);
  const meetingOriginRef = useRef<{ threadId: string | null; isNewDraft: boolean } | null>(null);
  const activeRecoveredReqIdRef = useRef<string | undefined>(undefined);
  const meetingNotesRef = useRef(meetingNotes);
  const meetingPendingAudioRef = useRef(meetingPendingAudio);
  meetingModeRef.current = meetingMode;
  meetingNotesRef.current = meetingNotes;
  meetingPendingAudioRef.current = meetingPendingAudio;
  const maxFileBytes = overview?.limits?.max_file_bytes ?? 16 * 1024 * 1024;
  const ephemeralTtlMs = overview?.limits?.ephemeral_media_ttl_ms ?? 30 * 60 * 1000;

  const canRecordVoice = typeof window !== "undefined" && typeof MediaRecorder !== "undefined" && Boolean(navigator.mediaDevices?.getUserMedia);
  const [voiceState, setVoiceState] = useState<"idle" | "recording" | "preview">("idle");
  const [recordingPhase, setRecordingPhase] = useState<VoiceCapturePhase>("idle");
  const [voiceElapsedSec, setVoiceElapsedSec] = useState(0);
  const [voicePreview, setVoicePreview] = useState<{ url: string; file: File; durationSec: number } | null>(null);
  const [voiceError, setVoiceError] = useState<string | null>(null);
  const captureRef = useRef<VoiceCaptureController | null>(null);
  const previewUrlRef = useRef<string | null>(null);

  const hasActiveMeetingWork = meetingMode || meetingFinishing || voiceState !== "idle" || recordingPhase !== "idle"
    || Boolean(meetingPendingAudio) || Boolean(rustTrim(meetingNotes)) || Boolean(captureRef.current?.getFinalizing());

  useEffect(() => {
    if (!deletedFileEvent) return;
    setMeetingPendingAudio((prev) => (
      prev?.uploaded?.token === deletedFileEvent.token
        ? { ...prev, uploaded: undefined, uploadedAt: undefined }
        : prev
    ));
  }, [deletedFileEvent]);

  const streamRef = useRef<HTMLDivElement>(null), bottomRef = useRef<HTMLDivElement>(null), textareaRef = useRef<HTMLTextAreaElement>(null);
  const scrollAnchorRef = useRef<{ scrollHeight: number; scrollTop: number } | null>(null), prevNewestKeyRef = useRef("");

  const pendingRequests: PendingRequest[] = overview?.pending_requests || [];
  const pendingDecisions: PendingDecision[] = overview?.pending_decisions || [];
  const deliveries = overview?.deliveries || [], threads = overview?.threads || [];
  const activeLinks = (overview?.links || []).filter((l) => l.status === "active");
  const scopedPending = useMemo(() => {
    if (newDraftMode) return newDraftReqId ? pendingRequests.filter((r) => r.id === newDraftReqId) : [];
    return activeThreadId ? pendingRequests.filter((r) => r.thread_id === activeThreadId) : pendingRequests;
  }, [activeThreadId, newDraftMode, newDraftReqId, pendingRequests]);
  const scopedAccepted = useMemo(() => {
    if (newDraftMode) return newDraftReqId ? acceptedSends.filter((s) => s.requestId === newDraftReqId) : [];
    return activeThreadId ? acceptedSends.filter((s) => s.threadId === activeThreadId) : acceptedSends;
  }, [activeThreadId, newDraftMode, newDraftReqId, acceptedSends]);
  const visibleMessages = newDraftMode ? [] : messages;
  const activePending = useMemo(() => scopedPending.filter(isActivePendingRequest), [scopedPending]);
  const settledUnconfirmedSteers = useMemo(() => {
    const msgIds = new Set(visibleMessages.map((m) => m.id));
    return scopedPending.filter((r) => isSettledUnconfirmedSteer(r) && (!r.local_message_id || !msgIds.has(r.local_message_id)));
  }, [scopedPending, visibleMessages]);
  const failedRequests = useMemo(() => {
    const out: PendingRequest[] = [];
    const seen = new Set<string>();
    const isSuppressed = (id: string) => Boolean(suppressedFailedIds[id]);
    for (const r of scopedPending) {
      if ((r.admission_state === "rejected" || r.admission_state === "interrupted") && !isSuppressed(r.id)) {
        seen.add(r.id);
        out.push(r);
      }
    }
    for (const d of rejectedDrafts) {
      if (seen.has(d.id) || isSuppressed(d.id)) continue;
      const matches = newDraftMode
        ? Boolean((newDraftId && d.newDraftId === newDraftId) || (newDraftReqId && d.id === newDraftReqId))
        : (!activeThreadId ? true : d.threadId === activeThreadId);
      if (!matches) continue;
      seen.add(d.id);
      out.push({
        id: d.id, client_request_id: d.id, client_send_id: null, local_message_id: null,
        thread_id: d.threadId, text: d.text, admission_state: d.admissionState || "rejected",
        result_status: d.admissionState === "interrupted" ? "interrupted" : "rejected",
        error_detail: d.errorDetail, created_at: d.createdAt, updated_at: d.createdAt,
      });
    }
    return out;
  }, [activeThreadId, newDraftId, newDraftMode, newDraftReqId, rejectedDrafts, scopedPending, suppressedFailedIds]);
  const visiblePending = useMemo(() => {
    const msgIds = new Set(visibleMessages.map((m) => m.id));
    const reqIds = new Set(scopedPending.map((r) => r.id));
    const clientIds = new Set(scopedPending.map((r) => r.client_send_id).filter(Boolean));
    return [
      ...activePending.filter((r) => !r.local_message_id || !msgIds.has(r.local_message_id)),
      ...scopedAccepted.filter((s) => !reqIds.has(s.requestId) && !clientIds.has(s.clientSendId)).map((s) => ({
        id: s.requestId, client_request_id: s.requestId, client_send_id: s.clientSendId, local_message_id: null,
        thread_id: s.threadId, text: s.text, admission_state: "received", result_status: null, error_detail: null, created_at: s.createdAt, updated_at: s.createdAt,
      })),
    ];
  }, [activePending, scopedAccepted, visibleMessages, scopedPending]);
  const filteredThreads = useMemo(() => {
    const q = threadQuery.trim().toLowerCase();
    return q ? threads.filter((t) => (t.title || "").toLowerCase().includes(q) || channelLabel(t.channel_id).toLowerCase().includes(q)) : threads;
  }, [threads, threadQuery]);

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
  const isSteering = Boolean(!newDraftMode && (activeThread ? activeThread.state === "working" : threads.some((t) => t.state === "working")));
  const isWorking = isSteering || sending || activePending.length > 0 || scopedAccepted.length > 0;
  const visibleDecisions = useMemo(() => newDraftMode ? [] : activeThreadId ? pendingDecisions.filter((d) => d.thread_id === activeThreadId) : pendingDecisions, [activeThreadId, newDraftMode, pendingDecisions]);
  const visiblePlans = useMemo(() => {
    if (newDraftMode) return [];
    const entries = Object.values(livePlans).filter((p) => !p.cleared && Array.isArray(p.steps) && p.steps.length > 0);
    return activeThreadId ? entries.filter((p) => p.thread_id === activeThreadId) : entries;
  }, [activeThreadId, livePlans, newDraftMode]);
  useEffect(() => { if (newDraftMode) setTimeout(() => textareaRef.current?.focus(), 20); }, [newDraftMode]);

  const nextAction = readiness?.next_action;
  const needsSetup = Boolean(readiness && nextAction !== "ready" && nextAction !== "unknown");
  const isRuntimeBlocked = nextAction === "setup_runtime" || nextAction === "check_runtime" || nextAction === "update_runtime_credentials";
  const isVaultBlocked = nextAction === "unlock_vault";
  const isModelBlocked = nextAction === "configure_model" || nextAction === "choose_model";
  const canSubmit = Boolean(!uploading && !newDraftReqId && (rustTrim(draft) || attachedFiles.length));
  const supportedEfforts = readiness?.chat?.supported_reasoning_efforts || [];
  const escalateEffort: EscalateReasoningEffort | null = supportedEfforts.includes("high") ? "high" : supportedEfforts.includes("xhigh") ? "xhigh" : null;
  const effectiveEffort = reasoningEffort && supportedEfforts.includes(reasoningEffort) ? reasoningEffort : null;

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
  useEffect(() => { const el = textareaRef.current; if (el) { el.style.height = "auto"; el.style.height = `${Math.min(el.scrollHeight, 180)}px`; } }, [draft, meetingNotes, meetingMode]);

  const revokeUrl = () => { if (previewUrlRef.current) { URL.revokeObjectURL(previewUrlRef.current); previewUrlRef.current = null; } };

  useEffect(() => {
    // Construct a fresh controller per effect setup so React StrictMode dev double-mount never leaves a permanently disposed instance.
    const cap = new VoiceCaptureController();
    captureRef.current = cap;
    return () => { cap.dispose(); revokeUrl(); };
  }, []);

  const startVoice = async (forMeeting = false) => {
    const cap = captureRef.current;
    if (
      !cap
      || !canRecordVoice
      || voiceState !== "idle"
      || cap.isBusy()
      || meetingFinishing
      || Boolean(meetingPendingAudioRef.current)
      || (!forMeeting && meetingModeRef.current)
    ) return;
    setVoiceError(null); setMeetingSizeWarn(null); revokeUrl(); setVoicePreview(null);
    const picked = pickVoiceMime();
    const startMeetingGen = meetingGenRef.current;
    await cap.start({
      forMeeting,
      maxFileBytes,
      pickedMime: picked,
      getPrefix: () => (meetingModeRef.current || finishAwaitingRef.current ? "meeting-audio" : "voice-note"),
      getUserMedia: () => navigator.mediaDevices.getUserMedia({ audio: true }),
      createRecorder: (stream) => {
        const ms = stream as unknown as MediaStream;
        const recOpts: MediaRecorderOptions = { audioBitsPerSecond: 32_000, ...(picked.mimeType ? { mimeType: picked.mimeType } : {}) };
        try { return new MediaRecorder(ms, recOpts); }
        catch { return picked.mimeType ? new MediaRecorder(ms, { mimeType: picked.mimeType }) : new MediaRecorder(ms); }
      },
      onPhase: (phase) => {
        setRecordingPhase(phase);
        if (phase === "recording") setVoiceState("recording");
      },
      onElapsed: (sec) => setVoiceElapsedSec(sec),
      onSizeWarn: (msg) => setMeetingSizeWarn(msg),
      onFinished: (res, isCurrentGen) => {
        const awaitedByFinish = finishAwaitingRef.current && startMeetingGen === meetingGenRef.current;
        if (res.cancelled || awaitedByFinish) {
          if (isCurrentGen || awaitedByFinish) { setVoiceState("idle"); setVoiceElapsedSec(0); }
          return;
        }
        if (res.failed) {
          if (!isCurrentGen) return;
          setVoiceState("idle"); setVoiceElapsedSec(0);
          if (meetingModeRef.current && startMeetingGen === meetingGenRef.current && res.file) {
            const origin = meetingOriginRef.current || { threadId: activeThreadId, isNewDraft: newDraftMode };
            setMeetingPendingAudio({ recordingId: res.recordingId, file: res.file, origin });
            setVoiceError("Microphone stopped unexpectedly — captured audio is preserved below so you can Retry or Download.");
            return;
          }
          setVoiceError(res.file ? "Voice recording stopped unexpectedly." : "No audio was captured.");
          return;
        }
        if (meetingModeRef.current && startMeetingGen === meetingGenRef.current && res.file) {
          const origin = meetingOriginRef.current || { threadId: activeThreadId, isNewDraft: newDraftMode };
          setVoiceState("idle"); setVoiceElapsedSec(0);
          setMeetingPendingAudio({ recordingId: res.recordingId, file: res.file, origin });
          return;
        }
        if (forMeeting || !res.file || !res.blob) {
          if (isCurrentGen) { setVoiceState("idle"); setVoiceElapsedSec(0); }
          return;
        }
        const url = URL.createObjectURL(res.blob);
        revokeUrl(); previewUrlRef.current = url;
        setVoicePreview({ url, file: res.file, durationSec: res.durationSec });
        setVoiceState("preview");
      },
      onError: (err: any) => {
        setVoiceState("idle"); setVoiceElapsedSec(0);
        const n = err?.name || "";
        setVoiceError(n === "NotAllowedError" || n === "PermissionDeniedError" ? "Microphone permission was denied in your browser." : n === "NotFoundError" ? "No microphone was found on this device." : err?.message || "Could not start microphone recording.");
      },
    });
  };

  const stopVoice = (cancel: boolean) => {
    captureRef.current?.stop(cancel);
    if (cancel) {
      setRecordingPhase("idle");
      setVoiceState("idle");
      setVoiceElapsedSec(0);
    } else if (!captureRef.current?.getFinalizing()) {
      setRecordingPhase("idle");
      setVoiceState("idle");
    }
  };

  const loadRecoveredMeeting = (item: MeetingRecoveryPayload) => {
    meetingGenRef.current += 1;
    meetingAbortRef.current?.abort();
    meetingAbortRef.current = null;
    stopVoice(true);
    meetingOriginRef.current = item.origin;
    activeRecoveredReqIdRef.current = item.sourceRequestId;
    setMeetingMode(true);
    setMeetingNotes(item.notes);
    setMeetingPendingAudio(item.audio);
    setMeetingSizeWarn(null);
    setMeetingFinishing(false);
    setVoiceError(item.error || "Meeting synthesis could not be started — your recording and notes are restored below.");
    onDequeueRecoveredMeeting?.();
  };

  useEffect(() => {
    if (!recoveredMeetings.length || hasActiveMeetingWork) return;
    loadRecoveredMeeting(recoveredMeetings[0]);
  }, [hasActiveMeetingWork, recoveredMeetings]);

  const discardPreview = () => { revokeUrl(); setVoicePreview(null); setVoiceState("idle"); setVoiceElapsedSec(0); };
  const attachPreview = async () => {
    if (!voicePreview || uploading) return;
    const ok = await onUploadAndAttach(voicePreview.file);
    if (ok) discardPreview();
    else setVoiceError("Voice note upload failed — your recording is preserved below so you can retry.");
  };

  const downloadFile = (f?: File | null) => {
    if (!f) return;
    const url = URL.createObjectURL(f);
    const a = document.createElement("a");
    a.href = url; a.download = f.name;
    document.body.appendChild(a); a.click(); a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };

  const downloadMeetingAudio = () => downloadFile(meetingPendingAudio?.file);

  const discardMeetingAudio = (discardWholeMeeting = false) => {
    const recId = meetingPendingAudioRef.current?.recordingId;
    const tok = meetingPendingAudioRef.current?.uploaded?.token;
    const srcReqId = discardWholeMeeting ? activeRecoveredReqIdRef.current : undefined;
    meetingPendingAudioRef.current = null;
    setMeetingPendingAudio(null);
    setMeetingSizeWarn(null);
    onDiscardMeetingAudio?.({ recordingId: recId, token: tok, sourceRequestId: srcReqId, removeWhole: discardWholeMeeting });
    if (tok) void apiSend(`/api/desk/files/${encodeURIComponent(tok)}`, "DELETE").catch(() => {});
  };

  const cancelMeetingMode = (confirmFirst = true) => {
    if (meetingFinishing) return;
    if (confirmFirst && (voiceState === "recording" || meetingPendingAudio || rustTrim(meetingNotes))
      && !window.confirm("Discard active meeting recording/notes and close Meeting Notepad?")) {
      return;
    }
    meetingGenRef.current += 1;
    meetingAbortRef.current?.abort();
    meetingAbortRef.current = null;
    meetingOriginRef.current = null;
    stopVoice(true);
    discardMeetingAudio(true);
    activeRecoveredReqIdRef.current = undefined;
    setMeetingNotes("");
    setMeetingSizeWarn(null);
    setMeetingFinishing(false);
    setMeetingMode(false);
  };

  const toggleMeetingMode = async () => {
    if (meetingMode) {
      cancelMeetingMode(true);
      return;
    }
    meetingGenRef.current += 1;
    meetingOriginRef.current = { threadId: activeThreadId, isNewDraft: newDraftMode };
    activeRecoveredReqIdRef.current = undefined;
    meetingPendingAudioRef.current = null;
    setMeetingPendingAudio(null);
    setMeetingNotes("");
    setMeetingSizeWarn(null);
    setMeetingMode(true);
    setTimeout(() => textareaRef.current?.focus(), 20);
    if (canRecordVoice && voiceState === "idle" && recordingPhase === "idle") {
      await startVoice(true);
    }
  };

  const finishMeetingScratchpad = async () => {
    if (meetingFinishing || sending || uploading) return;
    // Cancel any in-flight microphone acquisition before submitting notes-only so a mic never activates after close.
    if (captureRef.current?.getPhase() === "acquiring") {
      stopVoice(true);
    }
    const gen = meetingGenRef.current;
    const origin = meetingPendingAudioRef.current?.origin || meetingOriginRef.current || { threadId: activeThreadId, isNewDraft: newDraftMode };
    const ctrl = new AbortController();
    meetingAbortRef.current = ctrl;
    setMeetingFinishing(true);
    setVoiceError(null);
    try {
      let recordingId: string = meetingPendingAudioRef.current?.recordingId || `mrec-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      let audioFile: File | null = meetingPendingAudioRef.current?.file || null;
      let uploadedAudio: FileItem | undefined = meetingPendingAudioRef.current?.uploaded;
      let uploadedAt: number | undefined = meetingPendingAudioRef.current?.uploadedAt;
      const waitFinal = captureRef.current?.getFinalizing() ?? null;
      if (!audioFile && waitFinal) {
        finishAwaitingRef.current = true;
        try {
          if (captureRef.current?.hasActiveRecorder()) {
            stopVoice(false);
          }
          const stopRes = await waitFinal;
          if (gen !== meetingGenRef.current || ctrl.signal.aborted) return;
          if (stopRes.recordingId) recordingId = stopRes.recordingId;
          if (stopRes.failed) {
            if (stopRes.file) {
              setMeetingPendingAudio({ recordingId, file: stopRes.file, origin });
              setVoiceError("Microphone stopped unexpectedly while finishing — captured audio and notes are preserved below so you can Retry or Download.");
            } else {
              setVoiceError("No audio was captured from the microphone — your notes are preserved below so you can Retry or Finish with notes only.");
            }
            return;
          }
          audioFile = stopRes.file;
        } finally {
          finishAwaitingRef.current = false;
        }
      }
      if (gen !== meetingGenRef.current || ctrl.signal.aborted) return;
      const extraFiles: FileItem[] = [];
      if (audioFile) {
        if (audioFile.size > maxFileBytes) {
          setMeetingPendingAudio({ recordingId, file: audioFile, origin });
          setVoiceError(`Recording (${(audioFile.size / 1048576).toFixed(1)} MB) exceeds the ${(maxFileBytes / 1048576).toFixed(0)} MB limit — download the audio below so you don't lose it.`);
          return;
        }
        const expired = Boolean(uploadedAudio && uploadedAt && (Date.now() - uploadedAt > ephemeralTtlMs - 60_000));
        if (!uploadedAudio || expired) {
          const up = await onUploadFile(audioFile, { ephemeral: true, signal: ctrl.signal });
          if (gen !== meetingGenRef.current || ctrl.signal.aborted) {
            if (up?.token) void apiSend(`/api/desk/files/${encodeURIComponent(up.token)}`, "DELETE").catch(() => {});
            return;
          }
          if (!up) {
            setMeetingPendingAudio({ recordingId, file: audioFile, origin });
            setVoiceError("Meeting audio upload failed — your recording is preserved below so you can Retry, Download, or Discard.");
            return;
          }
          uploadedAudio = up;
          uploadedAt = Date.now();
        }
        setMeetingPendingAudio({ recordingId, file: audioFile, uploaded: uploadedAudio, uploadedAt, origin });
        extraFiles.push(uploadedAudio);
      }
      if (gen !== meetingGenRef.current || ctrl.signal.aborted) return;
      const submittedNotes = meetingNotesRef.current;
      const anchors = rustTrim(submittedNotes);
      if (!anchors && !extraFiles.length) {
        setVoiceError("Add notes or record audio before synthesizing.");
        return;
      }
      const synthPrompt = anchors
        ? `Synthesize concise meeting notes, decisions, and action items anchored around my notes below (expand with audio context; do not send external messages without approval):\n\n${anchors}`
        : "Synthesize concise meeting notes, key decisions, and action items from this meeting audio (do not send external messages without approval).";
      const ok = await onSend(undefined, {
        textOverride: synthPrompt,
        filesOverride: extraFiles,
        reasoningEffort: effectiveEffort,
        targetThreadIdOverride: origin.threadId,
        forceNewDraft: origin.isNewDraft,
        meetingRecovery: {
          sourceRequestId: activeRecoveredReqIdRef.current,
          notes: submittedNotes,
          audio: audioFile ? { recordingId, file: audioFile, uploaded: uploadedAudio, uploadedAt, origin } : null,
          origin,
        },
      });
      if (gen !== meetingGenRef.current) return;
      if (ok) {
        const latestAudio = meetingPendingAudioRef.current?.file || null;
        if (!latestAudio || latestAudio === audioFile) {
          meetingPendingAudioRef.current = null;
          setMeetingPendingAudio(null);
          if (meetingNotesRef.current === submittedNotes) setMeetingNotes("");
          setMeetingSizeWarn(null);
          meetingOriginRef.current = null;
          activeRecoveredReqIdRef.current = undefined;
          setMeetingMode(false);
        }
      } else {
        setVoiceError("Could not send meeting synthesis — your recording and notes are preserved so you can Retry, Download, or Discard.");
      }
    } finally {
      if (meetingAbortRef.current === ctrl) meetingAbortRef.current = null;
      if (gen === meetingGenRef.current) setMeetingFinishing(false);
    }
  };
  const startRename = (tid: string, currentTitle: string) => { setRenamingTid(tid); setRenameDraft(currentTitle || ""); };
  const submitRename = async (e?: React.FormEvent) => {
    e?.preventDefault();
    if (!renamingTid || renameBusy || !renameDraft.trim()) return;
    setRenameBusy(true);
    try { if (await onRenameThread(renamingTid, renameDraft.trim())) setRenamingTid(null); } finally { setRenameBusy(false); }
  };
  const renderRenameForm = (compact: boolean) => (
    <form className="row" style={{ gap: compact ? 4 : 6, flex: compact ? undefined : 1, maxWidth: compact ? undefined : 360, flexWrap: "nowrap" }} onSubmit={(e) => void submitRename(e)}>
      <input value={renameDraft} onChange={(e) => setRenameDraft(e.target.value)} maxLength={120} autoFocus aria-label="Conversation title" style={{ padding: compact ? "4px 7px" : "4px 8px", fontSize: compact ? 12.5 : 13 }} onKeyDown={(e) => { if (e.key === "Escape") setRenamingTid(null); }} />
      <button type="submit" className="btn primary sm" disabled={renameBusy || !renameDraft.trim()}>{compact ? <Check size={12} /> : "Save"}</button>
      <button type="button" className="btn ghost sm" onClick={() => setRenamingTid(null)}>{compact ? <X size={12} /> : "Cancel"}</button>
    </form>
  );
  const copyReply = (m: DeskMessage) => {
    if (!m.body || !navigator.clipboard?.writeText) return;
    void navigator.clipboard.writeText(m.body).then(() => { setCopiedId(m.id); setTimeout(() => setCopiedId((c) => (c === m.id ? null : c)), 1800); }).catch(() => {});
  };
  const handleLoadEarlier = () => { const el = streamRef.current; if (el) scrollAnchorRef.current = { scrollHeight: el.scrollHeight, scrollTop: el.scrollTop }; void onLoadEarlierMessages(); };
  const recordSettled = (o: DecisionOutcome) => setSettledOutcomes((p) => [...p.filter((x) => x.id !== o.id).slice(-3), o]);
  const openInspectorTo = (tab: InspectorTab) => { setInspectorTab(tab); if (window.innerWidth <= 1200) setInspectorOpen(true); };
  const renderDecision = (d: PendingDecision, variant: "inline" | "inspector") => (
    <DecisionCard key={`${d.id}:${d.meta?.parked_occ || ""}`} decision={d} kagehaUrl={overview?.tenant.kageha_url} variant={variant} uiState={decisionUi[d.id]}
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
            <div className="between" style={{ marginBottom: 8 }}>
              <span className="inspector-title" style={{ padding: 0 }}>Conversations</span>
              <button type="button" className="btn ghost sm" onClick={() => { void onNewThread(); setInspectorOpen(false); }}><Plus size={12} /> New</button>
            </div>
            {threads.length > 4 && (
              <div style={{ position: "relative", marginBottom: 8 }}>
                <Search size={12} style={{ position: "absolute", left: 9, top: "50%", transform: "translateY(-50%)", color: "var(--ink-tertiary)" }} />
                <input value={threadQuery} onChange={(e) => setThreadQuery(e.target.value)} placeholder="Filter conversations…" aria-label="Filter conversations" style={{ padding: "5px 8px 5px 26px", fontSize: 12 }} />
              </div>
            )}
            {!filteredThreads.length && !activeResponsibilities.length && !extraInboxActive.length ? (
              <div className="muted" style={{ fontSize: 12.5 }}>{threads.length ? "No conversations match your filter." : "Quiet right now. Start a conversation to give Yori a task."}</div>
            ) : (
              <div className="stack" style={{ gap: 0 }}>
                {filteredThreads.map((t) => {
                  const selected = activeThreadId === t.id;
                  const editing = renamingTid === t.id;
                  return (
                    <div className={`list-item thread-row ${selected ? "selected" : ""}`} key={t.id}>
                      {editing ? renderRenameForm(true) : (
                        <>
                          <div className="between" style={{ marginBottom: 4 }}>
                            <button type="button" className="thread-pick-btn" onClick={() => { onSelectThread(selected ? null : t.id); setInspectorOpen(false); }} title={selected ? "Show all conversations" : "Open this conversation"}>{t.title || "Active Thread"}</button>
                            <span className={`pill ${t.state === "working" ? "accent" : t.state === "waiting" ? "warn" : ""}`}>{t.state}</span>
                          </div>
                          <div className="between">
                            <span className="subtle tabular">{channelLabel(t.channel_id)}{t.last_context_tokens ? ` · ${formatTokens(t.last_context_tokens)} ctx` : ""}</span>
                            <div className="row" style={{ gap: 2 }}>
                              <button type="button" className="btn ghost icon-only" title="Rename conversation" aria-label={`Rename ${t.title || "conversation"}`} onClick={() => startRename(t.id, t.title || "")}><Pencil size={12} /></button>
                              <button type="button" className="btn ghost icon-only" title={t.state === "paused" ? "Resume thread" : "Pause thread"} onClick={() => onControlThread(t.id, t.state === "paused" ? "resume" : "pause")}>{t.state === "paused" ? <Play size={13} /> : <Pause size={13} />}</button>
                              <button type="button" className="btn ghost icon-only" title="Stop thread" onClick={() => onControlThread(t.id, "stop")}><Square size={12} /></button>
                            </div>
                          </div>
                        </>
                      )}
                    </div>
                  );
                })}
                {activeResponsibilities.map((r: any) => {
                  const rawState = String(r.state || r.status || "active");
                  const tone = /fail|err|unconfirm|blocked/i.test(rawState) ? "warn" : /done|verif|complet/i.test(rawState) ? "ok" : "accent";
                  const evidence = [r.last_evidence, r.summary, r.detail].find((v): v is string => typeof v === "string" && Boolean(v.trim()))?.trim();
                  return <InboxRow key={r.id} title={r.title} badge={rawState} badgeTone={tone} meta={<><Clock size={11} style={{ verticalAlign: "-1px", marginRight: 4 }} />{r.wakeup_at ? `Next check ${fmtShortDate(r.wakeup_at)}` : "Watching for events"}</>} sub={evidence} />;
                })}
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
              {activeLinks.length > 0 ? <span>{activeLinks.length} verified channel{activeLinks.length > 1 ? "s" : ""}</span> : <button type="button" className="btn ghost sm" style={{ padding: "1px 6px", fontSize: 12 }} onClick={() => onGoConnections("messaging")}>Optional: Connect phone / messaging</button>}
              {activeModel && <><span>·</span><span className="mono" style={{ fontSize: 11.5 }} title={activeModel}>{friendlyModelName(activeModel)}</span></>}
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
          <div className="row" style={{ gap: 6, flexShrink: 0 }}>
            <button type="button" className="btn sm" onClick={() => void onNewThread()} title="Start a fresh conversation"><Plus size={14} /> New</button>
            <button type="button" className="btn sm inspector-toggle-btn" onClick={() => setInspectorOpen(true)}>
              <PanelRight size={15} /> Activity{needsYouCount > 0 && <span className="pill warn" style={{ padding: "1px 6px" }}>{needsYouCount}</span>}
            </button>
          </div>
        </div>

        {newDraftMode && !activeThreadId && (
          <div className="thread-filter-bar" role="region" aria-label="New conversation">
            <div className="row" style={{ gap: 8, minWidth: 0, flex: 1 }}>
              <strong style={{ fontSize: 13 }}>New conversation</strong>
              <span className="subtle">Pick a starter or type below</span>
            </div>
            <button type="button" className="btn sm" onClick={() => onSelectThread(null)}>All <X size={12} /></button>
          </div>
        )}

        {activeThreadId && (
          <div className="thread-filter-bar" role="region" aria-label="Active thread filter">
            <div className="row" style={{ gap: 8, minWidth: 0, flex: 1 }}>
              <span className="subtle" style={{ fontWeight: 600 }}>Conversation:</span>
              {renamingTid === activeThreadId ? renderRenameForm(false) : (
                <>
                  <strong style={{ fontSize: 13, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{activeThread?.title || activeThreadId}</strong>
                  <button type="button" className="btn ghost sm" style={{ padding: "2px 6px" }} title="Rename conversation" aria-label="Rename conversation" onClick={() => startRename(activeThreadId, activeThread?.title || "")}><Pencil size={12} /> Rename</button>
                </>
              )}
              {activeThread?.state && <span className={`pill ${activeThread.state === "working" ? "accent" : activeThread.state === "waiting" ? "warn" : ""}`}>{activeThread.state}</span>}
            </div>
            <div className="row" style={{ gap: 6 }}>
              {activeThread && kagehaReachable && (
                <button
                  type="button"
                  className={`btn ghost sm ${watchLiveTid === activeThread.id ? "active" : ""}`}
                  onClick={() => setWatchLiveTid((cur) => (cur === activeThread.id ? null : activeThread.id))}
                  title="Watch this conversation's live browser viewport"
                >
                  <Eye size={12} /> {watchLiveTid === activeThread.id ? "Hide Live" : "Watch Live"}
                </button>
              )}
              {activeThread && <>
                <button type="button" className="btn ghost sm" onClick={() => onControlThread(activeThread.id, activeThread.state === "paused" ? "resume" : "pause")}>{activeThread.state === "paused" ? <><Play size={12} /> Resume</> : <><Pause size={12} /> Pause</>}</button>
                <button type="button" className="btn ghost sm" onClick={() => onControlThread(activeThread.id, "stop")}><Square size={11} /> Stop</button>
              </>}
              <button type="button" className="btn sm" onClick={() => onSelectThread(null)}>All <X size={12} /></button>
            </div>
          </div>
        )}

        {activeThreadId && watchLiveTid === activeThreadId && kagehaReachable && (
          <LiveBrowserDrawer
            threadId={activeThreadId}
            threadTitle={activeThread?.title}
            onClose={() => setWatchLiveTid(null)}
            onHandedBack={() => { void onRefreshDesk(); }}
          />
        )}

        {!newDraftMode && hasMorningBrief && morningBrief && (
          <div className="morning-brief-dock">
            <MorningBriefDeck
              brief={morningBrief}
              dismissed={!showMorningBrief}
              onDismiss={dismissBrief}
              onReopen={reopenBrief}
              onFollowUp={(prompt) => { (onReplaceDraft || setDraft)(prompt); textareaRef.current?.focus(); }}
              onSaveMemoryNote={onSaveMemoryNote}
            />
          </div>
        )}

        <div className="desk-stream" ref={streamRef}>
          <div className="desk-stream-inner">
            {!newDraftMode && hasMoreMessages && <div className="load-earlier-wrap"><button type="button" className="btn sm" disabled={loadingEarlier} onClick={handleLoadEarlier}>{loadingEarlier ? "Loading earlier messages…" : "Load earlier messages"}</button></div>}

            {!visibleMessages.length && !visiblePending.length && !visibleDecisions.length && !visiblePlans.length ? (
              <div className="empty-studio">
                <YoriMark size={44} />
                <div><h2 style={{ margin: "0 0 6px", fontFamily: "var(--font-editorial)", fontSize: 22, fontWeight: 500 }}>{emptySpec.title}</h2><p className="muted" style={{ margin: 0 }}>{emptySpec.desc}</p></div>
                {emptySpec.actions ? <div className="row" style={{ gap: 10 }}>{emptySpec.actions}</div> : (
                  <>
                    <div className="aha-grid">
                      <button type="button" className="aha-tile" onClick={() => { (onReplaceDraft || setDraft)("Extract dates, tasks, or key details from this screenshot."); fileInputRef.current?.click(); }}>
                        <Image size={16} />
                        <div><strong>Drop a screenshot</strong><div className="subtle">Extract dates, tasks, or receipts</div></div>
                      </button>
                      <button
                        type="button"
                        className="aha-tile"
                        disabled={meetingMode || meetingFinishing || Boolean(meetingPendingAudio) || voiceState !== "idle" || recordingPhase !== "idle"}
                        onClick={() => { if (canRecordVoice) void startVoice(); else fileInputRef.current?.click(); }}
                      >
                        <Mic size={16} />
                        <div><strong>{canRecordVoice ? "Record a voice note" : "Attach audio"}</strong><div className="subtle">Hands-free capture or meeting notepad</div></div>
                      </button>
                      <button type="button" className="aha-tile" onClick={onOpenPalette}>
                        <Command size={16} />
                        <div><strong>Search everywhere</strong><div className="subtle">Instant cross-channel search (<kbd>⌘K</kbd>)</div></div>
                      </button>
                      <button type="button" className="aha-tile" onClick={onGoSchedule}>
                        <CalendarClock size={16} />
                        <div><strong>Browse routines</strong><div className="subtle">Morning Brief, price watch &amp; inbox triage</div></div>
                      </button>
                    </div>
                    <div className="starter-grid">{STARTERS.map((s) => <button key={s} type="button" className="starter-chip" onClick={() => { (onReplaceDraft || setDraft)(s); textareaRef.current?.focus(); }}>{s}</button>)}</div>
                    {!onboardingDismissed && (!(typeof profile.name === "string" && profile.name.trim()) || activeLinks.length === 0) && (
                      <div className="subcard between" style={{ width: "min(560px, 100%)", textAlign: "left", gap: 8 }}>
                        <div className="row" style={{ gap: 6, flexWrap: "wrap", fontSize: 12.5 }}>
                          <strong>Make Yori yours:</strong>
                          {!(typeof profile.name === "string" && profile.name.trim()) && <button type="button" className="btn ghost sm" onClick={onGoMemory}>Add your name</button>}
                          {activeLinks.length === 0 && <button type="button" className="btn ghost sm" onClick={() => onGoConnections("messaging")}>Connect Telegram / iMessage</button>}
                        </div>
                        <button type="button" className="btn ghost icon-only" aria-label="Dismiss setup tips" onClick={() => { setOnboardingDismissed(true); try { localStorage.setItem("yori_onboard_dismissed", "1"); } catch {} }}><X size={13} /></button>
                      </div>
                    )}
                  </>
                )}
              </div>
            ) : (
              <>
                {visibleMessages.map((m, idx) => {
                  const bucket = dayBucket(m.created_at), showDate = bucket !== (idx > 0 ? dayBucket(visibleMessages[idx - 1].created_at) : null);
                  const isOwner = m.direction === "in", proofOpen = expandedMsgProof === m.id;
                  const proof = m.delivery_state ? proofMeta(m.delivery_state, m.delivery_channel || m.channel_id) : null;
                  const mediaItems = Array.isArray(m.media)
                    ? m.media.filter((i): i is NonNullable<typeof i> => Boolean(i && typeof i === "object"))
                    : [];
                  const msgUntrustedKind = m.provenance === "unverified" ? "unverified"
                    : (m.provenance === "owner_forwarded" || mediaItems.some((i) => i.provenance === "owner_forwarded" || i.provenance === "share_target")) ? "owner_forwarded"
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
                            {mediaItems.length > 0 && (
                              <div className="msg-media">
                                {mediaItems.map((item, mi) => {
                                  if (item.ephemeral_burned === true) {
                                    const burnedTime = item.burned_at ? new Date(toMs(item.burned_at)).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }) : null;
                                    return (
                                      <span key={mi} className="burned-audio-pill" title={burnedTime ? `Deleted from disk at ${burnedTime}` : "Deleted from disk after processing"}>
                                        <Flame size={12} /> Recording deleted after processing{burnedTime ? ` · ${burnedTime}` : ""}
                                      </span>
                                    );
                                  }
                                  const src = item.desk_url || (item.token ? `/api/desk/files/${item.token}` : item.url || "");
                                  if (!src) return null;
                                  const name = item.filename || item.name || "attachment", mime = (item.mime_type || "").toLowerCase(), lower = name.toLowerCase();
                                  if (mime.startsWith("image/") || /\.(png|jpe?g|webp|gif)$/.test(lower)) return <img key={mi} className="msg-thumb" src={src} alt={name} loading="lazy" onClick={() => setLightbox({ src, name })} />;
                                  if (mime.startsWith("audio/") || (!mime.startsWith("video/") && /\.(mp3|wav|m4a|ogg|oga|opus|aac|flac)$/.test(lower))) {
                                    return (
                                      <div key={mi} className="stack" style={{ gap: 4 }}>
                                        <audio className="msg-audio" controls preload="metadata" src={src} />
                                        {item.ephemeral_audio && <span className="subtle" style={{ fontSize: 11 }}>Temporary · deleted after processing</span>}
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
                            {!isOwner && m.body?.trim() && <button type="button" className={`msg-action-btn ${copiedId === m.id ? "done" : ""}`} title="Copy message" onClick={() => copyReply(m)}>{copiedId === m.id ? <><Check size={11} /> Copied</> : <><Copy size={11} /> Copy</>}</button>}
                            {kagehaReachable && m.body?.trim() && <button type="button" className={`msg-action-btn ${rememberedIds[m.id] ? "done" : ""}`} disabled={rememberingId !== null} title="Save a concise note to memory" onClick={() => void handleRemember(m)}>{rememberedIds[m.id] ? <><Check size={11} /> Remembered</> : <><BookmarkPlus size={11} /> {rememberingId === m.id ? "Saving…" : "Remember"}</>}</button>}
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
                    <div className="chat-bubble" style={{ opacity: 0.85 }}><div style={{ whiteSpace: "pre-wrap" }}>{req.text.replace(/^\/new\s+/i, "")}</div></div>
                    <div className="chat-meta tabular"><span>Desk</span><span>·</span><span>{req.admission_state === "uncertain" ? "Reconciling…" : "Queued…"}</span>{steeringTag(steeringStates[req.id] || null)}</div>
                  </div></div>
                ))}
                {settledUnconfirmedSteers.map((req) => (
                  <div className="chat-row in" key={req.id}><div className="chat-bubble-wrap">
                    <div className="chat-bubble" style={{ opacity: 0.85 }}><div style={{ whiteSpace: "pre-wrap" }}>{req.text.replace(/^\/new\s+/i, "")}</div></div>
                    <div className="chat-meta tabular"><span>Desk</span><span>·</span>{steeringTag("unconfirmed")}</div>
                  </div></div>
                ))}
              </>
            )}

            {visiblePlans.map((plan) => <LivePlanCard key={`${plan.thread_id}:${plan.turn_id}`} plan={plan} threadTitle={!activeThreadId ? threads.find((t) => t.id === plan.thread_id)?.title : undefined} />)}
            {!newDraftMode && Object.entries(staffWorkers)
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
            {failedRequests.map((req) => {
              const isInterrupted = req.admission_state === "interrupted";
              const strippedReqText = (req.text || "").trimStart().replace(/^\/new\s+/i, "");
              const meetingNotesText = req.is_meeting
                ? strippedReqText.replace(/^Synthesize concise meeting notes[^\n]*:\n\n/i, "").trim()
                : "";
              const hasTypedMeetingNotes = Boolean(req.is_meeting && meetingNotesText && !/^Synthesize concise meeting notes/i.test(meetingNotesText));
              return (
                <div className="subcard between" role="alert" key={req.id} style={{ borderColor: "var(--warn)", gap: 10 }}>
                  <div className="row" style={{ gap: 8, minWidth: 0 }}>
                    <AlertTriangle size={15} style={{ color: "var(--warn)", flexShrink: 0 }} />
                    <div style={{ fontSize: 13, minWidth: 0 }}>
                      <strong>{isInterrupted ? "Action interrupted (unconfirmed):" : req.is_meeting ? "Meeting synthesis could not be completed (any unsaved recording is unavailable after reload):" : "Message could not be completed:"}</strong>{" "}
                      {req.error_detail || "Runtime error"}
                      {hasTypedMeetingNotes && (
                        <div className="subtle" style={{ marginTop: 4, whiteSpace: "pre-wrap", maxHeight: 72, overflow: "auto" }}>{meetingNotesText}</div>
                      )}
                    </div>
                  </div>
                  <div className="row" style={{ gap: 6, flexShrink: 0 }}>
                    {!req.is_meeting && !isInterrupted && (
                      <button type="button" className="btn sm" onClick={() => { if (onRestoreFailedRequest) onRestoreFailedRequest(req); else setDraft(req.text); textareaRef.current?.focus(); }}>Restore Draft</button>
                    )}
                    {hasTypedMeetingNotes && (
                      <button type="button" className="btn sm" onClick={() => { void navigator.clipboard?.writeText(meetingNotesText).catch(() => {}); }}><Copy size={12} /> Copy Notes</button>
                    )}
                    <button type="button" className="btn ghost icon-only" aria-label="Dismiss failed draft" onClick={() => onDismissFailedRequest?.(req.id)}><X size={13} /></button>
                  </div>
                </div>
              );
            })}
            {isWorking && <div className="chat-row out"><div className="chat-avatar"><YoriMark size={26} /></div><div className="chat-working"><Activity size={14} style={{ color: "var(--accent)" }} /><span>Yori is working</span><span className="working-dots"><span /><span /><span /></span></div></div>}
            <div ref={bottomRef} />
          </div>
        </div>

        <div className="composer-dock">
          {recoveredMeetings.length > 0 && hasActiveMeetingWork && (
            <div className="voice-strip" role="alert" style={{ borderColor: "var(--warn)", marginBottom: 8 }}>
              <span className="subtle" style={{ color: "var(--warn)", fontSize: 12.5 }}>
                {recoveredMeetings.length === 1
                  ? "A previous meeting synthesis failed — preserved safely without interrupting your current meeting."
                  : `${recoveredMeetings.length} previous meeting syntheses failed — preserved safely without interrupting your current meeting.`}
              </span>
              <div className="row" style={{ gap: 6 }}>
                {recoveredMeetings[0].audio?.file && (
                  <button type="button" className="btn sm" onClick={() => downloadFile(recoveredMeetings[0].audio?.file)}>
                    <Download size={12} /> Download Saved Audio
                  </button>
                )}
                <button
                  type="button"
                  className="btn sm"
                  disabled={meetingFinishing}
                  onClick={() => {
                    if (window.confirm("Discard your current in-progress meeting recording/notes and switch to the saved failed meeting?")) {
                      discardMeetingAudio(true);
                      loadRecoveredMeeting(recoveredMeetings[0]);
                    }
                  }}
                >
                  Switch &amp; Restore
                </button>
                <button type="button" className="btn ghost sm" onClick={() => { if (onDismissRecoveredMeeting) onDismissRecoveredMeeting(recoveredMeetings[0]); else onDequeueRecoveredMeeting?.(); }} aria-label="Dismiss saved failed meeting">
                  <X size={12} />
                </button>
              </div>
            </div>
          )}
          {(messages.length > 0 || visiblePending.length > 0) && readinessBanner}
          <form className={`composer-box ${!meetingMode && dragOver ? "drag-over" : ""}`} onSubmit={(e) => { if (meetingMode || !canSubmit) { e.preventDefault(); return; } void onSend(e, { reasoningEffort: effectiveEffort }); }}
            onDragOver={(e) => { e.preventDefault(); if (!meetingMode) setDragOver(true); }} onDragLeave={() => setDragOver(false)}
            onDrop={(e) => {
              e.preventDefault(); setDragOver(false);
              if (meetingMode) return;
              const list = Array.from(e.dataTransfer.files || []);
              if (!list.length) return;
              if (onUploadAndAttachBatch) void onUploadAndAttachBatch(list);
              else void (async () => { for (const f of list) await onUploadAndAttach(f); })();
            }}>
            {!meetingMode && attachedFiles.length > 0 && <div className="composer-chips">{attachedFiles.map((f) => <span className="attach-chip" key={f.token}><Paperclip size={12} /><span>{f.filename}</span><button type="button" aria-label={`Remove ${f.filename}`} onClick={() => onRemoveAttachment(f.token)}><X size={12} /></button></span>)}</div>}
            {meetingMode && (
              <div className="meeting-banner" role="status" aria-live="polite">
                <div className="row" style={{ gap: 8 }}>
                  <NotebookPen size={14} style={{ color: "var(--accent)" }} />
                  <strong style={{ fontSize: 12.5 }}>Meeting Notepad</strong>
                  {voiceState === "recording" && <span className="pill tabular">{fmtElapsed(voiceElapsedSec)}</span>}
                  <span className="subtle" style={{ fontSize: 11.5 }}>Isolated notes · raw audio burns after handoff</span>
                </div>
                <div className="row" style={{ gap: 6 }}>
                  <button type="button" className="btn ghost sm" disabled={meetingFinishing} onClick={() => cancelMeetingMode(true)}>Cancel</button>
                </div>
              </div>
            )}
            {meetingMode && meetingSizeWarn && (
              <div className="voice-strip" role="status" style={{ borderColor: "var(--warn)" }}>
                <span className="subtle" style={{ color: "var(--warn)", fontSize: 12 }}>{meetingSizeWarn}</span>
              </div>
            )}
            {meetingMode && meetingPendingAudio && (
              <div className="voice-strip" role="status" aria-live="polite">
                <span className="subtle" style={{ fontSize: 12.5 }}>
                  Recording preserved ({meetingPendingAudio.file.name} · {(meetingPendingAudio.file.size / 1048576).toFixed(1)} MB{meetingPendingAudio.uploaded ? " · uploaded" : " · pending upload"}).
                </span>
                <div className="row" style={{ gap: 6 }}>
                  <button type="button" className="btn sm" onClick={downloadMeetingAudio}><Download size={12} /> Download Audio</button>
                  <button type="button" className="btn ghost sm" disabled={meetingFinishing || uploading} onClick={() => discardMeetingAudio(false)}>Discard Audio</button>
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
            <textarea ref={textareaRef} className="composer-textarea" style={meetingMode ? { minHeight: 110 } : undefined} rows={meetingMode ? 4 : 1} disabled={meetingMode && meetingFinishing} aria-label={meetingMode ? "Meeting anchor notes" : isSteering ? "Steer running task" : "Message Yori"} value={meetingMode ? meetingNotes : draft} onChange={(e) => (meetingMode ? setMeetingNotes(e.target.value) : setDraft(e.target.value))}
              placeholder={meetingMode ? "Jot rough anchor bullets while listening (decisions, owners, dates) — no bot joins your call…" : needsSetup ? (isRuntimeBlocked ? "Connect assistant engine above to start chatting…" : isVaultBlocked ? "Unlock saved credentials above to start chatting…" : "Connect an AI model above to start chatting…") : isSteering ? "Add a direction to this running task…" : "Message Yori…"}
              onKeyDown={(e) => { if (!meetingMode && e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) { e.preventDefault(); if (canSubmit) void onSend(undefined, { reasoningEffort: effectiveEffort }); } }} />
            <div className="composer-bar">
              <div className="row" style={{ gap: 6 }}>
                {!meetingMode && (
                  <label className="btn ghost sm" style={{ cursor: uploading ? "wait" : "pointer" }}>
                    <Paperclip size={14} /> {uploading ? "Uploading…" : "Attach"}
                    <input ref={fileInputRef} type="file" multiple disabled={uploading} style={{ display: "none" }} onChange={(e) => {
                      const list = Array.from(e.target.files || []);
                      e.target.value = "";
                      if (!list.length) return;
                      if (onUploadAndAttachBatch) void onUploadAndAttachBatch(list);
                      else void (async () => { for (const f of list) await onUploadAndAttach(f); })();
                    }} />
                  </label>
                )}
                {canRecordVoice && voiceState === "idle" && !meetingMode && (
                  <button type="button" className="btn ghost sm" disabled={uploading || recordingPhase !== "idle"} title={recordingPhase === "acquiring" ? "Starting microphone…" : "Record a voice note"} aria-label="Record voice note" onClick={() => void startVoice(false)}>
                    <Mic size={14} /> {recordingPhase === "acquiring" ? "Starting…" : "Mic"}
                  </button>
                )}
                {canRecordVoice && (voiceState === "idle" || meetingMode) && (
                  <button type="button" className={`btn ghost sm ${meetingMode ? "active" : ""}`} disabled={uploading || meetingFinishing || (!meetingMode && (recordingPhase !== "idle" || voiceState !== "idle"))} title="Bot-free Meeting Notepad — record locally; raw audio deleted after processing" onClick={() => void toggleMeetingMode()}>
                    <NotebookPen size={14} /> {meetingMode ? "Notepad On" : "Meeting"}
                  </button>
                )}
                {supportedEfforts.length > 0 && !meetingMode && (
                  <select aria-label="Reasoning effort" title="Reasoning effort" value={reasoningEffort} onChange={(e) => setReasoningEffort(e.target.value)} style={{ width: "auto", padding: "4px 8px", fontSize: 12, borderRadius: "var(--radius-pill)" }}>
                    <option value="">Effort: Default</option>
                    {supportedEfforts.map((eff) => <option key={eff} value={eff}>{eff[0].toUpperCase() + eff.slice(1)}</option>)}
                  </select>
                )}
                <span className="composer-hint">{meetingMode ? "Click Finish & Synthesize when done" : isSteering ? "Steers active task" : "Shift + Enter for newline"}</span>
              </div>
              {meetingMode ? (
                <button type="button" className="btn primary sm" style={{ borderRadius: "var(--radius-pill)", padding: "7px 14px" }} disabled={meetingFinishing || sending || uploading || recordingPhase === "acquiring"} onClick={() => void finishMeetingScratchpad()}>
                  <Flame size={13} /> {recordingPhase === "acquiring" ? "Starting mic…" : meetingFinishing ? "Synthesizing…" : meetingPendingAudio ? "Retry Synthesis" : "Finish & Synthesize"}
                </button>
              ) : (
                <button type="submit" className="btn primary sm" style={{ borderRadius: "var(--radius-pill)", padding: "7px 14px" }} disabled={sending || !canSubmit}>
                  {sending ? "Sending…" : newDraftReqId ? "Starting conversation…" : isSteering ? <>Steer <CornerDownLeft size={13} /></> : <>Send <ArrowUp size={14} /></>}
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
