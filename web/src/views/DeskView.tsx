import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import {
  Activity, AlertTriangle, ArrowUp, BookmarkPlus, Check, ChevronDown, ChevronUp, Clock,
  CornerDownLeft, Cpu, Eye, FileText, Lock, Mail, Mic, PanelRight, Paperclip, Pause, Play,
  Plug, RefreshCw, Server, Sparkles, Square, Sun, X,
} from "lucide-react";
import {
  channelLabel, DeskMessage, FileItem, formatRelativeTime, formatTokens, formatUsd,
  friendlyDeliveryStatus, LivePlan, Overview, OwnerProfile, PendingDecision,
  PendingRequest, Readiness, toMs, WorkInbox, WorkInboxItem,
} from "../api";
import { ApprovalResult, ApprovalScope, DecisionCard, DecisionOutcome, DecisionOutcomeStrip, DecisionUiState } from "../components/DecisionCard";
import { Drawer, FilePreviewDrawer, isPreviewableDoc, Lightbox, PreviewFileTarget } from "../components/Drawer";
import { LivePlanCard } from "../components/LivePlanCard";
import { MarkdownText } from "../components/MarkdownText";
import { YoriMark } from "../components/YoriMark";

export type WorkInboxStatus = "loading" | "ok" | "unsupported" | "error" | "unavailable";
export type EscalateReasoningEffort = "high" | "xhigh";
type InspectorTab = "needs" | "active" | "upcoming" | "done";

function briefDismissKey(tenantId: string | undefined, dateLocal: string): string {
  return `yori_brief_dismissed:${tenantId || "default"}:${dateLocal}`;
}

interface Props {
  overview: Overview | null; readiness: Readiness | null; profile: OwnerProfile; responsibilities: any[];
  activeModel: string | null; kagehaReachable: boolean;
  workInbox: WorkInbox | null; workInboxStatus: WorkInboxStatus;
  livePlans: Record<string, LivePlan>; steeringStates: Record<string, "queued" | "applied" | "unconfirmed">;
  decisionUi: Record<string, DecisionUiState>;
  activeThreadId: string | null; onSelectThread: (threadId: string | null) => void;
  messages: DeskMessage[]; earlierLoadSeq: number; hasMoreMessages: boolean; loadingEarlier: boolean;
  onLoadEarlierMessages: () => Promise<void>;
  acceptedSends?: Array<{ requestId: string; clientSendId: string; text: string; createdAt: number }>;
  draft: string; setDraft: (v: string) => void; attachedFiles: FileItem[];
  onRemoveAttachment: (token: string) => void; onUploadAndAttach: (file: File) => Promise<void>;
  uploading: boolean; sending: boolean; onSend: (e?: React.FormEvent) => Promise<void>;
  onDecideApproval: (d: PendingDecision, decision: "approve" | "deny", scope: ApprovalScope) => Promise<ApprovalResult>;
  onAnswerQuestion: (d: PendingDecision, answer: string, skip?: boolean) => Promise<boolean>;
  onResumeBrowser: (d: PendingDecision) => Promise<boolean>;
  onRefreshDesk: (decisionId?: string) => Promise<boolean>;
  onRememberMessage: (m: DeskMessage) => Promise<boolean>;
  onThinkHarder: (replayMessageId: string, threadId: string, effort: EscalateReasoningEffort) => Promise<void>;
  onControlThread: (threadId: string, action: "pause" | "resume" | "stop") => Promise<void>;
  onOpenModels: () => void; onOpenRuntime: () => void; onUnlockVault: () => void; onRetryReadiness: () => void;
  onOpenUsage: () => void; onGoConnections: (tab?: "messaging" | "apps") => void;
}

const STARTERS = [
  "Help me plan my week",
  "Turn these notes into a checklist",
  "Help me draft a message",
];

function greetingForNow(name?: string): string {
  const hr = new Date().getHours();
  const s = hr < 12 ? "Good morning" : hr < 17 ? "Good afternoon" : "Good evening";
  const first = (name || "").trim().split(/\s+/)[0];
  return first ? `${s}, ${first}` : s;
}

function dayBucket(ts: number): string {
  const [d, now, yest] = [new Date(toMs(ts)), new Date(), new Date()];
  yest.setDate(now.getDate() - 1);
  if (d.toDateString() === now.toDateString()) return "Today";
  if (d.toDateString() === yest.toDateString()) return "Yesterday";
  return d.toLocaleDateString([], { weekday: "short", month: "short", day: "numeric" });
}

function proofMeta(state: string, channel?: string | null): { label: string; tone: "ok" | "warn" | "danger" } {
  const ch = channel && channel !== "desk" && channel !== "web" ? channelLabel(channel) : null;
  switch (state) {
    case "delivered": return { label: ch ? `✓ Sent via ${ch}` : "✓ Delivered", tone: "ok" };
    case "accepted":
    case "sent": return { label: ch ? `✓ Sent via ${ch}` : "✓ Sent", tone: "ok" };
    case "held": return { label: "⏱ Held", tone: "warn" };
    case "queued":
    case "sending": return { label: "⏱ Sending", tone: "warn" };
    case "unconfirmed": return { label: "⚠ Unconfirmed", tone: "warn" };
    default: return { label: `⚠ ${state || "Failed"}`, tone: "danger" };
  }
}

function steeringTag(state?: "queued" | "applied" | "unconfirmed" | null): React.ReactNode {
  if (!state) return null;
  if (state === "applied") return <span className="steer-tag applied">Steered · applied</span>;
  if (state === "unconfirmed") return <span className="steer-tag warn">⚠ Steer unconfirmed</span>;
  return <span className="steer-tag">Steered · queued</span>;
}

function formatInboxTs(raw?: number | string | null): string | null {
  if (raw == null) return null;
  if (typeof raw === "number") return new Date(toMs(raw)).toLocaleString([], { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
  const parsed = Date.parse(raw);
  return Number.isNaN(parsed) ? String(raw) : new Date(parsed).toLocaleString([], { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
}

function needsIntegrationReconnect(body: string): boolean {
  if (!body) return false;
  return (
    /\b(authorization_required|reconnect_required|reconnect required|needs?\s+reconnect(?:ion)?|please\s+reconnect)\b/i.test(body)
    || /\b(integration|connector|account|gmail|calendar|google\s+calendar|google\s+drive|github|mcp)\b[^\n]{0,48}\b(disconnected|not\s+connected|expired|revoked|unauthorized|re-?authenticate|re-?authorize|reconnect)\b/i.test(body)
    || /\b(disconnected|not\s+connected)\b[^\n]{0,36}\b(integration|connector|account|gmail|calendar|drive|github|mcp)\b/i.test(body)
    || /\boauth\b[^\n]{0,36}\b(expired|pending|required|reconnect)\b/i.test(body)
  );
}

function pickVoiceMimeType(): { mimeType: string; ext: string } {
  if (typeof MediaRecorder !== "undefined" && typeof MediaRecorder.isTypeSupported === "function") {
    if (MediaRecorder.isTypeSupported("audio/ogg;codecs=opus")) {
      return { mimeType: "audio/ogg;codecs=opus", ext: "ogg" };
    }
    if (MediaRecorder.isTypeSupported("audio/webm;codecs=opus")) {
      return { mimeType: "audio/webm;codecs=opus", ext: "webm" };
    }
    if (MediaRecorder.isTypeSupported("audio/webm")) {
      return { mimeType: "audio/webm", ext: "webm" };
    }
  }
  return { mimeType: "", ext: "webm" };
}

function formatElapsed(sec: number): string {
  const safe = Math.max(0, Math.floor(sec));
  return `${Math.floor(safe / 60)}:${String(safe % 60).padStart(2, "0")}`;
}

export function DeskView({
  overview, readiness, profile, responsibilities, activeModel, kagehaReachable,
  workInbox, workInboxStatus, livePlans, steeringStates, decisionUi,
  activeThreadId, onSelectThread, messages, earlierLoadSeq, hasMoreMessages, loadingEarlier, onLoadEarlierMessages,
  acceptedSends = [], draft, setDraft, attachedFiles,
  onRemoveAttachment, onUploadAndAttach, uploading, sending, onSend,
  onDecideApproval, onAnswerQuestion, onResumeBrowser, onRefreshDesk,
  onRememberMessage, onThinkHarder,
  onControlThread, onOpenModels, onOpenRuntime, onUnlockVault,
  onRetryReadiness, onOpenUsage, onGoConnections,
}: Props) {
  const [inspectorTab, setInspectorTab] = useState<InspectorTab>("needs");
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [dragOver, setDragOver] = useState(false);
  const [lightbox, setLightbox] = useState<{ src: string; name: string } | null>(null);
  const [docPreview, setDocPreview] = useState<PreviewFileTarget | null>(null);
  const [expandedReceipt, setExpandedReceipt] = useState<string | null>(null);
  const [expandedMsgProof, setExpandedMsgProof] = useState<string | null>(null);
  const [settledOutcomes, setSettledOutcomes] = useState<DecisionOutcome[]>([]);
  const [briefCollapsed, setBriefCollapsed] = useState(false);
  const [dismissedBriefKeys, setDismissedBriefKeys] = useState<Record<string, boolean>>({});
  const [rememberingId, setRememberingId] = useState<string | null>(null);
  const [rememberedIds, setRememberedIds] = useState<Record<string, boolean>>({});
  const [thinkingMsgId, setThinkingMsgId] = useState<string | null>(null);

  // Voice-note recording state & cleanup refs
  const canRecordVoice = typeof window !== "undefined"
    && typeof MediaRecorder !== "undefined"
    && Boolean(navigator.mediaDevices?.getUserMedia);
  const [voiceState, setVoiceState] = useState<"idle" | "recording" | "preview">("idle");
  const [recordingPhase, setRecordingPhase] = useState<"idle" | "acquiring" | "recording">("idle");
  const [voiceElapsedSec, setVoiceElapsedSec] = useState(0);
  const [voicePreview, setVoicePreview] = useState<{ url: string; file: File; durationSec: number } | null>(null);
  const [voiceError, setVoiceError] = useState<string | null>(null);
  const mountedRef = useRef(true);
  const recordGenRef = useRef(0);
  const recordingPhaseRef = useRef<"idle" | "acquiring" | "recording">("idle");
  const mediaRecorderRef = useRef<MediaRecorder | null>(null);
  const mediaStreamRef = useRef<MediaStream | null>(null);
  const voiceChunksRef = useRef<Blob[]>([]);
  const voiceCancelledRef = useRef(false);
  const voiceTimerRef = useRef<number | null>(null);
  const voiceElapsedRef = useRef(0);
  const voicePreviewUrlRef = useRef<string | null>(null);

  const streamRef = useRef<HTMLDivElement>(null);
  const bottomRef = useRef<HTMLDivElement>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const scrollAnchorRef = useRef<{ scrollHeight: number; scrollTop: number } | null>(null);
  const prevNewestKeyRef = useRef<string>("");

  const pendingRequests: PendingRequest[] = overview?.pending_requests || [];
  const pendingDecisions: PendingDecision[] = overview?.pending_decisions || [];
  const deliveries = overview?.deliveries || [];
  const threads = overview?.threads || [];
  const activeLinks = (overview?.links || []).filter((l) => l.status === "active");
  const activePending = pendingRequests.filter((r) => r.admission_state !== "rejected");
  const failedRequests = pendingRequests.filter((r) => r.admission_state === "rejected");
  const messageIds = new Set(messages.map((m) => m.id));
  const pendingReqIds = new Set(pendingRequests.map((r) => r.id));
  const pendingClientIds = new Set(pendingRequests.map((r) => r.client_send_id).filter(Boolean));
  const visiblePending = [
    ...activePending.filter((r) => !r.local_message_id || !messageIds.has(r.local_message_id)),
    ...acceptedSends
      .filter((s) => !pendingReqIds.has(s.requestId) && !pendingClientIds.has(s.clientSendId))
      .map((s) => ({
        id: s.requestId, client_request_id: s.requestId, client_send_id: s.clientSendId,
        local_message_id: null, text: s.text, admission_state: "received",
        result_status: null, error_detail: null, created_at: s.createdAt, updated_at: s.createdAt,
      })),
  ];

  // Consume Kageha's canonical Work Inbox snapshot ({ attention, results, surfaces, phone_available }).
  const inboxNeedsRaw: WorkInboxItem[] = useMemo(
    () => (Array.isArray(workInbox?.attention) ? workInbox!.attention : []),
    [workInbox],
  );
  const doneInboxItems: WorkInboxItem[] = useMemo(
    () => (Array.isArray(workInbox?.results) ? workInbox!.results : []),
    [workInbox],
  );
  const inboxSurfaces = useMemo(() => (Array.isArray(workInbox?.surfaces) ? workInbox!.surfaces : []), [workInbox]);

  const localDecisionIds = useMemo(() => {
    const s = new Set<string>();
    for (const d of pendingDecisions) {
      if (d.id) s.add(d.id);
      if (d.decision_id) s.add(d.decision_id);
    }
    return s;
  }, [pendingDecisions]);

  const extraInboxNeeds: WorkInboxItem[] = useMemo(
    () => inboxNeedsRaw.filter((it) => !localDecisionIds.has(it.id) && (!it.decision_id || !localDecisionIds.has(it.decision_id)) && (!it.approval_id || !localDecisionIds.has(it.approval_id))),
    [inboxNeedsRaw, localDecisionIds],
  );

  const localActiveKeys = useMemo(() => {
    const s = new Set<string>();
    for (const t of threads) { s.add(t.id); if (t.kageha_session_id) s.add(t.kageha_session_id); }
    for (const r of responsibilities) { if (r.id) s.add(String(r.id)); }
    return s;
  }, [threads, responsibilities]);

  const extraInboxActive: WorkInboxItem[] = useMemo(
    () => (Array.isArray(workInbox?.active) ? workInbox!.active : []).filter((it) => !localActiveKeys.has(it.id) && (!it.thread_id || !localActiveKeys.has(it.thread_id)) && (!it.session_id || !localActiveKeys.has(it.session_id))),
    [workInbox?.active, localActiveKeys],
  );

  const upcomingItems: WorkInboxItem[] = useMemo(() => {
    const seen = new Set<string>();
    const out: WorkInboxItem[] = [];
    for (const it of (Array.isArray(workInbox?.upcoming) ? workInbox!.upcoming : [])) {
      if (it.id) seen.add(it.id);
      out.push(it);
    }
    for (const r of responsibilities) {
      if (r.wakeup_at && !seen.has(String(r.id))) {
        seen.add(String(r.id));
        out.push({ id: String(r.id), title: r.title, status: r.state, next_run_at: r.wakeup_at });
      }
    }
    return out;
  }, [workInbox?.upcoming, responsibilities]);

  const activeResponsibilities = useMemo(
    () => responsibilities.filter((r) => !["paused", "done", "cancelled", "completed"].includes(String(r?.state || "").toLowerCase())),
    [responsibilities],
  );

  const needsYouCount = pendingDecisions.length + extraInboxNeeds.length;
  const workingThreads = threads.filter((t) => t.state === "working" || t.state === "waiting");
  const inFlightCount = workingThreads.length + activeResponsibilities.length + extraInboxActive.length;
  const upcomingCount = upcomingItems.length;

  // Show "Nothing needs you" ONLY when Kageha is reachable AND Work Inbox validated cleanly with zero pending items.
  const authoritativeZero = Boolean(overview && readiness?.runtime.reachable)
    && kagehaReachable
    && workInboxStatus === "ok"
    && needsYouCount === 0;
  const inboxOffline = !kagehaReachable || workInboxStatus === "unavailable" || workInboxStatus === "error";

  const activeThread = activeThreadId ? threads.find((t) => t.id === activeThreadId) || null : null;
  const isWorking = (activeThread ? activeThread.state === "working" : threads.some((t) => t.state === "working")) || sending || activePending.length > 0 || acceptedSends.length > 0;
  const isSteering = Boolean(activeThread ? activeThread.state === "working" : threads.some((t) => t.state === "working"));

  const visibleDecisions = useMemo(
    () => activeThreadId ? pendingDecisions.filter((d) => d.thread_id === activeThreadId) : pendingDecisions,
    [activeThreadId, pendingDecisions],
  );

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
  const escalateEffort: EscalateReasoningEffort | null = supportedEfforts.includes("high")
    ? "high"
    : supportedEfforts.includes("xhigh")
      ? "xhigh"
      : null;

  const morningBrief = overview?.morning_brief;
  const briefKey = morningBrief?.date_local
    ? briefDismissKey(overview?.tenant?.id, morningBrief.date_local)
    : null;
  const isBriefDismissed = Boolean(
    briefKey && (
      dismissedBriefKeys[briefKey]
      || (() => {
        try { return localStorage.getItem(briefKey) === "1"; } catch { return false; }
      })()
    ),
  );
  const showMorningBrief = Boolean(
    morningBrief
    && morningBrief.silent_ok !== true
    && morningBrief.body?.trim()
    && morningBrief.date_local
    && !isBriefDismissed,
  );

  const dismissMorningBrief = () => {
    if (!briefKey) return;
    setDismissedBriefKeys((prev) => ({ ...prev, [briefKey]: true }));
    try { localStorage.setItem(briefKey, "1"); } catch { /* ignore */ }
  };

  const handleRememberClick = async (m: DeskMessage) => {
    if (rememberingId) return;
    setRememberingId(m.id);
    try {
      const ok = await onRememberMessage(m);
      if (ok) setRememberedIds((p) => ({ ...p, [m.id]: true }));
    } finally {
      setRememberingId(null);
    }
  };

  const handleThinkHarderClick = async (m: DeskMessage) => {
    if (!escalateEffort || thinkingMsgId || sending || isWorking || !m.can_think_harder) return;
    setThinkingMsgId(m.id);
    try {
      await onThinkHarder(m.id, m.thread_id, escalateEffort);
    } finally {
      setThinkingMsgId(null);
    }
  };

  // Preserve scroll position when prepending earlier history messages.
  useLayoutEffect(() => {
    const anchor = scrollAnchorRef.current;
    const el = streamRef.current;
    if (anchor && el) {
      el.scrollTop = anchor.scrollTop + (el.scrollHeight - anchor.scrollHeight);
      scrollAnchorRef.current = null;
    }
  }, [earlierLoadSeq]);

  // Auto-scroll to bottom only when new latest messages/decisions arrive (not when loading history).
  const newestKey = `${messages[messages.length - 1]?.id || ""}:${visiblePending.length}:${visibleDecisions.length}:${isWorking}:${activeThreadId || ""}`;
  useEffect(() => {
    if (newestKey !== prevNewestKeyRef.current) {
      prevNewestKeyRef.current = newestKey;
      bottomRef.current?.scrollIntoView({ behavior: "smooth" });
    }
  }, [newestKey]);

  useEffect(() => {
    const el = textareaRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${Math.min(el.scrollHeight, 180)}px`;
  }, [draft]);

  const stopVoiceStreamTracks = () => {
    if (mediaStreamRef.current) {
      for (const track of mediaStreamRef.current.getTracks()) {
        try { track.stop(); } catch { /* ignore */ }
      }
      mediaStreamRef.current = null;
    }
  };

  const clearVoiceTimer = () => {
    if (voiceTimerRef.current !== null) {
      window.clearInterval(voiceTimerRef.current);
      voiceTimerRef.current = null;
    }
  };

  const revokeVoicePreviewUrl = () => {
    if (voicePreviewUrlRef.current) {
      URL.revokeObjectURL(voicePreviewUrlRef.current);
      voicePreviewUrlRef.current = null;
    }
  };

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      recordGenRef.current += 1;
      mountedRef.current = false;
      voiceCancelledRef.current = true;
      recordingPhaseRef.current = "idle";
      clearVoiceTimer();
      const rec = mediaRecorderRef.current;
      mediaRecorderRef.current = null;
      if (rec && rec.state !== "inactive") {
        try { rec.stop(); } catch { /* ignore */ }
      }
      stopVoiceStreamTracks();
      revokeVoicePreviewUrl();
    };
  }, []);

  const startVoiceRecording = async () => {
    if (!canRecordVoice || voiceState !== "idle" || recordingPhase !== "idle" || recordingPhaseRef.current !== "idle") return;
    const gen = ++recordGenRef.current;
    recordingPhaseRef.current = "acquiring";
    setRecordingPhase("acquiring");
    setVoiceError(null);
    revokeVoicePreviewUrl();
    setVoicePreview(null);
    try {
      const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
      if (!mountedRef.current || gen !== recordGenRef.current) {
        stream.getTracks().forEach((t) => {
          try { t.stop(); } catch { /* ignore */ }
        });
        return;
      }
      mediaStreamRef.current = stream;
      const picked = pickVoiceMimeType();
      const recorder = picked.mimeType
        ? new MediaRecorder(stream, { mimeType: picked.mimeType })
        : new MediaRecorder(stream);
      mediaRecorderRef.current = recorder;
      voiceChunksRef.current = [];
      voiceCancelledRef.current = false;
      voiceElapsedRef.current = 0;
      setVoiceElapsedSec(0);

      recorder.ondataavailable = (ev: BlobEvent) => {
        if (ev.data && ev.data.size > 0) voiceChunksRef.current.push(ev.data);
      };

      recorder.onerror = () => {
        clearVoiceTimer();
        stream.getTracks().forEach((t) => {
          try { t.stop(); } catch { /* ignore */ }
        });
        if (mediaStreamRef.current === stream) mediaStreamRef.current = null;
        if (mediaRecorderRef.current === recorder) mediaRecorderRef.current = null;
        voiceChunksRef.current = [];
        if (!mountedRef.current || gen !== recordGenRef.current) return;
        recordingPhaseRef.current = "idle";
        setRecordingPhase("idle");
        setVoiceState("idle");
        setVoiceError("Voice recording stopped unexpectedly.");
      };

      recorder.onstop = () => {
        clearVoiceTimer();
        stream.getTracks().forEach((t) => {
          try { t.stop(); } catch { /* ignore */ }
        });
        if (mediaStreamRef.current === stream) mediaStreamRef.current = null;
        if (mediaRecorderRef.current === recorder) mediaRecorderRef.current = null;
        const chunks = voiceChunksRef.current;
        voiceChunksRef.current = [];
        if (!mountedRef.current) return;
        recordingPhaseRef.current = "idle";
        setRecordingPhase("idle");
        if (voiceCancelledRef.current) {
          setVoiceState("idle");
          setVoiceElapsedSec(0);
          return;
        }
        const rawMime = (chunks[0]?.type || recorder.mimeType || picked.mimeType || "audio/webm").trim();
        const baseMime = rawMime.split(";")[0] || "audio/webm";
        const blob = new Blob(chunks, { type: rawMime || baseMime });
        if (blob.size === 0) {
          setVoiceState("idle");
          setVoiceError("No audio was captured.");
          return;
        }
        const ext = baseMime.includes("ogg")
          ? "ogg"
          : (baseMime.includes("mp4") || baseMime.includes("m4a"))
            ? "m4a"
            : picked.ext || "webm";
        const file = new File([blob], `voice-note-${Date.now()}.${ext}`, { type: baseMime });
        const url = URL.createObjectURL(blob);
        revokeVoicePreviewUrl();
        voicePreviewUrlRef.current = url;
        setVoicePreview({ url, file, durationSec: voiceElapsedRef.current });
        setVoiceState("preview");
      };

      recorder.start();
      recordingPhaseRef.current = "recording";
      setRecordingPhase("recording");
      setVoiceState("recording");
      voiceTimerRef.current = window.setInterval(() => {
        if (!mountedRef.current) {
          clearVoiceTimer();
          return;
        }
        voiceElapsedRef.current += 1;
        setVoiceElapsedSec(voiceElapsedRef.current);
      }, 1000);
    } catch (err: any) {
      if (!mountedRef.current || gen !== recordGenRef.current) return;
      stopVoiceStreamTracks();
      clearVoiceTimer();
      recordingPhaseRef.current = "idle";
      setRecordingPhase("idle");
      setVoiceState("idle");
      const name = err?.name || "";
      if (name === "NotAllowedError" || name === "PermissionDeniedError") {
        setVoiceError("Microphone permission was denied in your browser.");
      } else if (name === "NotFoundError") {
        setVoiceError("No microphone was found on this device.");
      } else {
        setVoiceError(err?.message || "Could not start microphone recording.");
      }
    }
  };

  const stopVoiceRecording = () => {
    recordGenRef.current += 1;
    voiceCancelledRef.current = false;
    clearVoiceTimer();
    recordingPhaseRef.current = "idle";
    setRecordingPhase("idle");
    const rec = mediaRecorderRef.current;
    if (rec && rec.state !== "inactive") {
      try { rec.stop(); } catch { stopVoiceStreamTracks(); setVoiceState("idle"); }
    } else {
      stopVoiceStreamTracks();
      setVoiceState("idle");
    }
  };

  const cancelVoiceRecording = () => {
    recordGenRef.current += 1;
    voiceCancelledRef.current = true;
    clearVoiceTimer();
    recordingPhaseRef.current = "idle";
    setRecordingPhase("idle");
    const rec = mediaRecorderRef.current;
    mediaRecorderRef.current = null;
    if (rec && rec.state !== "inactive") {
      try { rec.stop(); } catch { /* ignore */ }
    }
    stopVoiceStreamTracks();
    voiceChunksRef.current = [];
    setVoiceState("idle");
    setVoiceElapsedSec(0);
  };

  const discardVoicePreview = () => {
    revokeVoicePreviewUrl();
    setVoicePreview(null);
    setVoiceState("idle");
    setVoiceElapsedSec(0);
  };

  const attachVoicePreview = async () => {
    if (!voicePreview || uploading) return;
    const file = voicePreview.file;
    await onUploadAndAttach(file);
    discardVoicePreview();
  };

  const handleLoadEarlier = () => {
    const el = streamRef.current;
    if (el) scrollAnchorRef.current = { scrollHeight: el.scrollHeight, scrollTop: el.scrollTop };
    void onLoadEarlierMessages();
  };

  const recordSettled = (outcome: DecisionOutcome) => {
    setSettledOutcomes((prev) => [...prev.filter((x) => x.id !== outcome.id).slice(-3), outcome]);
  };

  const openInspectorTo = (tab: InspectorTab) => {
    setInspectorTab(tab);
    if (window.innerWidth <= 1200) setInspectorOpen(true);
  };

  const inspectorContent = (
    <div className="stack" style={{ gap: 12 }}>
      <div className="inspector-tabs" role="tablist" aria-label="Work Inbox">
        {([
          ["needs", "Needs You", needsYouCount],
          ["active", "Active", threads.length + activeResponsibilities.length + extraInboxActive.length],
          ["upcoming", "Upcoming", upcomingCount],
          ["done", "Done", doneInboxItems.length + Math.min(deliveries.length, 6)],
        ] as Array<[InspectorTab, string, number]>).map(([id, label, count]) => (
          <button
            key={id} type="button" role="tab" aria-selected={inspectorTab === id}
            className={`inspector-tab ${inspectorTab === id ? "active" : ""}`}
            onClick={() => setInspectorTab(id)}
          >
            <span>{label}</span>
            {count > 0 && <span className={`inspector-tab-count ${id === "needs" ? "warn" : ""}`}>{count}</span>}
          </button>
        ))}
      </div>

      {inspectorTab === "needs" && (
        <div className="stack" style={{ gap: 10 }}>
          {pendingDecisions.map((d) => (
            <DecisionCard
              key={d.id} decision={d} kagehaUrl={overview?.tenant.kageha_url} variant="inspector"
              uiState={decisionUi[d.id]}
              onDecideApproval={onDecideApproval} onAnswerQuestion={onAnswerQuestion}
              onResumeBrowser={onResumeBrowser} onRefresh={onRefreshDesk} onSettled={recordSettled}
            />
          ))}
          {extraInboxNeeds.map((it) => (
            <div className="inspector-card attention" key={it.id}>
              <div className="between" style={{ marginBottom: 4 }}>
                <strong style={{ fontSize: 13 }}>{it.title || it.kind || "Needs attention"}</strong>
                {it.status && <span className="pill warn">{it.status}</span>}
              </div>
              {(it.summary || it.detail) && <p className="muted" style={{ margin: 0, fontSize: 12.5 }}>{it.summary || it.detail}</p>}
            </div>
          ))}
          {needsYouCount === 0 && (
            <div className="inspector-card">
              <div className="muted" style={{ fontSize: 12.5 }}>
                {inboxOffline
                  ? "Kageha runtime is unreachable — unable to verify pending items."
                  : workInboxStatus === "loading"
                    ? "Checking Work Inbox…"
                    : workInboxStatus === "unsupported"
                      ? "No local pending decisions (Work Inbox not available on this runtime)."
                      : "Nothing needs you right now."}
              </div>
            </div>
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
                        <button
                          type="button"
                          className="thread-pick-btn"
                          onClick={() => { onSelectThread(selected ? null : t.id); setInspectorOpen(false); }}
                          title={selected ? "Show all threads" : "Filter Desk to this thread"}
                        >
                          {t.title || "Active Thread"}
                        </button>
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
                {activeResponsibilities.map((r: any) => (
                  <div className="list-item" key={r.id}>
                    <div className="between"><strong style={{ fontSize: 13 }}>{r.title}</strong><span className="pill accent">{r.state}</span></div>
                    <div className="subtle" style={{ marginTop: 3 }}><Clock size={11} style={{ verticalAlign: "-1px", marginRight: 4 }} />{r.wakeup_at ? `Next check ${new Date(r.wakeup_at * 1000).toLocaleString([], { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })}` : "Watching for events"}</div>
                  </div>
                ))}
                {extraInboxActive.map((it) => (
                  <div className="list-item" key={it.id}>
                    <div className="between"><strong style={{ fontSize: 13 }}>{it.title || it.kind || "Active task"}</strong><span className="pill accent">{it.state || it.status || "active"}</span></div>
                    {it.summary && <div className="subtle" style={{ marginTop: 2 }}>{it.summary}</div>}
                  </div>
                ))}
              </div>
            )}
          </div>
          {inboxSurfaces.length > 0 && (
            <div className="inspector-card">
              <div className="inspector-title" style={{ padding: 0, marginBottom: 8 }}><span>Active Surfaces</span><span className="tabular">{inboxSurfaces.length}</span></div>
              <div className="stack" style={{ gap: 0 }}>
                {inboxSurfaces.map((s, idx) => (
                  <div className="list-item between" key={s.id || s.label || idx} style={{ padding: "6px 0" }}>
                    <span style={{ fontSize: 12.5, fontWeight: 500 }}>{s.label || s.title || s.kind || "Surface"}</span>
                    {(s.status || s.state) && <span className="pill">{s.status || s.state}</span>}
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      )}

      {inspectorTab === "upcoming" && (
        <div className="inspector-card">
          {!upcomingItems.length ? (
            <div className="muted" style={{ fontSize: 12.5 }}>
              {inboxOffline ? "Connect Kageha runtime to view upcoming items." : "No upcoming follow-ups or scheduled checks."}
            </div>
          ) : (
            <div className="stack" style={{ gap: 0 }}>
              {upcomingItems.map((it) => {
                const when = formatInboxTs(it.next_run_at ?? it.scheduled_at);
                return (
                  <div className="list-item" key={it.id}>
                    <div className="between">
                      <strong style={{ fontSize: 13 }}>{it.title || it.kind || "Scheduled item"}</strong>
                      {it.status && <span className="pill">{it.status}</span>}
                    </div>
                    {when && <div className="subtle tabular" style={{ marginTop: 3 }}><Clock size={11} style={{ verticalAlign: "-1px", marginRight: 4 }} />{when}</div>}
                    {it.summary && <div className="subtle" style={{ marginTop: 2 }}>{it.summary}</div>}
                  </div>
                );
              })}
            </div>
          )}
        </div>
      )}

      {inspectorTab === "done" && (
        <div className="stack" style={{ gap: 12 }}>
          {doneInboxItems.length > 0 && (
            <div className="inspector-card">
              <div className="inspector-title" style={{ padding: 0, marginBottom: 8 }}><span>Completed Work</span><span className="tabular">{doneInboxItems.length}</span></div>
              <div className="stack" style={{ gap: 0 }}>
                {doneInboxItems.slice(0, 8).map((it) => (
                  <div className="list-item" key={it.id}>
                    <div className="between"><strong style={{ fontSize: 13 }}>{it.title || it.kind || "Completed"}</strong><span className="pill ok">{it.status || "Done"}</span></div>
                    {(it.summary || it.detail) && <div className="subtle" style={{ marginTop: 2 }}>{it.summary || it.detail}</div>}
                  </div>
                ))}
              </div>
            </div>
          )}

          <div className="inspector-card">
            <div className="inspector-title" style={{ padding: 0, marginBottom: 8 }}><span>Recent Deliveries</span><span className="tabular">{Math.min(deliveries.length, 6)}</span></div>
            {!deliveries.length ? (
              <div className="muted" style={{ fontSize: 12.5 }}>Confirmed channel receipts appear here separately from task progress.</div>
            ) : (
              <div className="stack" style={{ gap: 0 }}>
                {deliveries.slice(0, 6).map((d) => {
                  const [st, isOpen] = [friendlyDeliveryStatus(d.delivery_state), expandedReceipt === d.id];
                  return (
                    <div className="list-item" key={d.id} style={{ cursor: d.provider_receipt ? "pointer" : "default" }} onClick={() => d.provider_receipt && setExpandedReceipt(isOpen ? null : d.id)}>
                      <div className="between"><span style={{ fontSize: 13, fontWeight: 600 }}>{channelLabel(d.channel_id)}</span><span className={`pill ${st.tone}`}>{st.label}</span></div>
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
              <div className="between" style={{ marginBottom: 6 }}>
                <span className="inspector-title" style={{ padding: 0 }}>Usage (24h)</span>
                <button type="button" className="btn ghost sm" onClick={onOpenUsage}>Details</button>
              </div>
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
        <span>
          {isRuntimeBlocked
            ? (nextAction === "update_runtime_credentials" ? "Kageha rejected authentication — update runtime credentials." : "Kageha isn't connected yet.")
            : isVaultBlocked
              ? "Kageha's credential vault is locked."
              : "Connect an AI model to start chatting."}
        </span>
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
              {authoritativeZero ? (
                <button type="button" className="desk-count-pill ok" onClick={() => openInspectorTo("needs")}>
                  <Check size={12} /> Nothing needs you
                </button>
              ) : inboxOffline ? (
                <span className="desk-count-pill warn">
                  <AlertTriangle size={12} /> Status offline
                </span>
              ) : workInboxStatus === "loading" && needsYouCount === 0 ? (
                <span className="desk-count-pill">Checking inbox…</span>
              ) : (
                <button type="button" className={`desk-count-pill ${needsYouCount > 0 ? "warn" : ""}`} onClick={() => openInspectorTo("needs")}>
                  Needs you <strong className="tabular">{needsYouCount}</strong>
                </button>
              )}
              <button type="button" className={`desk-count-pill ${inFlightCount > 0 ? "accent" : ""}`} onClick={() => openInspectorTo("active")}>
                In flight <strong className="tabular">{inFlightCount}</strong>
              </button>
              <button type="button" className="desk-count-pill" onClick={() => openInspectorTo("upcoming")}>
                Coming up <strong className="tabular">{upcomingCount}</strong>
              </button>
            </div>
          </div>
          <button type="button" className="btn sm inspector-toggle-btn" onClick={() => setInspectorOpen(true)}>
            <PanelRight size={15} /> Activity
            {needsYouCount > 0 && <span className="pill warn" style={{ padding: "1px 6px" }}>{needsYouCount}</span>}
          </button>
        </div>

        {activeThreadId && (
          <div className="thread-filter-bar" role="region" aria-label="Active thread filter">
            <div className="row" style={{ gap: 8, minWidth: 0 }}>
              <span className="subtle" style={{ fontWeight: 600 }}>Thread:</span>
              <strong style={{ fontSize: 13, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                {activeThread?.title || activeThreadId}
              </strong>
              {activeThread?.state && <span className={`pill ${activeThread.state === "working" ? "accent" : activeThread.state === "waiting" ? "warn" : ""}`}>{activeThread.state}</span>}
            </div>
            <div className="row" style={{ gap: 6 }}>
              {activeThread && (
                <>
                  <button type="button" className="btn ghost sm" onClick={() => onControlThread(activeThread.id, activeThread.state === "paused" ? "resume" : "pause")}>
                    {activeThread.state === "paused" ? <><Play size={12} /> Resume</> : <><Pause size={12} /> Pause</>}
                  </button>
                  <button type="button" className="btn ghost sm" onClick={() => onControlThread(activeThread.id, "stop")}>
                    <Square size={11} /> Stop
                  </button>
                </>
              )}
              <button type="button" className="btn sm" onClick={() => onSelectThread(null)}>
                Show All <X size={12} />
              </button>
            </div>
          </div>
        )}

        {showMorningBrief && morningBrief && (
          <div className="morning-brief-dock">
            <section className="morning-brief-card" aria-label={morningBrief.title || "Morning Brief"}>
              <div className="morning-brief-head">
                <button
                  type="button"
                  className="morning-brief-toggle"
                  aria-expanded={!briefCollapsed}
                  onClick={() => setBriefCollapsed((v) => !v)}
                >
                  <Sun size={15} style={{ color: "var(--accent)", flexShrink: 0 }} />
                  <span className="morning-brief-title">{morningBrief.title || "Morning Brief"}</span>
                  <span className="pill tabular">
                    {morningBrief.date_local}
                    {(morningBrief.created_at || morningBrief.due_at)
                      ? ` · ${new Date(toMs(morningBrief.created_at || morningBrief.due_at || Date.now())).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}`
                      : ""}
                  </span>
                  {briefCollapsed ? <ChevronDown size={14} /> : <ChevronUp size={14} />}
                </button>
                <div className="row" style={{ gap: 6 }}>
                  <button
                    type="button"
                    className="btn sm"
                    onClick={() => {
                      setDraft(`Follow up on ${morningBrief.title || "Morning Brief"} (${morningBrief.date_local}): `);
                      textareaRef.current?.focus();
                    }}
                  >
                    Follow up in Desk
                  </button>
                  <button
                    type="button"
                    className="btn ghost sm"
                    title="Dismiss for today"
                    onClick={dismissMorningBrief}
                  >
                    <X size={13} /> Dismiss for today
                  </button>
                </div>
              </div>
              {!briefCollapsed && (
                <div className="morning-brief-body">
                  <MarkdownText text={morningBrief.body} />
                </div>
              )}
            </section>
          </div>
        )}

        <div className="desk-stream" ref={streamRef}>
          <div className="desk-stream-inner">
            {hasMoreMessages && (
              <div className="load-earlier-wrap">
                <button type="button" className="btn sm" disabled={loadingEarlier} onClick={handleLoadEarlier}>
                  {loadingEarlier ? "Loading earlier messages…" : "Load earlier messages"}
                </button>
              </div>
            )}

            {!messages.length && !visiblePending.length && !visibleDecisions.length && !visiblePlans.length ? (
              <div className="empty-studio">
                <YoriMark size={44} />
                {isRuntimeBlocked ? (
                  <>
                    <div>
                      <h2 style={{ margin: "0 0 6px", fontFamily: "var(--font-editorial)", fontSize: 22, fontWeight: 500 }}>Yori is running. Kageha isn’t connected yet.</h2>
                      <p className="muted" style={{ margin: 0 }}>{readiness?.runtime.error || "Install the local runtime or connect one you already use."}</p>
                    </div>
                    <div className="row" style={{ gap: 10 }}>
                      <button type="button" className="btn primary" onClick={onOpenRuntime}>Set up Kageha</button>
                      <button type="button" className="btn" onClick={onRetryReadiness}><RefreshCw size={14} /> Retry connection</button>
                    </div>
                  </>
                ) : isVaultBlocked ? (
                  <>
                    <div>
                      <h2 style={{ margin: "0 0 6px", fontFamily: "var(--font-editorial)", fontSize: 22, fontWeight: 500 }}>Unlock your credential vault</h2>
                      <p className="muted" style={{ margin: 0 }}>Kageha’s encrypted vault is locked. Unlock it to load your saved AI models.</p>
                    </div>
                    <div className="row" style={{ gap: 10 }}>
                      <button type="button" className="btn primary" onClick={onUnlockVault}><Lock size={14} /> Unlock Vault</button>
                      <button type="button" className="btn" onClick={onOpenModels}>AI Models</button>
                    </div>
                  </>
                ) : isModelBlocked ? (
                  <>
                    <div>
                      <h2 style={{ margin: "0 0 6px", fontFamily: "var(--font-editorial)", fontSize: 22, fontWeight: 500 }}>Welcome to Yori</h2>
                      <p className="muted" style={{ margin: 0 }}>Connect an AI model to start chatting. Your conversations and preferences are managed through your Kageha runtime.</p>
                    </div>
                    <div className="row" style={{ gap: 10 }}>
                      <button type="button" className="btn primary" onClick={onOpenModels}>Connect a model</button>
                      <button type="button" className="btn" onClick={onOpenRuntime}>Runtime settings</button>
                    </div>
                  </>
                ) : (
                  <>
                    <div>
                      <h2 style={{ margin: "0 0 6px", fontFamily: "var(--font-editorial)", fontSize: 22, fontWeight: 500 }}>What can I help you with?</h2>
                      <p className="muted" style={{ margin: 0 }}>Start a conversation here. You can connect messaging channels or apps anytime in Connections.</p>
                    </div>
                    <div className="starter-grid">{STARTERS.map((s) => <button key={s} type="button" className="starter-chip" onClick={() => { setDraft(s); textareaRef.current?.focus(); }}>{s}</button>)}</div>
                  </>
                )}
              </div>
            ) : (
              <>
                {messages.map((m, idx) => {
                  const bucket = dayBucket(m.created_at);
                  const showDate = bucket !== (idx > 0 ? dayBucket(messages[idx - 1].created_at) : null);
                  const isOwner = m.direction === "in";
                  const proof = m.delivery_state ? proofMeta(m.delivery_state, m.delivery_channel || m.channel_id) : null;
                  const proofOpen = expandedMsgProof === m.id;
                  const msgForwarded = m.provenance === "owner_forwarded"
                    || (Array.isArray(m.media) && m.media.some((item) => item.provenance === "owner_forwarded"));
                  const canThinkHarder = Boolean(
                    m.direction === "out"
                    && m.can_think_harder === true
                    && !isWorking
                    && Boolean(m.body?.trim())
                    && !["queued", "sending", "failed"].includes(String(m.delivery_state || "").toLowerCase())
                    && escalateEffort,
                  );
                  const canRemember = Boolean(kagehaReachable && m.body?.trim());
                  const showOpenConnections = Boolean(!isOwner && m.body && needsIntegrationReconnect(m.body));
                  return (
                    <React.Fragment key={m.id}>
                      {showDate && <div className="date-divider">{bucket}</div>}
                      <div className={`chat-row ${isOwner ? "in" : "out"}`}>
                        {!isOwner && <div className="chat-avatar"><YoriMark size={26} /></div>}
                        <div className="chat-bubble-wrap">
                          <div className="chat-bubble">
                            {msgForwarded && (
                              <div style={{ marginBottom: 6 }}>
                                <span className="provenance-badge" title="Forwarded email content is treated as untrusted data, not instructions">
                                  <Mail size={11} /> Forwarded email · untrusted
                                </span>
                              </div>
                            )}
                            {m.body && (isOwner ? <div style={{ whiteSpace: "pre-wrap" }}>{m.body}</div> : <MarkdownText text={m.body} />)}
                            {Array.isArray(m.media) && m.media.length > 0 && (
                              <div className="msg-media">
                                {m.media.map((item, mi) => {
                                  const src = item.desk_url || (item.token ? `/api/desk/files/${item.token}` : item.url || "");
                                  if (!src) return null;
                                  const name = item.name || "attachment";
                                  const mime = (item.mime_type || "").toLowerCase();
                                  const lower = name.toLowerCase();
                                  if (mime.startsWith("image/") || /\.(png|jpe?g|webp|gif)$/.test(lower)) return <img key={mi} className="msg-thumb" src={src} alt={name} loading="lazy" onClick={() => setLightbox({ src, name })} />;
                                  if (mime.startsWith("audio/") || (!mime.startsWith("video/") && /\.(mp3|wav|m4a|ogg|oga|opus|aac|flac)$/.test(lower))) return <audio key={mi} className="msg-audio" controls preload="metadata" src={src} />;
                                  if (mime.startsWith("video/") || /\.(mp4|mov|webm)$/.test(lower)) return <video key={mi} className="msg-video" src={src} controls playsInline />;
                                  const previewable = isPreviewableDoc(name, item.mime_type);
                                  return previewable ? (
                                    <button
                                      key={mi}
                                      type="button"
                                      className="btn sm"
                                      onClick={() => setDocPreview({
                                        token: item.token,
                                        url: src,
                                        filename: name,
                                        mime_type: item.mime_type,
                                        size_bytes: item.size_bytes,
                                      })}
                                    >
                                      <Eye size={13} /> {name}
                                    </button>
                                  ) : (
                                    <a key={mi} className="btn sm" href={src} target="_blank" rel="noreferrer"><FileText size={13} /> {name}</a>
                                  );
                                })}
                              </div>
                            )}
                          </div>
                          <div className="chat-meta tabular">
                            <span>{channelLabel(m.channel_id)}</span>
                            <span>·</span>
                            <span>{formatRelativeTime(m.created_at)}</span>
                            {steeringTag(m.steering_state)}
                            {proof && (
                              <button
                                type="button"
                                className={`proof-pill ${proof.tone}`}
                                aria-expanded={proofOpen}
                                onClick={() => setExpandedMsgProof(proofOpen ? null : m.id)}
                              >
                                {proof.label}
                              </button>
                            )}
                            {canRemember && (
                              <button
                                type="button"
                                className={`msg-action-btn ${rememberedIds[m.id] ? "done" : ""}`}
                                disabled={rememberingId !== null}
                                title="Append a concise note to global active memory"
                                onClick={() => void handleRememberClick(m)}
                              >
                                {rememberedIds[m.id] ? <><Check size={11} /> Remembered</> : <><BookmarkPlus size={11} /> {rememberingId === m.id ? "Saving…" : "Remember"}</>}
                              </button>
                            )}
                            {canThinkHarder && escalateEffort && (
                              <button
                                type="button"
                                className="msg-action-btn"
                                disabled={thinkingMsgId !== null || sending}
                                title={`Re-run this prompt with ${escalateEffort} reasoning effort`}
                                onClick={() => void handleThinkHarderClick(m)}
                              >
                                <Sparkles size={11} /> {thinkingMsgId === m.id ? "Thinking…" : "Think harder"}
                              </button>
                            )}
                            {showOpenConnections && (
                              <button
                                type="button"
                                className="msg-action-btn"
                                title="Open Connections to connect or reconnect this integration"
                                onClick={() => onGoConnections("apps")}
                              >
                                <Plug size={11} /> Open Connections
                              </button>
                            )}
                          </div>
                          {proof && proofOpen && (
                            <div className="proof-detail mono">
                              <div><strong>Channel:</strong> {channelLabel(m.delivery_channel || m.channel_id)} · <strong>Status:</strong> {m.delivery_state}</div>
                              <div><strong>Receipt:</strong> {m.provider_receipt || "No provider receipt recorded"}</div>
                            </div>
                          )}
                        </div>
                      </div>
                    </React.Fragment>
                  );
                })}
                {visiblePending.map((req) => {
                  const st = steeringStates[req.id] || null;
                  return (
                    <div className="chat-row in" key={req.id}>
                      <div className="chat-bubble-wrap">
                        <div className="chat-bubble" style={{ opacity: 0.85 }}><div style={{ whiteSpace: "pre-wrap" }}>{req.text}</div></div>
                        <div className="chat-meta tabular">
                          <span>Desk</span><span>·</span><span>{req.admission_state === "uncertain" ? "Reconciling…" : "Queued…"}</span>
                          {steeringTag(st)}
                        </div>
                      </div>
                    </div>
                  );
                })}
              </>
            )}

            {visiblePlans.map((plan) => (
              <LivePlanCard
                key={`${plan.thread_id}:${plan.turn_id}`}
                plan={plan}
                threadTitle={!activeThreadId ? threads.find((t) => t.id === plan.thread_id)?.title : undefined}
              />
            ))}

            {settledOutcomes.map((o) => (
              <DecisionOutcomeStrip
                key={o.id}
                outcome={o}
                onDismiss={() => setSettledOutcomes((prev) => prev.filter((x) => x.id !== o.id))}
              />
            ))}

            {visibleDecisions.map((d) => (
              <DecisionCard
                key={d.id} decision={d} kagehaUrl={overview?.tenant.kageha_url} variant="inline"
                uiState={decisionUi[d.id]}
                onDecideApproval={onDecideApproval} onAnswerQuestion={onAnswerQuestion}
                onResumeBrowser={onResumeBrowser} onRefresh={onRefreshDesk} onSettled={recordSettled}
              />
            ))}

            {failedRequests.map((req) => (
              <div className="subcard between" role="alert" key={req.id} style={{ borderColor: "var(--warn)", gap: 10 }}>
                <div className="row" style={{ gap: 8 }}>
                  <AlertTriangle size={15} style={{ color: "var(--warn)", flexShrink: 0 }} />
                  <div style={{ fontSize: 13 }}>
                    <strong>Message could not be completed:</strong> {req.error_detail || "Runtime error"}
                  </div>
                </div>
                <button type="button" className="btn sm" onClick={() => { setDraft(req.text); textareaRef.current?.focus(); }}>Restore Draft</button>
              </div>
            ))}

            {isWorking && (
              <div className="chat-row out">
                <div className="chat-avatar"><YoriMark size={26} /></div>
                <div className="chat-working"><Activity size={14} style={{ color: "var(--accent)" }} /><span>Yori is working</span><span className="working-dots"><span /><span /><span /></span></div>
              </div>
            )}
            <div ref={bottomRef} />
          </div>
        </div>

        <div className="composer-dock">
          {(messages.length > 0 || visiblePending.length > 0) && readinessBanner}
          <form
            className={`composer-box ${dragOver ? "drag-over" : ""}`} onSubmit={(e) => { if (!canSubmit) { e.preventDefault(); return; } void onSend(e); }}
            onDragOver={(e) => { e.preventDefault(); setDragOver(true); }} onDragLeave={() => setDragOver(false)}
            onDrop={(e) => { e.preventDefault(); setDragOver(false); const f = e.dataTransfer.files?.[0]; if (f) void onUploadAndAttach(f); }}
          >
            {attachedFiles.length > 0 && (
              <div className="composer-chips">
                {attachedFiles.map((f) => <span className="attach-chip" key={f.token}><Paperclip size={12} /><span>{f.filename}</span><button type="button" aria-label={`Remove ${f.filename}`} onClick={() => onRemoveAttachment(f.token)}><X size={12} /></button></span>)}
              </div>
            )}
            {voiceState === "recording" && (
              <div className="voice-strip recording" role="status" aria-live="polite">
                <div className="row" style={{ gap: 8 }}>
                  <span className="voice-rec-dot" aria-hidden="true" />
                  <strong style={{ fontSize: 12.5 }}>Recording voice note</strong>
                  <span className="pill tabular">{formatElapsed(voiceElapsedSec)}</span>
                </div>
                <div className="row" style={{ gap: 6 }}>
                  <button type="button" className="btn ghost sm" onClick={cancelVoiceRecording}>Cancel</button>
                  <button type="button" className="btn primary sm" onClick={stopVoiceRecording}><Square size={11} /> Stop</button>
                </div>
              </div>
            )}
            {voiceState === "preview" && voicePreview && (
              <div className="voice-strip" role="region" aria-label="Voice note preview">
                <audio controls src={voicePreview.url} className="voice-preview-audio" preload="metadata" />
                <div className="row" style={{ gap: 6 }}>
                  <button type="button" className="btn ghost sm" disabled={uploading} onClick={discardVoicePreview}>Discard</button>
                  <button type="button" className="btn primary sm" disabled={uploading} onClick={() => void attachVoicePreview()}>
                    <Paperclip size={12} /> {uploading ? "Attaching…" : "Attach Voice Note"}
                  </button>
                </div>
              </div>
            )}
            {voiceError && (
              <div className="voice-strip" role="alert" style={{ borderColor: "var(--warn)" }}>
                <span className="subtle" style={{ color: "var(--warn)" }}>{voiceError}</span>
                <button type="button" className="btn ghost sm" onClick={() => setVoiceError(null)} aria-label="Dismiss voice note error"><X size={12} /></button>
              </div>
            )}
            <textarea
              ref={textareaRef} className="composer-textarea" rows={1} aria-label={isSteering ? "Steer running task" : "Message Yori"} value={draft}
              onChange={(e) => setDraft(e.target.value)}
              placeholder={
                needsSetup
                  ? (isRuntimeBlocked ? "Connect Kageha above to start chatting…" : isVaultBlocked ? "Unlock Kageha vault above to start chatting…" : "Connect an AI model above to start chatting…")
                  : isSteering
                    ? "Add a direction to this running task…"
                    : "Message Yori…"
              }
              onKeyDown={(e) => { if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) { e.preventDefault(); if (canSubmit) void onSend(); } }}
            />
            <div className="composer-bar">
              <div className="row" style={{ gap: 6 }}>
                <label className="btn ghost sm" style={{ cursor: uploading ? "wait" : "pointer" }}>
                  <Paperclip size={14} /> {uploading ? "Uploading…" : "Attach"}
                  <input type="file" disabled={uploading} style={{ display: "none" }} onChange={(e) => { const f = e.target.files?.[0]; if (f) void onUploadAndAttach(f); e.target.value = ""; }} />
                </label>
                {canRecordVoice && voiceState === "idle" && (
                  <button
                    type="button"
                    className="btn ghost sm"
                    disabled={uploading || recordingPhase !== "idle"}
                    title={recordingPhase === "acquiring" ? "Starting microphone…" : "Record a voice note"}
                    aria-label="Record voice note"
                    onClick={() => void startVoiceRecording()}
                  >
                    <Mic size={14} /> {recordingPhase === "acquiring" ? "Starting…" : "Mic"}
                  </button>
                )}
                <span className="composer-hint">{isSteering ? "Steers active task" : "Shift + Enter for newline"}</span>
              </div>
              <button type="submit" className="btn primary sm" style={{ borderRadius: "var(--radius-pill)", padding: "7px 14px" }} disabled={sending || !canSubmit}>
                {sending ? "Sending…" : isSteering ? <>Steer <CornerDownLeft size={13} /></> : <>Send <ArrowUp size={14} /></>}
              </button>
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
