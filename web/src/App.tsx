import React, { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Brain, CalendarClock, Cpu, FolderOpen, Globe, Mail, MessageCircle,
  MessageSquare, Moon, PhoneCall, Plug, Plus, RefreshCw, Settings, Sun,
} from "lucide-react";
import {
  ActiveStaffWorker, api, ApiError, apiSend, AuthSecuritySummary, ContinuityMemory, DeskMessage, FileItem, isActivePendingRequest, isLoopbackHost, isSettledUnconfirmedSteer, LivePlan, makeClientRequestId,
  MessageCursor, MessagesPage, NavSpace, Overview, OwnerProfile, PendingDecision, Readiness, rustTrim,
  SendMessageResponse, ShareDraftResponse, ThemeMode, WorkInbox,
} from "./api";
import { AppShell } from "./components/AppShell";
import { AuthScreen } from "./components/AuthScreen";
import type { CommandAction } from "./components/CommandPalette";
import { ApprovalResult, ApprovalScope, DecisionUiState } from "./components/DecisionCard";
import { ToastItem, ToastStack } from "./components/Toast";
import type { ConnectionsSubTab } from "./views/ConnectionsView";
import { DeskView, EscalateReasoningEffort, MeetingRecoveryPayload, RejectedDraftRecord, WorkInboxStatus } from "./views/DeskView";

export type DraftQuestionCtx = {
  slotKey: string;
  qid: string | null;
  parkedOcc: string | null;
  sessionId: string | null;
  staleConflict?: boolean;
  conflictSig?: string;
};

export type PendingSendSnapshot = {
  requestId: string;
  clientSendId: string;
  isMeeting: boolean;
  isExplicitNew?: boolean;
  originThreadId?: string | null;
  threadId?: string | null;
  newDraftId?: string | null;
  text: string;
  files: FileItem[];
  provenance: string | null;
  questionCtx?: DraftQuestionCtx | null;
  resultStatus?: string | null;
  admissionState?: string;
  errorDetail?: string;
  meeting?: MeetingRecoveryPayload;
  createdAt: number;
};

export type ProfileConflict = { current_revision: number; current_profile: OwnerProfile };

/** Pure, navigation-independent profile mutation reconciler shared by AuthenticatedDesk & tests. */
export function applyProfileMutationResult(input: {
  savedGen: number;
  currentGen: number;
  currentProfile: OwnerProfile;
  submittedRevision?: number;
  serverProfile?: OwnerProfile | null;
  cleared?: boolean;
}): { nextProfile: OwnerProfile; clearDirty: boolean; preservedNewerEdits: boolean } {
  if (input.currentGen === input.savedGen) {
    return {
      nextProfile: input.cleared ? {} : (input.serverProfile || input.currentProfile),
      clearDirty: true,
      preservedNewerEdits: false,
    };
  }
  const nextRev = typeof input.serverProfile?.revision === "number"
    ? input.serverProfile.revision
    : input.submittedRevision;
  return {
    nextProfile: nextRev !== undefined ? { ...input.currentProfile, revision: nextRev } : input.currentProfile,
    clearDirty: false,
    preservedNewerEdits: true,
  };
}

export function isProfileDeleteConfirmed(res: unknown): boolean {
  return Boolean(res && typeof res === "object" && (res as { deleted?: unknown }).deleted === true);
}

/** Cross-space profile GET guard: ignores stale reads invalidated by newer reads or mutations, and applies authoritative `null` as `{}`. */
export function applyProfileFetchResult(input: {
  readGen: number;
  currentReadGen: number;
  dirty: boolean;
  mutating: boolean;
  response: { profile?: OwnerProfile | null } | null | undefined;
}): { apply: boolean; nextProfile?: OwnerProfile } {
  if (input.readGen !== input.currentReadGen || input.dirty || input.mutating) return { apply: false };
  if (!input.response || !("profile" in input.response)) return { apply: false };
  const p = input.response.profile;
  return { apply: true, nextProfile: p && typeof p === "object" ? p : {} };
}

const NEW_TOPIC_PREFIXES = ["/new ", "new topic:", "new topic "] as const;

export function stripNewTopicPrefix(raw: string): { stripped: string; hadPrefix: boolean } {
  const trimmed = rustTrim(raw);
  const lower = trimmed.toLowerCase();
  for (const p of NEW_TOPIC_PREFIXES) {
    if (lower.startsWith(p)) {
      const rest = rustTrim(trimmed.slice(p.length));
      if (rest.length > 0) return { stripped: rest, hadPrefix: true };
    }
  }
  return { stripped: raw, hadPrefix: false };
}

/** Shared draft restoration helper used by both automatic reconciliation and manual Restore Draft. */
export function resolveDraftRestore(input: {
  snap?: Pick<PendingSendSnapshot, "text" | "files" | "provenance" | "isExplicitNew" | "newDraftId" | "questionCtx" | "resultStatus">;
  req: { text?: string | null; provenance?: string | null; waiting_for?: string | null; result_status?: string | null };
}): { text: string; files: FileItem[]; provenance: string | null; restoreAsNewDraft: boolean } {
  const effectiveProv = input.snap ? (input.snap.provenance ?? input.req.provenance ?? null) : (input.req.provenance ?? null);
  const rawSrc = input.snap?.text || input.req.text || "";
  const hasPinnedQ = Boolean(input.snap?.questionCtx && (input.snap.questionCtx.qid || input.snap.questionCtx.parkedOcc));
  const isQuestionAnswer = Boolean(
    hasPinnedQ
      || input.req.result_status === "answer_rejected"
      || input.snap?.resultStatus === "answer_rejected"
      || input.req.result_status === "question_closed"
      || input.snap?.resultStatus === "question_closed"
      || (input.req.waiting_for && /^(answer_question|answer_question_literal|answer_question_skip|parked_answer)$/.test(input.req.waiting_for)),
  );
  const parsed = effectiveProv || isQuestionAnswer ? { stripped: rawSrc, hadPrefix: false } : stripNewTopicPrefix(rawSrc);
  const restoreAsNewDraft = !isQuestionAnswer && Boolean(input.snap?.isExplicitNew || input.snap?.newDraftId || parsed.hadPrefix);
  const text = parsed.hadPrefix
    ? parsed.stripped
    : (!isQuestionAnswer && input.snap?.newDraftId ? rawSrc.replace(/^\/new\s+/i, "") : rawSrc);
  return { text, files: input.snap ? input.snap.files : [], provenance: effectiveProv, restoreAsNewDraft };
}

const IN_FLIGHT_ADMISSION = new Set(["received", "routing", "submitting", "uncertain"]);
const CONFIRMED_HANDOFF_ADMISSION = new Set([
  "accepted", "waiting", "completed", "finished", "cancelled",
  "steered_applied", "steered_cancelled",
]);

/** Fair round-robin batch selector so >16 pending snapshots never starve outside `track_requests`. */
export function selectTrackRequestBatch(ids: string[], cursor: number, max = 16): { batch: string[]; nextCursor: number } {
  if (ids.length <= max) return { batch: ids.slice(), nextCursor: 0 };
  const start = ((cursor % ids.length) + ids.length) % ids.length;
  const batch: string[] = [];
  for (let i = 0; i < max; i++) batch.push(ids[(start + i) % ids.length]);
  return { batch, nextCursor: (start + max) % ids.length };
}

/**
 * Pure, testable reconciliation of tracked pending sends against authoritative overview data:
 * - Keeps snapshots alive across `received | routing | submitting | uncertain` AND whenever
 *   not yet authoritatively queried (local inbound messages alone NEVER establish Kageha admission!).
 * - Releases & retires meeting ancestors ONLY on explicit confirmed handoff states
 *   (`accepted | waiting | completed | finished | cancelled | steered_*`) or explicit server omission
 *   of a queried ID.
 * - On `interrupted`, preserves downloadable/retryable meeting recovery (and manual ordinary draft
 *   recovery) with a "may have partly run" warning — NEVER silently discarding the recording.
 * - On `rejected`, clears stale `uploaded` metadata ONLY when `result_status === "ephemeral_media_missing"`,
 *   queues meeting recovery without clobbering active meetings, and auto-restores AT MOST ONE matching
 *   clean ordinary composer atomically (including `+New` drafts rejected after thread binding).
 */
export interface RestoredDraft {
  requestId: string;
  text: string;
  files: FileItem[];
  provenance: string | null;
  restoreAsNewDraft: boolean;
  questionCtx?: DraftQuestionCtx | null;
  resultStatus?: string | null;
  waitingFor?: string | null;
  waitingId?: string | null;
}

export function resolveRestoredDraftContext(params: {
  slotKey: string;
  text: string;
  files: FileItem[];
  origCtx: DraftQuestionCtx | null;
  liveNow: { qid: string | null; parkedOcc: string | null; sessionId: string | null };
  resultStatus?: string | null;
  waitingFor?: string | null;
}): DraftQuestionCtx | null {
  const hasLiveQ = Boolean(params.liveNow.qid || params.liveNow.parkedOcc);
  const wasQuestionReply = params.resultStatus === "answer_rejected"
    || matches(params.waitingFor);
  function matches(wf?: string | null) {
    return wf === "answer_question"
      || wf === "answer_question_literal"
      || wf === "answer_question_skip"
      || wf === "parked_answer";
  }
  const missingOrigBinding = !params.origCtx && (hasLiveQ || wasQuestionReply);
  const qChanged = params.resultStatus === "question_closed"
    || missingOrigBinding
    || Boolean(params.origCtx && (params.origCtx.qid !== params.liveNow.qid || params.origCtx.parkedOcc !== params.liveNow.parkedOcc));
  if (!qChanged && !params.origCtx) return null;
  const conflictSig = `${params.text}::${params.files.map((f) => f.token).join(",")}`;
  return {
    slotKey: params.slotKey,
    qid: params.origCtx ? params.origCtx.qid : params.liveNow.qid,
    parkedOcc: params.origCtx ? params.origCtx.parkedOcc : params.liveNow.parkedOcc,
    sessionId: params.origCtx?.sessionId || params.liveNow.sessionId,
    ...(qChanged ? { staleConflict: true, conflictSig } : {}),
  };
}

export function reconcilePendingSnapshots(input: {
  pendingSnapshots: Record<string, PendingSendSnapshot>;
  rejectedSnapshots: Record<string, PendingSendSnapshot>;
  pendingRequests: Array<{ id: string; client_send_id?: string | null; thread_id?: string | null; admission_state: string; result_status?: string | null; error_detail?: string | null; text?: string; provenance?: string | null; waiting_for?: string | null; waiting_id?: string | null }>;
  trackedRequests?: Record<string, { id: string; thread_id?: string | null; admission_state: string; result_status?: string | null; error_detail?: string | null; text?: string; provenance?: string | null; waiting_for?: string | null; waiting_id?: string | null }> | null;
  queriedTrackIds?: Set<string>;
  activeThreadId: string | null;
  activeNewDraftId?: string | null;
  rejectedNewDraftReqId?: string | null;
  composerClean: boolean;
}): {
  mutated: boolean;
  autoRestoreDraft: RestoredDraft | null;
  recoveredMeetings: MeetingRecoveryPayload[];
  retiredMeeting: { requestIds: string[]; recordingIds: string[]; tokens: string[] };
  errors: string[];
} {
  let mutated = false;
  let autoRestoreDraft: RestoredDraft | null = null;
  const recoveredMeetings: MeetingRecoveryPayload[] = [];
  const retiredReqIds = new Set<string>();
  const retiredRecIds = new Set<string>();
  const retiredTokens = new Set<string>();
  const errors: string[] = [];
  const hasTrackedMap = input.trackedRequests !== undefined && input.trackedRequests !== null;

  const retireMeetingAncestors = (snap: PendingSendSnapshot) => {
    if (!snap.isMeeting) return;
    const recId = snap.meeting?.audio?.recordingId;
    const tok = snap.meeting?.audio?.uploaded?.token;
    if (recId) retiredRecIds.add(recId);
    if (tok) retiredTokens.add(tok);
    let cur = snap.meeting?.sourceRequestId;
    while (cur && !retiredReqIds.has(cur)) {
      retiredReqIds.add(cur);
      const prev = input.rejectedSnapshots[cur];
      if (prev?.meeting?.audio?.recordingId) retiredRecIds.add(prev.meeting.audio.recordingId);
      if (prev?.meeting?.audio?.uploaded?.token) retiredTokens.add(prev.meeting.audio.uploaded.token);
      delete input.rejectedSnapshots[cur];
      cur = prev?.meeting?.sourceRequestId;
    }
    for (const [k, other] of Object.entries(input.rejectedSnapshots)) {
      if (!other.isMeeting) continue;
      if (
        (other.meeting?.audio?.recordingId && retiredRecIds.has(other.meeting.audio.recordingId))
        || (other.meeting?.audio?.uploaded?.token && retiredTokens.has(other.meeting.audio.uploaded.token))
      ) {
        retiredReqIds.add(k);
        delete input.rejectedSnapshots[k];
      }
    }
  };

  for (const [reqId, snap] of Object.entries(input.pendingSnapshots)) {
    const tracked = hasTrackedMap ? input.trackedRequests![reqId] : undefined;
    const matched = tracked || input.pendingRequests.find((r) => r.id === reqId || (r.client_send_id && r.client_send_id === snap.clientSendId));
    const isPreAdmissionCancel = matched?.admission_state === "cancelled" && matched.result_status === "cancelled_before_admission";
    const isUnconfirmedCancel = (matched?.admission_state === "cancelled" && matched.result_status === "cancelled_unconfirmed")
      || (snap.isMeeting && matched?.admission_state === "steered_cancelled");
    const isSettledSteer = Boolean(matched && isSettledUnconfirmedSteer(matched));
    if (matched?.admission_state === "steer_uncertain" && !matched.error_detail) {
      continue;
    }
    // Keep meeting snapshots alive through `steered_queued` until `steered_applied` or terminal settlement!
    if (matched?.admission_state === "steered_queued") {
      if (snap.isMeeting) continue;
      delete input.pendingSnapshots[reqId];
      mutated = true;
      continue;
    }
    if (
      matched && (
        matched.admission_state === "rejected"
        || matched.admission_state === "interrupted"
        || isPreAdmissionCancel
        || isUnconfirmedCancel
        || isSettledSteer
      )
    ) {
      const isInterrupted = matched.admission_state === "interrupted";
      const preserveWithoutAutoRestore = isInterrupted || isPreAdmissionCancel || isUnconfirmedCancel || isSettledSteer;
      delete input.pendingSnapshots[reqId];
      const key = matched.id || reqId;
      mutated = true;
      if (isSettledSteer && !snap.isMeeting) {
        // Settled unconfirmed steer for an ordinary send: release snapshot cleanly without restoring into composer.
        continue;
      }
      const errText = isInterrupted
        ? (matched.error_detail || "Admission was interrupted before confirmation — check the conversation before retrying in case it partly ran.")
        : isPreAdmissionCancel
          ? "Paused or stopped before submission — your draft/recording is preserved."
          : isUnconfirmedCancel
            ? "Stopped while admission was unconfirmed — check the conversation before retrying in case it partly ran."
            : isSettledSteer
              ? (matched.error_detail || "Steer could not be confirmed before the prior turn ended — check the conversation before retrying.")
              : (matched.error_detail || "Message could not be started.");
      input.rejectedSnapshots[key] = {
        ...snap,
        requestId: key,
        threadId: matched.thread_id ?? snap.threadId ?? null,
        provenance: snap.provenance ?? matched.provenance ?? null,
        resultStatus: matched.result_status ?? null,
        admissionState: matched.admission_state,
        errorDetail: errText,
      };
      if (snap.isMeeting && snap.meeting) {
        const audioMissing = matched.result_status === "ephemeral_media_missing";
        const restoredMeeting: MeetingRecoveryPayload = audioMissing && snap.meeting.audio
          ? { ...snap.meeting, audio: { ...snap.meeting.audio, uploaded: undefined, uploadedAt: undefined } }
          : snap.meeting;
        input.rejectedSnapshots[key].meeting = restoredMeeting;
        recoveredMeetings.push({
          ...restoredMeeting,
          sourceRequestId: key,
          error: isInterrupted
            ? "Meeting admission was interrupted before confirmation — your recording and notes are preserved below (check the conversation before retrying in case it partly ran)."
            : isPreAdmissionCancel
              ? "Meeting synthesis was paused/stopped before submission — your recording and notes are preserved below so you can Download or Retry."
              : isUnconfirmedCancel
                ? "Meeting synthesis was stopped while admission was unconfirmed — your recording and notes are preserved below (check the conversation before retrying in case it partly ran)."
                : isSettledSteer
                  ? "Meeting steer could not be confirmed before the prior turn ended — your notes/recording are preserved below (check the conversation before retrying)."
                  : (matched.error_detail || "Meeting synthesis could not be started — your recording and notes are restored below."),
        });
      } else {
        // Apply identical draft-identity isolation to auto-restore: unbound `+New` failures NEVER leak into unrelated threads,
        // while explicit `/new` typed in an existing thread auto-restores into `+New` if the user is still on that origin thread!
        const matchesActive = input.activeNewDraftId
          ? (reqId === input.rejectedNewDraftReqId || snap.newDraftId === input.activeNewDraftId)
          : (snap.isExplicitNew && !snap.newDraftId
              ? (snap.originThreadId ?? null) === input.activeThreadId
              : (matched.thread_id
                  ? matched.thread_id === input.activeThreadId
                  : (!snap.newDraftId && input.activeThreadId === null)));
        if (!preserveWithoutAutoRestore && !autoRestoreDraft && input.composerClean && matchesActive) {
          const restored = resolveDraftRestore({ snap, req: matched });
          autoRestoreDraft = {
            requestId: key,
            ...restored,
            ...(snap.questionCtx ? { questionCtx: snap.questionCtx } : {}),
            ...(matched.result_status ? { resultStatus: matched.result_status } : {}),
            ...(matched.waiting_for ? { waitingFor: matched.waiting_for } : {}),
            ...(matched.waiting_id ? { waitingId: matched.waiting_id } : {}),
          };
        }
        errors.push(errText);
      }
      continue;
    }
    if (matched && IN_FLIGHT_ADMISSION.has(matched.admission_state)) {
      continue;
    }
    if (matched && CONFIRMED_HANDOFF_ADMISSION.has(matched.admission_state)) {
      delete input.pendingSnapshots[reqId];
      retireMeetingAncestors(snap);
      mutated = true;
      continue;
    }
    if (matched) {
      // Unknown non-confirmed admission state: keep snapshot safely rather than discarding recovery data.
      continue;
    }
    // Only release an unmatched snapshot if THIS overview explicitly queried `reqId` and returned a valid tracked map omitting it.
    if (hasTrackedMap && input.queriedTrackIds?.has(reqId)) {
      delete input.pendingSnapshots[reqId];
      retireMeetingAncestors(snap);
      mutated = true;
    }
  }
  return {
    mutated,
    autoRestoreDraft,
    recoveredMeetings,
    retiredMeeting: {
      requestIds: Array.from(retiredReqIds),
      recordingIds: Array.from(retiredRecIds),
      tokens: Array.from(retiredTokens),
    },
    errors,
  };
}
import type { SettingsSubTab } from "./views/SettingsView";

const CommandPalette = lazy(() => import("./components/CommandPalette").then((m) => ({ default: m.CommandPalette })));
const ConnectionsView = lazy(() => import("./views/ConnectionsView").then((m) => ({ default: m.ConnectionsView })));
const FilesView = lazy(() => import("./views/FilesView").then((m) => ({ default: m.FilesView })));
const MemoryView = lazy(() => import("./views/MemoryView").then((m) => ({ default: m.MemoryView })));
const ScheduleView = lazy(() => import("./views/ScheduleView").then((m) => ({ default: m.ScheduleView })));
const SettingsView = lazy(() => import("./views/SettingsView").then((m) => ({ default: m.SettingsView })));

const viewFallback = <div className="muted" style={{ padding: 24 }}>Loading…</div>;

type AuthState = { authenticated: boolean; mode: "local" | "hub"; tenant_id?: string };
const MainView = ({ label, children }: { label: string; children: React.ReactNode }) => (
  <main style={{ display: "contents" }} aria-label={label}>{children}</main>
);

const safeDecodeUri = (raw: string): string => {
  try { return decodeURIComponent(raw); } catch { return raw; }
};

class DeskErrorBoundary extends React.Component<{ children: React.ReactNode }, { err: string | null }> {
  state = { err: null as string | null };
  static getDerivedStateFromError(error: Error) { return { err: error?.message || "Unexpected interface error" }; }
  render() {
    if (!this.state.err) return this.props.children;
    return (
      <div className="auth-screen">
        <div className="card stack" style={{ maxWidth: 420, gap: 12 }}>
          <h2 style={{ margin: 0, fontSize: 18 }}>Personal Desk encountered an error</h2>
          <p className="muted" style={{ margin: 0, fontSize: 13 }}>{this.state.err}</p>
          <button type="button" className="btn primary sm" onClick={() => window.location.reload()}>Reload Desk</button>
        </div>
      </div>
    );
  }
}

export function resolveLiveQuestionContext(
  overview: Overview | null,
  threadId: string | null,
): { qid: string | null; parkedOcc: string | null; sessionId: string | null } {
  if (!threadId) return { qid: null, parkedOcc: null, sessionId: null };
  const thr = (overview?.threads || []).find((t) => t.id === threadId);
  const qid = thr && "effective_question_id" in thr
    ? (thr.effective_question_id || null)
    : (overview?.pending_decisions || []).find(
        (d) => d.thread_id === threadId && d.kind === "question" && d.status === "pending" && d.decision_id && d.decision_id !== "pending",
      )?.decision_id || null;
  const pDec = !qid
    ? (overview?.pending_decisions || []).find(
        (d) => d.thread_id === threadId && d.kind === "question" && d.status === "pending" && d.decision_id === "pending",
      ) || null
    : null;
  const parkedOcc = pDec
    ? ((pDec.meta?.parked_occ as string | undefined)?.trim() || pDec.turn_id || pDec.request_id || pDec.id || null)
    : (!qid && thr?.state === "waiting" && thr?.waiting_for === "question:pending" ? (thr.last_turn_id || null) : null);
  return { qid, parkedOcc, sessionId: thr?.kageha_session_id || null };
}

export function normMemoryLine(s: string): string {
  return s.normalize("NFC").replace(/^[-*•]\s+/, "").replace(/[^\p{L}\p{M}\p{N}\s]/gu, "").replace(/\s+/g, " ").trim().toLowerCase();
}

export function prepareDeskWireText(baseText: string, isNewDraft: boolean, hasFiles: boolean): { text: string; wireText: string; isBareNewCmd: boolean } {
  const text = rustTrim(baseText) || (hasFiles ? "(attached file)" : "");
  const lower = text.toLowerCase();
  const isBareNewCmd = !hasFiles && (lower === "/new" || lower === "new topic" || lower === "new topic:" || lower === "fresh topic" || lower === "start fresh");
  const hasBackendNewPrefix = stripNewTopicPrefix(text).hadPrefix;
  return { text, wireText: text && isNewDraft && !isBareNewCmd && !hasBackendNewPrefix ? `/new ${text}` : text, isBareNewCmd };
}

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
      const onLoopback = isLoopbackHost();
      const [magic, invite, pair] = [hash.get("magic"), hash.get("invite"), hash.get("pair")];
      try {
        if (pair) {
          await apiSend("/api/auth/pair", "POST", { code: pair });
          window.history.replaceState(null, "", window.location.pathname);
        } else if (magic || invite) {
          await apiSend(magic ? "/api/auth/magic" : "/api/auth/invite", "POST", magic ? { token: magic } : { code: invite });
          window.history.replaceState(null, "", window.location.pathname);
        }
        let me = await api<AuthState>("/api/auth/me");
        if (!me.authenticated && me.mode === "local" && onLoopback && !magic && !invite && !pair) {
          const auto = await apiSend<{ tenant_id?: string }>("/api/auth/local", "POST", {}).catch(() => null);
          if (auto) me = { authenticated: true, mode: "local", tenant_id: auto.tenant_id || "default" };
        }
        setAuth(me);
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
    <DeskErrorBoundary>
      <AuthenticatedDesk
        key={auth.tenant_id || "default"} tenantId={auth.tenant_id || "default"} mode={auth.mode}
        onSessionExpired={() => { setAuthInitialTab("signin"); setAuth({ authenticated: false, mode: auth.mode }); }}
        onTenantChanged={(nextId) => setAuth({ authenticated: true, mode: auth.mode, tenant_id: nextId })}
      />
    </DeskErrorBoundary>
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
  const profileRef = useRef<OwnerProfile>(profile);
  profileRef.current = profile;
  const profileEditGenRef = useRef(0);
  const profileReadGenRef = useRef(0);
  const [profileBusy, setProfileBusy] = useState<"profile" | "clr" | null>(null);
  const profileBusyRef = useRef<"profile" | "clr" | null>(null);
  const [profileConflict, setProfileConflict] = useState<ProfileConflict | null>(null);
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
  const thinkClientIdsRef = useRef<Map<string, string>>(new Map());
  const parkedClientIdsRef = useRef<Map<string, string>>(new Map());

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
  const [uploadingCount, setUploadingCount] = useState(0);
  const uploading = uploadingCount > 0;
  const [sending, setSending] = useState(false);
  const [newDraftId, setNewDraftId] = useState<string | null>(null);
  const newDraftMode = newDraftId !== null;
  const [newDraftReqId, setNewDraftReqId] = useState<string | null>(null);
  const [acceptedSends, setAcceptedSends] = useState<Array<{ requestId: string; clientSendId: string; threadId: string | null; text: string; createdAt: number }>>([]);
  const threadDraftsRef = useRef<Record<string, { draft: string; files: FileItem[]; provenance: string | null; questionCtx: DraftQuestionCtx | null; draftKey: { sig: string; id: string } | null }>>({});
  const spaceRef = useRef<NavSpace>(space);
  spaceRef.current = space;
  const didInitialMountRef = useRef(false);

  const dirtyProfile = useRef(false);
  const [coreSeq, ovSeq, threadGenRef] = [useRef(0), useRef(0), useRef(0)];
  const ovInFlightIdRef = useRef(0);
  const ovInFlightRef = useRef<{ id: number; tid: string | null; promise: Promise<boolean> } | null>(null);
  const ovTrailingTidRef = useRef<{ pending: boolean; tid: string | null }>({ pending: false, tid: null });
  const spaceSeqMap = useRef<Record<NavSpace, number>>({ desk: 0, schedule: 0, files: 0, connections: 0, memory: 0, settings: 0 });
  const activeThreadRef = useRef<string | null>(null);
  const newDraftIdRef = useRef<string | null>(null);
  const newDraftPendingRef = useRef<{ draftId: string; requestId: string; clientSendId: string } | null>(null);
  const pendingSnapshotsRef = useRef<Record<string, PendingSendSnapshot>>({});
  const rejectedSnapshotsRef = useRef<Record<string, PendingSendSnapshot>>({});
  const trackCursorRef = useRef(0);
  const [pendingSnapshotCount, setPendingSnapshotCount] = useState(0);
  const [rejectedDrafts, setRejectedDrafts] = useState<RejectedDraftRecord[]>([]);
  const [suppressedFailedIds, setSuppressedFailedIds] = useState<Record<string, boolean>>({});
  const restoredFailedReqRef = useRef<{ reqId: string; slotKey: string } | null>(null);
  const [recoveredMeetings, setRecoveredMeetings] = useState<MeetingRecoveryPayload[]>([]);
  const deletedFileSeqRef = useRef(0);
  const [deletedFileEvent, setDeletedFileEvent] = useState<{ token: string; seq: number } | null>(null);
  const suppressFailedIds = useCallback((...ids: Array<string | null | undefined>) => {
    const valid = ids.filter((id): id is string => Boolean(id));
    if (!valid.length) return;
    setSuppressedFailedIds((prev) => {
      if (valid.every((id) => prev[id])) return prev;
      const next = { ...prev };
      for (const id of valid) next[id] = true;
      return next;
    });
  }, []);
  const syncRejectedDrafts = useCallback(() => {
    setRejectedDrafts(
      Object.values(rejectedSnapshotsRef.current)
        .filter((s) => !s.isMeeting)
        .map((s) => ({
          id: s.requestId,
          threadId: s.threadId ?? null,
          newDraftId: s.newDraftId ?? null,
          text: s.text,
          admissionState: s.admissionState || "rejected",
          errorDetail: s.errorDetail || "Message could not be started.",
          createdAt: s.createdAt,
        })),
    );
  }, []);
  const invalidateUploadedToken = useCallback((tok: string, removeFromComposer = false) => {
    setDeletedFileEvent({ token: tok, seq: ++deletedFileSeqRef.current });
    if (removeFromComposer) {
      setAttachedFiles((p) => p.filter((f) => f.token !== tok));
      for (const slot of Object.values(threadDraftsRef.current)) {
        slot.files = slot.files.filter((f) => f.token !== tok);
      }
    }
    for (const map of [pendingSnapshotsRef.current, rejectedSnapshotsRef.current]) {
      for (const snap of Object.values(map)) {
        if (removeFromComposer) snap.files = snap.files.filter((f) => f.token !== tok);
        if (snap.meeting?.audio?.uploaded?.token === tok) {
          snap.meeting = { ...snap.meeting, audio: { ...snap.meeting.audio, uploaded: undefined, uploadedAt: undefined } };
        }
      }
    }
    setRecoveredMeetings((prev) => prev.map((m) => (
      m.audio?.uploaded?.token === tok
        ? { ...m, audio: { ...m.audio, uploaded: undefined, uploadedAt: undefined } }
        : m
    )));
  }, []);
  const purgeMeetingEntries = useCallback((opts: { recordingId?: string; token?: string; sourceRequestId?: string; removeWhole?: boolean }) => {
    const { recordingId, token, sourceRequestId, removeWhole } = opts;
    const toSuppress: string[] = [];
    if (sourceRequestId) {
      delete rejectedSnapshotsRef.current[sourceRequestId];
      toSuppress.push(sourceRequestId);
    }
    for (const map of [pendingSnapshotsRef.current, rejectedSnapshotsRef.current]) {
      for (const [k, snap] of Object.entries(map)) {
        const matchSrc = Boolean(sourceRequestId && (k === sourceRequestId || snap.meeting?.sourceRequestId === sourceRequestId));
        const matchRec = Boolean(recordingId && snap.meeting?.audio?.recordingId === recordingId);
        const matchTok = Boolean(token && snap.meeting?.audio?.uploaded?.token === token);
        if (matchSrc || matchRec || matchTok) {
          if (removeWhole && map === rejectedSnapshotsRef.current) {
            delete map[k];
            toSuppress.push(k);
            continue;
          }
          if (snap.meeting?.audio && (matchRec || matchTok)) {
            snap.meeting = { ...snap.meeting, audio: null };
          }
        }
        if (token) snap.files = snap.files.filter((f) => f.token !== token);
      }
    }
    if (toSuppress.length) suppressFailedIds(...toSuppress);
    setRecoveredMeetings((prev) => {
      if (removeWhole) {
        return prev.filter((m) =>
          !(sourceRequestId && m.sourceRequestId === sourceRequestId)
          && !(recordingId && m.audio?.recordingId === recordingId)
          && !(token && m.audio?.uploaded?.token === token),
        );
      }
      return prev.map((m) => (
        m.audio && ((recordingId && m.audio.recordingId === recordingId) || (token && m.audio.uploaded?.token === token))
          ? { ...m, audio: null }
          : m
      ));
    });
  }, [suppressFailedIds]);
  const hasLoadedOlderRef = useRef(false);
  const draftKeyRef = useRef<{ sig: string; id: string } | null>(null);
  const meetingKeyRef = useRef<{ sig: string; id: string } | null>(null);
  const draftQuestionCtxRef = useRef<DraftQuestionCtx | null>(null);
  const consumedShareDraftsRef = useRef<Set<string>>(new Set());
  const inFlightShareDraftsRef = useRef<Set<string>>(new Set());
  const draftRef = useRef(draft);
  const attachedRef = useRef(attachedFiles);
  activeThreadRef.current = activeThreadId;
  newDraftIdRef.current = newDraftId;
  draftRef.current = draft;
  attachedRef.current = attachedFiles;

  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const toastSeq = useRef(1);
  const [draftProvenance, setDraftProvenance] = useState<string | null>(null);
  const draftProvRef = useRef<string | null>(null);
  draftProvRef.current = draftProvenance;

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

  useEffect(() => {
    const root = document.documentElement;
    root.setAttribute("data-theme", theme);
    localStorage.setItem("yori_theme", theme);
    const mq = window.matchMedia?.("(prefers-color-scheme: dark)");
    const syncResolved = () => {
      root.dataset.resolvedTheme = theme === "dark" || (theme === "system" && Boolean(mq?.matches)) ? "dark" : "light";
    };
    syncResolved();
    if (theme === "system" && mq?.addEventListener) {
      mq.addEventListener("change", syncResolved);
      return () => mq.removeEventListener("change", syncResolved);
    }
  }, [theme]);

  const draftSlotKey = (tid: string | null, draftId: string | null) => (draftId ? `new:${draftId}` : (tid || "__all__"));

  useEffect(() => {
    const slotKey = draftSlotKey(activeThreadId, newDraftId);
    if (!rustTrim(draft) && attachedFiles.length === 0) {
      restoredFailedReqRef.current = null;
      if (draftQuestionCtxRef.current?.slotKey === slotKey) draftQuestionCtxRef.current = null;
      return;
    }
    if (newDraftId || !activeThreadId) {
      if (draftQuestionCtxRef.current?.slotKey === slotKey && draftQuestionCtxRef.current.staleConflict) {
        const curSig = `${draft}::${attachedFiles.map((f) => f.token).join(",")}`;
        if (curSig !== draftQuestionCtxRef.current.conflictSig) draftQuestionCtxRef.current = null;
      }
      return;
    }
    if (draftQuestionCtxRef.current?.slotKey !== slotKey || draftQuestionCtxRef.current.staleConflict) {
      if (draftQuestionCtxRef.current?.staleConflict) {
        const curSig = `${draft}::${attachedFiles.map((f) => f.token).join(",")}`;
        if (curSig === draftQuestionCtxRef.current.conflictSig) return;
      }
      const { qid, parkedOcc, sessionId } = resolveLiveQuestionContext(overview, activeThreadId);
      draftQuestionCtxRef.current = { slotKey, qid, parkedOcc, sessionId };
    }
  }, [activeThreadId, attachedFiles.length, draft, newDraftId, overview]);

  const resetForThread = useCallback((nextTid: string | null, nextNewDraftId: string | null = null) => {
    const prevKey = draftSlotKey(activeThreadRef.current, newDraftIdRef.current);
    if (!prevKey.startsWith("new:")) {
      threadDraftsRef.current[prevKey] = {
        draft: draftRef.current,
        files: attachedRef.current,
        provenance: draftProvRef.current,
        questionCtx: draftQuestionCtxRef.current?.slotKey === prevKey ? draftQuestionCtxRef.current : null,
        draftKey: draftKeyRef.current,
      };
    } else {
      delete threadDraftsRef.current[prevKey];
    }
    const nextKey = draftSlotKey(nextTid, nextNewDraftId);
    const saved = nextNewDraftId ? undefined : threadDraftsRef.current[nextKey];
    setDraft(saved?.draft || "");
    setAttachedFiles(saved?.files || []);
    setDraftProvenance(saved?.provenance || null);
    draftKeyRef.current = saved?.draftKey || null;
    draftQuestionCtxRef.current = saved?.questionCtx || null;
    restoredFailedReqRef.current = null;
    setNewDraftId(nextNewDraftId);
    newDraftIdRef.current = nextNewDraftId;
    newDraftPendingRef.current = null;
    setNewDraftReqId(null);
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

  const overviewRequest = useCallback((tid: string | null): { url: string; trackedIds: Set<string> } => {
    const params = new URLSearchParams({ limit: "40" });
    if (tid) params.set("thread_id", tid);
    const idSet = new Set<string>(Object.keys(pendingSnapshotsRef.current));
    if (newDraftPendingRef.current?.requestId) idSet.add(newDraftPendingRef.current.requestId);
    const { batch, nextCursor } = selectTrackRequestBatch(Array.from(idSet), trackCursorRef.current, 16);
    trackCursorRef.current = nextCursor;
    if (batch.length > 0) params.set("track_requests", batch.join(","));
    return { url: `/api/desk/overview?${params}`, trackedIds: new Set(batch) };
  }, []);

  const clearDecisionUi = (id: string) => setDecisionUi((p) => { const next = { ...p }; delete next[id]; return next; });

  const applyRestoredDraftContext = useCallback((
    slotKey: string,
    ov: Overview | null,
    targetTid: string | null,
    restored: { text: string; files: FileItem[]; origCtx: DraftQuestionCtx | null; resultStatus?: string | null; waitingFor?: string | null },
  ) => {
    const nextCtx = resolveRestoredDraftContext({
      slotKey,
      text: restored.text,
      files: restored.files,
      origCtx: restored.origCtx,
      liveNow: resolveLiveQuestionContext(ov, targetTid),
      resultStatus: restored.resultStatus,
      waitingFor: restored.waitingFor,
    });
    if (nextCtx) draftQuestionCtxRef.current = nextCtx;
  }, []);

  const applyOverview = useCallback((ov: Overview, gen: number, queriedTrackIds?: Set<string>) => {
    if (gen !== threadGenRef.current) return false;
    if (ov.tenant?.id && ov.tenant.id !== tenantId) { onTenantChanged(ov.tenant.id); return false; }
    // Always keep untouched server tenant fields fresh; SettingsView overlays local tenantDraft cleanly.
    setOverview(ov);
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
    const pendingReqs = ov.pending_requests || [];
    const trackedMap = ov.tracked_requests ?? null;
    const knownReqIds = new Set(pendingReqs.map((r) => r.id));
    const knownClientIds = new Set(pendingReqs.map((r) => r.client_send_id).filter(Boolean));
    const settledInMsgs = headMsgs.filter((m) => m.direction === "in" && m.channel_id === "desk");
    const now = Date.now();
    setAcceptedSends((prev) => prev.filter((s) =>
      !knownReqIds.has(s.requestId) && !knownClientIds.has(s.clientSendId)
      && !(trackedMap && s.requestId in trackedMap && !IN_FLIGHT_ADMISSION.has(trackedMap[s.requestId].admission_state))
      && !settledInMsgs.some((m) => m.request_id === s.requestId || (m.client_send_id && m.client_send_id === s.clientSendId))
      && now - s.createdAt < 10_000,
    ));
    const pendingNew = newDraftPendingRef.current;
    let rejectedNewDraftReqId: string | null = null;
    if (pendingNew && newDraftIdRef.current === pendingNew.draftId) {
      const trackedNew = trackedMap?.[pendingNew.requestId];
      const matchedReq = trackedNew || pendingReqs.find((r) => r.id === pendingNew.requestId || (r.client_send_id && r.client_send_id === pendingNew.clientSendId));
      const boundReq = matchedReq && matchedReq.admission_state !== "rejected" && matchedReq.thread_id ? matchedReq : null;
      const settledMsg = settledInMsgs.find((m) => m.request_id === pendingNew.requestId || (m.client_send_id && m.client_send_id === pendingNew.clientSendId));
      const resolvedTid = boundReq?.thread_id || settledMsg?.thread_id || null;
      if (matchedReq?.admission_state === "rejected") {
        rejectedNewDraftReqId = pendingNew.requestId;
        newDraftPendingRef.current = null;
        setNewDraftReqId(null);
      } else if (resolvedTid) {
        newDraftPendingRef.current = null;
        setNewDraftReqId(null);
        setNewDraftId(null);
        newDraftIdRef.current = null;
        setActiveThreadId(resolvedTid);
        activeThreadRef.current = resolvedTid;
        setAcceptedSends((prev) => prev.map((s) => (s.requestId === pendingNew.requestId ? { ...s, threadId: resolvedTid } : s)));
        const targetHash = `#desk/t/${encodeURIComponent(resolvedTid)}`;
        if (window.location.hash !== targetHash) window.history.replaceState(null, "", `${window.location.pathname}${targetHash}`);
        setMessageMap(Object.fromEntries(headMsgs.filter((m) => m.thread_id === resolvedTid).map((m) => [m.id, m])));
      } else if (
        (matchedReq && !IN_FLIGHT_ADMISSION.has(matchedReq.admission_state))
        || (trackedMap !== null && queriedTrackIds?.has(pendingNew.requestId) && !matchedReq)
      ) {
        newDraftPendingRef.current = null;
        setNewDraftReqId(null);
      }
    }
    const rec = reconcilePendingSnapshots({
      pendingSnapshots: pendingSnapshotsRef.current,
      rejectedSnapshots: rejectedSnapshotsRef.current,
      pendingRequests: pendingReqs,
      trackedRequests: trackedMap,
      queriedTrackIds,
      activeThreadId: activeThreadRef.current,
      activeNewDraftId: newDraftIdRef.current,
      rejectedNewDraftReqId,
      composerClean: !rustTrim(draftRef.current) && attachedRef.current.length === 0,
    });
    if (rec.mutated) {
      setPendingSnapshotCount(Object.keys(pendingSnapshotsRef.current).length);
      syncRejectedDrafts();
    }
    if (rec.retiredMeeting.requestIds.length || rec.retiredMeeting.recordingIds.length || rec.retiredMeeting.tokens.length) {
      if (rec.retiredMeeting.requestIds.length) suppressFailedIds(...rec.retiredMeeting.requestIds);
      const rReqs = new Set(rec.retiredMeeting.requestIds);
      const rRecs = new Set(rec.retiredMeeting.recordingIds);
      const rToks = new Set(rec.retiredMeeting.tokens);
      setRecoveredMeetings((prev) => prev.filter((m) =>
        !(m.sourceRequestId && rReqs.has(m.sourceRequestId))
        && !(m.audio?.recordingId && rRecs.has(m.audio.recordingId))
        && !(m.audio?.uploaded?.token && rToks.has(m.audio.uploaded.token)),
      ));
    }
    if (rec.recoveredMeetings.length > 0) {
      suppressFailedIds(...rec.recoveredMeetings.map((m) => m.sourceRequestId));
      setRecoveredMeetings((prev) => {
        const next = [...prev];
        for (const item of rec.recoveredMeetings) {
          if (!item.sourceRequestId || !next.some((x) => x.sourceRequestId === item.sourceRequestId)) next.push(item);
        }
        return next;
      });
    }
    if (rec.autoRestoreDraft) {
      let restoreNewId = newDraftIdRef.current;
      let restoreTid = activeThreadRef.current;
      if (rec.autoRestoreDraft.restoreAsNewDraft && !restoreNewId) {
        restoreNewId = makeClientRequestId("newdraft");
        restoreTid = null;
        resetForThread(null, restoreNewId);
        if (window.location.hash !== "#desk") window.history.replaceState(null, "", `${window.location.pathname}#desk`);
      }
      const restoreSlotKey = draftSlotKey(restoreTid, restoreNewId);
      restoredFailedReqRef.current = {
        reqId: rec.autoRestoreDraft.requestId,
        slotKey: restoreSlotKey,
      };
      // Preserve question context & block blind resend after reload or replacement.
      applyRestoredDraftContext(restoreSlotKey, ov, restoreTid, {
        text: rec.autoRestoreDraft.text,
        files: rec.autoRestoreDraft.files,
        origCtx: rec.autoRestoreDraft.questionCtx ?? null,
        resultStatus: rec.autoRestoreDraft.resultStatus,
        waitingFor: rec.autoRestoreDraft.waitingFor,
      });
      setDraft(rec.autoRestoreDraft.text);
      setAttachedFiles(rec.autoRestoreDraft.files);
      setDraftProvenance(rec.autoRestoreDraft.provenance);
    }
    for (const msg of rec.errors) onError(msg);
    return true;
  }, [applyRestoredDraftContext, onError, onTenantChanged, resetForThread, suppressFailedIds, syncRejectedDrafts, tenantId]);

  const fetchOwnerProfile = useCallback(() => {
    const readGen = ++profileReadGenRef.current;
    return api<{ profile?: OwnerProfile | null }>("/api/desk/profile")
      .then((d) => {
        const res = applyProfileFetchResult({
          readGen,
          currentReadGen: profileReadGenRef.current,
          dirty: dirtyProfile.current,
          mutating: profileBusyRef.current !== null,
          response: d,
        });
        if (res.apply && res.nextProfile) {
          profileRef.current = res.nextProfile;
          setProfile(res.nextProfile);
        }
      })
      .catch(() => {});
  }, []);

  const refreshSpace = useCallback(async (target: NavSpace, reachable: boolean) => {
    const seq = ++spaceSeqMap.current[target];
    const tasks: Array<Promise<void>> = [];
    const load = (path: string, apply: (d: any) => void) =>
      tasks.push(api<any>(path).then((d) => { if (seq === spaceSeqMap.current[target]) apply(d); }).catch(() => {}));

    if (target === "desk" || target === "connections") {
      load("/api/desk/channels", (d) => { setChannels(d.channels || {}); if (d.public_url) setPublicUrl(d.public_url); });
    }
    if (target === "files") load("/api/desk/files", (d) => setFiles(d.files || []));
    if (target === "desk") {
      if (reachable) {
        tasks.push(fetchOwnerProfile());
        load("/api/desk/kageha/responsibilities", (d) => setResponsibilities(d.responsibilities || []));
        tasks.push(
          api<WorkInbox>("/api/desk/kageha/work-inbox")
            .then((d) => {
              if (seq !== spaceSeqMap.current[target]) return;
              const valid = Boolean(d && Array.isArray(d.attention) && Array.isArray(d.results) && Array.isArray(d.surfaces) && typeof d.phone_available === "boolean");
              setWorkInbox(valid ? d : null);
              setWorkInboxStatus(valid ? "ok" : "unsupported");
            })
            .catch((err: any) => {
              if (seq !== spaceSeqMap.current[target]) return;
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
        tasks.push(fetchOwnerProfile());
        load("/api/desk/kageha/grants", (d) => setGrants(d.grants || []));
        load("/api/desk/kageha/grants/suggestions", (d) => setSuggestions(d.suggestions || []));
        load("/api/desk/kageha/extensions/skills", (d) => setSkills(d.skills || []));
      } else if (target === "settings") {
        load("/api/desk/integrations", (d) => { setIntegrations(d || {}); if (d?.public_url) setPublicUrl(d.public_url); });
        load("/api/desk/kageha/meta", (d) => setKagehaMeta(d || null));
      }
    }
    await Promise.allSettled(tasks);
  }, [fetchOwnerProfile]);

  const refreshChannelsOnly = useCallback(async () => {
    try {
      const d = await api<any>("/api/desk/channels");
      setChannels(d.channels || {});
      if (d.public_url) setPublicUrl(d.public_url);
    } catch { /* ignore */ }
  }, []);

  const refreshOverviewOnly = useCallback(async (overrideTid?: string | null): Promise<boolean> => {
    const targetTid = overrideTid !== undefined ? overrideTid : activeThreadRef.current;
    if (ovInFlightRef.current && ovInFlightRef.current.tid === targetTid) {
      ovTrailingTidRef.current = { pending: true, tid: targetTid };
      return ovInFlightRef.current.promise;
    }
    const myId = ++ovInFlightIdRef.current;
    const runFetch = async (): Promise<boolean> => {
      const [seq, gen] = [++ovSeq.current, threadGenRef.current];
      const req = overviewRequest(targetTid);
      try {
        const ov = await api<Overview>(req.url);
        return seq === ovSeq.current && gen === threadGenRef.current ? applyOverview(ov, gen, req.trackedIds) : false;
      } catch (e: any) {
        if (e instanceof ApiError && e.status === 401) onSessionExpired();
        return false;
      }
    };
    const promise = (async () => {
      try {
        return await runFetch();
      } finally {
        if (ovInFlightRef.current?.id === myId) {
          ovInFlightRef.current = null;
          if (ovTrailingTidRef.current.pending) {
            const trailingTid = ovTrailingTidRef.current.tid;
            ovTrailingTidRef.current = { pending: false, tid: null };
            if (trailingTid === activeThreadRef.current) {
              void refreshOverviewOnly(trailingTid);
            }
          }
        }
      }
    })();
    ovInFlightRef.current = { id: myId, tid: targetTid, promise };
    return promise;
  }, [applyOverview, onSessionExpired, overviewRequest]);

  const refreshCore = useCallback(async (alsoLoadSpace?: NavSpace): Promise<boolean> => {
    const [seq, oSeq, gen] = [++coreSeq.current, ++ovSeq.current, threadGenRef.current];
    const req = overviewRequest(activeThreadRef.current);
    setSyncing(true);
    try {
      const [ovOk, rd] = await Promise.all([
        api<Overview>(req.url).then((ov) => (oSeq === ovSeq.current && gen === threadGenRef.current ? applyOverview(ov, gen, req.trackedIds) : true)),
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
  }, [applyOverview, onError, onSessionExpired, overviewRequest, refreshSpace]);

  const refreshSecurity = useCallback(async () => {
    if (mode !== "hub") return;
    try {
      setSecurity(await api<AuthSecuritySummary>("/api/desk/auth/security"));
    } catch { /* ignore when unavailable */ }
  }, [mode]);

  const refreshAll = useCallback(async () => {
    await Promise.all([refreshCore(space), mode === "hub" ? refreshSecurity() : Promise.resolve()]);
  }, [mode, refreshCore, refreshSecurity, space]);

  const mutateProfileDraft = useCallback((updater: (cur: OwnerProfile) => OwnerProfile) => {
    profileEditGenRef.current += 1;
    profileReadGenRef.current += 1;
    dirtyProfile.current = true;
    const next = updater(profileRef.current);
    profileRef.current = next;
    setProfile(next);
  }, []);

  const saveOwnerProfile = useCallback(async () => {
    if (profileBusyRef.current !== null) return;
    const savedGen = profileEditGenRef.current;
    const submitted = profileRef.current;
    profileReadGenRef.current += 1;
    profileBusyRef.current = "profile";
    setProfileBusy("profile");
    setProfileConflict(null);
    try {
      const res = await apiSend<any>("/api/desk/profile", "PUT", { ...submitted, expected_revision: submitted.revision ?? 0 });
      profileReadGenRef.current += 1;
      const outcome = applyProfileMutationResult({
        savedGen,
        currentGen: profileEditGenRef.current,
        currentProfile: profileRef.current,
        submittedRevision: submitted.revision,
        serverProfile: res?.profile,
      });
      dirtyProfile.current = !outcome.clearDirty;
      profileRef.current = outcome.nextProfile;
      setProfile(outcome.nextProfile);
      onNotice(outcome.preservedNewerEdits
        ? "Previous facts saved — click Save Facts again to save your newer edits."
        : "Remembered facts saved.");
      await refreshAll();
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409 && err.data?.conflict) {
        setProfileConflict({ current_revision: err.data.current_revision, current_profile: err.data.current_profile || {} });
      }
      onError(err.message);
    } finally {
      profileBusyRef.current = null;
      setProfileBusy(null);
    }
  }, [onError, onNotice, refreshAll]);

  const clearOwnerProfile = useCallback(async () => {
    if (profileBusyRef.current !== null) return;
    const savedGen = profileEditGenRef.current;
    profileReadGenRef.current += 1;
    profileBusyRef.current = "clr";
    setProfileBusy("clr");
    try {
      const delRes = await apiSend<{ deleted?: boolean }>("/api/desk/profile", "DELETE");
      if (!isProfileDeleteConfirmed(delRes)) {
        throw new Error("Could not confirm owner memory deletion — your remembered facts were preserved.");
      }
      profileReadGenRef.current += 1;
      const outcome = applyProfileMutationResult({
        savedGen,
        currentGen: profileEditGenRef.current,
        currentProfile: profileRef.current,
        cleared: true,
      });
      dirtyProfile.current = !outcome.clearDirty;
      profileRef.current = outcome.nextProfile;
      setProfile(outcome.nextProfile);
      setProfileConflict(null);
      onNotice(outcome.preservedNewerEdits
        ? "Previous facts cleared — click Save Facts to save your newer edits."
        : "Owner memory cleared.");
      await refreshAll();
    } catch (err: any) {
      onError(err.message);
    } finally {
      profileBusyRef.current = null;
      setProfileBusy(null);
    }
  }, [onError, onNotice, refreshAll]);

  const loadLatestConflictProfile = useCallback(() => {
    if (!profileConflict || profileBusyRef.current !== null) return;
    profileEditGenRef.current += 1;
    profileReadGenRef.current += 1;
    dirtyProfile.current = false;
    const next = { ...profileConflict.current_profile, revision: profileConflict.current_revision };
    profileRef.current = next;
    setProfile(next);
    setProfileConflict(null);
    onNotice("Loaded latest facts.");
  }, [onNotice, profileConflict]);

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
        const nextTid = sub === "t" && third ? safeDecodeUri(third) : null;
        if (nextTid !== activeThreadRef.current) { resetForThread(nextTid); if (fromEvent) void refreshOverviewOnly(nextTid); }
      } else if (head === "schedule" || head === "files" || head === "memory") {
        setSpace(head);
      } else if (head === "connections") {
        setSpace("connections");
        if (sub === "messaging" || sub === "apps" || sub === "monitoring") setConnSubTab(sub);
        else if (sub === "mcp" && third) { setConnSubTab("apps"); setConnDrawer(`mcp_keys:${safeDecodeUri(third)}`); }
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

  useEffect(() => {
    if (!didInitialMountRef.current) { didInitialMountRef.current = true; void refreshCore("desk"); }
  }, [refreshCore]);
  useEffect(() => { if (mode === "hub") void refreshSecurity(); }, [mode, refreshSecurity]);
  useEffect(() => { if (mode === "hub" && space === "settings") void refreshSecurity(); }, [mode, space, refreshSecurity]);
  const prevSpaceRef = useRef<NavSpace>("desk");
  const prevReachRef = useRef<boolean | null>(null);
  useEffect(() => {
    if (!readiness) return;
    const changedSpace = prevSpaceRef.current !== space;
    const changedReach = prevReachRef.current !== null && prevReachRef.current !== readiness.runtime.reachable;
    prevSpaceRef.current = space;
    prevReachRef.current = readiness.runtime.reachable;
    if (changedSpace || changedReach) void refreshSpace(space, readiness.runtime.reachable);
  }, [space, readiness?.runtime.reachable, refreshSpace]);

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
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let disposed = false;
    let firstReady = true;
    let backoffMs = 1000;
    let connGen = 0;
    let es: EventSource | null = null;
    const scheduleRefresh = () => { if (!timer) timer = setTimeout(() => { timer = null; void refreshOverviewOnly(); }, 180); };

    const connect = () => {
      if (disposed) return;
      const myGen = ++connGen;
      if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
      if (es) { es.close(); es = null; }
      const src = new EventSource("/api/desk/stream", { withCredentials: true });
      es = src;
      src.addEventListener("ready", () => {
        if (disposed || myGen !== connGen) { src.close(); return; }
        backoffMs = 1000;
        setLiveConnected(true); setStreamOffline(false);
        if (firstReady) { firstReady = false; return; }
        staffGenRef.current = 0; setStaffWorkers({});
        void refreshCore(spaceRef.current);
      });
      src.addEventListener("inbound", scheduleRefresh);
      src.addEventListener("update", scheduleRefresh);
      src.addEventListener("task_plan", (ev: MessageEvent) => {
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
      src.addEventListener("staff_workers", (ev: MessageEvent) => {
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
      src.addEventListener("steering", (ev: MessageEvent) => {
        try {
          const p = JSON.parse(ev.data) as { request_id?: string; state?: "queued" | "applied" | "unconfirmed" };
          if (p?.request_id && p.state) { setSteeringStates((prev) => ({ ...prev, [p.request_id!]: p.state! })); scheduleRefresh(); }
        } catch { /* ignore malformed SSE payload */ }
      });
      src.onerror = () => {
        if (disposed || myGen !== connGen || es !== src) return;
        setLiveConnected(false); setStreamOffline(true);
        if (src.readyState === EventSource.CLOSED) {
          src.close();
          if (es === src) es = null;
          // Probe session validity before reconnecting so revoked/expired sessions transition cleanly to sign-in.
          void api<AuthState>("/api/auth/me")
            .then((me) => {
              if (disposed || myGen !== connGen) return;
              if (!me?.authenticated) { onSessionExpired(); return; }
              const delay = backoffMs;
              backoffMs = Math.min(backoffMs * 2, 15_000);
              if (reconnectTimer) clearTimeout(reconnectTimer);
              reconnectTimer = setTimeout(() => { if (!disposed && myGen === connGen) connect(); }, delay);
            })
            .catch((err: any) => {
              if (disposed || myGen !== connGen) return;
              if (err instanceof ApiError && err.status === 401) { onSessionExpired(); return; }
              const delay = backoffMs;
              backoffMs = Math.min(backoffMs * 2, 15_000);
              if (reconnectTimer) clearTimeout(reconnectTimer);
              reconnectTimer = setTimeout(() => { if (!disposed && myGen === connGen) connect(); }, delay);
            });
        }
      };
    };

    connect();
    const onOnline = () => {
      if (!es || es.readyState === EventSource.CLOSED) connect();
      void refreshCore(spaceRef.current);
    };
    window.addEventListener("online", onOnline);
    return () => {
      disposed = true;
      connGen += 1;
      if (timer) clearTimeout(timer);
      if (reconnectTimer) clearTimeout(reconnectTimer);
      window.removeEventListener("online", onOnline);
      es?.close();
      es = null;
      setLiveConnected(false);
    };
  }, [onSessionExpired, refreshCore, refreshOverviewOnly]);

  const hasActiveRequest = Boolean((overview?.pending_requests || []).some((r) =>
    isActivePendingRequest(r) && (!liveConnected || r.admission_state !== "waiting"),
  ));
  const hasPendingSend = acceptedSends.length > 0
    || newDraftReqId !== null
    || pendingSnapshotCount > 0
    || hasActiveRequest
    || Boolean((overview?.deliveries || []).slice(0, 6).some((d) => d.channel_id === "desk" && (d.delivery_state === "queued" || d.delivery_state === "sending")));

  useEffect(() => {
    if (!hasPendingSend) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const tick = async () => { await refreshOverviewOnly(); if (!cancelled) timer = setTimeout(() => void tick(), 2000); };
    timer = setTimeout(() => void tick(), 2000);
    return () => { cancelled = true; if (timer) clearTimeout(timer); };
  }, [hasPendingSend, refreshOverviewOnly]);

  async function uploadFile(file: File, opts?: { ephemeral?: boolean; signal?: AbortSignal }): Promise<FileItem | null> {
    setUploadingCount((c) => c + 1);
    try {
      const form = new FormData(); form.append("file", file);
      const endpoint = opts?.ephemeral ? "/api/desk/files?ephemeral=1" : "/api/desk/files";
      const res = await fetch(endpoint, { method: "POST", credentials: "include", body: form, signal: opts?.signal });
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
      if (!opts?.ephemeral) {
        onNotice(`Uploaded ${uploaded.filename}.`);
        void refreshSpace("files", kagehaReachable);
      }
      return uploaded.token ? uploaded : null;
    } catch (err: any) {
      if (err?.name !== "AbortError") onError(err.message);
      return null;
    }
    finally { setUploadingCount((c) => Math.max(0, c - 1)); }
  }

  function attachUploadedToOrigin(originKey: string, up: FileItem) {
    const curKey = draftSlotKey(activeThreadRef.current, newDraftIdRef.current);
    if (curKey === originKey) {
      setAttachedFiles((p) => (p.some((f) => f.token === up.token) ? p : [...p, up]));
    } else if (!originKey.startsWith("new:")) {
      const saved = threadDraftsRef.current[originKey] || { draft: "", files: [], provenance: null, questionCtx: null, draftKey: null };
      if (!saved.files.some((f) => f.token === up.token)) {
        threadDraftsRef.current[originKey] = { ...saved, files: [...saved.files, up] };
      }
    }
  }

  async function uploadAndAttachForActiveThread(file: File): Promise<boolean> {
    const originKey = draftSlotKey(activeThreadRef.current, newDraftIdRef.current);
    const up = await uploadFile(file);
    if (!up) return false;
    attachUploadedToOrigin(originKey, up);
    return true;
  }

  async function uploadAndAttachBatch(batch: File[]): Promise<void> {
    const originKey = draftSlotKey(activeThreadRef.current, newDraftIdRef.current);
    for (const file of batch) {
      const up = await uploadFile(file);
      if (up) attachUploadedToOrigin(originKey, up);
    }
  }

  async function sendDeskMessage(
    e?: React.FormEvent,
    opts?: {
      textOverride?: string; extraFiles?: FileItem[]; filesOverride?: FileItem[]; contentProvenance?: string;
      reasoningEffort?: string | null; targetThreadIdOverride?: string | null; forceNewDraft?: boolean;
      meetingRecovery?: MeetingRecoveryPayload;
    },
  ): Promise<boolean> {
    e?.preventDefault();
    const isolatedFiles = opts?.filesOverride !== undefined;
    const filesSnap = isolatedFiles ? [...opts!.filesOverride!] : [...attachedFiles, ...(opts?.extraFiles || [])];
    const baseText = opts?.textOverride !== undefined ? opts.textOverride : draft;
    const curNewId = opts?.forceNewDraft === false ? null : newDraftIdRef.current;
    const isNewDraft = opts?.forceNewDraft !== undefined ? opts.forceNewDraft : curNewId !== null;
    const { text, wireText, isBareNewCmd } = prepareDeskWireText(baseText, isNewDraft, filesSnap.length > 0);
    // Block quick second sends in +New until the first message's thread_id resolves so one conversation never splits in two.
    if (!text || sending || uploading || (isNewDraft && newDraftPendingRef.current !== null)) return false;
    const originTid = activeThreadRef.current;
    const sendOriginKey = draftSlotKey(originTid, curNewId);
    const targetTid = isNewDraft ? null : (opts?.targetThreadIdOverride !== undefined ? opts.targetThreadIdOverride : activeThreadId);
    // Refuse blind resend after a question/session
    // conflict even if the composer is in +New mode.
    const activeConflictCtx = opts?.textOverride === undefined && opts?.targetThreadIdOverride === undefined
      && draftQuestionCtxRef.current?.slotKey === sendOriginKey
      ? draftQuestionCtxRef.current
      : null;
    if (activeConflictCtx?.staleConflict) {
      onError("The question or session changed — edit your draft or clear it to send to the updated prompt.");
      return false;
    }
    const pinnedCtx = !isNewDraft ? activeConflictCtx : null;
    const liveCtx = (!targetTid || (pinnedCtx && pinnedCtx.sessionId))
      ? null
      : resolveLiveQuestionContext(overview, targetTid);
    const displayedQuestionId = targetTid ? (pinnedCtx ? pinnedCtx.qid : (liveCtx?.qid ?? null)) : null;
    const displayedParkedOcc = targetTid ? (pinnedCtx ? pinnedCtx.parkedOcc : (liveCtx?.parkedOcc ?? null)) : null;
    const displayedSessionId = targetTid ? (pinnedCtx?.sessionId || liveCtx?.sessionId || null) : null;
    const prov = opts?.contentProvenance || (isolatedFiles ? null : draftProvenance) || (filesSnap.some((f) => f.provenance === "share_target") ? "share_target" : null);
    const isMeeting = Boolean(opts?.meetingRecovery);
    const activeKeyRef = isMeeting ? meetingKeyRef : draftKeyRef;
    const sig = `${targetTid || (curNewId ? `new:${curNewId}` : "")}::${displayedSessionId || ""}::${displayedQuestionId || ""}::${displayedParkedOcc || ""}::${wireText}::${filesSnap.map((f) => f.token).join(",")}::${opts?.reasoningEffort || ""}`;
    if (!activeKeyRef.current || activeKeyRef.current.sig !== sig) activeKeyRef.current = { sig, id: makeClientRequestId("desk") };
    const clientSendId = activeKeyRef.current.id;
    const sentFileTokens = filesSnap.map((f) => f.token).join(",");
    // Clear ONLY the originating send's idempotency key (never meeting vs ordinary or another thread's retry key).
    const clearOriginDraftKey = () => {
      if (isMeeting) {
        if (meetingKeyRef.current?.id === clientSendId) meetingKeyRef.current = null;
        return;
      }
      const sameNow = draftSlotKey(activeThreadRef.current, newDraftIdRef.current) === sendOriginKey;
      if (sameNow) {
        if (draftKeyRef.current?.id === clientSendId) draftKeyRef.current = null;
      } else {
        const slot = threadDraftsRef.current[sendOriginKey];
        if (slot?.draftKey?.id === clientSendId) slot.draftKey = null;
      }
    };
    const clearOriginDraftContent = (sameNow: boolean) => {
      if (isolatedFiles || opts?.textOverride !== undefined) return;
      if (sameNow) {
        draftQuestionCtxRef.current = null;
        if (rustTrim(draftRef.current) === rustTrim(baseText)) {
          draftRef.current = "";
          draftProvRef.current = null;
          setDraft("");
          setDraftProvenance(null);
        }
        if (attachedRef.current.map((f) => f.token).join(",") === sentFileTokens) {
          attachedRef.current = [];
          setAttachedFiles([]);
        }
      } else {
        // Delayed ack after switching threads: clear the originating saved slot if its contents still match.
        const slot = threadDraftsRef.current[sendOriginKey];
        if (slot && rustTrim(slot.draft) === rustTrim(baseText) && slot.files.map((f) => f.token).join(",") === sentFileTokens) {
          slot.draft = "";
          slot.files = [];
          slot.provenance = null;
          slot.questionCtx = null;
        }
      }
    };
    // Capture restored failed-draft identity at send START so a late HTTP ack can never retire another draft restored while in flight.
    const capturedRestoredId = !isMeeting && restoredFailedReqRef.current?.slotKey === sendOriginKey
      ? restoredFailedReqRef.current.reqId
      : null;
    setSending(true);
    try {
      const res = await apiSend<SendMessageResponse>("/api/desk/send", "POST", {
        text: wireText,
        async: !isBareNewCmd,
        client_send_id: clientSendId,
        ...(isMeeting ? { is_meeting: true } : {}),
        ...(targetTid ? {
          thread_id: targetTid,
          ...(displayedSessionId ? { expected_session_id: displayedSessionId } : {}),
          ...(isMeeting ? {} : { expected_question_id: displayedQuestionId, expected_parked_occ: displayedParkedOcc }),
        } : {}),
        ...(opts?.reasoningEffort ? { reasoning_effort: opts.reasoningEffort } : {}),
        ...(prov ? { content_provenance: prov } : {}),
        media: filesSnap.map((f) => ({
          token: f.token,
          mime_type: f.mime_type,
          name: f.filename,
          filename: f.filename,
          ...(f.provenance ? { provenance: f.provenance } : {}),
          ...(f.ephemeral_audio === true ? { ephemeral_audio: true } : {}),
        })),
      });
      const stillSameDraft = draftSlotKey(activeThreadRef.current, newDraftIdRef.current) === sendOriginKey;
      if (isBareNewCmd) {
        const newTid = typeof res?.thread_id === "string" ? res.thread_id.trim() : "";
        if (!newTid) {
          onError("Could not confirm new conversation creation — please retry.");
          void refreshOverviewOnly();
          return false;
        }
        clearOriginDraftKey();
        clearOriginDraftContent(stillSameDraft);
        if (stillSameDraft && !isolatedFiles) {
          selectThread(newTid);
        }
        onNotice("Started a fresh conversation.");
        return true;
      }
      const reqId = typeof res?.request_id === "string" ? res.request_id.trim() : "";
      if (!reqId) {
        // Empty/truncated 2xx body without a receipt: preserve idempotency key, composer, and meeting recording!
        onError("Send confirmation was incomplete — your draft/recording is preserved so you can check the conversation or retry safely.");
        void refreshOverviewOnly();
        return false;
      }
      clearOriginDraftKey();
      const effTid = res.thread_id || targetTid || null;
      if (isMeeting) suppressFailedIds(reqId);
      else if (capturedRestoredId) {
        if (restoredFailedReqRef.current?.reqId === capturedRestoredId) restoredFailedReqRef.current = null;
        delete rejectedSnapshotsRef.current[capturedRestoredId];
        suppressFailedIds(capturedRestoredId);
        syncRejectedDrafts();
      }
      pendingSnapshotsRef.current[reqId] = {
        requestId: reqId,
        clientSendId,
        isMeeting,
        isExplicitNew: isNewDraft || (!prov && stripNewTopicPrefix(text).hadPrefix),
        originThreadId: originTid,
        threadId: effTid,
        newDraftId: isNewDraft ? curNewId : null,
        text: baseText,
        files: isolatedFiles ? [] : filesSnap,
        provenance: isolatedFiles ? null : prov,
        questionCtx: targetTid && !isMeeting ? {
          slotKey: sendOriginKey,
          qid: displayedQuestionId,
          parkedOcc: displayedParkedOcc,
          sessionId: displayedSessionId,
        } : null,
        meeting: opts?.meetingRecovery,
        createdAt: Date.now(),
      };
      setPendingSnapshotCount(Object.keys(pendingSnapshotsRef.current).length);
      if (isNewDraft && stillSameDraft && curNewId) {
        if (effTid) {
          selectThread(effTid);
        } else {
          newDraftPendingRef.current = { draftId: curNewId, requestId: reqId, clientSendId };
          setNewDraftReqId(reqId);
        }
      }
      setAcceptedSends((prev) => prev.some((s) => s.requestId === reqId) ? prev : [...prev, { requestId: reqId, clientSendId, threadId: effTid, text, createdAt: Date.now() }]);
      clearOriginDraftContent(stillSameDraft);
      await refreshOverviewOnly();
      return true;
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 410 && opts?.meetingRecovery?.audio?.uploaded?.token) {
        invalidateUploadedToken(opts.meetingRecovery.audio.uploaded.token, false);
      }
      if (err instanceof ApiError && err.data?.code) {
        clearOriginDraftKey();
        // Only mark composer staleConflict when THIS send actually used the composer's pinnedCtx.
        if (err.status === 409 && pinnedCtx !== null && draftQuestionCtxRef.current?.slotKey === sendOriginKey) {
          draftQuestionCtxRef.current = {
            ...draftQuestionCtxRef.current,
            staleConflict: true,
            conflictSig: `${draftRef.current}::${attachedRef.current.map((f) => f.token).join(",")}`,
          };
        }
        void refreshCore();
      }
      onError(err.message);
      return false;
    } finally { setSending(false); }
  }

  const startNewThread = useCallback(() => {
    setSpace("desk");
    resetForThread(null, makeClientRequestId("newdraft"));
    if (window.location.hash !== "#desk") window.history.replaceState(null, "", `${window.location.pathname}#desk`);
  }, [resetForThread]);

  const renameThread = useCallback(async (tid: string, title: string): Promise<boolean> => {
    const clean = title.trim();
    if (!clean) return false;
    try {
      const res = await apiSend<{ ok?: boolean; title?: string }>(`/api/desk/threads/${encodeURIComponent(tid)}`, "PATCH", { title: clean });
      const nextTitle = res?.title || clean;
      setOverview((prev) => prev ? { ...prev, threads: prev.threads.map((t) => t.id === tid ? { ...t, title: nextTitle } : t) } : prev);
      onNotice(`Renamed conversation to "${nextTitle}".`);
      return true;
    } catch (err: any) {
      onError(err?.message || "Could not rename conversation.");
      return false;
    }
  }, [onError, onNotice]);

  async function runAction(fn: () => Promise<unknown>, okMsg?: string) {
    try { await fn(); if (okMsg) onNotice(okMsg); await refreshAll(); } catch (err: any) { onError(err.message); }
  }

  async function decideApproval(d: PendingDecision, decision: "approve" | "deny", scope: ApprovalScope = "once"): Promise<ApprovalResult> {
    setDecisionUi((p) => ({ ...p, [d.id]: { busy: decision } }));
    const approvalId = d.decision_id || d.id;
    try {
      const data = await apiSend<{ ok?: boolean; scope?: string; allowlisted?: boolean; error?: string }>(`/api/desk/approvals/${encodeURIComponent(approvalId)}`, "POST", {
        decision, scope,
        ...(d.expected_revision != null ? { expected_revision: d.expected_revision } : {}),
        expected_input_digest: d.meta?.input_digest ?? null,
        expected_expires_at: d.expires_at ?? null,
        approval_id: approvalId, session_id: d.kageha_session_id, thread_id: d.thread_id,
      });
      clearDecisionUi(d.id);
      if (data?.ok !== true) {
        const msg = data?.error || "Server did not confirm the approval decision — refresh to check status.";
        onError(msg); await refreshAll(); return { ok: false, error: msg };
      }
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

  async function appendGlobalMemoryLine(rawLine: string, opts?: { onUndo?: () => void }): Promise<boolean> {
    const clean = rawLine.replace(/\s+/g, " ").trim().replace(/^[-*•]\s+/, "");
    if (!clean) return false;
    const snippet = clean.length > 220 ? `${clean.slice(0, 217).trimEnd()}…` : clean;
    try {
      const cur = await api<ContinuityMemory>("/api/desk/kageha/continuity/memory");
      const content = typeof cur?.global_memory === "string" ? cur.global_memory : undefined;
      const revision = typeof cur?.global_revision === "string" && cur.global_revision.length > 0 ? cur.global_revision : null;
      if (content === undefined || !revision) { onError("Saved memory revision guard is unavailable on this runtime."); return false; }
      const targetNorm = normMemoryLine(snippet);
      const alreadyExists = Boolean(targetNorm) && content.split(/\r?\n/).some((line) => normMemoryLine(line) === targetNorm);
      if (alreadyExists) {
        onNotice("Already saved in memory.");
        return true;
      }
      const nextContent = content.trimEnd() ? `${content.trimEnd()}\n- ${snippet}\n` : `- ${snippet}\n`;
      const putRes = await apiSend<ContinuityMemory>("/api/desk/kageha/continuity/memory", "PUT", {
        scope: "global", content: nextContent, expected_revision: revision,
      });
      const nextRev = typeof putRes?.global_revision === "string" && putRes.global_revision.length > 0 ? putRes.global_revision : null;
      onNotice(
        "Saved to memory.",
        nextRev
          ? {
              label: "Undo",
              onClick: () => {
                void (async () => {
                  try {
                    await apiSend("/api/desk/kageha/continuity/memory", "PUT", {
                      scope: "global", content, expected_revision: nextRev,
                    });
                    opts?.onUndo?.();
                    onNotice("Removed from saved memory.");
                  } catch (e: any) {
                    onError(e instanceof ApiError && e.status === 409
                      ? "Saved memory changed elsewhere — open Memory to review."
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
        ? "Saved memory changed elsewhere — please retry or edit in Memory."
        : (err?.message || "Failed to save to memory."));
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
    const retryKey = `${threadId}:${replayMessageId}:${effort}`;
    const clientSendId = thinkClientIdsRef.current.get(retryKey) || makeClientRequestId("desk-think");
    thinkClientIdsRef.current.set(retryKey, clientSendId);
    setSending(true);
    try {
      const res = await apiSend<SendMessageResponse>("/api/desk/send", "POST", {
        replay_message_id: replayMessageId, async: true, client_send_id: clientSendId, thread_id: threadId, reasoning_effort: effort,
      });
      const reqId = typeof res?.request_id === "string" ? res.request_id.trim() : "";
      if (!res || res.ok !== true || !reqId) {
        throw new Error((res as any)?.error || "Server did not confirm rerun acceptance — retry or refresh to check status.");
      }
      thinkClientIdsRef.current.delete(retryKey);
      const eff = res.requested_reasoning_effort || effort;
      const restored = typeof res.restored_attachments === "number" ? res.restored_attachments : 0;
      const missing = Array.isArray(res.missing_attachments) ? res.missing_attachments : [];
      setAcceptedSends((prev) => prev.some((s) => s.requestId === reqId) ? prev : [...prev, { requestId: reqId, clientSendId, threadId: res.thread_id || threadId, text: `Re-running (${eff})…`, createdAt: Date.now() }]);
      const notes: string[] = [];
      if (restored > 0) notes.push(`${restored} attachment${restored === 1 ? "" : "s"} restored`);
      if (missing.length > 0) notes.push(`unavailable: ${missing.join(", ")}`);
      onNotice(`Rerun requested (${eff} reasoning)${notes.length ? ` · ${notes.join(" · ")}` : ""}.`);
      await refreshOverviewOnly();
    } catch (err: any) {
      if (err instanceof ApiError && err.status >= 400 && err.status < 500) {
        thinkClientIdsRef.current.delete(retryKey);
      }
      onError(err?.message || `Failed to re-run with ${effort} reasoning effort`);
    }
    finally { setSending(false); }
  }

  async function runDecisionAction(
    id: string, busyState: DecisionUiState["busy"], fn: () => Promise<any>, okMsg: string, errFallback: string,
    validate?: (res: any) => boolean,
  ): Promise<boolean> {
    setDecisionUi((p) => ({ ...p, [id]: { ...p[id], busy: busyState } }));
    try {
      const res = await fn();
      if (!res || res.ok !== true || (validate && !validate(res))) {
        throw new Error(res?.error || res?.reply || "Server did not confirm the action — refresh to check status.");
      }
      clearDecisionUi(id); onNotice(okMsg); await refreshAll(); return true;
    } catch (err: any) {
      setDecisionUi((p) => ({ ...p, [id]: { ...p[id], busy: undefined } })); onError(err.message || errFallback); return false;
    }
  }

  const answerQuestion = (d: PendingDecision, answer: string, skip = false, answers?: Record<string, unknown>) => {
    if (d.decision_id === "pending") {
      if (skip) {
        onError("Skip is unavailable until Kageha assigns a question ID — refresh or reply directly.");
        return Promise.resolve(false);
      }
      const expectedParkedOcc = (typeof d.meta?.parked_occ === "string" && d.meta.parked_occ.trim())
        || d.turn_id || d.request_id || d.id;
      const text = answers
        ? Object.entries(answers).map(([k, v]) => `${k}: ${Array.isArray(v) ? v.join(", ") : String(v)}`).join("\n")
        : answer;
      const retryKey = `${d.id}:${expectedParkedOcc}:${text}`;
      const clientSendId = parkedClientIdsRef.current.get(retryKey) || makeClientRequestId("parked-q");
      parkedClientIdsRef.current.set(retryKey, clientSendId);
      return runDecisionAction(
        d.id,
        "reply",
        async () => {
          try {
            return await apiSend<SendMessageResponse>("/api/desk/send", "POST", {
              text,
              thread_id: d.thread_id,
              expected_session_id: d.kageha_session_id,
              expected_question_id: null,
              expected_parked_occ: expectedParkedOcc,
              parked_answer: true,
              client_send_id: clientSendId,
            });
          } catch (err: any) {
            if (err instanceof ApiError && err.status >= 400 && err.status < 500) {
              parkedClientIdsRef.current.delete(retryKey);
            }
            throw err;
          }
        },
        "Answer sent.",
        "Failed to send answer",
        (r) => {
          if (r?.disposition === "accepted") {
            parkedClientIdsRef.current.delete(retryKey);
            return true;
          }
          if (r?.disposition === "rejected" || r?.disposition === "interrupted" || r?.disposition === "conflict") {
            parkedClientIdsRef.current.delete(retryKey);
          }
          return false;
        },
      );
    }
    return runDecisionAction(
      d.id,
      skip ? "skip" : "reply",
      () => apiSend("/api/desk/questions", "POST", {
        question_id: d.decision_id,
        session_id: d.kageha_session_id,
        thread_id: d.thread_id,
        answer: skip || answers ? undefined : answer,
        answers: skip ? undefined : answers,
        skip,
      }),
      skip ? "Skipped question." : "Answer sent.",
      "Failed to send answer",
    );
  };

  const resumeBrowserHandoff = (d: PendingDecision) =>
    runDecisionAction(
      d.id, "resume",
      () => apiSend(`/api/desk/threads/${encodeURIComponent(d.thread_id)}/control`, "POST", { action: "resume", handoff_id: d.decision_id, browser_handoff: true }),
      "Returned browser control and resumed task.",
      "Failed to return browser control",
      (r) => r?.browser_returned === true,
    );

  async function refreshDecision(decisionId?: string): Promise<boolean> {
    let hydrateOk = true;
    if (decisionId) {
      setDecisionUi((p) => ({ ...p, [decisionId]: { ...p[decisionId], busy: "refresh" } }));
      try {
        const res = await apiSend<{ ok?: boolean; hydrated?: boolean | null; reconciled?: boolean | null; status?: string; error?: string }>(`/api/desk/decisions/${encodeURIComponent(decisionId)}/refresh`, "POST", {});
        if (res?.ok !== true) {
          hydrateOk = false;
          onError(res?.error || "Could not refresh decision metadata.");
        } else if (res.hydrated === false) {
          hydrateOk = false;
          onError("Could not load the latest form details from Kageha — check runtime connection and try Refresh again.");
        } else if (res.reconciled === false || res.status === "stale") {
          hydrateOk = false;
          onError(res.status === "stale"
            ? "This approval is still stale after checking Kageha — review it in Owner Desk or stop the run."
            : "Could not refresh this approval right now — another check is in progress or no waiting run was found.");
        }
      } catch (err: any) {
        hydrateOk = false;
        onError(err?.message || "Could not refresh decision metadata.");
      }
    }
    const ok = await refreshCore("desk");
    if (decisionId) setDecisionUi((p) => { const cur = p[decisionId]; if (!cur) return p; if (ok) { const next = { ...p }; delete next[decisionId]; return next; } return { ...p, [decisionId]: { ...cur, busy: undefined } }; });
    return ok && hydrateOk;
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
      ["a-new", "New Conversation", "Action", <Plus size={15} />, () => void startNewThread()],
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
      ["t-dark", "Dark Theme (Sumi)", "Appearance", <Moon size={15} />, () => setTheme("dark")],
      ["t-light", "Light Theme (Washi)", "Appearance", <Sun size={15} />, () => setTheme("light")],
    ];
    return items.map(([id, label, group, icon, run]) => ({ id, label, group, icon, run }));
  }, [delegatedVoiceReady, refreshAll, startNewThread]);

  const unlockVault = () => void runAction(() => apiSend("/api/desk/kageha/provider-setup/unlock", "POST"), "Kageha credential vault unlocked.");

  useEffect(() => {
    const checkRecipeHash = () => {
      const raw = window.location.hash.replace(/^#/, "");
      const m = raw.match(/(?:^|[&?])recipe=([^&]+)/);
      if (!m?.[1]) return;
      setIncomingRecipeHash(safeDecodeUri(m[1]));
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
        securityBanner={mode === "hub" && security && !security.has_password && !securityNudgeDismissed ? {
          text: "Secure your Personal Desk — set a password so you can sign in on any browser or device without needing another invite link.",
          action: "Set Password",
          onAction: () => { setSpace("settings"); setSettingsSubTab("preferences"); },
          onDismiss: () => setSecurityNudgeDismissed(true),
        } : null}
      >
        <div style={{ display: space === "desk" ? "contents" : "none" }} aria-hidden={space !== "desk"}>
          <DeskView
            overview={overview} readiness={readiness} profile={profile} responsibilities={responsibilities}
            activeModel={activeModel} acceptedSends={acceptedSends} kagehaReachable={kagehaReachable}
            workInbox={workInbox} workInboxStatus={workInboxStatus} livePlans={livePlans} staffWorkers={staffWorkers} steeringStates={steeringStates}
            decisionUi={decisionUi} activeThreadId={activeThreadId} newDraftMode={newDraftMode} newDraftId={newDraftId} newDraftReqId={newDraftReqId} onSelectThread={selectThread}
            messages={mergedMessages} earlierLoadSeq={earlierLoadSeq} hasMoreMessages={hasMoreMessages} loadingEarlier={loadingEarlier}
            onLoadEarlierMessages={loadEarlierMessages} draft={draft} setDraft={setDraft}
            onReplaceDraft={(v) => { restoredFailedReqRef.current = null; setDraft(v); }}
            attachedFiles={attachedFiles}
            onRemoveAttachment={(tok) => setAttachedFiles((p) => p.filter((f) => f.token !== tok))}
            onUploadAndAttach={uploadAndAttachForActiveThread}
            onUploadAndAttachBatch={uploadAndAttachBatch}
            onUploadFile={uploadFile}
            uploading={uploading} sending={sending} onSend={sendDeskMessage}
            recoveredMeetings={recoveredMeetings}
            rejectedDrafts={rejectedDrafts}
            suppressedFailedIds={suppressedFailedIds}
            deletedFileEvent={deletedFileEvent}
            onDequeueRecoveredMeeting={() => setRecoveredMeetings((prev) => prev.slice(1))}
            onDiscardMeetingAudio={purgeMeetingEntries}
            onDismissRecoveredMeeting={(item) => {
              const tok = item.audio?.uploaded?.token;
              purgeMeetingEntries({ recordingId: item.audio?.recordingId, token: tok, sourceRequestId: item.sourceRequestId, removeWhole: true });
              if (tok) void apiSend(`/api/desk/files/${encodeURIComponent(tok)}`, "DELETE").catch(() => {});
            }}
            onDismissFailedRequest={(reqId) => {
              suppressFailedIds(reqId);
              if (rejectedSnapshotsRef.current[reqId]) {
                delete rejectedSnapshotsRef.current[reqId];
                syncRejectedDrafts();
              }
            }}
            onRestoreFailedRequest={(req) => {
              const snap = rejectedSnapshotsRef.current[req.id];
              if (snap?.isMeeting && snap.meeting) {
                setRecoveredMeetings((prev) => (
                  prev.some((x) => x.sourceRequestId === req.id)
                    ? prev
                    : [...prev, { ...snap.meeting!, sourceRequestId: req.id, error: req.error_detail || "Restored your meeting recording and notes below." }]
                ));
                return;
              }
              if (req.is_meeting) {
                onError("This failed meeting recording is no longer available in this browser tab after reload — dismiss this notice or start a new Meeting Notepad.");
                return;
              }
              const restored = resolveDraftRestore({ snap, req });
              let targetNewId = newDraftIdRef.current;
              let targetTid = activeThreadRef.current;
              if (restored.restoreAsNewDraft && !targetNewId) {
                targetNewId = snap?.newDraftId || makeClientRequestId("newdraft");
                targetTid = null;
                resetForThread(null, targetNewId);
                if (window.location.hash !== "#desk") window.history.replaceState(null, "", `${window.location.pathname}#desk`);
              }
              const restoreSlotKey = draftSlotKey(targetTid, targetNewId);
              restoredFailedReqRef.current = {
                reqId: req.id,
                slotKey: restoreSlotKey,
              };
              // Manual Restore Draft shares the same context & reload-conflict guard as auto-restore.
              const effStatus = req.result_status === "question_closed" || snap?.resultStatus === "question_closed"
                ? "question_closed"
                : (snap?.resultStatus || req.result_status);
              applyRestoredDraftContext(restoreSlotKey, overview, targetTid, {
                text: restored.text,
                files: restored.files,
                origCtx: snap?.questionCtx ?? null,
                resultStatus: effStatus,
                waitingFor: req.waiting_for,
              });
              setDraft(restored.text);
              setAttachedFiles(restored.files);
              setDraftProvenance(restored.provenance);
            }}
            onNewThread={startNewThread} onRenameThread={renameThread}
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
            onGoConnections={(tab) => openConn(tab || "messaging")} onGoMemory={() => setSpace("memory")}
            onOpenPalette={() => setPaletteOpen(true)} onGoSchedule={() => setSpace("schedule")}
          />
        </div>
        {space !== "desk" && (
          <Suspense fallback={viewFallback}>
            {space === "schedule" && <MainView label="Schedule and Routines"><ScheduleView timezone={overview?.tenant.timezone} schedules={schedules} monitors={monitors} kagehaReachable={kagehaReachable} readiness={readiness} integrations={integrations} incomingRecipeHash={incomingRecipeHash} onConsumeIncomingRecipe={() => setIncomingRecipeHash(null)} onUpdated={refreshAll} onNotice={onNotice} onError={onError} /></MainView>}
            {space === "files" && <MainView label="Files and Deliverables"><FilesView files={files} uploading={uploading} onUpload={uploadFile} onDelete={(tok) => runAction(async () => {
              await apiSend(`/api/desk/files/${tok}`, "DELETE");
              invalidateUploadedToken(tok, true);
            }, "File removed.")} onAttachToDesk={(f) => { setAttachedFiles((p) => (p.some((x) => x.token === f.token) ? p : [...p, f])); setSpace("desk"); onNotice(`Attached ${f.filename} to Desk.`); }} /></MainView>}
            {space === "connections" && <MainView label="Connections"><ConnectionsView mode={mode} subTab={connSubTab} onSubTabChange={setConnSubTab} externalDrawer={connDrawer} onClearExternalDrawer={() => setConnDrawer(null)} links={overview?.links || []} preferredLinkId={overview?.preferred_link_id || null} monitors={monitors} channels={channels} integrations={integrations} publicUrl={publicUrl} kagehaReachable={kagehaReachable} onUpdated={refreshAll} onRefreshChannels={refreshChannelsOnly} onNotice={onNotice} onError={onError} /></MainView>}
            {space === "memory" && <MainView label="Memory and Boundaries"><MemoryView profile={profile} profileBusy={profileBusy} profileConflict={profileConflict} onMutateProfile={mutateProfileDraft} onSaveProfile={saveOwnerProfile} onClearProfile={clearOwnerProfile} onLoadLatestConflict={loadLatestConflictProfile} grants={grants} suggestions={suggestions} skills={skills} kagehaReachable={kagehaReachable} activeSessionId={activeSessionId} onUpdated={refreshAll} onNotice={onNotice} onError={onError} /></MainView>}
            {space === "settings" && <MainView label="Settings"><SettingsView subTab={settingsSubTab} onSubTabChange={setSettingsSubTab} overview={overview} setOverview={setOverview} readiness={readiness} mode={mode} kagehaReachable={kagehaReachable} kagehaMeta={kagehaMeta} integrations={integrations} onUpdated={refreshAll} onGoDesk={() => setSpace("desk")} onOpenTunnel={() => openConn("monitoring", "tunnel")} onNotice={onNotice} onError={onError} /></MainView>}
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
