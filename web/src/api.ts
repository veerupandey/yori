import { useState } from "react";

export type NavSpace = "desk" | "schedule" | "files" | "connections" | "memory" | "settings";
export type ThemeMode = "system" | "light" | "dark";

export interface AuthSecuritySummary {
  slug: string;
  has_password: boolean;
  active_sessions: number;
  sessions: Array<{ id: string; last_seen_at: number; expires_at: number; is_current: boolean }>;
}

export interface Thread {
  id: string; channel_id: string; peer_id: string; kageha_session_id: string;
  title: string; state: string; waiting_for: string | null; last_turn_id: string | null;
  updated_at: number; last_context_tokens?: number | null;
  effective_question_id?: string | null;
}

export interface QuestionFieldOption {
  value: string;
  label: string;
}

export interface QuestionField {
  id: string;
  type: "text" | "textarea" | "radio" | "select" | "checkbox" | "confirm" | string;
  label: string;
  required?: boolean;
  placeholder?: string;
  options?: QuestionFieldOption[];
}

export interface PendingDecisionMeta {
  action?: string;
  risk_class?: string;
  binding?: string;
  resource?: string;
  input_digest?: string;
  eligible_scopes?: string[];
  restricted?: boolean;
  standing_grant_eligible?: boolean;
  provenance?: string;
  label?: string;
  purpose?: string;
  account?: string;
  recipient?: string;
  amount_cents?: number;
  currency?: string;
  options?: string[];
  allow_custom?: boolean;
  has_fields?: boolean;
  fields?: QuestionField[];
  parked_occ?: string;
}

export interface PendingDecision {
  id: string; tenant_id: string; request_id: string | null; thread_id: string;
  kageha_session_id: string; turn_id: string | null;
  kind: "approval" | "question" | "browser_handoff" | "secret_handoff" | string;
  decision_id: string; detail: string; status: string;
  expected_revision?: number | null;
  title?: string | null;
  purpose?: string | null;
  handoff_url?: string | null;
  meta?: PendingDecisionMeta;
  expires_at: number | null; created_at: number; updated_at: number;
}

export interface DeliveryRecord {
  id: string; thread_id: string | null; channel_id: string; peer_id: string; category: string;
  delivery_state: string; provider_receipt: string | null; suppression_reason: string | null;
  created_at: number; sent_at: number | null; confirmed_at: number | null;
  next_attempt_at?: number | null;
}

export interface VerifiedChannelLink {
  id: string; tenant_id: string; owner_id: string; channel_id: string; provider_account: string;
  peer_id: string; sender_id?: string; display_label: string; status: string;
  verified_at: number; revoked_at: number | null; expires_at: number | null; updated_at: number;
}

export interface MediaItem {
  token?: string; url?: string; desk_url?: string; mime_type?: string; name?: string; filename?: string;
  size_bytes?: number; provenance?: string;
  ephemeral_audio?: boolean; ephemeral_burned?: boolean; burned_at?: number;
}
export interface FileItem {
  token: string; filename: string; mime_type: string; size_bytes: number;
  url?: string; created_at?: number; expires_at?: number; provenance?: string; ephemeral?: boolean; ephemeral_audio?: boolean;
}
export interface SendMessageResponse {
  ok?: boolean; request_id?: string; thread_id?: string; reply?: string;
  disposition?: "accepted" | "deferred" | "rejected" | "interrupted" | string;
  requested_reasoning_effort?: string; restored_attachments?: number; missing_attachments?: string[];
}
export interface DeskMessage {
  id: string; thread_id: string; channel_id: string; direction: "in" | "out";
  body: string; media?: MediaItem[]; created_at: number;
  request_id?: string | null;
  client_send_id?: string | null;
  provenance?: string | null;
  turn_result_status?: string | null;
  can_think_harder?: boolean;
  steering_state?: "queued" | "applied" | "unconfirmed" | null;
  delivery_state?: string | null;
  provider_receipt?: string | null;
  delivery_channel?: string | null;
}

export interface BriefCard {
  id?: string;
  title: string;
  summary?: string;
  body?: string;
  category?: string;
  priority?: string;
  cta_prompt?: string;
}

export interface BriefCoverage {
  checked_sources?: string[];
  skipped?: Array<{ source: string; reason: string }>;
  generated_at?: number | string;
}

export interface MorningBrief {
  id: string;
  date_local: string;
  title?: string;
  body: string;
  created_at?: number;
  due_at?: number;
  silent_ok?: boolean;
  delivery_state?: string;
  cards?: BriefCard[];
  coverage?: BriefCoverage;
  ledger_anchor?: {
    status: "consistent" | "head" | "invalid";
    entries?: number;
    head_hash?: string;
    short_hash?: string;
    first_bad_seq?: number;
    reason?: string;
  } | null;
}

export interface SearchHit {
  id: string;
  thread_id: string;
  thread_title: string;
  channel_id: string;
  direction: "in" | "out" | string;
  snippet: string;
  created_at: number;
}

export interface SearchResponse {
  query: string;
  results: SearchHit[];
}

export interface CaptureTokenStatus {
  ok?: boolean;
  active: boolean;
  created_at?: number | null;
  capture_url: string;
  public_url_is_https: boolean;
}

export interface CaptureTokenMint extends CaptureTokenStatus {
  token: string;
}

export interface ScheduleRun {
  due?: number | string | null;
  due_local?: string | null;
  status?: string;
  missed?: boolean;
  silent?: boolean;
  reason?: string | null;
  turn_id?: string | null;
}

export interface LivePlanStep { title: string; status: string; }
export interface LivePlan {
  thread_id: string; session_id: string; turn_id: string; revision: number;
  focus?: string | null; done: number; total: number; steps: LivePlanStep[];
  updated_ms?: number | null; finished_ms?: number | null;
  cleared?: boolean;
}

export interface ActiveStaffWorker {
  id: string;
  title: string;
  state: string;
  read_only: boolean;
  current_tool?: string | null;
  elapsed_s: number;
  can_cancel: boolean;
  revision?: number | null;
  turn_id?: string | null;
}

export interface StaffPreset {
  id: string;
  label: string;
  summary: string;
  can: string[];
  cannot: string[];
  default_prompt: string;
}

export interface StaffMember {
  id: string;
  name: string;
  description: string;
  system_prompt: string;
  preset: string;
  read_only: boolean;
  revision?: number | null;
}

export interface StaffListResponse {
  ok?: boolean;
  presets: StaffPreset[];
  staff: StaffMember[];
}

export interface MessageCursor { created_at: number; id: string; }
export interface MessagesPage {
  messages: DeskMessage[];
  has_more: boolean;
  next_before: MessageCursor | null;
}

export interface WorkInboxItem {
  id: string;
  kind?: string;
  title?: string;
  summary?: string;
  detail?: string;
  status?: string;
  state?: string;
  session_id?: string;
  thread_id?: string;
  decision_id?: string;
  approval_id?: string;
  updated_at?: number | string | null;
  next_run_at?: number | string | null;
  scheduled_at?: number | string | null;
  expires_at?: number | null;
}

export interface WorkInboxSurface {
  id?: string;
  kind?: string;
  label?: string;
  status?: string;
  state?: string;
  title?: string;
  summary?: string;
}

export interface WorkInbox {
  attention?: WorkInboxItem[];
  results?: WorkInboxItem[];
  surfaces?: WorkInboxSurface[];
  phone_available?: boolean;
  needs_you?: WorkInboxItem[];
  active?: WorkInboxItem[];
  upcoming?: WorkInboxItem[];
  done?: WorkInboxItem[];
  updated_at?: number | string;
}

export interface ContinuityMemory {
  global_memory?: string;
  session_memory?: string;
  global_revision?: string | null;
  session_revision?: string | null;
  updated_at?: number | string | null;
  path?: string | null;
}

export interface PendingRequest {
  id: string; client_request_id: string; client_send_id?: string | null; local_message_id?: string | null;
  thread_id?: string | null; text: string; admission_state: string;
  result_status: string | null; error_detail: string | null; created_at: number; updated_at: number;
  is_meeting?: boolean;
  provenance?: string | null;
  waiting_for?: string | null;
  waiting_id?: string | null;
}

export interface TrackedRequestStatus {
  id: string;
  thread_id?: string | null;
  admission_state: string;
  result_status?: string | null;
  error_detail?: string | null;
  text: string;
  is_meeting?: boolean;
  provenance?: string | null;
  waiting_for?: string | null;
  waiting_id?: string | null;
}

export interface Readiness {
  runtime: { state: string; reachable: boolean; source: string; url: string; error: string | null; has_credentials?: boolean };
  vault: { state: "locked" | "unlocked" | "unknown" };
  chat: { state: string; default_model: string | null; ready_count: number | null; supported_reasoning_efforts?: string[] };
  diagnostics?: {
    kageha_bin_detected?: boolean; browser_state?: string;
    mac_messages_state?: string; mac_messages_error?: string | null;
    detected_env_keys?: string[]; channel_models?: string[];
  };
  next_action: "setup_runtime" | "check_runtime" | "update_runtime_credentials" | "unlock_vault" | "configure_model" | "choose_model" | "ready" | "unknown";
}

export interface Overview {
  tenant: {
    id: string; slug: string; timezone: string; quiet_start: number; quiet_end: number;
    digest_hour: number | null; autonomy?: "full" | "auto_review" | "ask"; kageha_url: string;
    kageha_source?: string; public_url?: string; undo_grace_ms?: number;
  };
  mode: "local" | "hub";
  threads: Thread[];
  messages: DeskMessage[];
  pending_decisions?: PendingDecision[];
  pending_requests?: PendingRequest[];
  tracked_requests?: Record<string, TrackedRequestStatus> | null;
  deliveries?: DeliveryRecord[];
  links?: VerifiedChannelLink[];
  preferred_link_id?: string | null;
  usage_today?: any;
  live_plans?: Record<string, LivePlan>;
  staff_workers?: Record<string, ActiveStaffWorker[]>;
  staff_gen?: number;
  morning_brief?: MorningBrief | null;
  has_more_messages?: boolean;
  next_before?: MessageCursor | null;
  limits?: { max_file_bytes: number; media_ttl_ms: number; ephemeral_media_ttl_ms: number };
}

export interface OwnerProfile {
  name?: string; timezone?: string; communication?: string;
  preferences?: unknown; contacts?: unknown; notes?: string; revision?: number;
}

export type ActivityKind = "all" | "approval" | "grant" | "schedule";

export interface ActivityItem {
  id: string;
  kind: "approval" | "grant" | "schedule" | string;
  title: string;
  detail?: string | null;
  status?: string | null;
  scope?: string | null;
  provenance?: string | null;
  ts: number;
  revocable_grant_id?: string | null;
}

export interface ActivityMetrics {
  approvals_24h: number;
  denied_24h: number;
  active_grants: number;
  high_friction: boolean;
}

export interface ActivityCursor {
  ts: number;
  kind: string;
  id: string;
}

export interface ActivityResponse {
  items: ActivityItem[];
  has_more: boolean;
  next_before_ts: number | null;
  next_cursor?: ActivityCursor | null;
  metrics?: ActivityMetrics | null;
}

export interface ShareDraftFile {
  token: string;
  filename?: string;
  name?: string;
  mime_type?: string;
  size_bytes?: number;
  url?: string;
  desk_url?: string;
}

export interface ShareDraftResponse {
  text?: string | null;
  files?: ShareDraftFile[];
}

export class ApiError extends Error {
  status: number;
  data: any;
  constructor(message: string, status: number, data: any) { super(message); this.status = status; this.data = data; }
}

export async function api<T = any>(path: string, init?: RequestInit): Promise<T> {
  const { headers, ...rest } = init || {};
  const res = await fetch(path, { credentials: "include", ...rest, headers: { "content-type": "application/json", ...(headers || {}) } });
  const raw = await res.text().catch(() => "");
  let data: any = null;
  if (raw.trim()) {
    try { data = JSON.parse(raw); } catch { data = null; }
  }
  if (!res.ok) throw new ApiError((data && data.error) || `Request failed (${res.status})`, res.status, data || {});
  if (res.status !== 204 && data === null) {
    throw new ApiError("Unreadable server response — action could not be confirmed.", res.status, {});
  }
  return (data ?? {}) as T;
}

export const apiSend = <T = any>(path: string, method: "POST" | "PUT" | "PATCH" | "DELETE", body?: unknown) =>
  api<T>(path, { method, ...(body !== undefined ? { body: JSON.stringify(body) } : method === "POST" ? { body: "{}" } : {}) });

export const makeClientRequestId = (prefix = "req") =>
  `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;

export function useRun(onNotice: (m: string) => void, onError: (m: string) => void, onAfter?: () => Promise<void>) {
  const [busy, setBusy] = useState<string | null>(null);
  async function run(tag: string, fn: () => Promise<void>, okMsg?: string) {
    setBusy(tag);
    try {
      await fn();
      if (okMsg) onNotice(okMsg);
      if (onAfter) await onAfter();
    } catch (err: any) {
      onError(err.message || "Request failed");
    } finally {
      setBusy(null);
    }
  }
  return { busy, setBusy, run };
}

export function useFields(init: Record<string, any> = {}) {
  const [f, setF] = useState<Record<string, any>>(init);
  const val = (k: string, d = "") => f[k] ?? d;
  const set = (k: string, v: any) => setF((p) => ({ ...p, [k]: v }));
  const inp = (k: string, d = "") => ({ value: val(k, d), onChange: (e: { target: { value: string } }) => set(k, e.target.value) });
  return { f, setF, val, set, inp };
}

export function copyText(text: string, label: string, onNotice: (msg: string) => void) {
  navigator.clipboard?.writeText(text).then(() => onNotice(`Copied ${label}.`), () => onNotice(text));
}

const CHANNEL_LABELS: Record<string, string> = {
  linq: "iMessage", mac_imessage: "Mac Messages", desk: "Desk", web: "Desk",
  telegram: "Telegram", twilio_sms: "SMS", twilio_voice: "Voice", whatsapp_qr: "WhatsApp",
  email: "Email", gmail: "Gmail", web_push: "Browser Push",
};
export const channelLabel = (channelId: string) => CHANNEL_LABELS[channelId] || channelId || "Desk";

const DELIVERY_STATUSES: Record<string, { label: string; tone: "ok" | "warn" | "danger" }> = {
  delivered: { label: "Delivered", tone: "ok" }, accepted: { label: "Sent", tone: "ok" },
  held: { label: "Held (quiet hours / undo)", tone: "warn" }, queued: { label: "Sending", tone: "warn" },
  sending: { label: "Sending", tone: "warn" }, unconfirmed: { label: "Unconfirmed", tone: "warn" },
  cancelled: { label: "Cancelled", tone: "warn" },
};
export const friendlyDeliveryStatus = (state: string) => DELIVERY_STATUSES[state] || { label: state || "Failed", tone: "danger" as const };
export const toMs = (ts: number) => (ts > 1e11 ? ts : ts * 1000);

export function formatRelativeTime(tsMs: number): string {
  const ms = toMs(tsMs);
  const diff = Date.now() - ms;
  if (diff < 60_000) return "Just now";
  if (diff < 3_600_000) return `${Math.floor(diff / 60_000)}m ago`;
  return new Date(ms).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
}

export const formatTokens = (n: number | null | undefined) =>
  n == null || !Number.isFinite(n) ? "—" : n >= 1e6 ? `${(n / 1e6).toFixed(2)}M` : n >= 1e3 ? `${(n / 1e3).toFixed(1)}k` : String(Math.round(n));

export const formatUsd = (v: number | null | undefined) =>
  v == null || !Number.isFinite(v) ? "Unpriced" : v === 0 ? "$0.00" : v < 0.01 ? `$${v.toFixed(4)}` : `$${v.toFixed(2)}`;

export const rustTrim = (s: string) => s.replace(/^\p{White_Space}+|\p{White_Space}+$/gu, "");

export const formatHour12 = (h: number) => {
  const n = ((Math.floor(h) % 24) + 24) % 24;
  return `${n % 12 === 0 ? 12 : n % 12}:00 ${n >= 12 ? "PM" : "AM"}`;
};

export const friendlyModelName = (id?: string | null) =>
  !id ? "" : id.replace(/^[a-z0-9_-]+\//i, "");

export function watcherHealth(m: any): { label: string; tone: string; unsupported: boolean } {
  if (m?.supported === false || m?.status === "unsupported") return { label: "Unsupported", tone: "warn", unsupported: true };
  if (!m?.enabled) return { label: "Paused", tone: "", unsupported: false };
  if (m?.needs_browser === true || m?.last_result === "needs_browser") return { label: "Needs Browser", tone: "warn", unsupported: false };
  if (m?.last_error) return { label: "Error", tone: "danger", unsupported: false };
  return { label: "Watching", tone: "ok", unsupported: false };
}

export const isLoopbackHost = (hostname = typeof window !== "undefined" ? window.location.hostname : "") =>
  ["127.0.0.1", "localhost", "::1", "[::1]"].includes(hostname);

export const formatBytes = (b?: number | null) =>
  b == null || !Number.isFinite(b) ? "" : b < 1024 ? `${b} B` : b < 1048576 ? `${(b / 1024).toFixed(1)} KB` : `${(b / 1048576).toFixed(1)} MB`;

export const isSettledUnconfirmedSteer = (r: { admission_state?: string | null; error_detail?: string | null }) =>
  r.admission_state === "steer_uncertain" && Boolean(r.error_detail);

export const isActivePendingRequest = (r: { admission_state?: string | null; error_detail?: string | null }) =>
  r.admission_state !== "rejected" && r.admission_state !== "interrupted" && !isSettledUnconfirmedSteer(r);

const MCP_HARD_BAD_STATUSES = new Set(["failed", "error", "rejected", "denied", "invalid", "expired", "disabled"]);
const MCP_SOFT_BAD_STATUSES = new Set(["disconnected", "unauthorized", "pending", "oauth_pending"]);
const mcpStatusOf = (o: any) => (typeof o?.status === "string" ? o.status.trim().toLowerCase() : "");
const mcpErrorOf = (o: any) => (typeof o?.error === "string" ? o.error.trim() : o?.error ? String(o.error) : "");

export function mcpServerBadge(s: any, expectReadOnly = false): { label: string; tone: string } | null {
  if (!s || typeof s !== "object") return null;
  const st = mcpStatusOf(s);
  if (s.oauth_pending === true || st === "oauth_pending") return { label: "OAuth Pending", tone: "warn" };
  if (s.enabled === false || st === "disabled") return { label: "Disabled", tone: "" };
  if (Boolean(mcpErrorOf(s)) || s.ok === false || s.success === false || MCP_HARD_BAD_STATUSES.has(st)) {
    return { label: "Error", tone: "danger" };
  }
  if (s.authorized === false || st === "unauthorized") return { label: "Unauthorized", tone: "warn" };
  if (s.connected === false || st === "disconnected" || st === "pending") return { label: "Disconnected", tone: "warn" };
  if (expectReadOnly && s.read_only !== true) return { label: "Unconfirmed Read-Only", tone: "warn" };
  if (s.connected === true) return { label: "Connected", tone: "ok" };
  return { label: "Saved", tone: "" };
}

export type McpReceiptOutcome =
  | { ok: true; kind: "oauth_url"; url: string }
  | { ok: true; kind: "oauth_pending" | "connected" | "saved" | "authorized" }
  | { ok: false; error: string };

/** Strictly validate Kageha MCP setup / OAuth completion receipts across both outer and nested `server` objects. */
export function validateMcpReceipt(
  res: any,
  mode: "setup" | "oauth_complete",
  opts?: { expectReadOnly?: boolean; existingReadOnly?: boolean },
): McpReceiptOutcome {
  if (!res || typeof res !== "object") {
    return { ok: false, error: mode === "setup" ? "MCP setup returned an invalid response." : "OAuth authorization was not confirmed by Kageha." };
  }
  const srv = res.server && typeof res.server === "object" ? res.server : null;
  const objs = srv ? [res, srv] : [res];
  const errMsg = objs.map(mcpErrorOf).find(Boolean) || "";
  const statuses = objs.map(mcpStatusOf).filter(Boolean);

  if (mode === "setup") {
    const hardFailed = Boolean(errMsg) || objs.some((o) =>
      o.ok === false || o.success === false || o.enabled === false || MCP_HARD_BAD_STATUSES.has(mcpStatusOf(o)),
    );
    if (hardFailed) return { ok: false, error: errMsg || "MCP setup was rejected or disabled." };
    if (opts?.expectReadOnly && objs.some((o) => o.read_only === false)) {
      return { ok: false, error: "MCP server did not confirm read-only access." };
    }
    const authUrl = objs
      .map((o) => (typeof o.authorization_url === "string" ? o.authorization_url.trim() : ""))
      .find((u) => /^https?:\/\//i.test(u));
    if (authUrl) return { ok: true, kind: "oauth_url", url: authUrl };
    if (objs.some((o) => o.oauth_pending === true)) return { ok: true, kind: "oauth_pending" };
    if (objs.some((o) => o.connected === false || o.authorized === false || MCP_SOFT_BAD_STATUSES.has(mcpStatusOf(o)))) {
      return { ok: false, error: "MCP server was saved, but is not currently authorized/connected." };
    }
    if (opts?.expectReadOnly && !objs.some((o) => o.read_only === true)) {
      return { ok: false, error: "MCP setup did not confirm read-only mode — verify server configuration below." };
    }
    if (objs.some((o) => o.connected === true)) return { ok: true, kind: "connected" };
    if (res.ok === true || res.success === true || srv?.enabled === true) return { ok: true, kind: "saved" };
    return { ok: false, error: "MCP setup returned an unconfirmed response — check status below." };
  }

  const failed = Boolean(errMsg) || objs.some((o) =>
    o.ok === false || o.success === false || o.authorized === false
    || o.connected === false || o.enabled === false || o.oauth_pending === true
    || MCP_HARD_BAD_STATUSES.has(mcpStatusOf(o)) || MCP_SOFT_BAD_STATUSES.has(mcpStatusOf(o)),
  );
  const confirmed = !failed && (
    objs.some((o) => o.authorized === true || o.connected === true)
    || res.ok === true || res.success === true
    || statuses.some((s) => ["ok", "authorized", "connected", "completed", "success"].includes(s))
  );
  if (!confirmed) {
    return { ok: false, error: errMsg || "OAuth authorization was not confirmed by Kageha." };
  }
  if (opts?.expectReadOnly) {
    const explicitNonReadOnly = objs.some((o) => o.read_only === false) || Boolean(srv && srv.read_only !== true);
    const hasReadOnlyEvidence = objs.some((o) => o.read_only === true) || opts.existingReadOnly === true;
    if (explicitNonReadOnly || !hasReadOnlyEvidence) {
      return { ok: false, error: "OAuth succeeded, but Kageha did not confirm read-only mode — verify server settings below." };
    }
  }
  return { ok: true, kind: "authorized" };
}

export function formatShortDateTime(raw: unknown, tz?: string): string | null {
  if (raw == null || raw === "") return null;
  const ms = typeof raw === "number" ? toMs(raw) : Date.parse(String(raw));
  if (Number.isNaN(ms)) return String(raw);
  const fmt = { month: "short" as const, day: "numeric" as const, hour: "numeric" as const, minute: "2-digit" as const };
  try { return new Date(ms).toLocaleString([], tz ? { timeZone: tz, ...fmt } : fmt); } catch { return new Date(ms).toLocaleString([], fmt); }
}
