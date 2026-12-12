export type NavSpace = "desk" | "schedule" | "files" | "connections" | "memory" | "settings";
export type ThemeMode = "system" | "light" | "dark";

export interface Thread {
  id: string;
  channel_id: string;
  peer_id: string;
  kageha_session_id: string;
  title: string;
  state: string;
  waiting_for: string | null;
  last_turn_id: string | null;
  updated_at: number;
}

export interface PendingDecision {
  id: string;
  tenant_id: string;
  request_id: string | null;
  thread_id: string;
  kageha_session_id: string;
  turn_id: string | null;
  kind: string;
  decision_id: string;
  detail: string;
  status: string;
  expires_at: number | null;
  created_at: number;
  updated_at: number;
}

export interface DeliveryRecord {
  id: string;
  thread_id: string | null;
  channel_id: string;
  peer_id: string;
  category: string;
  delivery_state: string;
  provider_receipt: string | null;
  suppression_reason: string | null;
  created_at: number;
  sent_at: number | null;
  confirmed_at: number | null;
}

export interface VerifiedChannelLink {
  id: string;
  tenant_id: string;
  owner_id: string;
  channel_id: string;
  provider_account: string;
  peer_id: string;
  sender_id?: string;
  display_label: string;
  status: string;
  verified_at: number;
  revoked_at: number | null;
  expires_at: number | null;
  updated_at: number;
}

export interface Reminder {
  id: string;
  title: string;
  due_at: number;
  status: string;
  channel_id: string;
}

export interface EventFollow {
  id: string;
  title: string;
  start_at: number;
  timezone: string;
  location: string | null;
  status: string;
}

export interface MediaItem {
  token?: string;
  url?: string;
  desk_url?: string;
  mime_type?: string;
  name?: string;
  size_bytes?: number;
}

export interface FileItem {
  token: string;
  filename: string;
  mime_type: string;
  size_bytes: number;
  url?: string;
  created_at?: number;
}

export interface DeskMessage {
  id: string;
  thread_id: string;
  channel_id: string;
  direction: "in" | "out";
  body: string;
  media?: MediaItem[];
  created_at: number;
}

export interface Overview {
  tenant: {
    id: string;
    slug: string;
    timezone: string;
    quiet_start: number;
    quiet_end: number;
    digest_hour: number | null;
    autonomy?: "full" | "auto_review" | "ask";
    kageha_url: string;
    public_url?: string;
  };
  mode: "local" | "hub";
  threads: Thread[];
  reminders: Reminder[];
  events: EventFollow[];
  messages: DeskMessage[];
  pending_decisions?: PendingDecision[];
  deliveries?: DeliveryRecord[];
  links?: VerifiedChannelLink[];
  preferred_link_id?: string | null;
}

export interface OwnerProfile {
  name?: string;
  timezone?: string;
  communication?: string;
  preferences?: unknown;
  contacts?: unknown;
  notes?: string;
  revision?: number;
}

export class ApiError extends Error {
  status: number;
  data: any;
  constructor(message: string, status: number, data: any) {
    super(message);
    this.status = status;
    this.data = data;
  }
}

export async function api<T = any>(path: string, init?: RequestInit): Promise<T> {
  const { headers, ...rest } = init || {};
  const res = await fetch(path, {
    credentials: "include",
    ...rest,
    headers: { "content-type": "application/json", ...(headers || {}) },
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new ApiError(data.error || `Request failed (${res.status})`, res.status, data);
  }
  return data as T;
}

export function copyText(text: string, label: string, onNotice: (msg: string) => void) {
  navigator.clipboard?.writeText(text).then(
    () => onNotice(`Copied ${label}.`),
    () => onNotice(text)
  );
}

export function channelLabel(channelId: string): string {
  switch (channelId) {
    case "linq":
      return "iMessage";
    case "mac_imessage":
      return "Mac Messages";
    case "desk":
    case "web":
      return "Desk";
    case "telegram":
      return "Telegram";
    case "twilio_sms":
      return "SMS";
    case "twilio_voice":
      return "Voice";
    case "whatsapp_qr":
      return "WhatsApp";
    case "email":
      return "Email";
    default:
      return channelId || "Desk";
  }
}

export function friendlyDeliveryStatus(state: string): { label: string; tone: "ok" | "warn" | "danger" } {
  switch (state) {
    case "delivered":
      return { label: "Delivered", tone: "ok" };
    case "accepted":
      return { label: "Sent", tone: "ok" };
    case "held":
      return { label: "Held (quiet hours / paused)", tone: "warn" };
    case "queued":
    case "sending":
      return { label: "Sending", tone: "warn" };
    case "unconfirmed":
      return { label: "Unconfirmed", tone: "warn" };
    default:
      return { label: state || "Failed", tone: "danger" };
  }
}

export function formatRelativeTime(tsMs: number): string {
  const ms = tsMs > 1e11 ? tsMs : tsMs * 1000;
  const diff = Date.now() - ms;
  if (diff < 60_000) return "Just now";
  if (diff < 3_600_000) return `${Math.floor(diff / 60_000)}m ago`;
  return new Date(ms).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
}
