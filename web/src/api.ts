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
}

export interface OwnerProfile {
  name?: string;
  timezone?: string;
  communication?: string;
  preferences?: unknown;
  contacts?: unknown;
  notes?: string;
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
    throw new Error(data.error || `Request failed (${res.status})`);
  }
  return data as T;
}
