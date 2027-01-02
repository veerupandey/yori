import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  Activity, AlertTriangle, BookOpen, Check, FileText, History, Lock, Plus, RefreshCw,
  RotateCcw, Shield, Sparkles, User, Users, X,
} from "lucide-react";
import {
  ActivityCursor, ActivityItem, ActivityKind, ActivityMetrics, ActivityResponse, api, ApiError, apiSend,
  ContinuityMemory, formatRelativeTime, OwnerProfile, toMs, useFields, useRun,
} from "../api";
import { Card, FieldList, Switch, TabBar } from "../components/UiKit";

type MemoryTab = "profile" | "active" | "rules";
type MemScope = "global" | "session";
interface ContactEntry { name: string; role?: string; contact?: string; notes?: string; }
interface MemSlot { draft: string; server: string; rev: string | null; available: boolean; conflict: { content?: string; revision: string | null } | null; }
interface ActState {
  items: ActivityItem[]; hasMore: boolean; cursor: ActivityCursor | null; nextTs: number | null;
  metrics: ActivityMetrics | null; loading: boolean; more: boolean; unavailable: boolean; error: string | null;
}
interface Props {
  profile: OwnerProfile;
  profileBusy: "profile" | "clr" | null;
  profileConflict: { current_revision: number; current_profile: OwnerProfile } | null;
  onMutateProfile: (updater: (cur: OwnerProfile) => OwnerProfile) => void;
  onSaveProfile: () => Promise<void>;
  onClearProfile: () => Promise<void>;
  onLoadLatestConflict: () => void;
  grants: any[]; suggestions: any[]; skills: any[]; kagehaReachable: boolean; activeSessionId?: string | null;
  onUpdated: () => Promise<void>; onNotice: (msg: string) => void; onError: (msg: string) => void;
}

const EMPTY_SLOT: MemSlot = { draft: "", server: "", rev: null, available: false, conflict: null };
const EMPTY_ACT: ActState = { items: [], hasMore: false, cursor: null, nextTs: null, metrics: null, loading: false, more: false, unavailable: false, error: null };
const KIND_META: Record<string, [string, string]> = { approval: ["Approval", "warn"], grant: ["Grant", "accent"], schedule: ["Schedule", ""] };
const ACTIVITY_FILTERS: Array<[ActivityKind, string]> = [["all", "All"], ["approval", "Approvals"], ["grant", "Grants"], ["schedule", "Schedules"]];
const RESERVED_PREF_KEYS = new Set(["red_lines", "soul_preset"]);
const DIGEST_WARN_CHARS = 1400;
const DIGEST_MAX_CHARS = 1600;
const SOUL_PRESETS = [
  { id: "calm_crisp", label: "Calm & crisp", communication: "Calm, crisp, and direct — clear answers with zero filler or hype." },
  { id: "brief_executive", label: "Brief executive", communication: "Brief executive style — lead with the bottom line, key tradeoffs, and concise next steps." },
  { id: "warm_reflective", label: "Warm & reflective", communication: "Warm and reflective — thoughtful, empathetic tone while staying grounded and practical." },
] as const;
const Muted = ({ t }: { t: string }) => <p className="muted" style={{ margin: 0 }}>{t}</p>;

export const asPrefsObject = (raw: unknown): Record<string, any> => {
  if (raw && typeof raw === "object" && !Array.isArray(raw)) return { ...(raw as Record<string, any>) };
  if (typeof raw === "string") {
    const t = raw.trim();
    return t ? { notes: t } : {};
  }
  if (Array.isArray(raw)) {
    const out: Record<string, any> = {};
    const fallbackItems: string[] = [];
    // First pass: claim explicit "key: value" entries first so fallback keys never collide or overwrite them.
    for (const item of raw) {
      if (item == null) continue;
      if (typeof item === "string") {
        const t = item.trim();
        if (!t) continue;
        const colon = t.indexOf(":");
        if (colon > 0 && colon < 40) {
          const k = t.slice(0, colon).trim();
          const v = t.slice(colon + 1).trim();
          if (k && v && !(k in out) && !RESERVED_PREF_KEYS.has(k)) { out[k] = v; continue; }
        }
        fallbackItems.push(t);
      } else {
        fallbackItems.push(JSON.stringify(item));
      }
    }
    let nextIdx = 1;
    for (const val of fallbackItems) {
      while (`pref_${nextIdx}` in out) nextIdx += 1;
      out[`pref_${nextIdx}`] = val;
      nextIdx += 1;
    }
    return out;
  }
  return {};
};

const readPreferencesFromObj = (prefsObj: Record<string, any>): Array<[string, string]> =>
  Object.entries(prefsObj)
    .filter(([k]) => k.trim() && !RESERVED_PREF_KEYS.has(k.trim()))
    .map(([k, v]) => [k, typeof v === "string" ? v : v == null ? "" : JSON.stringify(v)]);

const readRedLines = (rawPrefs: Record<string, any>): string => {
  const rl = rawPrefs.red_lines;
  return typeof rl === "string" ? rl : Array.isArray(rl) ? rl.map((x) => String(x ?? "")).filter(Boolean).join("\n") : "";
};

function estimateProfileDigestChars(
  profile: OwnerProfile,
  rawPrefs: Record<string, any>,
  genericPrefs: Array<[string, string]>,
  redLines: string,
  contacts: ContactEntry[],
): number {
  const lines: string[] = [];
  const strTrim = (v: unknown) => (typeof v === "string" ? v.trim() : "");
  const [name, tz, comm, notes] = [strTrim(profile.name), strTrim(profile.timezone), strTrim(profile.communication), strTrim(profile.notes)];
  const [soul, rl] = [typeof rawPrefs.soul_preset === "string" ? rawPrefs.soul_preset.trim() : "", redLines.trim()];
  if (name) lines.push(`Name: ${name}`);
  if (tz) lines.push(`Timezone: ${tz}`);
  if (comm) lines.push(`Communication: ${comm}`);
  if (soul) lines.push(`Persona: ${soul}`);
  if (rl) lines.push(`Red-lines:\n${rl}`);
  if (genericPrefs.length > 0) lines.push("Preferences:", ...genericPrefs.map(([k, v]) => `- ${k}: ${v}`));
  if (contacts.length > 0) lines.push("Contacts:", ...contacts.map((c) => `- ${[c.name, c.role, c.contact, c.notes].filter(Boolean).join(" · ")}`));
  if (notes) lines.push(`Notes: ${notes}`);
  return lines.length === 0 ? 0 : lines.join("\n").length;
}

function filterMarkdownMemory(markdown: string, rawQuery: string): { text: string; matchCount: number } {
  const q = rawQuery.trim().toLowerCase();
  if (!q || !markdown) return { text: "", matchCount: 0 };
  const sections: Array<{ heading: string | null; body: string[] }> = [];
  let cur: { heading: string | null; body: string[] } = { heading: null, body: [] };
  for (const line of markdown.split(/\r?\n/)) {
    if (/^#{1,6}\s+/.test(line)) {
      if (cur.heading !== null || cur.body.length > 0) sections.push(cur);
      cur = { heading: line, body: [] };
    } else cur.body.push(line);
  }
  if (cur.heading !== null || cur.body.length > 0) sections.push(cur);
  const out: string[] = [];
  let matchCount = 0;
  for (const sec of sections) {
    if (sec.heading !== null && sec.heading.toLowerCase().includes(q)) {
      matchCount += 1 + sec.body.filter((l) => l.trim().length > 0).length;
      out.push(sec.heading, ...sec.body);
    } else {
      const hits = sec.body.filter((l) => l.toLowerCase().includes(q));
      if (hits.length > 0) {
        matchCount += hits.length;
        if (sec.heading !== null) out.push(sec.heading);
        out.push(...hits);
      }
    }
  }
  return { text: out.join("\n").trim(), matchCount };
}

/** Lossless raw contact array normalization for editing so extra fields (birthday, email, phone, timezone) are never dropped. */
export const normalizeContactsForEdit = (raw: unknown): Array<Record<string, unknown>> => {
  if (Array.isArray(raw)) {
    return raw.map((it) => {
      if (it && typeof it === "object" && !Array.isArray(it)) return { ...(it as Record<string, unknown>) };
      if (typeof it === "string") return { name: it };
      return { name: String(it) };
    });
  }
  if (typeof raw === "string") {
    return raw.split(/\r?\n/).map((l) => l.replace(/^[-*•]\s+/, "").trim()).filter(Boolean).map((name) => ({ name }));
  }
  if (raw && typeof raw === "object") {
    return Object.entries(raw as Record<string, unknown>).map(([name, v]) => ({ name, contact: typeof v === "string" ? v : JSON.stringify(v) }));
  }
  return [];
};

export const readContacts = (raw: unknown): ContactEntry[] => {
  if (Array.isArray(raw)) {
    return raw.map((it) => {
      if (typeof it === "string") return { name: it };
      if (!it || typeof it !== "object") return { name: String(it) };
      const o = it as Record<string, unknown>;
      return { name: String(o.name || o.label || "Contact"), role: o.role ? String(o.role) : o.relation ? String(o.relation) : undefined, contact: o.contact ? String(o.contact) : [o.email, o.phone].filter(Boolean).map(String).join(" · ") || undefined, notes: o.notes ? String(o.notes) : undefined };
    });
  }
  if (typeof raw === "string") {
    return raw.split(/\r?\n/).map((l) => l.replace(/^[-*•]\s+/, "").trim()).filter(Boolean).map((name) => ({ name }));
  }
  if (raw && typeof raw === "object") {
    return Object.entries(raw as Record<string, unknown>).map(([name, v]) => ({ name, contact: typeof v === "string" ? v : JSON.stringify(v) }));
  }
  return [];
};

const extractSlot = (d: ContinuityMemory | null | undefined, scope: MemScope) => {
  const [c, r] = scope === "global" ? [d?.global_memory, d?.global_revision] : [d?.session_memory, d?.session_revision];
  return { content: typeof c === "string" ? c : undefined, revision: typeof r === "string" && r.length > 0 ? r : null };
};

const syncSlot = (prev: MemSlot, next: { content?: string; revision: string | null }, dirty: boolean, curRev: string | null, force: boolean): MemSlot =>
  next.content === undefined ? { ...prev, available: false }
    : force || !dirty ? { draft: next.content, server: next.content, rev: next.revision, available: true, conflict: null }
    : { ...prev, available: true, conflict: next.revision && next.revision !== curRev ? next : prev.conflict };

function parseRuleExpiryDays(draft: Record<string, any> | null): { valid: boolean; days: number | null; error: string | null } {
  if (!draft) return { valid: false, days: null, error: null };
  if (draft.no_expiration === true) return { valid: true, days: null, error: null };
  const raw = String(draft.expires_days ?? "").trim();
  if (!raw) return { valid: false, days: null, error: 'Enter 1–365 days or check "No expiration (permanent)".' };
  if (!/^\d+$/.test(raw)) return { valid: false, days: null, error: "Expiration must be a whole number of days (1–365)." };
  const n = Number(raw);
  return Number.isInteger(n) && n >= 1 && n <= 365 ? { valid: true, days: n, error: null } : { valid: false, days: null, error: "Expiration must be between 1 and 365 days." };
}

const activityStatusTone = (status?: string | null) => {
  const s = String(status || "").toLowerCase();
  return ["approved", "active", "completed", "ok", "succeeded", "delivered", "sent"].includes(s) ? "ok"
    : ["denied", "revoked", "failed", "error", "rejected"].includes(s) ? "danger"
    : ["pending", "expired", "held", "missed", "skipped", "paused"].includes(s) ? "warn" : "";
};

const dedupeActivity = (base: ActivityItem[], incoming: ActivityItem[]) => {
  const seen = new Set(base.map((x) => `${x.kind}:${x.id}`));
  return [...base, ...incoming.filter((x) => { const k = `${x.kind}:${x.id}`; if (seen.has(k)) return false; seen.add(k); return true; })];
};

function MemoryEditorCard({ title, desc, ariaLabel, placeholder, saveLabel, busyTag, minHeight, slot, readOnly, readOnlyMsg, busy, extraRight, enableFilter, conflictText, onDraft, onSave, onDiscard, onReload, emptyText }: {
  title: React.ReactNode; desc: string; ariaLabel: string; placeholder: string; saveLabel: string; busyTag: string;
  minHeight: number; slot: MemSlot; readOnly: boolean; readOnlyMsg: string; busy: string | null; extraRight?: React.ReactNode;
  enableFilter?: boolean; conflictText: string; emptyText?: string; onDraft: (v: string) => void; onSave: (e: React.FormEvent) => void; onDiscard: () => void; onReload: () => void;
}) {
  const dirty = slot.draft !== slot.server;
  const [filterQuery, setFilterQuery] = useState("");
  const textareaRef = useRef<HTMLTextAreaElement | null>(null);
  const focusPendingRef = useRef(false);
  const isFiltering = Boolean(enableFilter && filterQuery.trim().length > 0);
  const filtered = isFiltering ? filterMarkdownMemory(slot.draft, filterQuery) : { text: "", matchCount: 0 };

  useEffect(() => {
    if (!isFiltering && focusPendingRef.current) {
      focusPendingRef.current = false;
      textareaRef.current?.focus();
    }
  }, [isFiltering]);

  const jumpToEdit = () => {
    focusPendingRef.current = true;
    setFilterQuery("");
  };

  return (
    <Card title={title} icon={<FileText size={16} />} desc={desc} right={!emptyText && (
      <div className="row" style={{ gap: 6 }}>{readOnly && <span className="pill">Read-only</span>}{slot.rev && <span className="pill tabular" title={slot.rev}>Rev {slot.rev.slice(0, 7)}</span>}{extraRight}</div>
    )}>
      {emptyText ? <Muted t={emptyText} /> : (
        <form className="stack" onSubmit={onSave}>
          {slot.conflict && (
            <div className="banner" role="alert">
              <div className="banner-left"><AlertTriangle size={15} /><span>{conflictText}</span></div>
              <button type="button" className="btn primary sm" onClick={onReload}><RefreshCw size={12} /> Reload Latest</button>
            </div>
          )}
          {enableFilter && (
            <div className="row" style={{ gap: 6 }}>
              <input
                style={{ flex: 1 }}
                aria-label="Filter sections or bullets"
                placeholder="Filter sections or bullets…"
                value={filterQuery}
                onChange={(e) => setFilterQuery(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") e.preventDefault();
                  else if (e.key === "Escape" && filterQuery.length > 0) { e.preventDefault(); jumpToEdit(); }
                }}
              />
            </div>
          )}
          {isFiltering ? (
            <div className="subcard stack" style={{ marginTop: 0 }}>
              <div className="between">
                <span className="subtle">Read-only preview · {filtered.matchCount} {filtered.matchCount === 1 ? "match" : "matches"} (full memory.md preserved)</span>
                <button type="button" className="btn primary sm" onClick={jumpToEdit}>Jump to edit</button>
              </div>
              {filtered.text ? (
                <pre className="preview-code mono" aria-label="Filtered active memory preview" style={{ maxHeight: 280 }}>{filtered.text}</pre>
              ) : (
                <Muted t="No matching sections or bullets." />
              )}
            </div>
          ) : (
            <textarea ref={textareaRef} aria-label={ariaLabel} className="mono" style={{ minHeight, fontSize: 12.5 }} value={slot.draft} readOnly={readOnly} placeholder={placeholder} onChange={(e) => onDraft(e.target.value)} />
          )}
          {readOnly ? <div className="subtle">{readOnlyMsg}</div> : (
            <div className="between">
              <span className="subtle">{dirty ? "Unsaved changes" : "In sync with Kageha"}</span>
              <div className="row">
                {dirty && <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={onDiscard}>Discard</button>}
                <button type="submit" className="btn primary sm" disabled={busy !== null || !dirty || Boolean(slot.conflict)}>{busy === busyTag ? "Saving…" : saveLabel}</button>
              </div>
            </div>
          )}
        </form>
      )}
    </Card>
  );
}

export function MemoryView({ profile, profileBusy, profileConflict, onMutateProfile, onSaveProfile, onClearProfile, onLoadLatestConflict, grants, suggestions, skills, kagehaReachable, activeSessionId, onUpdated, onNotice, onError }: Props) {
  const [tab, setTab] = useState<MemoryTab>("profile");
  const [skillVersions, setSkillVersions] = useState<Record<string, any[]>>({});
  const [ruleDraft, setRuleDraft] = useState<Record<string, any> | null>(null);
  const [expandedAct, setExpandedAct] = useState<Record<string, boolean>>({});
  const [mem, setMem] = useState<{ loaded: boolean; unavailable: boolean; global: MemSlot; session: MemSlot }>({ loaded: false, unavailable: false, global: EMPTY_SLOT, session: EMPTY_SLOT });
  const [activityKind, setActivityKind] = useState<ActivityKind>("all");
  const [act, setAct] = useState<ActState>(EMPTY_ACT);
  const activitySeqRef = useRef(0);
  const { val: inVal, set: setIn } = useFields();
  const { busy, setBusy, run } = useRun(onNotice, onError);

  const [memDirty, sessDirty] = [mem.global.draft !== mem.global.server, mem.session.draft !== mem.session.server];
  const memReadOnly = mem.loaded && !mem.unavailable && (!mem.global.available || mem.global.rev === null);
  const sessReadOnly = mem.session.available && mem.session.rev === null;
  const slotRefs = useRef({ gDirty: false, gRev: null as string | null, sDirty: false, sRev: null as string | null });
  slotRefs.current = { gDirty: memDirty, gRev: mem.global.rev, sDirty: sessDirty, sRev: mem.session.rev };

  const patchSlot = (scope: MemScope, fn: (s: MemSlot) => MemSlot) => setMem((p) => ({ ...p, [scope]: fn(p[scope]) }));

  const loadMemory = useCallback(async (forceScope: MemScope | "all" | false = false) => {
    if (!kagehaReachable) return;
    try {
      const qs = activeSessionId ? `?chat_id=${encodeURIComponent(activeSessionId)}` : "";
      const data = await api<ContinuityMemory>(`/api/desk/kageha/continuity/memory${qs}`);
      setMem((p) => ({
        loaded: true, unavailable: false,
        global: syncSlot(p.global, extractSlot(data, "global"), slotRefs.current.gDirty, slotRefs.current.gRev, forceScope === "all" || forceScope === "global"),
        session: syncSlot(p.session, extractSlot(data, "session"), slotRefs.current.sDirty, slotRefs.current.sRev, forceScope === "all" || forceScope === "session"),
      }));
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 404) setMem((p) => ({ ...p, loaded: true, unavailable: true }));
      else onError(err?.message || "Could not load saved memory.");
    }
  }, [activeSessionId, kagehaReachable, onError]);

  useEffect(() => { if (kagehaReachable) void loadMemory(false); }, [kagehaReachable, loadMemory]);

  const loadActivity = useCallback(async (kind: ActivityKind, cursor: { ts: number; kind?: string; id?: string } | null = null) => {
    if (!kagehaReachable) return;
    const [seq, isMore] = [++activitySeqRef.current, cursor != null];
    setAct((p) => ({ ...p, error: null, ...(isMore ? { more: true } : { loading: true, cursor: null, nextTs: null }) }));
    try {
      const params = new URLSearchParams({ limit: "30", kind });
      if (cursor) { params.set("before_ts", String(cursor.ts)); if (cursor.kind) params.set("before_kind", cursor.kind); if (cursor.id) params.set("before_id", cursor.id); }
      const res = await api<ActivityResponse>(`/api/desk/kageha/activity?${params}`);
      if (seq !== activitySeqRef.current) return;
      const nc = res?.next_cursor;
      const nextCursor = nc && typeof nc.ts === "number" && typeof nc.kind === "string" && typeof nc.id === "string" ? nc : null;
      setAct((p) => ({
        ...p, unavailable: false, hasMore: Boolean(res?.has_more), cursor: nextCursor,
        nextTs: typeof res?.next_before_ts === "number" ? res.next_before_ts : null,
        metrics: res?.metrics ?? p.metrics, items: dedupeActivity(isMore ? p.items : [], Array.isArray(res?.items) ? res.items : []),
      }));
    } catch (err: any) {
      if (seq !== activitySeqRef.current) return;
      setAct((p) => err instanceof ApiError && err.status === 404 ? { ...p, unavailable: true, items: [] } : { ...p, error: err?.message || "Failed to load activity ledger." });
    } finally { if (seq === activitySeqRef.current) setAct((p) => ({ ...p, loading: false, more: false })); }
  }, [kagehaReachable]);

  useEffect(() => { if (tab === "rules" && kagehaReachable) void loadActivity(activityKind, null); }, [tab, kagehaReachable, activityKind, loadActivity]);

  async function saveMemorySlot(scope: MemScope, e: React.FormEvent) {
    e.preventDefault();
    const [isG, slot] = [scope === "global", mem[scope]];
    if ((isG ? memReadOnly || mem.unavailable : sessReadOnly) || !slot.available || !slot.rev) return;
    setBusy(isG ? "mem_save" : "sess_save"); patchSlot(scope, (p) => ({ ...p, conflict: null }));
    try {
      const res = await apiSend<ContinuityMemory>("/api/desk/kageha/continuity/memory", "PUT", {
        scope, ...(scope === "session" && activeSessionId ? { chat_id: activeSessionId } : {}), content: slot.draft, expected_revision: slot.rev,
      });
      const next = extractSlot(res, scope);
      if (next.content !== undefined && next.revision !== null) patchSlot(scope, () => ({ draft: next.content!, server: next.content!, rev: next.revision, available: true, conflict: null }));
      else await loadMemory(scope);
      onNotice(isG ? "Saved memory updated." : "Conversation memory saved.");
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409) { patchSlot(scope, (p) => ({ ...p, conflict: extractSlot(err.data?.current, scope) })); onError(`${isG ? "Saved" : "Conversation"} memory was updated elsewhere. Your draft is preserved.`); }
      else onError(err.message || `Failed to save ${isG ? "saved" : "conversation"} memory`);
    } finally { setBusy(null); }
  }

  const reloadSlot = (scope: MemScope, label: string) => {
    const c = mem[scope].conflict;
    if (c?.content !== undefined && c.revision !== null) { patchSlot(scope, () => ({ draft: c.content!, server: c.content!, rev: c.revision, available: true, conflict: null })); onNotice(`Reloaded latest ${label}.`); }
    else void loadMemory(scope);
  };

  async function consolidateMemory() {
    setBusy("mem_consolidate");
    try {
      const res = await apiSend<any>("/api/desk/kageha/continuity/consolidate", "POST", {});
      if (res?.busy === true) onNotice("Consolidation is already running — try again shortly.");
      else if (Array.isArray(res?.consolidated)) {
        const es: any[] = res.consolidated;
        const errs = es.filter((x) => x?.error || x?.status === "error");
        const confs = es.filter((x) => x?.skipped_conflict || x?.status === "skipped_conflict");
        const upd = es.filter((x) => !x?.error && !["error", "skipped_conflict", "skipped", "unchanged"].includes(x?.status) && !x?.skipped_conflict && x?.updated !== false);
        if (errs.length) onError(`Consolidation failed for ${errs.length} scope(s): ${errs[0]?.error || "error"}`);
        else onNotice(upd.length && confs.length ? `Consolidated ${upd.length} scope(s); ${confs.length} skipped due to concurrent edit.` : upd.length ? "Active memory consolidated." : confs.length ? "Consolidation skipped due to a concurrent memory edit." : "Nothing new to consolidate.");
      } else if (res?.error) onError(String(res.error));
      else onNotice(res?.skipped_conflict ? "Consolidation skipped due to a concurrent memory edit." : res?.updated === false || res?.consolidated === 0 ? "Nothing new to consolidate." : "Memory consolidation finished.");
      await loadMemory(false);
    } catch (err: any) { onError(err.message || "Consolidation failed"); }
    finally { setBusy(null); }
  }

  const openRuleDraft = (s?: any) => setRuleDraft({
    action: s?.action || "gmail.send", account: s?.account || "primary", recipient: s?.recipient || "",
    max_per_action: s?.max_per_action_cents ? String(s.max_per_action_cents / 100) : "",
    max_cumulative: s?.max_cumulative_cents ? String(s.max_cumulative_cents / 100) : "",
    currency: s?.currency || "USD", expires_days: "30", no_expiration: false,
    permitted_facts: Array.isArray(s?.permitted_facts) ? s.permitted_facts.join(", ") : "", from_suggestion: Boolean(s),
  });

  const ruleExpiry = parseRuleExpiryDays(ruleDraft);
  const canSubmitRule = Boolean(ruleDraft?.action?.trim() && ruleDraft?.recipient?.trim() && ruleExpiry.valid);
  const setRuleField = (k: string, v: any) => setRuleDraft((p) => (p ? { ...p, [k]: v } : p));

  async function activateRule(e: React.FormEvent) {
    e.preventDefault();
    if (!ruleDraft?.action?.trim() || !ruleDraft?.recipient?.trim()) return;
    const expiry = parseRuleExpiryDays(ruleDraft);
    if (!expiry.valid) return onError(expiry.error || 'Enter 1–365 days or check "No expiration (permanent)".');
    await run("grant:add", async () => {
      const toCents = (v: string) => (v.trim() !== "" && !Number.isNaN(Number(v)) ? Math.round(Number(v) * 100) : undefined);
      const [per, cum] = [toCents(ruleDraft.max_per_action), toCents(ruleDraft.max_cumulative)];
      const facts = String(ruleDraft.permitted_facts).split(",").map((s) => s.trim()).filter(Boolean);
      await apiSend("/api/desk/kageha/grants", "POST", {
        action: ruleDraft.action.trim(), account: ruleDraft.account.trim() || "*", recipient: ruleDraft.recipient.trim(), owner_confirmed: true,
        ...(per !== undefined ? { max_per_action_cents: per, currency: ruleDraft.currency || "USD" } : {}),
        ...(cum !== undefined ? { max_cumulative_cents: cum, currency: ruleDraft.currency || "USD" } : {}),
        ...(expiry.days !== null ? { expires_at: Math.floor(Date.now() / 1000) + expiry.days * 86400 } : {}),
        ...(facts.length ? { permitted_facts: facts } : {}),
      });
      setRuleDraft(null);
      await Promise.all([onUpdated(), loadActivity(activityKind, null)]);
    }, "Standing rule activated.");
  }

  const updateField = (k: string, v: any) => onMutateProfile((cur) => ({ ...cur, [k]: v }));
  const rawPrefs = asPrefsObject(profile.preferences);
  const [prefs, contacts, redLines] = [readPreferencesFromObj(rawPrefs), readContacts(profile.contacts), readRedLines(rawPrefs)];
  const activeSoul = typeof rawPrefs.soul_preset === "string" ? rawPrefs.soul_preset.trim() : "";
  const digestChars = estimateProfileDigestChars(profile, rawPrefs, prefs, redLines, contacts);
  const digestWarn = digestChars > DIGEST_WARN_CHARS && digestChars <= DIGEST_MAX_CHARS;
  const digestOverLimit = digestChars > DIGEST_MAX_CHARS;
  const digestTone = digestOverLimit ? "danger" : digestWarn ? "warn" : "ok";
  const digestColor = digestOverLimit ? "var(--danger)" : digestWarn ? "var(--warn)" : undefined;

  const applySoulPreset = (preset: (typeof SOUL_PRESETS)[number]) => {
    onMutateProfile((cur) => {
      const nextPrefs = asPrefsObject(cur.preferences);
      nextPrefs.soul_preset = preset.id;
      return { ...cur, communication: preset.communication, preferences: nextPrefs };
    });
  };

  const updateRedLines = (val: string) => {
    onMutateProfile((cur) => {
      const nextPrefs = asPrefsObject(cur.preferences);
      if (val.length > 0) nextPrefs.red_lines = val;
      else delete nextPrefs.red_lines;
      return { ...cur, preferences: nextPrefs };
    });
  };

  const addPreference = () => {
    const [k, v] = [inVal("pk").trim(), inVal("pv").trim()];
    if (!k || !v) return;
    if (RESERVED_PREF_KEYS.has(k)) { onError(`Use the dedicated section above to edit "${k}".`); return; }
    onMutateProfile((cur) => {
      const nextPrefs = asPrefsObject(cur.preferences);
      nextPrefs[k] = v;
      return { ...cur, preferences: nextPrefs };
    });
    setIn("pk", ""); setIn("pv", "");
  };

  const removePreference = (key: string) => {
    onMutateProfile((cur) => {
      const nextPrefs = asPrefsObject(cur.preferences);
      delete nextPrefs[key];
      return { ...cur, preferences: nextPrefs };
    });
  };

  const addContact = () => {
    const name = inVal("cn").trim();
    if (!name) return;
    const role = inVal("cr").trim();
    const info = inVal("ci").trim();
    onMutateProfile((cur) => ({
      ...cur,
      contacts: [...normalizeContactsForEdit(cur.contacts), { name, ...(role ? { role } : {}), ...(info ? { contact: info } : {}) }],
    }));
    setIn("cn", ""); setIn("cr", ""); setIn("ci", "");
  };
  const removeContact = (idx: number) => {
    onMutateProfile((cur) => ({ ...cur, contacts: normalizeContactsForEdit(cur.contacts).filter((_, i) => i !== idx) }));
  };

  const globalCharCount = mem.global.draft.length;
  const globalLineCount = globalCharCount === 0 ? 0 : mem.global.draft.replace(/\r?\n$/, "").split(/\r?\n/).length;
  const globalEstTokens = Math.ceil(globalCharCount / 4);
  const globalIsLean = globalLineCount <= 120 && globalCharCount <= 6000;

  async function saveProfile(e: React.FormEvent) {
    e.preventDefault();
    if (digestOverLimit) {
      onError("Profile exceeds Kageha's 1,600-char digest limit. Shorten fields before saving so red-lines are never truncated.");
      return;
    }
    await onSaveProfile();
  }

  const loadVersions = (name: string) => run(`v:${name}`, async () => {
    const res = await apiSend<{ versions: any[] }>("/api/desk/kageha/extensions/skills", "POST", { action: "versions", name });
    setSkillVersions((p) => ({ ...p, [name]: res.versions || [] }));
  });
  const mutateSkill = (name: string, action: "disable" | "enable" | "restore_version", expected_revision: number, target_revision?: number) =>
    run(`sk:${name}:${action}`, async () => {
      await apiSend("/api/desk/kageha/extensions/skills", "POST", { action, name, expected_revision, ...(target_revision !== undefined ? { target_revision } : {}) });
      await onUpdated(); await loadVersions(name);
    }, action === "restore_version" ? `Restored "${name}" to Rev ${target_revision}.` : `Skill "${name}" ${action}d.`);

  const activeGrants = grants.filter((g) => g.status === "active");
  const revokeGrant = (id: string, tag: string) => run(tag, async () => {
    const res = await apiSend<{ revoked?: boolean }>(`/api/desk/kageha/grants/${encodeURIComponent(id)}/revoke`, "POST");
    if (res?.revoked === false) throw new Error("Revocation was not confirmed.");
    await Promise.all([onUpdated(), loadActivity(activityKind, null)]);
  }, "Standing rule revoked.");

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div><h1 className="view-title">Memory &amp; Boundaries</h1><p className="view-subtitle">What Yori remembers about you, saved notes, standing rules, and installed skills.</p></div>
          <span className="pill tabular">Saved v{profile.revision ?? 0}</span>
        </div>

        <TabBar label="Memory sections" active={tab} onChange={setTab} items={[
          { id: "profile", label: "Profile & Style", icon: <User size={14} /> },
          { id: "active", label: "Saved Memory", icon: <FileText size={14} />, extra: (memDirty || sessDirty) && <span className="pill warn" style={{ padding: "1px 6px" }}>Unsaved</span> },
          { id: "rules", label: "Rules & Skills", icon: <Shield size={14} />, extra: (activeGrants.length + suggestions.length) > 0 && <span className="pill tabular" style={{ padding: "1px 6px" }}>{activeGrants.length}</span> },
        ]} />

        {tab === "profile" && (
          <Card title="Profile & Style" icon={<User size={16} />} right={<span className="pill accent"><Lock size={11} /> Privacy-guarded</span>} desc="Your name, communication style, contacts, and private boundaries—guarded from leaking in external messages, emails, or calls. Never store API keys here.">
            {profileConflict && (
              <div className="banner" role="alert" style={{ marginBottom: 14 }}>
                <div className="banner-left"><AlertTriangle size={16} /><span>Newer version found (v{profileConflict.current_revision}). Load latest before saving.</span></div>
                <button type="button" className="btn primary sm" disabled={profileBusy !== null} onClick={onLoadLatestConflict}>Load Latest</button>
              </div>
            )}
            <form className="stack" onSubmit={saveProfile}>
              <fieldset className="stack" disabled={profileBusy !== null} style={{ border: 0, padding: 0, margin: 0, minWidth: 0 }}>
              <div className="grid-2"><FieldList f={profile as Record<string, any>} set={updateField} specs={[{ k: "name", id: "p-name", l: "Your Name", ph: "How Yori should address you" }, { k: "timezone", id: "p-tz", l: "Home Timezone (for context; quiet hours & schedules use Settings)", ph: "America/Vancouver" }]} /></div>
              <div className="field">
                <label><span>Assistant Style</span><span className="subtle">One-click presets — freely editable below</span></label>
                <div className="row" role="group" aria-label="Assistant Persona presets" style={{ gap: 6 }}>
                  {SOUL_PRESETS.map((preset) => {
                    const isActive = activeSoul === preset.id || activeSoul === preset.label;
                    return (
                      <button
                        key={preset.id}
                        type="button"
                        className={`activity-filter-pill ${isActive ? "active" : ""}`}
                        aria-pressed={isActive}
                        onClick={() => applySoulPreset(preset)}
                      >
                        {preset.label}
                      </button>
                    );
                  })}
                </div>
              </div>
              <FieldList f={profile as Record<string, any>} set={updateField} specs={[{ k: "communication", id: "p-comm", l: "Communication Style", ph: "Concise, direct, zero filler" }]} />
              <div className="field">
                <label htmlFor="p-red-lines"><span>Custom Red-Lines</span><span className="pill warn">Hard boundaries</span></label>
                <textarea
                  id="p-red-lines"
                  value={redLines}
                  placeholder="Hard boundaries Yori must never cross, one per line"
                  onChange={(e) => updateRedLines(e.target.value)}
                />
              </div>
              <div className="field">
                <label>Preferences</label>
                {prefs.length > 0 && <div className="row" style={{ gap: 6, marginBottom: 8 }}>{prefs.map(([k, v]) => <span className="pref-chip" key={k}><span className="pref-chip-k">{k}:</span><span>{v}</span><button type="button" aria-label={`Remove preference ${k}`} onClick={() => removePreference(k)}><X size={11} /></button></span>)}</div>}
                <div className="row" style={{ gap: 6 }}>
                  <input style={{ flex: 1, minWidth: 100 }} aria-label="Preference key" placeholder="Key (e.g. airline)" value={inVal("pk")} onChange={(e) => setIn("pk", e.target.value)} />
                  <input style={{ flex: 1.4, minWidth: 120 }} aria-label="Preference value" placeholder="Value (e.g. window seat)" value={inVal("pv")} onChange={(e) => setIn("pv", e.target.value)} onKeyDown={(e) => { if (e.key === "Enter") { e.preventDefault(); addPreference(); } }} />
                  <button type="button" className="btn sm" disabled={!inVal("pk").trim() || !inVal("pv").trim()} onClick={addPreference}><Plus size={12} /> Add</button>
                </div>
              </div>
              <div className="field">
                <label><span className="row" style={{ gap: 5 }}><Users size={12} /> Key Contacts</span><span className="subtle tabular">{contacts.length}</span></label>
                {contacts.length > 0 && (
                  <div className="subcard" style={{ marginTop: 0, marginBottom: 8, padding: "8px 10px" }}>
                    {contacts.map((c, idx) => (
                      <div className="list-item between" key={`${c.name}-${idx}`} style={{ padding: "6px 0" }}>
                        <div style={{ minWidth: 0 }}><strong style={{ fontSize: 13 }}>{c.name}</strong>{c.role && <span className="subtle"> · {c.role}</span>}{(c.contact || c.notes) && <div className="subtle" style={{ marginTop: 1 }}>{[c.contact, c.notes].filter(Boolean).join(" · ")}</div>}</div>
                        <button type="button" className="btn ghost icon-only" style={{ width: 24, height: 24, padding: 3 }} aria-label={`Remove contact ${c.name}`} onClick={() => removeContact(idx)}><X size={12} /></button>
                      </div>
                    ))}
                  </div>
                )}
                <div className="row" style={{ gap: 6 }}>
                  <input style={{ flex: 1, minWidth: 96 }} aria-label="Contact name" placeholder="Name" value={inVal("cn")} onChange={(e) => setIn("cn", e.target.value)} />
                  <input style={{ flex: 0.9, minWidth: 90 }} aria-label="Contact role" placeholder="Role (optional)" value={inVal("cr")} onChange={(e) => setIn("cr", e.target.value)} />
                  <input style={{ flex: 1.2, minWidth: 110 }} aria-label="Contact details" placeholder="Email / phone" value={inVal("ci")} onChange={(e) => setIn("ci", e.target.value)} onKeyDown={(e) => { if (e.key === "Enter") { e.preventDefault(); addContact(); } }} />
                  <button type="button" className="btn sm" disabled={!inVal("cn").trim()} onClick={addContact}><Plus size={12} /> Add</button>
                </div>
              </div>
              <div className="field">
                <label htmlFor="p-notes"><span>Private Notes</span><span className="pill"><Lock size={10} /> Never auto-disclosed</span></label>
                <textarea id="p-notes" value={profile.notes || ""} placeholder="Travel preferences, VIP context, personal notes…" onChange={(e) => updateField("notes", e.target.value)} />
              </div>
              <div className="subcard" style={{ marginTop: 0, ...(digestColor ? { borderColor: digestColor } : {}) }}>
                <div className="between">
                  <span style={{ fontSize: 12.5, fontWeight: 600 }}>Profile Digest Meter</span>
                  <span className={`pill ${digestTone} tabular`}>{digestChars} / 1,600 chars</span>
                </div>
                <div className="progress-track">
                  <div className="progress-fill" style={{ width: `${Math.min(100, Math.round((digestChars / DIGEST_MAX_CHARS) * 100))}%`, ...(digestColor ? { background: digestColor } : {}) }} />
                </div>
                <div className="subtle" role={digestOverLimit ? "alert" : digestWarn ? "status" : undefined} style={{ marginTop: digestColor ? 6 : 5, color: digestColor }}>
                  {digestOverLimit
                    ? `Exceeds Kageha's 1,600-char profile digest by ${digestChars - DIGEST_MAX_CHARS} chars. Save is disabled until shortened so custom red-lines are never silently truncated.`
                    : digestWarn
                      ? "Approaching Kageha's 1,600-char digest cap — keep notes concise so custom red-lines stay intact."
                      : "Bounded ≤ 1,600-char digest injected on every turn without truncating your custom red-lines."}
                </div>
              </div>
              <div className="row">
                <button className="btn primary" type="submit" disabled={profileBusy !== null || busy !== null || digestOverLimit}>{profileBusy === "profile" ? "Saving…" : "Save Facts"}</button>
                <button type="button" className="btn ghost" disabled={profileBusy !== null || busy !== null} onClick={() => { if (window.confirm("Clear all remembered owner facts?")) void onClearProfile(); }}>Clear All</button>
              </div>
              </fieldset>
            </form>
          </Card>
        )}

        {tab === "active" && (
          <div className="stack" style={{ gap: 16 }}>
            <MemoryEditorCard
              title={<>Global Active Memory <code style={{ fontSize: 12, fontWeight: 500 }}>memory.md</code></>}
              desc="Consolidated working notes maintained by Kageha across sessions. Optimistic revision checks prevent overwriting concurrent updates."
              ariaLabel="Global active memory markdown" placeholder={mem.loaded ? "No active memory notes yet." : "Loading active memory…"}
              saveLabel="Save Memory" busyTag="mem_save" minHeight={220} slot={mem.global} readOnly={memReadOnly} busy={busy} enableFilter
              readOnlyMsg={!mem.global.available ? "Editing disabled: Kageha did not return a valid global_memory field." : "Read-only on this Kageha runtime (revision CAS not advertised)."}
              conflictText="Active memory changed elsewhere. Your draft is preserved—reload latest before saving."
              extraRight={(
                <>
                  <span className={`pill ${globalIsLean ? "ok" : "warn"} tabular`} title={`${globalCharCount} chars`}>
                    {globalLineCount} lines · ~{globalEstTokens} tok · {globalIsLean ? "Lean" : "Consider consolidating"}
                  </span>
                  <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void consolidateMemory()}><Sparkles size={12} /> {busy === "mem_consolidate" ? "Consolidating…" : "Consolidate"}</button>
                </>
              )}
              emptyText={!kagehaReachable ? "Connect Kageha runtime to view and edit active memory." : mem.unavailable ? "Active memory endpoint is not available on this Kageha runtime version." : undefined}
              onDraft={(v) => patchSlot("global", (p) => ({ ...p, draft: v }))} onSave={(e) => void saveMemorySlot("global", e)}
              onDiscard={() => patchSlot("global", (p) => ({ ...p, draft: p.server, conflict: null }))} onReload={() => reloadSlot("global", "active memory")}
            />
            {kagehaReachable && !mem.unavailable && (
              <MemoryEditorCard
                title={<>Session Working Memory <code style={{ fontSize: 12, fontWeight: 500 }}>session</code></>}
                desc="Thread-scoped working notes for your active conversation session." ariaLabel="Session active memory markdown" placeholder="No session notes yet."
                saveLabel="Save Session Memory" busyTag="sess_save" minHeight={150} slot={mem.session} readOnly={sessReadOnly} busy={busy}
                readOnlyMsg="Read-only on this Kageha runtime (session revision CAS not advertised)."
                conflictText="Session memory changed elsewhere. Your draft is preserved—reload latest before saving."
                emptyText={!mem.session.available ? "No session-scoped working notes yet for the current thread." : undefined}
                onDraft={(v) => patchSlot("session", (p) => ({ ...p, draft: v }))} onSave={(e) => void saveMemorySlot("session", e)}
                onDiscard={() => patchSlot("session", (p) => ({ ...p, draft: p.server, conflict: null }))} onReload={() => reloadSlot("session", "session memory")}
              />
            )}
          </div>
        )}

        {tab === "rules" && (
          <div className="stack" style={{ gap: 16 }}>
            <Card title={<>Standing Rules <span className="pill tabular">{activeGrants.length}</span></>} icon={<Shield size={16} />} right={kagehaReachable && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => openRuleDraft()}><Plus size={13} /> Add Rule</button>} desc="Scoped permissions for recurring external actions within your limits. Only you can activate a rule; revoking takes effect immediately.">
              {ruleDraft && (
                <form className="subcard stack" style={{ marginBottom: 12, borderColor: "var(--accent)" }} onSubmit={activateRule}>
                  <strong style={{ fontSize: 13 }}>{ruleDraft.from_suggestion ? "Review & Activate Suggested Rule" : "New Scoped Standing Rule"}</strong>
                  <div className="grid-2">
                    <FieldList f={ruleDraft} set={setRuleField} specs={[{ k: "action", id: "gr-act", l: "Action", ph: "gmail.send", required: true }, { k: "account", id: "gr-acct", l: "Account", ph: "primary or *" }, { k: "recipient", id: "gr-rec", l: "Recipient Scope", ph: "supplier@example.com", required: true }]} />
                    <div className="field">
                      <label htmlFor="gr-exp">Expires in (days)</label>
                      <input id="gr-exp" type="number" min={1} max={365} step={1} disabled={Boolean(ruleDraft.no_expiration)} required={!ruleDraft.no_expiration} value={ruleDraft.no_expiration ? "" : (ruleDraft.expires_days ?? "")} placeholder={ruleDraft.no_expiration ? "Permanent" : "1–365"} onChange={(e) => setRuleField("expires_days", e.target.value)} />
                      <label className="row" style={{ gap: 6, marginTop: 6, fontSize: 12.5, fontWeight: 400, cursor: "pointer" }}><input id="gr-no-exp" type="checkbox" checked={Boolean(ruleDraft.no_expiration)} onChange={(e) => setRuleField("no_expiration", e.target.checked)} style={{ width: "auto" }} />No expiration (permanent)</label>
                      {ruleExpiry.error && <div className="subtle" role="alert" style={{ marginTop: 4, color: "var(--danger)" }}>{ruleExpiry.error}</div>}
                    </div>
                    <FieldList f={ruleDraft} set={setRuleField} specs={[{ k: "max_per_action", id: "gr-per", l: "Max Per Action (USD, optional)", t: "number", min: 0, step: "0.01", ph: "e.g. 30" }, { k: "max_cumulative", id: "gr-cum", l: "Max Cumulative (USD, optional)", t: "number", min: 0, step: "0.01", ph: "e.g. 150" }]} />
                  </div>
                  <FieldList f={ruleDraft} set={setRuleField} specs={[{ k: "permitted_facts", id: "gr-facts", l: "Permitted Facts (comma-separated, optional)", ph: "available meeting times, order ID" }]} />
                  <div className="row"><button type="submit" className="btn primary sm" disabled={busy !== null || !canSubmitRule}><Check size={13} /> Activate Rule</button><button type="button" className="btn ghost sm" onClick={() => setRuleDraft(null)}>Cancel</button></div>
                </form>
              )}
              {!kagehaReachable ? <Muted t="Connect Kageha runtime to inspect rules." /> : !activeGrants.length ? <Muted t="No active standing rules yet." /> : activeGrants.map((g) => {
                const pct = g.max_cumulative_cents > 0 ? Math.min(100, Math.round(((g.spent_cents || 0) / g.max_cumulative_cents) * 100)) : null;
                return (
                  <div className="list-item" key={g.id}>
                    <div className="between">
                      <div>
                        <div className="row" style={{ gap: 6 }}><strong>{g.action}</strong><span className="subtle">→</span><code>{g.recipient}</code></div>
                        <div className="subtle tabular" style={{ marginTop: 2 }}>{g.account}{g.max_per_action_cents ? ` · Max ${(g.max_per_action_cents / 100).toFixed(2)} ${g.currency || ""}` : ""}{g.expires_at ? ` · Exp ${new Date(g.expires_at * 1000).toLocaleDateString()}` : ""}</div>
                      </div>
                      <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => void revokeGrant(g.id, `rg:${g.id}`)}>Revoke</button>
                    </div>
                    {pct !== null && <div><div className="progress-track"><div className="progress-fill" style={{ width: `${pct}%` }} /></div><div className="subtle tabular" style={{ marginTop: 3 }}>Spent ${((g.spent_cents || 0) / 100).toFixed(2)} of ${(g.max_cumulative_cents / 100).toFixed(2)}</div></div>}
                  </div>
                );
              })}
              {suggestions.length > 0 && (
                <div className="subcard" style={{ marginTop: 12 }}>
                  <div className="row" style={{ gap: 6, marginBottom: 6, fontSize: 12.5, fontWeight: 600 }}><Sparkles size={13} style={{ color: "var(--accent)" }} /> Suggested Rules (Owner Approval Required)</div>
                  {suggestions.map((s, i) => <div className="list-item between" key={i}><div className="subtle">Approved <strong>{s.action}</strong> for <code>{s.recipient}</code> ({s.account}) {s.approvals}×.</div><button type="button" className="btn sm" disabled={busy !== null} onClick={() => openRuleDraft(s)}>Review</button></div>)}
                </div>
              )}
            </Card>

            <Card title="Activity & Receipt Ledger" icon={<Activity size={16} />} desc="Redacted audit trail of approvals, standing grants, and scheduled runs." right={kagehaReachable && !act.unavailable && (
              <div className="row" style={{ gap: 6 }}>
                {act.metrics && <span className="pill tabular">{act.metrics.approvals_24h} approvals · 24h</span>}
                <button type="button" className="btn ghost sm" disabled={act.loading || act.more} onClick={() => void loadActivity(activityKind, null)}><RefreshCw size={12} className={act.loading ? "spin" : ""} /> Refresh</button>
              </div>
            )}>
              {!kagehaReachable ? <Muted t="Connect Kageha runtime to inspect the activity ledger." /> : act.unavailable ? <Muted t="Activity ledger is not available on this Kageha runtime version." /> : (
                <>
                  {act.metrics?.high_friction === true && (
                    <div className="banner" role="status" style={{ marginBottom: 12 }}>
                      <div className="banner-left"><AlertTriangle size={15} /><span>{act.metrics.approvals_24h} approvals in the last 24h — consider creating a bounded standing rule above to reduce friction.</span></div>
                      <button type="button" className="btn sm" onClick={() => openRuleDraft()}><Plus size={12} /> Add Rule</button>
                    </div>
                  )}
                  <div className="activity-filters" role="group" aria-label="Filter activity ledger">
                    {ACTIVITY_FILTERS.map(([k, label]) => <button key={k} type="button" className={`activity-filter-pill ${activityKind === k ? "active" : ""}`} aria-pressed={activityKind === k} onClick={() => setActivityKind(k)}>{label}</button>)}
                  </div>
                  {act.error && <div className="subcard" role="alert" style={{ marginBottom: 10, borderColor: "var(--danger)" }}><span className="subtle" style={{ color: "var(--danger)" }}>{act.error}</span></div>}
                  {act.loading && !act.items.length ? <Muted t="Loading activity ledger…" /> : !act.items.length ? <Muted t="No recorded activity for this filter yet." /> : (
                    <>
                      {act.items.map((item) => {
                        const [kLabel, kTone] = KIND_META[item.kind] || [item.kind || "Event", ""];
                        const revId = item.revocable_grant_id;
                        const itemKey = `${item.kind}:${item.id}`;
                        const detail = item.detail || "";
                        const longDetail = detail.length > 180;
                        const openDetail = Boolean(expandedAct[itemKey]);
                        return (
                          <div className="list-item between" key={itemKey}>
                            <div style={{ minWidth: 0, flex: 1 }}>
                              <div className="row" style={{ gap: 6 }}>
                                <span className={`pill ${kTone}`}>{kLabel}</span><strong style={{ fontSize: 13.5 }}>{item.title}</strong>
                                {item.status && <span className={`pill ${activityStatusTone(item.status)}`}>{item.status}</span>}
                                {item.scope && <span className="pill">{item.scope}</span>}
                              </div>
                              {detail && (
                                <div className="muted" style={{ marginTop: 3, fontSize: 12.5, wordBreak: "break-word" }}>
                                  {longDetail && !openDetail ? `${detail.slice(0, 180).trimEnd()}…` : detail}
                                  {longDetail && <button type="button" className="btn ghost sm" style={{ padding: "0 6px", marginLeft: 4 }} onClick={() => setExpandedAct((p) => ({ ...p, [itemKey]: !openDetail }))}>{openDetail ? "Hide details" : "Show details"}</button>}
                                </div>
                              )}
                              <div className="subtle tabular" style={{ marginTop: 3 }} title={new Date(toMs(item.ts)).toLocaleString()}>{formatRelativeTime(item.ts)}{item.provenance ? ` · ${item.provenance}` : ""}</div>
                            </div>
                            {revId && <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => { if (window.confirm("Revoke this standing rule immediately?")) void revokeGrant(revId, `act_rev:${revId}`); }}>{busy === `act_rev:${revId}` ? "Revoking…" : "Revoke"}</button>}
                          </div>
                        );
                      })}
                      {act.hasMore && (act.cursor != null || act.nextTs != null) && (
                        <div className="load-earlier-wrap" style={{ marginTop: 10 }}>
                          <button type="button" className="btn sm" disabled={act.more} onClick={() => { const next = act.cursor ?? (act.nextTs != null ? { ts: act.nextTs } : null); if (next) void loadActivity(activityKind, next); }}>{act.more ? "Loading more…" : "Load more"}</button>
                        </div>
                      )}
                    </>
                  )}
                </>
              )}
            </Card>

            <Card title="Installed & Learned Skills" icon={<BookOpen size={16} />} right={<span className="pill tabular">{skills.length}</span>} desc="Reusable procedures authored or learned in verified sessions. Disable or roll back anytime.">
              {!kagehaReachable ? <Muted t="Connect Kageha runtime to inspect skills." /> : !skills.length ? <Muted t="No skills installed or saved yet." /> : skills.map((sk: any) => {
                const [name, rev, archived, versions] = [sk.name || sk.id, sk.revision ?? 1, Boolean(sk.archived), skillVersions[sk.name || sk.id] || []];
                return (
                  <div className="list-item" key={name}>
                    <div className="between">
                      <div style={{ minWidth: 0, flex: 1 }}>
                        <div className="row" style={{ gap: 6 }}><strong>{name}</strong><span className={`pill ${archived ? "warn" : "ok"}`}>{archived ? "Disabled" : `Rev ${rev}`}</span></div>
                        {sk.description && <div className="subtle" style={{ marginTop: 2 }}>{sk.description}</div>}
                      </div>
                      <div className="row">
                        <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => loadVersions(name)}><History size={13} /> History</button>
                        <Switch checked={!archived} label={`Toggle skill ${name}`} disabled={busy !== null} onClick={() => mutateSkill(name, archived ? "enable" : "disable", rev)} />
                      </div>
                    </div>
                    {versions.length > 0 && (
                      <div className="subcard" style={{ marginTop: 8 }}>
                        {versions.map((v: any) => (
                          <div className="list-item between" key={v.revision} style={{ padding: "6px 0" }}>
                            <div className="subtle"><strong>Rev {v.revision}</strong>{v.provenance?.trust_origin ? ` · ${v.provenance.trust_origin}` : ""}{v.provenance?.fixture_passed ? " · verified" : ""}</div>
                            {v.revision !== rev && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => mutateSkill(name, "restore_version", rev, v.revision)}><RotateCcw size={12} /> Restore</button>}
                          </div>
                        ))}
                      </div>
                    )}
                  </div>
                );
              })}
            </Card>
          </div>
        )}
      </div>
    </div>
  );
}
