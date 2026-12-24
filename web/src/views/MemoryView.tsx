import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  AlertTriangle, BookOpen, Check, FileText, History, Lock, Plus, RefreshCw,
  RotateCcw, Shield, Sparkles, User, Users, X,
} from "lucide-react";
import { api, ApiError, apiSend, ContinuityMemory, OwnerProfile, useRun } from "../api";
import { Card, FieldList, Switch, TabBar } from "../components/UiKit";

type MemoryTab = "profile" | "active" | "rules";

interface Props {
  profile: OwnerProfile;
  setProfile: (p: OwnerProfile) => void;
  dirtyProfile: React.MutableRefObject<boolean>;
  grants: any[];
  suggestions: any[];
  skills: any[];
  kagehaReachable: boolean;
  activeSessionId?: string | null;
  onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

interface ContactEntry {
  name: string;
  role?: string;
  contact?: string;
  email?: string;
  phone?: string;
  relation?: string;
  notes?: string;
}

function readPreferences(raw: unknown): Array<[string, string]> {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return [];
  return Object.entries(raw as Record<string, unknown>)
    .filter(([k]) => k.trim().length > 0)
    .map(([k, v]) => [k, typeof v === "string" ? v : v == null ? "" : JSON.stringify(v)]);
}

function readContacts(raw: unknown): ContactEntry[] {
  if (Array.isArray(raw)) {
    return raw.map((item) => {
      if (typeof item === "string") return { name: item };
      if (item && typeof item === "object") {
        const o = item as Record<string, unknown>;
        return {
          name: String(o.name || o.label || "Contact"),
          role: o.role ? String(o.role) : o.relation ? String(o.relation) : undefined,
          contact: o.contact ? String(o.contact) : [o.email, o.phone].filter(Boolean).map(String).join(" · ") || undefined,
          email: o.email ? String(o.email) : undefined,
          phone: o.phone ? String(o.phone) : undefined,
          notes: o.notes ? String(o.notes) : undefined,
        };
      }
      return { name: String(item) };
    });
  }
  if (raw && typeof raw === "object") {
    return Object.entries(raw as Record<string, unknown>).map(([name, val]) => ({
      name,
      contact: typeof val === "string" ? val : JSON.stringify(val),
    }));
  }
  return [];
}

function extractGlobalMemState(d: ContinuityMemory | null | undefined): { content: string | undefined; revision: string | null } {
  const content = typeof d?.global_memory === "string" ? d.global_memory : undefined;
  const revision = typeof d?.global_revision === "string" && d.global_revision.length > 0 ? d.global_revision : null;
  return { content, revision };
}

function extractSessionMemState(d: ContinuityMemory | null | undefined): { content: string | undefined; revision: string | null } {
  const content = typeof d?.session_memory === "string" ? d.session_memory : undefined;
  const revision = typeof d?.session_revision === "string" && d.session_revision.length > 0 ? d.session_revision : null;
  return { content, revision };
}

function parseRuleExpiryDays(draft: Record<string, any> | null): { valid: boolean; days: number | null; error: string | null } {
  if (!draft) return { valid: false, days: null, error: null };
  if (draft.no_expiration === true) {
    return { valid: true, days: null, error: null };
  }
  const raw = String(draft.expires_days ?? "").trim();
  if (!raw) {
    return { valid: false, days: null, error: 'Enter 1–365 days or check "No expiration (permanent)".' };
  }
  if (!/^\d+$/.test(raw)) {
    return { valid: false, days: null, error: "Expiration must be a whole number of days (1–365)." };
  }
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < 1 || parsed > 365) {
    return { valid: false, days: null, error: "Expiration must be between 1 and 365 days." };
  }
  return { valid: true, days: parsed, error: null };
}

export function MemoryView({
  profile, setProfile, dirtyProfile, grants, suggestions, skills, kagehaReachable, activeSessionId,
  onUpdated, onNotice, onError,
}: Props) {
  const [tab, setTab] = useState<MemoryTab>("profile");
  const [conflict, setConflict] = useState<{ current_revision: number; current_profile: OwnerProfile } | null>(null);
  const [skillVersions, setSkillVersions] = useState<Record<string, any[]>>({});
  const [ruleDraft, setRuleDraft] = useState<Record<string, any> | null>(null);

  // Global Active Memory (memory.md) CAS state
  const [memDraft, setMemDraft] = useState("");
  const [memServerContent, setMemServerContent] = useState("");
  const [memRevision, setMemRevision] = useState<string | null>(null);
  const [memLoaded, setMemLoaded] = useState(false);
  const [memPayloadValid, setMemPayloadValid] = useState(false);
  const [memUnavailable, setMemUnavailable] = useState(false);
  const [memConflict, setMemConflict] = useState<{ content: string | undefined; revision: string | null } | null>(null);

  // Session Active Memory CAS state
  const [sessDraft, setSessDraft] = useState("");
  const [sessServerContent, setSessServerContent] = useState("");
  const [sessRevision, setSessRevision] = useState<string | null>(null);
  const [sessAvailable, setSessAvailable] = useState(false);
  const [sessConflict, setSessConflict] = useState<{ content: string | undefined; revision: string | null } | null>(null);

  // Inline preference & contact draft inputs
  const [prefKey, setPrefKey] = useState("");
  const [prefVal, setPrefVal] = useState("");
  const [contactName, setContactName] = useState("");
  const [contactRole, setContactRole] = useState("");
  const [contactInfo, setContactInfo] = useState("");

  const { busy, setBusy, run } = useRun(onNotice, onError);

  const memDirty = memDraft !== memServerContent;
  const memReadOnly = memLoaded && !memUnavailable && (!memPayloadValid || memRevision === null);
  const memDirtyRef = useRef(memDirty);
  const memRevisionRef = useRef(memRevision);
  memDirtyRef.current = memDirty;
  memRevisionRef.current = memRevision;

  const sessDirty = sessDraft !== sessServerContent;
  const sessReadOnly = sessAvailable && sessRevision === null;
  const sessDirtyRef = useRef(sessDirty);
  const sessRevisionRef = useRef(sessRevision);
  sessDirtyRef.current = sessDirty;
  sessRevisionRef.current = sessRevision;

  const loadMemory = useCallback(async (forceReplace = false) => {
    if (!kagehaReachable) return;
    try {
      const qs = activeSessionId ? `?session_id=${encodeURIComponent(activeSessionId)}` : "";
      const data = await api<ContinuityMemory>(`/api/desk/kageha/continuity/memory${qs}`);
      const g = extractGlobalMemState(data);
      const s = extractSessionMemState(data);
      setMemUnavailable(false);
      setMemLoaded(true);
      if (g.content === undefined) {
        setMemPayloadValid(false);
      } else {
        setMemPayloadValid(true);
        if (forceReplace || !memDirtyRef.current) {
          setMemDraft(g.content);
          setMemServerContent(g.content);
          setMemRevision(g.revision);
          setMemConflict(null);
        } else if (g.revision && g.revision !== memRevisionRef.current) {
          setMemConflict(g);
        }
      }
      if (s.content !== undefined) {
        setSessAvailable(true);
        if (forceReplace || !sessDirtyRef.current) {
          setSessDraft(s.content);
          setSessServerContent(s.content);
          setSessRevision(s.revision);
          setSessConflict(null);
        } else if (s.revision && s.revision !== sessRevisionRef.current) {
          setSessConflict(s);
        }
      } else {
        setSessAvailable(false);
      }
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 404) {
        setMemUnavailable(true);
        setMemLoaded(true);
      }
    }
  }, [activeSessionId, kagehaReachable]);

  useEffect(() => {
    if (kagehaReachable) void loadMemory(false);
  }, [kagehaReachable, loadMemory]);

  async function saveGlobalMemory(e: React.FormEvent) {
    e.preventDefault();
    if (memReadOnly || memUnavailable || !memPayloadValid || !memRevision) return;
    setBusy("mem_save");
    setMemConflict(null);
    try {
      const res = await apiSend<ContinuityMemory & { ok?: boolean }>("/api/desk/kageha/continuity/memory", "PUT", {
        scope: "global",
        content: memDraft,
        expected_revision: memRevision,
      });
      const next = extractGlobalMemState(res);
      if (next.content !== undefined && next.revision !== null) {
        setMemServerContent(next.content);
        setMemDraft(next.content);
        setMemRevision(next.revision);
      } else {
        await loadMemory(true);
      }
      onNotice("Global active memory saved.");
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409) {
        const cur = extractGlobalMemState(err.data?.current);
        setMemConflict(cur);
        onError("Global memory was updated elsewhere. Your draft is preserved.");
      } else {
        onError(err.message || "Failed to save active memory");
      }
    } finally {
      setBusy(null);
    }
  }

  async function saveSessionMemory(e: React.FormEvent) {
    e.preventDefault();
    if (sessReadOnly || !sessAvailable || !sessRevision) return;
    setBusy("sess_save");
    setSessConflict(null);
    try {
      const res = await apiSend<ContinuityMemory & { ok?: boolean }>("/api/desk/kageha/continuity/memory", "PUT", {
        scope: "session",
        ...(activeSessionId ? { session_id: activeSessionId } : {}),
        content: sessDraft,
        expected_revision: sessRevision,
      });
      const next = extractSessionMemState(res);
      if (next.content !== undefined && next.revision !== null) {
        setSessServerContent(next.content);
        setSessDraft(next.content);
        setSessRevision(next.revision);
      } else {
        await loadMemory(true);
      }
      onNotice("Session memory saved.");
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409) {
        const cur = extractSessionMemState(err.data?.current);
        setSessConflict(cur);
        onError("Session memory was updated elsewhere. Your draft is preserved.");
      } else {
        onError(err.message || "Failed to save session memory");
      }
    } finally {
      setBusy(null);
    }
  }

  async function consolidateMemory() {
    setBusy("mem_consolidate");
    try {
      const res = await apiSend<any>("/api/desk/kageha/continuity/consolidate", "POST", {});
      if (res?.busy === true) {
        onNotice("Consolidation is already running — try again shortly.");
      } else if (Array.isArray(res?.consolidated)) {
        const entries: any[] = res.consolidated;
        const errors = entries.filter((x) => x?.error || x?.status === "error");
        const conflicts = entries.filter((x) => x?.skipped_conflict || x?.status === "skipped_conflict");
        const updated = entries.filter(
          (x) => !x?.error && x?.status !== "error" && !x?.skipped_conflict && x?.status !== "skipped_conflict" && x?.status !== "skipped" && x?.status !== "unchanged" && x?.updated !== false,
        );
        if (errors.length > 0) {
          onError(`Consolidation failed for ${errors.length} scope(s): ${errors[0]?.error || "error"}`);
        } else if (updated.length > 0 && conflicts.length > 0) {
          onNotice(`Consolidated ${updated.length} scope(s); ${conflicts.length} skipped due to concurrent edit.`);
        } else if (updated.length > 0) {
          onNotice("Active memory consolidated.");
        } else if (conflicts.length > 0) {
          onNotice("Consolidation skipped due to a concurrent memory edit.");
        } else {
          onNotice("Nothing new to consolidate.");
        }
      } else if (res?.skipped_conflict) {
        onNotice("Consolidation skipped due to a concurrent memory edit.");
      } else if (res?.error) {
        onError(String(res.error));
      } else if (res?.updated === false || res?.consolidated === 0) {
        onNotice("Nothing new to consolidate.");
      } else {
        onNotice("Memory consolidation finished.");
      }
      await loadMemory(false);
    } catch (err: any) {
      onError(err.message || "Consolidation failed");
    } finally {
      setBusy(null);
    }
  }

  const openRuleDraft = (s?: any) => setRuleDraft({
    action: s?.action || "gmail.send", account: s?.account || "primary", recipient: s?.recipient || "",
    max_per_action: s?.max_per_action_cents ? String(s.max_per_action_cents / 100) : "",
    max_cumulative: s?.max_cumulative_cents ? String(s.max_cumulative_cents / 100) : "",
    currency: s?.currency || "USD", expires_days: "30", no_expiration: false,
    permitted_facts: Array.isArray(s?.permitted_facts) ? s.permitted_facts.join(", ") : "", from_suggestion: Boolean(s),
  });

  const ruleExpiry = parseRuleExpiryDays(ruleDraft);
  const canSubmitRule = Boolean(
    ruleDraft
    && ruleDraft.action?.trim()
    && ruleDraft.recipient?.trim()
    && ruleExpiry.valid,
  );

  async function activateRule(e: React.FormEvent) {
    e.preventDefault();
    if (!ruleDraft?.action?.trim() || !ruleDraft?.recipient?.trim()) return;
    const expiry = parseRuleExpiryDays(ruleDraft);
    if (!expiry.valid) {
      onError(expiry.error || 'Enter 1–365 days or check "No expiration (permanent)".');
      return;
    }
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
      await onUpdated();
    }, "Standing rule activated.");
  }

  const updateField = (k: string, v: any) => { dirtyProfile.current = true; setProfile({ ...profile, [k]: v }); };

  const prefs = readPreferences(profile.preferences);
  const contacts = readContacts(profile.contacts);

  const addPreference = () => {
    const k = prefKey.trim();
    const v = prefVal.trim();
    if (!k || !v) return;
    const next: Record<string, string> = Object.fromEntries(prefs);
    next[k] = v;
    updateField("preferences", next);
    setPrefKey("");
    setPrefVal("");
  };

  const removePreference = (keyToRemove: string) => {
    const next: Record<string, string> = Object.fromEntries(prefs.filter(([k]) => k !== keyToRemove));
    updateField("preferences", next);
  };

  const addContact = () => {
    const name = contactName.trim();
    if (!name) return;
    const entry: ContactEntry = {
      name,
      ...(contactRole.trim() ? { role: contactRole.trim() } : {}),
      ...(contactInfo.trim() ? { contact: contactInfo.trim() } : {}),
    };
    updateField("contacts", [...contacts, entry]);
    setContactName("");
    setContactRole("");
    setContactInfo("");
  };

  const removeContact = (idx: number) => {
    updateField("contacts", contacts.filter((_, i) => i !== idx));
  };

  async function saveProfile(e: React.FormEvent) {
    e.preventDefault();
    setBusy("profile");
    setConflict(null);
    try {
      const res = await apiSend<any>("/api/desk/profile", "PUT", { ...profile, expected_revision: profile.revision ?? 0 });
      dirtyProfile.current = false;
      if (res?.profile) setProfile(res.profile);
      onNotice("Remembered facts saved.");
      await onUpdated();
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409 && err.data?.conflict) {
        setConflict({ current_revision: err.data.current_revision, current_profile: err.data.current_profile || {} });
      }
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  const loadVersions = (name: string) => run(`v:${name}`, async () => {
    const res = await apiSend<{ versions: any[] }>("/api/desk/kageha/extensions/skills", "POST", { action: "versions", name });
    setSkillVersions((p) => ({ ...p, [name]: res.versions || [] }));
  });

  const mutateSkill = (name: string, action: "disable" | "enable" | "restore_version", expected_revision: number, target_revision?: number) =>
    run(`sk:${name}:${action}`, async () => {
      await apiSend("/api/desk/kageha/extensions/skills", "POST", {
        action, name, expected_revision,
        ...(target_revision !== undefined ? { target_revision } : {}),
      });
      await onUpdated();
      await loadVersions(name);
    }, action === "restore_version" ? `Restored "${name}" to Rev ${target_revision}.` : `Skill "${name}" ${action}d.`);

  const activeGrants = grants.filter((g) => g.status === "active");

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Memory &amp; Boundaries</h1>
            <p className="view-subtitle">What Yori remembers about you, active working memory, standing rules, and installed skills.</p>
          </div>
          <span className="pill tabular">Profile Rev {profile.revision ?? 0}</span>
        </div>

        <TabBar
          label="Memory sections"
          active={tab}
          onChange={setTab}
          items={[
            { id: "profile", label: "Profile & Preferences", icon: <User size={14} /> },
            {
              id: "active",
              label: "Active Memory",
              icon: <FileText size={14} />,
              extra: (memDirty || sessDirty) && <span className="pill warn" style={{ padding: "1px 6px" }}>Unsaved</span>,
            },
            {
              id: "rules",
              label: "Rules & Skills",
              icon: <Shield size={14} />,
              extra: (activeGrants.length + suggestions.length) > 0 && (
                <span className="pill tabular" style={{ padding: "1px 6px" }}>{activeGrants.length}</span>
              ),
            },
          ]}
        />

        {tab === "profile" && (
          <Card
            title="Profile & Preferences"
            icon={<User size={16} />}
            right={<span className="pill accent"><Lock size={11} /> Disclosure-protected</span>}
            desc="Durable preferences, contacts, and private context—guarded from leaking in external messages, emails, or calls. Never store API keys here."
          >
            {conflict && (
              <div className="banner" role="alert" style={{ marginBottom: 14 }}>
                <div className="banner-left">
                  <AlertTriangle size={16} />
                  <span>Newer version found (Rev {conflict.current_revision}). Load latest before saving.</span>
                </div>
                <button
                  type="button"
                  className="btn primary sm"
                  onClick={() => {
                    dirtyProfile.current = false;
                    setProfile({ ...conflict.current_profile, revision: conflict.current_revision });
                    setConflict(null);
                    onNotice("Loaded latest facts.");
                  }}
                >
                  Load Latest
                </button>
              </div>
            )}
            <form className="stack" onSubmit={saveProfile}>
              <div className="grid-2">
                <FieldList f={profile as Record<string, any>} set={updateField} specs={[
                  { k: "name", id: "p-name", l: "Your Name", ph: "How Yori should address you" },
                  { k: "timezone", id: "p-tz", l: "Home Timezone", ph: "America/Toronto" },
                ]} />
              </div>
              <FieldList f={profile as Record<string, any>} set={updateField} specs={[
                { k: "communication", id: "p-comm", l: "Communication Style", ph: "Concise, direct, zero filler" },
              ]} />

              <div className="field">
                <label>Preferences</label>
                {prefs.length > 0 && (
                  <div className="row" style={{ gap: 6, marginBottom: 8 }}>
                    {prefs.map(([k, v]) => (
                      <span className="pref-chip" key={k}>
                        <span className="pref-chip-k">{k}:</span>
                        <span>{v}</span>
                        <button type="button" aria-label={`Remove preference ${k}`} onClick={() => removePreference(k)}><X size={11} /></button>
                      </span>
                    ))}
                  </div>
                )}
                <div className="row" style={{ gap: 6 }}>
                  <input style={{ flex: 1, minWidth: 100 }} aria-label="Preference key" placeholder="Key (e.g. airline)" value={prefKey} onChange={(e) => setPrefKey(e.target.value)} />
                  <input style={{ flex: 1.4, minWidth: 120 }} aria-label="Preference value" placeholder="Value (e.g. window seat)" value={prefVal} onChange={(e) => setPrefVal(e.target.value)} onKeyDown={(e) => { if (e.key === "Enter") { e.preventDefault(); addPreference(); } }} />
                  <button type="button" className="btn sm" disabled={!prefKey.trim() || !prefVal.trim()} onClick={addPreference}><Plus size={12} /> Add</button>
                </div>
              </div>

              <div className="field">
                <label><span className="row" style={{ gap: 5 }}><Users size={12} /> Key Contacts</span><span className="subtle tabular">{contacts.length}</span></label>
                {contacts.length > 0 && (
                  <div className="subcard" style={{ marginTop: 0, marginBottom: 8, padding: "8px 10px" }}>
                    {contacts.map((c, idx) => (
                      <div className="list-item between" key={`${c.name}-${idx}`} style={{ padding: "6px 0" }}>
                        <div style={{ minWidth: 0 }}>
                          <strong style={{ fontSize: 13 }}>{c.name}</strong>
                          {c.role && <span className="subtle"> · {c.role}</span>}
                          {(c.contact || c.notes) && <div className="subtle" style={{ marginTop: 1 }}>{[c.contact, c.notes].filter(Boolean).join(" · ")}</div>}
                        </div>
                        <button type="button" className="btn ghost icon-only" style={{ width: 24, height: 24, padding: 3 }} aria-label={`Remove contact ${c.name}`} onClick={() => removeContact(idx)}><X size={12} /></button>
                      </div>
                    ))}
                  </div>
                )}
                <div className="row" style={{ gap: 6 }}>
                  <input style={{ flex: 1, minWidth: 96 }} aria-label="Contact name" placeholder="Name" value={contactName} onChange={(e) => setContactName(e.target.value)} />
                  <input style={{ flex: 0.9, minWidth: 90 }} aria-label="Contact role" placeholder="Role (optional)" value={contactRole} onChange={(e) => setContactRole(e.target.value)} />
                  <input style={{ flex: 1.2, minWidth: 110 }} aria-label="Contact details" placeholder="Email / phone" value={contactInfo} onChange={(e) => setContactInfo(e.target.value)} onKeyDown={(e) => { if (e.key === "Enter") { e.preventDefault(); addContact(); } }} />
                  <button type="button" className="btn sm" disabled={!contactName.trim()} onClick={addContact}><Plus size={12} /> Add</button>
                </div>
              </div>

              <div className="field">
                <label htmlFor="p-notes">
                  <span>Private Notes</span>
                  <span className="pill"><Lock size={10} /> Never auto-disclosed</span>
                </label>
                <textarea
                  id="p-notes"
                  value={profile.notes || ""}
                  placeholder="Travel preferences, VIP context, personal notes…"
                  onChange={(e) => updateField("notes", e.target.value)}
                />
              </div>

              <div className="row">
                <button className="btn primary" type="submit" disabled={busy !== null}>{busy === "profile" ? "Saving…" : "Save Facts"}</button>
                <button
                  type="button"
                  className="btn ghost"
                  disabled={busy !== null}
                  onClick={() => {
                    if (window.confirm("Clear all remembered owner facts?")) {
                      void run("clr", async () => {
                        await apiSend("/api/desk/profile", "DELETE");
                        dirtyProfile.current = false;
                        setProfile({});
                        setConflict(null);
                      }, "Owner memory cleared.");
                    }
                  }}
                >
                  Clear All
                </button>
              </div>
            </form>
          </Card>
        )}

        {tab === "active" && (
          <div className="stack" style={{ gap: 16 }}>
            <Card
              title={<>Global Active Memory <code style={{ fontSize: 12, fontWeight: 500 }}>memory.md</code></>}
              icon={<FileText size={16} />}
              right={
                kagehaReachable && !memUnavailable && (
                  <div className="row" style={{ gap: 6 }}>
                    {memReadOnly && <span className="pill">Read-only</span>}
                    {memRevision && <span className="pill tabular" title={memRevision}>Rev {memRevision.slice(0, 7)}</span>}
                    <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void consolidateMemory()}>
                      <Sparkles size={12} /> {busy === "mem_consolidate" ? "Consolidating…" : "Consolidate"}
                    </button>
                  </div>
                )
              }
              desc="Consolidated working notes maintained by Kageha across sessions. Optimistic revision checks prevent overwriting concurrent updates."
            >
              {!kagehaReachable ? (
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime to view and edit active memory.</p>
              ) : memUnavailable ? (
                <p className="muted" style={{ margin: 0 }}>Active memory endpoint is not available on this Kageha runtime version.</p>
              ) : (
                <form className="stack" onSubmit={saveGlobalMemory}>
                  {memConflict && (
                    <div className="banner" role="alert">
                      <div className="banner-left">
                        <AlertTriangle size={15} />
                        <span>Active memory changed elsewhere. Your draft is preserved—reload latest before saving.</span>
                      </div>
                      <button
                        type="button"
                        className="btn primary sm"
                        onClick={() => {
                          if (memConflict.content !== undefined && memConflict.revision !== null) {
                            setMemDraft(memConflict.content);
                            setMemServerContent(memConflict.content);
                            setMemRevision(memConflict.revision);
                            setMemPayloadValid(true);
                            setMemConflict(null);
                            onNotice("Reloaded latest active memory.");
                          } else {
                            void loadMemory(true);
                          }
                        }}
                      >
                        <RefreshCw size={12} /> Reload Latest
                      </button>
                    </div>
                  )}
                  <textarea
                    aria-label="Global active memory markdown"
                    className="mono"
                    style={{ minHeight: 220, fontSize: 12.5 }}
                    value={memDraft}
                    readOnly={memReadOnly}
                    placeholder={memLoaded ? "No active memory notes yet." : "Loading active memory…"}
                    onChange={(e) => setMemDraft(e.target.value)}
                  />
                  {memReadOnly ? (
                    <div className="subtle">
                      {!memPayloadValid
                        ? "Editing disabled: Kageha did not return a valid global_memory field."
                        : "Read-only on this Kageha runtime (revision CAS not advertised)."}
                    </div>
                  ) : (
                    <div className="between">
                      <span className="subtle">{memDirty ? "Unsaved changes" : "In sync with Kageha"}</span>
                      <div className="row">
                        {memDirty && (
                          <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => { setMemDraft(memServerContent); setMemConflict(null); }}>
                            Discard
                          </button>
                        )}
                        <button type="submit" className="btn primary sm" disabled={busy !== null || !memDirty || Boolean(memConflict)}>
                          {busy === "mem_save" ? "Saving…" : "Save Memory"}
                        </button>
                      </div>
                    </div>
                  )}
                </form>
              )}
            </Card>

            {kagehaReachable && !memUnavailable && (
              <Card
                title={<>Session Working Memory <code style={{ fontSize: 12, fontWeight: 500 }}>session</code></>}
                icon={<FileText size={16} />}
                right={
                  sessAvailable && (
                    <div className="row" style={{ gap: 6 }}>
                      {sessReadOnly && <span className="pill">Read-only</span>}
                      {sessRevision && <span className="pill tabular" title={sessRevision}>Rev {sessRevision.slice(0, 7)}</span>}
                    </div>
                  )
                }
                desc="Thread-scoped working notes for your active conversation session."
              >
                {!sessAvailable ? (
                  <p className="muted" style={{ margin: 0 }}>No session-scoped working notes yet for the current thread.</p>
                ) : (
                  <form className="stack" onSubmit={saveSessionMemory}>
                    {sessConflict && (
                      <div className="banner" role="alert">
                        <div className="banner-left">
                          <AlertTriangle size={15} />
                          <span>Session memory changed elsewhere. Your draft is preserved—reload latest before saving.</span>
                        </div>
                        <button
                          type="button"
                          className="btn primary sm"
                          onClick={() => {
                            if (sessConflict.content !== undefined && sessConflict.revision !== null) {
                              setSessDraft(sessConflict.content);
                              setSessServerContent(sessConflict.content);
                              setSessRevision(sessConflict.revision);
                              setSessConflict(null);
                              onNotice("Reloaded latest session memory.");
                            } else {
                              void loadMemory(true);
                            }
                          }}
                        >
                          <RefreshCw size={12} /> Reload Latest
                        </button>
                      </div>
                    )}
                    <textarea
                      aria-label="Session active memory markdown"
                      className="mono"
                      style={{ minHeight: 150, fontSize: 12.5 }}
                      value={sessDraft}
                      readOnly={sessReadOnly}
                      placeholder="No session notes yet."
                      onChange={(e) => setSessDraft(e.target.value)}
                    />
                    {sessReadOnly ? (
                      <div className="subtle">Read-only on this Kageha runtime (session revision CAS not advertised).</div>
                    ) : (
                      <div className="between">
                        <span className="subtle">{sessDirty ? "Unsaved changes" : "In sync with Kageha"}</span>
                        <div className="row">
                          {sessDirty && (
                            <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => { setSessDraft(sessServerContent); setSessConflict(null); }}>
                              Discard
                            </button>
                          )}
                          <button type="submit" className="btn primary sm" disabled={busy !== null || !sessDirty || Boolean(sessConflict)}>
                            {busy === "sess_save" ? "Saving…" : "Save Session Memory"}
                          </button>
                        </div>
                      </div>
                    )}
                  </form>
                )}
              </Card>
            )}
          </div>
        )}

        {tab === "rules" && (
          <div className="stack" style={{ gap: 16 }}>
            <Card
              title={<>Standing Rules <span className="pill tabular">{activeGrants.length}</span></>}
              icon={<Shield size={16} />}
              right={kagehaReachable && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => openRuleDraft()}><Plus size={13} /> Add Rule</button>}
              desc="Scoped permissions for recurring external actions within your limits. Only you can activate a rule; revoking takes effect immediately."
            >
              {ruleDraft && (
                <form className="subcard stack" style={{ marginBottom: 12, borderColor: "var(--accent)" }} onSubmit={activateRule}>
                  <strong style={{ fontSize: 13 }}>{ruleDraft.from_suggestion ? "Review & Activate Suggested Rule" : "New Scoped Standing Rule"}</strong>
                  <div className="grid-2">
                    <FieldList f={ruleDraft} set={(k, v) => setRuleDraft((p) => (p ? { ...p, [k]: v } : p))} specs={[
                      { k: "action", id: "gr-act", l: "Action", ph: "gmail.send", required: true },
                      { k: "account", id: "gr-acct", l: "Account", ph: "primary or *" },
                      { k: "recipient", id: "gr-rec", l: "Recipient Scope", ph: "supplier@example.com", required: true },
                    ]} />
                    <div className="field">
                      <label htmlFor="gr-exp">Expires in (days)</label>
                      <input
                        id="gr-exp"
                        type="number"
                        min={1}
                        max={365}
                        step={1}
                        disabled={Boolean(ruleDraft.no_expiration)}
                        required={!ruleDraft.no_expiration}
                        value={ruleDraft.no_expiration ? "" : (ruleDraft.expires_days ?? "")}
                        placeholder={ruleDraft.no_expiration ? "Permanent" : "1–365"}
                        onChange={(e) => setRuleDraft((p) => (p ? { ...p, expires_days: e.target.value } : p))}
                      />
                      <label className="row" style={{ gap: 6, marginTop: 6, fontSize: 12.5, fontWeight: 400, cursor: "pointer" }}>
                        <input
                          id="gr-no-exp"
                          type="checkbox"
                          checked={Boolean(ruleDraft.no_expiration)}
                          onChange={(e) => setRuleDraft((p) => (p ? { ...p, no_expiration: e.target.checked } : p))}
                          style={{ width: "auto" }}
                        />
                        No expiration (permanent)
                      </label>
                      {ruleExpiry.error && (
                        <div className="subtle" role="alert" style={{ marginTop: 4, color: "var(--danger)" }}>
                          {ruleExpiry.error}
                        </div>
                      )}
                    </div>
                    <FieldList f={ruleDraft} set={(k, v) => setRuleDraft((p) => (p ? { ...p, [k]: v } : p))} specs={[
                      { k: "max_per_action", id: "gr-per", l: "Max Per Action (USD, optional)", t: "number", min: 0, step: "0.01", ph: "e.g. 30" },
                      { k: "max_cumulative", id: "gr-cum", l: "Max Cumulative (USD, optional)", t: "number", min: 0, step: "0.01", ph: "e.g. 150" },
                    ]} />
                  </div>
                  <FieldList f={ruleDraft} set={(k, v) => setRuleDraft((p) => (p ? { ...p, [k]: v } : p))} specs={[
                    { k: "permitted_facts", id: "gr-facts", l: "Permitted Facts (comma-separated, optional)", ph: "available meeting times, order ID" },
                  ]} />
                  <div className="row">
                    <button type="submit" className="btn primary sm" disabled={busy !== null || !canSubmitRule}><Check size={13} /> Activate Rule</button>
                    <button type="button" className="btn ghost sm" onClick={() => setRuleDraft(null)}>Cancel</button>
                  </div>
                </form>
              )}
              {!kagehaReachable ? (
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime to inspect rules.</p>
              ) : !activeGrants.length ? (
                <p className="muted" style={{ margin: 0 }}>No active standing rules yet.</p>
              ) : (
                activeGrants.map((g) => {
                  const pct = g.max_cumulative_cents > 0 ? Math.min(100, Math.round(((g.spent_cents || 0) / g.max_cumulative_cents) * 100)) : null;
                  return (
                    <div className="list-item" key={g.id}>
                      <div className="between">
                        <div>
                          <div className="row" style={{ gap: 6 }}>
                            <strong>{g.action}</strong>
                            <span className="subtle">→</span>
                            <code>{g.recipient}</code>
                          </div>
                          <div className="subtle tabular" style={{ marginTop: 2 }}>
                            {g.account}
                            {g.max_per_action_cents ? ` · Max ${(g.max_per_action_cents / 100).toFixed(2)} ${g.currency || ""}` : ""}
                            {g.expires_at ? ` · Exp ${new Date(g.expires_at * 1000).toLocaleDateString()}` : ""}
                          </div>
                        </div>
                        <button
                          type="button"
                          className="btn danger sm"
                          disabled={busy !== null}
                          onClick={() => run(`rg:${g.id}`, async () => {
                            await apiSend(`/api/desk/kageha/grants/${encodeURIComponent(g.id)}/revoke`, "POST");
                            await onUpdated();
                          }, "Standing rule revoked.")}
                        >
                          Revoke
                        </button>
                      </div>
                      {pct !== null && (
                        <div>
                          <div className="progress-track"><div className="progress-fill" style={{ width: `${pct}%` }} /></div>
                          <div className="subtle tabular" style={{ marginTop: 3 }}>
                            Spent ${((g.spent_cents || 0) / 100).toFixed(2)} of ${(g.max_cumulative_cents / 100).toFixed(2)}
                          </div>
                        </div>
                      )}
                    </div>
                  );
                })
              )}
              {suggestions.length > 0 && (
                <div className="subcard" style={{ marginTop: 12 }}>
                  <div className="row" style={{ gap: 6, marginBottom: 6, fontSize: 12.5, fontWeight: 600 }}>
                    <Sparkles size={13} style={{ color: "var(--accent)" }} /> Suggested Rules (Owner Approval Required)
                  </div>
                  {suggestions.map((s, i) => (
                    <div className="list-item between" key={i}>
                      <div className="subtle">Approved <strong>{s.action}</strong> for <code>{s.recipient}</code> ({s.account}) {s.approvals}×.</div>
                      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => openRuleDraft(s)}>Review</button>
                    </div>
                  ))}
                </div>
              )}
            </Card>

            <Card
              title="Installed & Learned Skills"
              icon={<BookOpen size={16} />}
              right={<span className="pill tabular">{skills.length}</span>}
              desc="Reusable procedures authored or learned in verified sessions. Disable or roll back anytime."
            >
              {!kagehaReachable ? (
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime to inspect skills.</p>
              ) : !skills.length ? (
                <p className="muted" style={{ margin: 0 }}>No skills installed or saved yet.</p>
              ) : (
                skills.map((sk: any) => {
                  const [name, rev, archived] = [sk.name || sk.id, sk.revision ?? 1, Boolean(sk.archived)];
                  const versions = skillVersions[name] || [];
                  return (
                    <div className="list-item" key={name}>
                      <div className="between">
                        <div style={{ minWidth: 0, flex: 1 }}>
                          <div className="row" style={{ gap: 6 }}>
                            <strong>{name}</strong>
                            <span className={`pill ${archived ? "warn" : "ok"}`}>{archived ? "Disabled" : `Rev ${rev}`}</span>
                          </div>
                          {sk.description && <div className="subtle" style={{ marginTop: 2 }}>{sk.description}</div>}
                        </div>
                        <div className="row">
                          <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => loadVersions(name)}>
                            <History size={13} /> History
                          </button>
                          <Switch checked={!archived} label={`Toggle skill ${name}`} disabled={busy !== null} onClick={() => mutateSkill(name, archived ? "enable" : "disable", rev)} />
                        </div>
                      </div>
                      {versions.length > 0 && (
                        <div className="subcard" style={{ marginTop: 8 }}>
                          {versions.map((v: any) => (
                            <div className="list-item between" key={v.revision} style={{ padding: "6px 0" }}>
                              <div className="subtle">
                                <strong>Rev {v.revision}</strong>
                                {v.provenance?.trust_origin ? ` · ${v.provenance.trust_origin}` : ""}
                                {v.provenance?.fixture_passed ? " · verified" : ""}
                              </div>
                              {v.revision !== rev && (
                                <button type="button" className="btn sm" disabled={busy !== null} onClick={() => mutateSkill(name, "restore_version", rev, v.revision)}>
                                  <RotateCcw size={12} /> Restore
                                </button>
                              )}
                            </div>
                          ))}
                        </div>
                      )}
                    </div>
                  );
                })
              )}
            </Card>
          </div>
        )}
      </div>
    </div>
  );
}
