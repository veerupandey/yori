import React, { useState } from "react";
import { AlertTriangle, BookOpen, Check, History, Lock, Plus, RotateCcw, Shield, Sparkles, User } from "lucide-react";
import { api, ApiError, apiSend, OwnerProfile, useRun } from "../api";

interface Props {
  profile: OwnerProfile;
  setProfile: (p: OwnerProfile) => void;
  dirtyProfile: React.MutableRefObject<boolean>;
  grants: any[];
  suggestions: any[];
  skills: any[];
  kagehaReachable: boolean;
  onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

export function MemoryView({
  profile, setProfile, dirtyProfile, grants, suggestions, skills,
  kagehaReachable, onUpdated, onNotice, onError,
}: Props) {
  const [conflict, setConflict] = useState<{ current_revision: number; current_profile: OwnerProfile } | null>(null);
  const [skillVersions, setSkillVersions] = useState<Record<string, any[]>>({});
  const [ruleDraft, setRuleDraft] = useState<Record<string, any> | null>(null);
  const { busy, setBusy, run } = useRun(onNotice, onError);

  const openRuleDraft = (s?: any) => setRuleDraft({
    action: s?.action || "gmail.send", account: s?.account || "primary", recipient: s?.recipient || "",
    max_per_action: s?.max_per_action_cents ? String(s.max_per_action_cents / 100) : "",
    max_cumulative: s?.max_cumulative_cents ? String(s.max_cumulative_cents / 100) : "",
    currency: s?.currency || "USD", expires_days: "30",
    permitted_facts: Array.isArray(s?.permitted_facts) ? s.permitted_facts.join(", ") : "", from_suggestion: Boolean(s),
  });

  async function activateRule(e: React.FormEvent) {
    e.preventDefault();
    if (!ruleDraft?.action?.trim() || !ruleDraft?.recipient?.trim()) return;
    await run("grant:add", async () => {
      const toCents = (v: string) => (v.trim() !== "" && !Number.isNaN(Number(v)) ? Math.round(Number(v) * 100) : undefined);
      const [per, cum, days] = [toCents(ruleDraft.max_per_action), toCents(ruleDraft.max_cumulative), Number(ruleDraft.expires_days)];
      const facts = String(ruleDraft.permitted_facts).split(",").map((s) => s.trim()).filter(Boolean);
      await apiSend("/api/desk/kageha/grants", "POST", {
        action: ruleDraft.action.trim(), account: ruleDraft.account.trim() || "*", recipient: ruleDraft.recipient.trim(), owner_confirmed: true,
        ...(per !== undefined ? { max_per_action_cents: per, currency: ruleDraft.currency || "USD" } : {}),
        ...(cum !== undefined ? { max_cumulative_cents: cum, currency: ruleDraft.currency || "USD" } : {}),
        ...(days > 0 ? { expires_at: Math.floor(Date.now() / 1000) + Math.round(days * 86400) } : {}),
        ...(facts.length ? { permitted_facts: facts } : {}),
      });
      setRuleDraft(null);
      await onUpdated();
    }, "Standing rule activated.");
  }

  const updateField = <K extends keyof OwnerProfile>(k: K, v: OwnerProfile[K]) => {
    dirtyProfile.current = true;
    setProfile({ ...profile, [k]: v });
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

  const loadVersions = (name: string) =>
    run(`v:${name}`, async () => {
      const res = await apiSend<{ versions: any[] }>("/api/desk/kageha/extensions/skills", "POST", { action: "versions", name });
      setSkillVersions((p) => ({ ...p, [name]: res.versions || [] }));
    });

  const mutateSkill = (name: string, action: "disable" | "enable" | "restore_version", expected_revision: number, target_revision?: number) =>
    run(`sk:${name}:${action}`, async () => {
      await apiSend("/api/desk/kageha/extensions/skills", "POST", { action, name, expected_revision, ...(target_revision !== undefined ? { target_revision } : {}) });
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
            <p className="view-subtitle">What Yori remembers about you, scoped standing rules, and private learned skills.</p>
          </div>
          <span className="pill tabular">Profile Rev {profile.revision ?? 0}</span>
        </div>

        <div className="grid-2" style={{ alignItems: "start" }}>
          <div className="card">
            <div className="card-header">
              <h2 className="card-title"><User size={16} style={{ color: "var(--accent)" }} /> About You</h2>
              <span className="pill accent"><Lock size={11} /> Disclosure-protected</span>
            </div>
            <p className="card-desc">Durable preferences and private context—guarded from leaking in external messages, emails, or calls. Never store API keys here.</p>
            {conflict && (
              <div className="banner" role="alert" style={{ marginBottom: 14 }}>
                <div className="banner-left"><AlertTriangle size={16} /><span>Newer version found (Rev {conflict.current_revision}). Load latest before saving.</span></div>
                <button type="button" className="btn primary sm" onClick={() => { dirtyProfile.current = false; setProfile({ ...conflict.current_profile, revision: conflict.current_revision }); setConflict(null); onNotice("Loaded latest facts."); }}>Load Latest</button>
              </div>
            )}
            <form onSubmit={saveProfile}>
              <div className="field"><label htmlFor="p-name">Your Name</label><input id="p-name" value={profile.name || ""} onChange={(e) => updateField("name", e.target.value)} placeholder="How Yori should address you" /></div>
              <div className="field"><label htmlFor="p-tz">Home Timezone</label><input id="p-tz" value={profile.timezone || ""} onChange={(e) => updateField("timezone", e.target.value)} placeholder="America/Toronto" /></div>
              <div className="field"><label htmlFor="p-comm">Communication Style</label><input id="p-comm" value={profile.communication || ""} onChange={(e) => updateField("communication", e.target.value)} placeholder="Concise, direct, zero filler" /></div>
              <div className="field">
                <label htmlFor="p-notes"><span>Durable Preferences &amp; Private Context</span><span className="subtle">Private by default</span></label>
                <textarea id="p-notes" style={{ minHeight: 112 }} value={profile.notes || ""} onChange={(e) => updateField("notes", e.target.value)} placeholder="Travel preferences, VIP contacts, personal notes…" />
              </div>
              <div className="row">
                <button className="btn primary" type="submit" disabled={busy !== null}>{busy === "profile" ? "Saving…" : "Save Facts"}</button>
                <button type="button" className="btn ghost" disabled={busy !== null} onClick={() => { if (window.confirm("Clear all remembered owner facts?")) void run("clr", async () => { await apiSend("/api/desk/profile", "DELETE"); dirtyProfile.current = false; setProfile({}); setConflict(null); }, "Owner memory cleared."); }}>Clear All</button>
              </div>
            </form>
          </div>

          <div className="stack" style={{ gap: 16 }}>
            <div className="card">
              <div className="card-header">
                <div className="row" style={{ gap: 8 }}>
                  <h2 className="card-title"><Shield size={16} style={{ color: "var(--accent)" }} /> Standing Rules</h2>
                  <span className="pill tabular">{activeGrants.length}</span>
                </div>
                {kagehaReachable && (
                  <button type="button" className="btn sm" disabled={busy !== null} onClick={() => openRuleDraft()}><Plus size={13} /> Add Rule</button>
                )}
              </div>
              <p className="card-desc">Scoped permissions for recurring external actions within your limits. Only you can activate a rule; revoking takes effect immediately.</p>
              {ruleDraft && (
                <form className="subcard stack" style={{ marginBottom: 12, borderColor: "var(--accent)" }} onSubmit={activateRule}>
                  <strong style={{ fontSize: 13 }}>{ruleDraft.from_suggestion ? "Review & Activate Suggested Rule" : "New Scoped Standing Rule"}</strong>
                  <div className="grid-2">
                    <div className="field"><label htmlFor="gr-act">Action</label><input id="gr-act" value={ruleDraft.action} onChange={(e) => setRuleDraft({ ...ruleDraft, action: e.target.value })} placeholder="gmail.send" required /></div>
                    <div className="field"><label htmlFor="gr-acct">Account</label><input id="gr-acct" value={ruleDraft.account} onChange={(e) => setRuleDraft({ ...ruleDraft, account: e.target.value })} placeholder="primary or *" /></div>
                  </div>
                  <div className="grid-2">
                    <div className="field"><label htmlFor="gr-rec">Recipient Scope</label><input id="gr-rec" value={ruleDraft.recipient} onChange={(e) => setRuleDraft({ ...ruleDraft, recipient: e.target.value })} placeholder="supplier@example.com" required /></div>
                    <div className="field"><label htmlFor="gr-exp">Expires In (Days)</label><input id="gr-exp" type="number" min={1} max={365} value={ruleDraft.expires_days} onChange={(e) => setRuleDraft({ ...ruleDraft, expires_days: e.target.value })} /></div>
                  </div>
                  <div className="grid-2">
                    <div className="field"><label htmlFor="gr-per">Max Per Action (USD, optional)</label><input id="gr-per" type="number" min={0} step="0.01" value={ruleDraft.max_per_action} onChange={(e) => setRuleDraft({ ...ruleDraft, max_per_action: e.target.value })} placeholder="e.g. 30" /></div>
                    <div className="field"><label htmlFor="gr-cum">Max Cumulative (USD, optional)</label><input id="gr-cum" type="number" min={0} step="0.01" value={ruleDraft.max_cumulative} onChange={(e) => setRuleDraft({ ...ruleDraft, max_cumulative: e.target.value })} placeholder="e.g. 150" /></div>
                  </div>
                  <div className="field"><label htmlFor="gr-facts">Permitted Facts (comma-separated, optional)</label><input id="gr-facts" value={ruleDraft.permitted_facts} onChange={(e) => setRuleDraft({ ...ruleDraft, permitted_facts: e.target.value })} placeholder="available meeting times, order ID" /></div>
                  <div className="row">
                    <button type="submit" className="btn primary sm" disabled={busy !== null}><Check size={13} /> Activate Rule</button>
                    <button type="button" className="btn ghost sm" onClick={() => setRuleDraft(null)}>Cancel</button>
                  </div>
                </form>
              )}
              {!kagehaReachable ? <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime to inspect rules.</p> : !activeGrants.length ? <p className="muted" style={{ margin: 0 }}>No active standing rules yet.</p> : activeGrants.map((g) => {
                const pct = g.max_cumulative_cents > 0 ? Math.min(100, Math.round(((g.spent_cents || 0) / g.max_cumulative_cents) * 100)) : null;
                return (
                  <div className="list-item" key={g.id}>
                    <div className="between">
                      <div>
                        <div className="row" style={{ gap: 6 }}><strong>{g.action}</strong><span className="subtle">→</span><code>{g.recipient}</code></div>
                        <div className="subtle tabular" style={{ marginTop: 2 }}>{g.account}{g.max_per_action_cents ? ` · Max ${(g.max_per_action_cents / 100).toFixed(2)} ${g.currency || ""}` : ""}{g.expires_at ? ` · Exp ${new Date(g.expires_at * 1000).toLocaleDateString()}` : ""}</div>
                      </div>
                      <button type="button" className="btn danger sm" disabled={busy !== null} onClick={() => run(`rg:${g.id}`, async () => { await apiSend(`/api/desk/kageha/grants/${encodeURIComponent(g.id)}/revoke`, "POST"); await onUpdated(); }, "Standing rule revoked.")}>Revoke</button>
                    </div>
                    {pct !== null && (
                      <div>
                        <div className="progress-track"><div className="progress-fill" style={{ width: `${pct}%` }} /></div>
                        <div className="subtle tabular" style={{ marginTop: 3 }}>Spent ${((g.spent_cents || 0) / 100).toFixed(2)} of ${(g.max_cumulative_cents / 100).toFixed(2)}</div>
                      </div>
                    )}
                  </div>
                );
              })}
              {suggestions.length > 0 && (
                <div className="subcard" style={{ marginTop: 12 }}>
                  <div className="row" style={{ gap: 6, marginBottom: 6, fontSize: 12.5, fontWeight: 600 }}><Sparkles size={13} style={{ color: "var(--accent)" }} /> Suggested Rules (Owner Approval Required)</div>
                  {suggestions.map((s, i) => (
                    <div className="list-item between" key={i}>
                      <div className="subtle">Approved <strong>{s.action}</strong> for <code>{s.recipient}</code> ({s.account}) {s.approvals}×.</div>
                      <button type="button" className="btn sm" disabled={busy !== null} onClick={() => openRuleDraft(s)}>Review</button>
                    </div>
                  ))}
                </div>
              )}
            </div>

            <div className="card">
              <div className="card-header"><h2 className="card-title"><BookOpen size={16} style={{ color: "var(--accent)" }} /> Learned Skills</h2><span className="pill tabular">{skills.length}</span></div>
              <p className="card-desc">Private reusable procedures authored or learned in verified sessions. Disable or roll back anytime.</p>
              {!kagehaReachable ? <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime to inspect skills.</p> : !skills.length ? <p className="muted" style={{ margin: 0 }}>No learned skills saved yet.</p> : skills.map((sk: any) => {
                const name = sk.name || sk.id;
                const rev = sk.revision ?? 1;
                const archived = Boolean(sk.archived);
                const versions = skillVersions[name] || [];
                return (
                  <div className="list-item" key={name}>
                    <div className="between">
                      <div style={{ minWidth: 0, flex: 1 }}>
                        <div className="row" style={{ gap: 6 }}><strong>{name}</strong><span className={`pill ${archived ? "warn" : "ok"}`}>{archived ? "Disabled" : `Rev ${rev}`}</span></div>
                        {sk.description && <div className="subtle" style={{ marginTop: 2 }}>{sk.description}</div>}
                      </div>
                      <div className="row">
                        <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => loadVersions(name)}><History size={13} /> History</button>
                        <button type="button" role="switch" aria-checked={!archived} aria-label={`Toggle skill ${name}`} className={`switch ${!archived ? "on" : ""}`} disabled={busy !== null} onClick={() => mutateSkill(name, archived ? "enable" : "disable", rev)}><span className="switch-knob" /></button>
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
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
