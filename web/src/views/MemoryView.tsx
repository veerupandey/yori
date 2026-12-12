import React, { useState } from "react";
import { AlertTriangle, BookOpen, History, Lock, RotateCcw, Shield, Sparkles, User } from "lucide-react";
import { api, ApiError, OwnerProfile } from "../api";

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
  profile,
  setProfile,
  dirtyProfile,
  grants,
  suggestions,
  skills,
  kagehaReachable,
  onUpdated,
  onNotice,
  onError,
}: Props) {
  const [conflict, setConflict] = useState<{ current_revision: number; current_profile: OwnerProfile } | null>(null);
  const [skillVersions, setSkillVersions] = useState<Record<string, any[]>>({});
  const [busy, setBusy] = useState<string | null>(null);

  async function run(key: string, fn: () => Promise<void>) {
    setBusy(key);
    try {
      await fn();
    } catch (err: any) {
      onError(err.message || "Request failed");
    } finally {
      setBusy(null);
    }
  }

  function updateField<K extends keyof OwnerProfile>(key: K, value: OwnerProfile[K]) {
    dirtyProfile.current = true;
    setProfile({ ...profile, [key]: value });
  }

  async function saveProfile(e: React.FormEvent) {
    e.preventDefault();
    setBusy("profile");
    setConflict(null);
    try {
      const res = await api<any>("/api/desk/profile", {
        method: "PUT",
        body: JSON.stringify({ ...profile, expected_revision: profile.revision ?? 0 }),
      });
      dirtyProfile.current = false;
      if (res?.profile) setProfile(res.profile);
      onNotice("Remembered facts saved.");
      await onUpdated();
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409 && err.data?.conflict) {
        setConflict({
          current_revision: err.data.current_revision,
          current_profile: err.data.current_profile || {},
        });
      }
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  function clearProfile() {
    if (!window.confirm("Clear all remembered owner facts?")) return;
    void run("clear", async () => {
      await api("/api/desk/profile", { method: "DELETE" });
      dirtyProfile.current = false;
      setProfile({});
      setConflict(null);
      onNotice("Owner memory cleared.");
    });
  }

  const loadSkillVersions = (name: string) =>
    run(`ver:${name}`, async () => {
      const res = await api<{ versions: any[] }>("/api/desk/kageha/extensions/skills", {
        method: "POST",
        body: JSON.stringify({ action: "versions", name }),
      });
      setSkillVersions((prev) => ({ ...prev, [name]: res.versions || [] }));
    });

  const mutateSkill = (
    name: string,
    action: "disable" | "enable" | "restore_version",
    expectedRevision: number,
    targetRevision?: number
  ) =>
    run(`skill:${name}:${action}`, async () => {
      await api("/api/desk/kageha/extensions/skills", {
        method: "POST",
        body: JSON.stringify({
          action,
          name,
          expected_revision: expectedRevision,
          ...(targetRevision !== undefined ? { target_revision: targetRevision } : {}),
        }),
      });
      onNotice(
        action === "restore_version"
          ? `Restored "${name}" to Rev ${targetRevision}.`
          : `Skill "${name}" ${action}d.`
      );
      await onUpdated();
      await loadSkillVersions(name);
    });

  const activeGrants = grants.filter((g) => g.status === "active");

  return (
    <div className="view-scroll">
      <div className="view-container">
        <div className="view-header">
          <div>
            <h1 className="view-title">Memory &amp; Boundaries</h1>
            <p className="view-subtitle">
              What Yori remembers about you, scoped standing permissions, and private learned procedures.
            </p>
          </div>
          <span className="pill tabular">Profile Rev {profile.revision ?? 0}</span>
        </div>

        <div className="grid-2" style={{ alignItems: "start" }}>
          <div className="card" style={{ marginBottom: 0 }}>
            <div className="card-header">
              <h2 className="card-title">
                <User size={16} style={{ color: "var(--accent)" }} />
                About You
              </h2>
              <span className="pill accent">
                <Lock size={11} /> Disclosure-protected
              </span>
            </div>
            <p className="card-desc">
              Durable preferences and private context. Never store passwords or API keys here—private facts are automatically guarded from leaking in external emails, messages, or calls.
            </p>

            {conflict && (
              <div className="banner" role="alert" style={{ marginBottom: 14 }}>
                <div className="banner-left">
                  <AlertTriangle size={16} />
                  <span>Newer version found (Rev {conflict.current_revision}). Load latest facts before saving.</span>
                </div>
                <button
                  type="button"
                  className="btn primary sm"
                  onClick={() => {
                    dirtyProfile.current = false;
                    setProfile({ ...conflict.current_profile, revision: conflict.current_revision });
                    setConflict(null);
                    onNotice("Loaded latest remembered facts.");
                  }}
                >
                  Load Latest
                </button>
              </div>
            )}

            <form onSubmit={saveProfile}>
              <div className="field">
                <label htmlFor="prof-name">Your Name</label>
                <input
                  id="prof-name"
                  value={profile.name || ""}
                  onChange={(e) => updateField("name", e.target.value)}
                  placeholder="How Yori should address you"
                />
              </div>
              <div className="field">
                <label htmlFor="prof-tz">Home Timezone</label>
                <input
                  id="prof-tz"
                  value={profile.timezone || ""}
                  onChange={(e) => updateField("timezone", e.target.value)}
                  placeholder="America/Toronto"
                />
              </div>
              <div className="field">
                <label htmlFor="prof-comm">Communication Style</label>
                <input
                  id="prof-comm"
                  value={profile.communication || ""}
                  onChange={(e) => updateField("communication", e.target.value)}
                  placeholder="Concise, direct, zero filler"
                />
              </div>
              <div className="field">
                <label htmlFor="prof-notes">
                  <span>Durable Preferences &amp; Private Context</span>
                  <span className="subtle">Private by default</span>
                </label>
                <textarea
                  id="prof-notes"
                  style={{ minHeight: 112 }}
                  value={profile.notes || ""}
                  onChange={(e) => updateField("notes", e.target.value)}
                  placeholder="Travel preferences, VIP contacts, personal notes…"
                />
              </div>
              <div className="row">
                <button className="btn primary" type="submit" disabled={busy !== null}>
                  {busy === "profile" ? "Saving…" : "Save Facts"}
                </button>
                <button type="button" className="btn ghost" disabled={busy !== null} onClick={clearProfile}>
                  Clear All
                </button>
              </div>
            </form>
          </div>

          <div className="stack" style={{ gap: 16 }}>
            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <Shield size={16} style={{ color: "var(--accent)" }} />
                  Standing Rules
                </h2>
                <span className="pill tabular">{activeGrants.length}</span>
              </div>
              <p className="card-desc">
                Scoped permissions for recurring external actions within your limits. Revoking takes effect immediately.
              </p>

              {!kagehaReachable ? (
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime in Settings → Runtime to inspect rules.</p>
              ) : !activeGrants.length ? (
                <p className="muted" style={{ margin: 0 }}>No active standing rules yet.</p>
              ) : (
                activeGrants.map((g) => {
                  const pct =
                    g.max_cumulative_cents > 0
                      ? Math.min(100, Math.round(((g.spent_cents || 0) / g.max_cumulative_cents) * 100))
                      : null;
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
                            {g.max_per_action_cents ? ` · Max ${(g.max_per_action_cents / 100).toFixed(2)} ${g.currency || ""}/action` : ""}
                            {g.expires_at ? ` · Expires ${new Date(g.expires_at * 1000).toLocaleDateString()}` : ""}
                          </div>
                        </div>
                        <button
                          type="button"
                          className="btn danger sm"
                          disabled={busy !== null}
                          onClick={() =>
                            run(`rev:${g.id}`, async () => {
                              await api(`/api/desk/kageha/grants/${encodeURIComponent(g.id)}/revoke`, {
                                method: "POST",
                                body: "{}",
                              });
                              onNotice("Standing rule revoked.");
                              await onUpdated();
                            })
                          }
                        >
                          Revoke
                        </button>
                      </div>
                      {pct !== null && (
                        <div>
                          <div className="progress-track">
                            <div className="progress-fill" style={{ width: `${pct}%` }} />
                          </div>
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
                    <Sparkles size={13} style={{ color: "var(--accent)" }} />
                    Suggested Standing Rules
                  </div>
                  {suggestions.map((s, idx) => (
                    <div className="list-item subtle" key={idx}>
                      Approved <strong>{s.action}</strong> for <code>{s.recipient}</code> ({s.account}) {s.approvals} times.
                    </div>
                  ))}
                </div>
              )}
            </div>

            <div className="card" style={{ marginBottom: 0 }}>
              <div className="card-header">
                <h2 className="card-title">
                  <BookOpen size={16} style={{ color: "var(--accent)" }} />
                  Learned Skills
                </h2>
                <span className="pill tabular">{skills.length}</span>
              </div>
              <p className="card-desc">
                Private reusable procedures learned from verified sessions. Disable or roll back any skill version anytime.
              </p>

              {!kagehaReachable ? (
                <p className="muted" style={{ margin: 0 }}>Connect Kageha runtime to inspect skills.</p>
              ) : !skills.length ? (
                <p className="muted" style={{ margin: 0 }}>No learned skills saved yet.</p>
              ) : (
                skills.map((sk: any) => {
                  const name = sk.name || sk.id;
                  const rev = sk.revision ?? 1;
                  const archived = Boolean(sk.archived);
                  const versions = skillVersions[name] || [];
                  return (
                    <div className="list-item" key={name}>
                      <div className="between">
                        <div style={{ minWidth: 0, flex: 1 }}>
                          <div className="row" style={{ gap: 6 }}>
                            <strong>{name}</strong>
                            <span className={`pill ${archived ? "warn" : "ok"}`}>
                              {archived ? "Disabled" : `Rev ${rev}`}
                            </span>
                          </div>
                          {sk.description && <div className="subtle" style={{ marginTop: 2 }}>{sk.description}</div>}
                        </div>
                        <div className="row">
                          <button type="button" className="btn ghost sm" disabled={busy !== null} onClick={() => loadSkillVersions(name)}>
                            <History size={13} /> History
                          </button>
                          <button
                            type="button"
                            role="switch"
                            aria-checked={!archived}
                            aria-label={`Toggle skill ${name}`}
                            className={`switch ${!archived ? "on" : ""}`}
                            disabled={busy !== null}
                            onClick={() => mutateSkill(name, archived ? "enable" : "disable", rev)}
                          >
                            <span className="switch-knob" />
                          </button>
                        </div>
                      </div>

                      {versions.length > 0 && (
                        <div className="subcard" style={{ marginTop: 8 }}>
                          {versions.map((v: any) => (
                            <div className="list-item between" key={v.revision} style={{ padding: "6px 0" }}>
                              <div className="subtle">
                                <strong>Rev {v.revision}</strong>
                                {v.provenance?.trust_origin ? ` · ${v.provenance.trust_origin}` : ""}
                                {v.provenance?.fixture_passed ? " · fixtures passed" : ""}
                              </div>
                              {v.revision !== rev && (
                                <button
                                  type="button"
                                  className="btn sm"
                                  disabled={busy !== null}
                                  onClick={() => mutateSkill(name, "restore_version", rev, v.revision)}
                                >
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
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
