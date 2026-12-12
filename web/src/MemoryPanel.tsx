import React, { useState } from "react";
import { api, ApiError, OwnerProfile } from "./api";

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

export function MemoryPanel({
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

  async function saveProfile(e: React.FormEvent) {
    e.preventDefault();
    setBusy("profile");
    onError("");
    setConflict(null);
    try {
      const res = await api<any>("/api/desk/profile", {
        method: "PUT",
        body: JSON.stringify({
          ...profile,
          expected_revision: profile.revision ?? 0,
        }),
      });
      dirtyProfile.current = false;
      if (res?.profile) setProfile(res.profile);
      onNotice("Remembered facts saved with revision check.");
      await onUpdated();
    } catch (err: any) {
      if (err instanceof ApiError && err.status === 409 && err.data?.conflict) {
        setConflict({
          current_revision: err.data.current_revision,
          current_profile: err.data.current_profile || {},
        });
        onError(err.message);
      } else {
        onError(err.message);
      }
    } finally {
      setBusy(null);
    }
  }

  async function clearProfile() {
    if (!window.confirm("Clear all remembered owner facts?")) return;
    setBusy("clear-profile");
    try {
      await api("/api/desk/profile", { method: "DELETE" });
      dirtyProfile.current = false;
      setProfile({});
      setConflict(null);
      onNotice("Owner memory cleared.");
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function revokeGrant(id: string) {
    setBusy(`revoke:${id}`);
    try {
      await api(`/api/desk/kageha/grants/${encodeURIComponent(id)}/revoke`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      onNotice("Standing rule revoked immediately.");
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function loadSkillVersions(name: string) {
    setBusy(`ver:${name}`);
    try {
      const res = await api<{ versions: any[] }>("/api/desk/kageha/extensions/skills", {
        method: "POST",
        body: JSON.stringify({ action: "versions", name }),
      });
      setSkillVersions((prev) => ({ ...prev, [name]: res.versions || [] }));
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function mutateSkill(name: string, action: "disable" | "enable" | "restore_version", expectedRevision: number, targetRevision?: number) {
    setBusy(`skill:${name}:${action}`);
    onError("");
    try {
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
          ? `Restored skill "${name}" to version ${targetRevision} as a new revision.`
          : `Skill "${name}" ${action}d.`
      );
      await onUpdated();
      await loadSkillVersions(name);
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  const activeGrants = grants.filter((g) => g.status === "active");

  return (
    <>
      <div className="card" aria-label="Remembered facts">
        <div className="between" style={{ marginBottom: 8 }}>
          <h2 style={{ margin: 0 }}>Remembered Facts &amp; Preferences</h2>
          <span className="badge">Rev {profile.revision ?? 0}</span>
        </div>
        <p className="muted">
          Inspect and fix what Yori remembers about you. Never store passwords or API keys here. Edits use revision
          checks so stale mobile screens never overwrite newer updates.
        </p>
        {conflict && (
          <div className="callout warn" role="alert" style={{ marginBottom: 12 }}>
            <div><strong>Newer revision detected (Rev {conflict.current_revision}).</strong></div>
            <div className="muted">Your screen had an older copy. Load the latest facts before editing again.</div>
            <button
              type="button"
              className="primary"
              style={{ marginTop: 8 }}
              onClick={() => {
                dirtyProfile.current = false;
                setProfile({ ...conflict.current_profile, revision: conflict.current_revision });
                setConflict(null);
                onNotice("Loaded latest remembered facts.");
              }}
            >
              Load Latest Facts
            </button>
          </div>
        )}
        <form onSubmit={saveProfile}>
          <div className="field">
            <label htmlFor="prof-name">Name</label>
            <input
              id="prof-name"
              value={profile.name || ""}
              onChange={(e) => {
                dirtyProfile.current = true;
                setProfile({ ...profile, name: e.target.value });
              }}
            />
          </div>
          <div className="field">
            <label htmlFor="prof-tz">Home Timezone</label>
            <input
              id="prof-tz"
              value={profile.timezone || ""}
              onChange={(e) => {
                dirtyProfile.current = true;
                setProfile({ ...profile, timezone: e.target.value });
              }}
              placeholder="America/Toronto"
            />
          </div>
          <div className="field">
            <label htmlFor="prof-comm">Communication Style</label>
            <input
              id="prof-comm"
              value={profile.communication || ""}
              onChange={(e) => {
                dirtyProfile.current = true;
                setProfile({ ...profile, communication: e.target.value });
              }}
              placeholder="Concise, direct, no filler"
            />
          </div>
          <div className="field">
            <label htmlFor="prof-notes">Durable Preferences &amp; Private Context</label>
            <textarea
              id="prof-notes"
              value={profile.notes || ""}
              onChange={(e) => {
                dirtyProfile.current = true;
                setProfile({ ...profile, notes: e.target.value });
              }}
              placeholder="Preferences, frequent contacts, private schedule details (automatically protected from external disclosure)…"
            />
          </div>
          <div className="row">
            <button className="primary" type="submit" disabled={busy !== null}>
              {busy === "profile" ? "Saving…" : "Save Facts"}
            </button>
            <button type="button" disabled={busy !== null} onClick={clearProfile}>
              Clear All
            </button>
          </div>
        </form>
      </div>

      <div className="card" aria-label="Standing rules">
        <h2>Standing Rules &amp; Permissions</h2>
        <p className="muted">
          Scoped rules let Yori complete repeated external actions within your limits. Revoking a rule takes effect
          immediately.
        </p>
        {!kagehaReachable ? (
          <p className="muted">Connect Kageha runtime in You → Advanced to view rules.</p>
        ) : !activeGrants.length ? (
          <p className="muted">No active standing rules yet.</p>
        ) : (
          activeGrants.map((g) => (
            <div className="item between" key={g.id}>
              <div>
                <div>
                  <strong>{g.action}</strong> → <code>{g.recipient}</code>{" "}
                  <span className="badge active">Active</span>
                </div>
                <div className="muted">
                  Account: {g.account}
                  {g.max_per_action_cents ? ` · Max ${(g.max_per_action_cents / 100).toFixed(2)} ${g.currency || ""}/action` : ""}
                  {g.max_cumulative_cents ? ` · Spent ${(g.spent_cents / 100).toFixed(2)}/${(g.max_cumulative_cents / 100).toFixed(2)}` : ""}
                  {g.expires_at ? ` · Expires ${new Date(g.expires_at * 1000).toLocaleDateString()}` : ""}
                </div>
              </div>
              <button
                type="button"
                className="danger"
                disabled={busy !== null}
                onClick={() => revokeGrant(g.id)}
              >
                Revoke
              </button>
            </div>
          ))
        )}
        {suggestions.length > 0 && (
          <div style={{ marginTop: 12 }}>
            <div className="muted" style={{ marginBottom: 6 }}><strong>Repeated approval suggestions</strong></div>
            {suggestions.map((s, idx) => (
              <div className="item muted" key={idx}>
                You approved <strong>{s.action}</strong> for <code>{s.recipient}</code> ({s.account}) {s.approvals} times.
              </div>
            ))}
          </div>
        )}
      </div>

      <div className="card" aria-label="Learned skills">
        <h2>Private Learned Skills</h2>
        <p className="muted">
          Reusable procedures learned from verified sessions. Disable a skill or restore an earlier revision anytime.
        </p>
        {!kagehaReachable ? (
          <p className="muted">Connect Kageha runtime in You → Advanced to inspect skills.</p>
        ) : !skills.length ? (
          <p className="muted">No learned skills saved yet.</p>
        ) : (
          skills.map((sk: any) => {
            const name = sk.name || sk.id;
            const rev = sk.revision ?? 1;
            const archived = Boolean(sk.archived);
            const versions = skillVersions[name] || [];
            return (
              <div className="item" key={name}>
                <div className="between">
                  <div>
                    <strong>{name}</strong>{" "}
                    <span className={`badge ${archived ? "paused" : "active"}`}>
                      {archived ? "Disabled" : `Active · Rev ${rev}`}
                    </span>
                    {sk.description && <div className="muted">{sk.description}</div>}
                  </div>
                  <div className="row">
                    <button type="button" disabled={busy !== null} onClick={() => loadSkillVersions(name)}>
                      History
                    </button>
                    {archived ? (
                      <button type="button" disabled={busy !== null} onClick={() => mutateSkill(name, "enable", rev)}>
                        Enable
                      </button>
                    ) : (
                      <button type="button" disabled={busy !== null} onClick={() => mutateSkill(name, "disable", rev)}>
                        Disable
                      </button>
                    )}
                  </div>
                </div>
                {versions.length > 0 && (
                  <div style={{ marginTop: 8, paddingLeft: 10, borderLeft: "2px solid var(--border)" }}>
                    {versions.map((v: any) => (
                      <div className="between" key={v.revision} style={{ padding: "4px 0" }}>
                        <div className="muted">
                          <strong>Rev {v.revision}</strong>
                          {v.provenance?.trust_origin ? ` · ${v.provenance.trust_origin}` : ""}
                          {v.provenance?.fixture_passed ? " · fixtures passed" : ""}
                        </div>
                        {v.revision !== rev && (
                          <button
                            type="button"
                            disabled={busy !== null}
                            onClick={() => mutateSkill(name, "restore_version", rev, v.revision)}
                          >
                            Restore Rev {v.revision}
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
    </>
  );
}
