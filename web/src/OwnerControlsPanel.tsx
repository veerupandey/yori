import React, { useState } from "react";
import { api, VerifiedChannelLink } from "./api";

interface Props {
  links: VerifiedChannelLink[];
  preferredLinkId: string | null;
  monitors: any[];
  kagehaReachable: boolean;
  onUpdated: () => Promise<void>;
  onNotice: (msg: string) => void;
  onError: (msg: string) => void;
}

export function OwnerControlsPanel({
  links,
  preferredLinkId,
  monitors,
  kagehaReachable,
  onUpdated,
  onNotice,
  onError,
}: Props) {
  const [channelId, setChannelId] = useState("telegram");
  const [peerId, setPeerId] = useState("");
  const [providerAccount, setProviderAccount] = useState("");
  const [challenge, setChallenge] = useState<{ code: string; instruction: string; expires_at: number } | null>(null);
  const [pingResult, setPingResult] = useState<Record<string, any>>({});
  const [monEmailAcct, setMonEmailAcct] = useState("primary");
  const [monCalAcct, setMonCalAcct] = useState("primary");
  const [busy, setBusy] = useState<string | null>(null);

  async function issueChallenge(e: React.FormEvent) {
    e.preventDefault();
    if (!peerId.trim()) {
      onError("Enter your chat ID, phone number, or handle to verify.");
      return;
    }
    setBusy("challenge");
    onError("");
    try {
      const res = await api<{ code: string; instruction: string; expires_at: number }>(
        "/api/desk/links/challenge",
        {
          method: "POST",
          body: JSON.stringify({
            channel_id: channelId,
            provider_account: providerAccount.trim(),
            peer_id: peerId.trim(),
            conversation_kind: "private",
          }),
        }
      );
      setChallenge(res);
      onNotice(res.instruction);
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function setPreferred(linkId: string) {
    setBusy(`pref:${linkId}`);
    try {
      await api("/api/desk/preferences", {
        method: "PUT",
        body: JSON.stringify({ preferred_link_id: linkId }),
      });
      onNotice("Preferred channel updated for proactive alerts.");
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function sendTestPing(linkId: string) {
    setBusy(`ping:${linkId}`);
    onError("");
    try {
      const res = await api<any>(`/api/desk/links/${encodeURIComponent(linkId)}/test-ping`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      setPingResult((prev) => ({ ...prev, [linkId]: res }));
      if (res.ok) {
        onNotice(`Test ping ${res.delivery_state}${res.provider_receipt ? ` (receipt ${res.provider_receipt})` : ""}.`);
      } else {
        onError(`Test ping did not confirm delivery: ${res.delivery_state}${res.suppression_reason ? ` (${res.suppression_reason})` : ""}.`);
      }
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function unlinkChannel(linkId: string) {
    if (!window.confirm("Unlink this channel now? Queued messages for it will be held immediately.")) return;
    setBusy(`revoke:${linkId}`);
    try {
      await api(`/api/desk/links/${encodeURIComponent(linkId)}/revoke`, {
        method: "POST",
        body: JSON.stringify({}),
      });
      onNotice("Channel unlinked. Queued sends were held and future commands from it are blocked.");
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  async function toggleMonitor(sourceKind: "email" | "calendar", accountId: string, enabled: boolean) {
    setBusy(`mon:${sourceKind}:${accountId}`);
    onError("");
    try {
      const res = await api<any>("/api/desk/kageha/monitoring", {
        method: "POST",
        body: JSON.stringify({
          source_kind: sourceKind,
          account_id: accountId.trim() || "primary",
          enabled,
          cadence_secs: 300,
        }),
      });
      onNotice(
        enabled
          ? `Enabled ${sourceKind} monitoring for ${accountId}.`
          : `Disabled ${sourceKind} monitoring (${res.cancelled_wakeups || 0} pending wakeup(s) cancelled).`
      );
      await onUpdated();
    } catch (err: any) {
      onError(err.message);
    } finally {
      setBusy(null);
    }
  }

  const activeLinks = links.filter((l) => l.status === "active");
  const emailMon = monitors.find((m) => m.source_kind === "email" && m.enabled);
  const calMon = monitors.find((m) => m.source_kind === "calendar" && m.enabled);

  return (
    <>
      <div className="card" aria-label="Verified channels">
        <h2>Verified Messaging Channels</h2>
        <p className="muted">
          Link your private messaging chats with a one-time proof-of-possession code. Proactive updates only go to your
          verified preferred channel—never guessed by recent activity.
        </p>

        {activeLinks.length > 0 && (
          <div style={{ marginBottom: 14 }}>
            {activeLinks.map((l) => {
              const isPref = preferredLinkId === l.id;
              const ping = pingResult[l.id];
              return (
                <div className="item" key={l.id}>
                  <div className="between" style={{ marginBottom: 6 }}>
                    <div>
                      <strong>{l.channel_id}</strong> · <code>{l.peer_id}</code>{" "}
                      {isPref && <span className="badge working">Preferred</span>}
                      <span className="badge active" style={{ marginLeft: 4 }}>Verified</span>
                    </div>
                    <div className="row">
                      {!isPref && (
                        <button
                          type="button"
                          disabled={busy !== null}
                          onClick={() => setPreferred(l.id)}
                        >
                          Set Preferred
                        </button>
                      )}
                      <button
                        type="button"
                        disabled={busy !== null}
                        onClick={() => sendTestPing(l.id)}
                      >
                        {busy === `ping:${l.id}` ? "Sending…" : "Test Ping"}
                      </button>
                      <button
                        type="button"
                        className="danger"
                        disabled={busy !== null}
                        onClick={() => unlinkChannel(l.id)}
                      >
                        Unlink
                      </button>
                    </div>
                  </div>
                  {ping && (
                    <div className="muted">
                      Last test ping: <strong>{ping.delivery_state}</strong>
                      {ping.provider_receipt ? ` · receipt ${ping.provider_receipt}` : ""}
                      {ping.suppression_reason ? ` · ${ping.suppression_reason}` : ""}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        )}

        <form onSubmit={issueChallenge} className="stack">
          <div className="row">
            <select
              aria-label="Channel type"
              style={{ width: "auto" }}
              value={channelId}
              onChange={(e) => setChannelId(e.target.value)}
            >
              <option value="telegram">Telegram</option>
              <option value="linq">iMessage (Linq)</option>
              <option value="twilio_sms">SMS (Twilio)</option>
              <option value="whatsapp_qr">WhatsApp</option>
              <option value="mac_imessage">Mac iMessage Bridge</option>
            </select>
            <input
              style={{ flex: 1 }}
              aria-label="Private chat ID or phone number"
              value={peerId}
              onChange={(e) => setPeerId(e.target.value)}
              placeholder="Private chat ID or +1555..."
            />
          </div>
          <div className="row">
            <input
              style={{ flex: 1 }}
              aria-label="Provider account (optional)"
              value={providerAccount}
              onChange={(e) => setProviderAccount(e.target.value)}
              placeholder="Bot or phone number account (optional)"
            />
            <button className="primary" type="submit" disabled={busy !== null}>
              {busy === "challenge" ? "Generating…" : "Generate Verify Code"}
            </button>
          </div>
        </form>

        {challenge && (
          <div className="callout" role="status" style={{ marginTop: 12 }}>
            <div><strong>Reply from your private chat:</strong> <code>verify {challenge.code}</code></div>
            <div className="muted">
              Single-use · expires {new Date(challenge.expires_at).toLocaleTimeString()}
            </div>
          </div>
        )}
      </div>

      <div className="card" aria-label="Background monitoring opt-in">
        <h2>Background Monitoring (Separate Opt-In)</h2>
        <p className="muted">
          Connecting Gmail or Calendar does <strong>not</strong> turn on background monitoring. Enable or revoke
          monitoring explicitly below—disabling cancels pending background checks immediately.
        </p>
        {!kagehaReachable ? (
          <p className="muted">Connect Kageha runtime in You → Advanced to manage monitoring.</p>
        ) : (
          <div className="stack">
            <div className="item between">
              <div>
                <strong>Email monitoring</strong>{" "}
                <span className={`badge ${emailMon ? "active" : "paused"}`}>
                  {emailMon ? `On (${emailMon.account_id})` : "Off"}
                </span>
                <div className="muted">Watch replies for open follow-ups; silent when nothing needs you.</div>
              </div>
              <div className="row">
                {!emailMon && (
                  <input
                    style={{ width: 150 }}
                    aria-label="Email account to monitor"
                    value={monEmailAcct}
                    onChange={(e) => setMonEmailAcct(e.target.value)}
                    placeholder="Account ID"
                  />
                )}
                <button
                  type="button"
                  className={emailMon ? "danger" : "primary"}
                  disabled={busy !== null}
                  onClick={() =>
                    toggleMonitor("email", emailMon ? emailMon.account_id : monEmailAcct, !emailMon)
                  }
                >
                  {emailMon ? "Disable Email Watch" : "Enable Email Watch"}
                </button>
              </div>
            </div>

            <div className="item between">
              <div>
                <strong>Calendar monitoring</strong>{" "}
                <span className={`badge ${calMon ? "active" : "paused"}`}>
                  {calMon ? `On (${calMon.account_id})` : "Off"}
                </span>
                <div className="muted">Watch schedule changes for commitments and private availability checks.</div>
              </div>
              <div className="row">
                {!calMon && (
                  <input
                    style={{ width: 150 }}
                    aria-label="Calendar account to monitor"
                    value={monCalAcct}
                    onChange={(e) => setMonCalAcct(e.target.value)}
                    placeholder="Account ID"
                  />
                )}
                <button
                  type="button"
                  className={calMon ? "danger" : "primary"}
                  disabled={busy !== null}
                  onClick={() =>
                    toggleMonitor("calendar", calMon ? calMon.account_id : monCalAcct, !calMon)
                  }
                >
                  {calMon ? "Disable Calendar Watch" : "Enable Calendar Watch"}
                </button>
              </div>
            </div>
          </div>
        )}
      </div>
    </>
  );
}
