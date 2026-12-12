import React, { useState } from "react";
import { ArrowRight, KeyRound } from "lucide-react";
import { YoriMark } from "./YoriMark";

interface Props {
  mode: "local" | "hub";
  error: string | null;
  onLocalSignIn: () => Promise<void>;
  onRedeemInvite: (code: string) => Promise<void>;
}

export function AuthScreen({ mode, error, onLocalSignIn, onRedeemInvite }: Props) {
  const [inviteCode, setInviteCode] = useState("");
  const [busy, setBusy] = useState(false);

  async function handleLocal() {
    setBusy(true);
    try {
      await onLocalSignIn();
    } finally {
      setBusy(false);
    }
  }

  async function handleInvite(e: React.FormEvent) {
    e.preventDefault();
    if (!inviteCode.trim()) return;
    setBusy(true);
    try {
      await onRedeemInvite(inviteCode.trim());
    } finally {
      setBusy(false);
    }
  }

  return (
    <main className="auth-screen">
      <div className="auth-card">
        <div style={{ display: "inline-flex", justifyContent: "center" }}>
          <YoriMark size={44} />
        </div>
        <h1>Yori Personal Desk</h1>
        <p className="muted" style={{ margin: "0 0 22px" }}>
          {mode === "local"
            ? "Your private assistant studio, running locally. Start talking right away and link messaging channels whenever you're ready."
            : "Enter your single-use invitation code to activate your personal assistant."}
        </p>

        {error && (
          <div className="banner" role="alert" style={{ marginBottom: 16, textAlign: "left" }}>
            <span>{error}</span>
          </div>
        )}

        {mode === "local" ? (
          <button
            type="button"
            className="btn primary"
            style={{ width: "100%", padding: "11px 16px", fontSize: 14 }}
            disabled={busy}
            onClick={handleLocal}
          >
            {busy ? "Opening…" : "Open Personal Desk"}
            <ArrowRight size={16} />
          </button>
        ) : (
          <form onSubmit={handleInvite} className="stack" style={{ textAlign: "left" }}>
            <div className="field" style={{ marginBottom: 4 }}>
              <label htmlFor="invite-code">
                <span className="row" style={{ gap: 6 }}>
                  <KeyRound size={13} /> Invitation Code
                </span>
              </label>
              <input
                id="invite-code"
                value={inviteCode}
                onChange={(e) => setInviteCode(e.target.value)}
                placeholder="Paste invitation code"
                autoComplete="one-time-code"
                autoFocus
              />
            </div>
            <button
              className="btn primary"
              type="submit"
              style={{ width: "100%", padding: "11px 16px" }}
              disabled={busy || !inviteCode.trim()}
            >
              {busy ? "Activating…" : "Redeem Invite"}
              <ArrowRight size={16} />
            </button>
          </form>
        )}
      </div>
    </main>
  );
}
