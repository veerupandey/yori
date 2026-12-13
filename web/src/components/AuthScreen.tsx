import React, { useState } from "react";
import { ArrowRight, KeyRound } from "lucide-react";
import { YoriMark } from "./YoriMark";

interface Props {
  mode: "local" | "hub";
  error: string | null;
  onLocalSignIn: (token?: string) => Promise<boolean>;
  onRedeemInvite: (code: string) => Promise<boolean>;
}

export function AuthScreen({ mode, error, onLocalSignIn, onRedeemInvite }: Props) {
  const [inviteCode, setInviteCode] = useState("");
  const [bootstrapToken, setBootstrapToken] = useState("");
  const [busy, setBusy] = useState(false);

  async function submit(fn: () => Promise<boolean>, onSuccess?: () => void) {
    setBusy(true);
    try {
      const ok = await fn();
      if (ok && onSuccess) onSuccess();
    } finally {
      setBusy(false);
    }
  }

  const isRemoteLocalErr = Boolean(error && /localhost|bootstrap token/i.test(error));

  return (
    <main className="auth-screen">
      <div className="auth-card">
        <div style={{ display: "inline-flex", justifyContent: "center" }}><YoriMark size={44} /></div>
        <h1>Yori Personal Desk</h1>
        <p className="muted" style={{ margin: "0 0 22px" }}>
          {mode === "local"
            ? "Your private assistant studio, running locally. Start talking right away and link messaging channels whenever you're ready."
            : "Enter your single-use invitation code to activate your personal assistant."}
        </p>

        {error && (
          <div className="banner" role="alert" style={{ marginBottom: 16, textAlign: "left" }}>
            <div className="stack" style={{ gap: 6 }}>
              <span>{error}</span>
              {isRemoteLocalErr && (
                <span className="muted" style={{ fontSize: 12 }}>
                  Opening over a tunnel? Paste your token from <code>bootstrap.token</code> (or <code>YORI_BOOTSTRAP_TOKEN</code>) below, or visit <code>http://127.0.0.1:4141</code> locally.
                </span>
              )}
            </div>
          </div>
        )}

        {mode === "local" ? (
          <form className="stack" style={{ textAlign: "left", gap: 12 }} onSubmit={(e) => { e.preventDefault(); void submit(() => onLocalSignIn(bootstrapToken.trim() || undefined), () => setBootstrapToken("")); }}>
            <div className="field" style={{ marginBottom: 0 }}>
              <label htmlFor="bootstrap-token"><span className="row" style={{ gap: 6 }}><KeyRound size={13} /> Bootstrap Token <span className="muted" style={{ fontWeight: 400 }}>(optional locally; required over tunnel)</span></span></label>
              <input id="bootstrap-token" type="password" value={bootstrapToken} onChange={(e) => setBootstrapToken(e.target.value)} placeholder="Paste bootstrap token for remote/tunnel sign-in" autoComplete="current-password" />
            </div>
            <button type="submit" className="btn primary" style={{ width: "100%", padding: "11px 16px", fontSize: 14 }} disabled={busy}>
              {busy ? "Opening…" : "Open Personal Desk"} <ArrowRight size={16} />
            </button>
          </form>
        ) : (
          <form onSubmit={(e) => { e.preventDefault(); if (inviteCode.trim()) void submit(() => onRedeemInvite(inviteCode.trim()), () => setInviteCode("")); }} className="stack" style={{ textAlign: "left" }}>
            <div className="field" style={{ marginBottom: 4 }}>
              <label htmlFor="invite-code"><span className="row" style={{ gap: 6 }}><KeyRound size={13} /> Invitation Code</span></label>
              <input id="invite-code" value={inviteCode} onChange={(e) => setInviteCode(e.target.value)} placeholder="Paste invitation code" autoComplete="one-time-code" autoFocus />
            </div>
            <button className="btn primary" type="submit" style={{ width: "100%", padding: "11px 16px" }} disabled={busy || !inviteCode.trim()}>
              {busy ? "Activating…" : "Redeem Invite"} <ArrowRight size={16} />
            </button>
          </form>
        )}
      </div>
    </main>
  );
}
