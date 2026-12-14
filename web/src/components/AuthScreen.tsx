import React, { useState } from "react";
import { ArrowRight, KeyRound } from "lucide-react";
import { YoriMark } from "./YoriMark";

interface Props {
  mode: "local" | "hub"; error: string | null;
  onLocalSignIn: (token?: string) => Promise<boolean>;
  onRedeemInvite: (code: string) => Promise<boolean>;
}

export function AuthScreen({ mode, error, onLocalSignIn, onRedeemInvite }: Props) {
  const [inviteCode, setInviteCode] = useState("");
  const [bootstrapToken, setBootstrapToken] = useState("");
  const [busy, setBusy] = useState(false);

  async function submit(fn: () => Promise<boolean>, onSuccess: () => void) {
    setBusy(true);
    try { if (await fn()) onSuccess(); } finally { setBusy(false); }
  }

  const isLocal = mode === "local";
  const isRemoteLocalErr = Boolean(error && /localhost|bootstrap token/i.test(error));

  return (
    <main className="auth-screen">
      <div className="auth-card">
        <div style={{ display: "inline-flex", justifyContent: "center" }}><YoriMark size={44} /></div>
        <h1>Yori Personal Desk</h1>
        <p className="muted" style={{ margin: "0 0 22px" }}>
          {isLocal ? "Your private assistant studio, running locally. Start talking right away and link messaging channels whenever you're ready." : "Enter your single-use invitation code to activate your personal assistant."}
        </p>
        {error && (
          <div className="banner" role="alert" style={{ marginBottom: 16, textAlign: "left" }}>
            <div className="stack" style={{ gap: 6 }}>
              <span>{error}</span>
              {isRemoteLocalErr && <span className="muted" style={{ fontSize: 12 }}>Opening over a tunnel? Paste your token from <code>bootstrap.token</code> (or <code>YORI_BOOTSTRAP_TOKEN</code>) below, or visit <code>http://127.0.0.1:4141</code> locally.</span>}
            </div>
          </div>
        )}
        <form
          className="stack" style={{ textAlign: "left", gap: isLocal ? 12 : 10 }}
          onSubmit={(e) => {
            e.preventDefault();
            if (isLocal) void submit(() => onLocalSignIn(bootstrapToken.trim() || undefined), () => setBootstrapToken(""));
            else if (inviteCode.trim()) void submit(() => onRedeemInvite(inviteCode.trim()), () => setInviteCode(""));
          }}
        >
          <div className="field" style={{ marginBottom: isLocal ? 0 : 4 }}>
            <label htmlFor={isLocal ? "bootstrap-token" : "invite-code"}>
              <span className="row" style={{ gap: 6 }}>
                <KeyRound size={13} /> {isLocal ? <>Bootstrap Token <span className="muted" style={{ fontWeight: 400 }}>(optional locally; required over tunnel)</span></> : "Invitation Code"}
              </span>
            </label>
            <input
              id={isLocal ? "bootstrap-token" : "invite-code"}
              type={isLocal ? "password" : "text"}
              value={isLocal ? bootstrapToken : inviteCode}
              onChange={(e) => (isLocal ? setBootstrapToken : setInviteCode)(e.target.value)}
              placeholder={isLocal ? "Paste bootstrap token for remote/tunnel sign-in" : "Paste invitation code"}
              autoComplete={isLocal ? "current-password" : "one-time-code"}
              autoFocus={!isLocal}
            />
          </div>
          <button type="submit" className="btn primary" style={{ width: "100%", padding: "11px 16px", fontSize: 14 }} disabled={busy || (!isLocal && !inviteCode.trim())}>
            {busy ? (isLocal ? "Opening…" : "Activating…") : (isLocal ? "Open Personal Desk" : "Redeem Invite")} <ArrowRight size={16} />
          </button>
        </form>
      </div>
    </main>
  );
}
