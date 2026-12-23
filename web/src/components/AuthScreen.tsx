import React, { useState } from "react";
import { ArrowRight, KeyRound } from "lucide-react";
import { YoriMark } from "./YoriMark";

interface Props {
  mode: "local" | "hub"; error: string | null;
  onLocalSignIn: (token?: string) => Promise<boolean>;
  onRedeemInvite: (code: string) => Promise<boolean>;
}

const isLoopbackHost = () => ["127.0.0.1", "localhost", "::1", "[::1]"].includes(window.location.hostname);

export function AuthScreen({ mode, error, onLocalSignIn, onRedeemInvite }: Props) {
  const [inviteCode, setInviteCode] = useState("");
  const [bootstrapToken, setBootstrapToken] = useState("");
  const [busy, setBusy] = useState(false);

  async function submit(fn: () => Promise<boolean>, onSuccess: () => void) {
    setBusy(true);
    try { if (await fn()) onSuccess(); } finally { setBusy(false); }
  }

  const isLocal = mode === "local";
  const onLoopback = isLoopbackHost();
  const isRemoteLocalErr = Boolean(error && /localhost|bootstrap token/i.test(error));
  const showTokenDirectly = !onLoopback || isRemoteLocalErr;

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
              {isRemoteLocalErr && <span className="muted" style={{ fontSize: 12 }}>Opening remotely or via Docker/tunnel? Paste the token from <code>~/.yori/bootstrap.token</code> (or <code>YORI_BOOTSTRAP_TOKEN</code>) below.</span>}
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
          {!isLocal && (
            <div className="field" style={{ marginBottom: 4 }}>
              <label htmlFor="invite-code"><span className="row" style={{ gap: 6 }}><KeyRound size={13} /> Invitation Code</span></label>
              <input id="invite-code" type="text" value={inviteCode} onChange={(e) => setInviteCode(e.target.value)} placeholder="Paste invitation code" autoComplete="one-time-code" autoFocus />
            </div>
          )}
          {isLocal && showTokenDirectly && (
            <div className="field" style={{ marginBottom: 0 }}>
              <label htmlFor="bootstrap-token"><span className="row" style={{ gap: 6 }}><KeyRound size={13} /> Bootstrap Token</span></label>
              <input id="bootstrap-token" type="password" value={bootstrapToken} onChange={(e) => setBootstrapToken(e.target.value)} placeholder="Paste bootstrap token for remote/Docker sign-in" autoComplete="current-password" autoFocus />
            </div>
          )}
          <button type="submit" className="btn primary" style={{ width: "100%", padding: "11px 16px", fontSize: 14 }} disabled={busy || (!isLocal && !inviteCode.trim())}>
            {busy ? (isLocal ? "Opening…" : "Activating…") : (isLocal ? "Open Personal Desk" : "Redeem Invite")} <ArrowRight size={16} />
          </button>
          {isLocal && !showTokenDirectly && (
            <details style={{ marginTop: 4 }}>
              <summary className="subtle" style={{ cursor: "pointer", fontSize: 12.5 }}>Signing in remotely, via Docker, or over a tunnel?</summary>
              <div className="field" style={{ marginTop: 10, marginBottom: 0 }}>
                <label htmlFor="bootstrap-token-opt"><span className="row" style={{ gap: 6 }}><KeyRound size={13} /> Bootstrap Token</span></label>
                <input id="bootstrap-token-opt" type="password" value={bootstrapToken} onChange={(e) => setBootstrapToken(e.target.value)} placeholder="Optional on localhost" autoComplete="current-password" />
              </div>
            </details>
          )}
        </form>
      </div>
    </main>
  );
}
