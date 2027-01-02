import { useEffect, useState } from "react";
import { ArrowRight, KeyRound, Lock, User } from "lucide-react";
import { isLoopbackHost } from "../api";
import { YoriMark } from "./YoriMark";

interface Props {
  mode: "local" | "hub"; error: string | null;
  onLocalSignIn: (token?: string) => Promise<boolean>;
  onPasswordSignIn: (slug: string, password: string) => Promise<boolean>;
  onRedeemInvite: (code: string) => Promise<boolean>;
  onRedeemPair: (code: string) => Promise<boolean>;
  initialTab?: "signin" | "invite";
}

export function AuthScreen({
  mode, error, onLocalSignIn, onPasswordSignIn, onRedeemInvite, onRedeemPair, initialTab,
}: Props) {
  const isInviteOrPairErr = Boolean(error && /\b(invite|invitation|pair|pairing)\b/i.test(error));
  const [tab, setTab] = useState<"signin" | "invite">(initialTab === "invite" || isInviteOrPairErr ? "invite" : "signin");
  const [slug, setSlug] = useState("");
  const [password, setPassword] = useState("");
  const [code, setCode] = useState("");
  const [bootstrapToken, setBootstrapToken] = useState("");
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (initialTab === "invite" || isInviteOrPairErr) setTab("invite");
  }, [initialTab, isInviteOrPairErr]);

  async function submit(fn: () => Promise<boolean>, onSuccess: () => void) {
    setBusy(true);
    try { if (await fn()) onSuccess(); } finally { setBusy(false); }
  }

  const isLocal = mode === "local";
  const onLoopback = isLoopbackHost();
  const isRemoteLocalErr = Boolean(error && /localhost|bootstrap token/i.test(error));
  const showTokenDirectly = !onLoopback || isRemoteLocalErr;
  const trimmedCode = code.trim();
  const isPairCode = trimmedCode.startsWith("pair_");

  return (
    <main className="auth-screen">
      <div className="auth-card">
        <div style={{ display: "inline-flex", justifyContent: "center" }}><YoriMark size={44} /></div>
        <h1>Yori Personal Desk</h1>
        <p className="muted" style={{ margin: "0 0 20px" }}>
          {isLocal
            ? "Your private personal assistant, running locally. Start talking right away and connect messaging apps whenever you're ready."
            : tab === "signin"
              ? "Sign in with your handle and password to open your Personal Desk."
              : "Enter your single-use invitation code or a 5-minute device pairing code."}
        </p>

        {!isLocal && (
          <div className="segmented" role="tablist" aria-label="Sign-in method" style={{ width: "100%", marginBottom: 16 }}>
            <button
              type="button"
              role="tab"
              aria-selected={tab === "signin"}
              className={tab === "signin" ? "active" : ""}
              style={{ flex: 1, justifyContent: "center" }}
              onClick={() => setTab("signin")}
            >
              Sign In
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={tab === "invite"}
              className={tab === "invite" ? "active" : ""}
              style={{ flex: 1, justifyContent: "center" }}
              onClick={() => setTab("invite")}
            >
              Invite / Pair Code
            </button>
          </div>
        )}

        {error && (
          <div className="banner" role="alert" style={{ marginBottom: 16, textAlign: "left" }}>
            <div className="stack" style={{ gap: 6 }}>
              <span>{error}</span>
              {isRemoteLocalErr && <span className="muted" style={{ fontSize: 12 }}>Opening remotely or via Docker/tunnel? Paste the token from <code>~/.yori/bootstrap.token</code> (or <code>YORI_BOOTSTRAP_TOKEN</code>) below.</span>}
            </div>
          </div>
        )}

        {isLocal ? (
          <form
            className="stack" style={{ textAlign: "left", gap: 12 }}
            onSubmit={(e) => {
              e.preventDefault();
              void submit(() => onLocalSignIn(bootstrapToken.trim() || undefined), () => setBootstrapToken(""));
            }}
          >
            {showTokenDirectly && (
              <div className="field" style={{ marginBottom: 0 }}>
                <label htmlFor="bootstrap-token"><span className="row" style={{ gap: 6 }}><KeyRound size={13} /> Device Access Token</span></label>
                <input id="bootstrap-token" type="password" value={bootstrapToken} onChange={(e) => setBootstrapToken(e.target.value)} placeholder="Paste token from ~/.yori/bootstrap.token" autoComplete="current-password" autoFocus />
                <span className="subtle" style={{ fontSize: 11.5 }}>Found in <code>~/.yori/bootstrap.token</code> or <code>YORI_BOOTSTRAP_TOKEN</code> on the host machine.</span>
              </div>
            )}
            <button type="submit" className="btn primary" style={{ width: "100%", padding: "11px 16px", fontSize: 14 }} disabled={busy}>
              {busy ? "Opening…" : "Open Personal Desk"} <ArrowRight size={16} />
            </button>
            {!showTokenDirectly && (
              <details style={{ marginTop: 4 }}>
                <summary className="subtle" style={{ cursor: "pointer", fontSize: 12.5 }}>Signing in remotely, via Docker, or over a tunnel?</summary>
                <div className="field" style={{ marginTop: 10, marginBottom: 0 }}>
                  <label htmlFor="bootstrap-token-opt"><span className="row" style={{ gap: 6 }}><KeyRound size={13} /> Device Access Token</span></label>
                  <input id="bootstrap-token-opt" type="password" value={bootstrapToken} onChange={(e) => setBootstrapToken(e.target.value)} placeholder="Optional on localhost" autoComplete="current-password" />
                  <span className="subtle" style={{ fontSize: 11.5 }}>Copy from <code>~/.yori/bootstrap.token</code> or <code>YORI_BOOTSTRAP_TOKEN</code> when opening outside localhost.</span>
                </div>
              </details>
            )}
          </form>
        ) : tab === "signin" ? (
          <form
            className="stack" style={{ textAlign: "left", gap: 10 }}
            onSubmit={(e) => {
              e.preventDefault();
              const cleanSlug = slug.trim().toLowerCase();
              if (!cleanSlug || !password) return;
              void submit(() => onPasswordSignIn(cleanSlug, password), () => { setPassword(""); });
            }}
          >
            <div className="field" style={{ marginBottom: 0 }}>
              <label htmlFor="auth-slug"><span className="row" style={{ gap: 6 }}><User size={13} /> Handle</span></label>
              <input
                id="auth-slug"
                type="text"
                value={slug}
                onChange={(e) => setSlug(e.target.value.toLowerCase().replace(/[^a-z0-9-]/g, ""))}
                placeholder="e.g. priya"
                autoComplete="username"
                autoCapitalize="none"
                autoCorrect="off"
                spellCheck={false}
                autoFocus
              />
            </div>
            <div className="field" style={{ marginBottom: 4 }}>
              <label htmlFor="auth-password"><span className="row" style={{ gap: 6 }}><Lock size={13} /> Password</span></label>
              <input
                id="auth-password"
                type="password"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                placeholder="Enter your password"
                autoComplete="current-password"
              />
            </div>
            <button type="submit" className="btn primary" style={{ width: "100%", padding: "11px 16px", fontSize: 14 }} disabled={busy || !slug.trim() || !password}>
              {busy ? "Signing in…" : "Sign In"} <ArrowRight size={16} />
            </button>
            <p className="subtle" style={{ margin: "6px 0 0", textAlign: "center" }}>
              First time here? Switch to{" "}
              <button
                type="button"
                onClick={() => setTab("invite")}
                style={{ background: "none", border: "none", padding: 0, color: "var(--accent)", font: "inherit", fontWeight: 600, cursor: "pointer" }}
              >
                Invite / Pair Code
              </button>.
            </p>
          </form>
        ) : (
          <form
            className="stack" style={{ textAlign: "left", gap: 10 }}
            onSubmit={(e) => {
              e.preventDefault();
              if (!trimmedCode) return;
              const action = isPairCode ? () => onRedeemPair(trimmedCode) : () => onRedeemInvite(trimmedCode);
              void submit(action, () => setCode(""));
            }}
          >
            <div className="field" style={{ marginBottom: 4 }}>
              <label htmlFor="invite-code"><span className="row" style={{ gap: 6 }}><KeyRound size={13} /> Invite or Pair Code</span></label>
              <input
                id="invite-code"
                type="text"
                value={code}
                onChange={(e) => setCode(e.target.value)}
                placeholder="Paste invitation code or pair_..."
                autoComplete="one-time-code"
                autoCapitalize="none"
                autoCorrect="off"
                spellCheck={false}
                autoFocus
              />
            </div>
            <button type="submit" className="btn primary" style={{ width: "100%", padding: "11px 16px", fontSize: 14 }} disabled={busy || !trimmedCode}>
              {busy ? (isPairCode ? "Pairing…" : "Activating…") : (isPairCode ? "Pair Device" : "Redeem Code")} <ArrowRight size={16} />
            </button>
          </form>
        )}
      </div>
    </main>
  );
}
