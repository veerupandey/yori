import { useEffect, useState } from "react";
import {
  AlertTriangle, Check, ExternalLink, Globe, HelpCircle, Lock, RefreshCw, ShieldAlert, X,
} from "lucide-react";
import { PendingDecision, toMs } from "../api";

export interface DecisionOutcome {
  id: string;
  kind: string;
  summary: string;
  tone: "ok" | "warn" | "danger";
}

export interface DecisionUiState {
  busy?: string;
  conflict?: string;
}

export interface ApprovalResult {
  ok: boolean;
  conflict?: boolean;
  error?: string;
}

interface Props {
  decision: PendingDecision;
  kagehaUrl?: string;
  variant?: "inline" | "inspector";
  uiState?: DecisionUiState;
  onDecideApproval: (d: PendingDecision, decision: "approve" | "deny") => Promise<ApprovalResult>;
  onAnswerQuestion: (d: PendingDecision, answer: string, skip?: boolean) => Promise<boolean>;
  onResumeBrowser?: (d: PendingDecision) => Promise<boolean>;
  onRefresh: (decisionId?: string) => Promise<boolean>;
  onSettled?: (outcome: DecisionOutcome) => void;
}

function safeHref(url?: string | null): string | null {
  if (!url) return null;
  const trimmed = url.trim();
  if (/^(https?:\/\/|\/(?![/\\]))/i.test(trimmed)) return trimmed;
  return null;
}

function formatExpiry(expiresAt: number | null | undefined, nowMs: number): { label: string; expired: boolean } | null {
  if (!expiresAt) return null;
  const ms = toMs(expiresAt);
  const diffMin = Math.ceil((ms - nowMs) / 60_000);
  if (diffMin <= 0) return { label: "Expired", expired: true };
  if (diffMin < 60) return { label: `${diffMin}m left`, expired: false };
  return { label: `Until ${new Date(ms).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}`, expired: false };
}

function formatAmount(cents: number, currency?: string): string {
  const code = (currency || "USD").trim().toUpperCase();
  try {
    return new Intl.NumberFormat(undefined, { style: "currency", currency: code }).format(cents / 100);
  } catch {
    return `${(cents / 100).toFixed(2)} ${code}`;
  }
}

function riskTone(risk?: string): string {
  const r = (risk || "").toLowerCase();
  if (r === "high" || r === "critical") return "danger";
  if (r === "medium" || r === "elevated") return "warn";
  return "";
}

export function DecisionOutcomeStrip({ outcome, onDismiss }: { outcome: DecisionOutcome; onDismiss?: () => void }) {
  return (
    <div className={`decision-outcome ${outcome.tone}`} role="status">
      <span className="row" style={{ gap: 6, minWidth: 0 }}>
        {outcome.tone === "ok" ? <Check size={13} /> : outcome.tone === "danger" ? <X size={13} /> : <AlertTriangle size={13} />}
        <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{outcome.summary}</span>
      </span>
      {onDismiss && (
        <button type="button" className="btn ghost icon-only" style={{ width: 22, height: 22, padding: 2 }} aria-label="Dismiss outcome" onClick={onDismiss}>
          <X size={12} />
        </button>
      )}
    </div>
  );
}

export function DecisionCard({
  decision: d, kagehaUrl, variant = "inline", uiState, onDecideApproval, onAnswerQuestion, onResumeBrowser, onRefresh, onSettled,
}: Props) {
  const [answer, setAnswer] = useState("");
  const [localBusy, setLocalBusy] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());

  useEffect(() => {
    if (!d.expires_at) return;
    setNowMs(Date.now());
    const id = window.setInterval(() => setNowMs(Date.now()), 30_000);
    return () => window.clearInterval(id);
  }, [d.expires_at]);

  const busy = uiState?.busy ?? localBusy;
  const conflictMsg = uiState?.conflict ?? null;

  const meta = d.meta || {};
  const expiry = formatExpiry(d.expires_at, nowMs);
  const isExpired = Boolean(expiry?.expired);
  const action = meta.action || (d as any).action;
  const binding = meta.binding || meta.account || (d as any).account;
  const resource = meta.resource || meta.recipient || (d as any).recipient;
  const risk = meta.risk_class;
  const amount = meta.amount_cents || (d as any).amount_cents;

  const chips: Array<{ label: string; value: string; tone?: string }> = [];
  if (action) chips.push({ label: "Action", value: String(action) });
  if (binding) chips.push({ label: "Binding", value: String(binding) });
  if (resource) chips.push({ label: "Resource", value: String(resource) });
  if (amount != null && Number.isFinite(Number(amount)) && Number(amount) > 0) {
    chips.push({ label: "Amount", value: formatAmount(Number(amount), meta.currency || (d as any).currency) });
  }
  if (risk) chips.push({ label: "Risk", value: String(risk), tone: riskTone(risk) });

  const handleApproval = async (choice: "approve" | "deny") => {
    if (isExpired) return;
    const res = await onDecideApproval(d, choice);
    if (res.ok) {
      onSettled?.({
        id: d.id, kind: d.kind,
        summary: `${choice === "approve" ? "Approved" : "Denied"}${action ? ` · ${action}` : ""}`,
        tone: choice === "approve" ? "ok" : "danger",
      });
    }
  };

  const handleQuestion = async (skip: boolean) => {
    const trimmed = answer.trim();
    if ((!skip && !trimmed) || (!skip && isExpired)) return;
    const ok = await onAnswerQuestion(d, trimmed, skip);
    if (ok) {
      setAnswer("");
      onSettled?.({ id: d.id, kind: d.kind, summary: skip ? "Skipped question" : "Answered question", tone: "ok" });
    }
  };

  const handleResume = async () => {
    if (!onResumeBrowser) return;
    const ok = await onResumeBrowser(d);
    if (ok) onSettled?.({ id: d.id, kind: d.kind, summary: "Resumed after browser handoff", tone: "ok" });
  };

  const handleRefreshClick = async () => {
    setLocalBusy("refresh");
    try {
      await onRefresh(d.id);
    } finally {
      setLocalBusy(null);
    }
  };

  const isSecret = d.kind === "secret_handoff";
  const isBrowser = d.kind === "browser_handoff";
  const isApproval = d.kind === "approval";

  const heading = isApproval
    ? (d.title || "Approval Requested")
    : isSecret
      ? (d.title || "Secure input required")
      : isBrowser
        ? (d.title || "Your Turn in Browser")
        : (d.title || "Quick Question");

  const icon = isApproval
    ? <ShieldAlert size={14} style={{ color: "var(--warn)", flexShrink: 0 }} />
    : isSecret
      ? <Lock size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />
      : isBrowser
        ? <Globe size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />
        : <HelpCircle size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />;

  const description = isSecret
    ? (d.purpose || meta.purpose || d.detail || "Enter sensitive details securely in Kageha's vault form.")
    : isBrowser
      ? (d.purpose || d.detail || "Complete the browser step, then let Yori resume.")
      : (d.detail || "Review details before continuing.");

  const secretUrl = safeHref(d.handoff_url);
  const browserUrl = safeHref(d.handoff_url) || (kagehaUrl ? safeHref(`${kagehaUrl}/?session=${encodeURIComponent(d.kageha_session_id)}&focus=browser&surface=browser`) : null);

  return (
    <div className={`decision-card ${variant} ${isApproval ? "attention" : ""}`} role="region" aria-label={heading}>
      <div className="between" style={{ marginBottom: 6, gap: 8 }}>
        <span className="row" style={{ gap: 6, fontWeight: 650, fontSize: 13 }}>
          {icon}
          <span>{heading}</span>
        </span>
        {expiry && <span className={`pill tabular ${expiry.expired ? "danger" : "warn"}`}>{expiry.label}</span>}
      </div>

      {isApproval && chips.length > 0 && (
        <div className="decision-chips">
          {chips.map((c) => (
            <span key={c.label} className={`decision-chip ${c.tone || ""}`}>
              <span className="decision-chip-k">{c.label}</span>
              <span className="mono">{c.value}</span>
            </span>
          ))}
        </div>
      )}

      <p className="decision-desc">{description}</p>

      {(conflictMsg || isExpired) && (
        <div className="decision-conflict" role="alert">
          <span className="row" style={{ gap: 6, minWidth: 0 }}>
            <AlertTriangle size={13} style={{ flexShrink: 0 }} />
            <span>{conflictMsg || "Expired — refresh to check latest status."}</span>
          </span>
          <button
            type="button" className="btn sm primary" disabled={busy !== null}
            onClick={() => void handleRefreshClick()}
          >
            <RefreshCw size={12} /> {busy === "refresh" ? "Refreshing…" : "Refresh"}
          </button>
        </div>
      )}

      {isApproval && (
        <div className="row" style={{ marginTop: 8 }}>
          <button type="button" className="btn primary sm" disabled={busy !== null || Boolean(conflictMsg) || isExpired} onClick={() => void handleApproval("approve")}>
            <Check size={13} /> {busy === "approve" ? "Approving…" : "Approve"}
          </button>
          <button type="button" className="btn danger sm" disabled={busy !== null || Boolean(conflictMsg) || isExpired} onClick={() => void handleApproval("deny")}>
            {busy === "deny" ? "Denying…" : "Deny"}
          </button>
        </div>
      )}

      {isSecret && (
        <div className="row" style={{ marginTop: 8 }}>
          {secretUrl && !isExpired ? (
            <a className="btn primary sm" href={secretUrl} target="_blank" rel="noreferrer">
              <Lock size={13} /> Open Secure Form <ExternalLink size={12} />
            </a>
          ) : (
            <span className="subtle">{isExpired ? "Secure form expired — refresh to check status." : "Secure form link unavailable — refresh to check status."}</span>
          )}
        </div>
      )}

      {isBrowser && (
        <div className="row" style={{ marginTop: 8 }}>
          {browserUrl && !isExpired && (
            <a className="btn primary sm" href={browserUrl} target="_blank" rel="noreferrer">
              Take Over Browser <ExternalLink size={12} />
            </a>
          )}
          {onResumeBrowser && (
            <button type="button" className="btn sm" disabled={busy !== null || isExpired} onClick={() => void handleResume()}>
              {busy === "resume" ? "Resuming…" : "I'm Done — Resume"}
            </button>
          )}
        </div>
      )}

      {!isApproval && !isSecret && !isBrowser && (
        <form className="stack" style={{ gap: 6, marginTop: 8 }} onSubmit={(e) => { e.preventDefault(); void handleQuestion(false); }}>
          <input
            aria-label="Reply to question"
            value={answer}
            onChange={(e) => setAnswer(e.target.value)}
            placeholder="Type your answer…"
            disabled={busy !== null || isExpired}
          />
          <div className="row">
            <button type="submit" className="btn primary sm" disabled={busy !== null || isExpired || !answer.trim()}>
              {busy === "reply" ? "Sending…" : "Reply"}
            </button>
            <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void handleQuestion(true)}>
              Skip
            </button>
          </div>
        </form>
      )}
    </div>
  );
}
