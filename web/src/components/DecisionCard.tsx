import { useEffect, useMemo, useState } from "react";
import { AlertTriangle, Check, ExternalLink, Globe, HelpCircle, Lock, Mail, RefreshCw, ShieldAlert, X } from "lucide-react";
import { PendingDecision, toMs } from "../api";

export type ApprovalScope = "once" | "session" | "full";
export interface DecisionOutcome { id: string; kind: string; summary: string; tone: "ok" | "warn" | "danger"; }
export interface DecisionUiState { busy?: string; conflict?: string; }
export interface ApprovalResult { ok: boolean; scope?: ApprovalScope; allowlisted?: boolean; conflict?: boolean; error?: string; }

interface Props {
  decision: PendingDecision; kagehaUrl?: string; variant?: "inline" | "inspector"; uiState?: DecisionUiState;
  onDecideApproval: (d: PendingDecision, decision: "approve" | "deny", scope: ApprovalScope) => Promise<ApprovalResult>;
  onAnswerQuestion: (d: PendingDecision, answer: string, skip?: boolean) => Promise<boolean>;
  onResumeBrowser?: (d: PendingDecision) => Promise<boolean>;
  onRefresh: (decisionId?: string) => Promise<boolean>;
  onSettled?: (outcome: DecisionOutcome) => void;
}

const SCOPE_LABELS: Record<ApprovalScope, string> = { once: "Just this once", session: "For this topic", full: "Standing rule" };
const safeHref = (url?: string | null) => {
  const t = url?.trim();
  return t && /^(https?:\/\/|\/(?![/\\]))/i.test(t) ? t : null;
};
const approvalOutcomeLabel = (scope: ApprovalScope, allowlisted?: boolean) =>
  scope === "full" ? (allowlisted === true ? "Approved · always" : "Approved · once (standing rule not saved)") : scope === "session" ? "Approved · session" : "Approved · once";

function formatExpiry(expiresAt: number | null | undefined, nowMs: number) {
  if (!expiresAt) return null;
  const ms = toMs(expiresAt), diffMin = Math.ceil((ms - nowMs) / 60_000);
  if (diffMin <= 0) return { label: "Expired", expired: true };
  return diffMin < 60 ? { label: `${diffMin}m left`, expired: false } : { label: `Until ${new Date(ms).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}`, expired: false };
}

function formatAmount(cents: number, currency?: string) {
  const code = (currency || "USD").trim().toUpperCase();
  try { return new Intl.NumberFormat(undefined, { style: "currency", currency: code }).format(cents / 100); } catch { return `${(cents / 100).toFixed(2)} ${code}`; }
}

const riskTone = (r?: string) => {
  const k = (r || "").toLowerCase();
  return k === "high" || k === "critical" ? "danger" : k === "medium" || k === "elevated" ? "warn" : "";
};

export function DecisionOutcomeStrip({ outcome, onDismiss }: { outcome: DecisionOutcome; onDismiss?: () => void }) {
  return (
    <div className={`decision-outcome ${outcome.tone}`} role="status">
      <span className="row" style={{ gap: 6, minWidth: 0 }}>
        {outcome.tone === "ok" ? <Check size={13} /> : outcome.tone === "danger" ? <X size={13} /> : <AlertTriangle size={13} />}
        <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{outcome.summary}</span>
      </span>
      {onDismiss && <button type="button" className="btn ghost icon-only" style={{ width: 22, height: 22, padding: 2 }} aria-label="Dismiss outcome" onClick={onDismiss}><X size={12} /></button>}
    </div>
  );
}

export function DecisionCard({ decision: d, kagehaUrl, variant = "inline", uiState, onDecideApproval, onAnswerQuestion, onResumeBrowser, onRefresh, onSettled }: Props) {
  const [answer, setAnswer] = useState("");
  const [localBusy, setLocalBusy] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [selectedScope, setSelectedScope] = useState<ApprovalScope>("once");

  useEffect(() => {
    if (!d.expires_at) return;
    setNowMs(Date.now());
    const id = window.setInterval(() => setNowMs(Date.now()), 30_000);
    return () => window.clearInterval(id);
  }, [d.expires_at]);

  const busy = uiState?.busy ?? localBusy;
  const conflictMsg = uiState?.conflict ?? null;
  const meta = (d.meta || {}) as Record<string, any>;
  const provenance = meta.provenance || (d as any).provenance;
  const isForwarded = provenance === "owner_forwarded";
  const isUntrusted = isForwarded || provenance === "imported_document" || provenance === "untrusted";
  const isRestricted = Boolean(meta.restricted);
  const isDelegated = Boolean(meta.delegated);
  const isSpecialist = String(meta.risk_class || "").trim().toLowerCase() === "specialist";
  const workerTitle = typeof meta.worker_title === "string" && meta.worker_title.trim() ? meta.worker_title.trim() : "A staff member";

  const allowedScopes = useMemo<ApprovalScope[]>(() => {
    if (isDelegated || isSpecialist) return ["once"];
    const raw = Array.isArray(meta.eligible_scopes) ? meta.eligible_scopes : [];
    const list = (["once", "session", "full"] as ApprovalScope[]).filter((s) =>
      s === "once" ? raw.length === 0 || raw.includes("once")
        : !isRestricted && !isUntrusted && (s !== "full" || meta.standing_grant_eligible !== false) && raw.includes(s),
    );
    return list.length ? list : ["once"];
  }, [isDelegated, isRestricted, isSpecialist, isUntrusted, meta.eligible_scopes, meta.standing_grant_eligible]);

  const scopesKey = allowedScopes.join(",");
  useEffect(() => { setSelectedScope((cur) => (allowedScopes.includes(cur) ? cur : "once")); }, [d.id, scopesKey]);

  const expiry = formatExpiry(d.expires_at, nowMs);
  const isExpired = Boolean(expiry?.expired);
  const action = meta.action || (d as any).action;
  const binding = meta.binding || meta.account || (d as any).account;
  const resource = meta.resource || meta.recipient || (d as any).recipient;
  const amount = meta.amount_cents || (d as any).amount_cents;
  const chips = [
    action && { label: "Action", value: String(action) },
    binding && { label: "Account", value: String(binding) },
    resource && { label: "Target", value: String(resource) },
    amount != null && Number.isFinite(Number(amount)) && Number(amount) > 0 && { label: "Amount", value: formatAmount(Number(amount), meta.currency || (d as any).currency) },
    meta.risk_class && { label: "Risk", value: String(meta.risk_class), tone: riskTone(meta.risk_class) },
  ].filter(Boolean) as Array<{ label: string; value: string; tone?: string }>;

  const handleApproval = async (choice: "approve" | "deny") => {
    if (isExpired) return;
    const scope: ApprovalScope = choice === "approve" && allowedScopes.includes(selectedScope) ? selectedScope : "once";
    const res = await onDecideApproval(d, choice, scope);
    if (!res.ok) return;
    if (choice === "deny") { onSettled?.({ id: d.id, kind: d.kind, summary: `Denied${action ? ` · ${action}` : ""}`, tone: "danger" }); return; }
    if (res.scope !== "once" && res.scope !== "session" && res.scope !== "full") return;
    onSettled?.({ id: d.id, kind: d.kind, summary: `${approvalOutcomeLabel(res.scope, res.allowlisted)}${action ? ` · ${action}` : ""}`, tone: res.scope === "full" && !res.allowlisted ? "warn" : "ok" });
  };

  const handleQuestion = async (skip: boolean) => {
    const trimmed = answer.trim();
    if ((!skip && (!trimmed || isExpired))) return;
    if (await onAnswerQuestion(d, trimmed, skip)) {
      setAnswer("");
      onSettled?.({ id: d.id, kind: d.kind, summary: skip ? "Skipped question" : "Answered question", tone: "ok" });
    }
  };

  const handleRefresh = async () => {
    setLocalBusy("refresh");
    try { await onRefresh(d.id); } finally { setLocalBusy(null); }
  };

  const isApproval = d.kind === "approval", isSecret = d.kind === "secret_handoff", isBrowser = d.kind === "browser_handoff";
  const heading = d.title || (isApproval ? "Approval Requested" : isSecret ? "Secure input required" : isBrowser ? "Your Turn in Browser" : "Quick Question");
  const icon = isApproval ? <ShieldAlert size={14} style={{ color: "var(--warn)", flexShrink: 0 }} />
    : isSecret ? <Lock size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />
      : isBrowser ? <Globe size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />
        : <HelpCircle size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />;
  const description = isSecret ? (d.purpose || meta.purpose || d.detail || "Enter sensitive details securely in Kageha's vault form.")
    : isBrowser ? (d.purpose || d.detail || "Complete the browser step, then let Yori resume.")
      : (d.detail || "Review details before continuing.");
  const secretUrl = safeHref(d.handoff_url);
  const browserUrl = secretUrl || (kagehaUrl ? safeHref(`${kagehaUrl}/?session=${encodeURIComponent(d.kageha_session_id)}&focus=browser&surface=browser`) : null);

  return (
    <div className={`decision-card ${variant} ${isApproval ? "attention" : ""}`} role="region" aria-label={heading}>
      <div className="between" style={{ marginBottom: 6, gap: 8 }}>
        <span className="row" style={{ gap: 6, fontWeight: 650, fontSize: 13 }}>{icon}<span>{heading}</span></span>
        {expiry && <span className={`pill tabular ${expiry.expired ? "danger" : "warn"}`}>{expiry.label}</span>}
      </div>

      {isApproval && (chips.length > 0 || isUntrusted || isDelegated) && (
        <div className="decision-chips">
          {isDelegated && <span className="decision-chip warn"><span className="decision-chip-k">Staff</span><span>{workerTitle} (delegated · once only)</span></span>}
          {isUntrusted && <span className="provenance-badge"><Mail size={11} /> {isForwarded ? "Forwarded email · untrusted" : "Imported document · untrusted"}</span>}
          {chips.map((c) => <span key={c.label} className={`decision-chip ${c.tone || ""}`}><span className="decision-chip-k">{c.label}</span><span className="mono">{c.value}</span></span>)}
        </div>
      )}

      <p className="decision-desc">{description}</p>

      {(conflictMsg || isExpired) && (
        <div className="decision-conflict" role="alert">
          <span className="row" style={{ gap: 6, minWidth: 0 }}><AlertTriangle size={13} style={{ flexShrink: 0 }} /><span>{conflictMsg || "Expired — refresh to check latest status."}</span></span>
          <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => void handleRefresh()}><RefreshCw size={12} /> {busy === "refresh" ? "Refreshing…" : "Refresh"}</button>
        </div>
      )}

      {isApproval && (
        <div className="stack" style={{ gap: 8, marginTop: 10 }}>
          <div className="row" style={{ gap: 6, alignItems: "center" }}>
            <span className="subtle" style={{ fontWeight: 600 }}>Scope:</span>
            <div className="scope-pills" role="radiogroup" aria-label="Approval scope">
              {allowedScopes.map((sc) => (
                <button key={sc} type="button" role="radio" aria-checked={selectedScope === sc} disabled={busy !== null || Boolean(conflictMsg) || isExpired} className={`scope-pill ${selectedScope === sc ? "active" : ""}`} onClick={() => setSelectedScope(sc)}>{SCOPE_LABELS[sc]}</button>
              ))}
            </div>
            {(isRestricted || isUntrusted) && <span className="subtle">One-time only</span>}
          </div>
          {selectedScope === "full" && <div className="scope-full-cue" role="note">Adds this command prefix to Kageha's session/workspace allowlist</div>}
          <div className="row">
            <button type="button" className="btn primary sm" disabled={busy !== null || Boolean(conflictMsg) || isExpired} onClick={() => void handleApproval("approve")}><Check size={13} /> {busy === "approve" ? "Approving…" : `Approve (${SCOPE_LABELS[selectedScope]})`}</button>
            <button type="button" className="btn danger sm" disabled={busy !== null || Boolean(conflictMsg) || isExpired} onClick={() => void handleApproval("deny")}>{busy === "deny" ? "Denying…" : "Deny"}</button>
          </div>
        </div>
      )}

      {isSecret && (
        <div className="row" style={{ marginTop: 8 }}>
          {secretUrl && !isExpired
            ? <a className="btn primary sm" href={secretUrl} target="_blank" rel="noreferrer"><Lock size={13} /> Open Secure Form <ExternalLink size={12} /></a>
            : <span className="subtle">{isExpired ? "Secure form expired — refresh to check status." : "Secure form link unavailable — refresh to check status."}</span>}
        </div>
      )}

      {isBrowser && (
        <div className="row" style={{ marginTop: 8 }}>
          {browserUrl && !isExpired && <a className="btn primary sm" href={browserUrl} target="_blank" rel="noreferrer">Take Over Browser <ExternalLink size={12} /></a>}
          {onResumeBrowser && <button type="button" className="btn sm" disabled={busy !== null || isExpired} onClick={async () => { if (await onResumeBrowser(d)) onSettled?.({ id: d.id, kind: d.kind, summary: "Resumed after browser handoff", tone: "ok" }); }}>{busy === "resume" ? "Resuming…" : "I'm Done — Resume"}</button>}
        </div>
      )}

      {!isApproval && !isSecret && !isBrowser && (
        <form className="stack" style={{ gap: 6, marginTop: 8 }} onSubmit={(e) => { e.preventDefault(); void handleQuestion(false); }}>
          <input aria-label="Reply to question" value={answer} onChange={(e) => setAnswer(e.target.value)} placeholder="Type your answer…" disabled={busy !== null || isExpired} />
          <div className="row">
            <button type="submit" className="btn primary sm" disabled={busy !== null || isExpired || !answer.trim()}>{busy === "reply" ? "Sending…" : "Reply"}</button>
            <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void handleQuestion(true)}>Skip</button>
          </div>
        </form>
      )}
    </div>
  );
}
