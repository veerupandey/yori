import { useEffect, useMemo, useState } from "react";
import { AlertTriangle, Check, ExternalLink, Globe, HelpCircle, Lock, Mail, RefreshCw, ShieldAlert, X } from "lucide-react";
import { PendingDecision, PendingDecisionMeta, QuestionField, toMs } from "../api";

export type ApprovalScope = "once" | "session" | "full";
export interface DecisionOutcome { id: string; kind: string; summary: string; tone: "ok" | "warn" | "danger"; }
export interface DecisionUiState { busy?: string; conflict?: string; }
export interface ApprovalResult { ok: boolean; scope?: ApprovalScope; allowlisted?: boolean; conflict?: boolean; error?: string; }

export function getQuestionRenderMode(meta?: PendingDecisionMeta | null) {
  const options = Array.isArray(meta?.options)
    ? meta!.options.filter((o): o is string => typeof o === "string" && o.trim().length > 0)
    : [];
  const fields: QuestionField[] = Array.isArray(meta?.fields)
    ? meta!.fields.filter((f): f is QuestionField => Boolean(f && typeof f === "object" && typeof f.id === "string" && f.id.trim().length > 0))
    : [];
  const allowCustom = meta?.allow_custom !== false;
  // Legacy rows with `has_fields:true, allow_custom:false` and no `fields`
  // array must prompt refresh instead of rendering a free-text input that Kageha will reject.
  const needsFieldRefresh = Boolean(meta?.has_fields === true && fields.length === 0 && !allowCustom);
  const showFreeText = !needsFieldRefresh && (allowCustom || (options.length === 0 && fields.length === 0));
  return { options, fields, allowCustom, needsFieldRefresh, showFreeText };
}

export function buildStructuredAnswers(
  fields: QuestionField[],
  values: Record<string, string | string[] | boolean>,
): { ok: true; answers: Record<string, unknown> } | { ok: false; error: string } {
  const answers: Record<string, unknown> = {};
  for (const f of fields) {
    const label = (f.label || f.id).trim();
    const raw = values[f.id];
    if (f.type === "checkbox") {
      const picked = Array.isArray(raw) ? raw.map((v) => String(v).trim()).filter(Boolean) : [];
      if (picked.length === 0) {
        if (f.required) return { ok: false, error: `Choose at least one option for '${label}'.` };
        continue;
      }
      answers[f.id] = Array.from(new Set(picked));
    } else if (f.type === "confirm") {
      if (typeof raw === "boolean") {
        answers[f.id] = raw;
      } else if (f.required) {
        return { ok: false, error: `Choose Yes or No for '${label}'.` };
      }
    } else {
      const text = typeof raw === "string" ? raw.trim() : "";
      if (!text) {
        if (f.required) return { ok: false, error: `'${label}' is required.` };
        continue;
      }
      answers[f.id] = text;
    }
  }
  return { ok: true, answers };
}

interface Props {
  decision: PendingDecision; kagehaUrl?: string; variant?: "inline" | "inspector"; uiState?: DecisionUiState;
  onDecideApproval: (d: PendingDecision, decision: "approve" | "deny", scope: ApprovalScope) => Promise<ApprovalResult>;
  onAnswerQuestion: (d: PendingDecision, answer: string, skip?: boolean, answers?: Record<string, unknown>) => Promise<boolean>;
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

const riskTone = (r: unknown) => {
  if (typeof r !== "string") return r ? "warn" : "";
  const k = r.trim().toLowerCase();
  return k === "high" || k === "critical" ? "danger" : k === "medium" || k === "elevated" ? "warn" : "";
};

function staleReasonMessage(reason: unknown): string {
  switch (reason) {
    case "same_revision_mutation":
      return "Details changed at the same revision — review in Kageha or stop this run.";
    case "conflict":
      return "This approval changed or was already decided — refresh or stop this run.";
    case "legacy_revision":
      return "This approval needs a fresh revision — refresh or review in Kageha.";
    default:
      return "This approval is stale and can no longer be confirmed here — refresh or stop this run.";
  }
}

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
  const [fieldValues, setFieldValues] = useState<Record<string, string | string[] | boolean>>({});
  const [fieldError, setFieldError] = useState<string | null>(null);
  const [localBusy, setLocalBusy] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [selectedScope, setSelectedScope] = useState<ApprovalScope>("once");

  useEffect(() => {
    setAnswer("");
    setFieldValues({});
    setFieldError(null);
  }, [d.id, d.meta?.parked_occ]);

  useEffect(() => {
    if (!d.expires_at) return;
    setNowMs(Date.now());
    const id = window.setInterval(() => setNowMs(Date.now()), 30_000);
    return () => window.clearInterval(id);
  }, [d.expires_at]);

  const busy = uiState?.busy ?? localBusy;
  const meta = (d.meta || {}) as Record<string, any>;
  const isStale = d.status === "stale";
  const conflictMsg = uiState?.conflict ?? (isStale ? staleReasonMessage(meta.stale_reason) : null);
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
    meta.risk_class != null && meta.risk_class !== "" && {
      label: "Risk",
      value: typeof meta.risk_class === "string" && meta.risk_class.trim() ? meta.risk_class.trim() : "Unknown",
      tone: riskTone(meta.risk_class),
    },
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
    if (skip && d.decision_id === "pending") return;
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

      {!isApproval && !isSecret && !isBrowser && (() => {
        const { options: declaredOptions, fields: declaredFields, needsFieldRefresh, showFreeText } = getQuestionRenderMode(d.meta);
        const pickOption = async (opt: string) => {
          if (busy || isExpired) return;
          if (await onAnswerQuestion(d, opt, false)) {
            onSettled?.({ id: d.id, kind: d.kind, summary: `Replied: ${opt}`, tone: "ok" });
          }
        };
        const submitStructured = async () => {
          if (busy || isExpired) return;
          const built = buildStructuredAnswers(declaredFields, fieldValues);
          if (!built.ok) { setFieldError(built.error); return; }
          setFieldError(null);
          if (await onAnswerQuestion(d, "", false, built.answers)) {
            setFieldValues({});
            onSettled?.({ id: d.id, kind: d.kind, summary: "Submitted form response", tone: "ok" });
          }
        };
        const setField = (fid: string, v: string | string[] | boolean) => { setFieldError(null); setFieldValues((p) => ({ ...p, [fid]: v })); };
        const toggleCheckbox = (fid: string, val: string) => {
          setFieldError(null);
          setFieldValues((p) => {
            const cur = Array.isArray(p[fid]) ? p[fid] as string[] : [];
            return { ...p, [fid]: cur.includes(val) ? cur.filter((v) => v !== val) : [...cur, val] };
          });
        };
        const renderField = (f: QuestionField) => {
          const val = fieldValues[f.id], dis = busy !== null || isExpired, fopts = Array.isArray(f.options) ? f.options : [];
          if (f.type === "textarea") return <textarea aria-label={f.label} rows={2} value={typeof val === "string" ? val : ""} placeholder={f.placeholder || ""} disabled={dis} onChange={(e) => setField(f.id, e.target.value)} />;
          if (f.type === "select") return <select aria-label={f.label} value={typeof val === "string" ? val : ""} disabled={dis} onChange={(e) => setField(f.id, e.target.value)}><option value="">Choose…</option>{fopts.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}</select>;
          if (f.type === "radio" || f.type === "confirm") {
            const pills: Array<{ key: string; label: string; v: string | boolean }> = f.type === "confirm"
              ? [{ key: "t", label: "Yes", v: true }, { key: "f", label: "No", v: false }]
              : fopts.map((o) => ({ key: o.value, label: o.label, v: o.value }));
            return <div className="row" role="radiogroup" aria-label={f.label} style={{ gap: 6, flexWrap: "wrap" }}>{pills.map((o) => <button key={o.key} type="button" role="radio" aria-checked={val === o.v} className={`scope-pill ${val === o.v ? "active" : ""}`} disabled={dis} onClick={() => setField(f.id, o.v)}>{o.label}</button>)}</div>;
          }
          if (f.type === "checkbox") {
            return <div className="row" role="group" aria-label={f.label} style={{ gap: 6, flexWrap: "wrap" }}>{fopts.map((o) => { const on = Array.isArray(val) && val.includes(o.value); return <button key={o.value} type="button" aria-pressed={on} className={`scope-pill ${on ? "active" : ""}`} disabled={dis} onClick={() => toggleCheckbox(f.id, o.value)}>{o.label}</button>; })}</div>;
          }
          return <input aria-label={f.label} value={typeof val === "string" ? val : ""} placeholder={f.placeholder || ""} disabled={dis} onChange={(e) => setField(f.id, e.target.value)} />;
        };
        return (
          <form className="stack" style={{ gap: 8, marginTop: 8 }} onSubmit={(e) => {
            e.preventDefault();
            if (declaredFields.length > 0 && !answer.trim()) void submitStructured();
            else void handleQuestion(false);
          }}>
            {declaredOptions.length > 0 && (
              <div className="row" role="group" aria-label="Question options" style={{ gap: 6, flexWrap: "wrap" }}>
                {declaredOptions.map((opt) => (
                  <button key={opt} type="button" className="btn sm" disabled={busy !== null || isExpired} onClick={() => void pickOption(opt)}>{opt}</button>
                ))}
              </div>
            )}
            {declaredFields.length > 0 && (
              <div className="stack" style={{ gap: 8 }}>
                {declaredFields.map((f) => <div key={f.id} className="stack" style={{ gap: 4 }}><label style={{ fontSize: 12, fontWeight: 600 }}>{f.label}{f.required ? " *" : ""}</label>{renderField(f)}</div>)}
                {fieldError && <div className="subtle" role="alert" style={{ color: "var(--danger)" }}>{fieldError}</div>}
                <div className="row"><button type="button" className="btn primary sm" disabled={busy !== null || isExpired} onClick={() => void submitStructured()}>{busy === "reply" ? "Sending…" : "Submit form"}</button></div>
              </div>
            )}
            {needsFieldRefresh && (
              <div className="row" role="status" style={{ gap: 8 }}>
                <span className="subtle">Refresh to load the required form fields.</span>
                <button type="button" className="btn sm primary" disabled={busy !== null} onClick={() => void handleRefresh()}>
                  <RefreshCw size={12} /> {busy === "refresh" ? "Refreshing…" : "Refresh"}
                </button>
              </div>
            )}
            {showFreeText && (
              <input aria-label="Reply to question" value={answer} onChange={(e) => setAnswer(e.target.value)} placeholder={declaredOptions.length > 0 || declaredFields.length > 0 ? "Or type a custom answer…" : "Type your answer…"} disabled={busy !== null || isExpired} />
            )}
            <div className="row">
              {showFreeText && <button type="submit" className="btn primary sm" disabled={busy !== null || isExpired || !answer.trim()}>{busy === "reply" ? "Sending…" : "Reply"}</button>}
              {d.decision_id !== "pending" && <button type="button" className="btn sm" disabled={busy !== null} onClick={() => void handleQuestion(true)}>Skip</button>}
            </div>
          </form>
        );
      })()}
    </div>
  );
}
