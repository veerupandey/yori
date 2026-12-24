import { useState } from "react";
import { AlertTriangle, Check, ChevronDown, ChevronUp } from "lucide-react";
import { LivePlan } from "../api";

const TERMINAL = new Set(["done", "failed", "skipped"]);
const GLYPH: Record<string, string> = { done: "✓", in_progress: "●", failed: "⚠", skipped: "–" };

export function LivePlanCard({ plan, threadTitle }: { plan: LivePlan; threadTitle?: string }) {
  const [expanded, setExpanded] = useState(false);
  const steps = Array.isArray(plan.steps) ? plan.steps : [];
  const total = Math.max(plan.total || 0, steps.length);
  if (!total) return null;

  const doneCount = plan.done ?? steps.filter((s) => s.status === "done").length;
  const hasFailed = steps.some((s) => s.status === "failed");
  const activeIdx = steps.findIndex((s) => s.status === "in_progress");
  const isComplete = plan.finished_ms != null || (steps.length > 0 && steps.every((s) => TERMINAL.has(s.status)));
  const currentStep = activeIdx >= 0 ? activeIdx + 1 : Math.min(doneCount + 1, total);
  const focus = plan.focus || (activeIdx >= 0 ? steps[activeIdx].title : steps[steps.length - 1]?.title) || "Working…";
  const visible = steps.slice(0, 12);
  const overflow = Math.max(0, steps.length - visible.length);

  if (isComplete && !expanded) {
    return (
      <div className="live-plan-wrap">
        <button type="button" className={`live-plan-pill ${hasFailed ? "warn" : ""}`} aria-expanded={false} onClick={() => setExpanded(true)}>
          {hasFailed ? <AlertTriangle size={12} /> : <Check size={12} />}
          <span className="tabular">{hasFailed ? `Completed with issues (${doneCount}/${total})` : `${total} ${total === 1 ? "step" : "steps"}`}{threadTitle ? ` · ${threadTitle}` : ""}</span>
          <ChevronDown size={12} />
        </button>
      </div>
    );
  }

  return (
    <div className={`live-plan-card ${isComplete ? "completed" : ""}`} role="region" aria-label="Task progress">
      <button type="button" className="live-plan-head" aria-expanded={expanded} onClick={() => setExpanded((v) => !v)}>
        <span className="live-plan-summary">
          {isComplete
            ? (hasFailed ? <AlertTriangle size={13} style={{ color: "var(--warn)", flexShrink: 0 }} /> : <Check size={13} style={{ color: "var(--success)", flexShrink: 0 }} />)
            : <span className="plan-pulse-dot" aria-hidden="true" />}
          <span className="tabular" style={{ fontWeight: 600, flexShrink: 0 }}>
            {isComplete ? (hasFailed ? `Completed with issues (${doneCount}/${total})` : `${doneCount}/${total} steps`) : `Step ${currentStep} of ${total}`}
          </span>
          <span className="subtle">·</span>
          <span className="live-plan-focus">{focus}</span>
        </span>
        <span className="live-plan-toggle">{expanded ? <>Hide <ChevronUp size={13} /></> : <>Expand <ChevronDown size={13} /></>}</span>
      </button>
      {expanded && (
        <ol className="plan-steps">
          {visible.map((s, i) => {
            const st = s.status || "pending";
            return <li key={i} className={`plan-step ${st}`}><span className="plan-step-mark" aria-hidden="true">{GLYPH[st] || "○"}</span><span>{s.title}</span></li>;
          })}
          {overflow > 0 && <li className="plan-step skipped"><span className="plan-step-mark" aria-hidden="true">…</span><span>+{overflow} more</span></li>}
        </ol>
      )}
    </div>
  );
}
