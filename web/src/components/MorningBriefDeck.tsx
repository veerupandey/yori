import React, { useEffect, useMemo, useState } from "react";
import {
  ArrowRight, CheckCircle2, ChevronLeft, ChevronRight,
  Sparkles, ThumbsDown, ThumbsUp, X,
} from "lucide-react";
import { BriefCard, MorningBrief } from "../api";
import { MarkdownText } from "./MarkdownText";

const MAX_CARDS = 6;
const HEADING_RE = /^#{1,3}\s+(.+)$/;

export interface MorningBriefDeckProps {
  brief: MorningBrief;
  dismissed: boolean;
  onDismiss: () => void;
  onReopen: () => void;
  onFollowUp: (prompt: string) => void;
  onSaveMemoryNote: (line: string) => Promise<boolean>;
}

function summarizeChunkTitle(chunk: string, index: number): { title: string; body: string } {
  const lines = chunk.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  if (!lines.length) return { title: `Item ${index + 1}`, body: "" };
  const first = lines[0];
  const boldMatch = first.match(/^\*\*([^*]+)\*\*[:\s-]*(.*)$/);
  if (boldMatch) {
    const rest = [boldMatch[2], ...lines.slice(1)].filter(Boolean).join("\n").trim();
    return { title: boldMatch[1].trim(), body: rest || first };
  }
  const cleanFirst = first.replace(/^[-*•\d.)]+\s+/, "").replace(/\*\*/g, "").trim();
  if (lines.length === 1) {
    const shortTitle = cleanFirst.length <= 54 ? cleanFirst : `${cleanFirst.slice(0, 51).trimEnd()}…`;
    return { title: shortTitle || `Item ${index + 1}`, body: chunk.trim() };
  }
  const title = cleanFirst.length <= 60 ? cleanFirst : `${cleanFirst.slice(0, 57).trimEnd()}…`;
  return { title: title || `Item ${index + 1}`, body: lines.slice(1).join("\n").trim() };
}

function collapseToMaxCards(cards: BriefCard[]): BriefCard[] {
  if (cards.length <= MAX_CARDS) return cards;
  const head = cards.slice(0, MAX_CARDS - 1);
  const tail = cards.slice(MAX_CARDS - 1);
  const mergedBody = tail
    .map((c) => {
      const content = (c.body || c.summary || "").trim();
      return c.title ? `**${c.title}**${content ? `\n${content}` : ""}` : content;
    })
    .filter(Boolean)
    .join("\n\n");
  return [
    ...head,
    { id: tail[0]?.id || "card-more", title: "More from today's brief", body: mergedBody },
  ];
}

export function normalizeBriefCards(brief: MorningBrief): BriefCard[] {
  if (Array.isArray(brief.cards) && brief.cards.length >= 1) {
    return collapseToMaxCards(
      brief.cards.map((card, idx) => ({
        ...card,
        id: card.id || `brief-card-${idx}`,
        title: (card.title || `Item ${idx + 1}`).trim(),
      })),
    );
  }

  const rawBody = (brief.body || "").trim();
  if (!rawBody) return [{ id: "brief-card-0", title: brief.title || "Morning Brief", body: "" }];

  const sections: BriefCard[] = [];
  let title: string | null = null, buf: string[] = [], sawHeading = false;
  const flush = () => {
    const body = buf.join("\n").trim();
    buf = [];
    if (title !== null) sections.push({ id: `brief-sec-${sections.length}`, title, body });
    else if (body) sections.push({ id: `brief-sec-${sections.length}`, title: brief.title || summarizeChunkTitle(body, sections.length).title, body });
  };
  for (const line of rawBody.split(/\r?\n/)) {
    const hm = line.match(HEADING_RE);
    if (hm) { sawHeading = true; flush(); title = hm[1].trim(); }
    else buf.push(line);
  }
  if (sawHeading) { flush(); if (sections.length) return collapseToMaxCards(sections); }

  let chunks = rawBody.split(/\n{2,}/).map((c) => c.trim()).filter(Boolean);
  if (chunks.length === 1) {
    const lines = chunks[0].split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
    if (lines.length >= 2 && lines.every((l) => /^[-*•]\s+/.test(l) || /^\d+\.\s+/.test(l))) chunks = lines;
  }
  return collapseToMaxCards(chunks.map((c, i) => ({ id: `brief-chunk-${i}`, ...summarizeChunkTitle(c, i) })));
}

function formatCoverageTime(raw?: number | string): string | null {
  if (raw == null || raw === "") return null;
  const ms = typeof raw === "number" ? (raw > 1e11 ? raw : raw * 1000) : Date.parse(String(raw));
  if (Number.isNaN(ms)) return String(raw);
  return new Date(ms).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
}

export function MorningBriefDeck({
  brief, dismissed, onDismiss, onReopen, onFollowUp, onSaveMemoryNote,
}: MorningBriefDeckProps) {
  const cards = useMemo(() => normalizeBriefCards(brief), [brief]);
  const [index, setIndex] = useState(0);
  const [votes, setVotes] = useState<Record<string, "up" | "down">>({});
  const [savingVote, setSavingVote] = useState(false);
  const [steerDraft, setSteerDraft] = useState("");
  const [savingSteer, setSavingSteer] = useState(false);
  const [steerSaved, setSteerSaved] = useState(false);

  useEffect(() => {
    setIndex(0);
    setVotes({});
  }, [brief.id, brief.date_local]);

  const safeIndex = Math.min(Math.max(0, index), Math.max(0, cards.length - 1));
  const card = cards[safeIndex];
  const total = cards.length;
  const isFirst = safeIndex === 0;
  const isLast = safeIndex === total - 1;
  const cardKey = card?.id || `idx-${safeIndex}`;
  const activeVote = votes[cardKey];

  const coverage = brief.coverage;
  const ledgerAnchor = brief.ledger_anchor;
  const hasCoverage = Boolean(coverage) || Boolean(ledgerAnchor);
  const checkedSources = Array.isArray(coverage?.checked_sources) ? coverage.checked_sources : [];
  const skippedSources = Array.isArray(coverage?.skipped) ? coverage.skipped : [];
  const generatedTime = formatCoverageTime(coverage?.generated_at);

  const handleVote = async (dir: "up" | "down") => {
    if (!card || savingVote || activeVote === dir) return;
    const line = dir === "up"
      ? `Morning Brief: more like "${card.title}"`
      : `Morning Brief: less of "${card.title}"`;
    setSavingVote(true);
    try {
      if (await onSaveMemoryNote(line)) setVotes((prev) => ({ ...prev, [cardKey]: dir }));
    } finally {
      setSavingVote(false);
    }
  };

  const handleSteerSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = steerDraft.trim();
    if (!cleaned || savingSteer) return;
    setSavingSteer(true);
    setSteerSaved(false);
    try {
      const ok = await onSaveMemoryNote(`Curate tomorrow's brief: ${cleaned}`);
      if (ok) {
        setSteerDraft("");
        setSteerSaved(true);
        setTimeout(() => setSteerSaved(false), 3000);
      }
    } finally {
      setSavingSteer(false);
    }
  };

  const handleKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    const tag = (e.target as HTMLElement | null)?.tagName;
    if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return;
    if (e.key === "ArrowLeft" && !isFirst) {
      e.preventDefault();
      setIndex((i) => Math.max(0, i - 1));
    } else if (e.key === "ArrowRight" && !isLast) {
      e.preventDefault();
      setIndex((i) => Math.min(total - 1, i + 1));
    }
  };

  if (dismissed) {
    return (
      <div className="brief-deck-shell" style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: 10 }}>
        <div className="row" style={{ gap: 8 }}>
          <Sparkles size={13} style={{ color: "var(--accent)" }} />
          <span className="subtle">
            Morning Brief ({brief.date_local}) dismissed
          </span>
        </div>
        <button type="button" className="btn ghost sm" onClick={onReopen}>
          Reopen Brief
        </button>
      </div>
    );
  }

  const cardText = (card?.body || card?.summary || "").trim();
  const followUpPrompt = card?.cta_prompt?.trim()
    || `Follow up on "${card?.title || "this brief item"}"${card?.summary ? `: ${card.summary}` : ""}`;

  const cardBtn = (dir: "up" | "down", label: string, icon: React.ReactNode, color: string, bg: string) => {
    const active = activeVote === dir;
    return (
      <button
        type="button"
        className="btn ghost sm"
        disabled={savingVote}
        aria-pressed={active}
        aria-label={label}
        title={active ? "Preference saved" : label}
        onClick={() => void handleVote(dir)}
        style={active ? { color, background: bg, borderColor: "transparent" } : undefined}
      >
        {icon} {label}
      </button>
    );
  };

  return (
    <div className="brief-deck-shell stack" tabIndex={0} role="region" aria-label="Morning Brief Deck" onKeyDown={handleKeyDown}>
      <div className="between" style={{ gap: 10 }}>
        <div className="row" style={{ gap: 8, minWidth: 0 }}>
          <Sparkles size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />
          <strong style={{ fontSize: 13.5, fontFamily: "var(--font-editorial)", fontWeight: 500 }}>{brief.title || "Morning Brief"}</strong>
          <span className="pill">{brief.date_local}</span>
          <span className="pill tabular" aria-live="polite">{safeIndex + 1} / {total}</span>
        </div>
        <div className="row" style={{ gap: 4 }}>
          {total > 1 && (
            <>
              <button type="button" className="btn ghost sm" aria-label="Previous brief card" disabled={isFirst} onClick={() => setIndex((i) => Math.max(0, i - 1))}><ChevronLeft size={14} /> Prev</button>
              <button type="button" className="btn ghost sm" aria-label="Next brief card" disabled={isLast} onClick={() => setIndex((i) => Math.min(total - 1, i + 1))}>Next <ChevronRight size={14} /></button>
            </>
          )}
          <button type="button" className="btn ghost sm" aria-label="Dismiss Morning Brief" onClick={onDismiss}><X size={14} /></button>
        </div>
      </div>

      {total > 1 && (
        <div className="brief-progress-dots" role="tablist" aria-label="Brief cards">
          {cards.map((c, idx) => {
            const active = idx === safeIndex;
            return (
              <button
                key={c.id || idx}
                type="button"
                role="tab"
                className={`brief-progress-dot ${active ? "active" : ""}`}
                aria-selected={active}
                aria-label={`Card ${idx + 1} of ${total}: ${c.title}`}
                onClick={() => setIndex(idx)}
              />
            );
          })}
        </div>
      )}

      {card && (
        <div className="brief-card-stack stack" style={{ gap: 8 }}>
          <div style={{ minWidth: 0 }}>
            <div className="row" style={{ gap: 6 }}>
              <strong style={{ fontSize: 14 }}>{card.title}</strong>
              {card.category && <span className="pill">{card.category}</span>}
              {card.priority && <span className={`pill ${/high|urgent|decision/i.test(card.priority) ? "warn" : ""}`}>{card.priority}</span>}
            </div>
            {card.summary && card.body && card.summary !== card.body && <p className="muted" style={{ margin: "4px 0 0" }}>{card.summary}</p>}
          </div>

          {cardText && (
            <div style={{ fontSize: 13.5, maxHeight: 200, overflowY: "auto" }}>
              <MarkdownText text={cardText} />
            </div>
          )}

          <div className="brief-card-actions">
            <div className="row" style={{ gap: 6 }}>
              {cardBtn("up", "Keep watching", <ThumbsUp size={13} />, "var(--accent)", "var(--accent-soft)")}
              {cardBtn("down", "Show less like this", <ThumbsDown size={13} />, "var(--warn)", "var(--warn-soft)")}
              {activeVote && <span className="subtle" role="status">Preference saved</span>}
            </div>
            <button type="button" className="btn sm" onClick={() => onFollowUp(followUpPrompt)} style={{ borderColor: "var(--accent)", color: "var(--accent)" }}>
              Act / Follow up <ArrowRight size={13} />
            </button>
          </div>
        </div>
      )}

      {isLast && (
        <div className="brief-calm-footer">
          <span className="row subtle" style={{ gap: 6, fontWeight: 500 }}>
            <CheckCircle2 size={14} style={{ color: "var(--success)" }} />
            {skippedSources.length > 0 ? "Reviewed today’s cards (some sources skipped)" : "All caught up for today"}
          </span>
          <button type="button" className="btn ghost sm" onClick={onDismiss}>Done</button>
        </div>
      )}

      <form className="brief-steer-row" onSubmit={(e) => void handleSteerSubmit(e)}>
        <input
          type="text"
          value={steerDraft}
          onChange={(e) => setSteerDraft(e.target.value)}
          placeholder="Curate tomorrow's brief (e.g. skip newsletters, lead with calendar)"
          aria-label="Curate tomorrow's brief"
          style={{ padding: "6px 10px", fontSize: 12.5 }}
          disabled={savingSteer}
        />
        <button type="submit" className="btn sm" disabled={savingSteer || !steerDraft.trim()}>
          {savingSteer ? "Saving…" : steerSaved ? "Saved" : "Save"}
        </button>
      </form>

      {hasCoverage && (
        <div className="brief-coverage-strip">
          {checkedSources.length > 0 && <span>Checked: {checkedSources.join(", ")}</span>}
          {skippedSources.map((s, idx) => {
            const label = typeof s === "string" ? s : s?.source || "";
            const reason = typeof s === "string" ? undefined : s?.reason;
            if (!label) return null;
            return (
              <span key={`${label}-${idx}`} className="pill warn" style={{ fontSize: 11, padding: "1px 7px" }}>
                Skipped {label}{reason ? ` (${reason})` : ""}
              </span>
            );
          })}
          {(ledgerAnchor?.status === "consistent" || ledgerAnchor?.status === "head") && ledgerAnchor.short_hash && (
            <span
              className={`pill ${ledgerAnchor.status === "consistent" ? "ok" : ""} tabular`}
              style={{ fontSize: 11, padding: "1px 7px" }}
              title={
                ledgerAnchor.status === "consistent"
                  ? `Verified SHA-256 receipt ledger head: ${ledgerAnchor.head_hash || ledgerAnchor.short_hash}`
                  : `Latest receipt ledger head: ${ledgerAnchor.head_hash || ledgerAnchor.short_hash} (run yori ledger verify for full chain check)`
              }
            >
              Ledger #{ledgerAnchor.entries} · {ledgerAnchor.short_hash}
            </span>
          )}
          {ledgerAnchor?.status === "invalid" && (
            <span
              className="pill warn tabular"
              style={{ fontSize: 11, padding: "1px 7px" }}
              title={ledgerAnchor.reason || "Receipt ledger integrity check failed"}
            >
              Ledger check failed #{ledgerAnchor.first_bad_seq}
            </span>
          )}
          {generatedTime && <span className="tabular" style={{ marginLeft: "auto" }}>Generated {generatedTime}</span>}
        </div>
      )}
    </div>
  );
}
