import React, { useEffect, useRef, useState } from "react";
import {
  Activity,
  ArrowUp,
  Check,
  CheckCircle2,
  Clock,
  ExternalLink,
  FileText,
  PanelRight,
  Paperclip,
  Pause,
  Play,
  Sparkles,
  Square,
  X,
} from "lucide-react";
import {
  channelLabel,
  DeskMessage,
  FileItem,
  formatRelativeTime,
  friendlyDeliveryStatus,
  Overview,
  OwnerProfile,
} from "../api";
import { Drawer } from "../components/Drawer";
import { MarkdownText } from "../components/MarkdownText";
import { YoriMark } from "../components/YoriMark";

interface Props {
  overview: Overview | null;
  profile: OwnerProfile;
  responsibilities: any[];
  activeModel: string | null;
  draft: string;
  setDraft: (v: string) => void;
  attachedFiles: FileItem[];
  onRemoveAttachment: (token: string) => void;
  onUploadAndAttach: (file: File) => Promise<void>;
  uploading: boolean;
  sending: boolean;
  onSend: (e?: React.FormEvent) => Promise<void>;
  onDecideApproval: (approvalId: string, decision: "approve" | "deny", sessionId: string, threadId: string) => Promise<void>;
  onAnswerQuestion: (questionId: string, sessionId: string, threadId: string, answer: string, skip?: boolean) => Promise<void>;
  onControlThread: (threadId: string, action: "pause" | "resume" | "stop") => Promise<void>;
  onGoConnections: () => void;
  checklistDismissed: boolean;
  onDismissChecklist: () => void;
}

function greetingForNow(name?: string): string {
  const hr = new Date().getHours();
  const salutation = hr < 12 ? "Good morning" : hr < 17 ? "Good afternoon" : "Good evening";
  const first = (name || "").trim().split(/\s+/)[0];
  return first ? `${salutation}, ${first}` : salutation;
}

function dayBucket(tsMs: number): string {
  const ms = tsMs > 1e11 ? tsMs : tsMs * 1000;
  const d = new Date(ms);
  const today = new Date();
  const yest = new Date();
  yest.setDate(today.getDate() - 1);
  if (d.toDateString() === today.toDateString()) return "Today";
  if (d.toDateString() === yest.toDateString()) return "Yesterday";
  return d.toLocaleDateString([], { weekday: "short", month: "short", day: "numeric" });
}

const STARTERS = [
  "Summarize my active tasks and upcoming reminders",
  "Draft a crisp follow-up email for my open thread",
  "Check what needs my attention today",
];

export function DeskView({
  overview,
  profile,
  responsibilities,
  activeModel,
  draft,
  setDraft,
  attachedFiles,
  onRemoveAttachment,
  onUploadAndAttach,
  uploading,
  sending,
  onSend,
  onDecideApproval,
  onAnswerQuestion,
  onControlThread,
  onGoConnections,
  checklistDismissed,
  onDismissChecklist,
}: Props) {
  const [questionDrafts, setQuestionDrafts] = useState<Record<string, string>>({});
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [dragOver, setDragOver] = useState(false);
  const [lightbox, setLightbox] = useState<{ src: string; name: string } | null>(null);
  const [expandedReceipt, setExpandedReceipt] = useState<string | null>(null);
  const bottomRef = useRef<HTMLDivElement>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);

  const messages: DeskMessage[] = overview?.messages ? [...overview.messages].reverse() : [];
  const pendingDecisions = overview?.pending_decisions || [];
  const deliveries = overview?.deliveries || [];
  const threads = overview?.threads || [];
  const activeLinks = (overview?.links || []).filter((l) => l.status === "active");
  const isWorking = threads.some((t) => t.state === "working") || sending;

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages.length, isWorking]);

  useEffect(() => {
    const el = textareaRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${Math.min(el.scrollHeight, 180)}px`;
  }, [draft]);

  function handleDrop(e: React.DragEvent) {
    e.preventDefault();
    setDragOver(false);
    const file = e.dataTransfer.files?.[0];
    if (file) void onUploadAndAttach(file);
  }

  const inspectorContent = (
    <div className="stack" style={{ gap: 16 }}>
      {pendingDecisions.length > 0 && (
        <section className="inspector-section" aria-label="Needs your input">
          <div className="inspector-title">
            <span>Needs Your Input</span>
            <span className="pill warn tabular">{pendingDecisions.length}</span>
          </div>
          {pendingDecisions.map((d) => {
            const expStr = d.expires_at
              ? new Date(d.expires_at > 1e11 ? d.expires_at : d.expires_at * 1000).toLocaleTimeString([], {
                  hour: "numeric",
                  minute: "2-digit",
                })
              : null;
            return (
              <div className="inspector-card attention" key={d.id}>
                <div className="between" style={{ marginBottom: 6 }}>
                  <strong style={{ fontSize: 13 }}>
                    {d.kind === "approval"
                      ? "Approval Requested"
                      : d.kind === "browser_handoff"
                      ? "Verification Handoff"
                      : "Quick Question"}
                  </strong>
                  {expStr && <span className="pill warn">Until {expStr}</span>}
                </div>
                <p style={{ margin: "0 0 10px", fontSize: 13, color: "var(--ink-secondary)" }}>
                  {d.detail || "Review details before continuing."}
                </p>
                {d.kind === "approval" && (
                  <div className="row">
                    <button
                      type="button"
                      className="btn primary sm"
                      onClick={() => onDecideApproval(d.decision_id, "approve", d.kageha_session_id, d.thread_id)}
                    >
                      <Check size={14} /> Approve
                    </button>
                    <button
                      type="button"
                      className="btn danger sm"
                      onClick={() => onDecideApproval(d.decision_id, "deny", d.kageha_session_id, d.thread_id)}
                    >
                      Deny
                    </button>
                  </div>
                )}
                {d.kind === "browser_handoff" && overview && (
                  <a
                    className="btn primary sm"
                    href={`${overview.tenant.kageha_url}/?session=${d.kageha_session_id}&focus=browser&surface=browser`}
                    target="_blank"
                    rel="noreferrer"
                  >
                    Open Handoff <ExternalLink size={13} />
                  </a>
                )}
                {d.kind === "question" && (
                  <div className="stack" style={{ gap: 6 }}>
                    <input
                      aria-label="Reply to question"
                      value={questionDrafts[d.thread_id] || ""}
                      onChange={(e) =>
                        setQuestionDrafts((prev) => ({ ...prev, [d.thread_id]: e.target.value }))
                      }
                      placeholder="Type your answer…"
                    />
                    <div className="row">
                      <button
                        type="button"
                        className="btn primary sm"
                        onClick={() => {
                          const ans = (questionDrafts[d.thread_id] || "").trim();
                          if (!ans) return;
                          void onAnswerQuestion(d.decision_id, d.kageha_session_id, d.thread_id, ans, false);
                          setQuestionDrafts((prev) => ({ ...prev, [d.thread_id]: "" }));
                        }}
                      >
                        Reply
                      </button>
                      <button
                        type="button"
                        className="btn sm"
                        onClick={() => onAnswerQuestion(d.decision_id, d.kageha_session_id, d.thread_id, "", true)}
                      >
                        Skip
                      </button>
                    </div>
                  </div>
                )}
              </div>
            );
          })}
        </section>
      )}

      <section className="inspector-section" aria-label="Active work and follow-ups">
        <div className="inspector-title">
          <span>Active Work</span>
          <span className="tabular">{threads.length + responsibilities.length}</span>
        </div>
        <div className="inspector-card">
          {!threads.length && !responsibilities.length ? (
            <div className="muted" style={{ fontSize: 12.5 }}>
              Quiet right now. Start a conversation to give Yori a task.
            </div>
          ) : (
            <div className="stack" style={{ gap: 0 }}>
              {threads.map((t) => (
                <div className="list-item" key={t.id}>
                  <div className="between" style={{ marginBottom: 4 }}>
                    <strong style={{ fontSize: 13 }}>{t.title || "Active Thread"}</strong>
                    <span
                      className={`pill ${
                        t.state === "working" ? "accent" : t.state === "waiting" ? "warn" : ""
                      }`}
                    >
                      {t.state}
                    </span>
                  </div>
                  <div className="between">
                    <span className="subtle">{channelLabel(t.channel_id)}</span>
                    <div className="row" style={{ gap: 4 }}>
                      {t.state === "paused" ? (
                        <button
                          type="button"
                          className="btn ghost icon-only"
                          title="Resume thread"
                          onClick={() => onControlThread(t.id, "resume")}
                        >
                          <Play size={13} />
                        </button>
                      ) : (
                        <button
                          type="button"
                          className="btn ghost icon-only"
                          title="Pause thread"
                          onClick={() => onControlThread(t.id, "pause")}
                        >
                          <Pause size={13} />
                        </button>
                      )}
                      <button
                        type="button"
                        className="btn ghost icon-only"
                        title="Stop thread"
                        onClick={() => onControlThread(t.id, "stop")}
                      >
                        <Square size={12} />
                      </button>
                    </div>
                  </div>
                </div>
              ))}
              {responsibilities.map((r: any) => (
                <div className="list-item" key={r.id}>
                  <div className="between">
                    <strong style={{ fontSize: 13 }}>{r.title}</strong>
                    <span className="pill accent">{r.state}</span>
                  </div>
                  <div className="subtle" style={{ marginTop: 3 }}>
                    <Clock size={11} style={{ verticalAlign: "-1px", marginRight: 4 }} />
                    {r.wakeup_at
                      ? `Next check ${new Date(r.wakeup_at * 1000).toLocaleString([], {
                          month: "short",
                          day: "numeric",
                          hour: "numeric",
                          minute: "2-digit",
                        })}`
                      : "Watching for events"}
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      </section>

      <section className="inspector-section" aria-label="Channel delivery receipts">
        <div className="inspector-title">
          <span>Recent Deliveries</span>
          <span className="tabular">{Math.min(deliveries.length, 6)}</span>
        </div>
        <div className="inspector-card">
          {!deliveries.length ? (
            <div className="muted" style={{ fontSize: 12.5 }}>
              Confirmed channel receipts appear here separately from task progress.
            </div>
          ) : (
            <div className="stack" style={{ gap: 0 }}>
              {deliveries.slice(0, 6).map((d) => {
                const status = friendlyDeliveryStatus(d.delivery_state);
                const isOpen = expandedReceipt === d.id;
                return (
                  <div
                    className="list-item"
                    key={d.id}
                    style={{ cursor: d.provider_receipt ? "pointer" : "default" }}
                    onClick={() =>
                      d.provider_receipt && setExpandedReceipt(isOpen ? null : d.id)
                    }
                  >
                    <div className="between">
                      <span style={{ fontSize: 13, fontWeight: 600 }}>
                        {channelLabel(d.channel_id)}
                      </span>
                      <span className={`pill ${status.tone}`}>{status.label}</span>
                    </div>
                    <div className="subtle tabular" style={{ marginTop: 2 }}>
                      {formatRelativeTime(d.created_at)}
                      {d.suppression_reason ? ` · ${d.suppression_reason}` : ""}
                    </div>
                    {isOpen && d.provider_receipt && (
                      <div className="subtle mono" style={{ marginTop: 4, fontSize: 11, wordBreak: "break-all" }}>
                        Receipt: {d.provider_receipt}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </div>
      </section>
    </div>
  );

  return (
    <div className="desk-layout">
      <main className="desk-main" aria-label="Personal Desk">
        <div className="desk-header">
          <div>
            <h1 className="desk-greeting">{greetingForNow(profile.name)}</h1>
            <div className="desk-meta">
              <span>
                {activeLinks.length > 0
                  ? `${activeLinks.length} verified channel${activeLinks.length > 1 ? "s" : ""}`
                  : "No messaging channel linked yet"}
              </span>
              {activeModel && (
                <>
                  <span>·</span>
                  <span className="mono" style={{ fontSize: 11.5 }}>{activeModel}</span>
                </>
              )}
            </div>
          </div>

          <button
            type="button"
            className="btn sm inspector-toggle-btn"
            onClick={() => setInspectorOpen(true)}
          >
            <PanelRight size={15} />
            Activity
            {pendingDecisions.length > 0 && (
              <span className="pill warn" style={{ padding: "1px 6px" }}>
                {pendingDecisions.length}
              </span>
            )}
          </button>
        </div>

        <div className="desk-stream">
          <div className="desk-stream-inner">
            {!checklistDismissed && (!messages.length || activeLinks.length === 0) && (
              <div className="card" style={{ marginBottom: 4 }}>
                <div className="between" style={{ marginBottom: 10 }}>
                  <div className="card-title">
                    <Sparkles size={16} style={{ color: "var(--accent)" }} />
                    Getting Started
                  </div>
                  <button type="button" className="btn ghost sm" onClick={onDismissChecklist}>
                    Dismiss
                  </button>
                </div>
                <div className="stack" style={{ gap: 8 }}>
                  <div className="between">
                    <span className="row" style={{ fontSize: 13 }}>
                      <CheckCircle2
                        size={15}
                        style={{ color: messages.length ? "var(--success)" : "var(--ink-tertiary)" }}
                      />
                      Send your first message below
                    </span>
                    <span className={`pill ${messages.length ? "ok" : ""}`}>
                      {messages.length ? "Done" : "Ready"}
                    </span>
                  </div>
                  <div className="between">
                    <span className="row" style={{ fontSize: 13 }}>
                      <CheckCircle2
                        size={15}
                        style={{ color: activeLinks.length ? "var(--success)" : "var(--ink-tertiary)" }}
                      />
                      Verify a private messaging channel &amp; run a test ping
                    </span>
                    <button type="button" className="btn sm" onClick={onGoConnections}>
                      {activeLinks.length ? "Manage" : "Link Channel"}
                    </button>
                  </div>
                </div>
              </div>
            )}

            {!messages.length ? (
              <div className="empty-studio">
                <YoriMark size={44} />
                <div>
                  <h2 style={{ margin: "0 0 6px", fontFamily: "var(--font-editorial)", fontSize: 22, fontWeight: 500 }}>
                    What can I take off your plate?
                  </h2>
                  <p className="muted" style={{ margin: 0 }}>
                    Ask Yori to research, coordinate, draft messages, create files, or keep an eye on schedules.
                  </p>
                </div>
                <div className="starter-grid">
                  {STARTERS.map((s) => (
                    <button
                      key={s}
                      type="button"
                      className="starter-chip"
                      onClick={() => {
                        setDraft(s);
                        textareaRef.current?.focus();
                      }}
                    >
                      {s}
                    </button>
                  ))}
                </div>
              </div>
            ) : (
              messages.map((m, idx) => {
                const bucket = dayBucket(m.created_at);
                const prevBucket = idx > 0 ? dayBucket(messages[idx - 1].created_at) : null;
                const showDate = bucket !== prevBucket;
                const isOwner = m.direction === "in";
                return (
                  <React.Fragment key={m.id}>
                    {showDate && <div className="date-divider">{bucket}</div>}
                    <div className={`chat-row ${isOwner ? "in" : "out"}`}>
                      {!isOwner && (
                        <div className="chat-avatar">
                          <YoriMark size={26} />
                        </div>
                      )}
                      <div className="chat-bubble-wrap">
                        <div className="chat-bubble">
                          {m.body && (isOwner ? <div style={{ whiteSpace: "pre-wrap" }}>{m.body}</div> : <MarkdownText text={m.body} />)}
                          {Array.isArray(m.media) && m.media.length > 0 && (
                            <div className="msg-media">
                              {m.media.map((item, mi) => {
                                const src =
                                  item.desk_url ||
                                  (item.token ? `/api/desk/files/${item.token}` : item.url || "");
                                if (!src) return null;
                                const name = item.name || "attachment";
                                const mime = (item.mime_type || "").toLowerCase();
                                const lower = name.toLowerCase();
                                const isImg = mime.startsWith("image/") || /\.(png|jpe?g|webp|gif)$/.test(lower);
                                const isVid = mime.startsWith("video/") || /\.(mp4|mov|webm)$/.test(lower);
                                if (isImg) {
                                  return (
                                    <img
                                      key={mi}
                                      className="msg-thumb"
                                      src={src}
                                      alt={name}
                                      loading="lazy"
                                      onClick={() => setLightbox({ src, name })}
                                    />
                                  );
                                }
                                if (isVid) {
                                  return <video key={mi} className="msg-video" src={src} controls playsInline />;
                                }
                                return (
                                  <a key={mi} className="btn sm" href={src} target="_blank" rel="noreferrer">
                                    <FileText size={13} /> {name}
                                  </a>
                                );
                              })}
                            </div>
                          )}
                        </div>
                        <div className="chat-meta tabular">
                          <span>{channelLabel(m.channel_id)}</span>
                          <span>·</span>
                          <span>{formatRelativeTime(m.created_at)}</span>
                        </div>
                      </div>
                    </div>
                  </React.Fragment>
                );
              })
            )}

            {isWorking && (
              <div className="chat-row out">
                <div className="chat-avatar">
                  <YoriMark size={26} />
                </div>
                <div className="chat-working">
                  <Activity size={14} style={{ color: "var(--accent)" }} />
                  <span>Yori is working</span>
                  <span className="working-dots">
                    <span />
                    <span />
                    <span />
                  </span>
                </div>
              </div>
            )}

            <div ref={bottomRef} />
          </div>
        </div>

        <div className="composer-dock">
          <form
            className={`composer-box ${dragOver ? "drag-over" : ""}`}
            onSubmit={onSend}
            onDragOver={(e) => {
              e.preventDefault();
              setDragOver(true);
            }}
            onDragLeave={() => setDragOver(false)}
            onDrop={handleDrop}
          >
            {attachedFiles.length > 0 && (
              <div className="composer-chips">
                {attachedFiles.map((f) => (
                  <span className="attach-chip" key={f.token}>
                    <Paperclip size={12} />
                    <span>{f.filename}</span>
                    <button
                      type="button"
                      aria-label={`Remove ${f.filename}`}
                      onClick={() => onRemoveAttachment(f.token)}
                    >
                      <X size={12} />
                    </button>
                  </span>
                ))}
              </div>
            )}

            <textarea
              ref={textareaRef}
              className="composer-textarea"
              rows={1}
              aria-label="Message Yori"
              value={draft}
              onChange={(e) => setDraft(e.target.value)}
              placeholder="Message Yori…"
              onKeyDown={(e) => {
                if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
                  e.preventDefault();
                  void onSend();
                }
              }}
            />

            <div className="composer-bar">
              <div className="row" style={{ gap: 10 }}>
                <label className="btn ghost sm" style={{ cursor: uploading ? "wait" : "pointer" }}>
                  <Paperclip size={14} />
                  {uploading ? "Uploading…" : "Attach"}
                  <input
                    type="file"
                    disabled={uploading}
                    style={{ display: "none" }}
                    onChange={(e) => {
                      const f = e.target.files?.[0];
                      if (f) void onUploadAndAttach(f);
                      e.target.value = "";
                    }}
                  />
                </label>
                <span className="composer-hint">Shift + Enter for newline</span>
              </div>

              <button
                type="submit"
                className="btn primary sm"
                style={{ borderRadius: "var(--radius-pill)", padding: "7px 14px" }}
                disabled={sending || (!draft.trim() && attachedFiles.length === 0)}
              >
                {sending ? "Sending…" : "Send"}
                <ArrowUp size={14} />
              </button>
            </div>
          </form>
        </div>
      </main>

      <aside className="inspector" aria-label="Activity and context">
        {inspectorContent}
      </aside>

      <Drawer
        open={inspectorOpen}
        title="Activity & Receipts"
        subtitle="Decisions, running work, and confirmed deliveries"
        onClose={() => setInspectorOpen(false)}
      >
        {inspectorContent}
      </Drawer>

      {lightbox && (
        <div
          className="modal-backdrop"
          style={{ alignItems: "center" }}
          onClick={() => setLightbox(null)}
        >
          <div className="lightbox-content" onClick={(e) => e.stopPropagation()}>
            <img src={lightbox.src} alt={lightbox.name} />
            <div className="row">
              <a className="btn primary sm" href={lightbox.src} download={lightbox.name}>
                Download {lightbox.name}
              </a>
              <button type="button" className="btn sm" onClick={() => setLightbox(null)}>
                Close
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
