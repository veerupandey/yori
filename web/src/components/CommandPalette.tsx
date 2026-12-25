import React, { useEffect, useMemo, useRef, useState } from "react";
import { MessageSquare, Search } from "lucide-react";
import { api, channelLabel, formatRelativeTime, SearchHit, SearchResponse } from "../api";

export interface CommandAction {
  id: string;
  label: string;
  group: string;
  hint?: string;
  icon?: React.ReactNode;
  run: () => void;
}

export interface CommandPaletteProps {
  open: boolean;
  actions: CommandAction[];
  onClose: () => void;
  onJumpToThread?: (threadId: string) => void;
}

type PaletteEntry =
  | { kind: "action"; action: CommandAction }
  | { kind: "message"; hit: SearchHit };

const sectionLabelStyle: React.CSSProperties = {
  display: "flex",
  alignItems: "center",
  justifyContent: "space-between",
  fontSize: 11,
  fontWeight: 700,
  textTransform: "uppercase",
  letterSpacing: "0.06em",
  color: "var(--ink-tertiary)",
  padding: "6px 12px 4px",
};

export function CommandPalette({ open, actions, onClose, onJumpToThread }: CommandPaletteProps) {
  const [query, setQuery] = useState("");
  const [selected, setSelected] = useState(0);
  const [hits, setHits] = useState<SearchHit[]>([]);
  const [searching, setSearching] = useState(false);
  const [searchError, setSearchError] = useState<string | null>(null);
  const inputRef = useRef<HTMLInputElement>(null);
  const activeRef = useRef<HTMLButtonElement | null>(null);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    return q ? actions.filter((a) => `${a.label} ${a.group} ${a.hint || ""}`.toLowerCase().includes(q)) : actions;
  }, [actions, query]);

  const entries = useMemo<PaletteEntry[]>(() => [
    ...filtered.map((action): PaletteEntry => ({ kind: "action", action })),
    ...hits.map((hit): PaletteEntry => ({ kind: "message", hit })),
  ], [filtered, hits]);

  useEffect(() => {
    if (!open) {
      setQuery("");
      setSelected(0);
      setHits([]);
      setSearching(false);
      setSearchError(null);
      return;
    }
    setQuery("");
    setSelected(0);
    setHits([]);
    setSearching(false);
    setSearchError(null);
    const timer = setTimeout(() => inputRef.current?.focus(), 10);
    return () => clearTimeout(timer);
  }, [open]);

  const trimmedQuery = query.trim();

  useEffect(() => {
    if (!open) return;
    if (trimmedQuery.length < 2) {
      setHits([]);
      setSearching(false);
      setSearchError(null);
      return;
    }
    const controller = new AbortController();
    setHits([]);
    setSearchError(null);
    setSearching(true);
    const timer = setTimeout(() => {
      api<SearchResponse>(`/api/desk/search?q=${encodeURIComponent(trimmedQuery)}&limit=8`, { signal: controller.signal })
        .then((res) => {
          if (controller.signal.aborted) return;
          setHits(Array.isArray(res?.results) ? res.results : []);
        })
        .catch((err: any) => {
          if (controller.signal.aborted) return;
          setHits([]);
          setSearchError(err?.message || "Message search unavailable.");
        })
        .finally(() => {
          if (!controller.signal.aborted) setSearching(false);
        });
    }, 180);

    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  }, [open, trimmedQuery]);

  useEffect(() => { setSelected(0); }, [trimmedQuery]);

  useEffect(() => {
    setSelected((s) => (entries.length === 0 ? 0 : Math.min(s, entries.length - 1)));
  }, [entries.length]);

  useEffect(() => {
    if (open) activeRef.current?.scrollIntoView?.({ block: "nearest" });
  }, [selected, open]);

  if (!open) return null;

  const runEntry = (entry: PaletteEntry) => {
    if (entry.kind === "action") {
      entry.action.run();
    } else {
      onJumpToThread?.(entry.hit.thread_id);
    }
    onClose();
  };

  const showCommandsLabel = filtered.length > 0 && (hits.length > 0 || searching);

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true" aria-label="Command palette" onClick={(e) => e.target === e.currentTarget && onClose()}>
      <div className="cmd-dialog">
        <div className="cmd-input-wrap">
          <Search size={17} style={{ color: "var(--ink-tertiary)", flexShrink: 0 }} />
          <input
            ref={inputRef} value={query} onChange={(e) => setQuery(e.target.value)}
            placeholder="Search messages, jump to a view, channel, or action…"
            onKeyDown={(e) => {
              if (e.key === "Escape") { e.preventDefault(); onClose(); }
              else if (e.key === "ArrowDown") { e.preventDefault(); setSelected((s) => Math.min(s + 1, Math.max(0, entries.length - 1))); }
              else if (e.key === "ArrowUp") { e.preventDefault(); setSelected((s) => Math.max(0, s - 1)); }
              else if (e.key === "Enter" && entries[selected]) { e.preventDefault(); runEntry(entries[selected]); }
            }}
          />
          <span className="kbd">Esc</span>
        </div>
        <div className="cmd-list">
          {!entries.length && !searching ? (
            <div className="muted" style={{ padding: "18px 12px", textAlign: "center" }}>
              {searchError ? searchError : trimmedQuery.length >= 2 ? "No matching commands or messages." : "No matching commands."}
            </div>
          ) : (
            <>
              {showCommandsLabel && <div style={sectionLabelStyle}>Commands</div>}
              {filtered.map((item, idx) => (
                <button
                  key={item.id}
                  ref={idx === selected ? activeRef : null}
                  type="button"
                  className={`cmd-item ${idx === selected ? "active" : ""}`}
                  onMouseEnter={() => setSelected(idx)}
                  onClick={() => runEntry({ kind: "action", action: item })}
                >
                  <span className="row" style={{ gap: 10 }}>{item.icon}<span>{item.label}</span></span>
                  <span className="subtle">{item.hint || item.group}</span>
                </button>
              ))}
              {hits.length > 0 && (
                <>
                  <div
                    style={{
                      ...sectionLabelStyle,
                      ...(filtered.length > 0 ? { marginTop: 6, paddingTop: 10, borderTop: "1px solid var(--border)" } : {}),
                    }}
                  >
                    <span>Messages</span>
                    {searching && (
                      <span role="status" style={{ fontWeight: 500, textTransform: "none", letterSpacing: 0 }}>
                        Searching messages…
                      </span>
                    )}
                  </div>
                  {hits.map((hit, idx) => {
                    const entryIdx = filtered.length + idx;
                    const channel = channelLabel(hit.channel_id);
                    const title = hit.thread_title || channel;
                    return (
                      <button
                        key={`msg-${hit.id}`}
                        ref={entryIdx === selected ? activeRef : null}
                        type="button"
                        className={`cmd-item ${entryIdx === selected ? "active" : ""}`}
                        style={{ alignItems: "flex-start" }}
                        onMouseEnter={() => setSelected(entryIdx)}
                        onClick={() => runEntry({ kind: "message", hit })}
                      >
                        <span style={{ display: "flex", alignItems: "flex-start", gap: 10, minWidth: 0, flex: 1 }}>
                          <MessageSquare size={15} style={{ flexShrink: 0, marginTop: 3 }} />
                          <span style={{ display: "flex", flexDirection: "column", gap: 2, minWidth: 0, flex: 1 }}>
                            <span style={{ fontWeight: 500, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                              {title}
                            </span>
                            {hit.snippet && (
                              <span
                                style={{
                                  fontSize: 12,
                                  color: "var(--ink-secondary)",
                                  overflow: "hidden",
                                  textOverflow: "ellipsis",
                                  whiteSpace: "nowrap",
                                }}
                              >
                                {hit.snippet}
                              </span>
                            )}
                          </span>
                        </span>
                        <span className="subtle" style={{ flexShrink: 0, whiteSpace: "nowrap", marginTop: 2 }}>
                          {channel} · {formatRelativeTime(hit.created_at)}
                        </span>
                      </button>
                    );
                  })}
                </>
              )}
              {searching && hits.length === 0 && (
                <div
                  className="subtle"
                  role="status"
                  style={{
                    padding: "10px 12px",
                    ...(filtered.length > 0 ? { marginTop: 6, borderTop: "1px solid var(--border)" } : { textAlign: "center" }),
                  }}
                >
                  Searching messages…
                </div>
              )}
            </>
          )}
        </div>
      </div>
    </div>
  );
}
