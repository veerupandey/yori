import React, { useEffect, useMemo, useRef, useState } from "react";
import { Search } from "lucide-react";

export interface CommandAction {
  id: string;
  label: string;
  group: string;
  hint?: string;
  icon?: React.ReactNode;
  run: () => void;
}

export function CommandPalette({ open, actions, onClose }: { open: boolean; actions: CommandAction[]; onClose: () => void }) {
  const [query, setQuery] = useState("");
  const [selected, setSelected] = useState(0);
  const inputRef = useRef<HTMLInputElement>(null);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    return q ? actions.filter((a) => `${a.label} ${a.group} ${a.hint || ""}`.toLowerCase().includes(q)) : actions;
  }, [actions, query]);

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setSelected(0);
    setTimeout(() => inputRef.current?.focus(), 10);
  }, [open]);

  useEffect(() => { setSelected(0); }, [query]);

  if (!open) return null;
  const runItem = (item: CommandAction) => { item.run(); onClose(); };

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true" aria-label="Command palette" onClick={(e) => e.target === e.currentTarget && onClose()}>
      <div className="cmd-dialog">
        <div className="cmd-input-wrap">
          <Search size={17} style={{ color: "var(--ink-tertiary)", flexShrink: 0 }} />
          <input
            ref={inputRef} value={query} onChange={(e) => setQuery(e.target.value)}
            placeholder="Jump to a view, channel, model, or action…"
            onKeyDown={(e) => {
              if (e.key === "Escape") onClose();
              else if (e.key === "ArrowDown") { e.preventDefault(); setSelected((s) => Math.min(s + 1, Math.max(0, filtered.length - 1))); }
              else if (e.key === "ArrowUp") { e.preventDefault(); setSelected((s) => Math.max(0, s - 1)); }
              else if (e.key === "Enter" && filtered[selected]) { e.preventDefault(); runItem(filtered[selected]); }
            }}
          />
          <span className="kbd">Esc</span>
        </div>
        <div className="cmd-list">
          {!filtered.length ? (
            <div className="muted" style={{ padding: "18px 12px", textAlign: "center" }}>No matching commands.</div>
          ) : filtered.map((item, idx) => (
            <button key={item.id} type="button" className={`cmd-item ${idx === selected ? "active" : ""}`} onMouseEnter={() => setSelected(idx)} onClick={() => runItem(item)}>
              <span className="row" style={{ gap: 10 }}>{item.icon}<span>{item.label}</span></span>
              <span className="subtle">{item.hint || item.group}</span>
            </button>
          ))}
        </div>
      </div>
    </div>
  );
}
