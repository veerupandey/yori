import React, { useEffect, useRef } from "react";
import { Download, X } from "lucide-react";

const FOCUSABLE = 'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

function useModalKeys(active: boolean, onClose: () => void, panelRef?: React.RefObject<HTMLDivElement | null>) {
  useEffect(() => {
    if (!active) return;
    const prev = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    const panel = panelRef?.current;
    const focusables = () => Array.from(panel?.querySelectorAll<HTMLElement>(FOCUSABLE) || []);
    if (panel) requestAnimationFrame(() => (focusables()[0] || panel).focus());
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") { e.preventDefault(); onClose(); }
      else if (e.key === "Tab" && panel) {
        const items = focusables();
        if (!items.length) return;
        const [first, last] = [items[0], items[items.length - 1]];
        if (e.shiftKey && (document.activeElement === first || !panel.contains(document.activeElement))) { e.preventDefault(); last.focus(); }
        else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
      }
    };
    window.addEventListener("keydown", onKey);
    return () => { window.removeEventListener("keydown", onKey); prev?.focus(); };
  }, [active, onClose, panelRef]);
}

export function Drawer({ open, title, subtitle, onClose, children }: {
  open: boolean; title: string; subtitle?: string; onClose: () => void; children: React.ReactNode;
}) {
  const panelRef = useRef<HTMLDivElement | null>(null);
  useModalKeys(open, onClose, panelRef);
  if (!open) return null;
  return (
    <div className="drawer-backdrop" role="dialog" aria-modal="true" aria-label={title} onClick={(e) => e.target === e.currentTarget && onClose()}>
      <div className="drawer-panel" ref={panelRef} tabIndex={-1}>
        <div className="drawer-head">
          <div>
            <h2 className="drawer-title">{title}</h2>
            {subtitle && <p className="drawer-sub">{subtitle}</p>}
          </div>
          <button type="button" className="btn ghost icon-only" aria-label="Close panel" onClick={onClose}><X size={18} /></button>
        </div>
        <div className="drawer-body">{children}</div>
      </div>
    </div>
  );
}

export function Lightbox({ item, downloadLabel, onClose }: {
  item: { src: string; name: string; isVid?: boolean } | null; downloadLabel?: string; onClose: () => void;
}) {
  useModalKeys(Boolean(item), onClose);
  if (!item) return null;
  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true" aria-label={item.name} style={{ alignItems: "center" }} onClick={onClose}>
      <div className="lightbox-content" onClick={(e) => e.stopPropagation()}>
        {item.isVid ? <video src={item.src} controls autoPlay playsInline /> : <img src={item.src} alt={item.name} />}
        <div className="row">
          <a className="btn primary sm" href={item.src} download={item.name}><Download size={14} /> {downloadLabel || "Download"}</a>
          <button type="button" className="btn sm" onClick={onClose}>Close</button>
        </div>
      </div>
    </div>
  );
}
