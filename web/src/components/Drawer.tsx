import React, { useEffect } from "react";
import { Download, X } from "lucide-react";

export function Drawer({ open, title, subtitle, onClose, children }: {
  open: boolean; title: string; subtitle?: string; onClose: () => void; children: React.ReactNode;
}) {
  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => { if (e.key === "Escape") onClose(); };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [open, onClose]);

  if (!open) return null;
  return (
    <div className="drawer-backdrop" role="dialog" aria-modal="true" aria-label={title} onClick={(e) => e.target === e.currentTarget && onClose()}>
      <div className="drawer-panel">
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
  if (!item) return null;
  return (
    <div className="modal-backdrop" style={{ alignItems: "center" }} onClick={onClose}>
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
