import React from "react";
import { Copy } from "lucide-react";
import { copyText } from "../api";

export interface FieldSpec {
  k: string; l: string; t?: "text" | "password" | "number" | "date" | "time" | "textarea" | "select" | "checkbox" | "copy";
  ph?: string; saved?: boolean; opts?: Array<[string, string]>; def?: any; when?: boolean;
  strong?: boolean; id?: string; required?: boolean; min?: number; max?: number; step?: string; fontSize?: number;
}

export const CopyRow = ({ text, label, strong, onNotice }: { text: string; label: string; strong?: boolean; onNotice: (m: string) => void }) => (
  <div className="copybox">
    {strong ? <strong style={{ fontSize: 14 }}>{text}</strong> : <span>{text}</span>}
    <button type="button" className="btn sm" onClick={() => copyText(text, label, onNotice)}><Copy size={13} /> Copy</button>
  </div>
);

export const StatusBox = ({ title, sub, pill, tone = "" }: { title: React.ReactNode; sub?: React.ReactNode; pill: string; tone?: string }) => (
  <div className="subcard between"><div><strong>{title}</strong>{sub && <div className="subtle">{sub}</div>}</div><span className={`pill ${tone}`}>{pill}</span></div>
);

export const Switch = ({ checked, label, disabled, onClick }: { checked: boolean; label: string; disabled?: boolean; onClick: () => void }) => (
  <button type="button" role="switch" aria-checked={checked} aria-label={label} className={`switch ${checked ? "on" : ""}`} disabled={disabled} onClick={onClick}><span className="switch-knob" /></button>
);

export function TabBar<T extends string>({ items, active, onChange, label }: {
  items: Array<{ id: T; label: string; icon?: React.ReactNode; extra?: React.ReactNode }>; active: T; onChange: (id: T) => void; label: string;
}) {
  return (
    <div className="segmented" role="tablist" aria-label={label}>
      {items.map((it) => <button key={it.id} type="button" role="tab" aria-selected={active === it.id} className={active === it.id ? "active" : ""} onClick={() => onChange(it.id)}>{it.icon} {it.label} {it.extra}</button>)}
    </div>
  );
}

export const Card = ({ title, icon, right, desc, style, children }: {
  title: React.ReactNode; icon?: React.ReactNode; right?: React.ReactNode; desc?: React.ReactNode; style?: React.CSSProperties; children: React.ReactNode;
}) => (
  <div className="card" style={style}>
    <div className="card-header"><h2 className="card-title">{icon && <span style={{ color: "var(--accent)", display: "inline-flex" }}>{icon}</span>} {title}</h2>{right}</div>
    {desc && <p className="card-desc">{desc}</p>}
    {children}
  </div>
);

export function FieldList({ specs, f, set, onNotice, defaults }: {
  specs: FieldSpec[]; f: Record<string, any>; set: (k: string, v: any) => void; onNotice?: (m: string) => void; defaults?: Record<string, any>;
}) {
  return (
    <>
      {specs.map((s) => {
        if (s.when === false) return null;
        if (s.t === "copy") return <CopyRow key={s.k} text={s.ph || ""} label={s.l} strong={s.strong} onNotice={onNotice || (() => {})} />;
        const def = s.def ?? defaults?.[s.k];
        if (s.t === "checkbox") {
          return (
            <label key={s.k} className="row" style={{ fontSize: s.fontSize ?? 13, cursor: "pointer" }}>
              <input type="checkbox" checked={Boolean(f[s.k] ?? def ?? true)} onChange={(e) => set(s.k, e.target.checked)} style={{ width: "auto" }} />{s.l}
            </label>
          );
        }
        const [val, onChange] = [f[s.k] ?? def ?? "", (e: React.ChangeEvent<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement>) => set(s.k, e.target.value)];
        return (
          <div className="field" key={s.k}>
            <label htmlFor={s.id}>{s.l} {s.saved && <span className="pill ok">Saved</span>}</label>
            {s.t === "select" ? <select id={s.id} value={val} onChange={onChange}>{(s.opts || []).map(([v, lbl]) => <option key={v} value={v}>{lbl}</option>)}</select>
              : s.t === "textarea" ? <textarea id={s.id} value={val} placeholder={s.ph} onChange={onChange} />
              : <input id={s.id} type={s.t || "text"} autoComplete="off" value={val} onChange={onChange} placeholder={s.saved ? "Leave blank to keep saved" : s.ph} required={s.required} min={s.min} max={s.max} step={s.step} />}
          </div>
        );
      })}
    </>
  );
}
