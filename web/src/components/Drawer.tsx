import React, { useEffect, useRef, useState } from "react";
import { AlertTriangle, Download, ExternalLink, Paperclip, X } from "lucide-react";
import { MarkdownText } from "./MarkdownText";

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

export function Drawer({ open, title, subtitle, wide, onClose, children }: {
  open: boolean; title: string; subtitle?: string; wide?: boolean; onClose: () => void; children: React.ReactNode;
}) {
  const panelRef = useRef<HTMLDivElement | null>(null);
  useModalKeys(open, onClose, panelRef);
  if (!open) return null;
  return (
    <div className="drawer-backdrop" role="dialog" aria-modal="true" aria-label={title} onClick={(e) => e.target === e.currentTarget && onClose()}>
      <div className={`drawer-panel ${wide ? "wide" : ""}`} ref={panelRef} tabIndex={-1}>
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

export interface PreviewFileTarget {
  token?: string;
  url?: string;
  filename: string;
  mime_type?: string;
  size_bytes?: number;
}

type PreviewKind = "pdf" | "csv" | "tsv" | "markdown" | "json" | "text" | "unsupported";

const MAX_PREVIEW_BYTES = 256 * 1024;
const MAX_CSV_ROWS = 200;
const MAX_CSV_COLS = 30;

export function detectPreviewKind(filename: string, mimeType?: string): PreviewKind {
  const mime = (mimeType || "").toLowerCase().split(";")[0].trim();
  const lower = (filename || "").toLowerCase();
  if (mime === "application/pdf" || /\.pdf$/.test(lower)) return "pdf";
  if (mime === "text/tab-separated-values" || /\.tsv$/.test(lower)) return "tsv";
  if (mime === "text/csv" || /\.csv$/.test(lower)) return "csv";
  if (mime === "text/markdown" || /\.(md|markdown)$/.test(lower)) return "markdown";
  if (mime === "application/json" || /\.json$/.test(lower)) return "json";
  if (mime.startsWith("text/") || /\.(txt|log|yaml|yml|toml|ini|xml|env|conf)$/.test(lower)) return "text";
  return "unsupported";
}

export function isPreviewableDoc(filename: string, mimeType?: string): boolean {
  return detectPreviewKind(filename, mimeType) !== "unsupported";
}

function parseDelimitedRfc4180(
  input: string,
  delimiter: "," | "\t",
  maxRows: number,
  maxCols: number,
): { rows: string[][]; rowsTruncated: boolean; colsTruncated: boolean } {
  const rows: string[][] = [];
  let row: string[] = [];
  let field = "";
  let inQuotes = false;
  let rowsTruncated = false;
  let colsTruncated = false;

  const pushField = () => {
    if (row.length < maxCols) row.push(field);
    else colsTruncated = true;
    field = "";
  };

  const pushRow = (): boolean => {
    pushField();
    if (row.length === 1 && row[0] === "" && rows.length > 0) {
      row = [];
      return true;
    }
    if (rows.length >= maxRows) {
      rowsTruncated = true;
      row = [];
      return false;
    }
    rows.push(row);
    row = [];
    return true;
  };

  for (let i = 0; i < input.length; i++) {
    const ch = input[i];
    if (inQuotes) {
      if (ch === '"') {
        if (input[i + 1] === '"') {
          field += '"';
          i++;
        } else {
          inQuotes = false;
        }
      } else {
        field += ch;
      }
    } else if (ch === '"' && field === "") {
      inQuotes = true;
    } else if (ch === delimiter) {
      pushField();
    } else if (ch === "\r") {
      if (input[i + 1] === "\n") i++;
      if (!pushRow()) break;
    } else if (ch === "\n") {
      if (!pushRow()) break;
    } else {
      field += ch;
    }
  }
  if (!rowsTruncated && (field.length > 0 || row.length > 0)) {
    pushField();
    if (rows.length >= maxRows) rowsTruncated = true;
    else rows.push(row);
  }
  return { rows, rowsTruncated, colsTruncated };
}

function withQueryParam(url: string, key: string, value: string): string {
  const sep = url.includes("?") ? "&" : "?";
  return `${url}${sep}${encodeURIComponent(key)}=${encodeURIComponent(value)}`;
}

function formatPreviewBytes(bytes?: number): string {
  if (bytes == null || !Number.isFinite(bytes)) return "";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1048576) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / 1048576).toFixed(1)} MB`;
}

export function FilePreviewDrawer({
  file,
  onClose,
  onAttachToDesk,
}: {
  file: PreviewFileTarget | null;
  onClose: () => void;
  onAttachToDesk?: () => void;
}) {
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [textContent, setTextContent] = useState<string | null>(null);
  const [byteTruncated, setByteTruncated] = useState(false);

  const kind: PreviewKind = file ? detectPreviewKind(file.filename, file.mime_type) : "unsupported";
  const baseUrl = file ? (file.url || (file.token ? `/api/desk/files/${encodeURIComponent(file.token)}` : "")) : "";
  const inlineUrl = baseUrl ? withQueryParam(baseUrl, "inline", "1") : "";
  const previewUrl = baseUrl ? withQueryParam(baseUrl, "preview", "1") : "";

  useEffect(() => {
    if (!file || !previewUrl || kind === "pdf" || kind === "unsupported") {
      setLoading(false);
      setError(null);
      setTextContent(null);
      setByteTruncated(false);
      return;
    }
    const controller = new AbortController();
    let active = true;
    setLoading(true);
    setError(null);
    setTextContent(null);
    setByteTruncated(false);

    (async () => {
      try {
        const res = await fetch(previewUrl, {
          credentials: "include",
          signal: controller.signal,
        });
        if (!res.ok && res.status !== 206) {
          throw new Error(`Could not load preview (${res.status})`);
        }
        const truncHdr = (res.headers.get("x-yori-preview-truncated") || res.headers.get("x-preview-truncated") || "").toLowerCase();
        let truncated = Boolean(
          (file.size_bytes && file.size_bytes > MAX_PREVIEW_BYTES)
          || truncHdr === "true"
          || truncHdr === "1",
        );
        const contentRange = res.headers.get("content-range") || "";
        const totalMatch = contentRange.match(/\/(\d+)$/);
        if (totalMatch && Number(totalMatch[1]) > MAX_PREVIEW_BYTES) {
          truncated = true;
        }
        let bytes: Uint8Array;
        if (res.body?.getReader) {
          const reader = res.body.getReader();
          const chunks: Uint8Array[] = [];
          let total = 0;
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            if (!value) continue;
            const remaining = MAX_PREVIEW_BYTES - total;
            if (value.byteLength > remaining) {
              if (remaining > 0) chunks.push(value.subarray(0, remaining));
              total = MAX_PREVIEW_BYTES;
              truncated = true;
              try { await reader.cancel(); } catch { /* ignore */ }
              break;
            }
            chunks.push(value);
            total += value.byteLength;
          }
          bytes = new Uint8Array(total);
          let offset = 0;
          for (const chunk of chunks) {
            bytes.set(chunk, offset);
            offset += chunk.byteLength;
          }
        } else {
          const buf = new Uint8Array(await res.arrayBuffer());
          if (buf.byteLength > MAX_PREVIEW_BYTES) {
            truncated = true;
            bytes = buf.subarray(0, MAX_PREVIEW_BYTES);
          } else {
            bytes = buf;
          }
        }
        if (!active) return;
        const decoded = new TextDecoder("utf-8", { fatal: false }).decode(bytes);
        setTextContent(decoded);
        setByteTruncated(truncated);
      } catch (err: any) {
        if (!active || err?.name === "AbortError") return;
        setError(err?.message || "Failed to load file preview.");
      } finally {
        if (active) setLoading(false);
      }
    })();

    return () => {
      active = false;
      controller.abort();
    };
  }, [file?.token, file?.url, file?.filename, file?.size_bytes, previewUrl, kind]);

  const subtitle = file
    ? [file.mime_type || kind.toUpperCase(), formatPreviewBytes(file.size_bytes)].filter(Boolean).join(" · ")
    : undefined;

  const parsedCsv = (kind === "csv" || kind === "tsv") && textContent !== null
    ? parseDelimitedRfc4180(textContent, kind === "tsv" ? "\t" : ",", MAX_CSV_ROWS + 1, MAX_CSV_COLS)
    : null;

  const formattedJson = (() => {
    if (kind !== "json" || textContent === null) return null;
    if (byteTruncated) return textContent;
    try {
      return JSON.stringify(JSON.parse(textContent), null, 2);
    } catch {
      return textContent;
    }
  })();

  const truncationNotes: string[] = [];
  if (byteTruncated) truncationNotes.push("first 256 KiB shown");
  if (parsedCsv?.rowsTruncated) truncationNotes.push(`first ${MAX_CSV_ROWS} rows shown`);
  if (parsedCsv?.colsTruncated) truncationNotes.push(`first ${MAX_CSV_COLS} columns shown`);

  return (
    <Drawer open={Boolean(file)} wide title={file?.filename || "File Preview"} subtitle={subtitle} onClose={onClose}>
      {file && (
        <div className="stack" style={{ gap: 12 }}>
          <div className="row" style={{ justifyContent: "space-between" }}>
            <div className="row" style={{ gap: 8 }}>
              {baseUrl && (
                <a className="btn primary sm" href={baseUrl} download={file.filename}>
                  <Download size={13} /> {kind === "pdf" ? "Open / Download PDF" : "Download"}
                </a>
              )}
              {kind === "pdf" && inlineUrl && (
                <a className="btn sm" href={inlineUrl} target="_blank" rel="noreferrer">
                  <ExternalLink size={13} /> Open in new tab
                </a>
              )}
              {onAttachToDesk && (
                <button type="button" className="btn sm" onClick={onAttachToDesk}>
                  <Paperclip size={13} /> Attach to Desk
                </button>
              )}
            </div>
          </div>

          {truncationNotes.length > 0 && (
            <div className="subcard row" style={{ marginTop: 0, gap: 8, borderColor: "var(--warn)" }} role="note">
              <AlertTriangle size={14} style={{ color: "var(--warn)", flexShrink: 0 }} />
              <span className="subtle" style={{ color: "var(--ink-primary)" }}>
                Bounded preview ({truncationNotes.join(", ")}). Download the full file to inspect everything.
              </span>
            </div>
          )}

          {loading && <div className="muted" role="status">Loading bounded preview…</div>}

          {error && (
            <div className="banner" role="alert">
              <div className="banner-left"><AlertTriangle size={15} /><span>{error}</span></div>
            </div>
          )}

          {kind === "pdf" && inlineUrl && (
            <div className="stack" style={{ gap: 8 }}>
              <iframe src={inlineUrl} title={file.filename} className="preview-pdf-frame" />
              <div className="subtle">
                Inline PDF preview (server CSP-hardened). If your browser does not render PDFs inline, use <strong>Open in new tab</strong> or <strong>Open / Download PDF</strong> above.
              </div>
            </div>
          )}

          {parsedCsv && !loading && !error && (
            parsedCsv.rows.length === 0 ? (
              <div className="muted">This delimited file appears empty.</div>
            ) : (
              <div className="md-table-wrap preview-table-wrap">
                <table className="md-table">
                  <thead>
                    <tr>
                      {parsedCsv.rows[0].map((cell, ci) => <th key={ci}>{cell}</th>)}
                    </tr>
                  </thead>
                  <tbody>
                    {parsedCsv.rows.slice(1).map((r, ri) => (
                      <tr key={ri}>
                        {parsedCsv.rows[0].map((_, ci) => <td key={ci}>{r[ci] ?? ""}</td>)}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )
          )}

          {kind === "markdown" && textContent !== null && !loading && !error && (
            <div className="subcard" style={{ marginTop: 0, background: "var(--bg-canvas)" }}>
              <MarkdownText text={textContent} />
            </div>
          )}

          {(kind === "text" || kind === "json") && textContent !== null && !loading && !error && (
            <pre className="preview-code mono">{kind === "json" ? formattedJson : textContent}</pre>
          )}

          {kind === "unsupported" && (
            <div className="subcard" style={{ marginTop: 0 }}>
              <p className="muted" style={{ margin: 0 }}>Inline preview is not available for this file type. Use <strong>Download</strong> above to open it locally.</p>
            </div>
          )}
        </div>
      )}
    </Drawer>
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
