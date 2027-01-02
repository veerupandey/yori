import React, { useState } from "react";
import { Check, Copy } from "lucide-react";

const INLINE_RE_SRC = "(\\[[^\\]]+\\]\\(https?:\\/\\/[^)\\s]+\\)|`[^`]+`|~~[^~]+~~|\\*\\*[^*]+\\*\\*|\\*(?=\\S)[^*\\n]*?\\S\\*|https?:\\/\\/[^\\s<>()]+)";
const HR_RE = /^\s*(?:-{3,}|\*{3,}|_{3,})\s*$/;
const TABLE_SEP_RE = /^\s*\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)+\|?\s*$/;
const CHECK_RE = /^\s*[-*]\s+\[([ xX])\]\s+(.*)$/;
const QUOTE_RE = /^\s*>\s?(.*)$/;
const BULLET_RE = /^\s*[-*•]\s+/;
const NUM_RE = /^\s*(\d+)\.\s+/;
const HEAD_RE = /^#{1,4}\s+/;

const splitRow = (l: string) => l.trim().replace(/^\|/, "").replace(/\|$/, "").split("|").map((c) => c.trim());
const parseAlign = (sep: string): Array<"left" | "center" | "right" | undefined> =>
  splitRow(sep).map((c) => (c.startsWith(":") && c.endsWith(":") ? "center" : c.endsWith(":") ? "right" : c.startsWith(":") ? "left" : undefined));

export function renderInline(text: string, depth = 0): React.ReactNode[] {
  const parts: React.ReactNode[] = [];
  if (depth > 4) return [text];
  let last = 0, key = 0, m: RegExpExecArray | null;
  const re = new RegExp(INLINE_RE_SRC, "g");
  while ((m = re.exec(text)) !== null) {
    if (m.index > last) parts.push(text.slice(last, m.index));
    const tok = m[0];
    if (tok.startsWith("[")) {
      const lm = tok.match(/^\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)$/);
      parts.push(lm ? <a key={key++} href={lm[2]} target="_blank" rel="noreferrer">{lm[1]}</a> : tok);
    } else if (tok.startsWith("`")) parts.push(<code key={key++}>{tok.slice(1, -1)}</code>);
    else if (tok.startsWith("~~")) parts.push(<del key={key++}>{renderInline(tok.slice(2, -2), depth + 1)}</del>);
    else if (tok.startsWith("**")) parts.push(<strong key={key++}>{renderInline(tok.slice(2, -2), depth + 1)}</strong>);
    else if (tok.startsWith("*")) parts.push(<em key={key++}>{renderInline(tok.slice(1, -1), depth + 1)}</em>);
    else {
      const trimmed = tok.replace(/[.,;)]+$/, "");
      parts.push(<a key={key++} href={trimmed} target="_blank" rel="noreferrer">{trimmed}</a>);
      if (trimmed.length < tok.length) parts.push(tok.slice(trimmed.length));
    }
    last = m.index + tok.length;
  }
  if (last < text.length) parts.push(text.slice(last));
  return parts;
}

function CodeBlock({ lang, code }: { lang: string; code: string }) {
  const [copied, setCopied] = useState(false);
  const copy = () => {
    if (!navigator.clipboard?.writeText) return;
    navigator.clipboard.writeText(code).then(() => { setCopied(true); setTimeout(() => setCopied(false), 1600); }).catch(() => {});
  };
  return (
    <div className="md-code-block">
      <div className="md-code-head">
        <span>{lang || "code"}</span>
        <button type="button" className="btn ghost sm" style={{ padding: "2px 6px", fontSize: 11 }} onClick={copy}>
          {copied ? <Check size={12} /> : <Copy size={12} />} {copied ? "Copied" : "Copy"}
        </button>
      </div>
      <pre><code>{code}</code></pre>
    </div>
  );
}

const isTableStart = (lines: string[], i: number) => lines[i].includes("|") && i + 1 < lines.length && TABLE_SEP_RE.test(lines[i + 1]);
const isBlockStart = (lines: string[], i: number) =>
  !lines[i].trim() || HEAD_RE.test(lines[i]) || HR_RE.test(lines[i]) || QUOTE_RE.test(lines[i]) ||
  CHECK_RE.test(lines[i]) || BULLET_RE.test(lines[i]) || NUM_RE.test(lines[i]) || isTableStart(lines, i);

export const MarkdownText = React.memo(function MarkdownText({ text }: { text: string }) {
  const blocks: React.ReactNode[] = [];
  let key = 0;

  const pushProse = (lines: string[]) => {
    for (let i = 0; i < lines.length;) {
      const line = lines[i];
      if (!line.trim()) { i++; continue; }
      if (HR_RE.test(line)) { blocks.push(<hr key={key++} className="md-hr" />); i++; continue; }
      if (HEAD_RE.test(line)) { blocks.push(<h4 key={key++}>{renderInline(line.replace(HEAD_RE, ""))}</h4>); i++; continue; }
      if (isTableStart(lines, i)) {
        const headers = splitRow(line), aligns = parseAlign(lines[i + 1]), rows: string[][] = [];
        for (i += 2; i < lines.length && lines[i].trim() && lines[i].includes("|");) rows.push(splitRow(lines[i++]));
        blocks.push(
          <div key={key++} className="md-table-wrap"><table className="md-table">
            <thead><tr>{headers.map((h, ci) => <th key={ci} style={aligns[ci] ? { textAlign: aligns[ci] } : undefined}>{renderInline(h)}</th>)}</tr></thead>
            <tbody>{rows.map((r, ri) => <tr key={ri}>{headers.map((_, ci) => <td key={ci} style={aligns[ci] ? { textAlign: aligns[ci] } : undefined}>{renderInline(r[ci] ?? "")}</td>)}</tr>)}</tbody>
          </table></div>,
        );
        continue;
      }
      if (QUOTE_RE.test(line)) {
        const q: string[] = [];
        while (i < lines.length && QUOTE_RE.test(lines[i])) q.push(lines[i++].match(QUOTE_RE)?.[1] ?? "");
        blocks.push(<blockquote key={key++} className="md-quote">{q.map((ql, j) => <React.Fragment key={j}>{j > 0 && <br />}{renderInline(ql)}</React.Fragment>)}</blockquote>);
        continue;
      }
      if (CHECK_RE.test(line)) {
        const items: Array<{ done: boolean; body: string }> = [];
        while (i < lines.length && CHECK_RE.test(lines[i])) {
          const cm = lines[i++].match(CHECK_RE)!;
          items.push({ done: cm[1].toLowerCase() === "x", body: cm[2] });
        }
        blocks.push(
          <ul key={key++} className="md-checklist">
            {items.map((it, j) => <li key={j} className="md-check-item"><input type="checkbox" checked={it.done} readOnly disabled tabIndex={-1} aria-hidden="true" /><span className={it.done ? "md-checked" : undefined}>{renderInline(it.body)}</span></li>)}
          </ul>,
        );
        continue;
      }
      const nm = line.match(NUM_RE);
      if (nm) {
        const start = Number(nm[1]), items: string[] = [];
        while (i < lines.length && NUM_RE.test(lines[i])) items.push(lines[i++].replace(NUM_RE, ""));
        blocks.push(<ol key={key++} start={Number.isFinite(start) && start !== 1 ? start : undefined}>{items.map((it, j) => <li key={j}>{renderInline(it)}</li>)}</ol>);
        continue;
      }
      if (BULLET_RE.test(line)) {
        const items: string[] = [];
        while (i < lines.length && BULLET_RE.test(lines[i]) && !CHECK_RE.test(lines[i])) items.push(lines[i++].replace(BULLET_RE, ""));
        blocks.push(<ul key={key++}>{items.map((it, j) => <li key={j}>{renderInline(it)}</li>)}</ul>);
        continue;
      }
      const para: string[] = [];
      while (i < lines.length && !isBlockStart(lines, i)) para.push(lines[i++]);
      if (!para.length) para.push(lines[i++]);
      blocks.push(<p key={key++}>{para.map((p, j) => <React.Fragment key={j}>{j > 0 && <br />}{renderInline(p)}</React.Fragment>)}</p>);
    }
  };

  let prose: string[] = [], code: string[] = [], lang = "", inCode = false;
  for (const line of text.split(/\r?\n/)) {
    if (!inCode) {
      const m = line.match(/^```([a-zA-Z0-9_-]*)\s*$/);
      if (m) { if (prose.length) { pushProse(prose); prose = []; } inCode = true; lang = m[1] || ""; code = []; }
      else prose.push(line);
    } else if (/^```\s*$/.test(line)) {
      blocks.push(<CodeBlock key={key++} lang={lang} code={code.join("\n")} />);
      inCode = false; lang = ""; code = [];
    } else code.push(line);
  }
  if (inCode) blocks.push(<CodeBlock key={key++} lang={lang} code={code.join("\n")} />);
  else if (prose.length) pushProse(prose);
  return <div className="md-prose">{blocks}</div>;
});
