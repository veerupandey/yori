import React, { useState } from "react";
import { Check, Copy } from "lucide-react";

function renderInline(text: string): React.ReactNode[] {
  const parts: React.ReactNode[] = [];
  const regex = /(\[[^\]]+\]\(https?:\/\/[^)\s]+\)|`[^`]+`|~~[^~]+~~|\*\*[^*]+\*\*|\*(?=\S)[^*\n]*?\S\*|https?:\/\/[^\s<>()]+)/g;
  let last = 0, key = 0, match: RegExpExecArray | null;
  while ((match = regex.exec(text)) !== null) {
    if (match.index > last) parts.push(text.slice(last, match.index));
    const tok = match[0];
    if (tok.startsWith("[")) {
      const m = tok.match(/^\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)$/);
      parts.push(m ? <a key={key++} href={m[2]} target="_blank" rel="noreferrer">{m[1]}</a> : tok);
    } else if (tok.startsWith("`")) {
      parts.push(<code key={key++}>{tok.slice(1, -1)}</code>);
    } else if (tok.startsWith("~~")) {
      parts.push(<del key={key++}>{renderInline(tok.slice(2, -2))}</del>);
    } else if (tok.startsWith("**")) {
      parts.push(<strong key={key++}>{tok.slice(2, -2)}</strong>);
    } else if (tok.startsWith("*")) {
      parts.push(<em key={key++}>{tok.slice(1, -1)}</em>);
    } else {
      const trimmed = tok.replace(/[.,;)]+$/, "");
      const trailing = tok.slice(trimmed.length);
      parts.push(<a key={key++} href={trimmed} target="_blank" rel="noreferrer">{trimmed}</a>);
      if (trailing) parts.push(trailing);
    }
    last = match.index + tok.length;
  }
  if (last < text.length) parts.push(text.slice(last));
  return parts;
}

function CodeBlock({ lang, code }: { lang: string; code: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <div className="md-code-block">
      <div className="md-code-head">
        <span>{lang || "code"}</span>
        <button
          type="button" className="btn ghost sm" style={{ padding: "2px 6px", fontSize: 11 }}
          onClick={() => {
            if (!navigator.clipboard?.writeText) return;
            navigator.clipboard.writeText(code).then(() => {
              setCopied(true);
              setTimeout(() => setCopied(false), 1600);
            }).catch(() => {});
          }}
        >
          {copied ? <Check size={12} /> : <Copy size={12} />} {copied ? "Copied" : "Copy"}
        </button>
      </div>
      <pre><code>{code}</code></pre>
    </div>
  );
}

const HR_RE = /^\s*(?:-{3,}|\*{3,}|_{3,})\s*$/;
const TABLE_SEP_RE = /^\s*\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)+\|?\s*$/;
const CHECK_RE = /^\s*[-*]\s+\[([ xX])\]\s+(.*)$/;
const QUOTE_RE = /^\s*>\s?(.*)$/;
const BULLET_RE = /^\s*[-*•]\s+/;
const NUM_RE = /^\s*(\d+)\.\s+/;
const HEAD_RE = /^#{1,4}\s+/;
const FENCE_OPEN_RE = /^```([a-zA-Z0-9_-]*)\s*$/;
const FENCE_CLOSE_RE = /^```\s*$/;

function splitTableRow(line: string): string[] {
  return line.trim().replace(/^\|/, "").replace(/\|$/, "").split("|").map((c) => c.trim());
}

function parseAlignments(sepLine: string): Array<"left" | "center" | "right" | undefined> {
  return splitTableRow(sepLine).map((cell) => {
    const left = cell.startsWith(":");
    const right = cell.endsWith(":");
    if (left && right) return "center";
    if (right) return "right";
    if (left) return "left";
    return undefined;
  });
}

type Segment = { kind: "prose"; text: string } | { kind: "code"; lang: string; code: string };

function splitCodeFences(input: string): Segment[] {
  const lines = input.split(/\r?\n/);
  const segs: Segment[] = [];
  let proseBuf: string[] = [];
  let inCode = false;
  let codeLang = "";
  let codeBuf: string[] = [];

  for (const line of lines) {
    if (!inCode) {
      const m = line.match(FENCE_OPEN_RE);
      if (m) {
        if (proseBuf.length) { segs.push({ kind: "prose", text: proseBuf.join("\n") }); proseBuf = []; }
        inCode = true;
        codeLang = m[1] || "";
        codeBuf = [];
        continue;
      }
      proseBuf.push(line);
    } else if (FENCE_CLOSE_RE.test(line)) {
      segs.push({ kind: "code", lang: codeLang, code: codeBuf.join("\n") });
      inCode = false;
      codeLang = "";
      codeBuf = [];
    } else {
      codeBuf.push(line);
    }
  }
  if (inCode) {
    segs.push({ kind: "code", lang: codeLang, code: codeBuf.join("\n") });
  } else if (proseBuf.length) {
    segs.push({ kind: "prose", text: proseBuf.join("\n") });
  }
  return segs;
}

export function MarkdownText({ text }: { text: string }) {
  const blocks: React.ReactNode[] = [];
  let key = 0;

  const isBlockStart = (lines: string[], idx: number) => {
    const l = lines[idx];
    if (!l.trim()) return true;
    if (HEAD_RE.test(l) || HR_RE.test(l) || QUOTE_RE.test(l) || CHECK_RE.test(l) || BULLET_RE.test(l) || NUM_RE.test(l)) return true;
    if (l.includes("|") && idx + 1 < lines.length && TABLE_SEP_RE.test(lines[idx + 1])) return true;
    return false;
  };

  const pushProse = (chunk: string) => {
    const lines = chunk.split(/\r?\n/);
    for (let i = 0; i < lines.length;) {
      const line = lines[i];
      if (!line.trim()) { i++; continue; }

      if (HR_RE.test(line)) {
        blocks.push(<hr key={key++} className="md-hr" />);
        i++; continue;
      }

      if (HEAD_RE.test(line)) {
        blocks.push(<h4 key={key++}>{renderInline(line.replace(HEAD_RE, ""))}</h4>);
        i++; continue;
      }

      if (line.includes("|") && i + 1 < lines.length && TABLE_SEP_RE.test(lines[i + 1])) {
        const headers = splitTableRow(line);
        const aligns = parseAlignments(lines[i + 1]);
        i += 2;
        const rows: string[][] = [];
        while (i < lines.length && lines[i].trim() && lines[i].includes("|")) {
          rows.push(splitTableRow(lines[i++]));
        }
        blocks.push(
          <div key={key++} className="md-table-wrap">
            <table className="md-table">
              <thead>
                <tr>
                  {headers.map((h, ci) => <th key={ci} style={aligns[ci] ? { textAlign: aligns[ci] } : undefined}>{renderInline(h)}</th>)}
                </tr>
              </thead>
              <tbody>
                {rows.map((r, ri) => (
                  <tr key={ri}>
                    {headers.map((_, ci) => <td key={ci} style={aligns[ci] ? { textAlign: aligns[ci] } : undefined}>{renderInline(r[ci] ?? "")}</td>)}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>,
        );
        continue;
      }

      if (QUOTE_RE.test(line)) {
        const qLines: string[] = [];
        while (i < lines.length && QUOTE_RE.test(lines[i])) {
          const qm = lines[i++].match(QUOTE_RE);
          qLines.push(qm ? qm[1] : "");
        }
        blocks.push(
          <blockquote key={key++} className="md-quote">
            {qLines.map((ql, idx) => <React.Fragment key={idx}>{idx > 0 && <br />}{renderInline(ql)}</React.Fragment>)}
          </blockquote>,
        );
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
            {items.map((it, idx) => (
              <li key={idx} className="md-check-item">
                <input type="checkbox" checked={it.done} readOnly disabled tabIndex={-1} aria-hidden="true" />
                <span className={it.done ? "md-checked" : undefined}>{renderInline(it.body)}</span>
              </li>
            ))}
          </ul>,
        );
        continue;
      }

      const numMatch = line.match(NUM_RE);
      if (numMatch) {
        const startNum = Number(numMatch[1]);
        const items: string[] = [];
        while (i < lines.length && NUM_RE.test(lines[i])) {
          items.push(lines[i++].replace(NUM_RE, ""));
        }
        blocks.push(
          <ol key={key++} start={Number.isFinite(startNum) && startNum !== 1 ? startNum : undefined}>
            {items.map((it, idx) => <li key={idx}>{renderInline(it)}</li>)}
          </ol>,
        );
        continue;
      }

      if (BULLET_RE.test(line)) {
        const items: string[] = [];
        while (i < lines.length && BULLET_RE.test(lines[i]) && !CHECK_RE.test(lines[i])) {
          items.push(lines[i++].replace(BULLET_RE, ""));
        }
        blocks.push(<ul key={key++}>{items.map((it, idx) => <li key={idx}>{renderInline(it)}</li>)}</ul>);
        continue;
      }

      const para: string[] = [];
      while (i < lines.length && !isBlockStart(lines, i)) para.push(lines[i++]);
      if (!para.length) para.push(lines[i++]);
      blocks.push(<p key={key++}>{para.map((p, idx) => <React.Fragment key={idx}>{idx > 0 && <br />}{renderInline(p)}</React.Fragment>)}</p>);
    }
  };

  for (const seg of splitCodeFences(text)) {
    if (seg.kind === "code") blocks.push(<CodeBlock key={key++} lang={seg.lang} code={seg.code} />);
    else pushProse(seg.text);
  }
  return <div className="md-prose">{blocks}</div>;
}
