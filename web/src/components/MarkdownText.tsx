import React, { useState } from "react";
import { Check, Copy } from "lucide-react";

function renderInline(text: string): React.ReactNode[] {
  const parts: React.ReactNode[] = [];
  const regex = /(\[[^\]]+\]\(https?:\/\/[^)\s]+\)|`[^`]+`|\*\*[^*]+\*\*|\*[^*]+\*|https?:\/\/[^\s<>()]+)/g;
  let last = 0, key = 0, match: RegExpExecArray | null;
  while ((match = regex.exec(text)) !== null) {
    if (match.index > last) parts.push(text.slice(last, match.index));
    const tok = match[0];
    if (tok.startsWith("[")) {
      const m = tok.match(/^\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)$/);
      parts.push(m ? <a key={key++} href={m[2]} target="_blank" rel="noreferrer">{m[1]}</a> : tok);
    } else if (tok.startsWith("`")) parts.push(<code key={key++}>{tok.slice(1, -1)}</code>);
    else if (tok.startsWith("**")) parts.push(<strong key={key++}>{tok.slice(2, -2)}</strong>);
    else if (tok.startsWith("*")) parts.push(<em key={key++}>{tok.slice(1, -1)}</em>);
    else parts.push(<a key={key++} href={tok} target="_blank" rel="noreferrer">{tok}</a>);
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
        <button type="button" className="btn ghost sm" style={{ padding: "2px 6px", fontSize: 11 }} onClick={() => {
          navigator.clipboard?.writeText(code).catch(() => {});
          setCopied(true);
          setTimeout(() => setCopied(false), 1600);
        }}>
          {copied ? <Check size={12} /> : <Copy size={12} />} {copied ? "Copied" : "Copy"}
        </button>
      </div>
      <pre><code>{code}</code></pre>
    </div>
  );
}

export function MarkdownText({ text }: { text: string }) {
  const blocks: React.ReactNode[] = [];
  const fenceRegex = /```([a-zA-Z0-9_-]*)\n([\s\S]*?)```/g;
  let last = 0, key = 0, match: RegExpExecArray | null;

  const pushProse = (chunk: string) => {
    const lines = chunk.split(/\r?\n/);
    for (let i = 0; i < lines.length;) {
      const line = lines[i];
      if (!line.trim()) { i++; continue; }
      if (/^#{1,3}\s+/.test(line)) { blocks.push(<h4 key={key++}>{renderInline(line.replace(/^#{1,3}\s+/, ""))}</h4>); i++; continue; }
      const listMatch = /^\s*[-*•]\s+/.test(line) ? /^\s*[-*•]\s+/ : /^\s*\d+\.\s+/.test(line) ? /^\s*\d+\.\s+/ : null;
      if (listMatch) {
        const Tag = listMatch.source.includes("\\d") ? "ol" : "ul";
        const items: string[] = [];
        while (i < lines.length && listMatch.test(lines[i])) items.push(lines[i++].replace(listMatch, ""));
        blocks.push(<Tag key={key++}>{items.map((it, idx) => <li key={idx}>{renderInline(it)}</li>)}</Tag>);
        continue;
      }
      const para: string[] = [];
      while (i < lines.length && lines[i].trim() && !/^(#{1,3}\s+|\s*[-*•]\s+|\s*\d+\.\s+)/.test(lines[i])) para.push(lines[i++]);
      blocks.push(<p key={key++}>{para.map((p, idx) => <React.Fragment key={idx}>{idx > 0 && <br />}{renderInline(p)}</React.Fragment>)}</p>);
    }
  };

  while ((match = fenceRegex.exec(text)) !== null) {
    if (match.index > last) pushProse(text.slice(last, match.index));
    blocks.push(<CodeBlock key={key++} lang={match[1]} code={match[2].replace(/\n$/, "")} />);
    last = match.index + match[0].length;
  }
  if (last < text.length) pushProse(text.slice(last));
  return <div className="md-prose">{blocks}</div>;
}
