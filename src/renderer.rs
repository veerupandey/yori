//! Phone-friendly message renderer: clean markdown stripping, char-boundary safe chunking,
//! and bounded delivery with `"Want the rest?"` continuation.

pub const DEFAULT_CHUNK_CHARS: usize = 900;
pub const MAX_IMMEDIATE_CHUNKS: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedReply {
    pub chunks: Vec<String>,
    pub remainder: Option<String>,
}

pub fn clean_internal_links(text: &str) -> String {
    strip_artifact_hash_prefixes(&rewrite_markdown_links(text, true))
}

pub fn render_for_channel(channel: &str, text: &str) -> RenderedReply {
    if matches!(channel, "desk" | "email") {
        let cleaned = clean_internal_links(text);
        RenderedReply { chunks: if cleaned.trim().is_empty() { vec![] } else { vec![cleaned] }, remainder: None }
    } else {
        render_for_phone(text)
    }
}

pub fn render_for_phone(text: &str) -> RenderedReply {
    render_with_limits(text, DEFAULT_CHUNK_CHARS, MAX_IMMEDIATE_CHUNKS)
}

const MORE_PROMPT: &str = "\n\n(More available — reply \"more\" for the rest.)";

pub fn render_with_limits(text: &str, chunk_chars: usize, max_chunks: usize) -> RenderedReply {
    let cleaned = normalize_phone_text(text);
    if cleaned.is_empty() {
        return RenderedReply { chunks: vec![], remainder: None };
    }

    let max_chunks = max_chunks.max(1);
    let limit = chunk_chars.max(80);
    let all_chunks = split_chunks(&cleaned, limit);
    if all_chunks.len() <= max_chunks {
        return RenderedReply { chunks: all_chunks, remainder: None };
    }

    let mut immediate = all_chunks[..max_chunks].to_vec();
    let mut overflow_prefix = None;
    let max_last_chars = limit.saturating_sub(MORE_PROMPT.chars().count());
    if let Some(last) = immediate.last_mut() {
        if last.chars().count() > max_last_chars {
            let (head, tail) = split_for_suffix(last, max_last_chars);
            *last = head;
            if !tail.is_empty() {
                overflow_prefix = Some(tail);
            }
        }
        last.push_str(MORE_PROMPT);
    }
    let rest = overflow_prefix
        .iter()
        .map(String::as_str)
        .chain(all_chunks[max_chunks..].iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join("\n\n");
    RenderedReply { chunks: immediate, remainder: Some(rest) }
}

fn split_for_suffix(s: &str, max_chars: usize) -> (String, String) {
    if max_chars == 0 {
        return (String::new(), s.to_string());
    }
    let Some((hard_byte, _)) = s.char_indices().nth(max_chars) else {
        return (s.to_string(), String::new());
    };
    if let Some(ws_pos) = s[..hard_byte].rfind(char::is_whitespace) {
        let head = s[..ws_pos].trim_end();
        if !head.is_empty() {
            return (head.to_string(), s[ws_pos..].trim_start().to_string());
        }
    }
    (s[..hard_byte].to_string(), s[hard_byte..].trim_start().to_string())
}

pub fn normalize_phone_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut blank_run = 0usize;
    let mut in_code_fence = false;

    for raw_line in input.replace("\r\n", "\n").lines() {
        let trimmed = raw_line.trim();
        if trimmed.starts_with("```") {
            in_code_fence = !in_code_fence;
            continue;
        }
        if trimmed.is_empty() {
            blank_run += 1;
            if blank_run <= 1 && !out.is_empty() {
                out.push('\n');
            }
            continue;
        }
        if !in_code_fence && (is_horizontal_rule(trimmed) || is_table_separator(trimmed)) {
            continue;
        }
        let formatted = if in_code_fence {
            raw_line.trim_end().to_string()
        } else {
            format_markdown_line(raw_line)
        };
        if formatted.trim().is_empty() {
            continue;
        }
        blank_run = 0;
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&formatted);
    }
    out.trim().to_string()
}

fn is_horizontal_rule(trimmed: &str) -> bool {
    let (mut count, mut kind) = (0usize, None);
    for c in trimmed.chars().filter(|c| !c.is_whitespace()) {
        if !matches!(c, '-' | '*' | '_') || *kind.get_or_insert(c) != c {
            return false;
        }
        count += 1;
    }
    count >= 3
}

fn is_table_separator(trimmed: &str) -> bool {
    trimmed.contains('|') && trimmed.chars().all(|c| matches!(c, '|' | '-' | ':' | ' ' | '\t'))
}

fn format_markdown_line(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('|') && trimmed.ends_with('|') && trimmed.len() > 2 {
        return trimmed[1..trimmed.len() - 1]
            .split('|')
            .map(|c| strip_inline_markdown(c.trim()))
            .filter(|c| !c.is_empty())
            .collect::<Vec<_>>()
            .join(" · ");
    }

    let without_quote = trimmed.strip_prefix("> ").or_else(|| trimmed.strip_prefix('>')).unwrap_or(trimmed).trim_start();
    let hashes = without_quote.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&hashes) && without_quote.as_bytes().get(hashes).is_some_and(u8::is_ascii_whitespace) {
        let stripped = without_quote[hashes..].trim();
        if !stripped.is_empty() {
            return strip_inline_markdown(stripped);
        }
    }

    for prefix in ["- ", "* ", "+ "] {
        if let Some(rest) = without_quote.strip_prefix(prefix) {
            let clean = strip_inline_markdown(rest.trim());
            if !clean.is_empty() {
                return format!("• {clean}");
            }
        }
    }
    strip_inline_markdown(without_quote)
}

fn strip_inline_markdown(input: &str) -> String {
    let mut s = strip_delim(&rewrite_markdown_links(input, false), "`", true);
    for d in ["**", "__", "~~"] {
        s = strip_delim(&s, d, false);
    }
    strip_artifact_hash_prefixes(&strip_italic_stars(&s))
}

fn strip_artifact_hash_prefixes(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < bytes.len() {
        let at_boundary = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        if at_boundary
            && i + 33 < bytes.len()
            && bytes[i + 32] == b'-'
            && bytes[i..i + 32].iter().all(u8::is_ascii_hexdigit)
            && bytes[i + 33].is_ascii_alphanumeric()
        {
            i += 33;
            continue;
        }
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn rewrite_markdown_links(s: &str, keep_http_md: bool) -> String {
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b_start = if bytes[i] == b'!' && bytes.get(i + 1) == Some(&b'[') { i + 1 } else { i };
        if bytes[b_start] == b'[' {
            if let Some(rel_close) = s[b_start + 1..].find(']') {
                let close_b = b_start + 1 + rel_close;
                if bytes.get(close_b + 1) == Some(&b'(') {
                    if let Some(rel_paren) = s[close_b + 2..].find(')') {
                        let close_p = close_b + 2 + rel_paren;
                        let label = s[b_start + 1..close_b].trim();
                        let target = s[close_b + 2..close_p].trim();
                        if target.starts_with("http://") || target.starts_with("https://") {
                            if keep_http_md {
                                out.push_str(&s[i..=close_p]);
                            } else if label.is_empty() || label == target {
                                out.push_str(target);
                            } else {
                                out.push_str(&format!("{label} ({target})"));
                            }
                        } else if !label.is_empty() && !label.to_ascii_lowercase().starts_with("download ") {
                            out.push_str(label);
                        }
                        i = close_p + 1;
                        continue;
                    }
                }
            }
        }
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn strip_delim(s: &str, delim: &str, allow_empty: bool) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find(delim) {
        out.push_str(&rest[..start]);
        let after = &rest[start + delim.len()..];
        if let Some(end) = after.find(delim).filter(|&e| allow_empty || e > 0) {
            out.push_str(&after[..end]);
            rest = &after[end + delim.len()..];
        } else {
            out.push_str(delim);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn strip_italic_stars(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'*' && bytes.get(i + 1).is_some_and(|b| !b.is_ascii_whitespace()) {
            if let Some(rel_end) = s[i + 1..].find('*') {
                let end = i + 1 + rel_end;
                if end > i + 1 && !bytes[end - 1].is_ascii_whitespace() {
                    out.push_str(&s[i + 1..end]);
                    i = end + 1;
                    continue;
                }
            }
        }
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_heading_or_leadin(paragraph: &str) -> bool {
    let trimmed = paragraph.trim();
    if trimmed.is_empty() || trimmed.contains('\n') || trimmed.chars().count() > 90 {
        return false;
    }
    trimmed.ends_with(':')
        || (!trimmed.ends_with(['.', '!', '?']) && !trimmed.starts_with(['•', '{']))
}

fn flush_slice(buf: &mut String, chunks: &mut Vec<String>) {
    let flushed = std::mem::take(buf);
    let trimmed = flushed.trim_end_matches('\n');
    if !trimmed.is_empty() {
        chunks.push(trimmed.to_string());
    }
}

fn append_piece(buf: &mut String, chunks: &mut Vec<String>, piece: &str, sep: char, max_chars: usize) {
    let needs_sep = !buf.is_empty() && !buf.ends_with('\n');
    if !buf.is_empty() && buf.chars().count() + usize::from(needs_sep) + piece.chars().count() > max_chars {
        flush_slice(buf, chunks);
    }
    if !buf.is_empty() && !buf.ends_with('\n') {
        buf.push(sep);
    }
    buf.push_str(piece);
}

fn split_chunks(text: &str, max_chars: usize) -> Vec<String> {
    if text.chars().count() <= max_chars {
        return vec![text.to_string()];
    }

    let paragraphs: Vec<&str> = text.split("\n\n").collect();
    let mut chunks = Vec::new();
    let mut current = String::new();

    for (idx, paragraph) in paragraphs.iter().enumerate() {
        let para_len = paragraph.chars().count();
        let cur_len = current.chars().count();
        if !current.is_empty() && cur_len + 2 + para_len <= max_chars {
            let would_orphan = is_heading_or_leadin(paragraph)
                && paragraphs.get(idx + 1).is_some_and(|next| cur_len + 2 + para_len + 2 + next.chars().count() > max_chars);
            if !would_orphan {
                current.push_str("\n\n");
                current.push_str(paragraph);
                continue;
            }
        }
        if para_len <= max_chars {
            if !current.is_empty() {
                chunks.push(std::mem::take(&mut current));
            }
            current.push_str(paragraph);
            continue;
        }
        let mut slice_buf = if !current.is_empty() && is_heading_or_leadin(&current) && cur_len + 20 < max_chars {
            let mut h = std::mem::take(&mut current);
            h.push_str("\n\n");
            h
        } else {
            if !current.is_empty() {
                chunks.push(std::mem::take(&mut current));
            }
            String::new()
        };
        for line in paragraph.split('\n') {
            if line.chars().count() <= max_chars {
                append_piece(&mut slice_buf, &mut chunks, line, '\n', max_chars);
                continue;
            }
            if !slice_buf.is_empty() && !slice_buf.ends_with('\n') {
                if slice_buf.chars().count() + 2 < max_chars {
                    slice_buf.push('\n');
                } else {
                    chunks.push(std::mem::take(&mut slice_buf));
                }
            }
            for word in line.split_whitespace() {
                if word.chars().count() <= max_chars {
                    append_piece(&mut slice_buf, &mut chunks, word, ' ', max_chars);
                } else {
                    if !slice_buf.is_empty() {
                        flush_slice(&mut slice_buf, &mut chunks);
                    }
                    let mut chars = word.chars();
                    loop {
                        let part: String = chars.by_ref().take(max_chars).collect();
                        if part.is_empty() {
                            break;
                        }
                        if part.chars().count() == max_chars {
                            chunks.push(part);
                        } else {
                            slice_buf = part;
                        }
                    }
                }
            }
        }
        if !slice_buf.is_empty() {
            current = slice_buf;
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_unicode_safely_and_offers_remainder() {
        let long = (0..12)
            .map(|i| {
                format!(
                    "Section {i}: café résumé 日本語 ✨ {}",
                    "detail ".repeat(25)
                )
            })
            .collect::<Vec<_>>()
            .join("\n\n");
        let rendered = render_with_limits(&long, 200, 2);
        assert_eq!(rendered.chunks.len(), 2);
        assert!(rendered.chunks[1].contains("reply \"more\""));
        assert!(rendered.remainder.is_some());
    }

    #[test]
    fn strips_markdown_bold_links_bullets_tables_and_fences_for_phone() {
        let md = "### Carousel Ready\n\
Each slide is **1080 × 1350 pixels** (scale 2 * 3) with *warm* lighting.\n\n\
- [Slide 1](artifacts/1269b1d2-slide-01.png)\n\
- Check [Docs](https://example.com/guide) and `render_carousel`\n\n\
| Slide | Focus |\n\
| --- | --- |\n\
| 1 | Hero |\n\
---\n\
```json\n{\"ok\": true}\n```";
        let out = normalize_phone_text(md);
        assert!(!out.contains("**"), "should strip bold: {out}");
        assert!(!out.contains("###"), "should strip headings: {out}");
        assert!(
            !out.contains("artifacts/"),
            "should hide internal paths: {out}"
        );
        assert!(!out.contains("```"), "should strip code fences: {out}");
        assert!(out.contains("1080 × 1350 pixels"));
        assert!(
            out.contains("2 * 3"),
            "should preserve spaced multiplication"
        );
        let with_dl = normalize_phone_text(
            "Done!\n\n[Download caption and alt text](artifacts/1661-caption.md)\n#VelvetRoast #ColdBrew\n- 3c5c1381ff80594d65a8b65049755cbf-slide-01.png\nReady to post.",
        );
        assert!(!with_dl.contains("Download caption"));
        assert!(with_dl.contains("#VelvetRoast #ColdBrew"));
        assert!(with_dl.contains("• slide-01.png"));
        assert!(!with_dl.contains("3c5c1381"));
        assert!(with_dl.contains("Ready to post."));
        assert!(out.contains("• Slide 1"));
        assert!(out.contains("Docs (https://example.com/guide)"));
        assert!(out.contains("Slide · Focus"));
        assert!(out.contains("1 · Hero"));
    }

    #[test]
    fn keeps_section_headings_and_leadins_attached_to_following_body() {
        let text = format!(
            "{}\n\n2. Kyoto and Uji transport\n\n{}\n\nA workable budget for two:\n\n• Hotel: $600\n• Meals: $360\n• Tea: $200",
            "Intro paragraph about November foliage. ".repeat(4),
            "Take the JR or Keihan line to Uji and walk along the river. ".repeat(4),
        );
        let rendered = render_with_limits(&text, 220, 5);
        for chunk in &rendered.chunks {
            assert!(
                !chunk.trim_end().ends_with("2. Kyoto and Uji transport"),
                "section heading should not be orphaned at chunk end: {chunk}"
            );
            assert!(
                !chunk.trim_end().ends_with("A workable budget for two:"),
                "lead-in heading should not be orphaned at chunk end: {chunk}"
            );
        }
        assert!(rendered
            .chunks
            .iter()
            .any(|c| c.contains("2. Kyoto and Uji transport\n\nTake the JR")));
        assert!(rendered
            .chunks
            .iter()
            .any(|c| c.contains("A workable budget for two:\n\n• Hotel: $600")));
    }

    #[test]
    fn chunk_with_more_prompt_fits_limit_and_zero_max_chunks_does_not_drop() {
        let long = (0..10)
            .map(|i| format!("Paragraph {i}: {}", "word ".repeat(20)))
            .collect::<Vec<_>>()
            .join("\n\n");

        for limit in [80usize, 120, 200] {
            let rendered = render_with_limits(&long, limit, 2);
            assert_eq!(rendered.chunks.len(), 2);
            for c in &rendered.chunks {
                assert!(
                    c.chars().count() <= limit,
                    "chunk exceeded limit {limit}: len={} chunk={c:?}",
                    c.chars().count()
                );
            }
            assert!(rendered.chunks[1].contains("reply \"more\""));
            assert!(rendered.remainder.is_some());
        }

        // max_chunks == 0 clamps to 1 and does not drop short or long messages
        let short_rendered = render_with_limits("Hello there", 120, 0);
        assert_eq!(short_rendered.chunks, vec!["Hello there"]);
        assert_eq!(short_rendered.remainder, None);

        let long_rendered = render_with_limits(&long, 120, 0);
        assert_eq!(long_rendered.chunks.len(), 1);
        assert!(long_rendered.chunks[0].chars().count() <= 120);
        assert!(long_rendered.remainder.is_some());
    }

    #[test]
    fn preserves_newlines_in_bullet_lists_and_splits_zwj_emoji_words_safely() {
        let bullets = (1..=12)
            .map(|i| format!("- Bullet item number {i} with details"))
            .collect::<Vec<_>>()
            .join("\n");
        let rendered = render_with_limits(&bullets, 120, 5);
        assert!(rendered.chunks.len() >= 2);
        for chunk in &rendered.chunks {
            assert!(chunk.contains('\n'), "chunk lost bullet line breaks: {chunk:?}");
            assert!(chunk.chars().count() <= 120);
        }

        let zwj_word = "👩🏽‍🚀".repeat(40);
        let zwj_rendered = render_with_limits(&zwj_word, 90, 5);
        assert!(zwj_rendered.chunks.len() >= 2);
        for chunk in &zwj_rendered.chunks {
            assert!(chunk.chars().count() <= 90);
        }
    }
}
