//! Phone-friendly message renderer: clean markdown stripping, char-boundary safe chunking,
//! and bounded delivery with `"Want the rest?"` continuation.

pub const DEFAULT_CHUNK_CHARS: usize = 900;
pub const MAX_IMMEDIATE_CHUNKS: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedReply {
    pub chunks: Vec<String>,
    pub remainder: Option<String>,
}

pub fn render_for_phone(text: &str) -> RenderedReply {
    render_with_limits(text, DEFAULT_CHUNK_CHARS, MAX_IMMEDIATE_CHUNKS)
}

pub fn render_with_limits(text: &str, chunk_chars: usize, max_chunks: usize) -> RenderedReply {
    let cleaned = normalize_phone_text(text);
    if cleaned.is_empty() {
        return RenderedReply {
            chunks: vec![],
            remainder: None,
        };
    }

    let all_chunks = split_chunks(&cleaned, chunk_chars.max(80));
    if all_chunks.len() <= max_chunks {
        return RenderedReply {
            chunks: all_chunks,
            remainder: None,
        };
    }

    let mut immediate = all_chunks[..max_chunks].to_vec();
    let rest = all_chunks[max_chunks..].join("\n\n");
    if let Some(last) = immediate.last_mut() {
        last.push_str("\n\n(More available — reply \"more\" for the rest.)");
    }
    RenderedReply {
        chunks: immediate,
        remainder: Some(rest),
    }
}

pub fn normalize_phone_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut blank_run = 0usize;
    let mut in_code_fence = false;

    for raw_line in input.replace("\r\n", "\n").lines() {
        let trimmed = raw_line.trim();

        // Strip markdown code fence delimiters (```lang / ```) while keeping the content readable.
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

        // Skip horizontal rules and markdown table separator rows (e.g. `---`, `| --- | --- |`).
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
    let chars: Vec<char> = trimmed.chars().filter(|c| !c.is_whitespace()).collect();
    chars.len() >= 3
        && (chars.iter().all(|&c| c == '-')
            || chars.iter().all(|&c| c == '*')
            || chars.iter().all(|&c| c == '_'))
}

fn is_table_separator(trimmed: &str) -> bool {
    trimmed.contains('|')
        && trimmed
            .chars()
            .all(|c| matches!(c, '|' | '-' | ':' | ' ' | '\t'))
}

fn format_markdown_line(raw: &str) -> String {
    let trimmed = raw.trim();

    // Markdown pipe table row: `| Col A | Col B |` -> `Col A · Col B`
    if trimmed.starts_with('|') && trimmed.ends_with('|') && trimmed.len() > 2 {
        let cells: Vec<String> = trimmed[1..trimmed.len() - 1]
            .split('|')
            .map(|c| strip_inline_markdown(c.trim()))
            .filter(|c| !c.is_empty())
            .collect();
        return cells.join(" · ");
    }

    // Blockquote prefix `> `
    let without_quote = trimmed
        .strip_prefix("> ")
        .or_else(|| trimmed.strip_prefix('>'))
        .unwrap_or(trimmed)
        .trim_start();

    // ATX headings (`# Title`, `## Subtitle`, etc.) — require whitespace after `#` so `#hashtags` stay intact.
    let hash_count = without_quote.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&hash_count)
        && without_quote
            .as_bytes()
            .get(hash_count)
            .is_some_and(|b| b.is_ascii_whitespace())
    {
        let stripped = without_quote[hash_count..].trim();
        if !stripped.is_empty() {
            return strip_inline_markdown(stripped);
        }
    }

    // Unordered list markers (`- item`, `* item`, `+ item`) -> clean `• item`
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
    // 1. Rewrite markdown links/images `[label](target)` cleanly before stripping emphasis.
    let linked = rewrite_markdown_links(input);
    // 2. Strip inline code backticks (`code` -> code).
    let no_code = strip_paired_delim(&linked, '`');
    // 3. Strip bold/strikethrough (`**text**`, `__text__`, `~~text~~`).
    let no_bold = strip_double_delim(&no_code, "**");
    let no_ubold = strip_double_delim(&no_bold, "__");
    let no_strike = strip_double_delim(&no_ubold, "~~");
    // 4. Strip single-star italic (`*text*`) while leaving spaced multiplication (`1080 * 1350`) intact.
    let no_italic = strip_italic_stars(&no_strike);
    // 5. Strip internal 32-hex artifact filename prefixes (`<32hex>-slide-01.png` -> `slide-01.png`).
    strip_artifact_hash_prefixes(&no_italic)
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
            && bytes[i..i + 32].iter().all(|b| b.is_ascii_hexdigit())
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

fn rewrite_markdown_links(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let is_img = bytes[i] == b'!' && i + 1 < bytes.len() && bytes[i + 1] == b'[';
        let bracket_start = if is_img { i + 1 } else { i };
        if bytes[bracket_start] == b'[' {
            if let Some(rel_close) = s[bracket_start + 1..].find(']') {
                let close_bracket = bracket_start + 1 + rel_close;
                if close_bracket + 1 < bytes.len() && bytes[close_bracket + 1] == b'(' {
                    if let Some(rel_paren) = s[close_bracket + 2..].find(')') {
                        let close_paren = close_bracket + 2 + rel_paren;
                        let label = s[bracket_start + 1..close_bracket].trim();
                        let target = s[close_bracket + 2..close_paren].trim();
                        if target.starts_with("http://") || target.starts_with("https://") {
                            if label.is_empty() || label == target {
                                out.push_str(target);
                            } else {
                                out.push_str(label);
                                out.push_str(" (");
                                out.push_str(target);
                                out.push(')');
                            }
                        } else if !label.is_empty()
                            && !label.to_ascii_lowercase().starts_with("download ")
                        {
                            // Internal workspace/artifact links: drop dead "Download ..." UI labels, keep clean human labels.
                            out.push_str(label);
                        }
                        i = close_paren + 1;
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

fn strip_paired_delim(s: &str, delim: char) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find(delim) {
        out.push_str(&rest[..start]);
        let after = &rest[start + delim.len_utf8()..];
        if let Some(end) = after.find(delim) {
            out.push_str(&after[..end]);
            rest = &after[end + delim.len_utf8()..];
        } else {
            out.push(delim);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

fn strip_double_delim(s: &str, delim: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find(delim) {
        out.push_str(&rest[..start]);
        let after = &rest[start + delim.len()..];
        if let Some(end) = after.find(delim) {
            if end > 0 {
                out.push_str(&after[..end]);
                rest = &after[end + delim.len()..];
                continue;
            }
        }
        out.push_str(delim);
        rest = after;
    }
    out.push_str(rest);
    out
}

fn strip_italic_stars(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'*' {
            let next_non_ws = i + 1 < bytes.len() && !bytes[i + 1].is_ascii_whitespace();
            if next_non_ws {
                if let Some(rel_end) = s[i + 1..].find('*') {
                    let end = i + 1 + rel_end;
                    let prev_non_ws = end > i + 1 && !bytes[end - 1].is_ascii_whitespace();
                    if prev_non_ws {
                        out.push_str(&s[i + 1..end]);
                        i = end + 1;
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

fn is_heading_or_leadin(paragraph: &str) -> bool {
    let trimmed = paragraph.trim();
    if trimmed.is_empty() || trimmed.contains('\n') {
        return false;
    }
    let char_len = trimmed.chars().count();
    if char_len > 90 {
        return false;
    }
    if trimmed.ends_with(':') {
        return true;
    }
    // Short single-line section title (e.g. `2. Kyoto and Uji transport`, `Budget breakdown`)
    // that does not end a complete sentence with `.`, `!`, or `?`.
    let ends_sentence = trimmed.ends_with('.') || trimmed.ends_with('!') || trimmed.ends_with('?');
    if !ends_sentence && !trimmed.starts_with('•') && !trimmed.starts_with('{') {
        return true;
    }
    false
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
            // Keep headings and lead-in lines glued to the paragraph/list that follows them
            // rather than leaving an orphaned heading at the bottom of the previous bubble.
            let would_orphan = is_heading_or_leadin(paragraph)
                && paragraphs.get(idx + 1).is_some_and(|next| {
                    cur_len + 2 + para_len + 2 + next.chars().count() > max_chars
                });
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
        } else {
            // If `current` is a standalone heading, keep it glued to the start of the long paragraph.
            let mut slice_buf = if !current.is_empty()
                && is_heading_or_leadin(&current)
                && current.chars().count() + 20 < max_chars
            {
                let mut h = std::mem::take(&mut current);
                h.push_str("\n\n");
                h
            } else {
                if !current.is_empty() {
                    chunks.push(std::mem::take(&mut current));
                }
                String::new()
            };
            // Split long paragraph at whitespace boundaries safely across Unicode chars
            for word in paragraph.split_whitespace() {
                let wlen = word.chars().count();
                let blen = slice_buf.chars().count();
                let needs_space = !slice_buf.is_empty() && !slice_buf.ends_with('\n');
                let sep = if needs_space { 1 } else { 0 };
                if !slice_buf.is_empty() && blen + sep + wlen > max_chars {
                    chunks.push(std::mem::take(&mut slice_buf));
                }
                if wlen > max_chars {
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
                } else {
                    if !slice_buf.is_empty() && !slice_buf.ends_with('\n') {
                        slice_buf.push(' ');
                    }
                    slice_buf.push_str(word);
                }
            }
            if !slice_buf.is_empty() {
                current = slice_buf;
            }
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
}
