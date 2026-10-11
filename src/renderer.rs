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

fn normalize_phone_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut blank_run = 0usize;
    for raw_line in input.replace("\r\n", "\n").lines() {
        let line = raw_line.trim_end();
        if line.trim().is_empty() {
            blank_run += 1;
            if blank_run <= 1 && !out.is_empty() {
                out.push('\n');
            }
            continue;
        }
        blank_run = 0;
        if !out.is_empty() {
            out.push('\n');
        }
        // Convert ATX markdown headings cleanly to plain uppercase/bold-free lines
        let stripped = line.trim_start_matches('#').trim_start();
        if line.starts_with('#') && !stripped.is_empty() {
            out.push_str(stripped);
        } else {
            out.push_str(line);
        }
    }
    out.trim().to_string()
}

fn split_chunks(text: &str, max_chars: usize) -> Vec<String> {
    if text.chars().count() <= max_chars {
        return vec![text.to_string()];
    }

    let mut chunks = Vec::new();
    let mut current = String::new();

    for paragraph in text.split("\n\n") {
        let para_len = paragraph.chars().count();
        let cur_len = current.chars().count();
        if !current.is_empty() && cur_len + 2 + para_len <= max_chars {
            current.push_str("\n\n");
            current.push_str(paragraph);
            continue;
        }
        if !current.is_empty() {
            chunks.push(std::mem::take(&mut current));
        }
        if para_len <= max_chars {
            current.push_str(paragraph);
        } else {
            // Split long paragraph at whitespace boundaries safely across Unicode chars
            let mut slice_buf = String::new();
            for word in paragraph.split_whitespace() {
                let wlen = word.chars().count();
                let blen = slice_buf.chars().count();
                if !slice_buf.is_empty() && blen + 1 + wlen > max_chars {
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
                    if !slice_buf.is_empty() {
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
}
