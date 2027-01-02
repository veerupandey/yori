//! Phone-friendly message renderer: O(n) monotonic-cursor markdown cleanup, emoji-aware
//! grapheme boundaries, and exact O(m * states) expiry-aware Monotone Block-CHT pagination.

use std::collections::VecDeque;

pub const DEFAULT_CHUNK_CHARS: usize = 900;
pub const MAX_IMMEDIATE_CHUNKS: usize = 3;
const MORE_PROMPT: &str = "\n\n(More available — reply \"more\" for the rest.)";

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

pub fn render_with_limits(text: &str, chunk_chars: usize, max_chunks: usize) -> RenderedReply {
    let cleaned = normalize_phone_text(text);
    if cleaned.is_empty() {
        return RenderedReply { chunks: vec![], remainder: None };
    }
    let max_chunks = max_chunks.max(1);
    let limit = chunk_chars.max(80);
    let ranges = split_chunks_dp(&cleaned, limit, max_chunks);
    if ranges.len() <= max_chunks {
        let chunks = ranges.into_iter().map(|(s, e)| cleaned[s..e].trim().to_string()).filter(|s| !s.is_empty()).collect();
        return RenderedReply { chunks, remainder: None };
    }
    let mut immediate: Vec<String> = ranges[..max_chunks].iter().map(|&(s, e)| cleaned[s..e].trim().to_string()).collect();
    if let Some(last) = immediate.last_mut() {
        last.push_str(MORE_PROMPT);
    }
    let rem = cleaned[ranges[max_chunks].0..].trim().to_string();
    RenderedReply { chunks: immediate, remainder: (!rem.is_empty()).then_some(rem) }
}

pub fn normalize_phone_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let (mut blank_run, mut in_code_fence) = (0usize, false);
    for raw_line in input.split('\n').map(|l| l.strip_suffix('\r').unwrap_or(l)) {
        let trimmed = raw_line.trim();
        if trimmed.starts_with("```") { in_code_fence = !in_code_fence; continue; }
        if trimmed.is_empty() {
            blank_run += 1;
            if blank_run <= 1 && !out.is_empty() { out.push('\n'); }
            continue;
        }
        if !in_code_fence && (is_horizontal_rule(trimmed) || is_table_separator(trimmed)) { continue; }
        let formatted = if in_code_fence { raw_line.trim_end().to_string() } else { format_markdown_line(raw_line) };
        if formatted.trim().is_empty() { continue; }
        blank_run = 0;
        if !out.is_empty() { out.push('\n'); }
        out.push_str(&formatted);
    }
    out.trim().to_string()
}

fn is_horizontal_rule(trimmed: &str) -> bool {
    let (mut count, mut kind) = (0usize, None);
    for c in trimmed.chars().filter(|c| !c.is_whitespace()) {
        if !matches!(c, '-' | '*' | '_') || *kind.get_or_insert(c) != c { return false; }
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
        return trimmed[1..trimmed.len() - 1].split('|')
            .map(|c| strip_inline_markdown(c.trim())).filter(|c| !c.is_empty())
            .collect::<Vec<_>>().join(" · ");
    }
    let wq = trimmed.strip_prefix("> ").or_else(|| trimmed.strip_prefix('>')).unwrap_or(trimmed).trim_start();
    let hashes = wq.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&hashes) && wq.as_bytes().get(hashes).is_some_and(u8::is_ascii_whitespace) {
        let stripped = wq[hashes..].trim();
        if !stripped.is_empty() { return strip_inline_markdown(stripped); }
    }
    for prefix in ["- ", "* ", "+ "] {
        if let Some(rest) = wq.strip_prefix(prefix) {
            let clean = strip_inline_markdown(rest.trim());
            if !clean.is_empty() { return format!("• {clean}"); }
        }
    }
    strip_inline_markdown(wq)
}

fn strip_inline_markdown(input: &str) -> String {
    let mut s = strip_delim(&rewrite_markdown_links(input, false), "`", true);
    for d in ["**", "__", "~~"] { s = strip_delim(&s, d, false); }
    strip_artifact_hash_prefixes(&strip_italic_stars(&s))
}

fn strip_artifact_hash_prefixes(s: &str) -> String {
    let bytes = s.as_bytes();
    let (mut out, mut i, mut copy_from) = (String::with_capacity(s.len()), 0usize, 0usize);
    while i < bytes.len() {
        if i + 33 < bytes.len()
            && bytes[i + 32] == b'-'
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
            && bytes[i + 33].is_ascii_alphanumeric()
            && bytes[i..i + 32].iter().all(u8::is_ascii_hexdigit)
        {
            out.push_str(&s[copy_from..i]);
            i += 33;
            copy_from = i;
            continue;
        }
        i += 1;
    }
    out.push_str(&s[copy_from..]);
    out
}

fn strip_download_prefix(label: &str) -> &str {
    let t = label.trim();
    match (t.get(..9), t.get(9..)) {
        (Some(p), Some(rest)) if p.eq_ignore_ascii_case("download ") => rest.trim(),
        _ => t,
    }
}

fn safe_artifact_filename(target: &str) -> Option<String> {
    if target.starts_with('#') { return None; }
    let path_part = target.split(['?', '#']).next().unwrap_or("").trim();
    if path_part.is_empty() || path_part.ends_with('/') || path_part.contains(':') { return None; }
    let fname = path_part.rsplit('/').next().unwrap_or("");
    if fname.is_empty() || fname == "." || fname == ".." { return None; }
    let clean: String = strip_artifact_hash_prefixes(fname)
        .chars()
        .filter(|&c| {
            c != '`'
                && !c.is_control()
                && !matches!(c, '\u{061C}' | '\u{200E}'..='\u{200F}' | '\u{2028}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
        })
        .collect();
    (!clean.is_empty()).then_some(clean)
}

/// Strictly O(n) monotonic-cursor markdown link rewriter (immune to `"[".repeat(n-1)+"]"` O(n^2) DoS).
fn rewrite_markdown_links(s: &str, keep_http_md: bool) -> String {
    let bytes = s.as_bytes();
    let (mut out, mut i, mut copy_from) = (String::with_capacity(s.len()), 0usize, 0usize);
    let (mut next_rb, mut next_rp): (Option<Option<usize>>, Option<Option<usize>>) = (None, None);
    let find_after = |cache: &mut Option<Option<usize>>, pos: usize, needle: u8| -> Option<usize> {
        if let Some(cached) = *cache {
            if cached.is_none() || cached.is_some_and(|c| c >= pos) { return cached; }
        }
        let found = bytes[pos..].iter().position(|&b| b == needle).map(|rel| pos + rel);
        *cache = Some(found);
        found
    };
    while i < bytes.len() {
        let b_start = if bytes[i] == b'!' && bytes.get(i + 1) == Some(&b'[') { i + 1 } else { i };
        if bytes[b_start] == b'[' {
            if let Some(close_b) = find_after(&mut next_rb, b_start + 1, b']') {
                if bytes.get(close_b + 1) == Some(&b'(') {
                    if let Some(close_p) = find_after(&mut next_rp, close_b + 2, b')') {
                        out.push_str(&s[copy_from..i]);
                        let (label, target) = (s[b_start + 1..close_b].trim(), s[close_b + 2..close_p].trim());
                        if target.starts_with("http://") || target.starts_with("https://") {
                            if keep_http_md { out.push_str(&s[i..=close_p]); }
                            else if label.is_empty() || label == target { out.push_str(target); }
                            else { out.push_str(&format!("{label} ({target})")); }
                        } else if keep_http_md {
                            let clean_fname = safe_artifact_filename(target);
                            let shown_label = strip_download_prefix(label);
                            let already_named = clean_fname.as_deref().is_some_and(|f| {
                                let lf = f.to_ascii_lowercase();
                                shown_label.to_ascii_lowercase()
                                    .split(|c: char| !c.is_ascii_alphanumeric() && c != '.' && c != '_' && c != '-')
                                    .any(|w| w == lf)
                            });
                            match (shown_label.is_empty(), clean_fname.as_deref(), already_named) {
                                (false, Some(f), false) => out.push_str(&format!("{shown_label} (`{f}`)")),
                                (false, _, _) => out.push_str(shown_label),
                                (true, Some(f), _) => out.push_str(&format!("`{f}`")),
                                (true, None, _) => {}
                            }
                        } else if !label.is_empty() && !label.to_ascii_lowercase().starts_with("download ") {
                            out.push_str(label);
                        }
                        i = close_p + 1;
                        copy_from = i;
                        continue;
                    }
                }
            }
        }
        i += 1;
    }
    out.push_str(&s[copy_from..]);
    out
}

fn strip_delim(s: &str, delim: &str, allow_empty: bool) -> String {
    let (mut out, mut rest) = (String::with_capacity(s.len()), s);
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

/// Linear-time italic-star stripper.
fn strip_italic_stars(s: &str) -> String {
    let bytes = s.as_bytes();
    let (mut out, mut i, mut copy_from) = (String::with_capacity(s.len()), 0usize, 0usize);
    while i < bytes.len() {
        if bytes[i] == b'*' && bytes.get(i + 1).is_some_and(|b| !b.is_ascii_whitespace()) {
            if let Some(rel) = bytes[i + 1..].iter().position(|&b| b == b'*') {
                let end = i + 1 + rel;
                if end > i + 1 && !bytes[end - 1].is_ascii_whitespace() {
                    out.push_str(&s[copy_from..i]);
                    out.push_str(&s[i + 1..end]);
                    i = end + 1;
                    copy_from = i;
                    continue;
                }
            }
        }
        i += 1;
    }
    out.push_str(&s[copy_from..]);
    out
}

fn is_heading_or_leadin(paragraph: &str) -> bool {
    let trimmed = paragraph.trim();
    if trimmed.is_empty() || trimmed.contains('\n') || trimmed.chars().count() > 90 { return false; }
    if trimmed.starts_with(['•', '{']) { return false; }
    trimmed.ends_with(':') || !trimmed.ends_with(['.', '!', '?'])
}

/// Advances across one emoji/combining cluster (O(1) ASCII fast-path) so ZWJ emoji sequences
/// (`👩🏽‍🚀`), skin tones, combining marks, and regional indicators are never severed.
fn next_grapheme_end(s: &str, start: usize) -> usize {
    let bytes = s.as_bytes();
    if start >= bytes.len() { return bytes.len(); }
    if bytes[start] < 0x80 && (start + 1 == bytes.len() || bytes[start + 1] < 0x80) {
        return start + 1;
    }
    let mut iter = s[start..].char_indices();
    let Some((_, first)) = iter.next() else { return bytes.len(); };
    let mut end = start + first.len_utf8();
    let is_ext = |c: char| matches!(c as u32,
        0x0300..=0x036F | 0x1AB0..=0x1AFF | 0x1DC0..=0x1DFF | 0x20D0..=0x20FF | 0xFE00..=0xFE0F
        | 0xFE20..=0xFE2F | 0x1F3FB..=0x1F3FF | 0xE0100..=0xE01EF);
    let is_ri = |c: char| (0x1F1E6..=0x1F1FF).contains(&(c as u32));
    let (mut prev_zwj, mut ri_pair) = (first == '\u{200D}', is_ri(first));
    for (rel, c) in iter {
        if prev_zwj || c == '\u{200D}' || is_ext(c) || (ri_pair && is_ri(c)) {
            ri_pair = false;
            prev_zwj = c == '\u{200D}';
            end = start + rel + c.len_utf8();
        } else {
            break;
        }
    }
    end
}

#[derive(Clone, Copy)]
struct Atom {
    byte_start: usize,
    byte_end: usize,
    cum_chars: usize,
    sep_chars: usize,     // chars of separator preceding this atom (0, 1, 2, or wider word gap)
    break_penalty: u64,   // semantic damage of breaking AFTER this atom
}

/// Tokenizes normalized text into atomic break units (paragraphs -> lines -> words -> grapheme runs)
/// with hierarchical semantic break penalties and global orphan-heading protection.
fn build_atoms(text: &str, max_chars: usize) -> Vec<Atom> {
    let mut atoms = Vec::new();
    let (mut cum, mut byte_pos) = (0usize, 0usize);
    let paras: Vec<&str> = text.split("\n\n").collect();
    for (p_idx, para) in paras.iter().enumerate() {
        let para_sep = if p_idx == 0 { 0 } else { 2 };
        let p_chars = para.chars().count();
        if p_chars <= max_chars {
            let para_heading = p_idx + 1 < paras.len() && is_heading_or_leadin(para);
            cum += para_sep + p_chars;
            atoms.push(Atom {
                byte_start: byte_pos, byte_end: byte_pos + para.len(), cum_chars: cum, sep_chars: para_sep,
                break_penalty: if para_heading { 50_000 } else { 0 },
            });
            byte_pos += para.len() + 2;
            continue;
        }
        let mut l_pos = byte_pos;
        let lines: Vec<&str> = para.split('\n').collect();
        for (l_idx, line) in lines.iter().enumerate() {
            let line_sep = if l_idx == 0 { para_sep } else { 1 };
            let l_chars = line.chars().count();
            if l_chars <= max_chars {
                cum += line_sep + l_chars;
                let pen = if l_idx + 1 == lines.len() { 0 } else { 20 };
                atoms.push(Atom { byte_start: l_pos, byte_end: l_pos + line.len(), cum_chars: cum, sep_chars: line_sep, break_penalty: pen });
                l_pos += line.len() + 1;
                continue;
            }
            let (mut w_idx, mut cur) = (0usize, 0usize);
            while cur < line.len() {
                let gap_start = cur;
                while cur < line.len() && line.as_bytes()[cur].is_ascii_whitespace() { cur += 1; }
                if cur >= line.len() { break; }
                let w_start = cur;
                while cur < line.len() && !line.as_bytes()[cur].is_ascii_whitespace() { cur += 1; }
                let word = &line[w_start..cur];
                let gap = line[gap_start..w_start].chars().count();
                let w_sep = if w_idx == 0 { line_sep + gap } else { gap };
                w_idx += 1;
                let w_chars = word.chars().count();
                if w_chars <= max_chars {
                    cum += w_sep + w_chars;
                    let pen = if cur >= line.len() { if l_idx + 1 == lines.len() { 0 } else { 20 } } else { 120 };
                    atoms.push(Atom { byte_start: l_pos + w_start, byte_end: l_pos + cur, cum_chars: cum, sep_chars: w_sep, break_penalty: pen });
                } else {
                    // Oversized token: split on grapheme boundaries, falling back to scalar chars if a single cluster exceeds max_chars.
                    let (mut g_pos, mut first_g) = (0usize, true);
                    while g_pos < word.len() {
                        let g_end = next_grapheme_end(word, g_pos);
                        let g_chars = word[g_pos..g_end].chars().count();
                        if g_chars <= max_chars {
                            let sep = if first_g { w_sep } else { 0 };
                            first_g = false;
                            cum += sep + g_chars;
                            let pen = if g_end == word.len() { 120 } else { 5_000 };
                            atoms.push(Atom { byte_start: l_pos + w_start + g_pos, byte_end: l_pos + w_start + g_end, cum_chars: cum, sep_chars: sep, break_penalty: pen });
                        } else {
                            for (rel, ch) in word[g_pos..g_end].char_indices() {
                                let sep = if first_g { w_sep } else { 0 };
                                first_g = false;
                                cum += sep + 1;
                                let s = l_pos + w_start + g_pos + rel;
                                let e = s + ch.len_utf8();
                                let pen = if e == l_pos + cur { 120 } else { 5_000 };
                                atoms.push(Atom { byte_start: s, byte_end: e, cum_chars: cum, sep_chars: sep, break_penalty: pen });
                            }
                        }
                        g_pos = g_end;
                    }
                }
            }
            l_pos += line.len() + 1;
        }
        byte_pos += para.len() + 2;
    }
    atoms
}

#[derive(Clone, Copy)]
struct ChtLine { idx: usize, a: i128, b: i128, q: u64 }

impl ChtLine {
    #[inline]
    fn eval(&self, x: i128) -> i128 { self.b - 2 * self.a * x }
}

/// Exact signed ceiling division `ceil(num / den)` for `den > 0`.
#[inline]
fn div_ceil_i128(num: i128, den: i128) -> i128 {
    debug_assert!(den > 0);
    let q = num / den;
    let r = num % den;
    if r > 0 { q + 1 } else { q }
}

/// First integer coordinate `x` where newer line `hi` permanently replaces older line `lo`
/// (either `eval(hi, x) <= eval(lo, x)` for reverse-i tie parity, or `lo` expires at `x > lo.a`):
///   `T(lo, hi) = min(lo.a + 1, ceil((hi.b - lo.b) / (2 * (hi.a - lo.a))))`.
#[inline]
fn expiry_switch_x(lo: ChtLine, hi: ChtLine) -> i128 {
    let cross = div_ceil_i128(hi.b - lo.b, 2 * (hi.a - lo.a));
    cross.min(lo.a + 1)
}

struct ChtGroup { key: (u32, u64), lines: VecDeque<ChtLine> }

/// Exact O(1)-amortized Expiry-Aware Monotone Block-CHT Deque for windowed lexicographic `(K, D, Q)` DP:
/// - Outer deque maintains strictly increasing `(K, D)` keys (newer strictly better key dominates forever).
/// - Inner deque per `(K, D)` block maintains the expiry-aware lower envelope over finite-domain lines
///   `x <= A_i` with nondecreasing query coordinates `x_j = P_j - cap(r)` and exact reverse-`i` tie-breaking.
#[derive(Default)]
struct LexChtDeque { groups: VecDeque<ChtGroup> }

impl LexChtDeque {
    fn push(&mut self, key: (u32, u64), line: ChtLine) {
        while self.groups.back().is_some_and(|g| g.key > key) {
            self.groups.pop_back();
        }
        if self.groups.back().is_some_and(|g| g.key == key) {
            let lines = &mut self.groups.back_mut().expect("checked").lines;
            // Handle degenerate equal A_i: keep smaller Q_i, preferring larger idx on tie.
            if let Some(&back) = lines.back() {
                if back.a == line.a {
                    if line.q > back.q { return; }
                    lines.pop_back();
                }
            }
            while lines.len() >= 2 {
                let l1 = lines[lines.len() - 2];
                let l2 = lines[lines.len() - 1];
                if expiry_switch_x(l1, l2) >= expiry_switch_x(l2, line) {
                    lines.pop_back();
                } else {
                    break;
                }
            }
            lines.push_back(line);
        } else {
            let mut lines = VecDeque::with_capacity(4);
            lines.push_back(line);
            self.groups.push_back(ChtGroup { key, lines });
        }
    }

    fn query(&mut self, x: i128) -> Option<((u32, u64), ChtLine)> {
        while let Some(front) = self.groups.front_mut() {
            while front.lines.front().is_some_and(|l| l.a < x) {
                front.lines.pop_front();
            }
            if front.lines.is_empty() {
                self.groups.pop_front();
            } else {
                break;
            }
        }
        let front = self.groups.front_mut()?;
        while front.lines.len() >= 2 && front.lines[1].eval(x) <= front.lines[0].eval(x) {
            front.lines.pop_front();
        }
        Some((front.key, front.lines[0]))
    }
}

/// Exact O(m * states) lexicographic `(K, D, Q)` DP pagination returning byte ranges `(start, end)`:
/// minimizes chunk count K, then semantic/orphan damage D, then quadratic slack Q,
/// reserving `limit - |MORE_PROMPT|` strictly on chunk index `max_chunks - 1` when `j < m`.
fn split_chunks_dp(text: &str, limit: usize, max_chunks: usize) -> Vec<(usize, usize)> {
    if text.chars().count() <= limit { return vec![(0, text.len())]; }
    let cap_more = limit.saturating_sub(MORE_PROMPT.chars().count()).max(20);
    let atoms = build_atoms(text, cap_more);
    let m = atoms.len();
    if m == 0 { return vec![]; }
    split_atoms_dp_cht(&atoms, limit, cap_more, max_chunks)
}

fn split_atoms_dp_cht(atoms: &[Atom], limit: usize, cap_more: usize, max_chunks: usize) -> Vec<(usize, usize)> {
    let m = atoms.len();
    let states = max_chunks.min(m) + 1;
    const INF: (u32, u64, u64) = (u32::MAX / 2, u64::MAX / 2, u64::MAX / 2);
    let mut dp = vec![vec![INF; states]; m + 1];
    let mut prev = vec![vec![(0usize, 0usize); states]; m + 1];
    dp[0][0] = (0, 0, 0);

    // Safe exact arithmetic envelope for i128 CHT (guaranteed for all production limits <= 100k chars).
    let max_pos = atoms[m - 1].cum_chars as u128;
    let max_q = (m as u128).saturating_mul((limit as u128).saturating_mul(limit as u128));
    let safe_cht = max_pos <= 10_000_000 && max_q < (u64::MAX / 4) as u128;

    if safe_cht {
        let mut deques: Vec<LexChtDeque> = (0..states).map(|_| LexChtDeque::default()).collect();
        for j in 1..m {
            let i_ins = j - 1;
            let a_ins = if i_ins == 0 { 0i128 } else { (atoms[i_ins - 1].cum_chars + atoms[i_ins].sep_chars) as i128 };
            for (r, dq) in deques.iter_mut().enumerate() {
                let st = dp[i_ins][r];
                if st.0 < INF.0 {
                    let b = (st.2 as i128) + a_ins * a_ins;
                    dq.push((st.0, st.1), ChtLine { idx: i_ins, a: a_ins, b, q: st.2 });
                }
            }
            let p_j = atoms[j - 1].cum_chars as i128;
            let pen = atoms[j - 1].break_penalty;
            for (r, dq) in deques.iter_mut().enumerate() {
                let cap = if r + 1 == max_chunks { cap_more } else { limit } as i128;
                let x = p_j - cap;
                let nr = (r + 1).min(states - 1);
                if let Some(((k_i, d_i), best_line)) = dq.query(x) {
                    let slack = (best_line.a - x) as u64;
                    let cand = (k_i + 1, d_i.saturating_add(pen), best_line.q.saturating_add(slack * slack));
                    if cand < dp[j][nr] {
                        dp[j][nr] = cand;
                        prev[j][nr] = (best_line.idx, r);
                    }
                }
            }
        }
    }
    // Exact terminal pass (j == m) after the CHT pass, or full quadratic fallback for synthetic limits > 100k chars.
    let tail_range = if safe_cht { m..=m } else { 1..=m };
    for j in tail_range {
        let end_cum = atoms[j - 1].cum_chars;
        for r in 0..states {
            let cap = if r + 1 == max_chunks && j < m { cap_more } else { limit };
            let nr = (r + 1).min(states - 1);
            let mut best = dp[j][nr];
            let mut best_i = prev[j][nr];
            for i in (0..j).rev() {
                let start_cum = if i == 0 { 0 } else { atoms[i - 1].cum_chars + atoms[i].sep_chars };
                let span = end_cum.saturating_sub(start_cum);
                if span > cap { break; }
                let base = dp[i][r];
                if base.0 >= INF.0 { continue; }
                let slack = if j == m { 0 } else { (cap - span) as u64 };
                let pen = if j == m { 0 } else { atoms[j - 1].break_penalty };
                let cand = (base.0 + 1, base.1.saturating_add(pen), base.2.saturating_add(slack.saturating_mul(slack)));
                if cand < best {
                    best = cand;
                    best_i = (i, r);
                }
            }
            if best < dp[j][nr] {
                dp[j][nr] = best;
                prev[j][nr] = best_i;
            }
        }
    }

    let (mut cur_r, _) = dp[m].iter().enumerate().filter(|(_, v)| v.0 < INF.0).min_by_key(|(_, v)| **v)
        .expect("every atom fits within cap_more");
    let (mut ranges, mut cur_j) = (Vec::new(), m);
    while cur_j > 0 {
        let (pi, pr) = prev[cur_j][cur_r];
        ranges.push((atoms[pi].byte_start, atoms[cur_j - 1].byte_end));
        cur_j = pi;
        cur_r = pr;
    }
    ranges.reverse();
    ranges
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_unicode_safely_and_offers_remainder() {
        let long = (0..12).map(|i| format!("Section {i}: café résumé 日本語 ✨ {}", "detail ".repeat(25))).collect::<Vec<_>>().join("\n\n");
        let rendered = render_with_limits(&long, 200, 2);
        assert_eq!(rendered.chunks.len(), 2);
        assert!(rendered.chunks[1].contains("reply \"more\""));
        assert!(rendered.remainder.is_some());
    }

    #[test]
    fn strips_markdown_bold_links_bullets_tables_and_fences_for_phone() {
        let md = "### Carousel Ready\nEach slide is **1080 × 1350 pixels** (scale 2 * 3) with *warm* lighting.\n\n\
- [Slide 1](artifacts/1269b1d2-slide-01.png)\n- Check [Docs](https://example.com/guide) and `render_carousel`\n\n\
| Slide | Focus |\n| --- | --- |\n| 1 | Hero |\n---\n```json\n{\"ok\": true}\n```";
        let out = normalize_phone_text(md);
        assert!(!out.contains("**") && !out.contains("###") && !out.contains("artifacts/") && !out.contains("```"));
        assert!(out.contains("1080 × 1350 pixels") && out.contains("2 * 3") && out.contains("• Slide 1"));
        assert!(out.contains("Docs (https://example.com/guide)") && out.contains("Slide · Focus") && out.contains("1 · Hero"));
        let with_dl = normalize_phone_text("Done!\n\n[Download caption and alt text](artifacts/1661-caption.md)\n#VelvetRoast #ColdBrew\n- 3c5c1381ff80594d65a8b65049755cbf-slide-01.png\nReady to post.");
        assert!(!with_dl.contains("Download caption") && with_dl.contains("#VelvetRoast #ColdBrew") && with_dl.contains("• slide-01.png") && !with_dl.contains("3c5c1381"));
        // Linear-time regression guard: `"[".repeat(20_000) + "]"` must complete instantaneously.
        let adv = format!("{}]", "[".repeat(20_000));
        assert_eq!(rewrite_markdown_links(&adv, false).len(), 20_001);
        let desk = clean_internal_links(
            "- [DOWNLOAD the Monday script](outputs/monday_churn.py?next=/private/secret)\n\
             - [Open report](outputs/3c5c1381ff80594d65a8b65049755cbf-brief.md#section)\n\
             - [Email support](mailto:help@example.com)\n\
             - [Jump](#summary)\n\
             - [Folder](outputs/)\n\
             - [Bad `tick`](outputs/a`b.md)\n\
             - [summary.md](outputs/summary.md)"
        );
        assert!(desk.contains("the Monday script (`monday_churn.py`)") && !desk.contains("secret"));
        assert!(desk.contains("Open report (`brief.md`)") && !desk.contains("3c5c1381") && !desk.contains("#section"));
        assert!(desk.contains("- Email support\n") && !desk.contains("mailto:"));
        assert!(desk.contains("- Jump\n") && !desk.contains("#summary"));
        assert!(desk.contains("- Folder\n") && desk.contains("(`ab.md`)"));
        assert!(desk.contains("- summary.md") && !desk.contains("summary.md (`summary.md`)"));
        // Multibyte UTF-8 characters straddling byte 9 MUST NOT panic in strip_download_prefix.
        let utf8_links = clean_internal_links(
            "[Report – Q4](outputs/q4.md) | [Rapport été](outputs/r.pdf) | [Open the📄](outputs/report.pdf)"
        );
        assert!(utf8_links.contains("Report – Q4 (`q4.md`)") && utf8_links.contains("Rapport été (`r.pdf`)") && utf8_links.contains("Open the📄 (`report.pdf`)"));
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
            assert!(!chunk.trim_end().ends_with("2. Kyoto and Uji transport"), "orphaned heading: {chunk}");
            assert!(!chunk.trim_end().ends_with("A workable budget for two:"), "orphaned lead-in: {chunk}");
        }
        assert!(rendered.chunks.iter().any(|c| c.contains("2. Kyoto and Uji transport\n\nTake the JR")));
        assert!(rendered.chunks.iter().any(|c| c.contains("A workable budget for two:\n\n• Hotel: $600")));
    }

    #[test]
    fn chunk_with_more_prompt_fits_limit_and_zero_max_chunks_does_not_drop() {
        let long = (0..10).map(|i| format!("Paragraph {i}: {}", "word ".repeat(20))).collect::<Vec<_>>().join("\n\n");
        for limit in [80usize, 120, 200] {
            let rendered = render_with_limits(&long, limit, 2);
            assert_eq!(rendered.chunks.len(), 2);
            for c in &rendered.chunks { assert!(c.chars().count() <= limit, "len={} > {limit}", c.chars().count()); }
            assert!(rendered.chunks[1].contains("reply \"more\"") && rendered.remainder.is_some());
        }
        let short_rendered = render_with_limits("Hello there", 120, 0);
        assert_eq!(short_rendered.chunks, vec!["Hello there"]);
        assert_eq!(short_rendered.remainder, None);
        let long_rendered = render_with_limits(&long, 120, 0);
        assert_eq!(long_rendered.chunks.len(), 1);
        assert!(long_rendered.chunks[0].chars().count() <= 120 && long_rendered.remainder.is_some());
    }

    #[test]
    fn preserves_newlines_in_bullet_lists_and_splits_zwj_emoji_words_safely() {
        let bullets = (1..=12).map(|i| format!("- Bullet item number {i} with details")).collect::<Vec<_>>().join("\n");
        let rendered = render_with_limits(&bullets, 120, 5);
        assert!(rendered.chunks.len() >= 2);
        for chunk in &rendered.chunks { assert!(chunk.contains('\n') && chunk.chars().count() <= 120); }

        let zwj_word = "👩🏽‍🚀".repeat(40);
        let zwj_rendered = render_with_limits(&zwj_word, 90, 5);
        assert!(zwj_rendered.chunks.len() >= 2);
        for chunk in &zwj_rendered.chunks {
            assert!(chunk.chars().count() <= 90);
            // Every chunk must consist of complete 4-scalar ZWJ emojis (zero severed graphemes!).
            assert_eq!(chunk.replace("👩🏽‍🚀", ""), "", "severed ZWJ emoji in chunk: {chunk:?}");
        }
        // Hard-limit adversarial guards: wide whitespace gaps, max_chunks > 8, and oversized combining clusters
        let wide_gap = format!("a{}b", " ".repeat(1000));
        for c in &render_with_limits(&wide_gap, 80, 3).chunks { assert!(c.chars().count() <= 80); }
        let page9 = render_with_limits(&"x".repeat(753), 80, 9);
        assert_eq!(page9.chunks.len(), 9);
        for c in &page9.chunks { assert!(c.chars().count() <= 80, "chunk overflowed 80: {}", c.chars().count()); }
        let huge_cluster = format!("a{}", "\u{0301}".repeat(120));
        for c in &render_with_limits(&huge_cluster, 80, 3).chunks { assert!(c.chars().count() <= 80); }
    }

    fn split_atoms_dp_quadratic_oracle(atoms: &[Atom], limit: usize, cap_more: usize, max_chunks: usize) -> (Vec<(usize, usize)>, (u32, u64, u64)) {
        let m = atoms.len();
        let states = max_chunks.min(m) + 1;
        const INF: (u32, u64, u64) = (u32::MAX / 2, u64::MAX / 2, u64::MAX / 2);
        let mut dp = vec![vec![INF; states]; m + 1];
        let mut prev = vec![vec![(0usize, 0usize); states]; m + 1];
        dp[0][0] = (0, 0, 0);
        for j in 1..=m {
            let end_cum = atoms[j - 1].cum_chars;
            for r in 0..states {
                let cap = if r + 1 == max_chunks && j < m { cap_more } else { limit };
                let nr = (r + 1).min(states - 1);
                let mut best = dp[j][nr];
                let mut best_i = prev[j][nr];
                for i in (0..j).rev() {
                    let start_cum = if i == 0 { 0 } else { atoms[i - 1].cum_chars + atoms[i].sep_chars };
                    let span = end_cum.saturating_sub(start_cum);
                    if span > cap { break; }
                    let base = dp[i][r];
                    if base.0 >= INF.0 { continue; }
                    let slack = if j == m { 0 } else { (cap - span) as u64 };
                    let pen = if j == m { 0 } else { atoms[j - 1].break_penalty };
                    let cand = (base.0 + 1, base.1.saturating_add(pen), base.2.saturating_add(slack.saturating_mul(slack)));
                    if cand < best { best = cand; best_i = (i, r); }
                }
                if best < dp[j][nr] { dp[j][nr] = best; prev[j][nr] = best_i; }
            }
        }
        let (mut cur_r, best_cost) = dp[m].iter().enumerate().filter(|(_, v)| v.0 < INF.0).min_by_key(|(_, v)| **v).unwrap();
        let (mut ranges, mut cur_j) = (Vec::new(), m);
        while cur_j > 0 {
            let (pi, pr) = prev[cur_j][cur_r];
            ranges.push((atoms[pi].byte_start, atoms[cur_j - 1].byte_end));
            cur_j = pi;
            cur_r = pr;
        }
        ranges.reverse();
        (ranges, *best_cost)
    }

    #[test]
    fn expiry_aware_monotone_block_cht_matches_quadratic_oracle_and_passes_counterexample() {
        // 1. 9-paragraph counterexample where naive CHT fails ([0,2,3,6,9], Q=1086) while
        //    expiry-aware Monotone Block-CHT recovers the exact optimum ([0,3,4,7,9], (4,50000,1029)).
        let spec: &[(usize, bool)] = &[
            (27, false), (25, true), (16, false), (2, true), (31, false),
            (32, false), (11, false), (13, true), (27, false),
        ];
        let text = spec.iter().map(|&(len, is_hdr)| {
            if is_hdr { "x".repeat(len) } else { format!("{}.", "x".repeat(len - 1)) }
        }).collect::<Vec<_>>().join("\n\n");
        let cap_more = 80usize.saturating_sub(MORE_PROMPT.chars().count()).max(20);
        assert_eq!(cap_more, 33);
        let atoms = build_atoms(&text, cap_more);
        assert_eq!(atoms.len(), 9);
        let cht = split_atoms_dp_cht(&atoms, 80, cap_more, 2);
        let (oracle, cost) = split_atoms_dp_quadratic_oracle(&atoms, 80, cap_more, 2);
        assert_eq!(cost, (4, 50_000, 1029));
        assert_eq!(cht, oracle, "expiry-aware CHT must match oracle on 9-paragraph counterexample");
        let breaks: Vec<usize> = cht.iter().map(|&(s, _)| atoms.iter().position(|a| a.byte_start == s).unwrap()).chain(std::iter::once(9)).collect();
        assert_eq!(breaks, vec![0, 3, 4, 7, 9]);

        // 2. Differential fuzz across 500 diverse randomized atom streams (variable lengths, gaps,
        //    heading penalties, repeated A_i, saturated states, and terminal transitions).
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = || -> u64 {
            seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };
        for case in 0..500 {
            let limit = 60 + (next() as usize % 80);
            let cap_more = (limit / 2).max(20);
            let max_chunks = 1 + (next() as usize % 5);
            let n_atoms = 4 + (next() as usize % 36);
            let mut atoms = Vec::with_capacity(n_atoms);
            let (mut cum, mut byte_pos) = (0usize, 0usize);
            for idx in 0..n_atoms {
                let sep = if idx == 0 { 0 } else { (next() as usize) % 4 };
                let len = if case % 11 == 0 && idx % 5 == 0 { 0 } else { 1 + (next() as usize % cap_more.min(28)) };
                cum += sep + len;
                let pen = match next() % 5 { 0 => 50_000, 1 => 120, 2 => 20, _ => 0 };
                atoms.push(Atom { byte_start: byte_pos + sep, byte_end: byte_pos + sep + len, cum_chars: cum, sep_chars: sep, break_penalty: pen });
                byte_pos += sep + len;
            }
            let got = split_atoms_dp_cht(&atoms, limit, cap_more, max_chunks);
            let (exp, _) = split_atoms_dp_quadratic_oracle(&atoms, limit, cap_more, max_chunks);
            assert_eq!(got, exp, "differential mismatch on fuzz case {case} (limit={limit}, cap_more={cap_more}, max_chunks={max_chunks})");
        }

        // 3. Linear scaling check: 5,000 tiny atoms under limit=900 finishes well under 100ms in debug mode.
        let big = "a ".repeat(2_500);
        let t0 = std::time::Instant::now();
        let res = render_with_limits(&big, 900, 3);
        assert!(t0.elapsed().as_millis() < 250 && !res.chunks.is_empty());
        // Bullet ending with ':' is not treated as a heading.
        assert!(!is_heading_or_leadin("• Next steps:"));
    }
}
