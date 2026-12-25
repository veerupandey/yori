use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=compatibility-manifest.json");
    println!("cargo:rerun-if-changed=.git/HEAD");
    println!("cargo:rerun-if-changed=.git/refs/heads");
    println!("cargo:rerun-if-changed=web/dist");

    let git_sha = Command::new("git")
        .args(["rev-parse", "--short=12", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "dev".to_string());
    println!("cargo:rustc-env=YORI_GIT_SHA={git_sha}");

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let dist_dir = Path::new("web/dist");
    let mut entries = Vec::new();
    if dist_dir.is_dir() {
        collect_files(dist_dir, dist_dir, &mut entries);
        entries.sort();
    }
    if !entries.iter().any(|p| p == "index.html") {
        println!(
            "cargo:warning=web/dist/index.html is missing — Personal Desk (/desk/) will return 404 until you run: npm --prefix web ci && npm --prefix web run build"
        );
    }

    let mut code = String::from("pub fn embedded_asset(path: &str) -> Option<(&'static str, &'static [u8])> {\n    match path {\n");
    for rel in &entries {
        let abs = fs::canonicalize(dist_dir.join(rel)).expect("canonicalize web asset");
        let mime = guess_mime(rel);
        println!("cargo:rerun-if-changed={}", dist_dir.join(rel).display());
        code.push_str(&format!(
            "        {:?} => Some(({:?}, include_bytes!({:?}))),\n",
            rel,
            mime,
            abs.to_string_lossy()
        ));
    }
    code.push_str("        _ => None,\n    }\n}\n");
    fs::write(out_dir.join("web_assets.rs"), code).expect("write web_assets.rs");

    generate_manifest_constants(&out_dir);
}

fn generate_manifest_constants(out_dir: &Path) {
    let raw = fs::read_to_string("compatibility-manifest.json")
        .expect("read compatibility-manifest.json");
    let required = extract_json_string_array(&raw, "required_for_safe_recovery");
    let optional = extract_json_string_map(&raw, "optional_with_guidance");
    let sse = extract_json_string_array(&raw, "sse_event_allowlist");
    let proxy_exact = extract_json_string_array(&raw, "kageha_proxy_exact");
    let proxy_prefixes = extract_json_string_array(&raw, "kageha_proxy_prefixes");

    let mut out = String::new();
    write_str_slice(&mut out, "", "MANIFEST_REQUIRED_CAPABILITIES", &required);
    let opt_keys: Vec<String> = optional.iter().map(|(k, _)| k.clone()).collect();
    write_str_slice(&mut out, "#[cfg(test)]\n", "MANIFEST_OPTIONAL_CAPABILITY_NAMES", &opt_keys);
    out.push_str("pub const MANIFEST_OPTIONAL_CAPABILITIES: &[(&str, &str)] = &[\n");
    for (k, v) in &optional {
        out.push_str(&format!("    ({:?}, {:?}),\n", k, v));
    }
    out.push_str("];\n");
    write_str_slice(&mut out, "", "MANIFEST_SSE_EVENT_ALLOWLIST", &sse);
    write_str_slice(&mut out, "", "MANIFEST_KAGEHA_PROXY_EXACT", &proxy_exact);
    write_str_slice(&mut out, "", "MANIFEST_KAGEHA_PROXY_PREFIXES", &proxy_prefixes);
    fs::write(out_dir.join("manifest_constants.rs"), out).expect("write manifest_constants.rs");
}

fn write_str_slice(out: &mut String, attr: &str, name: &str, items: &[String]) {
    out.push_str(&format!("{attr}pub const {name}: &[&str] = &[\n"));
    for item in items {
        out.push_str(&format!("    {:?},\n", item));
    }
    out.push_str("];\n");
}

fn find_json_value_start(raw: &str, key: &str) -> usize {
    let needle = format!("\"{key}\"");
    let idx = raw.find(&needle).unwrap_or_else(|| panic!("missing key {key} in compatibility-manifest.json"));
    let rest = &raw[idx + needle.len()..];
    let colon = rest.find(':').unwrap_or_else(|| panic!("missing ':' after {key}"));
    idx + needle.len() + colon + 1
}

fn parse_json_string(bytes: &[u8], mut i: usize) -> Option<(String, usize)> {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() { i += 1; }
    if bytes.get(i) != Some(&b'"') { return None; }
    i += 1;
    let mut s = String::new();
    while i < bytes.len() {
        match bytes[i] {
            b'"' => return Some((s, i + 1)),
            b'\\' => {
                i += 1;
                match *bytes.get(i)? {
                    b'"' => s.push('"'),
                    b'\\' => s.push('\\'),
                    b'/' => s.push('/'),
                    b'n' => s.push('\n'),
                    b'r' => s.push('\r'),
                    b't' => s.push('\t'),
                    b'u' => {
                        let hex = std::str::from_utf8(bytes.get(i + 1..i + 5)?).ok()?;
                        let code = u32::from_str_radix(hex, 16).ok()?;
                        s.push(char::from_u32(code)?);
                        i += 4;
                    }
                    other => s.push(other as char),
                }
                i += 1;
            }
            c => {
                s.push(c as char);
                i += 1;
            }
        }
    }
    None
}

fn extract_json_string_array(raw: &str, key: &str) -> Vec<String> {
    let bytes = raw.as_bytes();
    let mut i = find_json_value_start(raw, key);
    while i < bytes.len() && bytes[i] != b'[' { i += 1; }
    assert!(i < bytes.len(), "missing '[' for {key}");
    i += 1;
    let mut out = Vec::new();
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b',') { i += 1; }
        if bytes.get(i) == Some(&b']') { break; }
        let (val, next) = parse_json_string(bytes, i).unwrap_or_else(|| panic!("invalid string in {key}"));
        out.push(val);
        i = next;
    }
    out
}

fn extract_json_string_map(raw: &str, key: &str) -> Vec<(String, String)> {
    let bytes = raw.as_bytes();
    let mut i = find_json_value_start(raw, key);
    while i < bytes.len() && bytes[i] != b'{' { i += 1; }
    assert!(i < bytes.len(), "missing '{{' for {key}");
    i += 1;
    let mut out = Vec::new();
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b',') { i += 1; }
        if bytes.get(i) == Some(&b'}') { break; }
        let (k, next_k) = parse_json_string(bytes, i).unwrap_or_else(|| panic!("invalid key in {key}"));
        i = next_k;
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b':') { i += 1; }
        let (v, next_v) = parse_json_string(bytes, i).unwrap_or_else(|| panic!("invalid value for {k} in {key}"));
        out.push((k, v));
        i = next_v;
    }
    out
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<String>) {
    let Ok(read) = fs::read_dir(dir) else {
        return;
    };
    for entry in read.flatten() {
        let path = entry.path();
        if path.is_dir() {
            println!("cargo:rerun-if-changed={}", path.display());
            collect_files(root, &path, out);
        } else if path.is_file() {
            if let Ok(rel) = path.strip_prefix(root) {
                let key = rel.to_string_lossy().replace('\\', "/");
                out.push(key);
            }
        }
    }
}

fn guess_mime(path: &str) -> &'static str {
    match path.rsplit('.').next().unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "webmanifest" => "application/manifest+json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    }
}
