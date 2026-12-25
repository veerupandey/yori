#!/usr/bin/env sh
set -eu

# Yori one-command installer (macOS arm64/x86_64 & Linux x86_64/arm64)
# Usage: curl -fsSL https://raw.githubusercontent.com/veerupandey/yori/main/install.sh | sh

YORI_REPO="${YORI_REPO:-veerupandey/yori}"
KAGEHA_REPO="${KAGEHA_REPO:-veerupandey/kageha}"
INSTALL_DIR="${YORI_INSTALL_DIR:-$HOME/.local/bin}"
VERSION="${YORI_VERSION:-latest}"

say() { printf '%s\n' "$*"; }
err() { printf 'error: %s\n' "$*" >&2; exit 1; }

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || err "required command not found: $1"
}

need_cmd curl
need_cmd tar

OS="$(uname -s)"
ARCH="$(uname -m)"

case "$OS" in
  Darwin)
    case "$ARCH" in
      arm64|aarch64) TARGET="aarch64-apple-darwin" ;;
      x86_64)        TARGET="x86_64-apple-darwin" ;;
      *)             err "unsupported macOS architecture: $ARCH" ;;
    esac
    ;;
  Linux)
    case "$ARCH" in
      x86_64|amd64)  TARGET="x86_64-unknown-linux-gnu" ;;
      aarch64|arm64) TARGET="aarch64-unknown-linux-gnu" ;;
      *)             err "unsupported Linux architecture: $ARCH" ;;
    esac
    if command -v ldd >/dev/null 2>&1 && ldd --version 2>&1 | grep -qi musl; then
      if [ "${YORI_ALLOW_MUSL:-0}" != "1" ]; then
        err "musl Linux (e.g. Alpine) detected — prebuilt Yori binaries require glibc. Run Yori via Docker Compose or build from source (set YORI_ALLOW_MUSL=1 to attempt install anyway)."
      fi
      say "Warning: musl Linux detected — continuing because YORI_ALLOW_MUSL=1 is set."
    fi
    ;;
  MINGW*|MSYS*|CYGWIN*)
    err "Windows native shells are not directly supported. Install Yori inside WSL2 (Ubuntu) or run via Docker Compose."
    ;;
  *)
    err "unsupported OS: $OS (Yori supports macOS, Linux, and Windows via WSL2)"
    ;;
esac

mkdir -p "$INSTALL_DIR" || err "cannot create install directory: $INSTALL_DIR"
[ -w "$INSTALL_DIR" ] || err "install directory is not writable: $INSTALL_DIR (set YORI_INSTALL_DIR to a writable directory)"
TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT

stage_and_install() {
  SRC_BIN="$1"
  STAGE="$(mktemp "$INSTALL_DIR/.yori.tmp.XXXXXX")"
  cp "$SRC_BIN" "$STAGE"
  chmod 0755 "$STAGE"
  if ! "$STAGE" --version >/dev/null; then
    rm -f "$STAGE"
    err "new yori binary failed smoke verification on $TARGET (see error above; use Docker Compose or build from source)"
  fi
  mv -f "$STAGE" "$INSTALL_DIR/yori"
}

if [ "$VERSION" = "latest" ]; then
  BASE_URL="https://github.com/$YORI_REPO/releases/latest/download"
else
  BASE_URL="https://github.com/$YORI_REPO/releases/download/$VERSION"
fi

ARCHIVE="yori-${TARGET}.tar.gz"
say "==> Installing Yori ($TARGET) from $YORI_REPO..."

if curl -fsSL "$BASE_URL/$ARCHIVE" -o "$TMPDIR/$ARCHIVE" 2>/dev/null; then
  if [ "${YORI_SKIP_CHECKSUM:-0}" != "1" ]; then
    curl -fsSL "$BASE_URL/SHA256SUMS.txt" -o "$TMPDIR/SHA256SUMS.txt" \
      || err "could not download SHA256SUMS.txt (set YORI_SKIP_CHECKSUM=1 to bypass)"
    EXPECTED="$(grep " $ARCHIVE\$" "$TMPDIR/SHA256SUMS.txt" | awk '{print $1}' || true)"
    [ -n "$EXPECTED" ] || err "no checksum entry for $ARCHIVE in SHA256SUMS.txt"
    if command -v shasum >/dev/null 2>&1; then
      ACTUAL="$(shasum -a 256 "$TMPDIR/$ARCHIVE" | awk '{print $1}')"
    elif command -v sha256sum >/dev/null 2>&1; then
      ACTUAL="$(sha256sum "$TMPDIR/$ARCHIVE" | awk '{print $1}')"
    else
      err "neither shasum nor sha256sum is available to verify $ARCHIVE (set YORI_SKIP_CHECKSUM=1 to bypass)"
    fi
    [ "$ACTUAL" = "$EXPECTED" ] || err "checksum mismatch for $ARCHIVE"
    say "    Verified SHA-256 checksum."
  fi
  tar -xzf "$TMPDIR/$ARCHIVE" -C "$TMPDIR"
  stage_and_install "$TMPDIR/yori"
  say "    Installed and verified yori -> $INSTALL_DIR/yori"
elif command -v git >/dev/null 2>&1 && command -v cargo >/dev/null 2>&1 && command -v npm >/dev/null 2>&1; then
  say "    No prebuilt release tarball found for $TARGET yet; building from source..."
  if [ "$VERSION" != "latest" ]; then
    git clone --depth 1 --branch "$VERSION" "https://github.com/$YORI_REPO.git" "$TMPDIR/yori-src"
  else
    git clone --depth 1 "https://github.com/$YORI_REPO.git" "$TMPDIR/yori-src"
  fi
  npm --prefix "$TMPDIR/yori-src/web" ci --no-audit --no-fund
  npm --prefix "$TMPDIR/yori-src/web" run build
  cargo build --manifest-path "$TMPDIR/yori-src/Cargo.toml" --release --locked
  stage_and_install "$TMPDIR/yori-src/target/release/yori"
  say "    Built and installed yori -> $INSTALL_DIR/yori"
else
  err "Could not download $BASE_URL/$ARCHIVE, and git/cargo/npm are unavailable for source fallback. See https://github.com/$YORI_REPO"
fi

# Optional: check for kageha-loop and install/upgrade the relocatable bundle from veerupandey/kageha releases
# Failures here warn rather than aborting so Yori installation and PATH setup always finish cleanly.
KAGEHA_HOME="${YORI_DATA_DIR:-$HOME/.yori}/kageha"
KAGEHA_ARCHIVE=""
case "$OS:$ARCH" in
  Darwin:arm64|Darwin:aarch64) KAGEHA_ARCHIVE="kageha-macos-arm64.tar.gz" ;;
  Linux:x86_64|Linux:amd64)    KAGEHA_ARCHIVE="kageha-linux-x64.tar.gz" ;;
esac

if { [ "${YORI_UPGRADE_KAGEHA:-0}" != "1" ] || [ -z "$KAGEHA_ARCHIVE" ]; } \
   && { command -v kageha-loop >/dev/null 2>&1 || [ -x "$INSTALL_DIR/kageha-loop" ] || [ -x "$KAGEHA_HOME/bin/kageha-loop" ]; }; then
  say "==> Found existing kageha-loop binary."
elif [ -n "$KAGEHA_ARCHIVE" ]; then
  KAGEHA_VERSION="${KAGEHA_VERSION:-latest}"
  if [ "$KAGEHA_VERSION" = "latest" ]; then
    KAGEHA_URL="https://github.com/$KAGEHA_REPO/releases/latest/download/$KAGEHA_ARCHIVE"
  else
    KAGEHA_URL="https://github.com/$KAGEHA_REPO/releases/download/$KAGEHA_VERSION/$KAGEHA_ARCHIVE"
  fi
  say "==> Checking for prebuilt Kageha bundle ($KAGEHA_REPO @ $KAGEHA_VERSION / $KAGEHA_ARCHIVE)..."
  if curl -fsSL "$KAGEHA_URL" -o "$TMPDIR/$KAGEHA_ARCHIVE" 2>/dev/null; then
    K_OK=1
    if [ "${YORI_SKIP_CHECKSUM:-0}" != "1" ]; then
      if curl -fsSL "${KAGEHA_URL}.sha256" -o "$TMPDIR/${KAGEHA_ARCHIVE}.sha256" 2>/dev/null; then
        EXPECTED_K="$(awk '{print $1}' "$TMPDIR/${KAGEHA_ARCHIVE}.sha256" | head -n 1 || true)"
        if command -v shasum >/dev/null 2>&1; then
          ACTUAL_K="$(shasum -a 256 "$TMPDIR/$KAGEHA_ARCHIVE" | awk '{print $1}')"
        elif command -v sha256sum >/dev/null 2>&1; then
          ACTUAL_K="$(sha256sum "$TMPDIR/$KAGEHA_ARCHIVE" | awk '{print $1}')"
        else
          ACTUAL_K=""
        fi
        if [ -n "$EXPECTED_K" ] && [ "$ACTUAL_K" = "$EXPECTED_K" ]; then
          say "    Verified Kageha SHA-256 checksum."
        else
          say "    Warning: Kageha checksum verification failed; skipping Kageha install (set YORI_SKIP_CHECKSUM=1 to bypass)."
          K_OK=0
        fi
      else
        say "    Warning: could not download ${KAGEHA_ARCHIVE}.sha256; skipping Kageha install."
        K_OK=0
      fi
    fi
    if [ "$K_OK" = "1" ]; then
      mkdir -p "$TMPDIR/kageha-extract"
      if tar -xzf "$TMPDIR/$KAGEHA_ARCHIVE" -C "$TMPDIR/kageha-extract" 2>/dev/null; then
        EXTRACTED_ROOT="$(find "$TMPDIR/kageha-extract" -mindepth 1 -maxdepth 1 -type d | head -n 1 || true)"
        if [ -n "$EXTRACTED_ROOT" ] && [ -x "$EXTRACTED_ROOT/bin/kageha-loop" ]; then
          KAGEHA_PARENT="$(dirname "$KAGEHA_HOME")"
          mkdir -p "$KAGEHA_PARENT"
          STAGE_K="$KAGEHA_PARENT/.kageha.new.$$"
          rm -rf "$STAGE_K"
          if mv "$EXTRACTED_ROOT" "$STAGE_K"; then
            if [ -d "$KAGEHA_HOME" ]; then
              rm -rf "${KAGEHA_HOME}.prev"
              mv "$KAGEHA_HOME" "${KAGEHA_HOME}.prev"
            fi
            if mv "$STAGE_K" "$KAGEHA_HOME"; then
              rm -rf "${KAGEHA_HOME}.prev"
              ln -sf "$KAGEHA_HOME/bin/kageha-loop" "$INSTALL_DIR/kageha-loop"
              say "    Installed Kageha bundle -> $KAGEHA_HOME"
              say "    Linked kageha-loop -> $INSTALL_DIR/kageha-loop"
            else
              if [ -d "${KAGEHA_HOME}.prev" ]; then mv "${KAGEHA_HOME}.prev" "$KAGEHA_HOME"; fi
              rm -rf "$STAGE_K"
              say "    Warning: failed to swap Kageha bundle into $KAGEHA_HOME."
            fi
          else
            rm -rf "$STAGE_K"
            say "    Warning: failed to stage Kageha bundle; skipping."
          fi
        else
          say "    Warning: downloaded Kageha archive did not contain bin/kageha-loop; skipping."
        fi
      else
        say "    Warning: failed to extract Kageha archive; skipping."
      fi
    fi
  else
    say "    No prebuilt Kageha tarball found for $OS/$ARCH yet."
    say "    Install Kageha from https://github.com/$KAGEHA_REPO or connect an existing KAGEHA_URL in Personal Desk -> Settings -> Runtime."
  fi
else
  say "==> No prebuilt Kageha bundle for $OS/$ARCH."
  say "    Install Kageha from https://github.com/$KAGEHA_REPO or connect an existing KAGEHA_URL in Personal Desk -> Settings -> Runtime."
fi

rc_has_install_dir() {
  [ -f "$1" ] || return 1
  ACTIVE_LINES="$(grep -v '^[[:space:]]*#' "$1" 2>/dev/null || true)"
  if printf '%s\n' "$ACTIVE_LINES" | grep -Fq "\"$INSTALL_DIR:" || printf '%s\n' "$ACTIVE_LINES" | grep -Fq "\"$INSTALL_DIR\"" || printf '%s\n' "$ACTIVE_LINES" | grep -Fq "'$INSTALL_DIR'"; then
    return 0
  fi
  if [ "$INSTALL_DIR" = "$HOME/.local/bin" ] && { printf '%s\n' "$ACTIVE_LINES" | grep -Fq '$HOME/.local/bin' || printf '%s\n' "$ACTIVE_LINES" | grep -Fq '"$HOME/.local/bin"'; }; then
    return 0
  fi
  return 1
}

append_posix_path() {
  TARGET_RC="$1"
  if [ -n "$TARGET_RC" ] && ! rc_has_install_dir "$TARGET_RC"; then
    printf '\nexport PATH="%s:$PATH"\n' "$INSTALL_DIR" >> "$TARGET_RC"
    say ""
    say "Added $INSTALL_DIR to PATH in $TARGET_RC."
  fi
}

PATH_MISSING=0
RC_FILE=""
IS_FISH=0
case ":${PATH}:" in
  *":$INSTALL_DIR:"*) ;;
  *) PATH_MISSING=1 ;;
esac

if [ "$PATH_MISSING" = "1" ] && [ "${YORI_NO_MODIFY_PATH:-0}" != "1" ]; then
  case "${SHELL:-}" in
    */fish)
      IS_FISH=1
      RC_FILE="$HOME/.config/fish/config.fish"
      mkdir -p "$(dirname "$RC_FILE")"
      if ! rc_has_install_dir "$RC_FILE"; then
        printf '\nfish_add_path "%s"\n' "$INSTALL_DIR" >> "$RC_FILE"
        say ""
        say "Added $INSTALL_DIR to PATH in $RC_FILE."
      fi
      ;;
    */zsh)
      RC_FILE="$HOME/.zshrc"
      append_posix_path "$RC_FILE"
      ;;
    */bash)
      if [ "$OS" = "Darwin" ]; then
        if [ -r "$HOME/.bash_profile" ]; then RC_FILE="$HOME/.bash_profile"; elif [ -r "$HOME/.bash_login" ]; then RC_FILE="$HOME/.bash_login"; else RC_FILE="$HOME/.profile"; fi
        append_posix_path "$RC_FILE"
      else
        RC_FILE="$HOME/.bashrc"
        append_posix_path "$RC_FILE"
        if [ -r "$HOME/.bash_profile" ]; then LOGIN_RC="$HOME/.bash_profile"; elif [ -r "$HOME/.bash_login" ]; then LOGIN_RC="$HOME/.bash_login"; else LOGIN_RC="$HOME/.profile"; fi
        append_posix_path "$LOGIN_RC"
      fi
      ;;
    *)
      if [ "$OS" = "Darwin" ]; then RC_FILE="$HOME/.zshrc"; else RC_FILE="$HOME/.profile"; fi
      append_posix_path "$RC_FILE"
      ;;
  esac
fi

say ""
say "Yori is ready! Start Personal Desk:"
if [ "$PATH_MISSING" = "1" ]; then
  if [ "$IS_FISH" = "1" ] || case "${SHELL:-}" in */fish) true;; *) false;; esac; then
    say "  fish_add_path \"$INSTALL_DIR\""
  else
    say "  export PATH=\"$INSTALL_DIR:\$PATH\""
  fi
fi
say "  yori serve --open"
say ""
say "Diagnose anytime: yori doctor  |  Optional CLI wizard: yori init"
