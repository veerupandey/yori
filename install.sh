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
    ;;
  *)
    err "unsupported OS: $OS (Yori supports macOS and Linux)"
    ;;
esac

mkdir -p "$INSTALL_DIR"
TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT

if [ "$VERSION" = "latest" ]; then
  BASE_URL="https://github.com/$YORI_REPO/releases/latest/download"
else
  BASE_URL="https://github.com/$YORI_REPO/releases/download/$VERSION"
fi

ARCHIVE="yori-${TARGET}.tar.gz"
say "==> Installing Yori ($TARGET) from $YORI_REPO..."

if curl -fsSL "$BASE_URL/$ARCHIVE" -o "$TMPDIR/$ARCHIVE"; then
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
  PREV_YORI=""
  if [ -x "$INSTALL_DIR/yori" ]; then
    PREV_YORI="$TMPDIR/yori.prev"
    cp "$INSTALL_DIR/yori" "$PREV_YORI"
  fi
  install -m 0755 "$TMPDIR/yori" "$INSTALL_DIR/yori"
  if ! "$INSTALL_DIR/yori" --version >/dev/null 2>&1; then
    if [ -n "$PREV_YORI" ]; then
      install -m 0755 "$PREV_YORI" "$INSTALL_DIR/yori"
      err "new yori binary failed smoke verification; rolled back to previous binary"
    fi
    err "new yori binary failed smoke verification"
  fi
  say "    Installed and verified yori -> $INSTALL_DIR/yori"
elif command -v git >/dev/null 2>&1 && command -v cargo >/dev/null 2>&1 && command -v npm >/dev/null 2>&1; then
  say "    No prebuilt release tarball found for $TARGET yet; building from source..."
  git clone --depth 1 "https://github.com/$YORI_REPO.git" "$TMPDIR/yori-src"
  npm --prefix "$TMPDIR/yori-src/web" ci --no-audit --no-fund
  npm --prefix "$TMPDIR/yori-src/web" run build
  cargo build --manifest-path "$TMPDIR/yori-src/Cargo.toml" --release --locked
  install -m 0755 "$TMPDIR/yori-src/target/release/yori" "$INSTALL_DIR/yori"
  say "    Built and installed yori -> $INSTALL_DIR/yori"
else
  err "Could not download $BASE_URL/$ARCHIVE, and git/cargo/npm are unavailable for source fallback. See https://github.com/$YORI_REPO"
fi

# Optional: check for kageha-loop and install/upgrade the relocatable bundle from veerupandey/kageha releases
KAGEHA_HOME="${YORI_DATA_DIR:-$HOME/.yori}/kageha"
if [ "${YORI_UPGRADE_KAGEHA:-0}" != "1" ] && { command -v kageha-loop >/dev/null 2>&1 || [ -x "$INSTALL_DIR/kageha-loop" ] || [ -x "$KAGEHA_HOME/bin/kageha-loop" ]; }; then
  say "==> Found existing kageha-loop binary."
else
  KAGEHA_ARCHIVE=""
  case "$OS:$ARCH" in
    Darwin:arm64|Darwin:aarch64) KAGEHA_ARCHIVE="kageha-macos-arm64.tar.gz" ;;
    Linux:x86_64|Linux:amd64)    KAGEHA_ARCHIVE="kageha-linux-x64.tar.gz" ;;
  esac
  if [ -n "$KAGEHA_ARCHIVE" ]; then
    KAGEHA_URL="https://github.com/$KAGEHA_REPO/releases/latest/download/$KAGEHA_ARCHIVE"
    say "==> Checking for prebuilt Kageha bundle ($KAGEHA_REPO / $KAGEHA_ARCHIVE)..."
    if curl -fsSL "$KAGEHA_URL" -o "$TMPDIR/$KAGEHA_ARCHIVE" 2>/dev/null; then
      if [ "${YORI_SKIP_CHECKSUM:-0}" != "1" ]; then
        curl -fsSL "${KAGEHA_URL}.sha256" -o "$TMPDIR/${KAGEHA_ARCHIVE}.sha256" \
          || err "could not download ${KAGEHA_ARCHIVE}.sha256 (set YORI_SKIP_CHECKSUM=1 to bypass)"
        EXPECTED_K="$(awk '{print $1}' "$TMPDIR/${KAGEHA_ARCHIVE}.sha256" | head -n 1 || true)"
        [ -n "$EXPECTED_K" ] || err "empty checksum file for $KAGEHA_ARCHIVE"
        if command -v shasum >/dev/null 2>&1; then
          ACTUAL_K="$(shasum -a 256 "$TMPDIR/$KAGEHA_ARCHIVE" | awk '{print $1}')"
        elif command -v sha256sum >/dev/null 2>&1; then
          ACTUAL_K="$(sha256sum "$TMPDIR/$KAGEHA_ARCHIVE" | awk '{print $1}')"
        else
          err "neither shasum nor sha256sum is available to verify $KAGEHA_ARCHIVE (set YORI_SKIP_CHECKSUM=1 to bypass)"
        fi
        [ "$ACTUAL_K" = "$EXPECTED_K" ] || err "checksum mismatch for $KAGEHA_ARCHIVE"
        say "    Verified Kageha SHA-256 checksum."
      fi
      mkdir -p "$TMPDIR/kageha-extract"
      tar -xzf "$TMPDIR/$KAGEHA_ARCHIVE" -C "$TMPDIR/kageha-extract"
      EXTRACTED_ROOT="$(find "$TMPDIR/kageha-extract" -mindepth 1 -maxdepth 1 -type d | head -n 1 || true)"
      if [ -n "$EXTRACTED_ROOT" ] && [ -x "$EXTRACTED_ROOT/bin/kageha-loop" ]; then
        mkdir -p "$(dirname "$KAGEHA_HOME")"
        rm -rf "$KAGEHA_HOME"
        mv "$EXTRACTED_ROOT" "$KAGEHA_HOME"
        ln -sf "$KAGEHA_HOME/bin/kageha-loop" "$INSTALL_DIR/kageha-loop"
        say "    Installed Kageha bundle -> $KAGEHA_HOME"
        say "    Linked kageha-loop -> $INSTALL_DIR/kageha-loop"
      else
        say "    Downloaded Kageha archive did not contain bin/kageha-loop; skipping."
      fi
    else
      say "    No prebuilt Kageha tarball found for $OS/$ARCH yet."
      say "    Install Kageha from https://github.com/$KAGEHA_REPO or point Yori to an existing KAGEHA_URL during \`yori init\`."
    fi
  else
    say "==> No prebuilt Kageha bundle for $OS/$ARCH."
    say "    Install Kageha from https://github.com/$KAGEHA_REPO or point Yori to an existing KAGEHA_URL during \`yori init\`."
  fi
fi

PATH_MISSING=0
case ":${PATH}:" in
  *":$INSTALL_DIR:"*) ;;
  *)
    PATH_MISSING=1
    if [ "${YORI_NO_MODIFY_PATH:-0}" != "1" ]; then
      RC_FILE=""
      case "${SHELL:-}" in
        */zsh)  RC_FILE="$HOME/.zshrc" ;;
        */bash) RC_FILE="$HOME/.bashrc" ;;
        *)
          if [ "$OS" = "Darwin" ]; then RC_FILE="$HOME/.zshrc"; else RC_FILE="$HOME/.profile"; fi
          ;;
      esac
      if [ -n "$RC_FILE" ]; then
        if [ ! -f "$RC_FILE" ] || ! grep -Fq "$INSTALL_DIR" "$RC_FILE" 2>/dev/null; then
          printf '\nexport PATH="%s:$PATH"\n' "$INSTALL_DIR" >> "$RC_FILE"
          say ""
          say "Added $INSTALL_DIR to PATH in $RC_FILE."
        fi
      fi
    fi
    ;;
esac

say ""
say "Yori is ready! Start Personal Desk:"
if [ "$PATH_MISSING" = "1" ]; then
  say "  export PATH=\"$INSTALL_DIR:\$PATH\""
fi
say "  yori serve --open"
say ""
say "Optional CLI wizard: yori init (or configure models & channels in Personal Desk)."
