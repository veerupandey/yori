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
  if curl -fsSL "$BASE_URL/SHA256SUMS.txt" -o "$TMPDIR/SHA256SUMS.txt" 2>/dev/null; then
    EXPECTED="$(grep " $ARCHIVE\$" "$TMPDIR/SHA256SUMS.txt" | awk '{print $1}' || true)"
    if [ -n "$EXPECTED" ]; then
      if command -v shasum >/dev/null 2>&1; then
        ACTUAL="$(shasum -a 256 "$TMPDIR/$ARCHIVE" | awk '{print $1}')"
      elif command -v sha256sum >/dev/null 2>&1; then
        ACTUAL="$(sha256sum "$TMPDIR/$ARCHIVE" | awk '{print $1}')"
      else
        ACTUAL="$EXPECTED"
      fi
      [ "$ACTUAL" = "$EXPECTED" ] || err "checksum mismatch for $ARCHIVE"
      say "    Verified SHA-256 checksum."
    fi
  fi
  tar -xzf "$TMPDIR/$ARCHIVE" -C "$TMPDIR"
  install -m 0755 "$TMPDIR/yori" "$INSTALL_DIR/yori"
  say "    Installed yori -> $INSTALL_DIR/yori"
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

# Optional: check for kageha-loop and install from veerupandey/kageha releases if available
if command -v kageha-loop >/dev/null 2>&1 || [ -x "$INSTALL_DIR/kageha-loop" ]; then
  say "==> Found existing kageha-loop binary."
else
  KAGEHA_ARCHIVE="kageha-loop-${TARGET}.tar.gz"
  KAGEHA_URL="https://github.com/$KAGEHA_REPO/releases/latest/download/$KAGEHA_ARCHIVE"
  say "==> Checking for prebuilt kageha-loop ($KAGEHA_REPO)..."
  if curl -fsSL "$KAGEHA_URL" -o "$TMPDIR/$KAGEHA_ARCHIVE" 2>/dev/null; then
    tar -xzf "$TMPDIR/$KAGEHA_ARCHIVE" -C "$TMPDIR"
    if [ -f "$TMPDIR/kageha-loop" ]; then
      install -m 0755 "$TMPDIR/kageha-loop" "$INSTALL_DIR/kageha-loop"
      say "    Installed kageha-loop -> $INSTALL_DIR/kageha-loop"
    fi
  else
    say "    No prebuilt kageha-loop tarball found for $TARGET yet."
    say "    Install Kageha from https://github.com/$KAGEHA_REPO or point Yori to an existing KAGEHA_URL during \`yori init\`."
  fi
fi

case ":${PATH}:" in
  *":$INSTALL_DIR:"*) ;;
  *)
    say ""
    say "Add $INSTALL_DIR to your PATH (e.g. in ~/.zshrc or ~/.bashrc):"
    say "  export PATH=\"$INSTALL_DIR:\$PATH\""
    ;;
esac

say ""
say "Yori is ready! Run:"
say "  yori init"
say "  yori serve --open"
