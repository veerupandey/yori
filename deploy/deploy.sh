#!/usr/bin/env bash
set -euo pipefail

# Safe SHA-pinned deploy script for Yori.
# Builds the embedded Owner Desk PWA + release binary, installs it, restarts systemd,
# and verifies /health reports the exact built git SHA.

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
EXPECTED_SHA="$(git -C "$ROOT" rev-parse --short=12 HEAD)"
HEALTH_URL="${YORI_HEALTH_URL:-http://127.0.0.1:4141/health}"
INSTALL_BIN="${YORI_INSTALL_BIN:-/opt/yori/bin/yori}"
SERVICE_NAME="${YORI_SERVICE_NAME:-yori}"

echo "==> Building Owner Desk PWA..."
npm --prefix "$ROOT/web" ci --no-audit --no-fund
npm --prefix "$ROOT/web" run build

echo "==> Building release yori binary (SHA: $EXPECTED_SHA)..."
cargo build --manifest-path "$ROOT/Cargo.toml" --release --locked

echo "==> Installing binary to $INSTALL_BIN..."
install -m 0755 "$ROOT/target/release/yori" "$INSTALL_BIN"

if command -v systemctl >/dev/null 2>&1; then
  echo "==> Restarting $SERVICE_NAME..."
  sudo systemctl restart "$SERVICE_NAME"
fi

echo "==> Verifying $HEALTH_URL matches SHA $EXPECTED_SHA..."
for i in $(seq 1 20); do
  BODY="$(curl -fsS "$HEALTH_URL" 2>/dev/null || true)"
  if echo "$BODY" | grep -q "\"git_sha\":\"$EXPECTED_SHA\""; then
    echo "OK: Yori live at $EXPECTED_SHA"
    exit 0
  fi
  sleep 1
done

echo "ERROR: /health did not report git_sha=$EXPECTED_SHA"
exit 1
