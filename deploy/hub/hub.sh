#!/usr/bin/env bash
set -euo pipefail
umask 077

DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="$DIR/.env"
TENANTS_DIR="$DIR/tenants"
LOCK_DIR=""
mkdir -p "$TENANTS_DIR"

die() { echo "ERROR: $*" >&2; exit 1; }
rand_hex() { openssl rand -hex "${1:-32}"; }
valid_slug() { [[ "$1" =~ ^[a-z0-9][a-z0-9-]{0,11}$ ]] || die "slug must match ^[a-z0-9][a-z0-9-]{0,11}\$ (max 12 chars for yt-<slug> interface)"; }
valid_domain() { [[ "$1" =~ ^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$ ]] && [[ "$1" == *.* ]] || die "invalid domain: '$1'"; }

acquire_lock() {
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$TENANTS_DIR/.lock"
    flock -n 9 || die "Another hub.sh operation is running"
  else
    LOCK_DIR="$TENANTS_DIR/.lock.d"
    mkdir "$LOCK_DIR" 2>/dev/null || die "Another hub.sh operation is running ($LOCK_DIR exists)"
    trap '[ -n "${LOCK_DIR:-}" ] && rmdir "$LOCK_DIR" 2>/dev/null || true' EXIT
  fi
}

load_env() {
  [ -f "$ENV_FILE" ] || die "Missing $ENV_FILE — run: $0 init <domain>"
  # Parse KEY=VALUE safely without executing arbitrary shell code.
  while IFS= read -r line || [ -n "$line" ]; do
    [[ -z "$line" || "$line" == \#* ]] && continue
    [[ "$line" == *=* ]] || continue
    local k="${line%%=*}" v="${line#*=}"
    [[ "$k" =~ ^[A-Z0-9_]+$ ]] || continue
    export "$k=$v"
  done < "$ENV_FILE"
  [ -n "${YORI_ADMIN_TOKEN:-}" ] || die "YORI_ADMIN_TOKEN is empty in $ENV_FILE"
}

sync_compose_file() {
  local files="compose.yaml" f
  for f in "$TENANTS_DIR"/*.yaml; do
    [ -f "$f" ] || continue
    [ -f "${f%.yaml}.suspended" ] || [ -f "${f%.yaml}.torn_down" ] && continue
    files="${files}:tenants/$(basename "$f")"
  done
  local tmp="$TENANTS_DIR/.env.tmp.$$"
  if ! { grep -v '^COMPOSE_FILE=' "$ENV_FILE" || true; printf 'COMPOSE_FILE=%s\n' "$files"; } > "$tmp"; then
    rm -f "$tmp"
    die "Failed writing temporary compose env file"
  fi
  chmod 0600 "$tmp"
  if ! mv "$tmp" "$ENV_FILE"; then
    rm -f "$tmp"
    die "Failed updating $ENV_FILE"
  fi
  # Docker Compose prefers shell env over .env; update the exported var too.
  export COMPOSE_FILE="$files"
}

dc() { (cd "$DIR" && docker compose "$@"); }
yori_cid() { dc ps -q yori 2>/dev/null || true; }

connect_yori_net() {
  local slug="$1" proj="${COMPOSE_PROJECT_NAME:-yori-hub}" cid net
  net="${proj}_t-${slug}"
  cid="$(yori_cid)"
  [ -n "$cid" ] || return 0
  if ! docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$cid" 2>/dev/null | grep -qw "$net"; then
    docker network connect "$net" "$cid" >/dev/null
  fi
}

disconnect_yori_net() {
  local slug="$1" proj="${COMPOSE_PROJECT_NAME:-yori-hub}" cid net
  net="${proj}_t-${slug}"
  cid="$(yori_cid)"
  [ -n "$cid" ] || return 0
  if docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$cid" 2>/dev/null | grep -qw "$net"; then
    docker network disconnect "$net" "$cid" >/dev/null 2>&1 || true
  fi
}

# Execute curl privately inside yori, passing secrets via env->stdin (-K -) so no secret ever appears in argv/ps.
yori_curl() {
  local method="$1" url="$2" token="$3" body="${4:-}"
  YORI_M="$method" YORI_U="$url" YORI_T="$token" YORI_B="$body" python3 - <<'PY' \
    | dc exec -T yori curl -fsS --max-time 15 --retry 10 --retry-delay 1 --retry-connrefused -K -
import json, os
print(f'request = {json.dumps(os.environ["YORI_M"])}')
print(f'url = {json.dumps(os.environ["YORI_U"])}')
print(f'header = {json.dumps("Authorization: Bearer " + os.environ["YORI_T"])}')
body = os.environ.get("YORI_B", "")
if body:
    print('header = "Content-Type: application/json"')
    print(f'data-raw = {json.dumps(body)}')
PY
}

hub_api() { yori_curl "$1" "http://127.0.0.1:4141$2" "$YORI_ADMIN_TOKEN" "${3:-}"; }
json_field() { python3 -c 'import json,sys; v=json.load(sys.stdin).get(sys.argv[1]); print("" if v is None else v)' "$1"; }

wait_tenant_ready() {
  local slug="$1" tok="$2"
  for _ in $(seq 1 20); do
    if yori_curl GET "http://kageha-${slug}:8787/api/meta" "$tok" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  yori_curl GET "http://kageha-${slug}:8787/api/meta" "$tok" >/dev/null 2>&1
}

tenant_id() {
  local tid; tid="$(cat "$TENANTS_DIR/$1.id" 2>/dev/null || true)"
  [ -n "$tid" ] || die "Unknown tenant '$1'"
  printf '%s' "$tid"
}

read_tenant_token() {
  local env="$TENANTS_DIR/$1.env"
  [ -f "$env" ] || die "Missing $env"
  sed -n 's/^KAGEHA_SERVER_TOKEN=//p' "$env" | head -n 1
}

cmd_init() {
  local domain="${1:-}"; valid_domain "$domain"
  [ ! -f "$ENV_FILE" ] || die "$ENV_FILE already exists"
  local admin_tok auth_sec
  admin_tok="$(rand_hex 32)"; auth_sec="$(rand_hex 32)"
  [ "${#admin_tok}" -eq 64 ] && [ "${#auth_sec}" -eq 64 ] || die "Failed to generate 32-byte hex secrets"
  cat > "$ENV_FILE" <<EOF
YORI_DOMAIN=${domain}
YORI_PUBLIC_URL=https://${domain}
YORI_TIMEZONE=UTC
YORI_ADMIN_TOKEN=${admin_tok}
YORI_AUTH_SECRET=${auth_sec}
KAGEHA_IMAGE=yori-kageha:local
COMPOSE_PROJECT_NAME=yori-hub
COMPOSE_FILE=compose.yaml
EOF
  chmod 0600 "$ENV_FILE"
  echo "Created $ENV_FILE (0600)."
  echo "Next:"
  echo "  1. Install boot-persistent firewall:"
  echo "     sed 's|/opt/yori/deploy/hub|$DIR|' '$DIR/yori-firewall.service' | sudo tee /etc/systemd/system/yori-firewall.service >/dev/null"
  echo "     sudo systemctl daemon-reload && sudo systemctl enable --now yori-firewall.service"
  echo "  2. Start Hub: (cd '$DIR' && docker compose up -d)"
}

cmd_add() {
  local slug="${1:-}"; shift || true
  valid_slug "$slug"
  local quota="" invited_by=""
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --quota) quota="${2:-}"; shift 2 || die "--quota requires a number" ;;
      --invited-by) invited_by="${2:-}"; shift 2 || die "--invited-by requires a tenant id" ;;
      *) die "Unknown add option: $1" ;;
    esac
  done
  if [ -n "$quota" ]; then
    [[ "$quota" =~ ^[0-9]+$ ]] && [ "$quota" -le 1000 ] || die "quota must be an integer 0..1000"
  fi
  load_env; acquire_lock
  local yml="$TENANTS_DIR/$slug.yaml" env="$TENANTS_DIR/$slug.env" idf="$TENANTS_DIR/$slug.id"
  [ ! -f "$idf" ] || die "Tenant '$slug' is already registered (never reuse torn-down slugs)"
  [ ! -f "$TENANTS_DIR/$slug.torn_down" ] || die "Tenant '$slug' was torn down (never reuse torn-down slugs)"
  local tok
  if [ -f "$env" ]; then
    tok="$(read_tenant_token "$slug")"
  else
    tok="$(rand_hex 32)"
    [ "${#tok}" -eq 64 ] || die "Failed to generate tenant token"
    printf 'KAGEHA_SERVER_TOKEN=%s\n' "$tok" > "$env"
    chmod 0600 "$env"
  fi
  cat > "$yml" <<EOF
services:
  yori:
    networks: [t-${slug}]
  kageha-${slug}:
    extends: { file: tenant.base.yaml, service: kageha }
    env_file: [tenants/${slug}.env]
    volumes: ["kageha_${slug}:/data"]
    networks: [t-${slug}]
networks:
  t-${slug}:
    driver: bridge
    enable_ipv6: false
    driver_opts:
      com.docker.network.bridge.name: yt-${slug}
volumes:
  kageha_${slug}: {}
EOF
  sync_compose_file
  if [ -n "$(yori_cid)" ]; then
    # Start the tenant container and hot-attach yori to yt-<slug> without restarting yori.
    dc up -d --no-deps "kageha-${slug}"
    connect_yori_net "$slug"
  else
    dc up -d "kageha-${slug}" yori
  fi
  wait_tenant_ready "$slug" "$tok" \
    || die "kageha-${slug} failed authenticated /api/meta readiness check from yori"
  local payload res tid url
  payload="$(YORI_SLUG="$slug" YORI_TOK="$tok" YORI_QUOTA="$quota" YORI_INVITED_BY="$invited_by" python3 -c 'import json,os; s=os.environ["YORI_SLUG"]; d={"slug":s,"kageha_url":f"http://kageha-{s}:8787","kageha_token":os.environ["YORI_TOK"]}; q=os.environ.get("YORI_QUOTA",""); ib=os.environ.get("YORI_INVITED_BY",""); q and d.__setitem__("invite_quota", int(q)); ib and d.__setitem__("invited_by", ib); print(json.dumps(d))')"
  res="$(hub_api POST /api/hub/tenants "$payload")"
  tid="$(printf '%s' "$res" | json_field tenant_id)"
  url="$(printf '%s' "$res" | json_field invite_url)"
  [ -n "$tid" ] && [ -n "$url" ] || die "Unexpected create_tenant response: $res"
  printf '%s\n' "$tid" > "$idf"
  echo "Tenant: $slug ($tid)"
  echo "Invite: $url"
  if [ -n "${YORI_HUB_LLM_API_KEY:-}" ] && [ -n "${YORI_HUB_LLM_UPSTREAM_URL:-}" ] && [ -n "${YORI_HUB_LLM_MODELS:-}" ]; then
    if ! configure_tenant_proxy "$slug" "$tid" "$tok"; then
      echo "WARNING: Hub proxy auto-setup failed for '$slug'; run './hub.sh proxy-setup $slug' to retry." >&2
    fi
  fi
}

configure_tenant_proxy() {
  local slug="$1" tid="$2" tok="$3"
  local res connect_payload connect_res default_id roles_payload summary
  res="$(hub_api POST "/api/hub/tenants/${tid}/proxy-token")" || return 1

  # Build connect payload without printing or placing the raw vkey in argv.
  connect_payload="$(YORI_PROXY_RES="$res" YORI_FALLBACK_DOMAIN="${YORI_DOMAIN:-}" python3 - <<'PY'
import json, os, sys
data = json.loads(os.environ["YORI_PROXY_RES"])
token = (data.get("token") or "").strip()
models = [str(m).strip() for m in (data.get("models") or []) if str(m).strip()]
base_url = (data.get("base_url") or "").strip()
if not base_url and os.environ.get("YORI_FALLBACK_DOMAIN"):
    base_url = f"https://{os.environ['YORI_FALLBACK_DOMAIN']}/api/managed/v1"
if not token or not base_url:
    sys.exit(2)
if not models:
    print("")
    sys.exit(0)
print(json.dumps({
    "provider": "yori-hub",
    "protocol": "openai_compat",
    "base_url": base_url,
    "api_key": token,
    "models": models,
}))
PY
)" || return 1

  if [ -z "$connect_payload" ]; then
    echo "Hub proxy token rotated ($slug); YORI_HUB_LLM_MODELS is empty so Kageha provider connect was skipped."
    return 0
  fi

  connect_res="$(yori_curl POST "http://kageha-${slug}:8787/api/provider-setup/connect" "$tok" "$connect_payload")" || return 1
  default_id="$(YORI_CONN_RES="$connect_res" YORI_PROXY_RES="$res" python3 - <<'PY'
import json, os
conn = json.loads(os.environ["YORI_CONN_RES"])
cid = (conn.get("id") or "").strip()
if not cid:
    models = [str(m).strip() for m in (json.loads(os.environ["YORI_PROXY_RES"]).get("models") or []) if str(m).strip()]
    cid = f"yori-hub/{models[0]}" if models else ""
print(cid)
PY
)" || return 1

  if [ -n "$default_id" ]; then
    roles_payload="$(YORI_DEF="$default_id" python3 -c 'import json,os; print(json.dumps({"default": os.environ["YORI_DEF"]}))')" || return 1
    yori_curl POST "http://kageha-${slug}:8787/api/provider-setup/roles" "$tok" "$roles_payload" >/dev/null || return 1
  fi

  summary="$(YORI_PROXY_RES="$res" YORI_DEF="$default_id" python3 - <<'PY'
import json, os
d = json.loads(os.environ["YORI_PROXY_RES"])
models = [str(m).strip() for m in (d.get("models") or []) if str(m).strip()]
print(f"models={len(models)} default={os.environ.get('YORI_DEF','')} limits={d.get('llm_daily_limit',0)} LLM/day, {d.get('search_daily_limit',0)} search/day")
PY
)" || return 1
  echo "Hub proxy configured ($slug): provider=yori-hub ${summary}"
}

cmd_proxy_setup() {
  local slug="${1:-}"; valid_slug "$slug"; load_env; acquire_lock
  local tid; tid="$(tenant_id "$slug")"
  [ ! -f "$TENANTS_DIR/$slug.torn_down" ] || die "Tenant '$slug' is torn down"
  [ ! -f "$TENANTS_DIR/$slug.suspended" ] || die "Tenant '$slug' is suspended"
  local tok; tok="$(read_tenant_token "$slug")"
  [ -n "$tok" ] || die "Empty KAGEHA_SERVER_TOKEN in $TENANTS_DIR/$slug.env"
  configure_tenant_proxy "$slug" "$tid" "$tok" \
    || die "Failed to configure Hub managed AI proxy for '$slug'"
}

cmd_proxy_limits() {
  local slug="${1:-}" llm_daily="${2:-}" search_daily="${3:-}"
  valid_slug "$slug"
  [[ "$llm_daily" =~ ^[0-9]+$ ]] && [ "$llm_daily" -le 50000 ] || die "llm_daily must be an integer 0..50000"
  [[ "$search_daily" =~ ^[0-9]+$ ]] && [ "$search_daily" -le 10000 ] || die "search_daily must be an integer 0..10000"
  load_env
  local tid; tid="$(tenant_id "$slug")"
  local res l s
  res="$(hub_api PUT "/api/hub/tenants/${tid}/proxy-limits" "{\"llm_daily_limit\":${llm_daily},\"search_daily_limit\":${search_daily}}")"
  l="$(printf '%s' "$res" | json_field llm_daily_limit)"
  s="$(printf '%s' "$res" | json_field search_daily_limit)"
  echo "Proxy limits ($slug): ${l} LLM/day, ${s} search/day"
}

cmd_invite() {
  local slug="${1:-}"; valid_slug "$slug"; load_env
  local tid; tid="$(tenant_id "$slug")"
  local res; res="$(hub_api POST /api/hub/invites "{\"tenant_id\":\"$tid\"}")"
  echo "Invite ($slug): $(printf '%s' "$res" | json_field invite_url)"
}

cmd_quota() {
  local slug="${1:-}" count="${2:-}"
  valid_slug "$slug"
  [[ "$count" =~ ^[0-9]+$ ]] && [ "$count" -le 1000 ] || die "quota count must be an integer 0..1000"
  load_env
  local tid; tid="$(tenant_id "$slug")"
  local res; res="$(hub_api PUT "/api/hub/tenants/${tid}/invite-quota" "{\"invite_quota\":${count}}")"
  local q u rem
  q="$(printf '%s' "$res" | json_field invite_quota)"
  u="$(printf '%s' "$res" | json_field invites_used)"
  rem="$(printf '%s' "$res" | json_field invites_remaining)"
  echo "Quota ($slug): ${q} total (${u} used, ${rem} remaining)"
}

cmd_suspend() {
  local slug="${1:-}"; valid_slug "$slug"; load_env; acquire_lock
  local tid; tid="$(tenant_id "$slug")"
  [ ! -f "$TENANTS_DIR/$slug.torn_down" ] || die "Tenant '$slug' is already torn down"
  hub_api POST "/api/hub/tenants/${tid}/suspend" >/dev/null
  disconnect_yori_net "$slug"
  dc stop "kageha-${slug}"
  touch "$TENANTS_DIR/$slug.suspended"
  sync_compose_file
  echo "Suspended $slug ($tid); container stopped and bridge detached with zero Yori downtime."
}

cmd_resume() {
  local slug="${1:-}"; valid_slug "$slug"; load_env; acquire_lock
  local tid; tid="$(tenant_id "$slug")"
  [ ! -f "$TENANTS_DIR/$slug.torn_down" ] || die "Tenant '$slug' is torn down and cannot be resumed"
  [ -f "$TENANTS_DIR/$slug.yaml" ] || die "Missing $TENANTS_DIR/$slug.yaml"
  local tok; tok="$(read_tenant_token "$slug")"
  [ -n "$tok" ] || die "Empty KAGEHA_SERVER_TOKEN in $TENANTS_DIR/$slug.env"
  # Validate with Hub first so torn-down/provisioning states fail before touching containers.
  hub_api POST "/api/hub/tenants/${tid}/resume" >/dev/null
  rm -f "$TENANTS_DIR/$slug.suspended"
  local started=1
  if ! sync_compose_file; then
    started=0
  elif [ -n "$(yori_cid)" ]; then
    if ! dc up -d --no-deps "kageha-${slug}" || ! connect_yori_net "$slug" || ! wait_tenant_ready "$slug" "$tok"; then
      started=0
    fi
  else
    if ! dc up -d "kageha-${slug}" yori || ! wait_tenant_ready "$slug" "$tok"; then
      started=0
    fi
  fi
  if [ "$started" -ne 1 ]; then
    local rb_ok=1
    disconnect_yori_net "$slug"
    dc stop "kageha-${slug}" >/dev/null 2>&1 || true
    touch "$TENANTS_DIR/$slug.suspended"
    sync_compose_file || rb_ok=0
    hub_api POST "/api/hub/tenants/${tid}/suspend" >/dev/null || rb_ok=0
    [ "$rb_ok" -eq 1 ] || die "Failed to bring kageha-${slug} online AND rollback re-suspend failed; inspect tenant state manually"
    die "Failed to bring kageha-${slug} online; tenant re-suspended"
  fi
  echo "Resumed $slug ($tid)."
}

cmd_teardown() {
  local slug="${1:-}" purge="${2:-}"; valid_slug "$slug"; load_env; acquire_lock
  local tid; tid="$(tenant_id "$slug")"
  hub_api POST "/api/hub/tenants/${tid}/teardown" >/dev/null
  disconnect_yori_net "$slug"
  if [ -n "$(dc ps -q "kageha-${slug}" 2>/dev/null || true)" ]; then
    dc stop "kageha-${slug}"
    dc rm -f "kageha-${slug}"
  fi
  rm -f "$TENANTS_DIR/$slug.suspended"
  touch "$TENANTS_DIR/$slug.torn_down"
  sync_compose_file
  local proj="${COMPOSE_PROJECT_NAME:-yori-hub}"
  if docker network inspect "${proj}_t-${slug}" >/dev/null 2>&1; then
    docker network rm "${proj}_t-${slug}" >/dev/null
  fi
  if [ "$purge" = "--purge" ]; then
    if docker volume inspect "${proj}_kageha_${slug}" >/dev/null 2>&1; then
      docker volume rm "${proj}_kageha_${slug}" >/dev/null
    fi
    rm -f "$TENANTS_DIR/$slug.env"
    echo "Torn down $slug ($tid). Volume purged."
  else
    echo "Torn down $slug ($tid). Volume preserved."
  fi
}

install_chain_atomic() {
  local tool="$1" chain="$2" tmp="${2}_NEW"; shift 2
  "$tool" -N DOCKER-USER 2>/dev/null || true
  "$tool" -C FORWARD -j DOCKER-USER 2>/dev/null || "$tool" -I FORWARD 1 -j DOCKER-USER
  "$tool" -N "$tmp" 2>/dev/null || "$tool" -F "$tmp"
  "$tool" -A "$tmp" -m conntrack --ctstate ESTABLISHED,RELATED -j RETURN
  # Always permit same-bridge Yori -> Kageha:8787 (no-op unless br_netfilter is loaded now or later by Docker).
  # Note: tenant -> Hub proxy traffic (/api/managed/*) traverses Caddy TLS on 443, keeping Yori port 4141 closed to tenants.
  "$tool" -A "$tmp" -m physdev --physdev-is-bridged -p tcp --dport 8787 -j RETURN
  # Unconditionally drop cross-bridge traffic to sibling tenant/Docker bridges (covers public IPv6 prefixes too).
  "$tool" -A "$tmp" -o yt-+ -j DROP
  # Permit Docker-DNAT hairpin traffic to Caddy HTTPS (:443) so tenants can reach /api/managed/* on direct-DNS VPS hosts.
  "$tool" -A "$tmp" -m conntrack --ctstatus DNAT -p tcp --dport 443 -j RETURN
  "$tool" -A "$tmp" -o br-+ -j DROP
  "$tool" -A "$tmp" -o docker+ -j DROP
  local cidr
  for cidr in "$@"; do
    "$tool" -A "$tmp" -d "$cidr" -j DROP
  done
  "$tool" -N "$chain" 2>/dev/null || true
  "$tool" -C DOCKER-USER -i yt-+ -j "$tmp" 2>/dev/null || "$tool" -I DOCKER-USER 1 -i yt-+ -j "$tmp"
  while "$tool" -C DOCKER-USER -i yt-+ -j "$chain" 2>/dev/null; do
    "$tool" -D DOCKER-USER -i yt-+ -j "$chain"
  done
  "$tool" -F "$chain"
  "$tool" -X "$chain"
  "$tool" -E "$tmp" "$chain"
  "$tool" -C INPUT -i yt-+ -m conntrack --ctstate NEW -j DROP 2>/dev/null \
    || "$tool" -I INPUT 1 -i yt-+ -m conntrack --ctstate NEW -j DROP
}

cmd_firewall() {
  [ "$(id -u)" -eq 0 ] || die "firewall requires root (run with sudo)"
  # Fail closed if Docker is configured for native nftables (which bypasses iptables DOCKER-USER).
  if [ -f /etc/docker/daemon.json ] && grep -Eq '"firewall-backend"[[:space:]]*:[[:space:]]*"nftables' /etc/docker/daemon.json; then
    die "Docker firewall-backend is set to nftables; this kit requires Docker's iptables backend"
  fi
  # Only query live docker info when docker.service is already active (avoid socket-activating docker during boot).
  if command -v docker >/dev/null 2>&1 && command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet docker.service; then
    local drv; drv="$(timeout 5 docker info --format '{{.FirewallBackend.Driver}}' 2>/dev/null || true)"
    [[ "$drv" != nftables* ]] || die "Running Docker daemon uses nftables firewall backend ($drv); switch to iptables"
  fi
  # Ensure DOCKER-USER exists before docker.service starts on reboot, and block cloud metadata globally.
  install_chain_atomic iptables YORI_TENANT \
    169.254.0.0/16 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 100.64.0.0/10
  iptables -C DOCKER-USER -d 169.254.0.0/16 -j DROP 2>/dev/null \
    || iptables -I DOCKER-USER 1 -d 169.254.0.0/16 -j DROP
  if command -v ip6tables >/dev/null 2>&1; then
    install_chain_atomic ip6tables YORI_TENANT6 fe80::/10 fc00::/7 ::1/128 ::ffff:0:0/96
    ip6tables -C DOCKER-USER -d fe80::/10 -j DROP 2>/dev/null \
      || ip6tables -I DOCKER-USER 1 -d fe80::/10 -j DROP
    ip6tables -C DOCKER-USER -d fd00:ec2::254/128 -j DROP 2>/dev/null \
      || ip6tables -I DOCKER-USER 1 -d fd00:ec2::254/128 -j DROP
  fi
  echo "Installed atomic YORI_TENANT firewall rules (yt-+ isolation + global metadata drop)."
}

case "${1:-}" in
  init)         cmd_init "${2:-}" ;;
  add)          shift; cmd_add "$@" ;;
  invite)       cmd_invite "${2:-}" ;;
  quota)        cmd_quota "${2:-}" "${3:-}" ;;
  proxy-setup)  cmd_proxy_setup "${2:-}" ;;
  proxy-limits) cmd_proxy_limits "${2:-}" "${3:-}" "${4:-}" ;;
  suspend)      cmd_suspend "${2:-}" ;;
  resume)       cmd_resume "${2:-}" ;;
  teardown)     cmd_teardown "${2:-}" "${3:-}" ;;
  firewall)     cmd_firewall ;;
  *) echo "Usage: $0 {init <domain>|add <slug> [--quota <n>]|invite <slug>|quota <slug> <n>|proxy-setup <slug>|proxy-limits <slug> <llm_daily> <search_daily>|suspend <slug>|resume <slug>|teardown <slug> [--purge]|firewall}" >&2; exit 2 ;;
esac
