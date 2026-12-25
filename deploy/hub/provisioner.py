#!/usr/bin/env python3
"""Narrowly scoped host-side Unix-socket provisioner for Yori Hub self-serve invites.

Never exposes the Docker socket inside the yori container: accepts only strict JSON
`{"action":"add","slug":"<slug>","invited_by":"<tenant_id>"}` requests over a 0660
Unix socket owned by root:10001 and delegates to `hub.sh add` without shell=True.
"""

import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading

DIR = os.path.dirname(os.path.abspath(__file__))
HUB_SH = os.path.join(DIR, "hub.sh")
TENANTS_DIR = os.path.join(DIR, "tenants")
SOCK_DIR = os.environ.get("YORI_PROVISIONER_DIR", "/run/yori-provisioner")
SOCK_PATH = os.path.join(SOCK_DIR, "provisioner.sock")
YORI_GID = int(os.environ.get("YORI_PROVISIONER_GID", "10001"))
MAX_TENANTS = int(os.environ.get("YORI_HUB_MAX_TENANTS", "50"))

SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,11}$")
TENANT_ID_RE = re.compile(r"^ten_[a-f0-9]{16,64}$")
RESERVED = {
    "default", "admin", "root", "yori", "caddy", "hub",
    "system", "api", "desk", "hooks", "health",
}
PROVISION_LOCK = threading.Lock()


def active_tenant_count() -> int:
    if not os.path.isdir(TENANTS_DIR):
        return 0
    count = 0
    for name in os.listdir(TENANTS_DIR):
        if not name.endswith(".id"):
            continue
        slug = name[:-3]
        if os.path.exists(os.path.join(TENANTS_DIR, f"{slug}.torn_down")):
            continue
        count += 1
    return count


def handle_add(slug: str, invited_by: str) -> dict:
    if not SLUG_RE.match(slug) or slug in RESERVED:
        return {"ok": False, "status": 400, "error": "Invalid or reserved handle."}
    if invited_by and not TENANT_ID_RE.match(invited_by):
        return {"ok": False, "status": 400, "error": "Invalid inviter tenant id."}

    with PROVISION_LOCK:
        if os.path.exists(os.path.join(TENANTS_DIR, f"{slug}.id")):
            return {"ok": False, "status": 409, "error": f"Handle '{slug}' is already registered."}
        if os.path.exists(os.path.join(TENANTS_DIR, f"{slug}.torn_down")):
            return {"ok": False, "status": 409, "error": f"Handle '{slug}' was previously retired; choose another."}
        if active_tenant_count() >= MAX_TENANTS:
            return {"ok": False, "status": 503, "error": f"This Hub has reached its maximum seat capacity ({MAX_TENANTS})."}

        cmd = [HUB_SH, "add", slug]
        if invited_by:
            cmd.extend(["--invited-by", invited_by])
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=55, check=False)
        except subprocess.TimeoutExpired:
            return {"ok": False, "status": 504, "error": "Workspace provisioning timed out."}
        except Exception as exc:
            return {"ok": False, "status": 502, "error": f"Provisioner execution error: {exc}"}

    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "Provisioning failed").strip().splitlines()[-1]
        status = 409 if ("already registered" in err or "torn down" in err) else 502
        return {"ok": False, "status": status, "error": err}

    tenant_id = ""
    invite_url = ""
    for line in proc.stdout.splitlines():
        if line.startswith("Tenant: "):
            m = re.search(r"\((ten_[a-f0-9]+)\)", line)
            if m:
                tenant_id = m.group(1)
        elif line.startswith("Invite: "):
            invite_url = line[len("Invite: "):].strip()

    if not tenant_id or not invite_url:
        return {"ok": False, "status": 502, "error": "Provisioning finished without a valid invite URL."}
    return {"ok": True, "tenant_id": tenant_id, "slug": slug, "invite_url": invite_url}


def serve_conn(conn: socket.socket) -> None:
    try:
        conn.settimeout(5.0)
        chunks = []
        total = 0
        while total < 4096:
            data = conn.recv(1024)
            if not data:
                break
            chunks.append(data)
            total += len(data)
            if b"\n" in data:
                break
        raw = b"".join(chunks).decode("utf-8", errors="replace").strip()
        try:
            req = json.loads(raw)
        except Exception:
            resp = {"ok": False, "status": 400, "error": "Malformed JSON request."}
        else:
            if not isinstance(req, dict) or req.get("action") != "add":
                resp = {"ok": False, "status": 400, "error": "Unsupported provisioner action."}
            else:
                slug = str(req.get("slug") or "").strip().lower()
                invited_by = str(req.get("invited_by") or "").strip()
                resp = handle_add(slug, invited_by)
        conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
    except Exception:
        pass
    finally:
        try:
            conn.close()
        except Exception:
            pass


def main() -> None:
    os.umask(0o007)
    os.makedirs(SOCK_DIR, mode=0o750, exist_ok=True)
    os.chmod(SOCK_DIR, 0o750)
    try:
        os.chown(SOCK_DIR, 0, YORI_GID)
    except PermissionError:
        pass
    if os.path.exists(SOCK_PATH):
        os.unlink(SOCK_PATH)

    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(SOCK_PATH)
    os.chmod(SOCK_PATH, 0o660)
    try:
        os.chown(SOCK_PATH, 0, YORI_GID)
    except PermissionError:
        pass
    srv.listen(16)

    def _stop(_sig, _frame):
        try:
            srv.close()
        finally:
            if os.path.exists(SOCK_PATH):
                os.unlink(SOCK_PATH)
            sys.exit(0)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    print(f"yori-provisioner listening on {SOCK_PATH} (max_tenants={MAX_TENANTS})", flush=True)

    while True:
        conn, _ = srv.accept()
        threading.Thread(target=serve_conn, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    main()
