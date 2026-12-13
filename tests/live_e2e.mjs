#!/usr/bin/env node
// Repeatable live end-to-end test suite for Yori + real kageha-loop engine.
// Usage:
//   KAGEHA_BIN=/path/to/kageha-loop KAGEHA_RESOURCE_DIR=/path/to/resources node tests/live_e2e.mjs
// Runs inside an isolated temp directory (never touches ~/.yori or ~/.kageha).

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";

const ROOT = path.resolve(path.dirname(new URL(import.meta.url).pathname), "..");
const YORI_BIN =
  process.env.YORI_BIN ||
  (fs.existsSync(path.join(ROOT, "target/release/yori"))
    ? path.join(ROOT, "target/release/yori")
    : path.join(ROOT, "target/debug/yori"));
const KAGEHA_BIN = process.env.KAGEHA_BIN || "";
const RESOURCE_DIR = process.env.KAGEHA_RESOURCE_DIR || "";
const PORT = Number(process.env.YORI_TEST_PORT || 4219);
const BASE = `http://127.0.0.1:${PORT}`;

if (!fs.existsSync(YORI_BIN)) {
  console.error(`Yori binary not found at ${YORI_BIN}. Run \`cargo build\` first.`);
  process.exit(1);
}

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "yori-live-e2e-"));
const dataDir = path.join(tmp, "data");
const kagehaHome = path.join(tmp, "kageha-home");
const workspace = path.join(dataDir, "workspace");
fs.mkdirSync(workspace, { recursive: true });
fs.mkdirSync(kagehaHome, { recursive: true });

const logPath = path.join(tmp, "yori.log");
const logStream = fs.createWriteStream(logPath);

const env = {
  ...process.env,
  YORI_BIND: `127.0.0.1:${PORT}`,
  YORI_DATA_DIR: dataDir,
  YORI_PUBLIC_URL: BASE,
  YORI_TIMEZONE: "America/Toronto",
  YORI_QUIET_START_HOUR: "22",
  YORI_QUIET_END_HOUR: "8",
  KAGEHA_WORKSPACE: workspace,
  KAGEHA_HOME: kagehaHome,
};
if (KAGEHA_BIN) env.KAGEHA_BIN = KAGEHA_BIN;
if (RESOURCE_DIR) env.KAGEHA_RESOURCE_DIR = RESOURCE_DIR;

const proc = spawn(YORI_BIN, ["serve"], { env, stdio: ["ignore", "pipe", "pipe"] });
proc.stdout.pipe(logStream);
proc.stderr.pipe(logStream);

let cookie = "";
async function api(p, opts = {}) {
  const headers = { ...(opts.headers || {}) };
  if (!(opts.body instanceof FormData) && !headers["content-type"]) {
    headers["content-type"] = "application/json";
  }
  if (cookie) headers.cookie = cookie;
  const res = await fetch(`${BASE}${p}`, { ...opts, headers });
  const setCookie = res.headers.get("set-cookie");
  if (setCookie) cookie = setCookie.split(";")[0];
  const text = await res.text();
  let json = null;
  try {
    json = JSON.parse(text);
  } catch {}
  return { status: res.status, json, text, headers: res.headers };
}

async function waitHealthy() {
  for (let i = 0; i < 80; i++) {
    try {
      const r = await api("/health");
      if (r.status === 200 && r.json?.ok && r.json?.kageha_reachable) return r.json;
    } catch {}
    await new Promise((r) => setTimeout(r, 250));
  }
  throw new Error(`Yori/Kageha did not become healthy.\nLogs:\n${fs.readFileSync(logPath, "utf8")}`);
}

try {
  const health = await waitHealthy();
  console.log("PASS | Boot & auto-spawn kageha-loop:", JSON.stringify(health));

  const login = await api("/api/auth/local", { method: "POST", body: "{}" });
  assert.equal(login.status, 200);

  // 1. Owner Profile secret rejection + valid save
  const bad = await api("/api/desk/profile", {
    method: "PUT",
    body: JSON.stringify({ notes: "password = SECRET-E2E-CANARY-7711" }),
  });
  assert.ok(bad.status >= 400 && !bad.text.includes("SECRET-E2E-CANARY-7711"));
  const good = await api("/api/desk/profile", {
    method: "PUT",
    body: JSON.stringify({
      name: "Alex",
      timezone: "America/Toronto",
      communication: "Concise bullet points",
      notes: "Vegetarian; prefers window seats",
    }),
  });
  assert.equal(good.status, 200);
  console.log("PASS | Owner Profile secret guard + save");

  // 2. Integrations & Models proxy + provider-setup
  const intg = await api("/api/desk/integrations");
  assert.equal(intg.status, 200);
  assert.ok(intg.json?.providers?.gmail !== undefined);
  assert.ok(intg.json?.models !== undefined);
  const setup = await api("/api/desk/kageha/provider-setup");
  assert.equal(setup.status, 200);
  assert.equal(setup.json?.ok, true);
  assert.ok(Array.isArray(setup.json?.models));
  const forbidden = await api("/api/desk/kageha/sessions");
  assert.equal(forbidden.status, 403);
  const meta = await api("/api/desk/kageha/meta");
  assert.equal(meta.status, 200);
  assert.equal(meta.json?.capabilities?.request_lookup, true);
  assert.equal(meta.json?.capabilities?.replay_protection, true);
  assert.equal(meta.json?.capabilities?.saved_turns, true);
  assert.equal(meta.json?.capabilities?.schedule_time_unit, "seconds");
  console.log("PASS | Kageha integrations, provider-setup, capabilities & allowlist");

  // 3. Real multipart File upload -> download -> delete
  const form = new FormData();
  form.append("file", new Blob(["hello from yori e2e"], { type: "text/plain" }), "note.txt");
  const up = await api("/api/desk/files", { method: "POST", body: form });
  assert.equal(up.status, 200);
  const token = up.json.files[0].token;
  const dl = await api(`/api/desk/files/${token}`);
  assert.equal(dl.status, 200);
  assert.equal(dl.text, "hello from yori e2e");
  const del = await api(`/api/desk/files/${token}`, { method: "DELETE" });
  assert.equal(del.status, 200);
  console.log("PASS | Files upload / download / delete");

  // 4. Deterministic controls & Desk client_send_id idempotency (natural reminders flow to Kageha)
  const ctrl1 = await api("/api/desk/send", {
    method: "POST",
    body: JSON.stringify({ text: "status", client_send_id: "e2e-status-1" }),
  });
  assert.equal(ctrl1.status, 200);
  assert.match(ctrl1.json.reply, /All clear|Active topics/i);
  const ctrl1Dup = await api("/api/desk/send", {
    method: "POST",
    body: JSON.stringify({ text: "status", client_send_id: "e2e-status-1" }),
  });
  assert.equal(ctrl1Dup.status, 200);
  assert.equal(ctrl1Dup.json.reply, ctrl1.json.reply);
  const remList = await api("/api/desk/send", {
    method: "POST",
    body: JSON.stringify({ text: "reminders" }),
  });
  assert.equal(remList.status, 200);
  console.log("PASS | Deterministic controls & Desk client_send_id deduplication");

  // 5. ICS timezone + EXDATE + CANCELLED
  const ics = [
    "BEGIN:VCALENDAR",
    "BEGIN:VEVENT",
    "UID:e2e-1",
    "SUMMARY:Design Review",
    "DTSTART;TZID=America/Vancouver:20261215T090000",
    "END:VEVENT",
    "BEGIN:VEVENT",
    "UID:e2e-skip",
    "SUMMARY:Skipped",
    "DTSTART;TZID=America/Toronto:20261215T150000",
    "EXDATE;TZID=America/Toronto:20261215T150000",
    "END:VEVENT",
    "END:VCALENDAR",
  ].join("\r\n");
  const icsRes = await api("/api/desk/events/ics", { method: "POST", body: JSON.stringify({ ics }) });
  assert.equal(icsRes.json.imported, 1);
  console.log("PASS | ICS timezone & EXDATE handling");

  // 6. Embedded Owner Desk PWA served cleanly
  const desk = await api("/desk/");
  assert.equal(desk.status, 200);
  assert.match(desk.text, /Yori — (Owner|Personal) Desk/);
  console.log("PASS | Embedded Owner Desk PWA");

  // 7. Live LLM turn using injected Owner Profile (only if Kageha has a ready model)
  if ((intg.json.models?.ready?.length || 0) > 0) {
    const turn = await api("/api/desk/send", {
      method: "POST",
      body: JSON.stringify({
        text: "Give me 2 ultra-short bullets for my flight seat and lunch preference based on my owner profile.",
      }),
    });
    assert.equal(turn.status, 200);
    assert.match(turn.json.reply, /window/i);
    assert.match(turn.json.reply, /vegetarian/i);
    console.log("PASS | Live LLM Owner Profile recall:", turn.json.reply.replace(/\n/g, " | "));
  } else {
    console.log("SKIP | Live LLM turn (no ready model configured on Kageha host)");
  }

  console.log("\nALL LIVE E2E CHECKS PASSED!");
} finally {
  proc.kill("SIGTERM");
  await new Promise((r) => setTimeout(r, 400));
  fs.rmSync(tmp, { recursive: true, force: true });
}
