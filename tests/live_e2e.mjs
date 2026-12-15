#!/usr/bin/env node
// Repeatable live end-to-end & paired contract/recovery test suite for Yori + real kageha-loop.
// Usage:
//   KAGEHA_BIN=/path/to/kageha-loop KAGEHA_RESOURCE_DIR=/path/to/resources node tests/live_e2e.mjs
// Runs inside an isolated temp directory (never touches ~/.yori or ~/.kageha).

import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { execFileSync, spawn } from "node:child_process";

const ROOT = path.resolve(path.dirname(new URL(import.meta.url).pathname), "..");
const YORI_BIN = process.env.YORI_BIN || [path.join(ROOT, "target/debug/yori"), path.join(ROOT, "target/release/yori")].find((p) => fs.existsSync(p)) || path.join(ROOT, "target/release/yori");
const KAGEHA_BIN = process.env.KAGEHA_BIN || [
  path.join(ROOT, "../kageha_rust/target/release/kageha-loop"),
  path.join(ROOT, "../kageha_rust/target/debug/kageha-loop"),
  path.join(os.homedir(), ".yori/kageha/bin/kageha-loop"),
].find((p) => fs.existsSync(p)) || "";
const RESOURCE_DIR = process.env.KAGEHA_RESOURCE_DIR || [
  path.join(ROOT, "../kageha_rust/resources"),
  path.join(os.homedir(), ".yori/kageha/share/kageha"),
].find((p) => fs.existsSync(p)) || "";

if (!fs.existsSync(YORI_BIN)) { console.error(`Yori binary not found at ${YORI_BIN}. Run \`cargo build\` first.`); process.exit(1); }
if (!KAGEHA_BIN || !fs.existsSync(KAGEHA_BIN)) { console.error("kageha-loop binary not found. Set KAGEHA_BIN=/path/to/kageha-loop."); process.exit(1); }

const PORT_A = Number(process.env.YORI_TEST_PORT || 4219), PORT_B = PORT_A + 1;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const sqlExec = (dbPath, sql) => execFileSync("sqlite3", [dbPath, sql], { encoding: "utf8" }).trim();

function makeClient(base) {
  let cookie = "";
  const api = async (p, opts = {}) => {
    const headers = { ...(opts.headers || {}) };
    if (!(opts.body instanceof FormData) && !headers["content-type"]) headers["content-type"] = "application/json";
    if (cookie) headers.cookie = cookie;
    const res = await fetch(`${base}${p}`, { ...opts, headers });
    const setCookie = res.headers.get("set-cookie");
    if (setCookie) cookie = setCookie.split(";")[0];
    const text = await res.text();
    let json = null;
    try { json = JSON.parse(text); } catch {}
    return { status: res.status, json, text, headers: res.headers };
  };
  return {
    resetCookie() { cookie = ""; },
    api,
    post: (p, body) => api(p, { method: "POST", body: JSON.stringify(body) }),
    put: (p, body) => api(p, { method: "PUT", body: JSON.stringify(body) }),
  };
}

async function waitHealthy(client, logPath, requireKageha = true) {
  for (let i = 0; i < 80; i++) {
    try {
      const r = await client.api("/health");
      if (r.status === 200 && r.json?.ok && (!requireKageha || r.json?.kageha_reachable)) return r.json;
    } catch {}
    await sleep(250);
  }
  throw new Error(`Yori/Kageha did not become healthy.\nLogs:\n${fs.existsSync(logPath) ? fs.readFileSync(logPath, "utf8") : "(no logs)"}`);
}

async function waitExit(proc, signal = "SIGTERM") {
  if (!proc || proc.exitCode !== null) return;
  const done = new Promise((resolve) => proc.once("exit", resolve));
  proc.kill(signal);
  await Promise.race([done, sleep(3000)]);
  if (proc.exitCode === null) { proc.kill("SIGKILL"); await Promise.race([done, sleep(1500)]); }
}

async function spawnStandaloneKageha(baseDir) {
  const workspace = path.join(baseDir, "workspace");
  const stateDir = path.join(baseDir, "kageha-state");
  fs.mkdirSync(workspace, { recursive: true });
  fs.mkdirSync(stateDir, { recursive: true });
  const vaultKey = path.join(baseDir, "vault.key");
  if (!fs.existsSync(vaultKey)) {
    fs.writeFileSync(vaultKey, crypto.randomBytes(32), { mode: 0o600 });
  }
  const readyFile = path.join(baseDir, "kageha-ready.txt");
  fs.rmSync(readyFile, { force: true });
  const token = crypto.randomBytes(24).toString("hex");
  const logPath = path.join(baseDir, "kageha.log");
  const logStream = fs.createWriteStream(logPath);

  const env = {
    ...process.env,
    KAGEHA_SERVER_TOKEN: token,
    KAGEHA_LOCAL_READY_FILE: readyFile,
    KAGEHA_CREDENTIAL_KEY_FILE: vaultKey,
    KAGEHA_HOME: path.join(baseDir, "kageha-home"),
  };
  for (const k of Object.keys(env)) {
    if (/^(OPENAI|ANTHROPIC|GOOGLE|GEMINI|OPENROUTER|POE|XAI|DEEPSEEK|MISTRAL|GROQ|COHERE|TOGETHER|FIREWORKS|PERPLEXITY)_/i.test(k)) {
      delete env[k];
    }
  }
  if (RESOURCE_DIR) {
    env.KAGEHA_RESOURCE_DIR = RESOURCE_DIR;
    env.KAGEHA_RESOURCE_ROOT = RESOURCE_DIR;
  }
  const proc = spawn(KAGEHA_BIN, ["serve", workspace, stateDir, "127.0.0.1:0"], {
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  proc.stdout.pipe(logStream);
  proc.stderr.pipe(logStream);

  for (let i = 0; i < 120; i++) {
    if (fs.existsSync(readyFile)) {
      const raw = fs.readFileSync(readyFile, "utf8").trim();
      if (raw) {
        const url = raw.startsWith("http") ? raw : `http://${raw}`;
        return { proc, url, token, workspace, stateDir, logPath };
      }
    }
    if (proc.exitCode !== null) {
      throw new Error(`kageha-loop exited early (${proc.exitCode}).\n${fs.readFileSync(logPath, "utf8")}`);
    }
    await sleep(125);
  }
  await waitExit(proc, "SIGKILL");
  throw new Error(`kageha-loop did not write ready file.\n${fs.readFileSync(logPath, "utf8")}`);
}

async function startMockGateway() {
  const sent = [];
  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (chunk) => (raw += chunk));
    req.on("end", () => {
      let body = null;
      try {
        body = JSON.parse(raw);
      } catch {}
      sent.push({ method: req.method, url: req.url, body });
      res.writeHead(200, { "content-type": "application/json" });
      if (req.url?.includes("/sendMessage")) {
        res.end(JSON.stringify({ ok: true, result: { message_id: 9000 + sent.length } }));
      } else {
        res.end(JSON.stringify({ id: `linq-msg-${sent.length}`, chat_id: "chat-e2e-linq" }));
      }
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  return { server, url: `http://127.0.0.1:${port}`, sent };
}

function signLinq(secret, ts, bodyStr) {
  return crypto.createHmac("sha256", secret).update(`${ts}.${bodyStr}`).digest("hex");
}
const signToken = (secret, domain, raw) => {
  const hex = Buffer.from(raw, "utf8").toString("hex");
  return `${hex}.${crypto.createHmac("sha256", secret).update(`${domain}${hex}`).digest("hex")}`;
};
const signHandoffToken = (s, t, sid, thr, ttl = 300_000) => signToken(s, "handoff:", `${t}|${sid}|${thr}|${Date.now() + ttl}`);
const signSecretHandoffToken = (s, t, sid, thr, id, ttl = 300_000) => signToken(s, "secret-handoff:", `${t}|${sid}|${thr}|${id}|${crypto.randomBytes(16).toString("hex")}|${Date.now() + ttl}`);

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "yori-live-e2e-"));
const procs = [];
let mockGw = null;

try {
  // =========================================================================
  // PHASE A: Single-owner zero-ceremony auto-spawn & core Desk/Kageha checks
  // =========================================================================
  const dirA = path.join(tmp, "phase-a");
  const dataA = path.join(dirA, "data");
  const wsA = path.join(dataA, "workspace");
  fs.mkdirSync(wsA, { recursive: true });
  fs.mkdirSync(path.join(dirA, "kageha-home"), { recursive: true });
  const logA = path.join(dirA, "yori.log");
  const baseA = `http://127.0.0.1:${PORT_A}`;
  const envA = {
    ...process.env,
    YORI_BIND: `127.0.0.1:${PORT_A}`,
    YORI_DATA_DIR: dataA,
    YORI_PUBLIC_URL: baseA,
    YORI_TIMEZONE: "America/Toronto",
    YORI_QUIET_START_HOUR: "0",
    YORI_QUIET_END_HOUR: "0",
    KAGEHA_WORKSPACE: wsA,
    KAGEHA_HOME: path.join(dirA, "kageha-home"),
    KAGEHA_BIN,
  };
  if (RESOURCE_DIR) envA.KAGEHA_RESOURCE_DIR = RESOURCE_DIR;

  const procA = spawn(YORI_BIN, ["serve"], { env: envA, stdio: ["ignore", "pipe", "pipe"] });
  procs.push(procA);
  const logStreamA = fs.createWriteStream(logA);
  procA.stdout.pipe(logStreamA);
  procA.stderr.pipe(logStreamA);

  const clientA = makeClient(baseA);
  const healthA = await waitHealthy(clientA, logA);
  console.log("PASS | [A1] Boot & auto-spawn kageha-loop:", JSON.stringify(healthA));

  assert.equal((await clientA.post("/api/auth/local", {})).status, 200);

  // A2. Owner Profile secret rejection + valid save + optimistic revision conflict
  const badProf = await clientA.put("/api/desk/profile", { notes: "password = SECRET-E2E-CANARY-7711" });
  assert.ok(badProf.status >= 400 && !badProf.text.includes("SECRET-E2E-CANARY-7711"));
  assert.equal((await clientA.put("/api/desk/profile", { name: "Alex", timezone: "America/Toronto", communication: "Concise bullet points", notes: "Vegetarian; prefers window seats" })).status, 200);
  const loadedProf = await clientA.api("/api/desk/profile");
  assert.ok(loadedProf.status === 200 && loadedProf.json?.profile?.name === "Alex" && /window seats/i.test(loadedProf.json?.profile?.notes || ""));
  const staleProf = await clientA.put("/api/desk/profile", { name: "StaleWrite", expected_revision: 0 });
  assert.equal(staleProf.status, 409, `expected 409 on stale revision, got ${staleProf.status}: ${staleProf.text}`);
  console.log("PASS | [A2] Owner Profile secret guard, save & 409 optimistic concurrency");

  // A3. Capabilities & strict proxy allowlists (sessions / allowance mutation / voice mutation blocked)
  const intg = await clientA.api("/api/desk/integrations");
  assert.ok(intg.status === 200 && intg.json?.providers?.gmail !== undefined && intg.json?.models !== undefined);
  const setup = await clientA.api("/api/desk/kageha/provider-setup");
  assert.ok(setup.status === 200 && setup.json?.ok === true && Array.isArray(setup.json?.models));
  assert.equal((await clientA.api("/api/desk/kageha/sessions")).status, 403);
  assert.equal((await clientA.post("/api/desk/kageha/allowance", {})).status, 403);
  assert.equal((await clientA.post("/api/desk/kageha/voice/calls", {})).status, 403);
  const caps = (await clientA.api("/api/desk/kageha/meta")).json?.capabilities;
  for (const k of ["request_lookup", "replay_protection", "saved_turns", "provider_boundary_allowance", "allowance_resume", "carrier_verified_takeover"]) {
    assert.equal(caps?.[k], true, `missing capability ${k}`);
  }
  assert.ok(typeof caps?.voice_media_streams === "boolean" && caps?.schedule_time_unit === "seconds");
  console.log("PASS | [A3] Kageha capabilities & strict Desk proxy guardrails");

  // A4. Multipart file upload -> download -> delete
  const form = new FormData();
  form.append("file", new Blob(["hello from yori e2e"], { type: "text/plain" }), "note.txt");
  const up = await clientA.api("/api/desk/files", { method: "POST", body: form });
  assert.equal(up.status, 200);
  const ftok = up.json.files[0].token;
  const dl = await clientA.api(`/api/desk/files/${ftok}`);
  assert.ok(dl.status === 200 && dl.text === "hello from yori e2e");
  assert.equal((await clientA.api(`/api/desk/files/${ftok}`, { method: "DELETE" })).status, 200);
  console.log("PASS | [A4] Files upload / download / delete");

  // A5. Deterministic controls, Desk client_send_id dedupe, PWA & usage endpoint
  const ctrl1 = await clientA.post("/api/desk/send", { text: "status", client_send_id: "e2e-status-1" });
  assert.ok(ctrl1.status === 200 && /All clear|Active topics/i.test(ctrl1.json.reply));
  const ctrl1Dup = await clientA.post("/api/desk/send", { text: "status", client_send_id: "e2e-status-1" });
  assert.ok(ctrl1Dup.status === 200 && ctrl1Dup.json.reply === ctrl1.json.reply);
  const desk = await clientA.api("/desk/");
  assert.ok(desk.status === 200 && /Yori — (Owner|Personal) Desk/.test(desk.text));
  assert.equal((await clientA.api("/api/desk/usage?days=7")).status, 200);
  console.log("PASS | [A5] Controls, dedupe, embedded PWA & usage report");

  // A6. Optional live LLM recall (opt-in via YORI_E2E_LIVE_LLM=1 so CI/local runs stay deterministic & zero-token)
  if (process.env.YORI_E2E_LIVE_LLM === "1" && (intg.json.models?.ready?.length || 0) > 0) {
    const turn = await clientA.post("/api/desk/send", { text: "Do not ask questions. Reply in 2 short bullets stating my saved flight seat and lunch preference from my owner profile." });
    assert.ok(turn.status === 200 && /window/i.test(turn.json.reply) && /vegetarian/i.test(turn.json.reply));
    console.log("PASS | [A6] Live LLM Owner Profile recall:", turn.json.reply.replace(/\n/g, " | "));
  } else {
    console.log("SKIP | [A6] Live LLM turn (set YORI_E2E_LIVE_LLM=1 to include live model recall)");
  }

  await waitExit(procA, "SIGTERM");

  // =========================================================================
  // PHASE B: Paired Kageha contract, two-channel verification & SIGKILL crash recovery
  // =========================================================================
  const dirB = path.join(tmp, "phase-b");
  const dataB = path.join(dirB, "data");
  fs.mkdirSync(dataB, { recursive: true });
  const dbPathB = path.join(dataB, "yori.sqlite");
  const logB = path.join(dirB, "yori.log");
  const baseB = `http://127.0.0.1:${PORT_B}`;

  mockGw = await startMockGateway();
  const kag = await spawnStandaloneKageha(path.join(dirB, "kageha"));
  procs.push(kag.proc);

  const kagApi = async (p, opts = {}) => {
    const res = await fetch(`${kag.url}${p}`, { ...opts, headers: { authorization: `Bearer ${kag.token}`, "content-type": "application/json", ...(opts.headers || {}) } });
    const text = await res.text();
    let json = null;
    try { json = JSON.parse(text); } catch {}
    return { status: res.status, json, text };
  };
  const postKag = (p, body) => kagApi(p, { method: "POST", body: JSON.stringify(body) });

  const linqSecret = "e2e-linq-webhook-secret";
  const tgSecret = "e2e-tg-webhook-secret";
  const envB = {
    ...process.env,
    YORI_BIND: `127.0.0.1:${PORT_B}`,
    YORI_DATA_DIR: dataB,
    YORI_PUBLIC_URL: baseB,
    YORI_TIMEZONE: "America/Toronto",
    YORI_QUIET_START_HOUR: "0",
    YORI_QUIET_END_HOUR: "0",
    KAGEHA_URL: kag.url,
    KAGEHA_TOKEN: kag.token,
    LINQ_API_TOKEN: "e2e-linq-token",
    LINQ_API_BASE: mockGw.url,
    LINQ_FROM_NUMBER: "+12055550100",
    LINQ_ALLOWED_SENDERS: "+15550001111",
    LINQ_WEBHOOK_SECRET: linqSecret,
    TELEGRAM_BOT_TOKEN: "123456:e2e-bot-token",
    TELEGRAM_API_BASE: mockGw.url,
    TELEGRAM_WEBHOOK_SECRET: tgSecret,
  };

  const spawnYoriB = () => {
    const p = spawn(YORI_BIN, ["serve"], { env: envB, stdio: ["ignore", "pipe", "pipe"] });
    procs.push(p);
    const ls = fs.createWriteStream(logB, { flags: "a" });
    p.stdout.pipe(ls);
    p.stderr.pipe(ls);
    return p;
  };

  let procB = spawnYoriB();
  const clientB = makeClient(baseB);
  const postDesk = (p, body) => clientB.post(p, body);
  await waitHealthy(clientB, logB);
  assert.equal((await postDesk("/api/auth/local", {})).status, 200);
  console.log("PASS | [B1] Paired standalone kageha-loop + Yori boot");

  // B2. Real Kageha rejected admission receipt + 409 payload_conflict + SIGKILL recovery (0 fake replies!)
  const sessRej = await postKag("/api/sessions", { persona_id: "main" });
  const rejSid = sessRej.json?.session_id || sessRej.json?.id;
  assert.ok(sessRej.status === 200 && rejSid, `expected session_id from Kageha, got ${sessRej.text}`);
  const rejReqId = "e2e-rej-req-1";
  const chatRej = await postKag("/api/chat/stream", {
    session_id: rejSid, client_request_id: rejReqId, model: "nonexistent/e2e-rejected-model",
    message: "Force deterministic Kageha admission rejection", event_stream: "session",
  });
  assert.ok(chatRej.status >= 400, `expected rejection for invalid model, got ${chatRej.status}: ${chatRej.text}`);
  const realReceipt = await kagApi(`/api/sessions/${rejSid}/requests/${rejReqId}`);
  assert.ok(realReceipt.status === 200 && realReceipt.json?.receipt?.state === "rejected", `expected rejected receipt: ${realReceipt.text}`);

  // Seed an `uncertain` inbound_request pointing at that real Kageha rejected receipt
  const nowMs = Date.now();
  sqlExec(dbPathB, `INSERT INTO threads(id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, last_event_seq, updated_at)
     VALUES ('thr_rej', 'default', 'desk', 'owner', '${rejSid}', 'Rejected Turn', 'working', 0, ${nowMs});
     INSERT INTO inbound_requests(id, tenant_id, channel_id, provider_account, peer_id, client_request_id, thread_id, kageha_session_id, raw_text, admission_state, next_check_at, received_at, created_at, updated_at)
     VALUES ('req_e2e_rej', 'default', 'desk', '', 'owner', '${rejReqId}', 'thr_rej', '${rejSid}', 'test', 'uncertain', 0, ${nowMs}, ${nowMs}, ${nowMs});`);

  // B2. Verify TWO real external channels (Channel 1 = Linq iMessage, Channel 2 = Telegram)
  const chLinq = await postDesk("/api/desk/links/challenge", { channel_id: "linq", peer_id: "+15550001111" });
  assert.equal(chLinq.status, 200);
  const linqHookBody = JSON.stringify({
    event_type: "message.received", event_id: "evt-linq-verify-1",
    data: { chat_id: "chat-uuid-linq-1", sender_handle: { handle: "+15550001111" }, to: "+12055550100", parts: [{ type: "text", value: `verify ${chLinq.json.code}` }] },
  });
  const tsNow = String(Math.floor(Date.now() / 1000));
  assert.equal((await fetch(`${baseB}/hooks/linq`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-webhook-timestamp": tsNow, "x-webhook-signature": signLinq(linqSecret, tsNow, linqHookBody) },
    body: linqHookBody,
  })).status, 200);

  const chTg = await postDesk("/api/desk/links/challenge", { channel_id: "telegram", peer_id: "990011" });
  assert.equal(chTg.status, 200);
  const telegramUpdate = (update_id, message_id, content) => fetch(`${baseB}/hooks/telegram`, {
    method: "POST",
    headers: { "content-type": "application/json", "x-telegram-bot-api-secret-token": tgSecret },
    body: JSON.stringify({ update_id, message: { message_id, chat: { id: 990011, type: "private" }, from: { id: 990011 }, ...content } }),
  });
  assert.equal((await telegramUpdate(7001, 101, { text: `verify ${chTg.json.code}` })).status, 200);

  // Wait briefly for verified links to activate
  let ovLinks = [];
  for (let i = 0; i < 20; i++) {
    const ov = await clientB.api("/api/desk/overview");
    ovLinks = (ov.json?.links || []).filter((l) => l.status === "active");
    if (ovLinks.length >= 2) break;
    await sleep(150);
  }
  assert.ok(ovLinks.some((l) => l.channel_id === "linq"), "Linq verified link missing");
  assert.ok(ovLinks.some((l) => l.channel_id === "telegram"), "Telegram verified link missing");
  console.log("PASS | [B2] Two verified external channels linked (Linq iMessage + Telegram)");

  // B3 and B12. Only a missing route selects the new contract. Older POST-only routes may return 405.
  async function legacyVoice(stage) {
    const probe = await kagApi("/api/voice/calls");
    if (probe.status !== 404) {
      assert.ok(probe.status === 200 || probe.status === 405, `voice probe failed: ${probe.status}`);
      return true;
    }
    console.log(`SKIP | [${stage}] Legacy /api/voice/calls removed in Kageha`);
    for (const path of ["work-inbox", "continuity/memory", "eval/summary"]) {
      const result = await clientB.api(`/api/desk/kageha/${path}`);
      assert.equal(result.status, 200, `[${stage}] Desk proxy ${path} returned ${result.status}`);
    }
    return false;
  }

  let callId;
  if (await legacyVoice("B3")) {
    const vc = await clientB.api("/api/desk/voice/calls", {
      method: "POST",
      body: JSON.stringify({
        destination: "+15551230000",
        counterparty: "Harbor Hotel",
        purpose: "Confirm late checkout under $30",
        spending_ceiling_cents: 3000,
        currency: "USD",
        dial: false,
      }),
    });
    assert.equal(vc.status, 200, `voice call creation failed: ${vc.text}`);
    callId = vc.json?.call?.id;
    assert.ok(callId, `expected voice call id: ${vc.text}`);
    assert.equal(vc.json?.call?.spending_ceiling_cents, 3000, "Kageha must store spending_ceiling_cents=3000");

    // Unverified phone + forged owner_leg_verified must be rejected with 403!
    const badTakeover = await clientB.api(`/api/desk/voice/calls/${callId}/takeover`, {
      method: "POST",
      body: JSON.stringify({ owner_phone: "+19998887777", owner_leg_verified: true }),
    });
    assert.equal(badTakeover.status, 403, `expected 403 for unverified takeover phone, got ${badTakeover.status}`);
    console.log("PASS | [B3] Real Kageha voice ceiling=3000 & fail-closed takeover verification");
  }

  // B5. Browser handoff honesty against real Kageha + burn persistence across SIGKILL!
  const authSecret = fs.readFileSync(path.join(dataB, "auth.secret"), "utf8").trim();
  const handoffTok = signHandoffToken(authSecret, "default", rejSid, "thr_rej");
  const hPage = await fetch(`${baseB}/handoff/${handoffTok}`);
  assert.equal(hPage.status, 200);
  assert.match(await hPage.text(), /<canvas id="view"/);
  // Real Kageha has no active browser lease on rejSid -> /done must return 502 and NOT burn token!
  const hDoneFail = await fetch(`${baseB}/handoff/${handoffTok}/done`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: "{}",
  });
  assert.equal(hDoneFail.status, 502, `expected 502 when Kageha has no browser lease, got ${hDoneFail.status}`);
  assert.equal((await fetch(`${baseB}/handoff/${handoffTok}`)).status, 200, "failed lease return must not burn token");

  // Mark a separate handoff token completed in DB to verify burn persists across SIGKILL
  const burnedTok = signHandoffToken(authSecret, "default", rejSid, "thr_rej");
  const burnedHash = crypto.createHash("sha256").update(burnedTok).digest("hex");
  sqlExec(
    dbPathB,
    `INSERT INTO kv_state(tenant_id, ns, k, val_text, val_int, expires_at, updated_at) VALUES ('default', 'handoff_burn', '${burnedHash}', 'completed', 0, 0, ${nowMs});`
  );

  // B6. Seed Application (2 simultaneous waiting approvals) + Product Video + Orphaned `sending` Outbox, then SIGKILL Yori!
  const sessApp = (await kagApi("/api/sessions", { method: "POST", body: JSON.stringify({ persona_id: "main" }) })).json;
  const sessVid = (await kagApi("/api/sessions", { method: "POST", body: JSON.stringify({ persona_id: "main" }) })).json;
  const appSid = sessApp.session_id || sessApp.id;
  const vidSid = sessVid.session_id || sessVid.id;

  sqlExec(
    dbPathB,
    `INSERT INTO threads(id, tenant_id, channel_id, peer_id, kageha_session_id, title, state, waiting_for, last_turn_id, last_event_seq, updated_at)
     VALUES
       ('thr_app', 'default', 'linq', 'chat-uuid-linq-1', '${appSid}', 'Job Application — Senior Engineer', 'paused', NULL, 'turn_app_1', 12, ${nowMs}),
       ('thr_vid', 'default', 'linq', 'chat-uuid-linq-1', '${vidSid}', 'Product Video — Matcha Launch', 'working', NULL, 'turn_vid_1', 4, ${nowMs});
     INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, dedupe_key, body, media_json, status, delivery_state, attempts, next_attempt_at, created_at)
     VALUES ('out_orphan_1', 'default', 'linq', 'chat-uuid-linq-1', 'thr_app', 'reply', 'orphan-e2e-1', 'Application submitted — confirming', '[]', 'sending', 'sending', 1, ${nowMs}, ${nowMs});`
  );

  const gwCountBeforeCrash = mockGw.sent.length;

  // HARD CRASH Yori with SIGKILL while Kageha remains alive!
  await waitExit(procB, "SIGKILL");
  procB = spawnYoriB();
  clientB.resetCookie();
  await waitHealthy(clientB, logB);
  assert.equal((await clientB.api("/api/auth/local", { method: "POST", body: "{}" })).status, 200);

  // Give startup recovery loop a moment to reconcile `req_e2e_rej` against real Kageha
  let rejState = "";
  for (let i = 0; i < 30; i++) {
    rejState = sqlExec(dbPathB, "SELECT admission_state || '|' || COALESCE(result_status,'') FROM inbound_requests WHERE id='req_e2e_rej';");
    if (rejState === "rejected|rejected") break;
    await sleep(200);
  }
  assert.equal(rejState, "rejected|rejected", `expected real Kageha rejected receipt reconciliation, got '${rejState}'`);
  assert.equal(
    sqlExec(dbPathB, "SELECT state FROM threads WHERE id='thr_rej';"),
    "active",
    "rejected receipt must clear thread state from working back to active"
  );
  assert.equal(
    sqlExec(dbPathB, "SELECT COUNT(*) FROM outbox WHERE thread_id='thr_rej';"),
    "0",
    "rejected receipt must produce 0 outbox messages"
  );
  console.log("PASS | [B4] SIGKILL recovery reconciled real Kageha rejected receipt, cleared thread state & emitted 0 fake replies");

  // Verify orphaned `sending` outbox row was reconciled to `unconfirmed` and NEVER resent!
  const orphanState = sqlExec(dbPathB, "SELECT status || '|' || delivery_state FROM outbox WHERE id='out_orphan_1';");
  assert.equal(orphanState, "unconfirmed|unconfirmed", `expected unconfirmed orphan reconciliation, got '${orphanState}'`);
  const resentOrphans = mockGw.sent.slice(gwCountBeforeCrash).filter((r) => JSON.stringify(r.body).includes("Application submitted"));
  assert.equal(resentOrphans.length, 0, "orphaned sending outbox row must NEVER be resent automatically");
  console.log("PASS | [B5] Crash-between-send-and-receipt reconciled to unconfirmed without duplicate send");

  // Verify burned handoff token survived SIGKILL restart (410 Gone)
  assert.equal((await fetch(`${baseB}/handoff/${burnedTok}`)).status, 410);
  console.log("PASS | [B6] Burned browser handoff token persists across SIGKILL restart (410 Gone)");

  // Cross-channel next-morning check from Channel 2 (Telegram): `status` must account for BOTH Application & Video tasks!
  const tgStatusRes = await telegramUpdate(7002, 102, { text: "status" });
  assert.equal(tgStatusRes.status, 200);
  let statusReply = "";
  for (let i = 0; i < 30; i++) {
    const out = sqlExec(
      dbPathB,
      "SELECT body FROM outbox WHERE channel_id='telegram' AND peer_id='990011' AND body NOT LIKE '%verified%' ORDER BY created_at DESC LIMIT 1;"
    );
    if (out) {
      statusReply = out;
      break;
    }
    await sleep(150);
  }
  assert.match(statusReply, /Job Application/i, `Telegram status missed Application task: ${statusReply}`);
  assert.match(statusReply, /Product Video/i, `Telegram status missed Product Video task: ${statusReply}`);
  console.log("PASS | [B7] Cross-channel Telegram status after SIGKILL accounts for both Application & Video tasks");

  // Two simultaneous approvals: stale duplicate decision ID wakes NEITHER; exact decision stays isolated
  const nowB8 = Date.now();
  sqlExec(
    dbPathB,
    `UPDATE threads SET state='waiting', waiting_for='approval:appr_job_1' WHERE id='thr_app';
     INSERT INTO inbound_requests(id, tenant_id, channel_id, provider_account, peer_id, client_request_id, thread_id, kageha_session_id, turn_id, raw_text, admission_state, waiting_for, waiting_id, lease_generation, last_event_seq, next_check_at, received_at, created_at, updated_at)
     VALUES
       ('req_app_1', 'default', 'linq', '+12055550100', 'chat-uuid-linq-1', 'cr-app-1', 'thr_app', '${appSid}', 'turn_app_1', 'submit job application', 'waiting', 'approval:appr_job_1', 'appr_job_1', 2, 10, ${nowB8 + 3600000}, ${nowB8}, ${nowB8}, ${nowB8}),
       ('req_app_2', 'default', 'linq', '+12055550100', 'chat-uuid-linq-1', 'cr-app-2', 'thr_app', '${appSid}', 'turn_app_2', 'send cover letter email', 'waiting', 'approval:appr_job_2', 'appr_job_2', 5, 12, ${nowB8 + 3600000}, ${nowB8}, ${nowB8}, ${nowB8});
     INSERT INTO pending_decisions(id, tenant_id, request_id, thread_id, kageha_session_id, turn_id, kind, decision_id, detail, status, created_at, updated_at)
     VALUES
       ('pd_1', 'default', 'req_app_1', 'thr_app', '${appSid}', 'turn_app_1', 'approval', 'appr_job_1', 'Submit application once', 'pending', ${nowB8}, ${nowB8}),
       ('pd_2', 'default', 'req_app_2', 'thr_app', '${appSid}', 'turn_app_2', 'approval', 'appr_job_2', 'Send follow-up email', 'pending', ${nowB8}, ${nowB8});`
  );
  const staleDec = await clientB.api("/api/desk/approve", {
    method: "POST",
    body: JSON.stringify({ approval_id: "appr_stale", decision: "approve", session_id: appSid, thread_id: "thr_app" }),
  });
  // Kageha rejects unknown approval_id (502/404), and BOTH waiting requests must remain untouched!
  assert.ok(staleDec.status >= 400);
  assert.equal(
    sqlExec(dbPathB, "SELECT admission_state || '|' || lease_generation FROM inbound_requests WHERE id='req_app_1';"),
    "waiting|2"
  );
  assert.equal(
    sqlExec(dbPathB, "SELECT admission_state || '|' || lease_generation FROM inbound_requests WHERE id='req_app_2';"),
    "waiting|5"
  );
  console.log("PASS | [B8] Two simultaneous waiting approvals resist stale/wrong decision IDs");

  // Revoking Channel 1 (Linq) holds queued sends for Channel 1 immediately
  const linqLink = ovLinks.find((l) => l.channel_id === "linq");
  sqlExec(
    dbPathB,
    `INSERT INTO outbox(id, tenant_id, channel_id, peer_id, thread_id, category, body, media_json, status, delivery_state, destination_link_id, attempts, next_attempt_at, created_at)
     VALUES ('out_linq_hold', 'default', 'linq', 'chat-uuid-linq-1', 'thr_app', 'reminder', 'Follow up tomorrow', '[]', 'queued', 'queued', '${linqLink.id}', 0, ${nowMs + 600000}, ${nowMs});`
  );
  const revRes = await clientB.api(`/api/desk/links/${linqLink.id}/revoke`, { method: "POST", body: "{}" });
  assert.equal(revRes.status, 200);
  assert.equal(
    sqlExec(dbPathB, "SELECT delivery_state FROM outbox WHERE id='out_linq_hold';"),
    "held",
    "revoking verified channel must hold its queued sends immediately"
  );
  console.log("PASS | [B9] Revoking verified Linq link immediately holds queued outbound sends");

  // B10. P1 live contracts: Monitoring run_now telemetry, Standing Rule activate/revoke, Telegram voice intake
  assert.equal((await clientB.api("/api/desk/kageha/monitoring", { method: "POST", body: JSON.stringify({ source_kind: "email", account_id: "primary", enabled: true, cadence_secs: 300, run_now: true }) })).status, 200);
  const monList = await clientB.api("/api/desk/kageha/monitoring");
  const emailMon = (monList.json?.monitors || []).find((m) => m.source_kind === "email" && m.account_id === "primary");
  assert.ok(emailMon?.enabled && emailMon.last_checked_at > 0 && emailMon.next_check_at > emailMon.last_checked_at && emailMon.last_result === "error" && emailMon.last_error, `bad monitor telemetry: ${monList.text}`);
  assert.equal((await clientB.api("/api/desk/kageha/monitoring", { method: "POST", body: JSON.stringify({ source_kind: "email", account_id: "primary", enabled: false, cadence_secs: 300 }) })).status, 200);

  const grantCreate = await clientB.api("/api/desk/kageha/grants", {
    method: "POST",
    body: JSON.stringify({ action: "gmail.send", account: "primary", recipient: "supplier@example.com", max_per_action_cents: 3000, currency: "USD", permitted_facts: ["available meeting times"], owner_confirmed: true }),
  });
  const grantId = grantCreate.json?.grant?.id;
  assert.ok(grantCreate.status === 200 && grantId, `grant create failed: ${grantCreate.text}`);
  assert.equal((await clientB.api(`/api/desk/kageha/grants/${encodeURIComponent(grantId)}/revoke`, { method: "POST", body: "{}" })).status, 200);

  const tgVoiceRes = await telegramUpdate(7003, 103, {
    voice: { file_id: "e2e_voice_fid_1", mime_type: "audio/ogg", duration: 6, file_size: 8192 },
  });
  assert.equal(tgVoiceRes.status, 200);
  let voiceMedia = "";
  for (let i = 0; i < 20 && !voiceMedia; i++) {
    voiceMedia = sqlExec(dbPathB, "SELECT media_json FROM inbound_requests WHERE channel_id='telegram' AND provider_event_id='upd:7003' LIMIT 1;");
    if (!voiceMedia) await sleep(100);
  }
  assert.ok(/e2e_voice_fid_1/.test(voiceMedia) && /audio\/ogg/.test(voiceMedia), `expected durable voice media_json, got: ${voiceMedia}`);
  // Let upd:7003 settle before B11 attaches the mock provider so its background turn cannot race with B11 allowance metering.
  for (let i = 0; i < 40; i++) {
    const st = sqlExec(dbPathB, "SELECT admission_state FROM inbound_requests WHERE channel_id='telegram' AND provider_event_id='upd:7003' LIMIT 1;");
    if (st && !["received", "routing", "submitting", "accepted"].includes(st)) break;
    await sleep(100);
  }
  console.log("PASS | [B10] Monitoring telemetry (run_now), Standing Rule activate/revoke & Telegram voice-note intake");

  // B11. Real M4 Managed Allowance: Mock Provider Turn -> Metering -> Depletion Notice -> Explicit Owner Consent
  let mockLlmHits = 0;
  const mockLlm = http.createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      mockLlmHits += 1;
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        id: `chatcmpl-e2e-${mockLlmHits}`, object: "chat.completion", created: Math.floor(Date.now() / 1000), model: "e2e-mock-model",
        choices: [{ index: 0, message: { role: "assistant", content: "Confirmed hotel checkout checklist: verify fee cap and confirmation number." }, finish_reason: "stop" }],
        usage: { prompt_tokens: 120, completion_tokens: 24, total_tokens: 144 },
      }));
    });
  });
  await new Promise((r) => mockLlm.listen(0, "127.0.0.1", r));
  const connProv = await postKag("/api/provider-setup/connect", {
    provider_name: "e2emock", base_url: `http://127.0.0.1:${mockLlm.address().port}/v1`, protocol: "openai_compat", api_key: "e2e-mock-api-key", model: "e2e-mock-model",
  });
  assert.equal(connProv.status, 200, `mock provider connect failed: ${connProv.text}`);
  const mockModelId = connProv.json?.id || "e2emock/e2e-mock-model";

  assert.equal((await postKag("/api/allowance", { currency: "USD", limit_cents: 5, personal_fallback_consent: false })).status, 200);
  assert.equal((await clientB.api("/api/desk/allowance")).json?.allowance?.remaining_cents, 5);
  const skSess = (await postKag("/api/sessions", { persona_id: "main" })).json;
  const skSid = skSess.session_id || skSess.id;
  const realTurn1 = await postKag("/api/chat/send", { session_id: skSid, client_request_id: "req-verified-skill-1", message: "Summarize hotel late checkout checklist", model: mockModelId });
  assert.ok(realTurn1.status === 200 && mockLlmHits >= 1, `first real metered turn failed: ${realTurn1.text}`);
  const alwAfter1 = (await clientB.api("/api/desk/allowance")).json?.allowance;
  assert.ok((alwAfter1?.settled_cents || 0) >= 1, `expected >= 1 settled cent: ${JSON.stringify(alwAfter1)}`);
  if ((alwAfter1?.remaining_cents || 0) > 0) {
    assert.equal((await postKag("/api/allowance", { currency: "USD", limit_cents: alwAfter1.settled_cents, personal_fallback_consent: false })).status, 200);
  }
  const hitsBeforeBlocked = mockLlmHits;
  const blockedTurn = await postKag("/api/chat/send", { session_id: skSid, client_request_id: "req-alw-blocked-2", message: "Run a second turn past allowance", model: mockModelId });
  assert.equal(mockLlmHits, hitsBeforeBlocked, "depleted allowance must block provider invocation");
  assert.equal(blockedTurn.json?.failure_code, "allowance_depleted", `expected allowance_depleted: ${blockedTurn.text}`);
  const depNotifs = ((await kagApi("/api/notifications")).json?.notifications || []).filter((n) => n.kind === "allowance_depleted");
  assert.equal(depNotifs.length, 1, `expected 1 allowance_depleted notification, got ${depNotifs.length}`);
  const consentRes = await postDesk("/api/desk/allowance/consent", { personal_fallback_consent: true });
  assert.ok(consentRes.status === 200 && consentRes.json?.allowance?.personal_fallback_consent === true && (consentRes.json?.allowance?.resumed_count || 0) >= 1);
  const unblockedTurn = await postKag("/api/chat/send", { session_id: skSid, client_request_id: "req-alw-unblocked-3", message: "Now continue with consent", model: mockModelId });
  assert.ok(unblockedTurn.status === 200 && mockLlmHits > hitsBeforeBlocked, "consented owner_paid fallback must execute provider turn");
  mockLlm.close();
  console.log("PASS | [B11] Real M4 provider-boundary metering, depletion block, 1x notice & explicit owner fallback consent");

  // B12. Real M5 Voice Hold -> Terms-Checked Desk Approval -> Transfer-Pending -> Verified Takeover -> Return Control
  if (await legacyVoice("B12")) {
    const offRes = await postKag(`/api/voice/calls/${callId}/offer`, { amount_cents: 4500, currency: "USD", terms_digest: "e2e-hotel-45", description: "$45 late checkout", ttl_secs: 180 });
    assert.ok(offRes.status === 200 && offRes.json?.call?.call_status === "on_hold_for_owner" && offRes.json?.call?.pending_offer?.terms_digest === "e2e-hotel-45");
    assert.equal((await postKag(`/api/voice/calls/${callId}/speak`, { text: "Hold violation" })).status, 409);
    const offId = offRes.json?.offer_id;
    assert.equal((await postDesk(`/api/desk/voice/calls/${callId}/offers/${offId}/decide`, { approved: true, terms_digest: "stale-terms" })).status, 409);
    const decOk = await postDesk(`/api/desk/voice/calls/${callId}/offers/${offId}/decide`, { approved: true, terms_digest: "e2e-hotel-45" });
    assert.ok(decOk.status === 200 && decOk.json?.call?.agreement_status === "approved" && decOk.json?.call?.external_action_status === "none");
    assert.equal((await postKag(`/api/voice/calls/${callId}/transfer-pending`, {})).json?.call?.yori_silenced, true);
    assert.equal((await postDesk(`/api/desk/voice/calls/${callId}/return-control`, {})).status, 409);
    assert.equal((await postKag(`/api/voice/calls/${callId}/event`, { event_id: "e2e-stale-conn", kind: "connected" })).json?.call?.call_status, "transfer_pending");
    assert.equal((await postKag(`/api/voice/calls/${callId}/takeover`, { owner_leg_verified: true })).json?.call?.call_status, "bridged_owner");
    assert.equal((await postDesk(`/api/desk/voice/calls/${callId}/return-control`, {})).json?.call?.speaking_authority, "assistant");
    console.log("PASS | [B12] Real M5 voice hold, terms-checked Desk offer approval, strict state transitions & return-control");
  }

  // B13. Real M2/M6 Pure-HTTP Skill-Learning Lifecycle, Restart Persistence & Tenant-B Isolation
  await kagApi("/api/owner-profile", { method: "PUT", body: JSON.stringify({ name: "Alex", notes: "Frequent flyer ID FF-992211" }) });
  const learnSkill = (extra) => postKag("/api/extensions/skills", { action: "learn", name: "hotel-checkout-e2e", source_session_id: skSid, ...extra });
  assert.equal((await learnSkill({ source_turn_id: "req-fabricated-999", content: "---\nname: hotel-checkout-e2e\ndescription: Request late checkout\n---\nAsk the front desk politely for a 2 PM checkout and confirm any fee before agreeing.", fixtures: [{ name: "fee", scenario: "Late checkout", must_contain: "confirm any fee" }] })).status, 403);
  assert.ok((await learnSkill({ source_turn_id: "req-verified-skill-1", content: "---\nname: hotel-checkout-e2e\ndescription: Request late checkout\n---\nShare FF-992211 when checking out.", personal_facts: ["FF-992211"], fixtures: [{ name: "c", scenario: "Late checkout", must_contain: "checking out" }] })).status >= 400);
  const skRev1 = await learnSkill({ source_turn_id: "req-verified-skill-1", content: "---\nname: hotel-checkout-e2e\ndescription: Request late checkout\n---\nStep 1: Confirm fee cap.\nStep 2: Record confirmation number.", fixtures: [{ name: "cap", scenario: "Late checkout", expected_steps: ["fee cap", "confirmation number"] }] });
  assert.ok(skRev1.status === 200 && skRev1.json?.revision === 1 && skRev1.json?.fixture_passed === true);
  const skRev2 = await learnSkill({ expected_revision: 1, source_turn_id: "req-verified-skill-1", content: "---\nname: hotel-checkout-e2e\ndescription: Request late checkout v2\n---\nStep 1: Confirm fee cap.\nStep 2: Ask for receipt by email.\nStep 3: Record confirmation number.", fixtures: [{ name: "v2", scenario: "Late checkout", must_contain: "receipt by email" }] });
  assert.ok(skRev2.status === 200 && skRev2.json?.revision === 2);
  assert.equal((await postKag("/api/extensions/skills", { action: "restore_version", name: "hotel-checkout-e2e", expected_revision: 2, target_revision: 1 })).json?.revision, 3);
  assert.ok(((await postKag("/api/extensions/skills", { action: "versions", name: "hotel-checkout-e2e" })).json?.versions || []).length >= 3);

  // B14. Real Wave 2 Engine Pairing: CAS Responsibilities + Factual Supersession + Blind Secret Handoff + Shadow Decisions
  const respCreate = await postKag("/api/responsibilities", { origin_session_id: skSid, title: "Confirm refund", outcome: { target: "receipt" }, depends_on: ["dep-1"] });
  assert.equal(respCreate.status, 200, `responsibility create failed: ${respCreate.text}`);
  const rid = respCreate.json?.responsibility?.id || respCreate.json?.id;
  const rRev = respCreate.json?.responsibility?.revision || respCreate.json?.revision || 1;
  const val1 = await postKag("/api/notifications/validate", { items: [{ id: "notif_live_w2", responsibility_id: rid, revision: rRev }] });
  assert.equal(val1.json?.items?.[0]?.disposition, "valid", `expected valid while open: ${val1.text}`);
  assert.equal((await postKag(`/api/responsibilities/${rid}/transition`, { expected_revision: rRev + 9, state: "resolved" })).status, 409);
  const trOk = await postKag(`/api/responsibilities/${rid}/transition`, { expected_revision: rRev, state: "resolved", outcome: { verified: true } });
  assert.ok(trOk.status === 200 && trOk.json?.revision === rRev + 1, `expected CAS transition ok: ${trOk.text}`);
  const val2 = await postKag("/api/notifications/validate", { items: [{ id: "notif_live_w2", responsibility_id: rid, revision: rRev }] });
  assert.equal(val2.json?.items?.[0]?.disposition, "superseded", `expected superseded after resolve: ${val2.text}`);

  const secCreate = await postKag("/api/secret-handoffs", { session_id: skSid, label: "Hotel PIN", purpose: "Check-in" });
  assert.equal(secCreate.status, 200, `secret-handoff create failed: ${secCreate.text}`);
  const secId = secCreate.json?.challenge_id;
  const secTok = signSecretHandoffToken(authSecret, "default", skSid, "thr_secret_e2e", secId);
  const secGet1 = await fetch(`${baseB}/handoff/secret/${secTok}`);
  assert.ok(secGet1.status === 200 && (await secGet1.text()).includes("Hotel PIN"), "first secret GET must render form");
  assert.equal((await fetch(`${baseB}/handoff/secret/${secTok}`)).status, 200, "second secret GET must remain non-consuming");
  const canary = "CANARY-SECRET-PIN-994182";
  const secPost = await fetch(`${baseB}/handoff/secret/${secTok}`, {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body: `secret=${encodeURIComponent(canary)}`,
  });
  const secPostJson = await secPost.json();
  assert.ok(secPost.status === 200 && secPostJson.consumed === true, `secret redeem failed: ${secPost.status} ${JSON.stringify(secPostJson)}`);
  assert.equal((await fetch(`${baseB}/handoff/secret/${secTok}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ secret: canary }) })).status, 410);
  assert.equal((await fetch(`${baseB}/handoff/secret/${secTok}`)).status, 410);
  const secMetaAfter = await kagApi(`/api/secret-handoffs/${secId}`);
  assert.ok(secMetaAfter.status === 200 && secMetaAfter.json?.consumed === true && !secMetaAfter.text.includes(canary), `kageha meta must be consumed and secret-free: ${secMetaAfter.text}`);
  assert.ok(!fs.readFileSync(dbPathB).includes(canary), "blind secret canary must NEVER appear in Yori SQLite");

  assert.equal((await postKag("/api/grants/shadow-decisions", { approval_id: "ap_w2_1", action: "email_send", account: "default", recipient: "alice@example.com", prediction: "approve", owner_decision: "approve" })).status, 200);
  assert.equal((await postKag("/api/grants/shadow-decisions", { approval_id: "ap_w2_bad", action: "email_send", account: "default", recipient: "alice@example.com", prediction: "bogus" })).status, 400);
  const sugg = await kagApi("/api/grants/suggestions");
  assert.ok(sugg.status === 200 && Array.isArray(sugg.json?.suggestions), `expected suggestions array: ${sugg.text}`);
  console.log("PASS | [B14] Real Wave 2 engine pairing: CAS responsibilities, factual supersession, blind secret handoff (zero Yori plaintext) & shadow decisions");

  await waitExit(kag.proc, "SIGTERM");
  const kagRestarted = await spawnStandaloneKageha(path.join(dirB, "kageha"));
  procs.push(kagRestarted.proc);
  const taList = await (await fetch(`${kagRestarted.url}/api/extensions/skills`, { headers: { authorization: `Bearer ${kagRestarted.token}` } })).json();
  assert.ok((taList.skills || taList.items || []).some((s) => s.name === "hotel-checkout-e2e"), "positive control: Tenant A skill must persist across restart");
  const versAfter = await (await fetch(`${kagRestarted.url}/api/extensions/skills`, { method: "POST", headers: { authorization: `Bearer ${kagRestarted.token}`, "content-type": "application/json" }, body: JSON.stringify({ action: "versions", name: "hotel-checkout-e2e" }) })).json();
  assert.ok((versAfter.versions || []).length >= 3, "learned skill version history must persist across restart");

  const kagTenantB = await spawnStandaloneKageha(path.join(tmp, "kageha-tenant-b"));
  procs.push(kagTenantB.proc);
  const tbResp = await fetch(`${kagTenantB.url}/api/extensions/skills`, { headers: { authorization: `Bearer ${kagTenantB.token}` } });
  const tbArr = ((await tbResp.json()).skills || []);
  assert.ok(tbResp.status === 200 && Array.isArray(tbArr) && !tbArr.some((s) => s.name === "hotel-checkout-e2e"), "Tenant A skill must never appear in Tenant B");
  console.log("PASS | [B13] Real M2/M6 pure-HTTP skill-learning lifecycle, safety guards, version restore, restart persistence & Tenant-B isolation");

  console.log("\nALL PAIRED YORI x KAGEHA LIVE E2E & CRASH-RECOVERY CHECKS PASSED!");
} finally {
  for (const p of procs) {
    await waitExit(p, "SIGTERM");
  }
  if (mockGw) {
    mockGw.server.close();
  }
  fs.rmSync(tmp, { recursive: true, force: true });
}
