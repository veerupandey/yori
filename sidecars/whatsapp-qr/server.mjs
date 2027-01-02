import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import makeWASocket, {
  DisconnectReason,
  downloadMediaMessage,
  fetchLatestBaileysVersion,
  useMultiFileAuthState,
} from "@whiskeysockets/baileys";
import QRCode from "qrcode";

const PORT = Number(process.env.YORI_WHATSAPP_QR_PORT || 4143);
const YORI_URL = (process.env.YORI_URL || "http://127.0.0.1:4141").replace(/\/+$/, "");
const SECRET = process.env.YORI_WHATSAPP_QR_SECRET || "";
const AUTH_DIR = process.env.YORI_WHATSAPP_AUTH_DIR || path.resolve("./auth_info");
const ALLOW_SELF = ["1", "true", "yes"].includes(String(process.env.YORI_WHATSAPP_ALLOW_SELF || "1").toLowerCase());

let sock = null;
let state = { connected: false, qrDataUrl: null, me: null, allowSelf: ALLOW_SELF, lastError: null };
const sentIds = new Map();

function rememberSent(id) {
  if (!id) return;
  const now = Date.now();
  sentIds.set(id, now);
  for (const [k, ts] of sentIds) {
    if (now - ts > 120_000) sentIds.delete(k);
  }
}

function normJid(jid) {
  return String(jid || "").replace(/:\d+(?=@)/, "").toLowerCase();
}

const WA_MEDIA_DIR = path.join(os.tmpdir(), "yori-wa-media");
const WA_FAILED_RETAIN_MS = 15 * 60_000;

function sweepStaleMediaDir() {
  try {
    if (!fs.existsSync(WA_MEDIA_DIR)) return;
    const cutoff = Date.now() - WA_FAILED_RETAIN_MS;
    for (const entry of fs.readdirSync(WA_MEDIA_DIR)) {
      const full = path.join(WA_MEDIA_DIR, entry);
      try {
        if (fs.statSync(full).mtimeMs < cutoff) fs.unlinkSync(full);
      } catch {}
    }
  } catch {}
}

async function extractInboundMedia(msg) {
  const m = msg.message || {};
  const mediaPart = m.imageMessage || m.videoMessage || m.documentMessage || m.audioMessage;
  if (!mediaPart) return [];
  const mime = mediaPart.mimetype || "application/octet-stream";
  const ext = (mime.split("/")[1] || "bin").split(";")[0].replace(/[^a-z0-9]/gi, "") || "bin";
  const name = mediaPart.fileName || `whatsapp-${msg.key.id || Date.now()}.${ext}`;
  try {
    const buf = await downloadMediaMessage(msg, "buffer", {});
    if (!buf || !buf.length) {
      return [{ name, mime_type: mime, download_error: "WhatsApp attachment download returned empty data." }];
    }
    fs.mkdirSync(WA_MEDIA_DIR, { recursive: true, mode: 0o700 });
    const filePath = path.join(WA_MEDIA_DIR, `${Date.now()}-${name.replace(/[^a-zA-Z0-9._-]/g, "_")}`);
    fs.writeFileSync(filePath, buf, { mode: 0o600 });
    return [{ path: filePath, name, mime_type: mime }];
  } catch (err) {
    console.error("WhatsApp media download failed:", err?.message || err);
    return [{ name, mime_type: mime, download_error: "WhatsApp attachment could not be downloaded." }];
  }
}

async function startSocket() {
  sweepStaleMediaDir();
  fs.mkdirSync(AUTH_DIR, { recursive: true });
  const { state: authState, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
  const { version } = await fetchLatestBaileysVersion();
  sock = makeWASocket({ version, auth: authState, printQRInTerminal: false });
  sock.ev.on("creds.update", saveCreds);

  sock.ev.on("connection.update", async ({ connection, lastDisconnect, qr }) => {
    if (qr) {
      state.qrDataUrl = await QRCode.toDataURL(qr).catch(() => null);
      state.connected = false;
    }
    if (connection === "open") {
      state.connected = true;
      state.qrDataUrl = null;
      state.me = sock.user?.id || null;
      state.lastError = null;
    } else if (connection === "close") {
      state.connected = false;
      const code = lastDisconnect?.error?.output?.statusCode;
      state.lastError = `Disconnected (${code ?? "unknown"})`;
      if (code !== DisconnectReason.loggedOut) {
        setTimeout(() => startSocket().catch((e) => (state.lastError = String(e))), 3000);
      }
    }
  });

  sock.ev.on("messages.upsert", async ({ messages, type }) => {
    if (type !== "notify") return;
    const myNorm = normJid(sock?.user?.id);
    for (const msg of messages) {
      if (!msg.message) continue;
      if (sentIds.has(msg.key.id)) continue;
      const remote = msg.key.remoteJid || "";
      if (!remote || remote === "status@broadcast") continue;
      const isSelfChat = myNorm && normJid(remote) === myNorm;
      if (msg.key.fromMe && !(ALLOW_SELF && isSelfChat)) continue;

      const text =
        msg.message.conversation ||
        msg.message.extendedTextMessage?.text ||
        msg.message.imageMessage?.caption ||
        msg.message.videoMessage?.caption ||
        msg.message.documentMessage?.caption ||
        "";
      const media = await extractInboundMedia(msg);
      if (!text.trim() && !media.length) continue;

      const ci = Object.values(msg.message || {}).find((v) => v && typeof v === "object" && v.contextInfo)?.contextInfo;
      const replyTo = msg.message.extendedTextMessage?.contextInfo?.stanzaId || ci?.stanzaId || null;
      const forwardingScore = Number(ci?.forwardingScore || 0);
      const isForwarded = Boolean(ci?.isForwarded) || forwardingScore > 0;
      const headers = { "content-type": "application/json" };
      if (SECRET) headers["x-yori-sidecar-secret"] = SECRET;
      const payload = JSON.stringify({
        id: msg.key.id,
        from: remote,
        sender: msg.key.participant || remote,
        account: myNorm || "",
        is_group: remote.endsWith("@g.us"),
        is_forwarded: isForwarded,
        forwarding_score: forwardingScore,
        text,
        reply_to_id: replyTo,
        media,
      });
      let forwarded = false;
      // Retry window (~47s total) exceeds Yori's 30s staging lease so transient crashes/503s reclaim cleanly.
      const retryDelaysMs = [1000, 2000, 4000, 8000, 16000, 16000];
      for (let attempt = 0; attempt <= retryDelaysMs.length && !forwarded; attempt++) {
        try {
          const r = await fetch(`${YORI_URL}/hooks/whatsapp-qr`, { method: "POST", headers, body: payload });
          if (r.ok) { forwarded = true; break; }
          console.error(`Forward to Yori returned HTTP ${r.status} (attempt ${attempt + 1})`);
          if (r.status >= 400 && r.status < 500 && r.status !== 408 && r.status !== 429) break;
        } catch (err) {
          console.error(`Forward to Yori failed (attempt ${attempt + 1}):`, err);
        }
        if (attempt < retryDelaysMs.length) await new Promise((r) => setTimeout(r, retryDelaysMs[attempt]));
      }
      if (media.length) {
        if (forwarded) {
          // Yori stages verified attachment bytes into durable media_blobs BEFORE returning HTTP 200.
          for (const m of media) {
            try { if (m.path) fs.unlinkSync(m.path); } catch {}
          }
        } else {
          // Preserve temp media for a bounded recovery window on exhausted forwarding retries, then sweep.
          console.error(`WhatsApp forward failed after retries; retaining temp media briefly for recovery:`, media.map((m) => m.path));
          const timer = setTimeout(() => {
            for (const m of media) {
              try { if (m.path) fs.unlinkSync(m.path); } catch {}
            }
          }, WA_FAILED_RETAIN_MS);
          if (typeof timer.unref === "function") timer.unref();
        }
      }
    }
  });
}

function authorized(req) {
  if (!SECRET) return true;
  return req.headers["x-yori-sidecar-secret"] === SECRET;
}

const server = http.createServer(async (req, res) => {
  const sendJson = (code, obj) => {
    res.writeHead(code, { "content-type": "application/json" });
    res.end(JSON.stringify(obj));
  };
  if (!authorized(req)) return sendJson(401, { error: "unauthorized" });
  if (req.method === "GET" && req.url === "/status") {
    return sendJson(200, { enabled: true, ...state });
  }
  if (req.method === "POST" && req.url === "/logout") {
    try {
      await sock?.logout().catch(() => {});
      fs.rmSync(AUTH_DIR, { recursive: true, force: true });
      state = { connected: false, qrDataUrl: null, me: null, allowSelf: ALLOW_SELF, lastError: null };
      setTimeout(() => startSocket().catch((e) => (state.lastError = String(e))), 500);
      return sendJson(200, { ok: true });
    } catch (e) {
      return sendJson(500, { error: String(e) });
    }
  }
  if (req.method === "POST" && req.url === "/send") {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    let body;
    try {
      body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
    } catch {
      return sendJson(400, { error: "Invalid JSON body" });
    }
    if (!sock || !state.connected) return sendJson(503, { error: "WhatsApp not connected", not_sent: true });
    const rawTo = typeof body?.to === "string" ? body.to.trim() : "";
    if (!rawTo) return sendJson(400, { error: "Missing recipient `to`" });

    const text = String(body.text || "").trim();
    const media = Array.isArray(body.media) ? body.media : [];
    for (const item of media) {
      const localPath = typeof item?.local_path === "string" ? item.local_path.trim() : "";
      if (!localPath || !fs.existsSync(localPath)) {
        const label = localPath || item?.name || "unspecified";
        return sendJson(400, { error: `Missing media file: ${label}` });
      }
    }

    const jid = rawTo.includes("@") ? rawTo : `${rawTo.replace(/\D/g, "")}@s.whatsapp.net`;
    const receipts = [];
    try {
      if (text) {
        const sent = await sock.sendMessage(jid, { text });
        const mid = typeof sent?.key?.id === "string" && sent.key.id.trim() ? sent.key.id.trim() : null;
        if (!mid) {
          return sendJson(502, {
            error: "WhatsApp text send did not return a message receipt",
            partial: true,
            receipts,
          });
        }
        rememberSent(mid);
        receipts.push(mid);
      }
      for (const item of media) {
        const localPath = item.local_path.trim();
        const buf = fs.readFileSync(localPath);
        const mime = String(item.mime_type || "application/octet-stream");
        const baseMime = mime.split(";")[0].trim().toLowerCase();
        const name = String(item.name || path.basename(localPath));
        const isAudio = baseMime.startsWith("audio/");
        const isPtt =
          item.voice_note === true ||
          baseMime === "audio/ogg" ||
          baseMime === "audio/opus" ||
          (isAudio && /\.(ogg|opus)$/i.test(name));
        const payload = baseMime.startsWith("image/")
          ? { image: buf, mimetype: mime }
          : baseMime.startsWith("video/")
            ? { video: buf, mimetype: mime }
            : isAudio
              ? { audio: buf, mimetype: mime, ptt: isPtt }
              : { document: buf, mimetype: mime, fileName: name };
        const sent = await sock.sendMessage(jid, payload);
        const mid = typeof sent?.key?.id === "string" && sent.key.id.trim() ? sent.key.id.trim() : null;
        if (!mid) {
          return sendJson(502, {
            error: `WhatsApp media send (${name}) did not return a message receipt`,
            partial: true,
            receipts,
          });
        }
        rememberSent(mid);
        receipts.push(mid);
      }
    } catch (err) {
      const msg = err?.message ? String(err.message) : String(err);
      return sendJson(502, {
        error: msg,
        partial: receipts.length > 0,
        receipts,
      });
    }
    return sendJson(200, { ok: true, id: receipts[0] || null, receipts });
  }
  res.writeHead(404).end();
});

server.listen(PORT, "127.0.0.1", () => {
  console.log(`Yori WhatsApp QR sidecar listening on 127.0.0.1:${PORT} (forwarding to ${YORI_URL})`);
  startSocket().catch((err) => {
    state.lastError = String(err);
    console.error("Baileys startup error:", err);
  });
});
