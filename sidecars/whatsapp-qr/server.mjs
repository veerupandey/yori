import http from "node:http";
import path from "node:path";
import makeWASocket, {
  DisconnectReason,
  useMultiFileAuthState,
  fetchLatestBaileysVersion,
} from "@whiskeysockets/baileys";
import QRCode from "qrcode";

const PORT = Number(process.env.YORI_WHATSAPP_QR_PORT || 4142);
const YORI_URL = (process.env.YORI_URL || "http://127.0.0.1:4141").replace(/\/+$/, "");
const SECRET = process.env.YORI_WHATSAPP_QR_SECRET || "";
const AUTH_DIR = process.env.YORI_WHATSAPP_AUTH_DIR || path.resolve("./auth_info");

let sock = null;
let state = { connected: false, qrDataUrl: null, me: null, lastError: null };

async function startSocket() {
  const { state: authState, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
  const { version } = await fetchLatestBaileysVersion();
  sock = makeWASocket({ version, auth: authState, printQRInTerminal: true });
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
    for (const msg of messages) {
      if (!msg.message || msg.key.fromMe) continue;
      const text =
        msg.message.conversation ||
        msg.message.extendedTextMessage?.text ||
        msg.message.imageMessage?.caption ||
        "";
      const replyTo = msg.message.extendedTextMessage?.contextInfo?.stanzaId || null;
      if (!text.trim()) continue;
      const headers = { "content-type": "application/json" };
      if (SECRET) headers["x-yori-sidecar-secret"] = SECRET;
      await fetch(`${YORI_URL}/hooks/whatsapp-qr`, {
        method: "POST",
        headers,
        body: JSON.stringify({
          id: msg.key.id,
          from: msg.key.remoteJid,
          text,
          reply_to_id: replyTo,
          media: [],
        }),
      }).catch((err) => console.error("Forward to Yori failed:", err));
    }
  });
}

function authorized(req) {
  if (!SECRET) return true;
  return req.headers["x-yori-sidecar-secret"] === SECRET;
}

const server = http.createServer(async (req, res) => {
  if (!authorized(req)) {
    res.writeHead(401, { "content-type": "application/json" });
    return res.end(JSON.stringify({ error: "unauthorized" }));
  }
  if (req.method === "GET" && req.url === "/status") {
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({ enabled: true, ...state }));
  }
  if (req.method === "POST" && req.url === "/send") {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
    if (!sock || !state.connected) {
      res.writeHead(503, { "content-type": "application/json" });
      return res.end(JSON.stringify({ error: "WhatsApp not connected" }));
    }
    const jid = body.to.includes("@") ? body.to : `${body.to.replace(/\D/g, "")}@s.whatsapp.net`;
    await sock.sendMessage(jid, { text: String(body.text || "") });
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({ ok: true }));
  }
  res.writeHead(404).end();
});

server.listen(PORT, "127.0.0.1", () => {
  console.log(`Yori WhatsApp QR sidecar listening on 127.0.0.1:${PORT}`);
  startSocket().catch((err) => {
    state.lastError = String(err);
    console.error("Baileys startup error:", err);
  });
});
