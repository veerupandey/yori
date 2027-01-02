import React, { useEffect, useRef, useState } from "react";
import { AlertTriangle, Eye, Hand, Play, RefreshCw, X } from "lucide-react";
import { api, ApiError, apiSend } from "../api";

export type BrowserControlPhase = "watching" | "taking" | "human_control" | "returning" | "paused";
export type BrowserControlEvent = "take_requested" | "take_ok" | "take_err" | "ws_closed" | "return_requested" | "return_ok" | "return_err";
export const STALE_FRAME_MS = 8_000;

export function transitionBrowserPhase(phase: BrowserControlPhase, ev: BrowserControlEvent): BrowserControlPhase {
  if (ev === "take_requested" && (phase === "watching" || phase === "paused")) return "taking";
  if (ev === "take_ok" && (phase === "taking" || phase === "paused")) return "human_control";
  if (ev === "take_err" && phase === "taking") return "watching";
  if (ev === "ws_closed" && phase === "human_control") return "paused";
  if (ev === "return_requested" && (phase === "human_control" || phase === "paused")) return "returning";
  if (ev === "return_ok" && (phase === "returning" || phase === "paused")) return "watching";
  if (ev === "return_err" && phase === "returning") return "paused";
  return phase;
}

export function frameFreshness(lastFrameAt: number | null, now: number): { label: string; stale: boolean } {
  if (lastFrameAt == null) return { label: "Connecting…", stale: true };
  const ageMs = Math.max(0, now - lastFrameAt);
  const secs = Math.floor(ageMs / 1000);
  return ageMs <= STALE_FRAME_MS
    ? { label: secs <= 1 ? "Live · just now" : `Live · ${secs}s ago`, stale: false }
    : { label: `Stale · ${secs}s ago`, stale: true };
}

function FrameAgePill({ lastFrameAt }: { lastFrameAt: number | null }) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const id = window.setInterval(() => setNow(Date.now()), 2000);
    return () => window.clearInterval(id);
  }, []);
  const fresh = frameFreshness(lastFrameAt, now);
  return <span className={`pill ${fresh.stale ? "warn" : "ok"} tabular`}>{fresh.label}</span>;
}

interface BrowserTab { tabHandle: string; title?: string; url?: string; active?: boolean; }
interface BrowserState { connected?: boolean; bindingId?: string; controlGeneration?: number | null; viewport?: { width?: number; height?: number }; tabs?: BrowserTab[]; manualHandoff?: { id?: string; tabHandle?: string }; }
interface Props { threadId: string; threadTitle?: string | null; onClose: () => void; onHandedBack?: () => void; }

const clamp = (v: number, a: number, b: number) => Math.min(b, Math.max(a, v));
const mods = (e: { altKey: boolean; ctrlKey: boolean; metaKey: boolean; shiftKey: boolean }) =>
  (e.altKey ? 1 : 0) | (e.ctrlKey ? 2 : 0) | (e.metaKey ? 4 : 0) | (e.shiftKey ? 8 : 0);
const PHASE_PILL: Record<BrowserControlPhase, { label: string; tone: string }> = {
  watching: { label: "Watching (Read-Only)", tone: "" },
  taking: { label: "Taking Control…", tone: "accent" },
  human_control: { label: "In Control", tone: "accent" },
  returning: { label: "Returning…", tone: "accent" },
  paused: { label: "Paused", tone: "warn" },
};
const NAV_KEYS = new Set(["Enter", "Backspace", "Tab", "Escape", "ArrowUp", "ArrowDown", "ArrowLeft", "ArrowRight"]);

export function LiveBrowserDrawer({ threadId, threadTitle, onClose, onHandedBack }: Props) {
  const [phase, setPhase] = useState<BrowserControlPhase>("watching");
  const [tabs, setTabs] = useState<BrowserTab[]>([]);
  const [gen, setGen] = useState<number | null>(null);
  const [lastFrameAt, setLastFrameAt] = useState<number | null>(null);
  const [hasLiveFrame, setHasLiveFrame] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [textInput, setTextInput] = useState("");

  const canvasRef = useRef<HTMLCanvasElement>(null);
  const phaseRef = useRef<BrowserControlPhase>("watching");
  const bindingRef = useRef<string | null>(null);
  const connectedRef = useRef(false);
  const genRef = useRef<number | null>(null);
  const handoffRef = useRef<string | null>(null);
  const vpRef = useRef({ w: 1280, h: 800 });
  const hasFrameRef = useRef(false);
  const ctrlWsRef = useRef<WebSocket | null>(null);
  const stopLiveRef = useRef<(() => void) | null>(null);
  const connectLiveRef = useRef<(() => void) | null>(null);
  const unavailableRef = useRef(false);
  const pendingFrameRef = useRef<ArrayBuffer | null>(null);
  const decodingRef = useRef(false);
  const aliveRef = useRef(true);
  const seqRef = useRef(0);

  phaseRef.current = phase;
  genRef.current = gen;

  const base = `/api/desk/threads/${encodeURIComponent(threadId)}/browser`;
  const wsBase = `${window.location.protocol === "https:" ? "wss:" : "ws:"}//${window.location.host}${base}`;

  const applyState = (d: BrowserState | null | undefined) => {
    if (!d || typeof d !== "object") return;
    if (typeof d.connected === "boolean") connectedRef.current = d.connected;
    if (d.bindingId) bindingRef.current = d.bindingId;
    if (d.controlGeneration != null) setGen(d.controlGeneration);
    if (d.viewport?.width && d.viewport?.height && d.viewport.width > 0 && d.viewport.height > 0) vpRef.current = { w: d.viewport.width, h: d.viewport.height };
    if (Array.isArray(d.tabs)) {
      setTabs(d.tabs);
      if (d.manualHandoff?.id && d.manualHandoff.tabHandle && d.tabs.some((t) => t.tabHandle === d.manualHandoff?.tabHandle)) {
        handoffRef.current = d.manualHandoff.id;
      }
    }
  };

  const drainFrames = async () => {
    if (decodingRef.current || !pendingFrameRef.current || !aliveRef.current) return;
    decodingRef.current = true;
    while (pendingFrameRef.current && aliveRef.current) {
      const buf = pendingFrameRef.current;
      pendingFrameRef.current = null;
      try {
        const bmp = await createImageBitmap(new Blob([buf], { type: "image/jpeg" }));
        if (!aliveRef.current) { bmp.close(); break; }
        const c = canvasRef.current;
        if (c) {
          if (c.width !== bmp.width || c.height !== bmp.height) { c.width = bmp.width; c.height = bmp.height; }
          c.getContext("2d")?.drawImage(bmp, 0, 0);
        }
        bmp.close();
        hasFrameRef.current = true;
        setHasLiveFrame(true);
        setLastFrameAt(Date.now());
      } catch {}
    }
    decodingRef.current = false;
  };

  const refreshState = async (manual = false) => {
    if (manual) unavailableRef.current = false;
    try {
      const d = await api<BrowserState>(`${base}/state`);
      if (!aliveRef.current) return;
      unavailableRef.current = false;
      applyState(d);
      setError(null);
      if (manual) connectLiveRef.current?.();
      if (d.bindingId && d.tabs?.length && !hasFrameRef.current) {
        const r = await fetch(`${base}/frame?binding=${encodeURIComponent(d.bindingId)}`, { credentials: "same-origin" });
        if (r.ok && aliveRef.current) { pendingFrameRef.current = await r.arrayBuffer(); void drainFrames(); }
      }
    } catch (e: any) {
      if (!aliveRef.current) return;
      if (e instanceof ApiError && (e.status === 404 || e.status === 409)) {
        unavailableRef.current = true;
        stopLiveRef.current?.();
      }
      setError(e?.message || "Browser unavailable");
    }
  };

  // WebSocket lifecycle depends strictly on [threadId, wsBase] so incoming frames never reset the connection.
  useEffect(() => {
    aliveRef.current = true;
    hasFrameRef.current = false;
    connectedRef.current = false;
    unavailableRef.current = false;
    bindingRef.current = null;
    handoffRef.current = null;
    setPhase("watching"); setTabs([]); setGen(null); setLastFrameAt(null); setHasLiveFrame(false); setError(null);

    let backoff = 500;
    let timer: number | null = null;
    let liveWs: WebSocket | null = null;
    const stopLive = () => {
      if (timer != null) { window.clearTimeout(timer); timer = null; }
      try { liveWs?.close(); } catch {}
      liveWs = null;
    };
    const connectLive = () => {
      if (!aliveRef.current || unavailableRef.current || (liveWs && liveWs.readyState <= WebSocket.OPEN)) return;
      const ws = new WebSocket(`${wsBase}/live-ws`);
      liveWs = ws;
      ws.binaryType = "arraybuffer";
      ws.onopen = () => { backoff = 500; };
      ws.onmessage = (ev) => {
        if (!aliveRef.current) return;
        if (ev.data instanceof ArrayBuffer) { pendingFrameRef.current = ev.data; void drainFrames(); return; }
        if (typeof ev.data !== "string") return;
        try {
          const msg = JSON.parse(ev.data);
          if (msg.kind === "state" && msg.state) applyState(msg.state);
          else if (msg.kind === "meta") {
            if (msg.bindingId) bindingRef.current = msg.bindingId;
            if (msg.width > 0 && msg.height > 0) vpRef.current = { w: msg.width, h: msg.height };
          }
        } catch {}
      };
      ws.onclose = () => {
        if (liveWs === ws) liveWs = null;
        if (!aliveRef.current || unavailableRef.current) return;
        timer = window.setTimeout(connectLive, backoff);
        backoff = Math.min(2500, Math.round(backoff * 1.5));
      };
    };
    stopLiveRef.current = stopLive;
    connectLiveRef.current = connectLive;
    void refreshState();
    connectLive();
    return () => {
      aliveRef.current = false;
      stopLive();
      stopLiveRef.current = null;
      connectLiveRef.current = null;
      try { ctrlWsRef.current?.close(); } catch {}
      ctrlWsRef.current = null;
    };
  }, [threadId, wsBase]);

  useEffect(() => {
    if (phase !== "human_control" || gen == null) return;
    const hb = window.setInterval(() => {
      void apiSend(`${base}/renew`, "POST", { controlGeneration: genRef.current }).catch(() => {
        if (aliveRef.current && phaseRef.current === "human_control") {
          setPhase((p) => transitionBrowserPhase(p, "ws_closed"));
          setError("Browser control lease expired — paused without resuming agent.");
        }
      });
    }, 20_000);
    return () => window.clearInterval(hb);
  }, [phase, gen, base]);

  const openControlSocket = () => {
    try { ctrlWsRef.current?.close(); } catch {}
    const ws = new WebSocket(`${wsBase}/ws`);
    ctrlWsRef.current = ws;
    ws.onmessage = (ev) => {
      if (!aliveRef.current || typeof ev.data !== "string") return;
      try {
        const a = JSON.parse(ev.data);
        if (a.controlGeneration != null) setGen(a.controlGeneration);
        if (a.ok === false && a.error) setError(String(a.error));
      } catch {}
    };
    ws.onclose = () => {
      if (!aliveRef.current) return;
      if (ctrlWsRef.current === ws) ctrlWsRef.current = null;
      if (phaseRef.current === "human_control") {
        setPhase((p) => transitionBrowserPhase(p, "ws_closed"));
        setError("Control socket disconnected — browser paused (agent was not resumed).");
      }
    };
  };

  const handleTake = async () => {
    setError(null);
    setPhase((p) => transitionBrowserPhase(p, "take_requested"));
    try {
      const res = await apiSend<BrowserState>(`${base}/take`, "POST", {
        bindingId: bindingRef.current || undefined,
        handoffId: handoffRef.current || undefined,
        connect: !connectedRef.current,
      });
      if (!aliveRef.current) return;
      applyState(res);
      setPhase((p) => transitionBrowserPhase(p, "take_ok"));
      openControlSocket();
    } catch (e: any) {
      if (!aliveRef.current) return;
      setPhase((p) => transitionBrowserPhase(p, "take_err"));
      setError(e?.message || "Could not take browser control.");
    }
  };

  const handleReturn = async () => {
    setError(null);
    setPhase((p) => transitionBrowserPhase(p, "return_requested"));
    try { ctrlWsRef.current?.close(); } catch {}
    ctrlWsRef.current = null;
    try {
      await apiSend(`${base}/return`, "POST", {
        bindingId: bindingRef.current || undefined,
        controlGeneration: genRef.current,
        handoffId: handoffRef.current || undefined,
      });
      if (!aliveRef.current) return;
      setGen(null);
      setPhase((p) => transitionBrowserPhase(p, "return_ok"));
      onHandedBack?.();
    } catch (e: any) {
      if (!aliveRef.current) return;
      setPhase((p) => transitionBrowserPhase(p, "return_err"));
      setError(e?.message || "Could not confirm browser handback.");
    }
  };

  const sendInput = (action: string, payload: Record<string, unknown>) => {
    if (phaseRef.current !== "human_control" || genRef.current == null || !bindingRef.current) return;
    const body = { action, bindingId: bindingRef.current, controlGeneration: genRef.current, autoTake: false, ...payload };
    const ws = ctrlWsRef.current;
    if (ws?.readyState === WebSocket.OPEN) { ws.send(JSON.stringify({ id: ++seqRef.current, ...body })); return; }
    void apiSend(`${base}/action`, "POST", body).catch((e: any) => setError(e?.message || "Browser input failed"));
  };

  const canvasPt = (e: { clientX: number; clientY: number; currentTarget: HTMLCanvasElement }) => {
    const r = e.currentTarget.getBoundingClientRect();
    return r.width && r.height
      ? { x: clamp(Math.floor(((e.clientX - r.left) / r.width) * vpRef.current.w), 0, Math.max(0, Math.floor(vpRef.current.w) - 1)), y: clamp(Math.floor(((e.clientY - r.top) / r.height) * vpRef.current.h), 0, Math.max(0, Math.floor(vpRef.current.h) - 1)) }
      : null;
  };

  const activeTab = tabs.find((t) => t.active) || tabs[0];
  const pill = PHASE_PILL[phase];

  return (
    <div className="live-browser-panel" role="region" aria-label="Live browser viewport">
      <div className="live-browser-bar">
        <div className="row" style={{ gap: 6, minWidth: 0, flex: 1 }}>
          <Eye size={14} style={{ color: "var(--accent)", flexShrink: 0 }} />
          <strong style={{ fontSize: 12.5, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{activeTab?.title || activeTab?.url || threadTitle || "Live Browser"}</strong>
          <FrameAgePill lastFrameAt={lastFrameAt} />
          <span className={`pill ${pill.tone}`}>{pill.label}</span>
        </div>
        <div className="row" style={{ gap: 6, flexShrink: 0 }}>
          <button type="button" className="btn ghost icon-only" title="Refresh browser state" aria-label="Refresh browser state" onClick={() => void refreshState(true)}><RefreshCw size={13} /></button>
          {(phase === "watching" || phase === "paused") && (
            <button type="button" className="btn sm" disabled={tabs.length === 0} onClick={() => void handleTake()}>
              <Hand size={13} /> {phase === "paused" ? "Reconnect Control" : "Take Control"}
            </button>
          )}
          {(phase === "human_control" || phase === "paused") && (
            <button type="button" className="btn primary sm" onClick={() => void handleReturn()}><Play size={13} /> Resume Agent</button>
          )}
          <button type="button" className="btn ghost icon-only" title="Close Watch Live" aria-label="Close Watch Live" onClick={onClose}><X size={14} /></button>
        </div>
      </div>

      {phase === "paused" && (
        <div className="live-browser-notice"><AlertTriangle size={13} /> Control paused on disconnect — agent autonomy was not silently restored. Reconnect control or click Resume Agent.</div>
      )}
      {error && <div className="live-browser-notice error">{error}</div>}

      <div className="live-browser-stage">
        {!hasLiveFrame && <div className="muted" style={{ fontSize: 12.5, padding: "24px 16px", textAlign: "center" }}>{tabs.length === 0 ? "No active browser tabs in this conversation yet." : "Connecting to live browser stream…"}</div>}
        <canvas
          ref={canvasRef}
          tabIndex={phase === "human_control" ? 0 : -1}
          aria-label="Live browser canvas"
          className={`live-browser-canvas ${phase === "human_control" ? "interactive" : ""}`}
          style={{ display: hasLiveFrame ? "block" : "none" }}
          onPointerDown={(e) => {
            if (phase !== "human_control") return;
            e.preventDefault(); e.currentTarget.focus();
            const p = canvasPt(e);
            if (p) sendInput("click", { ...p, button: e.button === 2 ? "right" : e.button === 1 ? "middle" : "left", clickCount: e.detail || 1, modifiers: mods(e) });
          }}
          onWheel={(e) => {
            if (phase !== "human_control") return;
            const p = canvasPt(e);
            if (p) sendInput("wheel", { ...p, deltaX: Math.round(e.deltaX), deltaY: Math.round(e.deltaY), modifiers: mods(e) });
          }}
          onKeyDown={(e) => {
            if (phase !== "human_control" || e.nativeEvent.isComposing || ["Meta", "Control", "Shift", "Alt"].includes(e.key)) return;
            if (!e.metaKey && !e.ctrlKey && !e.altKey && e.key.length === 1) { e.preventDefault(); sendInput("type", { text: e.key }); }
            else if (NAV_KEYS.has(e.key)) { e.preventDefault(); sendInput("press", { key: e.key }); }
          }}
        />
      </div>

      {phase === "human_control" && (
        <form className="live-browser-input-bar" onSubmit={(e) => { e.preventDefault(); if (!textInput) return; sendInput("type", { text: textInput }); setTextInput(""); }}>
          <input value={textInput} onChange={(e) => setTextInput(e.target.value)} placeholder="Type into the browser page (or click canvas directly)…" autoComplete="off" />
          <button type="submit" className="btn sm" disabled={!textInput}>Send</button>
          <button type="button" className="btn ghost sm" onClick={() => sendInput("press", { key: "Enter" })}>↵</button>
          <button type="button" className="btn ghost sm" onClick={() => sendInput("press", { key: "Backspace" })}>⌫</button>
        </form>
      )}
    </div>
  );
}
