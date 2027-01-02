export type VoiceCapturePhase = "idle" | "acquiring" | "recording";

export type VoiceCaptureResult = {
  file: File | null;
  blob: Blob | null;
  failed: boolean;
  cancelled: boolean;
  durationSec: number;
  recordingId: string;
};

export interface RecorderLike {
  state: string;
  mimeType?: string;
  ondataavailable: ((ev: any) => any) | null;
  onerror: ((ev?: any) => any) | null;
  onstop: ((ev?: any) => any) | null;
  start: (timeslice?: number) => void;
  stop: () => void;
}

export interface StreamLike {
  getTracks: () => Array<{ stop: () => void }>;
}

export interface VoiceCaptureStartOpts {
  forMeeting: boolean;
  maxFileBytes: number;
  pickedMime: { mimeType: string; ext: string };
  getPrefix: () => string;
  getUserMedia: () => Promise<StreamLike>;
  createRecorder: (stream: StreamLike) => RecorderLike;
  onPhase: (phase: VoiceCapturePhase) => void;
  onElapsed: (sec: number) => void;
  onSizeWarn: (msg: string) => void;
  onFinished: (res: VoiceCaptureResult, isCurrentGen: boolean) => void;
  onError: (err: any) => void;
  setIntervalFn?: (fn: () => void, ms: number) => any;
  clearIntervalFn?: (id: any) => void;
  setTimeoutFn?: (fn: () => void, ms: number) => any;
  clearTimeoutFn?: (id: any) => void;
}

interface ActiveCapture {
  rec: RecorderLike;
  stream: StreamLike | null;
  finalizing: Promise<VoiceCaptureResult>;
  resolveFinal: (res: VoiceCaptureResult) => void;
  markCancelled: () => void;
  clearTimer: () => void;
}

export function stopMediaTracks(s: StreamLike | null | undefined) {
  s?.getTracks().forEach((t) => { try { t.stop(); } catch { /* ignore */ } });
}

function buildCapturedFile(
  chunks: Blob[],
  recMime: string | undefined,
  picked: { mimeType: string; ext: string },
  prefix: string,
): { blob: Blob; file: File } | null {
  const rawMime = (chunks[0]?.type || recMime || picked.mimeType || "audio/webm").trim();
  const baseMime = rawMime.split(";")[0] || "audio/webm";
  const blob = new Blob(chunks, { type: rawMime || baseMime });
  if (!blob.size) return null;
  const ext = baseMime.includes("ogg") ? "ogg" : /mp4|m4a/.test(baseMime) ? "m4a" : picked.ext || "webm";
  const file = typeof File !== "undefined"
    ? new File([blob], `${prefix}-${Date.now()}.${ext}`, { type: baseMime })
    : (Object.assign(blob, { name: `${prefix}-${Date.now()}.${ext}` }) as unknown as File);
  return { blob, file };
}

/**
 * Instance-isolated, generation-fenced voice/meeting capture state machine.
 * Every acquisition/recorder owns its own chunks, stream, and finalization promise so a
 * cancelled or late-rejecting acquisition can NEVER corrupt a newer recording session.
 */
export class VoiceCaptureController {
  private gen = 0;
  private disposed = false;
  private phase: VoiceCapturePhase = "idle";
  private active: ActiveCapture | null = null;

  getPhase(): VoiceCapturePhase { return this.phase; }
  isBusy(): boolean { return this.phase !== "idle" || this.active !== null; }
  getFinalizing(): Promise<VoiceCaptureResult> | null { return this.active?.finalizing ?? null; }
  hasActiveRecorder(): boolean { return Boolean(this.active && this.active.rec.state !== "inactive"); }

  async start(opts: VoiceCaptureStartOpts): Promise<boolean> {
    if (this.disposed || this.isBusy()) return false;
    const setInt = opts.setIntervalFn ?? ((fn, ms) => window.setInterval(fn, ms));
    const clearInt = opts.clearIntervalFn ?? ((id) => window.clearInterval(id));
    const setTo = opts.setTimeoutFn ?? ((fn, ms) => window.setTimeout(fn, ms));
    const clearTo = opts.clearTimeoutFn ?? ((id) => window.clearTimeout(id));
    const myGen = ++this.gen;
    this.phase = "acquiring";
    opts.onPhase("acquiring");

    let stream: StreamLike | null = null;
    let myEntry: ActiveCapture | null = null;
    try {
      stream = await opts.getUserMedia();
      if (this.disposed || myGen !== this.gen) {
        stopMediaTracks(stream);
        return false;
      }
      const rec = opts.createRecorder(stream);
      const chunks: Blob[] = [];
      let bytes = 0;
      let errored = false;
      let finalized = false;
      let cancelled = false;
      let elapsed = 0;
      let timer: any = null;
      let errTimer: any = null;
      const recordingId = `mrec-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      const clearMyTimer = () => { if (timer !== null) { clearInt(timer); timer = null; } };
      let resolveFinal!: (res: VoiceCaptureResult) => void;
      const finalizing = new Promise<VoiceCaptureResult>((r) => { resolveFinal = r; });

      const entry: ActiveCapture = {
        rec, stream, finalizing, resolveFinal,
        markCancelled: () => { cancelled = true; },
        clearTimer: clearMyTimer,
      };
      myEntry = entry;
      this.active = entry;
      const limitMb = Math.round(opts.maxFileBytes / 1048576);

      const finalize = (isError: boolean) => {
        if (finalized) return;
        finalized = true;
        if (errTimer !== null) { clearTo(errTimer); errTimer = null; }
        clearMyTimer();
        stopMediaTracks(stream);
        const snapChunks = chunks.slice();
        chunks.length = 0;
        if (this.active === entry) {
          this.active = null;
          this.phase = "idle";
        }
        const isCurrent = !this.disposed && myGen === this.gen;
        if (isCurrent) opts.onPhase("idle");
        if (this.disposed) {
          resolveFinal({ file: null, blob: null, failed: true, cancelled: true, durationSec: elapsed, recordingId });
          return;
        }
        if (cancelled) {
          const res: VoiceCaptureResult = { file: null, blob: null, failed: false, cancelled: true, durationSec: elapsed, recordingId };
          resolveFinal(res);
          opts.onFinished(res, isCurrent);
          return;
        }
        const built = buildCapturedFile(snapChunks, rec.mimeType, opts.pickedMime, opts.getPrefix());
        // Treat zero-byte capture as a failed recording so Finish never silently submits notes-only.
        const res: VoiceCaptureResult = {
          file: built?.file ?? null,
          blob: built?.blob ?? null,
          failed: isError || !built,
          cancelled: false,
          durationSec: elapsed,
          recordingId,
        };
        resolveFinal(res);
        opts.onFinished(res, isCurrent);
      };

      rec.ondataavailable = (ev) => {
        if (finalized || !ev?.data?.size) return;
        chunks.push(ev.data);
        bytes += ev.data.size;
        if (!errored && opts.forMeeting) {
          if (bytes >= opts.maxFileBytes * 0.95 && rec.state === "recording") {
            opts.onSizeWarn(`Reached the ${limitMb} MB upload limit — stopped recording safely and preserved your audio below.`);
            try { rec.stop(); } catch { /* ignore */ }
          } else if (bytes >= opts.maxFileBytes * 0.85) {
            opts.onSizeWarn(`Approaching the ${limitMb} MB audio limit — click Finish & Synthesize soon or download locally.`);
          }
        }
      };
      rec.onerror = () => {
        if (finalized) return;
        errored = true;
        if (errTimer === null) errTimer = setTo(() => finalize(true), 250);
      };
      rec.onstop = () => finalize(errored);

      if (opts.forMeeting) rec.start(2000); else rec.start();
      this.phase = "recording";
      opts.onPhase("recording");
      opts.onElapsed(0);
      timer = setInt(() => {
        if (this.disposed || myGen !== this.gen) { clearMyTimer(); return; }
        elapsed += 1;
        opts.onElapsed(elapsed);
      }, 1000);
      return true;
    } catch (err: any) {
      stopMediaTracks(stream);
      // Only settle and clear THIS call's recorder entry; never touch a newer generation's active capture.
      if (myEntry) {
        myEntry.clearTimer();
        if (this.active === myEntry) this.active = null;
        myEntry.resolveFinal({ file: null, blob: null, failed: true, cancelled: false, durationSec: 0, recordingId: "" });
      }
      if (!this.disposed && myGen === this.gen) {
        this.phase = "idle";
        opts.onPhase("idle");
        opts.onError(err);
      }
      return false;
    }
  }

  stop(cancel: boolean) {
    const entry = this.active;
    // Preserve generation during normal stop/Finish so trailing error/stop callbacks belong to this session.
    if (cancel || !entry) this.gen += 1;
    if (entry) entry.clearTimer();
    if (cancel) {
      this.phase = "idle";
      if (entry) {
        entry.markCancelled();
        this.active = null;
        if (entry.rec.state !== "inactive") {
          try {
            entry.rec.stop();
          } catch {
            stopMediaTracks(entry.stream);
            entry.resolveFinal({ file: null, blob: null, failed: false, cancelled: true, durationSec: 0, recordingId: "" });
          }
        } else {
          stopMediaTracks(entry.stream);
          entry.resolveFinal({ file: null, blob: null, failed: false, cancelled: true, durationSec: 0, recordingId: "" });
        }
      }
      return;
    }
    if (entry && entry.rec.state !== "inactive") {
      try {
        entry.rec.stop();
      } catch {
        stopMediaTracks(entry.stream);
        if (this.active === entry) { this.active = null; this.phase = "idle"; }
        entry.resolveFinal({ file: null, blob: null, failed: true, cancelled: false, durationSec: 0, recordingId: "" });
      }
    } else if (!entry) {
      this.phase = "idle";
    }
  }

  dispose() {
    this.disposed = true;
    this.stop(true);
  }
}
