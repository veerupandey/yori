export interface YoriRecipeParam {
  key: string;
  label: string;
  placeholder?: string;
  defaultValue?: string;
  type?: "text" | "url" | "time";
}

export interface YoriRecipe {
  schema: "yori.recipe/v1";
  id: string;
  title: string;
  summary: string;
  kind: "schedule" | "watcher";
  category?: string;
  cadence?: "daily" | "weekdays" | "weekly" | "monthly" | "once";
  time?: string;
  watcher_cadence_secs?: number;
  watcher_url?: string;
  instruction: string;
  requires?: string[];
  params?: YoriRecipeParam[];
}

const FORBIDDEN_KEY_RE = /token|secret|api[-_]?key|private[-_]?key|access[-_]?key|password|credential|authorization|auth[-_]?header|bearer|oauth|cookie/i;
const VALID_CADENCES = new Set(["daily", "weekdays", "weekly", "monthly", "once"]);
const str = (v: unknown) => (typeof v === "string" ? v.trim() : "");
const isObj = (v: unknown): v is Record<string, unknown> => Boolean(v && typeof v === "object" && !Array.isArray(v));

export function isValidHttpsUrl(raw: string): boolean {
  const trimmed = raw.trim();
  if (!trimmed) return false;
  try {
    const parsed = new URL(trimmed);
    return parsed.protocol === "https:";
  } catch {
    return false;
  }
}

export const BUILTIN_RECIPES: YoriRecipe[] = [
  {
    schema: "yori.recipe/v1",
    id: "morning-executive-brief",
    title: "Morning Executive Brief",
    summary: "Daily digest covering decisions needed, today's deadlines, handled items, and honest coverage gaps.",
    kind: "schedule",
    category: "Daily",
    cadence: "daily",
    time: "08:00",
    instruction:
      "Prepare my Morning Brief with Needs your decision, Today & deadlines, Handled & tracking, and any Coverage gaps. Stage any suggested replies without sending.",
    requires: ["model", "gmail", "google-calendar"],
  },
  {
    schema: "yori.recipe/v1",
    id: "flight-price-web-diff",
    title: "Flight / Price Web Watch",
    summary: "Zero-token conditional HTTPS diff watcher that wakes Yori only when fare or price text materially changes.",
    kind: "watcher",
    category: "Watcher",
    watcher_cadence_secs: 21600,
    instruction:
      "Watch {{url}} for material price or availability drops for {{label}}. Alert only on real changes.",
    requires: ["watcher"],
    params: [
      { key: "url", label: "HTTPS Page URL", placeholder: "https://flights.example.com/...", defaultValue: "", type: "url" },
      { key: "label", label: "Item / Route Note", placeholder: "e.g. SFO → HND round-trip under $950", defaultValue: "fare or price drop" },
    ],
  },
  {
    schema: "yori.recipe/v1",
    id: "vip-inbox-triage",
    title: "VIP Inbox Triage",
    summary: "Weekday scan of unread important threads with draft replies staged for your approval.",
    kind: "schedule",
    category: "Email",
    cadence: "weekdays",
    time: "08:30",
    instruction:
      "Scan unread important messages, prioritizing {{vip_senders}}. Surface anything requiring my decision or reply, and stage concise draft replies without sending.",
    requires: ["model", "gmail"],
    params: [
      { key: "vip_senders", label: "VIP Senders / Domains", placeholder: "e.g. board, family, @acme.com", defaultValue: "VIP contacts and urgent threads" },
    ],
  },
  {
    schema: "yori.recipe/v1",
    id: "weekly-expense-receipt-audit",
    title: "Weekly Expense & Receipt Audit",
    summary: "Reconciles emailed receipts and Drive folders into a concise weekly spend summary.",
    kind: "schedule",
    category: "Finance",
    cadence: "weekly",
    time: "09:00",
    instruction:
      "Audit receipts, invoices, and subscription renewals from the past week for {{period_label}}. Flag unexpected charges, duplicates, or missing invoices in Drive.",
    requires: ["model", "gmail", "google-drive"],
    params: [
      { key: "period_label", label: "Label / Category Focus", placeholder: "e.g. business travel & SaaS", defaultValue: "all expenses" },
    ],
  },
  {
    schema: "yori.recipe/v1",
    id: "screenshot-to-calendar-action",
    title: "Screenshot-to-Calendar Quick Action",
    summary: "Extracts dates, times, and locations from shared screenshots or flyers and drafts calendar events for review.",
    kind: "schedule",
    category: "Calendar",
    cadence: "once",
    time: "09:00",
    instruction:
      "Review any recently shared screenshot or message attachment, extract event dates, times, and location details, and propose adding them to {{calendar_name}} for my confirmation before saving.",
    requires: ["model", "google-calendar"],
    params: [
      { key: "calendar_name", label: "Target Calendar", placeholder: "e.g. Primary, Family", defaultValue: "my primary calendar" },
    ],
  },
];

function findForbiddenKey(value: unknown, path = "$"): string | null {
  if (!value || typeof value !== "object") return null;
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i += 1) {
      const hit = findForbiddenKey(value[i], `${path}[${i}]`);
      if (hit) return hit;
    }
    return null;
  }
  for (const [key, nested] of Object.entries(value as Record<string, unknown>)) {
    if (FORBIDDEN_KEY_RE.test(key)) {
      return `${path}.${key}`;
    }
    const hit = findForbiddenKey(nested, `${path}.${key}`);
    if (hit) return hit;
  }
  return null;
}

export function parseRecipeJson(
  raw: string,
): { ok: true; recipe: YoriRecipe } | { ok: false; error: string } {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false, error: "Invalid JSON syntax." };
  }

  if (!isObj(parsed)) return { ok: false, error: "Recipe JSON must be an object." };
  const forbidden = findForbiddenKey(parsed);
  if (forbidden) return { ok: false, error: `Rejected secret-like key "${forbidden}". Recipes must never contain credentials.` };

  const obj = parsed;
  if (obj.schema !== "yori.recipe/v1") return { ok: false, error: 'Recipe schema must be exactly "yori.recipe/v1".' };

  const [id, title, summary, instruction] = [str(obj.id), str(obj.title), str(obj.summary), str(obj.instruction)];
  if (!id || !title || !instruction) return { ok: false, error: "Recipe must include non-empty id, title, and instruction." };

  const kind = obj.kind === "watcher" ? "watcher" : obj.kind === "schedule" ? "schedule" : null;
  if (!kind) return { ok: false, error: 'Recipe kind must be "schedule" or "watcher".' };

  let watcherUrl: string | undefined;
  if (obj.watcher_url !== undefined && obj.watcher_url !== null && obj.watcher_url !== "") {
    if (typeof obj.watcher_url !== "string" || !isValidHttpsUrl(obj.watcher_url)) return { ok: false, error: "Watcher URL must be a valid https:// URL." };
    watcherUrl = obj.watcher_url.trim();
  }
  if (obj.cadence !== undefined && (typeof obj.cadence !== "string" || !VALID_CADENCES.has(obj.cadence))) return { ok: false, error: "Invalid schedule cadence." };
  if (obj.watcher_cadence_secs !== undefined && (typeof obj.watcher_cadence_secs !== "number" || !Number.isFinite(obj.watcher_cadence_secs) || obj.watcher_cadence_secs < 60)) {
    return { ok: false, error: "watcher_cadence_secs must be a number >= 60." };
  }

  let params: YoriRecipeParam[] | undefined;
  if (obj.params !== undefined) {
    if (!Array.isArray(obj.params)) return { ok: false, error: "Recipe params must be an array." };
    params = [];
    for (const item of obj.params) {
      if (!isObj(item)) return { ok: false, error: "Each recipe param must be an object." };
      const [key, label] = [str(item.key), str(item.label)];
      if (!key || !label) return { ok: false, error: "Each recipe param must include non-empty key and label." };
      const pType = item.type === "url" || item.type === "time" || item.type === "text" ? item.type : undefined;
      const defaultValue = typeof item.defaultValue === "string" ? item.defaultValue : undefined;
      if (pType === "url" && defaultValue && !isValidHttpsUrl(defaultValue)) return { ok: false, error: `Param "${key}" defaultValue must be an https:// URL.` };
      params.push({
        key, label,
        ...(typeof item.placeholder === "string" ? { placeholder: item.placeholder } : {}),
        ...(defaultValue !== undefined ? { defaultValue } : {}),
        ...(pType ? { type: pType } : {}),
      });
    }
  }

  let requires: string[] | undefined;
  if (obj.requires !== undefined) {
    if (!Array.isArray(obj.requires) || !obj.requires.every((r) => typeof r === "string")) return { ok: false, error: "Recipe requires must be an array of strings." };
    requires = obj.requires.map((r) => r.trim()).filter(Boolean);
  }

  return {
    ok: true,
    recipe: {
      schema: "yori.recipe/v1", id, title, summary, kind,
      ...(str(obj.category) ? { category: str(obj.category) } : {}),
      ...(typeof obj.cadence === "string" ? { cadence: obj.cadence as YoriRecipe["cadence"] } : {}),
      ...(str(obj.time) ? { time: str(obj.time) } : {}),
      ...(typeof obj.watcher_cadence_secs === "number" ? { watcher_cadence_secs: Math.round(obj.watcher_cadence_secs) } : {}),
      ...(watcherUrl ? { watcher_url: watcherUrl } : {}),
      instruction,
      ...(requires ? { requires } : {}),
      ...(params ? { params } : {}),
    },
  };
}

export function interpolateRecipe(
  recipe: YoriRecipe,
  values: Record<string, string>,
): YoriRecipe {
  const defaults: Record<string, string> = {};
  for (const p of recipe.params || []) {
    if (p.defaultValue !== undefined) defaults[p.key] = p.defaultValue;
  }
  const replace = (text: string) =>
    text.replace(/\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}/g, (_m, key: string) => {
      const val = values[key];
      if (typeof val === "string" && val.trim()) return val.trim();
      return defaults[key] ?? "";
    });

  return {
    ...recipe,
    title: replace(recipe.title),
    summary: replace(recipe.summary),
    instruction: replace(recipe.instruction),
    ...(recipe.watcher_url ? { watcher_url: replace(recipe.watcher_url) } : {}),
  };
}

export function encodeRecipeHash(recipe: YoriRecipe): string {
  const bytes = new TextEncoder().encode(JSON.stringify(recipe));
  let bin = "";
  for (let i = 0; i < bytes.length; i += 1) bin += String.fromCharCode(bytes[i]);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

export function decodeRecipeHash(
  encoded: string,
): { ok: true; recipe: YoriRecipe; rawJson: string } | { ok: false; error: string } {
  const clean = encoded.trim();
  if (!clean || clean.length > 24_000) return { ok: false, error: "Shared recipe link is empty or too large." };
  let rawJson: string;
  try {
    const padded = clean.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (clean.length % 4)) % 4);
    const bin = atob(padded);
    const bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
    rawJson = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    return { ok: false, error: "Shared recipe link could not be decoded." };
  }
  const parsed = parseRecipeJson(rawJson);
  if (!parsed.ok) return parsed;
  return { ok: true, recipe: parsed.recipe, rawJson: JSON.stringify(parsed.recipe, null, 2) };
}
