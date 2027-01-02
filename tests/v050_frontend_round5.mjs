import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";
import ts from "../web/node_modules/typescript/lib/typescript.js";

function evalTs(code, globals = {}) {
  const { outputText } = ts.transpileModule(code, {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.React },
  });
  const mod = { exports: {} };
  vm.runInNewContext(outputText, { module: mod, exports: mod.exports, ...globals });
  return mod.exports;
}

function loadTs(relPath, re, exportExpr, globals = {}) {
  const src = fs.readFileSync(path.resolve(process.cwd(), relPath), "utf8");
  if (!re) return evalTs(src, { require: () => ({}), URL, Blob, File: globalThis.File, ...globals });
  const m = src.match(re);
  assert.ok(m, `extracted ${exportExpr} from ${relPath}`);
  return evalTs(`${m[0]}\nmodule.exports = ${exportExpr};`, globals);
}

// 1. Test web/src/recipes.ts
const recipes = loadTs("web/src/recipes.ts");
assert.equal(recipes.BUILTIN_RECIPES.length, 5, "expected 5 curated recipes");

// Valid recipe JSON passes
const valid = recipes.parseRecipeJson(JSON.stringify(recipes.BUILTIN_RECIPES[0]));
assert.equal(valid.ok, true, "builtin recipe should parse cleanly");

// Secret keys rejected recursively (including hyphenated api-key, bearer, oauth, nested)
for (const badKey of ["api_key", "api-key", "secret", "bot_token", "password", "authorization", "bearer", "oauth", "private_key", "cookie"]) {
  const payload = { ...recipes.BUILTIN_RECIPES[0], nested: { [badKey]: "sensitive-val" } };
  const res = recipes.parseRecipeJson(JSON.stringify(payload));
  assert.equal(res.ok, false, `expected forbidden key ${badKey} to be rejected`);
}

// Non-HTTPS / javascript: watcher URLs rejected
for (const badUrl of ["http://example.com/prices", "javascript:alert(1)", "file:///etc/passwd"]) {
  assert.equal(recipes.isValidHttpsUrl(badUrl), false, `expected ${badUrl} rejected`);
  const res = recipes.parseRecipeJson(JSON.stringify({
    schema: "yori.recipe/v1", id: "bad", title: "Bad", summary: "Bad", kind: "watcher",
    watcher_url: badUrl, instruction: "Watch",
  }));
  assert.equal(res.ok, false, `expected watcher_url ${badUrl} rejected`);
}
assert.equal(recipes.isValidHttpsUrl("https://example.com/fares"), true);

// Watcher recipe must NOT ship a fake placeholder watcher_url
const flightRecipe = recipes.BUILTIN_RECIPES.find((r) => r.id === "flight-price-web-diff");
assert.ok(flightRecipe, "flight watcher recipe exists");
assert.equal(flightRecipe.watcher_url, undefined, "flight watcher must not pre-fill dummy example.com URL");

// Parameter interpolation works cleanly
const interpolated = recipes.interpolateRecipe(
  recipes.BUILTIN_RECIPES.find((r) => r.id === "vip-inbox-triage"),
  { vip_senders: "board@acme.com" },
);
assert.ok(interpolated.instruction.includes("board@acme.com"));

// 2. Test MorningBriefDeck normalizeBriefCards (extract pure helper)
const briefSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/components/MorningBriefDeck.tsx"), "utf8");
const helperEnd = briefSrc.indexOf("function formatCoverageTime");
assert.ok(helperEnd > 0, "found normalizeBriefCards section");
const pureBrief = briefSrc
  .slice(briefSrc.indexOf("const MAX_CARDS"), helperEnd)
  .replace(/export function normalizeBriefCards/, "function normalizeBriefCards");
const { normalizeBriefCards } = evalTs(`${pureBrief}\nmodule.exports = { normalizeBriefCards };`);

// Structured >6 cards collapse into 6 with an overflow card (never silently dropped!)
const eightCards = Array.from({ length: 8 }, (_, i) => ({ title: `Item ${i + 1}`, body: `Detail ${i + 1}` }));
const collapsed = normalizeBriefCards({ id: "b1", date_local: "2026-12-24", body: "", cards: eightCards });
assert.equal(collapsed.length, 6, "8 cards should collapse to 6");
assert.ok(collapsed[5].body.includes("Item 7") && collapsed[5].body.includes("Item 8"), "overflow card retains items 7 and 8");

// Headed markdown splits cleanly into cards
const headed = normalizeBriefCards({
  id: "b2", date_local: "2026-12-24",
  body: "## Decisions\nApprove Q4 travel\n## Today\nDentist at 3pm\n## Handled\nPaid utility bill",
});
assert.equal(headed.length, 3);
assert.equal(headed[0].title, "Decisions");
assert.equal(headed[1].title, "Today");

// Single short line yields 1 clean card
const single = normalizeBriefCards({ id: "b3", date_local: "2026-12-24", title: "Morning Brief", body: "Clear schedule today." });
assert.equal(single.length, 1);

// 3. Bounded Markdown renderInline tests (execution itself runs INSIDE the 500ms VM timeout!)
const mdSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/components/MarkdownText.tsx"), "utf8");
const { outputText: mdJs } = ts.transpileModule(mdSrc, {
  compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.React },
});
const mdMod = { exports: {} };
const fakeReact = { createElement: (type, props, ...children) => ({ type, props, children }), Fragment: "Fragment", useState: (v) => [v, () => {}], memo: (c) => c };
const mdCtx = vm.createContext({
  module: mdMod,
  exports: mdMod.exports,
  require: (id) => (id === "react" ? { default: fakeReact, ...fakeReact } : {}),
  assert,
});
vm.runInContext(
  `${mdJs}
  for (const sample of ["ordinary text", "**done**", "~~done~~", "**~~nested bold strike~~**", "~~first~~ and ~~second~~ with \`code\` and [link](https://example.com)"]) {
    const out = module.exports.renderInline(sample);
    assert.ok(Array.isArray(out) && out.length > 0, "renderInline failed for: " + sample);
  }`,
  mdCtx,
  { timeout: 500 },
);

// 4. Unicode combining marks (normMemoryLine) + exact Rust White_Space send pipeline (rustTrim + prepareDeskWireText)
const apiSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/api.ts"), "utf8");
const rustTrimMatch = apiSrc.match(/export const rustTrim = [^\n]+/);
const loopbackMatch = apiSrc.match(/export const isLoopbackHost =[\s\S]*?;/);
const bytesMatch = apiSrc.match(/export const formatBytes =[\s\S]*?;/);
const appSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/App.tsx"), "utf8");
const normMatch = appSrc.match(/export function normMemoryLine[\s\S]*?\n\}/);
const stripNewMatch = appSrc.match(/const NEW_TOPIC_PREFIXES =[\s\S]*?export function stripNewTopicPrefix[\s\S]*?\n\}/);
const wireMatch = appSrc.match(/export function prepareDeskWireText[\s\S]*?\n\}/);
assert.ok(rustTrimMatch && loopbackMatch && bytesMatch && normMatch && stripNewMatch && wireMatch, "exported api & App helpers found");
const { rustTrim, isLoopbackHost, formatBytes, normMemoryLine, prepareDeskWireText } = evalTs(
  `${rustTrimMatch[0]}\n${loopbackMatch[0]}\n${bytesMatch[0]}\n${normMatch[0]}\n${stripNewMatch[0]}\n${wireMatch[0]}\nmodule.exports = { rustTrim, isLoopbackHost, formatBytes, normMemoryLine, stripNewTopicPrefix, prepareDeskWireText };`,
);
assert.equal(isLoopbackHost("127.0.0.1"), true);
assert.equal(isLoopbackHost("localhost"), true);
assert.equal(isLoopbackHost("[::1]"), true);
assert.equal(isLoopbackHost("yori.example.com"), false);
assert.equal(formatBytes(512), "512 B");
assert.equal(formatBytes(2048), "2.0 KB");
assert.equal(formatBytes(3 * 1024 * 1024), "3.0 MB");
assert.equal(formatBytes(undefined), "");
const hindiKeys = new Set(["कल", "काल", "काला", "किला"].map(normMemoryLine));
assert.equal(hindiKeys.size, 4, `Hindi combining marks must stay distinct, got: ${[...hindiKeys]}`);
assert.equal(normMemoryLine("-  Café! "), normMemoryLine("cafe\u0301"), "NFC canonical accents must deduplicate cleanly");

assert.equal(rustTrim("\u0085"), "", "U+0085 is Unicode White_Space (matches Rust str::trim)");
assert.equal(rustTrim("\uFEFF/new"), "\uFEFF/new", "U+FEFF is NOT Unicode White_Space (matches Rust str::trim)");
assert.deepEqual({ ...prepareDeskWireText("New Zealand itinerary", true, false) }, { text: "New Zealand itinerary", wireText: "/new New Zealand itinerary", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("new  topic: Budget", true, false) }, { text: "new  topic: Budget", wireText: "/new new  topic: Budget", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("/new\nBudget", true, false) }, { text: "/new\nBudget", wireText: "/new /new\nBudget", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("new topic\tBudget", true, false) }, { text: "new topic\tBudget", wireText: "/new new topic\tBudget", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("fresh  topic", true, false) }, { text: "fresh  topic", wireText: "/new fresh  topic", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("new topic:   ", true, false) }, { text: "new topic:", wireText: "new topic:", isBareNewCmd: true });
assert.deepEqual({ ...prepareDeskWireText("new topic:   ", true, true) }, { text: "new topic:", wireText: "/new new topic:", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("new topic:\u0085", true, false) }, { text: "new topic:", wireText: "new topic:", isBareNewCmd: true });
assert.deepEqual({ ...prepareDeskWireText("new topic:\u0085", true, true) }, { text: "new topic:", wireText: "/new new topic:", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("\u0085", false, true) }, { text: "(attached file)", wireText: "(attached file)", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("\u0085", false, false) }, { text: "", wireText: "", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("\uFEFF/new", true, false) }, { text: "\uFEFF/new", wireText: "/new \uFEFF/new", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("\uFEFF/new", false, false) }, { text: "\uFEFF/new", wireText: "\uFEFF/new", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("New topic: Q4 budget", true, false) }, { text: "New topic: Q4 budget", wireText: "New topic: Q4 budget", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("/new Plan my week", true, false) }, { text: "/new Plan my week", wireText: "/new Plan my week", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("/new", true, false) }, { text: "/new", wireText: "/new", isBareNewCmd: true });
assert.deepEqual({ ...prepareDeskWireText("new", false, false) }, { text: "new", wireText: "new", isBareNewCmd: false });
assert.deepEqual({ ...prepareDeskWireText("", true, true) }, { text: "(attached file)", wireText: "/new (attached file)", isBareNewCmd: false });

// 5. SSE generation guard, single dark theme definition, Meeting isolation, Settings sync_only
assert.ok(appSrc.includes("const myGen = ++connGen;") && appSrc.includes("if (disposed || myGen !== connGen) return;"), "SSE reconnect must be generation-fenced");
assert.ok(appSrc.includes("matchedReq?.admission_state === \"rejected\""), "+New must recover cleanly on unbound rejection");
const tokensCss = fs.readFileSync(path.resolve(process.cwd(), "web/src/styles/tokens.css"), "utf8");
assert.equal((tokensCss.match(/--bg-canvas:\s*#11100f/g) || []).length, 1, "dark palette must be defined once in tokens.css");
const settingsSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/views/SettingsView.tsx"), "utf8");
assert.ok(settingsSrc.includes("autonomyBaselineRef") && settingsSrc.includes("{ sync_only: true }"), "SettingsView must freeze autonomy baseline and use sync_only retry");
const deskSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/views/DeskView.tsx"), "utf8");
assert.ok(deskSrc.includes("filesOverride: extraFiles") && deskSrc.includes("Download Audio"), "DeskView Meeting Notepad must isolate files and offer Download Audio");

// 6. Behavioral state-transition tests (executing real extracted TS helpers + VoiceCaptureController!)
const apiBlockStart = apiSrc.indexOf("export const isSettledUnconfirmedSteer");
const apiBlockEnd = apiSrc.indexOf("export function formatShortDateTime");
assert.ok(apiBlockStart > 0 && apiBlockEnd > apiBlockStart, "extracted api helper block");
const apiPassBlock = apiSrc.slice(apiBlockStart, apiBlockEnd);
const profMutMatch = appSrc.match(/export function applyProfileMutationResult[\s\S]*?\n\}\n/);
const profFetchMatch = appSrc.match(/export function applyProfileFetchResult[\s\S]*?\n\}\n/);
const resolveRestoreMatch = appSrc.match(/export function resolveDraftRestore[\s\S]*?\n\}\n/);
const recConstMatch = appSrc.match(/const IN_FLIGHT_ADMISSION =[\s\S]*?const CONFIRMED_HANDOFF_ADMISSION =[\s\S]*?\);/);
const batchFnMatch = appSrc.match(/export function selectTrackRequestBatch[\s\S]*?\n\}\n/);
const recFnMatch = appSrc.match(/export function reconcilePendingSnapshots[\s\S]*?\n\}\n/);
assert.ok(profMutMatch && profFetchMatch && resolveRestoreMatch && recConstMatch && batchFnMatch && recFnMatch, "extracted App helper block");
const { isSettledUnconfirmedSteer, isActivePendingRequest, mcpServerBadge, validateMcpReceipt, applyProfileMutationResult, applyProfileFetchResult, resolveDraftRestore, selectTrackRequestBatch, reconcilePendingSnapshots } = evalTs(
  `${rustTrimMatch[0]}\n${apiPassBlock}\n${profMutMatch[0]}\n${profFetchMatch[0]}\n${stripNewMatch[0]}\n${resolveRestoreMatch[0]}\n${recConstMatch[0]}\n${batchFnMatch[0]}\n${recFnMatch[0]}\nmodule.exports = { isSettledUnconfirmedSteer, isActivePendingRequest, mcpServerBadge, validateMcpReceipt, applyProfileMutationResult, applyProfileFetchResult, resolveDraftRestore, selectTrackRequestBatch, reconcilePendingSnapshots };`,
);

// 6a. Granola / Obsidian MCP receipt, badge & OAuth completion validation
assert.equal(mcpServerBadge({ name: "obsidian-vault", enabled: false, read_only: true }, true).label, "Disabled");
assert.equal(mcpServerBadge({ name: "obsidian-vault", enabled: true, connected: false, read_only: true }, true).label, "Disconnected");
assert.equal(mcpServerBadge({ name: "obsidian-vault", enabled: true, connected: true, authorized: false, read_only: true }, true).label, "Unauthorized", "connected:true + authorized:false must never display Connected");
assert.equal(mcpServerBadge({ name: "obsidian-vault", enabled: true, connected: true, error: "token revoked", read_only: true }, true).label, "Error");
assert.equal(mcpServerBadge({ name: "obsidian-vault", enabled: true, connected: true, status: "expired", read_only: true }, true).label, "Error");
assert.equal(mcpServerBadge({ name: "obsidian-vault", enabled: true, connected: true, read_only: false }, true).label, "Unconfirmed Read-Only");
assert.equal(mcpServerBadge({ name: "obsidian-vault", enabled: true, read_only: true }, true).label, "Saved");
assert.equal(mcpServerBadge({ name: "obsidian-vault", enabled: true, connected: true, read_only: true }, true).label, "Connected");
assert.equal(isActivePendingRequest({ admission_state: "steer_uncertain", error_detail: null }), true);
assert.equal(isActivePendingRequest({ admission_state: "steer_uncertain", error_detail: "ended" }), false, "settled steer_uncertain must not trigger polling or working state");
assert.equal(isActivePendingRequest({ admission_state: "interrupted", error_detail: "unconfirmed" }), false, "interrupted requests must NEVER count as active working state");
assert.equal(isActivePendingRequest({ admission_state: "rejected", error_detail: "err" }), false);
assert.equal(isSettledUnconfirmedSteer({ admission_state: "steer_uncertain", error_detail: "ended" }), true);
assert.equal(validateMcpReceipt({ connected: true, enabled: false }, "setup").ok, false, "top-level enabled:false must reject");
assert.equal(validateMcpReceipt({ ok: true, connected: false }, "setup").ok, false, "disconnected setup without OAuth must reject");
assert.equal(validateMcpReceipt({ connected: true, server: { authorized: false } }, "setup").ok, false, "contradictory nested authorized:false must reject");
assert.equal(validateMcpReceipt({ connected: true, server: { status: "disconnected" } }, "setup").ok, false, "contradictory nested disconnected status must reject");
assert.equal(validateMcpReceipt({ connected: true, server: { read_only: false } }, "setup", { expectReadOnly: true }).ok, false, "read_only:false must reject when expectReadOnly is true");
assert.equal(validateMcpReceipt({ connected: true }, "setup", { expectReadOnly: true }).ok, false, "unconfirmed read_only must reject when expectReadOnly is true");
assert.equal(validateMcpReceipt({ connected: true, server: { read_only: true } }, "setup", { expectReadOnly: true }).kind, "connected", "affirmative nested read_only:true passes");
assert.deepEqual({ ...validateMcpReceipt({ authorization_url: "https://auth.example/oauth", connected: false, server: { authorized: false } }, "setup", { expectReadOnly: true }) }, {
  ok: true, kind: "oauth_url", url: "https://auth.example/oauth",
}, "authorization_url must open OAuth even when connected:false / authorized:false");
assert.equal(validateMcpReceipt({ authorization_url: "javascript:alert(1)" }, "setup").ok, false, "javascript: OAuth URL must be rejected");
assert.equal(validateMcpReceipt({ server: { enabled: true, oauth_pending: true, connected: false } }, "setup").kind, "oauth_pending");
assert.equal(validateMcpReceipt({ ok: true, authorized: false }, "oauth_complete").ok, false, "authorized:false must reject OAuth completion");
assert.equal(validateMcpReceipt({ ok: true, server: { oauth_pending: true, connected: false } }, "oauth_complete").ok, false, "nested oauth_pending must reject OAuth completion");
assert.equal(validateMcpReceipt({ authorized: true, server: { read_only: false } }, "oauth_complete", { expectReadOnly: true }).ok, false, "OAuth completion must reject read_only:false when expectReadOnly is true");
assert.ok(validateMcpReceipt({ authorized: true, server: { read_only: false } }, "oauth_complete", { expectReadOnly: true }).error.toLowerCase().includes("read-only"), "OAuth read-only failure must explain read-only mismatch");
assert.equal(validateMcpReceipt({ authorized: true, server: { enabled: true } }, "oauth_complete", { expectReadOnly: true }).ok, false, "OAuth completion with server object omitting read_only:true must reject");
assert.equal(validateMcpReceipt({ authorized: true, server: { read_only: true } }, "oauth_complete", { expectReadOnly: true }).kind, "authorized");
assert.equal(validateMcpReceipt({ ok: true, authorized: true }, "oauth_complete", { expectReadOnly: true }).ok, false, "compact OAuth callback without existingReadOnly or read_only:true must reject");
assert.equal(validateMcpReceipt({ ok: true, authorized: true }, "oauth_complete", { expectReadOnly: true, existingReadOnly: true }).kind, "authorized", "compact OAuth callback with verified existingReadOnly passes");
const connSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/views/ConnectionsView.tsx"), "utf8");
assert.ok(connSrc.includes('mcp_preset:obsidian') && connSrc.split('mcp_preset:obsidian')[1].slice(0, 600).includes('validateMcpReceipt(res, "setup", { expectReadOnly: true })'), "Obsidian preset must validate receipt with expectReadOnly:true");

// 6b. Authoritative tracked_requests reconciliation: direct control `finished`, `uncertain -> rejected`,
// `+New` bound rejection auto-restore, fair >16 batch rotation, and A->B->C meeting retry retirement
{
  const pending = {
    req_ctrl: { requestId: "req_ctrl", clientSendId: "cs1", isMeeting: false, text: "approve", files: [], provenance: null, createdAt: 1 },
    req_unc: { requestId: "req_unc", clientSendId: "cs2", isMeeting: false, text: "Shared text", files: [{ token: "f1" }], provenance: "share_target", createdAt: 1 },
  };
  const rejected = {};
  const r1 = reconcilePendingSnapshots({
    pendingSnapshots: pending, rejectedSnapshots: rejected,
    pendingRequests: [{ id: "req_unc", admission_state: "uncertain", thread_id: "t1", text: "Shared text" }],
    trackedRequests: {
      req_ctrl: { id: "req_ctrl", admission_state: "finished", thread_id: "t1", text: "approve" },
      req_unc: { id: "req_unc", admission_state: "uncertain", thread_id: "t1", text: "Shared text" },
    },
    activeThreadId: "t1", composerClean: true,
  });
  assert.equal("req_ctrl" in pending, false, "finished control command must clear silently");
  assert.equal(r1.errors.length, 0, "finished control command must NEVER report failure");
  assert.equal(r1.autoRestoreDraft, null, "finished control command must NEVER restore draft");
  assert.equal("req_unc" in pending, true, "uncertain request must retain snapshot until definitive outcome");

  // Transition uncertain -> rejected must preserve files + share_target provenance!
  const r2 = reconcilePendingSnapshots({
    pendingSnapshots: pending, rejectedSnapshots: rejected,
    pendingRequests: [{ id: "req_unc", admission_state: "rejected", thread_id: "t1", text: "Shared text", error_detail: "boom" }],
    trackedRequests: { req_unc: { id: "req_unc", admission_state: "rejected", thread_id: "t1", text: "Shared text", error_detail: "boom" } },
    activeThreadId: "t1", composerClean: true,
  });
  assert.deepEqual(JSON.parse(JSON.stringify(r2.autoRestoreDraft)), { requestId: "req_unc", text: "Shared text", files: [{ token: "f1" }], provenance: "share_target", restoreAsNewDraft: false });
  assert.equal(rejected.req_unc.provenance, "share_target");
  assert.equal(rejected.req_unc.admissionState, "rejected");

  // Interrupted request must preserve `admissionState: "interrupted"` in rejectedSnapshots and NEVER auto-restore!
  const pInt17 = { req_int17: { requestId: "req_int17", clientSendId: "ci17", isMeeting: false, text: "approve", files: [], provenance: null, createdAt: 1 } };
  const rInt17Out = {};
  const rInt17 = reconcilePendingSnapshots({
    pendingSnapshots: pInt17, rejectedSnapshots: rInt17Out,
    pendingRequests: [{ id: "req_int17", admission_state: "interrupted", thread_id: "t1", text: "approve", error_detail: "unconfirmed" }],
    trackedRequests: { req_int17: { id: "req_int17", admission_state: "interrupted", thread_id: "t1", text: "approve", error_detail: "unconfirmed" } },
    activeThreadId: "t1", composerClean: true,
  });
  assert.equal(rInt17.autoRestoreDraft, null, "interrupted request must NEVER auto-restore into composer");
  assert.equal(rInt17Out.req_int17.admissionState, "interrupted", "interrupted snapshot must preserve admissionState='interrupted'");

  // `+New` draft rejected AFTER thread_id bound while activeThreadId is still null must auto-restore!
  const pNew = {
    req_new_bound: { requestId: "req_new_bound", clientSendId: "cnb", isMeeting: false, isExplicitNew: true, newDraftId: "nd1", text: "Plan trip", files: [{ token: "fn1" }], provenance: "share_target", createdAt: 1 },
  };
  const rNew = reconcilePendingSnapshots({
    pendingSnapshots: pNew, rejectedSnapshots: {},
    pendingRequests: [{ id: "req_new_bound", admission_state: "rejected", thread_id: "t_brand_new", text: "/new Plan trip", error_detail: "HTTP 429" }],
    trackedRequests: { req_new_bound: { id: "req_new_bound", admission_state: "rejected", thread_id: "t_brand_new", text: "/new Plan trip", error_detail: "HTTP 429" } },
    activeThreadId: null, activeNewDraftId: "nd1", rejectedNewDraftReqId: "req_new_bound", composerClean: true,
  });
  assert.deepEqual(JSON.parse(JSON.stringify(rNew.autoRestoreDraft)), { requestId: "req_new_bound", text: "Plan trip", files: [{ token: "fn1" }], provenance: "share_target", restoreAsNewDraft: true });

  // Explicit `/new` or `new topic:` from All OR from an existing thread (even when rejected
  // unbound or bound to a brand-new thread) MUST auto-restore cleanly in +New mode!
  for (const manualCmd of ["/new Private memo", "new topic: Private memo"]) {
    const pManual = {
      req_man: { requestId: "req_man", clientSendId: "cman", isMeeting: false, isExplicitNew: true, originThreadId: null, newDraftId: null, text: manualCmd, files: [], provenance: null, createdAt: 1 },
    };
    const rManual = reconcilePendingSnapshots({
      pendingSnapshots: pManual, rejectedSnapshots: {},
      pendingRequests: [{ id: "req_man", admission_state: "rejected", thread_id: null, text: manualCmd, error_detail: "session failed" }],
      trackedRequests: { req_man: { id: "req_man", admission_state: "rejected", thread_id: null, text: manualCmd, error_detail: "session failed" } },
      activeThreadId: null, activeNewDraftId: null, composerClean: true,
    });
    assert.deepEqual(JSON.parse(JSON.stringify(rManual.autoRestoreDraft)), {
      requestId: "req_man", text: "Private memo", files: [], provenance: null, restoreAsNewDraft: true,
    }, `manual ${manualCmd} from All view must auto-restore in +New mode`);
  }
  {
    const pExisting = {
      req_ex_new: { requestId: "req_ex_new", clientSendId: "cex", isMeeting: false, isExplicitNew: true, originThreadId: "t_orig", newDraftId: null, text: "/new Secret topic", files: [], provenance: null, createdAt: 1 },
    };
    const rEx = reconcilePendingSnapshots({
      pendingSnapshots: pExisting, rejectedSnapshots: {},
      pendingRequests: [{ id: "req_ex_new", admission_state: "rejected", thread_id: "t_brand_new", text: "/new Secret topic", error_detail: "boom" }],
      trackedRequests: { req_ex_new: { id: "req_ex_new", admission_state: "rejected", thread_id: "t_brand_new", text: "/new Secret topic", error_detail: "boom" } },
      activeThreadId: "t_orig", activeNewDraftId: null, composerClean: true,
    });
    assert.deepEqual(JSON.parse(JSON.stringify(rEx.autoRestoreDraft)), {
      requestId: "req_ex_new", text: "Secret topic", files: [], provenance: null, restoreAsNewDraft: true,
    }, "explicit /new sent from existing thread must auto-restore into +New even when bound to new thread");
    // Reloaded failed share_target draft (no in-memory snap) must retain provenance & never treat /new as owner command!
    assert.deepEqual(JSON.parse(JSON.stringify(resolveDraftRestore({
      req: { text: "/new Forwarded content", provenance: "share_target" },
    }))), {
      text: "/new Forwarded content", files: [], provenance: "share_target", restoreAsNewDraft: false,
    });
  }

  // `interrupted` admission MUST preserve meeting recovery & NEVER retire recording!
  const intAudio = { recordingId: "mrec-int-1", file: { name: "int.webm" }, uploaded: { token: "tok-int" }, origin: { threadId: "t1", isNewDraft: false } };
  const pInt = {
    req_int: { requestId: "req_int", clientSendId: "ci", isMeeting: true, text: "Synthesize", files: [], provenance: null, meeting: { notes: "my notes", audio: intAudio, origin: intAudio.origin }, createdAt: 1 },
  };
  const rejInt = {};
  const rInt = reconcilePendingSnapshots({
    pendingSnapshots: pInt, rejectedSnapshots: rejInt,
    pendingRequests: [],
    trackedRequests: { req_int: { id: "req_int", admission_state: "interrupted", result_status: "interrupted", thread_id: "t1", text: "Synthesize" } },
    queriedTrackIds: new Set(["req_int"]), activeThreadId: "t1", composerClean: true,
  });
  assert.equal("req_int" in pInt, false);
  assert.ok(rejInt.req_int, "interrupted meeting must move to rejectedSnapshots");
  assert.equal(rInt.recoveredMeetings.length, 1, "interrupted meeting must surface in recoveredMeetings");
  assert.equal(rInt.retiredMeeting.recordingIds.length, 0, "interrupted meeting must NEVER retire recording");
  assert.ok(rInt.recoveredMeetings[0].audio?.uploaded?.token === "tok-int", "interrupted meeting preserves uploaded token");

  // Structured `result_status === "ephemeral_media_missing"` clears uploaded token; upload failure keeps valid server token!
  const mMiss = {
    req_miss: { requestId: "req_miss", clientSendId: "cm", isMeeting: true, text: "S", files: [], provenance: null, meeting: { notes: "n", audio: { ...intAudio }, origin: intAudio.origin }, createdAt: 1 },
    req_upfail: { requestId: "req_upfail", clientSendId: "cu", isMeeting: true, text: "S", files: [], provenance: null, meeting: { notes: "n", audio: { ...intAudio, recordingId: "mrec-u" }, origin: intAudio.origin }, createdAt: 2 },
  };
  const rCodes = reconcilePendingSnapshots({
    pendingSnapshots: mMiss, rejectedSnapshots: {},
    pendingRequests: [],
    trackedRequests: {
      req_miss: { id: "req_miss", admission_state: "rejected", result_status: "ephemeral_media_missing", thread_id: "t1", text: "S" },
      req_upfail: { id: "req_upfail", admission_state: "rejected", result_status: "ephemeral_audio_upload_failed", thread_id: "t1", text: "S" },
    },
    queriedTrackIds: new Set(["req_miss", "req_upfail"]), activeThreadId: "t1", composerClean: true,
  });
  const recMiss = rCodes.recoveredMeetings.find((m) => m.sourceRequestId === "req_miss");
  const recUpFail = rCodes.recoveredMeetings.find((m) => m.sourceRequestId === "req_upfail");
  assert.equal(recMiss?.audio?.uploaded, undefined, "ephemeral_media_missing must clear stale uploaded token");
  assert.equal(recUpFail?.audio?.uploaded?.token, "tok-int", "ephemeral_audio_upload_failed must keep valid server token");

  // `steer_uncertain` stays in-flight while error_detail is null, settles once error_detail is set!
  const pSteer = {
    req_st_live: { requestId: "req_st_live", clientSendId: "csl", isMeeting: false, text: "adjust", files: [], provenance: null, createdAt: 1 },
    req_st_done: { requestId: "req_st_done", clientSendId: "csd", isMeeting: false, text: "adjust2", files: [], provenance: null, createdAt: 2 },
    req_st_meet: { requestId: "req_st_meet", clientSendId: "csm", isMeeting: true, text: "notes", files: [], provenance: null, meeting: { notes: "m", audio: null, origin: { threadId: "t1", isNewDraft: false } }, createdAt: 3 },
  };
  const rSteer = reconcilePendingSnapshots({
    pendingSnapshots: pSteer, rejectedSnapshots: {},
    pendingRequests: [],
    trackedRequests: {
      req_st_live: { id: "req_st_live", admission_state: "steer_uncertain", error_detail: null, thread_id: "t1", text: "adjust" },
      req_st_done: { id: "req_st_done", admission_state: "steer_uncertain", error_detail: "prior turn ended", thread_id: "t1", text: "adjust2" },
      req_st_meet: { id: "req_st_meet", admission_state: "steer_uncertain", error_detail: "prior turn ended", thread_id: "t1", text: "notes" },
    },
    queriedTrackIds: new Set(["req_st_live", "req_st_done", "req_st_meet"]), activeThreadId: "t1", composerClean: true,
  });
  assert.equal("req_st_live" in pSteer, true, "unsettled steer_uncertain must stay in-flight");
  assert.equal("req_st_done" in pSteer, false, "settled ordinary steer_uncertain must release to stop 2s polling");
  assert.equal("req_st_meet" in pSteer, false);
  assert.equal(rSteer.recoveredMeetings.length, 1, "settled meeting steer_uncertain must surface in recoveredMeetings");

  // Pre-admission `cancelled_before_admission` AND unconfirmed `cancelled_unconfirmed`
  // preserve meeting recordings; post-admission `cancelled` retires cleanly!
  const pCan = {
    req_can_pre: { requestId: "req_can_pre", clientSendId: "ccp", isMeeting: true, text: "S", files: [], provenance: null, meeting: { notes: "n", audio: { ...intAudio, recordingId: "mrec-pre" }, origin: intAudio.origin }, createdAt: 1 },
    req_can_unc: { requestId: "req_can_unc", clientSendId: "ccu", isMeeting: true, text: "S", files: [], provenance: null, meeting: { notes: "n", audio: { ...intAudio, recordingId: "mrec-unc" }, origin: intAudio.origin }, createdAt: 2 },
    req_can_post: { requestId: "req_can_post", clientSendId: "ccpo", isMeeting: true, text: "S", files: [], provenance: null, meeting: { notes: "n", audio: { ...intAudio, recordingId: "mrec-post" }, origin: intAudio.origin }, createdAt: 3 },
  };
  const rCan = reconcilePendingSnapshots({
    pendingSnapshots: pCan, rejectedSnapshots: {},
    pendingRequests: [],
    trackedRequests: {
      req_can_pre: { id: "req_can_pre", admission_state: "cancelled", result_status: "cancelled_before_admission", thread_id: "t1", text: "S" },
      req_can_unc: { id: "req_can_unc", admission_state: "cancelled", result_status: "cancelled_unconfirmed", thread_id: "t1", text: "S" },
      req_can_post: { id: "req_can_post", admission_state: "cancelled", result_status: "cancelled", thread_id: "t1", text: "S" },
    },
    queriedTrackIds: new Set(["req_can_pre", "req_can_unc", "req_can_post"]), activeThreadId: "t1", composerClean: true,
  });
  assert.equal(rCan.recoveredMeetings.length, 2);
  assert.ok(rCan.recoveredMeetings.some((m) => m.audio?.recordingId === "mrec-pre"), "pre-admission cancel must preserve meeting recording");
  assert.ok(rCan.recoveredMeetings.some((m) => m.audio?.recordingId === "mrec-unc" && /unconfirmed/i.test(m.error || "")), "cancelled_unconfirmed must preserve meeting recording with uncertainty warning");
  assert.ok(rCan.retiredMeeting.recordingIds.includes("mrec-post"), "post-admission cancel retires cleanly");

  // Notes-only meeting in `steered_queued` stays retained so transition to `steer_uncertain` recovers it!
  const pSq = {
    req_m_sq: { requestId: "req_m_sq", clientSendId: "cmsq", isMeeting: true, text: "notes", files: [], provenance: null, meeting: { notes: "meeting bullets", audio: null, origin: intAudio.origin }, createdAt: 1 },
    req_o_sq: { requestId: "req_o_sq", clientSendId: "cosq", isMeeting: false, text: "ordinary steer", files: [], provenance: null, createdAt: 2 },
  };
  const rSq1 = reconcilePendingSnapshots({
    pendingSnapshots: pSq, rejectedSnapshots: {},
    pendingRequests: [],
    trackedRequests: {
      req_m_sq: { id: "req_m_sq", admission_state: "steered_queued", thread_id: "t1", text: "notes" },
      req_o_sq: { id: "req_o_sq", admission_state: "steered_queued", thread_id: "t1", text: "ordinary steer" },
    },
    queriedTrackIds: new Set(["req_m_sq", "req_o_sq"]), activeThreadId: "t1", composerClean: true,
  });
  assert.equal("req_m_sq" in pSq, true, "meeting snapshot must stay tracked through steered_queued");
  assert.equal("req_o_sq" in pSq, false, "ordinary steer releases on steered_queued");
  const rSq2 = reconcilePendingSnapshots({
    pendingSnapshots: pSq, rejectedSnapshots: {},
    pendingRequests: [],
    trackedRequests: { req_m_sq: { id: "req_m_sq", admission_state: "steer_uncertain", error_detail: "parent finished", thread_id: "t1", text: "notes" } },
    queriedTrackIds: new Set(["req_m_sq"]), activeThreadId: "t1", composerClean: true,
  });
  assert.equal(rSq2.recoveredMeetings.length, 1, "meeting steered_queued -> steer_uncertain must recover notes cleanly");
  assert.equal(rSq2.recoveredMeetings[0].notes, "meeting bullets");

  // Unbound `+New` failure MUST NOT auto-restore into an unrelated existing thread!
  const pLeak = {
    req_new_unbound: { requestId: "req_new_unbound", clientSendId: "cnu", isMeeting: false, newDraftId: "nd_old", text: "Private new draft", files: [{ token: "fp1" }], provenance: "share_target", createdAt: 1 },
  };
  const rLeak = reconcilePendingSnapshots({
    pendingSnapshots: pLeak, rejectedSnapshots: {},
    pendingRequests: [{ id: "req_new_unbound", admission_state: "rejected", thread_id: null, text: "/new Private new draft", error_detail: "session create failed" }],
    trackedRequests: { req_new_unbound: { id: "req_new_unbound", admission_state: "rejected", thread_id: null, text: "/new Private new draft", error_detail: "session create failed" } },
    activeThreadId: "t_existing_other", activeNewDraftId: null, composerClean: true,
  });
  assert.equal(rLeak.autoRestoreDraft, null, "unbound +New failure must NEVER auto-restore into an unrelated existing conversation");

  // Missing from server when explicitly queried clears cleanly; null trackedRequests (SQL err)
  // or unqueried IDs are NEVER dropped!
  const pMissing = {
    req_gone: { requestId: "req_gone", clientSendId: "cg", isMeeting: false, text: "old", files: [], provenance: null, createdAt: 1 },
    req_unqueried: { requestId: "req_unqueried", clientSendId: "cn", isMeeting: true, text: "meet", files: [], provenance: null, createdAt: 2 },
  };
  reconcilePendingSnapshots({
    pendingSnapshots: pMissing, rejectedSnapshots: {},
    pendingRequests: [], trackedRequests: null, queriedTrackIds: new Set(["req_gone", "req_unqueried"]),
    activeThreadId: "t1", composerClean: true,
  });
  assert.equal("req_gone" in pMissing && "req_unqueried" in pMissing, true, "null trackedRequests (SQL error) must never drop snapshots");

  reconcilePendingSnapshots({
    pendingSnapshots: pMissing, rejectedSnapshots: {},
    pendingRequests: [], trackedRequests: {}, queriedTrackIds: new Set(["req_gone"]),
    activeThreadId: "t1", composerClean: true,
  });
  assert.equal("req_gone" in pMissing, false, "queried-but-absent request must clear cleanly");
  assert.equal("req_unqueried" in pMissing, true, "unqueried snapshot must remain tracked until queried");

  // Fair round-robin batch rotation for >16 pending snapshots
  const twenty = Array.from({ length: 20 }, (_, i) => `r${i}`);
  const b1 = selectTrackRequestBatch(twenty, 0, 16);
  const b2 = selectTrackRequestBatch(twenty, b1.nextCursor, 16);
  assert.equal(b1.batch.length, 16);
  assert.ok(b2.batch.includes("r16") && b2.batch.includes("r19"), "second batch must cover tail snapshots fairly");

  // Meeting retry chain A (rejected) -> B (rejected) -> C (accepted) must retire BOTH A and B!
  const mAudio = { recordingId: "mrec-chain-1", file: { name: "a.webm" }, uploaded: { token: "tok-c" }, origin: { threadId: "t1", isNewDraft: false } };
  const mRejected = {
    req_A: { requestId: "req_A", clientSendId: "ca", isMeeting: true, text: "A", files: [], provenance: null, meeting: { notes: "n", audio: mAudio, origin: mAudio.origin }, createdAt: 1 },
    req_B: { requestId: "req_B", clientSendId: "cb", isMeeting: true, text: "B", files: [], provenance: null, meeting: { sourceRequestId: "req_A", notes: "n", audio: mAudio, origin: mAudio.origin }, createdAt: 2 },
  };
  const mPending = {
    req_C: { requestId: "req_C", clientSendId: "cc", isMeeting: true, text: "C", files: [], provenance: null, meeting: { sourceRequestId: "req_B", notes: "n", audio: mAudio, origin: mAudio.origin }, createdAt: 3 },
  };
  const rChain = reconcilePendingSnapshots({
    pendingSnapshots: mPending, rejectedSnapshots: mRejected,
    pendingRequests: [], trackedRequests: { req_C: { id: "req_C", admission_state: "accepted", thread_id: "t1", text: "C" } },
    queriedTrackIds: new Set(["req_C"]), activeThreadId: "t1", composerClean: true,
  });
  assert.equal(Object.keys(mRejected).length, 0, "acceptance of retry C must retire both A and B from rejectedSnapshots");
  assert.ok(rChain.retiredMeeting.recordingIds.includes("mrec-chain-1"), "retired recordingId reported for recoveredMeetings cleanup");
}

// 6c. Dual simultaneous rejections must auto-restore AT MOST ONE cleanly without mixing A's file with B's text
{
  const pending = {
    req_a: { requestId: "req_a", clientSendId: "ca", isMeeting: false, text: "Summarize my file", files: [{ token: "fa" }], provenance: "share_target", createdAt: 1 },
    req_b: { requestId: "req_b", clientSendId: "cb", isMeeting: false, text: "Send to team", files: [], provenance: null, createdAt: 2 },
  };
  const rejected = {};
  const r = reconcilePendingSnapshots({
    pendingSnapshots: pending, rejectedSnapshots: rejected,
    pendingRequests: [
      { id: "req_a", admission_state: "rejected", thread_id: "t1", text: "Summarize my file" },
      { id: "req_b", admission_state: "rejected", thread_id: "t1", text: "Send to team" },
    ],
    trackedRequests: {
      req_a: { id: "req_a", admission_state: "rejected", thread_id: "t1", text: "Summarize my file" },
      req_b: { id: "req_b", admission_state: "rejected", thread_id: "t1", text: "Send to team" },
    },
    activeThreadId: "t1", composerClean: true,
  });
  assert.deepEqual(JSON.parse(JSON.stringify(r.autoRestoreDraft)), { requestId: "req_a", text: "Summarize my file", files: [{ token: "fa" }], provenance: "share_target", restoreAsNewDraft: false });
  assert.ok(rejected.req_a && rejected.req_b, "both rejected snapshots stay individually recoverable");
}

// 6d. Real VoiceCaptureController behavioral tests (cancelled acquisition race, sync start throw & 0-byte capture)
{
  const vcMod = loadTs("web/src/voiceCapture.ts");
  const { VoiceCaptureController } = vcMod;
  const makeFakeStream = () => ({ stopped: false, getTracks() { return [{ stop: () => { this.stopped = true; } }]; } });
  const makeFakeRec = (opts = {}) => {
    const rec = {
      state: "inactive", mimeType: "audio/webm",
      ondataavailable: null, onerror: null, onstop: null,
      start() {
        if (opts.throwOnStart) throw new Error("codec unsupported");
        rec.state = "recording";
      },
      stop() {
        rec.state = "inactive";
        if (opts.emitBytes && rec.ondataavailable) rec.ondataavailable({ data: new Blob([opts.emitBytes], { type: "audio/webm" }) });
        if (rec.onstop) rec.onstop();
      },
    };
    return rec;
  };

  // Race 1: Start A -> cancel while getUserMedia pending -> Start B -> A rejects late -> B MUST stay intact!
  const ctrl = new VoiceCaptureController();
  let rejectA;
  const pA = ctrl.start({
    forMeeting: true, maxFileBytes: 16 * 1024 * 1024, pickedMime: { mimeType: "audio/webm", ext: "webm" },
    getPrefix: () => "meeting-audio",
    getUserMedia: () => new Promise((_, rej) => { rejectA = rej; }),
    createRecorder: () => makeFakeRec(),
    onPhase: () => {}, onElapsed: () => {}, onSizeWarn: () => {}, onFinished: () => {},
    onError: () => { throw new Error("cancelled acquisition A must NOT fire onError after B started"); },
    setIntervalFn: () => 1, clearIntervalFn: () => {}, setTimeoutFn: () => 1, clearTimeoutFn: () => {},
  });
  assert.equal(ctrl.getPhase(), "acquiring");
  ctrl.stop(true); // Cancel A while acquiring
  assert.equal(ctrl.getPhase(), "idle");
  const recB = makeFakeRec({ emitBytes: "meeting-B-audio-bytes" });
  const startedB = await ctrl.start({
    forMeeting: true, maxFileBytes: 16 * 1024 * 1024, pickedMime: { mimeType: "audio/webm", ext: "webm" },
    getPrefix: () => "meeting-audio",
    getUserMedia: async () => makeFakeStream(),
    createRecorder: () => recB,
    onPhase: () => {}, onElapsed: () => {}, onSizeWarn: () => {}, onFinished: () => {}, onError: () => {},
    setIntervalFn: () => 2, clearIntervalFn: () => {}, setTimeoutFn: () => 2, clearTimeoutFn: () => {},
  });
  assert.equal(startedB, true);
  assert.equal(ctrl.getPhase(), "recording");
  rejectA(new Error("NotAllowedError"));
  await pA;
  assert.equal(ctrl.getPhase(), "recording", "late rejection from cancelled A must NOT reset B's recording phase");
  assert.ok(ctrl.getFinalizing(), "late rejection from cancelled A must NOT wipe B's finalizing promise");
  const waitB = ctrl.getFinalizing();
  ctrl.stop(false);
  const resB = await waitB;
  assert.equal(resB.failed, false);
  assert.ok(resB.file && resB.file.size > 0, "B must finish with its real audio file intact");

  // Race 2: MediaRecorder.start synchronous throw must settle & clear finalizing + report error
  let startErrSeen = false;
  const okThrow = await ctrl.start({
    forMeeting: true, maxFileBytes: 16 * 1024 * 1024, pickedMime: { mimeType: "audio/webm", ext: "webm" },
    getPrefix: () => "meeting-audio",
    getUserMedia: async () => makeFakeStream(),
    createRecorder: () => makeFakeRec({ throwOnStart: true }),
    onPhase: () => {}, onElapsed: () => {}, onSizeWarn: () => {}, onFinished: () => {},
    onError: () => { startErrSeen = true; },
    setIntervalFn: () => 3, clearIntervalFn: () => {}, setTimeoutFn: () => 3, clearTimeoutFn: () => {},
  });
  assert.equal(okThrow, false);
  assert.equal(startErrSeen, true);
  assert.equal(ctrl.getFinalizing(), null, "sync rec.start() throw must clear finalizing promise");
  assert.equal(ctrl.getPhase(), "idle");

  // Race 3: Zero-byte normal stop MUST report failed:true so Finish never silently submits notes-only
  const recEmpty = makeFakeRec({ emitBytes: "" });
  await ctrl.start({
    forMeeting: true, maxFileBytes: 16 * 1024 * 1024, pickedMime: { mimeType: "audio/webm", ext: "webm" },
    getPrefix: () => "meeting-audio",
    getUserMedia: async () => makeFakeStream(),
    createRecorder: () => recEmpty,
    onPhase: () => {}, onElapsed: () => {}, onSizeWarn: () => {}, onFinished: () => {}, onError: () => {},
    setIntervalFn: () => 4, clearIntervalFn: () => {}, setTimeoutFn: () => 4, clearTimeoutFn: () => {},
  });
  const waitEmpty = ctrl.getFinalizing();
  ctrl.stop(false);
  const resEmpty = await waitEmpty;
  assert.equal(resEmpty.failed, true, "0-byte capture must fail rather than silently submitting notes-only");
  assert.equal(resEmpty.file, null);

  // Race 4: Execute DeskView's ACTUAL extracted useEffect body across StrictMode mount->cleanup->remount!
  const effectMatch = deskSrc.match(/useEffect\(\(\) => \{\s*\/\/ Construct a fresh controller[\s\S]*?\}, \[\]\);/);
  assert.ok(effectMatch, "found DeskView VoiceCaptureController useEffect");
  const effectBody = effectMatch[0].replace(/^useEffect\(/, "const setupEffect = ").replace(/, \[\]\);$/, ";");
  const { outputText: effJs } = ts.transpileModule(`${effectBody}\nmodule.exports = { setupEffect };`, {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  });
  const captureRef = { current: null };
  let revokes = 0;
  const effMod = { exports: {} };
  vm.runInNewContext(effJs, { module: effMod, exports: effMod.exports, VoiceCaptureController, captureRef, revokeUrl: () => { revokes += 1; } });
  const cleanup1 = effMod.exports.setupEffect();
  cleanup1(); // StrictMode simulated unmount
  const cleanup2 = effMod.exports.setupEffect(); // StrictMode simulated remount
  assert.equal(revokes, 1);
  const okAfterStrictMode = await captureRef.current.start({
    forMeeting: false, maxFileBytes: 16 * 1024 * 1024, pickedMime: { mimeType: "audio/webm", ext: "webm" },
    getPrefix: () => "voice-note",
    getUserMedia: async () => makeFakeStream(),
    createRecorder: () => makeFakeRec({ emitBytes: "strict-mode-ok" }),
    onPhase: () => {}, onElapsed: () => {}, onSizeWarn: () => {}, onFinished: () => {}, onError: () => {},
    setIntervalFn: () => 5, clearIntervalFn: () => {}, setTimeoutFn: () => 5, clearTimeoutFn: () => {},
  });
  assert.equal(okAfterStrictMode, true, "actual DeskView useEffect replay after StrictMode cleanup must record cleanly");
  cleanup2();
}

// 6e. Lossless owner-profile normalization & concurrent save across navigation remounts!
const memSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/views/MemoryView.tsx"), "utf8");
{
  const resKeysMatch = memSrc.match(/const RESERVED_PREF_KEYS = [^;]+;/);
  const prefsFnMatch = memSrc.match(/export const asPrefsObject = [\s\S]*?\n\};/);
  const normContactsMatch = memSrc.match(/export const normalizeContactsForEdit = [\s\S]*?\n\};/);
  const contactsFnMatch = memSrc.match(/export const readContacts = [\s\S]*?\n\};/);
  assert.ok(resKeysMatch && prefsFnMatch && normContactsMatch && contactsFnMatch, "extracted MemoryView normalization helpers");
  const { asPrefsObject, normalizeContactsForEdit, readContacts } = evalTs(
    `${resKeysMatch[0]}\n${prefsFnMatch[0]}\n${normContactsMatch[0]}\n${contactsFnMatch[0]}\nmodule.exports = { asPrefsObject, normalizeContactsForEdit, readContacts };`,
  );
  assert.deepEqual(JSON.parse(JSON.stringify(asPrefsObject("Prefer aisle seats"))), { notes: "Prefer aisle seats" });
  assert.deepEqual(JSON.parse(JSON.stringify(asPrefsObject(["pref_2: aisle", "quiet hotels", "window"]))), {
    pref_2: "aisle", pref_1: "quiet hotels", pref_3: "window",
  }, "array preference fallback keys must never collide with explicit pref_N keys");
  assert.deepEqual(JSON.parse(JSON.stringify(readContacts("- Alice (CFO)\n* Bob"))), [{ name: "Alice (CFO)" }, { name: "Bob" }]);
  const richContacts = [{ name: "Alice", contact: "primary", email: "a@example.com", phone: "555-0100", birthday: "1990-01-02", timezone: "UTC" }];
  assert.deepEqual(JSON.parse(JSON.stringify(normalizeContactsForEdit(richContacts))), richContacts, "contact edits must preserve birthday, email, phone, and timezone");

  // behavioral lifecycle test: start save at gen=1 -> edit arrives before response (gen=2) -> earlier PUT returns rev 2
  // MUST keep dirty=true, preserve newer local edits, and advance revision to 2!
  const concurrentRes = applyProfileMutationResult({
    savedGen: 1,
    currentGen: 2,
    currentProfile: { name: "Alex", notes: "edited after remount", revision: 1 },
    submittedRevision: 1,
    serverProfile: { name: "Alex", notes: "older submitted notes", revision: 2 },
  });
  assert.deepEqual(JSON.parse(JSON.stringify(concurrentRes)), {
    nextProfile: { name: "Alex", notes: "edited after remount", revision: 2 },
    clearDirty: false,
    preservedNewerEdits: true,
  }, "in-flight save returning after newer edit must preserve newer edit, keep dirty, and advance revision");

  const cleanRes = applyProfileMutationResult({
    savedGen: 2,
    currentGen: 2,
    currentProfile: { name: "Alex", notes: "edited after remount", revision: 2 },
    submittedRevision: 2,
    serverProfile: { name: "Alex", notes: "edited after remount", revision: 3 },
  });
  assert.deepEqual(JSON.parse(JSON.stringify(cleanRes)), {
    nextProfile: { name: "Alex", notes: "edited after remount", revision: 3 },
    clearDirty: true,
    preservedNewerEdits: false,
  });

  // Stale Desk profile GET returning after Memory Clear All MUST be discarded; authoritative null -> {}!
  assert.deepEqual(JSON.parse(JSON.stringify(applyProfileFetchResult({
    readGen: 1, currentReadGen: 3, dirty: false, mutating: false, response: { profile: { name: "Stale" } },
  }))), { apply: false }, "stale cross-space profile GET must NEVER resurrect cleared facts");
  assert.deepEqual(JSON.parse(JSON.stringify(applyProfileFetchResult({
    readGen: 4, currentReadGen: 4, dirty: false, mutating: false, response: { profile: null },
  }))), { apply: true, nextProfile: {} }, "authoritative null profile response must clear local profile to {}");

  // Behavioral profile-delete receipt + DecisionCard structured-field & fixed-choice tests!
  const decCardSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/components/DecisionCard.tsx"), "utf8");
  const delConfMatch = appSrc.match(/export function isProfileDeleteConfirmed[\s\S]*?\n\}\n/);
  const qModeMatch = decCardSrc.match(/export function getQuestionRenderMode[\s\S]*?\n\}\n/);
  const qStructMatch = decCardSrc.match(/export function buildStructuredAnswers[\s\S]*?\n\}\n/);
  assert.ok(delConfMatch && qModeMatch && qStructMatch, "extracted behavioral helpers");
  const { isProfileDeleteConfirmed, getQuestionRenderMode, buildStructuredAnswers } = evalTs(
    `${delConfMatch[0]}\n${qModeMatch[0]}\n${qStructMatch[0]}\nmodule.exports = { isProfileDeleteConfirmed, getQuestionRenderMode, buildStructuredAnswers };`,
  );

  for (const bad of [null, undefined, {}, { ok: true }, { deleted: false }, { deleted: "true" }]) {
    assert.equal(isProfileDeleteConfirmed(bad), false, `must reject unconfirmed delete envelope: ${JSON.stringify(bad)}`);
  }
  assert.equal(isProfileDeleteConfirmed({ deleted: true }), true, "must accept explicit deleted:true confirmation");

  const fixedOpts = getQuestionRenderMode({ options: ["Yes", "No"], allow_custom: false });
  assert.deepEqual(JSON.parse(JSON.stringify(fixedOpts)), { options: ["Yes", "No"], fields: [], allowCustom: false, needsFieldRefresh: false, showFreeText: false });

  const legacyStrictFields = getQuestionRenderMode({ has_fields: true, allow_custom: false });
  assert.deepEqual(JSON.parse(JSON.stringify(legacyStrictFields)), {
    options: [], fields: [], allowCustom: false, needsFieldRefresh: true, showFreeText: false,
  }, "legacy has_fields:true without fields array must require refresh, NOT show doomed free-text");

  const structuredStrict = getQuestionRenderMode({
    allow_custom: false,
    fields: [
      { id: "fmt", type: "select", label: "Format", required: true, options: [{ value: "pdf", label: "PDF" }] },
      { id: "extras", type: "checkbox", label: "Extras", required: true, options: [{ value: "charts", label: "Charts" }] },
      { id: "notify", type: "confirm", label: "Email me", required: true },
      { id: "note", type: "text", label: "Note", required: false },
    ],
  });
  assert.equal(structuredStrict.fields.length, 4, "structured fields must be preserved when allow_custom=false");
  assert.equal(structuredStrict.showFreeText, false, "structured form with allow_custom=false hides free text while rendering fields");

  const emptyStrict = getQuestionRenderMode({ allow_custom: false });
  assert.equal(emptyStrict.showFreeText, true, "card with neither options nor fields must NEVER degrade to Skip-only");

  const missingReq = buildStructuredAnswers(structuredStrict.fields, { fmt: "pdf" });
  assert.equal(missingReq.ok, false, "missing required checkbox/confirm fields must fail client-side validation");

  const validForm = buildStructuredAnswers(structuredStrict.fields, {
    fmt: "pdf", extras: ["charts", "charts"], notify: true, note: "  Q4  ",
  });
  assert.deepEqual(JSON.parse(JSON.stringify(validForm)), {
    ok: true,
    answers: { fmt: "pdf", extras: ["charts"], notify: true, note: "Q4" },
  }, "valid structured answers must clean/dedupe and omit empty optional fields");
}

// 6f. Key DeskView, DecisionCard, MemoryView & SettingsView structural invariants
assert.ok(deskSrc.includes("if (!recoveredMeetings.length || hasActiveMeetingWork) return;"), "DeskView must queue recovered meetings without overwriting an active meeting");
assert.ok(deskSrc.includes("m.media.filter((i): i is NonNullable<typeof i> => Boolean(i && typeof i === \"object\"))"), "DeskView must filter null/scalar elements out of legacy media arrays");
assert.ok(deskSrc.includes('.trimStart().replace(/^\\/new\\s+/i, "")'), "DeskView post-reload meeting card must strip /new before extracting notes");
assert.ok(appSrc.includes("originThreadId: originTid") && appSrc.includes("profileReadGenRef") && memSrc.includes("disabled={profileBusy !== null}"), "Profile read/write ownership must live in AuthenticatedDesk and originTid captured pre-await");
assert.ok(settingsSrc.includes("if (next[k] === submitted[k]) delete next[k];") && settingsSrc.includes("disabled={busy === \"prefs\"}"), "SettingsView must preserve concurrent edits and disable controls while saving");

// 6g. Receipt-honesty, malformed risk metadata, & browser-return behavioral checks
{
  let mockRes = { ok: true, status: 200, text: async () => "" };
  const { api } = loadTs("web/src/api.ts", /export class ApiError[\s\S]*?^export async function api\b[\s\S]*?\n\}\n/m, "{ ApiError, api }", { fetch: async () => mockRes });
  await assert.rejects(() => api("/api/desk/test"), /Unreadable server response/, "empty 200 body must reject");
  mockRes = { ok: true, status: 200, text: async () => "not-json" };
  await assert.rejects(() => api("/api/desk/test"), /Unreadable server response/, "malformed 200 JSON must reject");
  mockRes = { ok: true, status: 204, text: async () => "" };
  assert.deepEqual(JSON.parse(JSON.stringify(await api("/api/desk/test"))), {}, "HTTP 204 empty body is permitted");

  const { riskTone, staleReasonMessage } = loadTs("web/src/components/DecisionCard.tsx", /const riskTone =[\s\S]*?function staleReasonMessage[\s\S]*?\n\}\n/, "{ riskTone, staleReasonMessage }");
  assert.equal(riskTone(42), "warn", "non-string numeric risk_class must not throw");
  assert.equal(riskTone({ level: "high" }), "warn", "non-string object risk_class must not throw");
  assert.equal(riskTone("CRITICAL"), "danger");
  assert.match(staleReasonMessage("conflict"), /changed or was already decided/i);
  assert.match(staleReasonMessage("same_revision_mutation"), /same revision/i);

  const notices = [], errors = [];
  const { runDecisionAction } = loadTs("web/src/App.tsx", /async function runDecisionAction\([\s\S]*?\n  \}\n/, "{ runDecisionAction }", {
    setDecisionUi: () => {}, clearDecisionUi: () => {}, onNotice: (m) => notices.push(m), onError: (m) => errors.push(m), refreshAll: async () => {},
  });
  assert.equal(await runDecisionAction("d1", "reply", async () => ({ ok: false }), "Answer sent.", "fail"), false, "{ok:false} must NOT confirm");
  assert.equal(await runDecisionAction("d2", "resume", async () => ({ ok: true, state: "active" }), "Returned browser control.", "fail", (r) => r?.browser_returned === true), false, "plain resume without browser_returned:true must NOT confirm");
  assert.equal(await runDecisionAction("d3", "resume", async () => ({ ok: true, browser_returned: true }), "Returned browser control.", "fail", (r) => r?.browser_returned === true), true);
  assert.deepEqual(notices, ["Returned browser control."]);
  assert.equal(errors.length, 2);

  const thIds = [], thNotices = [], thErrors = [];
  let thStep = 0, thNext = 1;
  class FakeApiError extends Error { constructor(m, s) { super(m); this.status = s; } }
  const { thinkHarderOnPrompt } = loadTs("web/src/App.tsx", /async function thinkHarderOnPrompt\([\s\S]*?\n  \}\n/, "{ thinkHarderOnPrompt }", {
    ApiError: FakeApiError, sending: false, setSending: () => {}, setAcceptedSends: () => {}, refreshOverviewOnly: async () => {},
    thinkClientIdsRef: { current: new Map() }, makeClientRequestId: (p) => `${p}-${thNext++}`,
    onNotice: (m) => thNotices.push(m), onError: (m) => thErrors.push(m),
    apiSend: async (_u, _m, body) => {
      thIds.push(body.client_send_id);
      return ++thStep === 1 ? { ok: true } : { ok: true, request_id: "req_th_1", thread_id: body.thread_id };
    },
  });
  await thinkHarderOnPrompt("msg_1", "thr_1", "high");
  assert.equal(thNotices.length, 0, "missing request_id must not announce rerun");
  assert.equal(thErrors.length, 1);
  await thinkHarderOnPrompt("msg_1", "thr_1", "high");
  assert.equal(thIds[0], thIds[1], "retry after ambiguous response must reuse client_send_id");
  assert.equal(thNotices.length, 1, "confirmed ok:true + request_id announces rerun");

  // refreshDecision must surface an error when approval reconciliation did not run or remained stale!
  const refErrors = [];
  let refResp = { ok: true, reconciled: false, status: "stale" };
  const { refreshDecision } = loadTs("web/src/App.tsx", /async function refreshDecision\([\s\S]*?\n  \}\n/, "{ refreshDecision }", {
    setDecisionUi: () => {}, onError: (m) => refErrors.push(m), refreshCore: async () => true,
    apiSend: async () => refResp,
  });
  assert.equal(await refreshDecision("dec_1"), false, "reconciled:false / stale must return false and report error");
  assert.equal(refErrors.length, 1);
  refResp = { ok: true, reconciled: true, status: "pending" };
  assert.equal(await refreshDecision("dec_1"), true, "reconciled:true + pending succeeds cleanly");

  // 
  // Parked `decision_id === "pending"` sends `parked_answer: true`, `expected_question_id: null`,
  // `expected_parked_occ`, `expected_session_id`, reuses `client_send_id` across non-accepted/deferred replies,
  // refuses Skip honestly, and DecisionCard hides Skip for parked questions!
  const qCalls = [], qNotices = [], qErrors = [];
  let qStep = 0, qSeq = 1;
  const parkedMap = new Map();
  const { runDecisionAction: runQAct, answerQuestion } = loadTs(
    "web/src/App.tsx",
    /async function runDecisionAction\([\s\S]*?const answerQuestion =[\s\S]*?\n  \};\n/,
    "{ runDecisionAction, answerQuestion }",
    {
      ApiError: FakeApiError,
      setDecisionUi: () => {}, clearDecisionUi: () => {}, refreshAll: async () => {},
      onNotice: (m) => qNotices.push(m), onError: (m) => qErrors.push(m),
      parkedClientIdsRef: { current: parkedMap },
      makeClientRequestId: (p) => `${p}-${qSeq++}`,
      apiSend: async (url, method, body) => {
        qCalls.push({ url, method, body });
        if (url === "/api/desk/send") {
          return ++qStep === 1
            ? { ok: true, disposition: "deferred", reply: "Still waiting on an earlier step." }
            : { ok: true, disposition: "accepted", reply: "Noted." };
        }
        return { ok: true };
      },
    },
  );
  const parkedDec = { id: "d_p", decision_id: "pending", thread_id: "thr_p", kageha_session_id: "s_p", meta: { parked_occ: "p_abc123" } };
  // Deferred response MUST return false (preserve draft & client_send_id, never announce "Answer sent.")
  assert.equal(await answerQuestion(parkedDec, "Cancel", false), false, "deferred parked reply must NOT report success");
  assert.equal(qNotices.length, 0);
  assert.equal(qErrors.length, 1);
  assert.ok(qErrors[0].includes("Still waiting"));
  assert.equal(await answerQuestion(parkedDec, "Cancel", false), true, "accepted parked reply must confirm");
  assert.equal(qCalls[0].url, "/api/desk/send");
  assert.equal(qCalls[0].body.parked_answer, true);
  assert.equal(qCalls[0].body.expected_question_id, null);
  assert.equal(qCalls[0].body.expected_parked_occ, "p_abc123");
  assert.equal(qCalls[0].body.expected_session_id, "s_p");
  assert.equal(qCalls[0].body.client_send_id, qCalls[1].body.client_send_id, "deferred parked reply must reuse client_send_id until confirmed");
  assert.equal(parkedMap.size, 0, "confirmed parked reply must clear stored client_send_id");
  // Skip on parked question MUST be refused without sending `/skip`!
  const callsBeforeSkip = qCalls.length;
  assert.equal(await answerQuestion(parkedDec, "", true), false, "skip on parked question must be refused");
  assert.equal(qCalls.length, callsBeforeSkip, "skip on parked question must NOT hit /api/desk/send");
  // Real question still hits /api/desk/questions
  assert.equal(await answerQuestion({ id: "d_r", decision_id: "q_real", thread_id: "thr_r", kageha_session_id: "s_r" }, "Yes", false), true);
  assert.equal(qCalls[qCalls.length - 1].url, "/api/desk/questions");
  assert.equal(qCalls[qCalls.length - 1].body.question_id, "q_real");
  const dcSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/components/DecisionCard.tsx"), "utf8");
  const dvSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/views/DeskView.tsx"), "utf8");
  assert.ok(dcSrc.includes('d.decision_id !== "pending"') && dcSrc.includes('if (skip && d.decision_id === "pending") return;'), "DecisionCard must hide/guard Skip on parked questions");
  assert.ok(dcSrc.includes('setAnswer("")') && dcSrc.includes("[d.id, d.meta?.parked_occ]"), "DecisionCard must reset answer draft when parked_occ changes");
  assert.ok(dvSrc.includes('key={`${d.id}:${d.meta?.parked_occ || ""}`}'), "DeskView must key DecisionCard by decision id + parked_occ");
  // Rejected parked response MUST clear parkedClientIdsRef so retrying the same text gets a fresh client_send_id!
  const rejMap = new Map();
  let rejSeq = 1;
  const { answerQuestion: answerRej } = loadTs(
    "web/src/App.tsx",
    /async function runDecisionAction\([\s\S]*?const answerQuestion =[\s\S]*?\n  \};\n/,
    "{ answerQuestion }",
    {
      ApiError: FakeApiError,
      setDecisionUi: () => {}, clearDecisionUi: () => {}, refreshAll: async () => {},
      onNotice: () => {}, onError: () => {},
      parkedClientIdsRef: { current: rejMap },
      makeClientRequestId: (p) => `${p}-${rejSeq++}`,
      apiSend: async () => ({ ok: true, disposition: "rejected", reply: "Rejected by Kageha." }),
    },
  );
  assert.equal(await answerRej(parkedDec, "Retry text", false), false);
  assert.equal(rejMap.size, 0, "rejected parked response must clear client_send_id so subsequent retries are not deduplicated as rejected");
  // Ordinary composer pins question context at edit start,
  // sends `expected_session_id` + `expected_parked_occ`, includes question identity in draftKeyRef, and handles `conflict`.
  const { resolveLiveQuestionContext } = loadTs("web/src/App.tsx", /export function resolveLiveQuestionContext[\s\S]*?\n\}/, "{ resolveLiveQuestionContext }");
  assert.deepEqual({ ...resolveLiveQuestionContext(null, null) }, { qid: null, parkedOcc: null, sessionId: null });
  assert.deepEqual(
    { ...resolveLiveQuestionContext({ threads: [{ id: "t1", kageha_session_id: "s1", effective_question_id: "q_real" }], pending_decisions: [] }, "t1") },
    { qid: "q_real", parkedOcc: null, sessionId: "s1" },
  );
  assert.deepEqual(
    { ...resolveLiveQuestionContext({ threads: [{ id: "t2", kageha_session_id: "s2", state: "waiting", waiting_for: "question:pending" }], pending_decisions: [{ id: "d2", thread_id: "t2", kind: "question", status: "pending", decision_id: "pending", meta: { parked_occ: "p_occ2" } }] }, "t2") },
    { qid: null, parkedOcc: "p_occ2", sessionId: "s2" },
  );
  assert.deepEqual(
    { ...resolveLiveQuestionContext({ threads: [{ id: "t3", kageha_session_id: "s3", state: "waiting", waiting_for: "question:pending", last_turn_id: "turn_3" }], pending_decisions: [] }, "t3") },
    { qid: null, parkedOcc: "turn_3", sessionId: "s3" },
  );
  assert.deepEqual(
    { ...resolveLiveQuestionContext({ threads: [], pending_decisions: [] }, "missing") },
    { qid: null, parkedOcc: null, sessionId: null },
  );
  assert.ok(appSrc.includes("draftQuestionCtxRef"), "ordinary Desk composer must pin question context when editing begins");
  assert.ok(appSrc.includes("expected_parked_occ: displayedParkedOcc") && appSrc.includes("expected_session_id: displayedSessionId"), "ordinary Desk composer must send pinned expected_parked_occ & expected_session_id");
  assert.ok(appSrc.includes("questionCtx: draftQuestionCtxRef.current?.slotKey === prevKey"), "threadDraftsRef must save & restore questionCtx across thread switches");
  assert.ok(appSrc.includes("draftKey: draftKeyRef.current") && appSrc.includes("draftQuestionCtxRef.current = saved?.questionCtx || null"), "resetForThread must restore saved questionCtx and draftKey");
  assert.ok(appSrc.includes("staleConflict: true") && appSrc.includes("if (activeConflictCtx?.staleConflict)"), "409 conflict must mark draft staleConflict and block blind resend to Q2");
  assert.ok(appSrc.includes("clearOriginDraftKey") && appSrc.includes("slot?.draftKey?.id === clientSendId"), "delayed response must never clobber another thread's draftKey");
  assert.ok(appSrc.includes("if (err.status === 409 && pinnedCtx !== null"), "409 must only taint composer when send used pinnedCtx");
  // Behavioral test: reconcilePendingSnapshots preserves questionCtx & resultStatus on autoRestoreDraft.
  {
    const pendingQ = {
      req_q1: {
        requestId: "req_q1", clientSendId: "cs_q1", isMeeting: false, threadId: "t_q",
        text: "Friday", files: [], provenance: null,
        questionCtx: { slotKey: "t_q", qid: "q_1", parkedOcc: null, sessionId: "s_q" },
        createdAt: 1,
      },
    };
    const rejectedQ = {};
    const recQ = reconcilePendingSnapshots({
      pendingSnapshots: pendingQ, rejectedSnapshots: rejectedQ,
      pendingRequests: [],
      trackedRequests: { req_q1: { id: "req_q1", thread_id: "t_q", admission_state: "rejected", result_status: "question_closed", error_detail: "Question closed." } },
      activeThreadId: "t_q", composerClean: true,
    });
    assert.equal(recQ.autoRestoreDraft?.resultStatus, "question_closed", "autoRestoreDraft must preserve question_closed resultStatus");
    assert.equal(recQ.autoRestoreDraft?.questionCtx?.qid, "q_1", "autoRestoreDraft must preserve original questionCtx.qid");
    assert.equal(rejectedQ.req_q1?.resultStatus, "question_closed", "rejectedSnapshots must preserve resultStatus for manual Restore Draft");
  }
  // Behavioral test: delayed ack & independent meeting idempotency key.
  {
    const resolveRestoredDraftContext = loadTs(
      "web/src/App.tsx",
      /export function resolveRestoredDraftContext[\s\S]*?\n\}\n/,
      "resolveRestoredDraftContext",
    );
    const liveQ2 = { qid: "Q2", parkedOcc: null, sessionId: "s_q" };
    const noLive = { qid: null, parkedOcc: null, sessionId: "s_q" };
    const ctxLiveQ = resolveRestoredDraftContext({ slotKey: "t_q", text: "Friday", files: [], origCtx: null, liveNow: liveQ2, resultStatus: "answer_rejected" });
    assert.equal(ctxLiveQ?.staleConflict, true, "post-reload restore without origCtx while Q2 is live must mark staleConflict");
    assert.equal(ctxLiveQ?.conflictSig, "Friday::");
    const ctxWasAns = resolveRestoredDraftContext({ slotKey: "t_q", text: "Friday", files: [], origCtx: null, liveNow: noLive, waitingFor: "answer_question" });
    assert.equal(ctxWasAns?.staleConflict, true, "post-reload restore for answer_question without origCtx must mark staleConflict");
    const ctxWasParked = resolveRestoredDraftContext({ slotKey: "t_q", text: "Friday", files: [], origCtx: null, liveNow: noLive, waitingFor: "parked_answer" });
    assert.equal(ctxWasParked?.staleConflict, true, "post-reload restore for parked_answer without origCtx must mark staleConflict");
    const ctxPlain = resolveRestoredDraftContext({ slotKey: "t_q", text: "Hello", files: [], origCtx: null, liveNow: noLive, waitingFor: "chat_only" });
    assert.equal(ctxPlain, null, "post-reload restore with no live question and non-question waitingFor must return null");
    // Behavioral checks: draft conflict preservation and reload recovery.
    assert.equal(resolveRestoredDraftContext({ slotKey: "t_q", text: "Yes", files: [], origCtx: null, liveNow: noLive, waitingFor: "answer_question_literal" })?.staleConflict, true);
    assert.equal(resolveRestoredDraftContext({ slotKey: "t_q", text: "skip", files: [], origCtx: null, liveNow: noLive, waitingFor: "answer_question_skip" })?.staleConflict, true);
    assert.equal(resolveRestoredDraftContext({ slotKey: "t_q", text: "Fri", files: [], origCtx: null, liveNow: noLive, resultStatus: "answer_rejected" })?.staleConflict, true);
    // Behavioral checks: staleConflict blocking in +New mode and matching slot clearing.
    const litRestore = resolveDraftRestore({ req: { text: "/new option", waiting_for: "answer_question_literal" } });
    assert.equal(litRestore.restoreAsNewDraft, false, "literal /new answer must never restore as new topic");
    assert.equal(litRestore.text, "/new option");
    const qcRestore = resolveDraftRestore({ req: { text: "/new option", result_status: "question_closed" } });
    assert.equal(qcRestore.restoreAsNewDraft, false, "question_closed without surviving metadata must not restore as new topic");
    const plainNewSnap = resolveDraftRestore({
      snap: { text: "/new plan", files: [], provenance: null, isExplicitNew: false, newDraftId: null, questionCtx: { slotKey: "t1", qid: null, parkedOcc: null, sessionId: "s1" } },
      req: { text: "/new plan" },
    });
    assert.equal(plainNewSnap.restoreAsNewDraft, true, "explicit /new from thread with empty questionCtx must still restore as +New");
    assert.equal(plainNewSnap.text, "plan");
    assert.ok(appSrc.includes("activeConflictCtx?.staleConflict"), "staleConflict must block sends even in +New mode");
    assert.ok(appSrc.includes('req.result_status === "question_closed" || snap?.resultStatus === "question_closed"'), "manual restore must prioritize question_closed over generic rejected");
    assert.ok(appSrc.includes("draftRef.current = \"\";") && appSrc.includes("attachedRef.current = [];"), "clearOriginDraftContent must sync refs before immediate thread switch on /new");
    assert.ok(appSrc.includes("meetingKeyRef = useRef"), "meeting submissions must maintain independent idempotency key ref");
    assert.ok(appSrc.includes("clearOriginDraftContent(stillSameDraft)"), "delayed ack after switching threads must clear matching saved draft slot");
  }
  assert.ok(appSrc.includes('r?.disposition === "conflict"'), "Desk answerQuestion must handle conflict disposition");
}

// LiveBrowserDrawer pure state-machine & frame freshness checks
{
  const liveSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/components/LiveBrowserDrawer.tsx"), "utf8");
  const staleMatch = liveSrc.match(/export const STALE_FRAME_MS = [\s\S]*?;\n/);
  const transMatch = liveSrc.match(/export function transitionBrowserPhase[\s\S]*?\n\}\n/);
  const freshMatch = liveSrc.match(/export function frameFreshness[\s\S]*?\n\}\n/);
  assert.ok(staleMatch && transMatch && freshMatch, "extracted LiveBrowserDrawer helpers");
  const { transitionBrowserPhase, frameFreshness, STALE_FRAME_MS } = evalTs(
    `${staleMatch[0]}\n${transMatch[0]}\n${freshMatch[0]}\nmodule.exports = { transitionBrowserPhase, frameFreshness, STALE_FRAME_MS };`,
  );
  assert.equal(transitionBrowserPhase("watching", "take_requested"), "taking");
  assert.equal(transitionBrowserPhase("taking", "take_ok"), "human_control");
  assert.equal(transitionBrowserPhase("taking", "take_err"), "watching");
  assert.equal(transitionBrowserPhase("human_control", "ws_closed"), "paused", "disconnect during control MUST pause, never silently resume agent");
  assert.equal(transitionBrowserPhase("paused", "return_ok"), "watching");
  assert.equal(transitionBrowserPhase("human_control", "return_requested"), "returning");
  assert.equal(transitionBrowserPhase("returning", "return_err"), "paused");
  assert.equal(transitionBrowserPhase("returning", "return_ok"), "watching");
  assert.equal(frameFreshness(null, 10_000).stale, true);
  assert.equal(frameFreshness(10_000 - 2_000, 10_000).stale, false);
  assert.ok(frameFreshness(10_000 - 2_000, 10_000).label.startsWith("Live"));
  assert.equal(frameFreshness(10_000 - (STALE_FRAME_MS + 1_000), 10_000).stale, true);
  assert.ok(frameFreshness(10_000 - (STALE_FRAME_MS + 1_000), 10_000).label.startsWith("Stale"));
  assert.ok(liveSrc.includes("autoTake: false"), "LiveBrowserDrawer must never implicitly auto-take control");
  assert.ok(liveSrc.includes("}, [threadId, wsBase]);"), "LiveBrowserDrawer WS lifecycle must depend strictly on [threadId, wsBase]");
  assert.ok(liveSrc.includes("e.status === 404 || e.status === 409") && liveSrc.includes("unavailableRef.current = true"), "LiveBrowserDrawer must halt live-ws reconnect loops on 404/409");
  const briefSrc = fs.readFileSync(path.resolve(process.cwd(), "web/src/components/MorningBriefDeck.tsx"), "utf8");
  assert.ok(briefSrc.includes("Ledger #") && briefSrc.includes("ledger_anchor"), "MorningBriefDeck must surface receipt ledger anchor");
}

console.log("FRONTEND_ROUND5_OK: recipes.ts + MorningBriefDeck.tsx + MarkdownText.tsx + VoiceCaptureController + MemoryView + behavioral checks all passed!");
