import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";
import ts from "../web/node_modules/typescript/lib/typescript.js";

function loadTsModule(relPath) {
  const full = path.resolve(process.cwd(), relPath);
  const src = fs.readFileSync(full, "utf8");
  const { outputText } = ts.transpileModule(src, {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.React },
  });
  const mod = { exports: {} };
  const fakeRequire = (id) => {
    if (id.startsWith(".")) return {};
    return {};
  };
  vm.runInNewContext(outputText, { module: mod, exports: mod.exports, require: fakeRequire, URL });
  return mod.exports;
}

// 1. Test web/src/recipes.ts
const recipes = loadTsModule("web/src/recipes.ts");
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
const { outputText: briefJs } = ts.transpileModule(`${pureBrief}\nmodule.exports = { normalizeBriefCards };`, {
  compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
});
const briefMod = { exports: {} };
vm.runInNewContext(briefJs, { module: briefMod, exports: briefMod.exports });
const { normalizeBriefCards } = briefMod.exports;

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

console.log("FRONTEND_ROUND5_OK: recipes.ts + MorningBriefDeck.tsx all assertions passed!");
