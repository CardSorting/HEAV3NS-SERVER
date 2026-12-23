#!/usr/bin/env node
/** [LAYER: UI] */
// Strict 5-layer Joyzoning + Principle of Geographic Alignment (PGA) + import direction linter.
import fs from "node:fs";
import path from "node:path";

const root = path.resolve(process.argv[2] && !process.argv[2].startsWith("-") ? process.argv[2] : ".");
const cfg = JSON.parse(fs.readFileSync(path.join(root, "stability.config.json"), "utf8"));
const excludes = new Set(cfg.exclude ?? []);
const compositionRoots = new Set(cfg.compositionRoots ?? []);
const errors = [];

const LAYER_ORDER = ["plumbing", "domain", "infrastructure", "core", "ui"];
const ALLOWED_IMPORTS = {
  plumbing: new Set(["plumbing"]),
  domain: new Set(["domain", "plumbing"]),
  infrastructure: new Set(["infrastructure", "domain", "plumbing"]),
  core: new Set(["core", "domain", "plumbing"]),
  ui: new Set(["ui", "core", "domain", "plumbing"]),
};

function expectedLayer(rel) {
  for (const [layer, spec] of Object.entries(cfg.layers)) {
    for (const p of spec.paths ?? []) {
      if (rel === p || rel.startsWith(`${p}/`)) return layer;
    }
  }
  return null;
}

function walk(dir, out = []) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (excludes.has(entry.name)) continue;
    const abs = path.join(dir, entry.name);
    if (entry.isDirectory()) walk(abs, out);
    else if (entry.isFile()) out.push(abs);
  }
  return out;
}

const CHECK_EXT = /\.(?:rs|ts|mjs|sql|md|toml)$/i;
let checked = 0;

for (const abs of walk(root)) {
  const rel = path.relative(root, abs).split(path.sep).join("/");
  if (!CHECK_EXT.test(rel) && rel !== "Dockerfile") continue;
  const expected = expectedLayer(rel);
  if (!expected) continue;
  checked += 1;

  const text = fs.readFileSync(abs, "utf8");
  const head = text.slice(0, 10_000);
  const tagMatch = head.match(/\[LAYER:\s*([A-Z]+)\]/);
  if (!tagMatch) {
    errors.push(`${rel}: missing [LAYER: ${expected.toUpperCase()}] header tag`);
  } else if (tagMatch[1].toLowerCase() !== expected) {
    errors.push(`${rel}: PGA mismatch — declared [LAYER: ${tagMatch[1]}], path requires ${expected.toUpperCase()}`);
  }

  const lineCount = text.split("\n").length;
  if (lineCount > (cfg.global?.fileSizeTiers?.hardSimplicityCap ?? 2500)) {
    errors.push(`${rel}: exceeds hard simplicity cap (${lineCount} lines)`);
  }

  if (rel.endsWith(".rs") && !compositionRoots.has(rel)) {
    const allowed = ALLOWED_IMPORTS[expected] ?? new Set(LAYER_ORDER);
    for (const m of text.matchAll(/\bcrate::(plumbing|domain|infrastructure|core|ui)\b/g)) {
      const target = m[1];
      if (!allowed.has(target)) {
        errors.push(`${rel}: forbidden cross-layer import crate::${target} from ${expected.toUpperCase()}`);
      }
    }
    if (expected === "domain" && /\b(?:std::fs|std::net|tokio::net|reqwest::)\b/.test(text)) {
      errors.push(`${rel}: DOMAIN layer violates 0% I/O invariant`);
    }
  }
}

if (errors.length > 0) {
  console.error(`joy-check FAILED (${errors.length} violations across ${checked} files):`);
  for (const err of errors) console.error(`  - ${err}`);
  process.exit(1);
}
console.log(`joy-check PASS: ${checked} files verified under strict 5-layer Joyzoning.`);
