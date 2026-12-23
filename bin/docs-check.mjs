#!/usr/bin/env node
/** [LAYER: UI] */
// Deterministic documentation, layer-tag, relative-link, and Code-to-Doc map validator.
import fs from "node:fs";
import path from "node:path";

const root = path.resolve(process.argv[2] && !process.argv[2].startsWith("-") ? process.argv[2] : ".");
const errors = [];

const requiredFiles = [
  "README.md",
  "AGENTS.md",
  "CHANGELOG.md",
  "SECURITY.md",
  "docs/ARCHITECTURE.md",
  "docs/API_CONTRACT.md",
  "docs/CODE_TO_DOC_MAP.md",
  "docs/OPERATIONS.md",
];

for (const rel of requiredFiles) {
  if (!fs.existsSync(path.join(root, rel))) {
    errors.push(`Missing required documentation file: ${rel}`);
  }
}

function walkMd(dir, out = []) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if ([".git", "target", "node_modules", ".heav3ns-local", ".joy-state"].includes(entry.name)) continue;
    const abs = path.join(dir, entry.name);
    if (entry.isDirectory()) walkMd(abs, out);
    else if (entry.isFile() && entry.name.endsWith(".md")) out.push(abs);
  }
  return out;
}

const mdFiles = walkMd(root);
for (const abs of mdFiles) {
  const rel = path.relative(root, abs).split(path.sep).join("/");
  const text = fs.readFileSync(abs, "utf8");
  if (!/<!--\s*\[LAYER:\s*[A-Z]+\]\s*-->/.test(text.slice(0, 2000))) {
    errors.push(`${rel}: missing <!-- [LAYER: UI] --> header comment`);
  }
  if (/file:\/\/\/Users\//.test(text)) {
    errors.push(`${rel}: contains forbidden absolute file:///Users/ link`);
  }
  const clean = text.replace(/```[\s\S]*?```/g, "").replace(/`[^`\n]+`/g, "");
  for (const m of clean.matchAll(/\[[^\]]+\]\(([^)#]+)(?:#[^)]+)?\)/g)) {
    const target = m[1].trim();
    if (/^(?:https?:|mailto:|#)/i.test(target)) continue;
    const resolved = path.resolve(path.dirname(abs), target);
    if (!fs.existsSync(resolved)) {
      errors.push(`${rel}: broken relative link -> ${target}`);
    }
  }
}

if (errors.length > 0) {
  console.error(`docs-check FAILED (${errors.length} issues):`);
  for (const e of errors) console.error(`  - ${e}`);
  process.exit(1);
}
console.log(`docs-check PASS: ${mdFiles.length} markdown files verified.`);
