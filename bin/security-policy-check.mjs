#!/usr/bin/env node
/** [LAYER: UI] */
// Static security policy gate mirroring GALXAI's `bin/security-policy-check.mjs`.
import fs from "node:fs";
import path from "node:path";

const root = process.cwd();
const errors = [];

function walk(dirRel, extRe, out = []) {
  const absDir = path.join(root, dirRel);
  if (!fs.existsSync(absDir)) return out;
  for (const entry of fs.readdirSync(absDir, { withFileTypes: true })) {
    if (entry.isDirectory() && [".git", "target", "node_modules", ".heav3ns-local", ".joy-state"].includes(entry.name)) {
      continue;
    }
    const rel = `${dirRel}/${entry.name}`;
    if (entry.isDirectory()) walk(rel, extRe, out);
    else if (entry.isFile() && extRe.test(entry.name)) out.push(rel);
  }
  return out;
}

// 1. No hardcoded /Users/... paths
for (const dir of ["src", "cloudflare", "bin", "docs"]) {
  for (const rel of walk(dir, /\.(?:rs|ts|mjs|md|toml|sql)$/i)) {
    if (rel === "bin/security-policy-check.mjs") continue;
    const text = fs.readFileSync(path.join(root, rel), "utf8");
    const cleaned = rel.endsWith(".md") ? text.replace(/`[^`\n]+`/g, "") : text;
    if (/\/Users\/[A-Za-z0-9._-]+\//.test(cleaned)) {
      errors.push(`${rel}: contains hardcoded machine-specific '/Users/...' path`);
    }
  }
}

// 2. Distinct ARTIFACTS vs PUBLIC_ASSETS R2 buckets in both wrangler configs
function extractBucket(toml, binding) {
  for (const block of toml.split(/^\s*\[\[r2_buckets\]\]\s*$/m).slice(1)) {
    const body = block.split(/^\s*\[/m)[0] ?? block;
    if (new RegExp(`^\\s*binding\\s*=\\s*"${binding}"\\s*$`, "m").test(body)) {
      const m = body.match(/^\s*bucket_name\s*=\s*"([^"]+)"\s*$/m);
      if (m) return m[1];
    }
  }
  return null;
}

for (const wranglerRel of ["cloudflare/wrangler.toml", "cloudflare/wrangler.local.toml"]) {
  const toml = fs.readFileSync(path.join(root, wranglerRel), "utf8");
  const priv = extractBucket(toml, "ARTIFACTS");
  const pub = extractBucket(toml, "PUBLIC_ASSETS");
  if (!priv || !pub) {
    errors.push(`${wranglerRel}: must declare both ARTIFACTS and PUBLIC_ASSETS R2 buckets`);
  } else if (priv.toLowerCase() === pub.toLowerCase()) {
    errors.push(`${wranglerRel}: ARTIFACTS (${priv}) and PUBLIC_ASSETS (${pub}) must be distinct buckets`);
  }
}

// 3. No destructive INSERT OR REPLACE on protected SQL tables
const sqlFiles = [
  ...walk("src", /\.rs$/),
  ...walk("cloudflare/src", /\.ts$/),
  ...walk("cloudflare/migrations", /\.sql$/),
];
for (const rel of sqlFiles) {
  const text = fs.readFileSync(path.join(root, rel), "utf8");
  if (/\b(?:INSERT\s+OR\s+REPLACE|REPLACE\s+INTO)\b/i.test(text)) {
    errors.push(`${rel}: forbidden destructive INSERT OR REPLACE / REPLACE INTO (use ON CONFLICT DO UPDATE)`);
  }
}

if (errors.length > 0) {
  console.error(`security-policy-check FAILED (${errors.length} issues):`);
  for (const e of errors) console.error(`  - ${e}`);
  process.exit(1);
}
console.log("security-policy-check PASS: R2 isolation, safe SQL upserts, and path hygiene verified.");
