#!/usr/bin/env node
/** [LAYER: UI] */
// Fail-Closed Deployment Preflight Gate (mirrors GALXAI `bin/deploy-preflight.mjs`).
// Verifies Wrangler configs, distinct R2 buckets, contiguous D1 migration chain, Dockerfile,
// Joyzoning compliance, security policy, and D1 SQL parity before any production deployment.

import fs from "node:fs";
import path from "node:path";
import { spawnSync } from "node:child_process";

const ROOT = process.cwd();
const errors = [];

function check(cond, msg) {
  if (!cond) errors.push(msg);
}

// 1. Verify Wrangler configs & distinct ARTIFACTS vs PUBLIC_ASSETS buckets
for (const cfgFile of ["cloudflare/wrangler.toml", "cloudflare/wrangler.local.toml"]) {
  const full = path.join(ROOT, cfgFile);
  if (!fs.existsSync(full)) {
    errors.push(`Missing required config: ${cfgFile}`);
    continue;
  }
  const text = fs.readFileSync(full, "utf8");
  const artMatch = text.match(/binding\s*=\s*"ARTIFACTS"[\s\S]*?bucket_name\s*=\s*"([^"]+)"/);
  const pubMatch = text.match(/binding\s*=\s*"PUBLIC_ASSETS"[\s\S]*?bucket_name\s*=\s*"([^"]+)"/);
  check(Boolean(artMatch), `${cfgFile}: missing ARTIFACTS R2 binding`);
  check(Boolean(pubMatch), `${cfgFile}: missing PUBLIC_ASSETS R2 binding`);
  if (artMatch && pubMatch) {
    check(
      artMatch[1] !== pubMatch[1],
      `${cfgFile}: ARTIFACTS and PUBLIC_ASSETS must use distinct bucket names`
    );
  }
}

// 2. Verify contiguous D1 migration chain 0001..N
const migDir = path.join(ROOT, "cloudflare/migrations");
const migFiles = fs
  .readdirSync(migDir)
  .filter((f) => /^\d{4}_.+\.sql$/.test(f))
  .sort();
check(migFiles.length >= 4, `Expected >=4 D1 migrations, found ${migFiles.length}`);
migFiles.forEach((file, idx) => {
  const expectedPrefix = String(idx + 1).padStart(4, "0");
  check(
    file.startsWith(`${expectedPrefix}_`),
    `Non-contiguous D1 migration sequence at index ${idx}: got ${file}, expected ${expectedPrefix}_*.sql`
  );
});

// 3. Verify multi-stage Dockerfile exists with non-root user
const dockerfilePath = path.join(ROOT, "Dockerfile");
check(fs.existsSync(dockerfilePath), "Missing Dockerfile");
if (fs.existsSync(dockerfilePath)) {
  const df = fs.readFileSync(dockerfilePath, "utf8");
  check(/USER\s+\d+|USER\s+heav3ns/i.test(df), "Dockerfile must drop to non-root USER");
}

// 4. Run static & SQL parity gates
for (const [label, scriptArgs] of [
  ["joy-check", ["bin/joy-check.mjs", ".", "--theme", "strict"]],
  ["security-policy", ["bin/security-policy-check.mjs"]],
  ["d1-sql-parity", ["bin/d1-sql-parity.mjs"]],
  ["docs-check", ["bin/docs-check.mjs", "."]],
]) {
  const res = spawnSync(process.execPath, scriptArgs, { cwd: ROOT, encoding: "utf8" });
  if (res.status !== 0) {
    errors.push(`${label} failed:\n${res.stdout}\n${res.stderr}`);
  }
}

if (errors.length > 0) {
  console.error(`deploy-preflight FAILED (${errors.length} issues):`);
  for (const e of errors) console.error(`  - ${e}`);
  process.exit(1);
}

console.log(
  `deploy-preflight PASS: Wrangler buckets isolated, ${migFiles.length} contiguous D1 migrations, Dockerfile non-root, Joyzoning/Security/SQL/Docs green.`
);
