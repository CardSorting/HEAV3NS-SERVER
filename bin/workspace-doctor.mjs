#!/usr/bin/env node
/** [LAYER: UI] */
// Workspace Health, D1 Migration Chain (`0001..0002`), Wrangler Bindings & CRC32 Doctor.
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { verifySqlParityAgainstD1 } from "./d1-sql-parity.mjs";

const root = process.cwd();
const errors = [];

// 1. Validate full D1 migration chain in node:sqlite with foreign_keys ON
const migDir = path.join(root, "cloudflare/migrations");
const migrations = fs
  .readdirSync(migDir)
  .filter((f) => f.endsWith(".sql"))
  .sort();

if (migrations.length === 0) {
  errors.push("cloudflare/migrations: no SQL migrations found");
} else {
  const seenPrefixes = new Set();
  const db = new DatabaseSync(":memory:");
  db.exec("PRAGMA foreign_keys = ON;");
  for (const file of migrations) {
    const prefix = file.match(/^(\d{4})_/)?.[1];
    if (!prefix) {
      errors.push(`cloudflare/migrations/${file}: filename must start with 4-digit prefix`);
    } else if (seenPrefixes.has(prefix)) {
      errors.push(`cloudflare/migrations/${file}: duplicate prefix ${prefix}`);
    } else {
      seenPrefixes.add(prefix);
    }
    try {
      db.exec(fs.readFileSync(path.join(migDir, file), "utf8"));
    } catch (err) {
      errors.push(`cloudflare/migrations/${file}: SQL error: ${err.message}`);
    }
  }
  const fkIssues = db.prepare("PRAGMA foreign_key_check").all();
  if (fkIssues.length > 0) {
    errors.push(`D1 foreign_key_check failed: ${JSON.stringify(fkIssues)}`);
  }
  const integrity = db.prepare("PRAGMA integrity_check").all();
  if (integrity[0]?.integrity_check !== "ok") {
    errors.push(`D1 integrity_check failed: ${JSON.stringify(integrity)}`);
  }
}

// 2. Verify required Cloudflare bindings in both wrangler.toml and wrangler.local.toml
const requiredBindings = [
  'binding = "DB"',
  'binding = "ARTIFACTS"',
  'binding = "PUBLIC_ASSETS"',
  'binding = "TOKEN_CACHE"',
  'binding = "DISPATCH_QUEUE"',
  'name = "STREAM_HUB"',
  'name = "SINGLE_FLIGHT"',
  'name = "GAME_COORDINATION"',
  'name = "HEAV3NS_CONTAINER"',
];
for (const rel of ["cloudflare/wrangler.toml", "cloudflare/wrangler.local.toml"]) {
  const text = fs.readFileSync(path.join(root, rel), "utf8");
  for (const needle of requiredBindings) {
    if (!text.includes(needle)) {
      errors.push(`${rel}: missing required binding (${needle})`);
    }
  }
}

// 3. Verify package.json script targets exist
const pkg = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8"));
for (const [name, cmd] of Object.entries(pkg.scripts ?? {})) {
  const m = cmd.match(/\bnode\s+(bin\/[^\s]+)/);
  if (m && !fs.existsSync(path.join(root, m[1]))) {
    errors.push(`package.json script '${name}' points to missing file ${m[1]}`);
  }
}

// 4. Verify static + dynamic D1 SQL query parity against migrated schema
const sqlParity = verifySqlParityAgainstD1(root);
errors.push(...sqlParity.errors);

if (errors.length > 0) {
  console.error(`workspace-doctor FAILED (${errors.length} issues):`);
  for (const e of errors) console.error(`  - ${e}`);
  process.exit(1);
}
console.log(
  `workspace-doctor PASS: ${migrations.length} D1 migrations, ${sqlParity.checkedQueries} D1 queries, Wrangler bindings, and scripts healthy.`
);
