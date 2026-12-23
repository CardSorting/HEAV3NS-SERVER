#!/usr/bin/env node
/** [LAYER: UI] */
// Static + Dynamic D1 SQL Parity Gate mirroring GALXAI `bin/d1-sql-parity.mjs`.
// Compiles every D1 SQL query literal in `cloudflare/src/*.ts` against the live migrated
// `cloudflare/migrations/*.sql` schema inside Node 22 built-in `node:sqlite`.
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

export function verifySqlParityAgainstD1(root) {
  const errors = [];
  const migDir = path.join(root, "cloudflare/migrations");
  const db = new DatabaseSync(":memory:");
  db.exec("PRAGMA foreign_keys = ON;");

  const migrations = fs
    .readdirSync(migDir)
    .filter((f) => f.endsWith(".sql"))
    .sort();
  for (const file of migrations) {
    db.exec(fs.readFileSync(path.join(migDir, file), "utf8"));
  }

  const srcDir = path.join(root, "cloudflare/src");
  const files = fs
    .readdirSync(srcDir)
    .filter((f) => f.endsWith(".ts") && !f.endsWith(".d.ts") && !f.endsWith("_do.ts"));

  let checkedQueries = 0;
  for (const file of files) {
    const text = fs.readFileSync(path.join(srcDir, file), "utf8");
    for (const m of text.matchAll(/\.prepare\(\s*([`'"])([\s\S]*?)\1\s*\)/g)) {
      const sql = m[2].trim();
      if (!sql || sql.includes("${")) continue;
      checkedQueries += 1;
      const numberedParams = Array.from(sql.matchAll(/\?(\d+)/g)).map((x) => Number(x[1]));
      const maxParam = numberedParams.length > 0 ? Math.max(...numberedParams) : 0;
      if (maxParam > 100) {
        errors.push(`cloudflare/src/${file}: query exceeds Cloudflare D1 100-param limit (${maxParam})`);
      }
      try {
        db.prepare(sql);
      } catch (err) {
        errors.push(`cloudflare/src/${file}: D1 SQL compile error for [${sql.slice(0, 80)}]: ${err.message}`);
      }
    }
  }
  return { errors, checkedQueries };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { errors, checkedQueries } = verifySqlParityAgainstD1(process.cwd());
  if (errors.length > 0) {
    console.error(`d1-sql-parity FAILED (${errors.length} errors):`);
    for (const e of errors) console.error(`  - ${e}`);
    process.exit(1);
  }
  console.log(`d1-sql-parity PASS: ${checkedQueries} D1 queries compiled against migrated schema.`);
}
