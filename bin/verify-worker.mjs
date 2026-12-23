#!/usr/bin/env node
/** [LAYER: UI] */
// Verifies Cloudflare Worker TypeScript types + node:sqlite Durable Object test suite.
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

const root = process.cwd();
const tscCandidates = [
  path.resolve(root, "node_modules/typescript/bin/tsc"),
  path.resolve(root, "../HEAV3NS-CLIENT/web/node_modules/typescript/bin/tsc"),
];
const tscBin = tscCandidates.find((p) => fs.existsSync(p));

if (tscBin) {
  const typecheck = spawnSync(process.execPath, [tscBin, "-p", "cloudflare/tsconfig.json", "--noEmit"], {
    cwd: root,
    stdio: "inherit",
  });
  if (typecheck.status !== 0) {
    process.exit(typecheck.status ?? 1);
  }
} else {
  console.log("[verify-worker] tsc not installed locally; proceeding to node:sqlite Worker/DO tests.");
}

const tests = spawnSync(process.execPath, ["--test", "cloudflare/tests/worker-edge-parity.test.mjs"], {
  cwd: root,
  stdio: "inherit",
});
process.exit(tests.status ?? 1);
