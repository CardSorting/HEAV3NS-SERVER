#!/usr/bin/env node
/** [LAYER: UI] */
// Concurrency-safe HEAV3NS-SERVER Cloudflare Worker + Container deploy orchestrator
// (mirrors GALXAI's `bin/deploy.mjs` with PID lock, CI=1, and OAuth token cleanup).
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const LOCK_DIR = path.join(ROOT, ".joy-state");
const LOCK_PATH = path.join(LOCK_DIR, "deploy.lock");

function isPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err && err.code === "EPERM";
  }
}

function acquireDeployLock() {
  fs.mkdirSync(LOCK_DIR, { recursive: true });
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const fd = fs.openSync(LOCK_PATH, "wx");
      fs.writeFileSync(fd, JSON.stringify({ pid: process.pid, startedAt: new Date().toISOString() }));
      fs.closeSync(fd);
      return () => {
        try { fs.rmSync(LOCK_PATH, { force: true }); } catch {}
      };
    } catch (err) {
      if (!err || err.code !== "EEXIST") throw err;
      try {
        const parsed = JSON.parse(fs.readFileSync(LOCK_PATH, "utf8"));
        if (!isPidAlive(parsed?.pid)) {
          fs.rmSync(LOCK_PATH, { force: true });
          continue;
        }
        console.error(`Another deployment is already active (PID ${parsed.pid}).`);
        process.exit(1);
      } catch {
        fs.rmSync(LOCK_PATH, { force: true });
      }
    }
  }
  process.exit(1);
}

const mode = process.argv[2] ?? "all";
if (!["all", "worker", "migrations"].includes(mode)) {
  console.error("Usage: node bin/deploy.mjs [all|worker|migrations]");
  process.exit(2);
}

function runStep(cmd, args, cwd) {
  const env = { ...process.env, DOCKER_BUILDKIT: "1", CI: "1", WRANGLER_SEND_METRICS: "false" };
  delete env.CLOUDFLARE_API_TOKEN;
  const res = spawnSync(cmd, args, {
    cwd,
    env,
    stdio: ["ignore", "inherit", "inherit"],
  });
  if (res.status !== 0) {
    process.exit(res.status ?? 1);
  }
}

const release = acquireDeployLock();
try {
  const cfDir = path.join(ROOT, "cloudflare");
  if (mode === "all" || mode === "migrations") {
    runStep("npx", ["--yes", "wrangler", "d1", "migrations", "apply", "heav3ns-ledger", "--remote"], cfDir);
  }
  if (mode === "all" || mode === "worker") {
    runStep("npx", ["--yes", "wrangler", "deploy"], cfDir);
  }
} finally {
  release();
}
