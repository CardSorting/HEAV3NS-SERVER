#!/usr/bin/env node
/** [LAYER: UI] */
// One-command local dev stack launcher for HEAV3NS-SERVER (+ optional local Wrangler Worker).
import { spawn } from "node:child_process";
import path from "node:path";

const root = process.cwd();
const withWorker = process.argv.includes("--with-worker");
const children = [];

function shutdown() {
  for (const child of children) {
    try { child.kill("SIGTERM"); } catch {}
  }
  process.exit(0);
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

const env = {
  ...process.env,
  HEAV3NS_LOCAL: "1",
  HEAV3NS_BIND: process.env.HEAV3NS_BIND ?? "127.0.0.1:8080",
  HEAV3NS_DATA_DIR: process.env.HEAV3NS_DATA_DIR ?? path.join(root, ".heav3ns-local/data"),
  HEAV3NS_ASSETS_DIR:
    process.env.HEAV3NS_ASSETS_DIR ?? path.resolve(root, "../HEAV3NS-CLIENT/staging/assets"),
};

console.log(`[local-dev] Starting heav3ns-server on http://${env.HEAV3NS_BIND}...`);
children.push(spawn("cargo", ["run", "--", "serve", "--local"], { cwd: root, env, stdio: "inherit" }));

if (withWorker) {
  console.log("[local-dev] Starting local Cloudflare Worker on http://127.0.0.1:8787...");
  const workerEnv = { ...process.env, CI: "1", WRANGLER_SEND_METRICS: "false" };
  delete workerEnv.CLOUDFLARE_API_TOKEN;
  children.push(
    spawn(
      "npx",
      ["--yes", "wrangler", "dev", "--local", "--config", "wrangler.local.toml", "--port", "8787"],
      { cwd: path.join(root, "cloudflare"), env: workerEnv, stdio: "inherit" }
    )
  );
}
