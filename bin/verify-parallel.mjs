#!/usr/bin/env node
/** [LAYER: UI] */
// Parallel verification orchestrator mirroring GALXAI's `bin/verify-parallel.mjs`.
import { spawn } from "node:child_process";

const modeArg = process.argv.find((a) => a.startsWith("--mode=")) ?? "--mode=verify";
const mode = modeArg.split("=")[1] ?? "verify";

const active = new Set();
for (const sig of ["SIGINT", "SIGTERM"]) {
  process.on(sig, () => {
    for (const c of active) {
      try { c.kill("SIGTERM"); } catch {}
    }
    process.exit(130);
  });
}

function runStep(label, cmd, args) {
  return new Promise((resolve, reject) => {
    const t0 = Date.now();
    console.log(`[START] ${label}`);
    const child = spawn(cmd, args, { stdio: ["ignore", "pipe", "pipe"], env: process.env });
    active.add(child);
    const chunks = [];
    child.stdout.on("data", (d) => chunks.push(d));
    child.stderr.on("data", (d) => chunks.push(d));
    child.on("close", (code) => {
      active.delete(child);
      const sec = ((Date.now() - t0) / 1000).toFixed(2);
      const out = Buffer.concat(chunks).toString("utf8");
      if (code === 0) {
        console.log(`[OK] ${label} (${sec}s)`);
        resolve(out);
      } else {
        reject(new Error(`[FAIL] ${label} (exit ${code}):\n${out}`));
      }
    });
  });
}

async function runRustLane() {
  // Never run two Cargo commands concurrently against target/
  await runStep("rust:fmt", "cargo", ["fmt", "--all", "--", "--check"]);
  await runStep("rust:test", "cargo", ["test"]);
  await runStep("rust:clippy", "cargo", ["clippy", "--all-targets", "--no-deps", "--", "-D", "warnings"]);
}

async function runQuickGates() {
  await Promise.all([
    runStep("joy-check", process.execPath, ["bin/joy-check.mjs", ".", "--theme", "strict"]),
    runStep("security-policy", process.execPath, ["bin/security-policy-check.mjs"]),
    runStep("workspace-doctor", process.execPath, ["bin/workspace-doctor.mjs"]),
    runStep("docs-check", process.execPath, ["bin/docs-check.mjs", "."]),
    runStep("verify-worker", process.execPath, ["bin/verify-worker.mjs"]),
  ]);
}

async function main() {
  const t0 = Date.now();
  if (mode === "quick") {
    await runQuickGates();
  } else {
    await Promise.all([runQuickGates(), runRustLane()]);
  }
  console.log(`verify-parallel (${mode}) PASS in ${((Date.now() - t0) / 1000).toFixed(2)}s.`);
}

main().catch((err) => {
  console.error(err.message ?? err);
  process.exit(1);
});
