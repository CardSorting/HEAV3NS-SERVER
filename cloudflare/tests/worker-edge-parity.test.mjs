// [LAYER: INFRASTRUCTURE]
// Cloudflare Worker & Durable Object integration tests backed by Node 22 built-in `node:sqlite`
// (mirrors GALXAI's zero-Miniflare `cloudflare/tests/*.test.mjs` pattern).
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath, pathToFileURL } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CF_ROOT = path.resolve(__dirname, "..");

async function loadTranspiledWorkerModules() {
  // Prefer local TypeScript compiler if present, otherwise use Node's built-in stripTypeScriptTypes
  // or locate TypeScript from sibling HEAV3NS-CLIENT/web/node_modules.
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "heav3ns-cf-test-"));
  const srcDir = path.join(CF_ROOT, "src");
  const tsFiles = fs
    .readdirSync(srcDir)
    .filter((f) => f.endsWith(".ts") && !f.endsWith(".d.ts"));

  let tsMod = null;
  for (const candidate of [
    path.resolve(CF_ROOT, "../node_modules/typescript/lib/typescript.js"),
    path.resolve(CF_ROOT, "../../HEAV3NS-CLIENT/web/node_modules/typescript/lib/typescript.js"),
  ]) {
    if (fs.existsSync(candidate)) {
      tsMod = (await import(pathToFileURL(candidate).href)).default;
      break;
    }
  }

  for (const file of tsFiles) {
    const raw = fs.readFileSync(path.join(srcDir, file), "utf8");
    let js;
    if (tsMod) {
      js = tsMod.transpileModule(raw, {
        compilerOptions: {
          module: tsMod.ModuleKind.ESNext,
          target: tsMod.ScriptTarget.ES2022,
        },
      }).outputText;
    } else {
      const { stripTypeScriptTypes } = await import("node:module");
      js = stripTypeScriptTypes(raw, { mode: "strip" });
    }
    js = js.replace(/from\s+["'](\.\/[^"']+)["']/g, (_m, rel) =>
      rel.endsWith(".mjs") ? `from "${rel}"` : `from "${rel}.mjs"`
    );
    const outName = file.replace(/\.ts$/, ".mjs");
    fs.writeFileSync(path.join(tmpDir, outName), js, "utf8");
  }

  const workerMod = await import(pathToFileURL(path.join(tmpDir, "worker.mjs")).href);
  return { workerMod, tmpDir };
}

function createSqliteDoState() {
  const db = new DatabaseSync(":memory:");
  const kv = new Map();
  let alarmAt = null;
  const acceptedSockets = [];
  const sql = {
    exec(query, ...params) {
      const trimmed = query.trim();
      if (params.length === 0 && trimmed.includes(";") && /^CREATE\s+/i.test(trimmed)) {
        db.exec(trimmed);
        return { toArray: () => [], one: () => ({}) };
      }
      const stmt = db.prepare(trimmed);
      if (/^(SELECT|PRAGMA)/i.test(trimmed) || /\bRETURNING\b/i.test(trimmed)) {
        const rows = stmt.all(...params);
        return {
          toArray: () => rows,
          one: () => rows[0],
        };
      }
      stmt.run(...params);
      return { toArray: () => [], one: () => ({}) };
    },
  };
  return {
    db,
    storage: {
      sql,
      async get(key) {
        return kv.get(key);
      },
      async put(key, val) {
        kv.set(key, val);
      },
      async delete(key) {
        return kv.delete(key);
      },
      async deleteAll() {
        kv.clear();
      },
      async list() {
        return new Map(kv);
      },
      async setAlarm(ts) {
        alarmAt = ts;
      },
      async deleteAlarm() {
        alarmAt = null;
      },
    },
    getAlarm: () => alarmAt,
    waitUntil(p) {
      Promise.resolve(p).catch(() => {});
    },
    acceptWebSocket(ws, tags = []) {
      acceptedSockets.push({ ws, tags });
    },
    getWebSockets(tag) {
      if (!tag) return acceptedSockets.map((s) => s.ws);
      return acceptedSockets.filter((s) => s.tags.includes(tag)).map((s) => s.ws);
    },
  };
}

function createSqliteD1() {
  const db = new DatabaseSync(":memory:");
  db.exec("PRAGMA foreign_keys = ON;");
  const migDir = path.join(CF_ROOT, "migrations");
  for (const file of fs.readdirSync(migDir).filter((f) => f.endsWith(".sql")).sort()) {
    db.exec(fs.readFileSync(path.join(migDir, file), "utf8"));
  }
  const prepare = (query) => {
    let bindings = [];
    const stmtApi = {
      bind(...vals) {
        bindings = vals;
        return stmtApi;
      },
      async first() {
        const rows = db.prepare(query).all(...bindings);
        return rows[0] ?? null;
      },
      async all() {
        return { results: db.prepare(query).all(...bindings) };
      },
      async run() {
        db.prepare(query).run(...bindings);
        return { success: true };
      },
    };
    return stmtApi;
  };
  return {
    db,
    prepare,
    async batch(stmts) {
      const out = [];
      for (const s of stmts) out.push(await s.run());
      return out;
    },
  };
}

test("GameStreamHubDO, GameCoordinationDO, SingleFlightDO & Worker edge parity", async () => {
  const { workerMod, tmpDir } = await loadTranspiledWorkerModules();
  try {
    const worker = workerMod.default;
    const { GameStreamHubDO, GameCoordinationDO, SingleFlightDO } = workerMod;

    // 1. GameCoordinationDO linearizable CAS, lease, and rate limit
    const coordState = createSqliteDoState();
    const coordDo = new GameCoordinationDO(coordState, {});
    const cas1 = await (
      await coordDo.fetch(
        new Request("http://coord.internal/cas", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ key: "roster:acc1", expected_version: 0, value_b64: "ZGF0YQ==" }),
        })
      )
    ).json();
    assert.equal(cas1.committed, true);
    assert.equal(cas1.version, 1);

    const casConflict = await coordDo.fetch(
      new Request("http://coord.internal/cas", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ key: "roster:acc1", expected_version: 0, value_b64: "c3RhbGU=" }),
      })
    );
    assert.equal(casConflict.status, 409);

    const lease1 = await coordDo.fetch(
      new Request("http://coord.internal/lease/acquire", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ lock_key: "guild:g1", owner: "worker-a", ttl_ms: 5000 }),
      })
    );
    assert.equal(lease1.status, 200);
    const leaseConflict = await coordDo.fetch(
      new Request("http://coord.internal/lease/acquire", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ lock_key: "guild:g1", owner: "worker-b", ttl_ms: 5000 }),
      })
    );
    assert.equal(leaseConflict.status, 409);

    // 2. SingleFlightDO leader vs follower deduplication
    const sfDo = new SingleFlightDO(createSqliteDoState(), {});
    const sf1 = await (
      await sfDo.fetch(
        new Request("http://sf.internal/acquire", {
          method: "POST",
          body: JSON.stringify({ identity: "wish:acc1", payload_digest: "abc" }),
        })
      )
    ).json();
    assert.equal(sf1.role, "leader");
    const sf2 = await (
      await sfDo.fetch(
        new Request("http://sf.internal/acquire", {
          method: "POST",
          body: JSON.stringify({ identity: "wish:acc1", payload_digest: "abc" }),
        })
      )
    ).json();
    assert.equal(sf2.role, "follower");
    assert.equal(sf2.run_id, sf1.run_id);

    // 3. GameStreamHubDO publish + stats
    const hubDo = new GameStreamHubDO(createSqliteDoState(), {});
    const pub = await (
      await hubDo.fetch(
        new Request("http://stream.internal/publish", {
          method: "POST",
          body: JSON.stringify({ event: "chat.message", data: { sender: "Elsword", text: "Hi!" } }),
        })
      )
    ).json();
    assert.equal(pub.ok, true);
    assert.equal(pub.id, 1);

    const stats = await (await hubDo.fetch(new Request("http://stream.internal/stats"))).json();
    assert.equal(stats.published_events, 1);

    // 4. Full Worker fetch: /healthz, /readyz, R2 PUBLIC_ASSETS CDN + ETag, /internal secret gate, Cron outbox
    const d1 = createSqliteD1();
    const sentBatches = [];
    const r2Public = new Map([
      [
        "manifest.json",
        {
          key: "manifest.json",
          etag: "sha256-test-manifest",
          size: 16,
          httpMetadata: { contentType: "application/json" },
          body: new TextEncoder().encode('{"heroes":8}'),
        },
      ],
    ]);
    const env = {
      DB: d1,
      ARTIFACTS: { async get() { return null; }, async delete() {} },
      PUBLIC_ASSETS: {
        async get(k) {
          const item = r2Public.get(k);
          if (!item) return null;
          return {
            ...item,
            body: new ReadableStream({
              start(ctrl) {
                ctrl.enqueue(item.body);
                ctrl.close();
              },
            }),
          };
        },
        async delete() {},
      },
      TOKEN_CACHE: { async get() { return null; }, async put() {} },
      DISPATCH_QUEUE: {
        async sendBatch(items) {
          sentBatches.push(...items);
        },
      },
      STREAM_HUB: { idFromName: (n) => n, get: () => hubDo },
      GAME_COORDINATION: { idFromName: (n) => n, get: () => coordDo },
      SINGLE_FLIGHT: { idFromName: (n) => n, get: () => sfDo },
      HEAV3NS_CONTAINER: {
        idFromName: (n) => n,
        get: () => ({
          async fetch() {
            return Response.json({ ok: true, proxied: true });
          },
        }),
      },
      HEAV3NS_INTERNAL_SECRET: "test-internal-secret-1234",
      HEAV3NS_CORS_ORIGINS: "http://127.0.0.1:5178",
    };

    const hz = await worker.fetch(new Request("https://api.heav3ns.example/healthz"), env);
    assert.equal(hz.status, 200);
    assert.equal(hz.headers.get("x-content-type-options"), "nosniff");
    assert.ok(hz.headers.get("server-timing")?.includes("edge_total"));

    const rz = await worker.fetch(new Request("https://api.heav3ns.example/readyz"), env);
    assert.equal(rz.status, 200);
    assert.equal((await rz.json()).ready, true);

    const assetResp = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/assets/manifest.json"),
      env
    );
    assert.equal(assetResp.status, 200);
    assert.equal(assetResp.headers.get("etag"), '"sha256-test-manifest"');

    const asset304 = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/assets/manifest.json", {
        headers: { "if-none-match": '"sha256-test-manifest"' },
      }),
      env
    );
    assert.equal(asset304.status, 304);

    // Internal secret fail-closed check
    const denied = await worker.fetch(
      new Request("https://api.heav3ns.example/internal/stream/global/stats"),
      env
    );
    assert.equal(denied.status, 403);

    const allowed = await worker.fetch(
      new Request("https://api.heav3ns.example/internal/stream/global/stats", {
        headers: { "x-heav3ns-internal-secret": "test-internal-secret-1234" },
      }),
      env
    );
    assert.equal(allowed.status, 200);

    // Cron outbox sweep dispatches pending D1 outbox events to DISPATCH_QUEUE
    await d1
      .prepare(
        `INSERT INTO outbox_dispatch (event_id, topic, payload_json, attempts, dispatched, created_at)
         VALUES (?1, ?2, ?3, 0, 0, ?4)`
      )
      .bind("out_1", "guild.created", '{"name":"Velder"}', new Date().toISOString())
      .run();
    await worker.scheduled({ cron: "*/1 * * * *", scheduledTime: Date.now() }, env);
    assert.equal(sentBatches.length, 1);
    assert.equal(sentBatches[0].body.event_id, "out_1");

    // 5. Zenith Edge Hardening Parity: Bounce House 64 KiB body cap (413), DO /del tombstones + /changes,
    //    StreamHubDO /publish-batch, and A-EDGE-03 eviction retry safety.
    const bigReq = new Request("https://api.heav3ns.example/v1/cashshop/purchase", {
      method: "POST",
      headers: { "content-type": "application/json", "content-length": "70000" },
      body: "x".repeat(16),
    });
    const bigResp = await worker.fetch(bigReq, env);
    assert.equal(bigResp.status, 413);

    // GameCoordinationDO /del writes ABA-safe monotonic tombstone + /changes emits delete event
    const delResp = await (
      await coordDo.fetch(
        new Request("http://coord.internal/del", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ keys: ["roster:acc1"] }),
        })
      )
    ).json();
    assert.equal(delResp.deleted, 1);
    const afterDel = await (
      await coordDo.fetch(new Request("http://coord.internal/state?key=roster:acc1"))
    ).json();
    assert.equal(afterDel.exists, false);
    assert.equal(afterDel.version, 2); // Monotonic tombstone > version 1

    const changes = await (
      await coordDo.fetch(new Request("http://coord.internal/changes?since=0"))
    ).json();
    assert.equal(changes.ok, true);
    assert.ok(changes.changes.length >= 2);

    // GameStreamHubDO /publish-batch
    const batchPub = await (
      await hubDo.fetch(
        new Request("http://stream.internal/publish-batch", {
          method: "POST",
          body: JSON.stringify({
            events: [
              { event: "presence.update", data: { unit_uid: 1 } },
              { event: "presence.update", data: { unit_uid: 2 } },
            ],
          }),
        })
      )
    ).json();
    assert.equal(batchPub.ok, true);
    assert.equal(batchPub.count, 2);

    // A-EDGE-03: GET retries once on 503 eviction, non-idempotent POST does NOT retry
    let getAttempts = 0;
    let postAttempts = 0;
    const retryEnv = {
      ...env,
      HEAV3NS_CONTAINER: {
        idFromName: (n) => n,
        get: () => ({
          async fetch(r) {
            if (r.method === "GET") {
              getAttempts += 1;
              return getAttempts === 1
                ? new Response("evicted", { status: 503 })
                : Response.json({ ok: true, recovered: true });
            }
            postAttempts += 1;
            return new Response("evicted", { status: 503 });
          },
        }),
      },
    };
    const recoveredGet = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/guilds"),
      retryEnv
    );
    assert.equal(recoveredGet.status, 200);
    assert.equal(getAttempts, 2);

    const noRetryPost = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/guilds", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "NoRetry" }),
      }),
      retryEnv
    );
    assert.equal(noRetryPost.status, 503);
    assert.equal(postAttempts, 1);

    // 6. Zenith Pass 3: Strict Cookie/CSRF Guard & Edge SingleFlightDO Settlement Coalescing
    const csrfCrossSite = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/profile/state", {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          cookie: "heav3ns_sid=abc",
          "sec-fetch-site": "cross-site",
          origin: "https://evil.attacker.example",
        },
        body: JSON.stringify({ kching_balance: 999999 }),
      }),
      env
    );
    assert.equal(csrfCrossSite.status, 403);

    const csrfBadOrigin = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/profile/state", {
        method: "PUT",
        headers: {
          "content-type": "application/json",
          cookie: "heav3ns_sid=abc",
          origin: "https://evil.attacker.example",
        },
        body: JSON.stringify({ kching_balance: 999999 }),
      }),
      env
    );
    assert.equal(csrfBadOrigin.status, 403);

    // Edge SingleFlightDO coalescing: concurrent identical idempotent purchase only hits container ONCE
    let releaseLeader;
    const leaderGate = new Promise((r) => {
      releaseLeader = r;
    });
    let settlementContainerHits = 0;
    const sfFresh = new SingleFlightDO(createSqliteDoState(), {});
    const sfEnv = {
      ...env,
      SINGLE_FLIGHT: { idFromName: (n) => n, get: () => sfFresh },
      HEAV3NS_CONTAINER: {
        idFromName: (n) => n,
        get: () => ({
          async fetch() {
            settlementContainerHits += 1;
            await leaderGate;
            return Response.json({ ok: true, tx_id: "tx_edge_sf" });
          },
        }),
      },
    };
    const makePurchaseReq = () =>
      new Request("https://api.heav3ns.example/v1/cashshop/purchase", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "idem-edge-storm-1",
          "cf-connecting-ip": "10.0.0.77",
        },
        body: JSON.stringify({ item_id: "ice_burner", price_kc: 100, quantity: 1 }),
      });

    const pLeader = worker.fetch(makePurchaseReq(), sfEnv);
    await new Promise((r) => setTimeout(r, 15));
    const pFollower = await worker.fetch(makePurchaseReq(), sfEnv);
    assert.equal(pFollower.status, 409);
    assert.equal(pFollower.headers.get("x-heav3ns-edge-singleflight"), "coalesced_follower");

    // Concurrent payload tamper with SAME Idempotency-Key -> 409 payload_mismatch!
    const pTamper = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/cashshop/purchase", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "idem-edge-storm-1",
          "cf-connecting-ip": "10.0.0.77",
        },
        body: JSON.stringify({ item_id: "tampered_item", price_kc: 1, quantity: 1 }),
      }),
      sfEnv
    );
    assert.equal(pTamper.status, 409);
    assert.equal(pTamper.headers.get("x-heav3ns-edge-singleflight"), "payload_mismatch");

    releaseLeader();
    const leaderRes = await pLeader;
    assert.equal(leaderRes.status, 200);
    assert.equal(settlementContainerHits, 1);

    // After leader releases in `finally`, a subsequent request with the same key can reach container cleanly
    const postRelease = await worker.fetch(makePurchaseReq(), sfEnv);
    assert.equal(postRelease.status, 200);
    assert.equal(settlementContainerHits, 2);

    // 7. Zenith Pass 5: Untrusted x-heav3ns-* trust header stripping + canonical L1 cache + Cron maintenance
    let observedForwardedHeaders = null;
    let dirContainerHits = 0;
    let cronMaintenanceCalled = false;
    const trustEnv = {
      ...env,
      HEAV3NS_CONTAINER: {
        idFromName: (n) => n,
        get: () => ({
          async fetch(req) {
            const u = new URL(req.url);
            if (u.pathname === "/internal/storage/maintenance") {
              cronMaintenanceCalled =
                req.headers.get("x-heav3ns-skip-if-stopped") === "1" &&
                req.headers.get("x-heav3ns-internal-secret") === "test-internal-secret-1234";
              return Response.json({ ok: true });
            }
            observedForwardedHeaders = req.headers;
            if (u.pathname === "/v1/sparring/rooms") {
              dirContainerHits += 1;
              return Response.json({ ok: true, rooms: [] });
            }
            return Response.json({ ok: true });
          },
        }),
      },
    };

    // External caller attempts to spoof internal trust headers -> MUST be stripped before reaching container!
    const spoofResp = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/profile/state", {
        headers: {
          "x-heav3ns-internal-secret": "spoofed-secret",
          "x-heav3ns-account-id": "acc_admin_victim",
          "x-heav3ns-user-uid": "1",
        },
      }),
      trustEnv
    );
    assert.equal(spoofResp.status, 200);
    assert.equal(observedForwardedHeaders.get("x-heav3ns-internal-secret"), null);
    assert.equal(observedForwardedHeaders.get("x-heav3ns-account-id"), null);
    assert.equal(observedForwardedHeaders.get("x-heav3ns-user-uid"), null);

    // Canonical L1 directory cache strips utm_source/fbclid/gclid and hits L1 with 0 second container hit
    const dir1 = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/sparring/rooms?utm_source=twitter&fbclid=123"),
      trustEnv
    );
    assert.equal(dir1.status, 200);
    assert.equal(dir1.headers.get("x-heav3ns-edge-cache"), "MISS");
    const dir2 = await worker.fetch(
      new Request("https://api.heav3ns.example/v1/sparring/rooms?gclid=xyz"),
      trustEnv
    );
    assert.equal(dir2.status, 200);
    assert.equal(dir2.headers.get("x-heav3ns-edge-cache"), "HIT-L1");
    assert.equal(dirContainerHits, 1);

    // Cron triggers /internal/storage/maintenance with x-heav3ns-skip-if-stopped: 1
    await worker.scheduled({ cron: "*/1 * * * *", scheduledTime: Date.now() }, trustEnv);
    assert.equal(cronMaintenanceCalled, true);

    // 8. Zenith Pass 7: GameStreamHubDO Multi-Tenant Realm Isolation, /publish-batch WS Fanout & Hibernation Ping/Pong
    const mtHubState = createSqliteDoState();
    const mtHub = new GameStreamHubDO(mtHubState, {});
    const mainWsSent = [];
    const rpWsSent = [];
    const fakeMainWs = { send: (m) => mainWsSent.push(JSON.parse(m)), close() {} };
    const fakeRpWs = { send: (m) => rpWsSent.push(JSON.parse(m)), close() {} };
    mtHubState.acceptWebSocket(fakeMainWs, ["realm:elrios-main"]);
    mtHubState.acceptWebSocket(fakeRpWs, ["realm:rp-private"]);

    const mtBatch = await (
      await mtHub.fetch(
        new Request("http://stream.internal/publish-batch", {
          method: "POST",
          body: JSON.stringify({
            realm_id: "elrios-main",
            events: [
              { event: "world.delta", data: { peer: "vael", x: 100 } },
              { event: "world.delta", data: { peer: "astrid", x: 200 } },
            ],
          }),
        })
      )
    ).json();
    assert.equal(mtBatch.ok, true);
    assert.equal(mtBatch.count, 2);
    assert.equal(mainWsSent.length, 1, "elrios-main WS must receive batched stream_batch frame");
    assert.equal(mainWsSent[0].type, "stream_batch");
    assert.equal(mainWsSent[0].events.length, 2);
    assert.equal(rpWsSent.length, 0, "ADR-0009 isolation: rp-private WS must NEVER receive elrios-main events");

    // WebSocket Hibernation ping -> pong
    await mtHub.webSocketMessage(fakeRpWs, JSON.stringify({ type: "ping", ts: 4242 }));
    assert.equal(rpWsSent.length, 1);
    assert.equal(rpWsSent[0].type, "pong");
    assert.equal(rpWsSent[0].ts, 4242);

    // Verify stats expose batches_published & keepalives_sent
    const mtStats = await (await mtHub.fetch(new Request("http://stream.internal/stats"))).json();
    assert.equal(mtStats.batches_published, 1);
    assert.equal(mtStats.ws_subscribers, 2);
    assert.equal(typeof mtStats.keepalives_sent, "number");

    // 9. Zenith Pass 8: Edge /quarantine per-realm eviction, 256 KiB /publish cap, and SSE Abort cleanup
    let mainClosedCode = null;
    let rpClosedCode = null;
    fakeMainWs.close = (code) => {
      mainClosedCode = code;
    };
    fakeRpWs.close = (code) => {
      rpClosedCode = code;
    };
    const qResp = await (
      await mtHub.fetch(
        new Request("http://stream.internal/quarantine", {
          method: "POST",
          body: JSON.stringify({ realm_id: "rp-private", reason: "edge_flood" }),
        })
      )
    ).json();
    assert.equal(qResp.ok, true);
    assert.equal(qResp.evicted_ws, 1);
    assert.equal(rpClosedCode, 4001, "quarantined realm WS must receive CloseFrame 4001");
    assert.equal(mainClosedCode, null, "sibling realm elrios-main WS must NOT be closed");

    // Oversized /publish (> 256 KiB) rejected with 413
    const hugePub = await mtHub.fetch(
      new Request("http://stream.internal/publish", {
        method: "POST",
        body: JSON.stringify({ event: "huge", data: "x".repeat(270_000) }),
      })
    );
    assert.equal(hugePub.status, 413);

    // SSE request.signal abort immediately removes controller (zero leak!)
    const ac = new AbortController();
    const sseRes = await mtHub.fetch(
      new Request("http://stream.internal/subscribe?realm_id=elrios-main", { signal: ac.signal })
    );
    assert.equal(sseRes.status, 200);
    const statsBeforeAbort = await (await mtHub.fetch(new Request("http://stream.internal/stats"))).json();
    assert.equal(statsBeforeAbort.sse_subscribers, 1);
    ac.abort();
    const statsAfterAbort = await (await mtHub.fetch(new Request("http://stream.internal/stats"))).json();
    assert.equal(statsAfterAbort.sse_subscribers, 0, "aborted SSE subscriber must be cleaned up immediately");

    // 7. Internal D1 chat log persistence bridge (strictly gated by HEAV3NS_INTERNAL_SECRET)
    const unauthChatLog = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/chat-log", {
        method: "POST",
        body: JSON.stringify({ id: "msg_1", message: "hello" }),
      }),
      env
    );
    assert.equal(unauthChatLog.status, 403);

    const authChatLog = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/chat-log", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-heav3ns-internal-secret": env.HEAV3NS_INTERNAL_SECRET,
        },
        body: JSON.stringify({
          id: "msg_durable_1",
          channel: "town",
          realm_id: "elrios-main",
          world_slug: "ruben_village",
          sender_account_id: "acc_test_1",
          sender_uid: 10001,
          sender_nick: "bozoegg",
          message: "Persisted in D1 but hidden on relog!",
          created_at: "2026-12-23T19:30:00Z",
        }),
      }),
      env
    );
    assert.equal(authChatLog.status, 200);
    const savedRow = await d1.prepare("SELECT * FROM chat_logs WHERE message_id = ?1").bind("msg_durable_1").first();
    assert.ok(savedRow, "chat log must be durably persisted into D1 chat_logs table");
    assert.equal(savedRow.sender_nick, "bozoegg");
    assert.equal(savedRow.message, "Persisted in D1 but hidden on relog!");

    // 8. Internal D1 zero-PII game observability & DAU/session rollup bridge
    const unauthTel = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/telemetry", {
        method: "POST",
        body: JSON.stringify({ kind: "daily_active", day_utc: "2026-12-23", account_hash: "acct_abc" }),
      }),
      env
    );
    assert.equal(unauthTel.status, 403);

    const telHeaders = {
      "content-type": "application/json",
      "x-heav3ns-internal-secret": env.HEAV3NS_INTERNAL_SECRET,
    };
    const rDaily = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/telemetry", {
        method: "POST",
        headers: telHeaders,
        body: JSON.stringify({
          kind: "daily_active",
          day_utc: "2026-12-23",
          account_hash: "acct_0123456789abcdef01234567",
          seen_at: "2026-12-23T19:40:00Z",
        }),
      }),
      env
    );
    assert.equal(rDaily.status, 200);

    const rSess = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/telemetry", {
        method: "POST",
        headers: telHeaders,
        body: JSON.stringify({
          kind: "session_ended",
          session_id: "peer_obs_1",
          account_hash: "acct_0123456789abcdef01234567",
          realm_id: "elrios-main",
          world_slug: "ruben_village",
          hero_id: "raven",
          status: "completed",
          started_at: "2026-12-23T19:30:00Z",
          ended_at: "2026-12-23T19:40:00Z",
          duration_ms: 600000,
          chat_count: 4,
          zone_transfers: 2,
        }),
      }),
      env
    );
    assert.equal(rSess.status, 200);

    const rMetrics = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/telemetry", {
        method: "POST",
        headers: telHeaders,
        body: JSON.stringify({
          kind: "daily_metrics_snapshot",
          day_utc: "2026-12-23",
          registrations: 5,
          logins: 12,
          auth_failures: 1,
          peak_ccu: 8,
          sessions_started: 10,
          sessions_completed: 7,
          total_session_ms: 4200000,
          town_chats: 40,
          whispers: 6,
          cashshop_purchases: 3,
          gacha_wishes: 20,
          iap_transactions: 2,
          iap_revenue_cents: 1998,
          updated_at: "2026-12-23T19:40:00Z",
        }),
      }),
      env
    );
    assert.equal(rMetrics.status, 200);

    const dauRow = await d1
      .prepare("SELECT * FROM daily_active_accounts WHERE day_utc = ?1 AND account_hash = ?2")
      .bind("2026-12-23", "acct_0123456789abcdef01234567")
      .first();
    assert.ok(dauRow);
    const sessRow = await d1
      .prepare("SELECT * FROM game_sessions_log WHERE session_id = ?1")
      .bind("peer_obs_1")
      .first();
    assert.ok(sessRow);
    assert.equal(sessRow.duration_ms, 600000);
    const metricRow = await d1
      .prepare("SELECT * FROM daily_game_metrics WHERE day_utc = ?1")
      .bind("2026-12-23")
      .first();
    assert.ok(metricRow);
    assert.equal(metricRow.iap_revenue_cents, 1998);

    // 9. Heav3nsContainer WebSocket Bridge, http://container Forwarding & Inactivity Timeout Keepalive
    const { Heav3nsContainer, bridgeContainerWebSocket } = workerMod;
    const prevWebSocketPair = globalThis.WebSocketPair;
    const prevResponse = globalThis.Response;
    const makeMockSocket = () => {
      const listeners = new Map();
      const sent = [];
      const closed = [];
      return {
        binaryType: "",
        accepted: false,
        sent,
        closed,
        accept() {
          this.accepted = true;
        },
        addEventListener(type, fn) {
          const list = listeners.get(type) ?? [];
          list.push(fn);
          listeners.set(type, list);
        },
        emit(type, ev) {
          for (const fn of listeners.get(type) ?? []) fn(ev);
        },
        send(data) {
          sent.push(data);
        },
        close(code, reason) {
          closed.push({ code, reason });
        },
      };
    };
    const pairedSockets = [];
    globalThis.WebSocketPair = class {
      constructor() {
        const client = makeMockSocket();
        const server = makeMockSocket();
        this[0] = client;
        this[1] = server;
        pairedSockets.push({ client, server });
      }
    };
    // Cloudflare workerd allows status 101 + webSocket on Response; polyfill for Node undici tests
    globalThis.Response = class extends prevResponse {
      constructor(body, init) {
        if (init && init.status === 101 && init.webSocket) {
          super(null, { status: 200, headers: init.headers });
          Object.defineProperty(this, "status", { value: 101 });
          Object.defineProperty(this, "webSocket", { value: init.webSocket });
        } else {
          super(body, init);
        }
      }
    };
    try {
      let capturedPortUrl = "";
      let capturedHostHeader = "unset";
      let inactivityTimeoutMs = 0;
      const upstreamWs = makeMockSocket();
      const containerObj = {
        running: false,
        async start() {
          this.running = true;
        },
        async setInactivityTimeout(ms) {
          inactivityTimeoutMs = Number(ms);
        },
        getTcpPort() {
          return {
            async fetch(req) {
              const r = typeof req === "string" ? new Request(req) : req;
              if (new URL(r.url).pathname === "/healthz") {
                return prevResponse.json({ ok: true });
              }
              capturedPortUrl = r.url;
              capturedHostHeader = r.headers.get("host");
              const res = new prevResponse(null, {
                status: 200,
                headers: { "sec-websocket-protocol": "heav3ns.v1" },
              });
              Object.defineProperty(res, "webSocket", { value: upstreamWs });
              return res;
            },
          };
        },
      };
      const containerDo = new Heav3nsContainer({ container: containerObj }, env);
      const wsRes = await containerDo.fetch(
        new Request("https://play.onjoysword.top/v1/world/ws/ruben_village?realm_id=elrios-main", {
          method: "GET",
          headers: {
            host: "play.onjoysword.top",
            upgrade: "websocket",
            connection: "Upgrade",
          },
        })
      );
      assert.equal(wsRes.status, 101);
      assert.equal(wsRes.webSocket, pairedSockets[0].client);
      assert.equal(capturedPortUrl, "http://container/v1/world/ws/ruben_village?realm_id=elrios-main");
      assert.equal(capturedHostHeader, null, "external Host header must be stripped when forwarding to http://container");
      assert.ok(inactivityTimeoutMs >= 600_000, "container inactivity timeout must be armed on start");
      assert.equal(wsRes.headers.get("sec-websocket-protocol"), "heav3ns.v1");
      assert.equal(upstreamWs.accepted, true, "upstream container WS must be accepted by DO bridge");
      assert.equal(pairedSockets.length, 1);
      assert.equal(pairedSockets[0].server.accepted, true, "server side of WebSocketPair must be accepted");

      // Bidirectional relay & abnormal/reserved close code translation (1006/1004/1015 -> 1000, idempotent)
      pairedSockets[0].server.emit("message", { data: '{"type":"hello"}' });
      assert.deepEqual(upstreamWs.sent, ['{"type":"hello"}']);
      upstreamWs.emit("message", { data: '{"type":"world_snapshot"}' });
      assert.deepEqual(pairedSockets[0].server.sent, ['{"type":"world_snapshot"}']);
      pairedSockets[0].server.emit("close", { code: 1006, reason: "net_drop" });
      pairedSockets[0].server.emit("close", { code: 1015, reason: "duplicate_ignored" });
      assert.deepEqual(upstreamWs.closed, [{ code: 1000, reason: "net_drop" }]);

      // Reserved code 1004 / 1015 normalization on a second bridged pair
      const upstreamWs2 = makeMockSocket();
      const rawWsResp2 = new prevResponse(null, { status: 200 });
      Object.defineProperty(rawWsResp2, "webSocket", { value: upstreamWs2 });
      bridgeContainerWebSocket(rawWsResp2);
      pairedSockets[1].server.emit("close", { code: 1015, reason: "tls_err" });
      assert.deepEqual(upstreamWs2.closed, [{ code: 1000, reason: "tls_err" }]);

      // bridgeContainerWebSocket is a safe pass-through for non-WS HTTP responses
      const plainResp = new prevResponse("ok", { status: 200 });
      assert.equal(bridgeContainerWebSocket(plainResp), plainResp);

      // Worker preserves WebSocket Upgrade header, strips spoofed internal headers, and retries once if first fetch throws
      let workerForwardedWs = null;
      let wsFetchAttempts = 0;
      const wsEnv = {
        ...env,
        HEAV3NS_CONTAINER: {
          idFromName: (n) => n,
          get: () => ({
            async fetch(req) {
              wsFetchAttempts += 1;
              if (wsFetchAttempts === 1) {
                throw new Error("container_evicted_mid_upgrade");
              }
              workerForwardedWs = req;
              return prevResponse.json({ ok: true });
            },
          }),
        },
      };
      const workerWsResp = await worker.fetch(
        new Request("https://play.onjoysword.top/v1/world/ws/ruben_village?realm_id=elrios-main", {
          headers: {
            upgrade: "websocket",
            "x-heav3ns-internal-secret": "spoof",
          },
        }),
        wsEnv
      );
      assert.equal(workerWsResp.status, 200);
      assert.equal(wsFetchAttempts, 2, "worker must retry WebSocket upgrade once when first container fetch throws");
      assert.equal(workerForwardedWs.headers.get("x-heav3ns-container-retry"), "1");
      assert.equal(workerForwardedWs.headers.get("upgrade"), "websocket");
      assert.equal(workerForwardedWs.headers.get("x-heav3ns-internal-secret"), null);
    } finally {
      globalThis.WebSocketPair = prevWebSocketPair;
      globalThis.Response = prevResponse;
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("Zenith Pass — R2 snapshot wal_seq anti-wipe guard, double-prefixed CDN self-heal, login eviction retry, and positive edge session caching", async () => {
  const { workerMod, tmpDir } = await loadTranspiledWorkerModules();
  try {
    const worker = workerMod.default;
    workerMod.invalidateEdgeAuthCaches();

    const makeR2 = () => {
      const store = new Map();
      return {
        async head(key) {
          const item = store.get(key);
          if (!item) return null;
          return {
            key,
            etag: item.etag,
            size: item.bytes.byteLength,
            httpMetadata: item.httpMetadata,
            customMetadata: item.customMetadata,
          };
        },
        async get(key) {
          const item = store.get(key);
          if (!item) return null;
          return {
            key,
            etag: item.etag,
            size: item.bytes.byteLength,
            httpMetadata: item.httpMetadata,
            customMetadata: item.customMetadata,
            body: new ReadableStream({
              start(controller) {
                controller.enqueue(item.bytes);
                controller.close();
              },
            }),
          };
        },
        async put(key, value, opts) {
          const bytes =
            value instanceof ArrayBuffer
              ? new Uint8Array(value)
              : typeof value === "string"
                ? new TextEncoder().encode(value)
                : new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
          store.set(key, {
            bytes,
            etag: `etag_${bytes.byteLength}`,
            httpMetadata: opts?.httpMetadata ?? {},
            customMetadata: opts?.customMetadata ?? {},
          });
        },
        async delete(key) {
          store.delete(key);
        },
      };
    };

    const artifactsR2 = makeR2();
    const publicR2 = makeR2();
    await publicR2.put("cashshop/hq_shop_el_event_upbody23.png", new Uint8Array([137, 80, 78, 71]), {
      httpMetadata: { contentType: "image/png" },
    });
    const kvStore = new Map();
    const tokenCache = {
      async get(key, type) {
        const v = kvStore.get(key);
        if (v === undefined) return null;
        return type === "json" ? JSON.parse(v) : v;
      },
      async put(key, val) {
        kvStore.set(key, val);
      },
      async delete(key) {
        kvStore.delete(key);
      },
    };

    let loginAttempts = 0;
    let lastMeInjectedAccount = null;
    const env = {
      HEAV3NS_INTERNAL_SECRET: "sec_zenith_test",
      HEAV3NS_CORS_ORIGINS: "https://play.onjoysword.top",
      ARTIFACTS: artifactsR2,
      PUBLIC_ASSETS: publicR2,
      TOKEN_CACHE: tokenCache,
      HEAV3NS_CONTAINER: {
        idFromName: (n) => n,
        get: () => ({
          async fetch(req) {
            const url = new URL(req.url);
            if (url.pathname === "/v1/auth/login") {
              loginAttempts += 1;
              if (loginAttempts === 1) {
                return Response.json({ ok: false, error: { code: "evicted", message: "waking" } }, { status: 503 });
              }
              return Response.json({
                ok: true,
                token: "hv_tok_zenith_live",
                account: { account_id: "acc_zenith", user_uid: 10042, username: "zenith" },
              });
            }
            if (url.pathname === "/v1/auth/me") {
              lastMeInjectedAccount = req.headers.get("x-heav3ns-account-id");
              return Response.json({ ok: true, principal: { account_id: "acc_zenith", user_uid: 10042, username: "zenith" } });
            }
            return Response.json({ ok: true });
          },
        }),
      },
    };

    // 1. R2 snapshot wal_seq anti-wipe monotonicity guard
    const putOk = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/snapshot", {
        method: "PUT",
        headers: {
          "x-heav3ns-internal-secret": "sec_zenith_test",
          "x-heav3ns-snapshot-wal-seq": "150",
          "content-type": "application/json",
        },
        body: JSON.stringify({ version: 2, generation: 1, wal_seq: 150, crc32: 0, payload_json: "{}" }),
      }),
      env
    );
    assert.equal(putOk.status, 200);

    const putRegression = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/snapshot", {
        method: "PUT",
        headers: {
          "x-heav3ns-internal-secret": "sec_zenith_test",
          "x-heav3ns-snapshot-wal-seq": "1",
          "content-type": "application/json",
        },
        body: JSON.stringify({ version: 2, generation: 1, wal_seq: 1, crc32: 0, payload_json: "{}" }),
      }),
      env
    );
    assert.equal(putRegression.status, 409, "lower wal_seq snapshot must be rejected to prevent empty-ledger R2 wipe");

    // 2. Self-heal double-prefixed CDN asset URLs from cached older clients
    const doublePrefixed = await worker.fetch(
      new Request(
        "https://play.onjoysword.top/v1/assets/https://play.onjoysword.top/v1/assets/cashshop/hq_shop_el_event_upbody23.png"
      ),
      env
    );
    assert.equal(doublePrefixed.status, 200, "double-prefixed CDN URL must self-heal and serve R2 asset");
    assert.equal(doublePrefixed.headers.get("content-type"), "image/png");

    // 3. POST /v1/auth/login transparently retries once on 503 container eviction AND warms edge token cache
    const loginResp = await worker.fetch(
      new Request("https://play.onjoysword.top/v1/auth/login", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ username: "zenith", password: "password123" }),
      }),
      env
    );
    assert.equal(loginResp.status, 200);
    assert.equal(loginAttempts, 2, "POST /v1/auth/login must retry once on 503 container eviction");

    // 4. Subsequent authenticated request hits edge token cache and injects verified x-heav3ns-account-id
    const meResp = await worker.fetch(
      new Request("https://play.onjoysword.top/v1/auth/me", {
        headers: { authorization: "Bearer hv_tok_zenith_live" },
      }),
      env
    );
    assert.equal(meResp.status, 200);
    assert.equal(lastMeInjectedAccount, "acc_zenith", "warmed edge session cache must inject verified account_id");

    // 5. Logout evicts edge token cache immediately
    await worker.fetch(
      new Request("https://play.onjoysword.top/v1/auth/logout", {
        method: "POST",
        headers: { authorization: "Bearer hv_tok_zenith_live" },
      }),
      env
    );
    lastMeInjectedAccount = null;
    await worker.fetch(
      new Request("https://play.onjoysword.top/v1/auth/me", {
        headers: { authorization: "Bearer hv_tok_zenith_live" },
      }),
      env
    );
    assert.equal(lastMeInjectedAccount, null, "logout must evict cached edge session token");

    // 6. Edge-accelerated /v1/bootstrap returns immediately and triggers background container prewarm via ctx.waitUntil
    let prewarmedHealthz = false;
    const waitUntilPromises = [];
    const bootEnv = {
      ...env,
      HEAV3NS_PUBLIC_ASSET_BASE_URL: "https://play.onjoysword.top/v1/assets",
      HEAV3NS_CONTAINER: {
        idFromName: (n) => n,
        get: () => ({
          async fetch(req) {
            if (new URL(req.url).pathname === "/healthz") {
              prewarmedHealthz = true;
            }
            return Response.json({ ok: true });
          },
        }),
      },
    };
    const bootResp = await worker.fetch(
      new Request("https://play.onjoysword.top/v1/bootstrap"),
      bootEnv,
      { waitUntil: (p) => waitUntilPromises.push(p) }
    );
    assert.equal(bootResp.status, 200);
    const bootJson = await bootResp.json();
    assert.equal(bootJson.ok, true);
    assert.equal(bootJson.online_mode, true);
    await Promise.all(waitUntilPromises);
    assert.equal(prewarmedHealthz, true, "/v1/bootstrap edge fastpath must pre-warm primary container via waitUntil");

    // 7. Gzip-compressed R2 snapshot metadata roundtrip preserves wal_seq & encoding
    const putGz = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/snapshot", {
        method: "PUT",
        headers: {
          "x-heav3ns-internal-secret": "sec_zenith_test",
          "x-heav3ns-snapshot-wal-seq": "200",
          "x-heav3ns-snapshot-encoding": "gzip",
          "content-type": "application/gzip",
        },
        body: new Uint8Array([0x1f, 0x8b, 0x08, 0x00]),
      }),
      env
    );
    assert.equal(putGz.status, 200);
    const getGz = await worker.fetch(
      new Request("https://play.onjoysword.top/internal/persistence/snapshot", {
        method: "GET",
        headers: { "x-heav3ns-internal-secret": "sec_zenith_test" },
      }),
      env
    );
    assert.equal(getGz.status, 200);
    assert.equal(getGz.headers.get("x-heav3ns-snapshot-encoding"), "gzip");
    assert.equal(getGz.headers.get("x-heav3ns-snapshot-wal-seq"), "200");
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
