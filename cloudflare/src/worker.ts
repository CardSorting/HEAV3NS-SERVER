// [LAYER: INFRASTRUCTURE]
// HEAV3NS Edge Worker Entrypoint:
// Mirrors GALXAI's Cloudflare Workers + D1 + R2 (distinct private/public) + KV + Queues + DO + Containers.
import {
  type DispatchMessage,
  type Env,
  applyEdgeHeaders,
  canonicalizeEdgeCacheUrl,
  edgeErrorJson,
  fnv1a32,
  resolveAllowedCorsOrigin,
  sha256Hex,
  stripUntrustedInternalHeaders,
  verifyInternalSecret,
} from "./shared";

export {
  GameCoordinationDO,
  GameStreamHubDO,
  Heav3nsContainer,
  SingleFlightDO,
  bridgeContainerWebSocket,
} from "./durable_objects";
export type { Env };

const RE_SAFE_HOST = /^[A-Za-z0-9.\-:[\]]{1,253}$/;
const RE_INTERNAL_STREAM = /^\/internal\/stream\/([^/]+)\/(publish|publish-batch|quarantine|stats)$/;
const RE_INTERNAL_COORD = /^\/internal\/coordination\/([^/]+)(\/.*)$/;
const MAX_MUTATION_BODY_BYTES = 65_536;

interface CachedPrincipal {
  account_id: string;
  user_uid: number;
  username: string;
  expires_at_ms: number;
}

let authCacheEpoch = 0;
const l1TokenCache = new Map<string, CachedPrincipal>();
const l1NegativeTokenCache = new Map<string, number>();
const rlShardCircuit = new Map<string, { failures: number; openUntilMs: number }>();
const EDGE_READ_L1_MAX = 256;
const EDGE_READ_TTL_MS = 5_000;
const EDGE_BOOTSTRAP_TTL_MS = 60_000;
const l1DirectoryCache = new Map<string, { body: string; expiresAtMs: number }>();
let l1BootstrapCache: { body: string; expiresAtMs: number } | null = null;

export function invalidateEdgeAuthCaches(): void {
  authCacheEpoch += 1;
  l1TokenCache.clear();
  l1NegativeTokenCache.clear();
}

export function invalidateEdgeDirectoryCache(prefix?: string): void {
  if (!prefix) {
    l1DirectoryCache.clear();
    return;
  }
  for (const k of l1DirectoryCache.keys()) {
    if (k.startsWith(prefix)) {
      l1DirectoryCache.delete(k);
    }
  }
}

const MUTATING_METHODS = new Set(["POST", "PUT", "PATCH", "DELETE"]);

/**
 * Strict Edge Cookie/CSRF guard (`ADR-0011` / GALXAI `worker_auth.ts` parity):
 * - Hard-rejects `Sec-Fetch-Site: cross-site` on mutating requests unless Bearer-authenticated.
 * - Requires exact `Origin` (or `Referer` origin) match against request origin or allowed CORS list
 *   whenever a `Cookie` header is present on a state-mutating request without Bearer auth.
 */
function verifyEdgeCookieCsrf(request: Request, url: URL, env: Env): Response | null {
  if (!MUTATING_METHODS.has(request.method)) return null;
  const hasBearer = (request.headers.get("authorization") ?? "").startsWith("Bearer ");
  const hasCookie = Boolean(request.headers.get("cookie")?.trim());
  const secFetchSite = (request.headers.get("sec-fetch-site") ?? "").trim().toLowerCase();

  if (secFetchSite === "cross-site" && !hasBearer) {
    return edgeErrorJson(403, "csrf_blocked", "Cross-site mutation rejected by Sec-Fetch-Site guard.");
  }

  if (hasCookie && !hasBearer) {
    const origin = request.headers.get("origin")?.trim() ?? "";
    const referer = request.headers.get("referer")?.trim() ?? "";
    let candidateOrigin = origin;
    if (!candidateOrigin && referer) {
      try {
        candidateOrigin = new URL(referer).origin;
      } catch {
        candidateOrigin = "";
      }
    }
    if (!candidateOrigin) {
      return edgeErrorJson(403, "csrf_origin_required", "Origin or Referer required for cookie mutation.");
    }
    const matchesSelf = candidateOrigin === url.origin;
    const matchesAllowed = Boolean(resolveAllowedCorsOrigin(candidateOrigin, env));
    if (!matchesSelf && !matchesAllowed) {
      return edgeErrorJson(403, "csrf_origin_mismatch", "Origin does not match allowed edge origins.");
    }
  }
  return null;
}

async function cacheVerifiedPrincipalAtEdge(
  rawToken: string,
  principal: { account_id: string; user_uid: number; username: string },
  env: Env,
  ttlMs = 60_000
): Promise<void> {
  const clean = rawToken.trim();
  if (!clean || !principal.account_id) return;
  const tokenHash = `sha256:${await sha256Hex(clean)}`;
  const now = Date.now();
  const entry: CachedPrincipal = {
    account_id: principal.account_id,
    user_uid: principal.user_uid,
    username: principal.username,
    expires_at_ms: now + ttlMs,
  };
  l1NegativeTokenCache.delete(tokenHash);
  if (l1TokenCache.size >= 512) {
    const oldest = l1TokenCache.keys().next().value;
    if (oldest) l1TokenCache.delete(oldest);
  }
  l1TokenCache.set(tokenHash, entry);
  if (env.TOKEN_CACHE) {
    await env.TOKEN_CACHE.put(`tok:${tokenHash}`, JSON.stringify(entry), {
      expirationTtl: Math.max(60, Math.ceil(ttlMs / 1000)),
    }).catch(() => {});
  }
}

async function evictBearerAtEdge(
  request: Request,
  env: Env,
  markNegative = false
): Promise<void> {
  const auth = request.headers.get("authorization") ?? "";
  const raw = auth.startsWith("Bearer ") ? auth.slice(7).trim() : "";
  if (!raw) return;
  const tokenHash = `sha256:${await sha256Hex(raw)}`;
  l1TokenCache.delete(tokenHash);
  if (markNegative) {
    if (l1NegativeTokenCache.size >= 4096) {
      const oldest = l1NegativeTokenCache.keys().next().value;
      if (oldest) l1NegativeTokenCache.delete(oldest);
    }
    l1NegativeTokenCache.set(tokenHash, Date.now() + 15_000);
  }
  if (env.TOKEN_CACHE) {
    await env.TOKEN_CACHE.delete(`tok:${tokenHash}`).catch(() => {});
  }
}

async function verifyBearerAtEdge(
  request: Request,
  env: Env,
  url?: URL
): Promise<CachedPrincipal | null> {
  const auth = request.headers.get("authorization") ?? "";
  let raw = auth.startsWith("Bearer ") ? auth.slice(7).trim() : "";
  if (!raw && url && url.pathname.startsWith("/v1/world/ws/")) {
    raw = (url.searchParams.get("token") ?? "").trim();
  }
  if (!raw) return null;

  const tokenHash = `sha256:${await sha256Hex(raw)}`;
  const now = Date.now();
  const startedEpoch = authCacheEpoch;

  const negExp = l1NegativeTokenCache.get(tokenHash);
  if (negExp && negExp > now) return null;

  const l1 = l1TokenCache.get(tokenHash);
  if (l1 && l1.expires_at_ms > now) {
    l1TokenCache.delete(tokenHash);
    l1TokenCache.set(tokenHash, l1);
    return l1;
  }

  if (env.TOKEN_CACHE) {
    const kvHit = (await env.TOKEN_CACHE.get(`tok:${tokenHash}`, "json").catch(() => null)) as
      | CachedPrincipal
      | null;
    if (kvHit && kvHit.expires_at_ms > now) {
      if (startedEpoch === authCacheEpoch) {
        l1TokenCache.set(tokenHash, kvHit);
      }
      return kvHit;
    }
  }

  if (env.DB) {
    const row = await env.DB.prepare(
      `SELECT s.account_id, s.user_uid, s.username, s.expires_at
       FROM auth_sessions s
       JOIN accounts a ON a.account_id = s.account_id
       WHERE s.token_hash = ?1 AND s.revoked = 0 AND a.status = 'active'
         AND s.session_version = a.session_version`
    )
      .bind(tokenHash)
      .first<{ account_id: string; user_uid: number; username: string; expires_at: string }>()
      .catch(() => null);
    if (row && Date.parse(row.expires_at) > now) {
      const entry: CachedPrincipal = {
        account_id: row.account_id,
        user_uid: row.user_uid,
        username: row.username,
        expires_at_ms: Math.min(Date.parse(row.expires_at), now + 5_000),
      };
      if (startedEpoch === authCacheEpoch) {
        if (l1TokenCache.size >= 512) {
          const oldest = l1TokenCache.keys().next().value;
          if (oldest) l1TokenCache.delete(oldest);
        }
        l1TokenCache.set(tokenHash, entry);
      }
      if (env.TOKEN_CACHE) {
        await env.TOKEN_CACHE.put(`tok:${tokenHash}`, JSON.stringify(entry), {
          expirationTtl: 60,
        }).catch(() => {});
      }
      return entry;
    }
  }
  return null;
}

async function checkEdgeRateLimit(
  env: Env,
  rlKey: string,
  maxRequests: number,
  windowMs: number
): Promise<{ allowed: boolean; retryAfterSecs: number }> {
  const now = Date.now();
  const shardId = `rl-shard-${(fnv1a32(rlKey) & 0xff).toString(16).padStart(2, "0")}`;
  const cb = rlShardCircuit.get(shardId);
  const doCircuitOpen = Boolean(cb && cb.openUntilMs > now);

  if (env.GAME_COORDINATION && !doCircuitOpen) {
    try {
      const stub = env.GAME_COORDINATION.get(env.GAME_COORDINATION.idFromName(shardId));
      const rlInit: RequestInit = {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ key: rlKey, max_requests: maxRequests, window_ms: windowMs, cost: 1 }),
      };
      if (typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function") {
        rlInit.signal = AbortSignal.timeout(2500);
      }
      const resp = await stub.fetch(new Request("http://coord.internal/rl/check", rlInit));
      if (resp.ok) {
        rlShardCircuit.delete(shardId);
        const data = (await resp.json()) as { allowed?: boolean; retry_after_secs?: number };
        return {
          allowed: data.allowed !== false,
          retryAfterSecs: data.retry_after_secs ?? 0,
        };
      }
    } catch {
      const nextFailures = (cb?.failures ?? 0) + 1;
      rlShardCircuit.set(shardId, {
        failures: nextFailures,
        openUntilMs: nextFailures >= 3 ? now + 15_000 : 0,
      });
    }
  }

  // Automatic bounded KV fallback when DO shard circuit opens (ADR-0011)
  if (env.TOKEN_CACHE) {
    const kvKey = `rl_fb:${rlKey}`;
    const cur = Number((await env.TOKEN_CACHE.get(kvKey, "text").catch(() => "0")) ?? "0");
    if (cur >= maxRequests) {
      return { allowed: false, retryAfterSecs: Math.max(1, Math.ceil(windowMs / 1000)) };
    }
    await env.TOKEN_CACHE.put(kvKey, String(cur + 1), {
      expirationTtl: Math.max(60, Math.ceil(windowMs / 1000)),
    }).catch(() => {});
  }
  return { allowed: true, retryAfterSecs: 0 };
}

function guessAssetContentType(key: string): string {
  const lower = key.toLowerCase();
  if (lower.endsWith(".mp3")) return "audio/mpeg";
  if (lower.endsWith(".mp4")) return "video/mp4";
  if (lower.endsWith(".ogg")) return "audio/ogg";
  if (lower.endsWith(".wav")) return "audio/wav";
  if (lower.endsWith(".webp")) return "image/webp";
  if (lower.endsWith(".png")) return "image/png";
  if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) return "image/jpeg";
  if (lower.endsWith(".svg")) return "image/svg+xml";
  if (lower.endsWith(".glb")) return "model/gltf-binary";
  if (lower.endsWith(".wasm")) return "application/wasm";
  if (lower.endsWith(".json") || lower.endsWith(".webmanifest")) return "application/json; charset=utf-8";
  return "application/octet-stream";
}

function parseByteRange(rangeHeader: string | null, totalSize: number): { offset: number; length: number; end: number } | null {
  if (!rangeHeader || totalSize <= 0) return null;
  const match = /^bytes=(\d*)-(\d*)$/i.exec(rangeHeader.trim());
  if (!match) return null;
  const [, startStr, endStr] = match;
  let start = startStr ? Number.parseInt(startStr, 10) : 0;
  let end = endStr ? Number.parseInt(endStr, 10) : totalSize - 1;
  if (!startStr && endStr) {
    const suffix = Number.parseInt(endStr, 10);
    if (!Number.isFinite(suffix) || suffix <= 0) return null;
    start = Math.max(0, totalSize - suffix);
    end = totalSize - 1;
  }
  if (!Number.isFinite(start) || !Number.isFinite(end) || start < 0 || start >= totalSize) {
    return null;
  }
  end = Math.min(end, totalSize - 1);
  if (end < start) return null;
  return { offset: start, length: end - start + 1, end };
}

async function handlePublicAssetFromR2(request: Request, env: Env, key: string): Promise<Response | null> {
  if (!env.PUBLIC_ASSETS || !key || key.includes("..") || key.startsWith("/")) return null;
  const cacheControl = key.endsWith(".json")
    ? "public, max-age=60, stale-while-revalidate=300"
    : "public, max-age=31536000, immutable";
  const rangeHdr = request.headers.get("range");

  if (request.method === "HEAD") {
    const head = await env.PUBLIC_ASSETS.head(key);
    if (!head) return null;
    const etag = `"${head.etag}"`;
    return new Response(null, {
      status: 200,
      headers: {
        "content-type": head.httpMetadata?.contentType ?? guessAssetContentType(key),
        "content-length": String(head.size),
        "accept-ranges": "bytes",
        etag,
        "cache-control": cacheControl,
        "cdn-cache-control": cacheControl,
        "access-control-allow-origin": "*",
        "cross-origin-resource-policy": "cross-origin",
      },
    });
  }

  if (rangeHdr) {
    const head = await env.PUBLIC_ASSETS.head(key);
    if (!head) return null;
    const parsed = parseByteRange(rangeHdr, head.size);
    if (!parsed) {
      return new Response(null, {
        status: 416,
        headers: {
          "content-range": `bytes */${head.size}`,
          "access-control-allow-origin": "*",
        },
      });
    }
    const partial = await env.PUBLIC_ASSETS.get(key, {
      range: { offset: parsed.offset, length: parsed.length },
    });
    if (!partial) return null;
    return new Response(partial.body, {
      status: 206,
      headers: {
        "content-type": partial.httpMetadata?.contentType ?? guessAssetContentType(key),
        "content-length": String(parsed.length),
        "content-range": `bytes ${parsed.offset}-${parsed.end}/${head.size}`,
        "accept-ranges": "bytes",
        etag: `"${partial.etag}"`,
        "cache-control": cacheControl,
        "cdn-cache-control": cacheControl,
        "access-control-allow-origin": "*",
        "cross-origin-resource-policy": "cross-origin",
      },
    });
  }

  const obj = await env.PUBLIC_ASSETS.get(key);
  if (!obj) return null;
  const etag = `"${obj.etag}"`;
  if (request.headers.get("if-none-match")?.trim() === etag) {
    return new Response(null, {
      status: 304,
      headers: {
        etag,
        "access-control-allow-origin": "*",
        "cross-origin-resource-policy": "cross-origin",
      },
    });
  }
  return new Response(obj.body, {
    status: 200,
    headers: {
      "content-type": obj.httpMetadata?.contentType ?? guessAssetContentType(key),
      "content-length": String(obj.size),
      "accept-ranges": "bytes",
      etag,
      "cache-control": cacheControl,
      "cdn-cache-control": cacheControl,
      "access-control-allow-origin": "*",
      "cross-origin-resource-policy": "cross-origin",
    },
  });
}

function selectContainerStub(env: Env, _pathname: string): DurableObjectStub {
  // Route stateful auth, profile, IAP, cashshop, social & shared-world town traffic to the
  // linearizable primary container shard so read-after-write consistency never splits across DOs.
  return env.HEAV3NS_CONTAINER.get(env.HEAV3NS_CONTAINER.idFromName("primary"));
}

export default {
  async fetch(request: Request, env: Env, _ctx?: ExecutionContext): Promise<Response> {
    const startMs = Date.now();
    const url = new URL(request.url);
    const origin = request.headers.get("origin");
    const allowOrigin = resolveAllowedCorsOrigin(origin, env);
    const reqId =
      request.headers.get("x-request-id")?.slice(0, 64) ||
      `req_${crypto.randomUUID().replace(/-/g, "").slice(0, 24)}`;

    if (request.method === "OPTIONS" && origin) {
      return applyEdgeHeaders(
        new Response(null, { status: 204 }),
        reqId,
        url.pathname,
        allowOrigin,
        Date.now() - startMs
      );
    }

    const host = request.headers.get("host");
    if (host && !RE_SAFE_HOST.test(host.split(",")[0].trim())) {
      return applyEdgeHeaders(
        edgeErrorJson(400, "invalid_host", "Invalid Host header"),
        reqId,
        url.pathname,
        allowOrigin,
        Date.now() - startMs
      );
    }

    let resp: Response;
    try {
      resp = await handleRoute(request, url, env, _ctx);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      resp = edgeErrorJson(503, "edge_upstream_unavailable", `Edge error: ${msg}`);
    }

    return applyEdgeHeaders(resp, reqId, url.pathname, allowOrigin, Date.now() - startMs);
  },

  async queue(batch: MessageBatch<DispatchMessage>, env: Env): Promise<void> {
    for (const msg of batch.messages) {
      try {
        if (env.STREAM_HUB && msg.body?.topic) {
          const stub = env.STREAM_HUB.get(env.STREAM_HUB.idFromName(msg.body.topic));
          await stub.fetch(
            new Request("http://stream.internal/publish", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({ event: msg.body.topic, data: msg.body.payload }),
            })
          );
        }
        msg.ack();
      } catch {
        msg.retry();
      }
    }
  },

  async scheduled(_controller: ScheduledController, env: Env): Promise<void> {
    if (!env.DB) return;
    // 1. Outbox dispatcher -> DISPATCH_QUEUE
    const pending = await env.DB.prepare(
      `SELECT event_id, topic, payload_json FROM outbox_dispatch WHERE dispatched = 0 ORDER BY created_at ASC LIMIT 50`
    )
      .all<{ event_id: string; topic: string; payload_json: string }>()
      .catch(() => ({ results: [] }));
    if (pending.results.length > 0 && env.DISPATCH_QUEUE) {
      await env.DISPATCH_QUEUE.sendBatch(
        pending.results.map((r) => ({
          body: {
            event_id: r.event_id,
            topic: r.topic,
            payload: JSON.parse(r.payload_json || "{}"),
          },
        }))
      );
      const nowIso = new Date().toISOString();
      await env.DB.batch(
        pending.results.map((r) =>
          env.DB.prepare(
            `UPDATE outbox_dispatch SET dispatched = 1, attempts = attempts + 1, dispatched_at = ?1 WHERE event_id = ?2`
          ).bind(nowIso, r.event_id)
        )
      );
    }
    // 2. R2 garbage collection outbox sweeper (respecting bucket isolation)
    const gcRows = await env.DB.prepare(
      `SELECT gc_id, bucket_class, object_key FROM r2_gc_outbox WHERE deleted = 0 LIMIT 50`
    )
      .all<{ gc_id: string; bucket_class: string; object_key: string }>()
      .catch(() => ({ results: [] }));
    for (const row of gcRows.results) {
      if (!row.object_key || row.object_key.includes("..")) continue;
      const bucket = row.bucket_class === "public_assets" ? env.PUBLIC_ASSETS : env.ARTIFACTS;
      if (bucket) {
        await bucket.delete(row.object_key).catch(() => {});
      }
      await env.DB.prepare(`UPDATE r2_gc_outbox SET deleted = 1 WHERE gc_id = ?1`)
        .bind(row.gc_id)
        .run()
        .catch(() => {});
    }
    // 3. Prune expired auth_sessions and old dispatched outbox rows (D1 Wave 3 maintenance)
    const nowIso = new Date().toISOString();
    const cutoffIso = new Date(Date.now() - 86_400_000).toISOString();
    await env.DB.prepare(`DELETE FROM auth_sessions WHERE expires_at < ?1`)
      .bind(nowIso)
      .run()
      .catch(() => {});
    await env.DB.prepare(`DELETE FROM outbox_dispatch WHERE dispatched = 1 AND dispatched_at < ?1`)
      .bind(cutoffIso)
      .run()
      .catch(() => {});

    // 4. Trigger container RuntimeSweeper only if container is already running (`x-heav3ns-skip-if-stopped: 1`)
    if (env.HEAV3NS_CONTAINER && env.HEAV3NS_INTERNAL_SECRET) {
      const primary = env.HEAV3NS_CONTAINER.get(env.HEAV3NS_CONTAINER.idFromName("primary"));
      await primary
        .fetch(
          new Request("http://container.internal/internal/storage/maintenance", {
            method: "POST",
            headers: {
              "x-heav3ns-internal-secret": env.HEAV3NS_INTERNAL_SECRET,
              "x-heav3ns-skip-if-stopped": "1",
            },
          })
        )
        .catch(() => {});
    }
  },
};

async function handleRoute(
  request: Request,
  url: URL,
  env: Env,
  ctx?: ExecutionContext
): Promise<Response> {
  if (url.pathname === "/healthz") {
    return Response.json({
      ok: true,
      edge: "heav3ns-edge-fabric",
      runtime: env.HEAV3NS_RUNTIME ?? "heav3ns-native",
    });
  }

  // Instant Edge-accelerated `/v1/bootstrap` + proactive background container pre-warm so
  // players see `ONLINE` in <15ms on Title Screen while the container warms before they click Sign In!
  if (url.pathname === "/v1/bootstrap" && request.method === "GET") {
    const prewarmPrimary = () => {
      if (!env.HEAV3NS_CONTAINER) return;
      const stub = selectContainerStub(env, "/healthz");
      const warmPromise = stub
        .fetch(new Request("https://play.onjoysword.top/healthz", { method: "GET" }))
        .catch(() => null);
      if (ctx && typeof ctx.waitUntil === "function") {
        ctx.waitUntil(warmPromise);
      } else {
        void warmPromise;
      }
    };
    const now = Date.now();
    if (l1BootstrapCache && l1BootstrapCache.expiresAtMs > now) {
      prewarmPrimary();
      return new Response(l1BootstrapCache.body, {
        status: 200,
        headers: {
          "content-type": "application/json; charset=utf-8",
          "cache-control": "public, max-age=30, stale-while-revalidate=60",
          "x-heav3ns-edge-cache": "HIT-L1",
        },
      });
    }
    const edgeFallbackPayload = JSON.stringify({
      ok: true,
      service: "heav3ns-server",
      online_mode: true,
      asset_base_url:
        env.HEAV3NS_PUBLIC_ASSET_BASE_URL || `${url.origin}/v1/assets`,
      capabilities: {
        auth_sessions: true,
        cloud_profile_sync: true,
        knc_tcp_tunnel: "/v1/tcp-tunnel/9300",
        knc_udp_tunnel: "/v1/udp-tunnel/9401",
        live_sse_stream: "/v1/events/stream",
        guilds: true,
        sparring_rooms: true,
        pvp_queue: "/v1/pvp/arena/enqueue",
        dungeon_queue: "/api/dungeon/queue",
      },
      release_policy: {
        initial_release_pvp_disabled: true,
        sparring_stage_combat_enabled: true,
        dungeon_combat_enabled: true,
      },
    });
    l1BootstrapCache = {
      body: edgeFallbackPayload,
      expiresAtMs: now + EDGE_BOOTSTRAP_TTL_MS,
    };
    prewarmPrimary();
    return new Response(edgeFallbackPayload, {
      status: 200,
      headers: {
        "content-type": "application/json; charset=utf-8",
        "cache-control": "public, max-age=30, stale-while-revalidate=60",
        "x-heav3ns-edge-cache": "EDGE-FASTPATH",
      },
    });
  }

  if (url.pathname === "/readyz") {
    let dbOk = true;
    if (env.DB) {
      dbOk = Boolean(
        await env.DB.prepare("SELECT 1 AS ok")
          .first<{ ok: number }>()
          .catch(() => null)
      );
    }
    return Response.json({ ready: dbOk, edge: "heav3ns-edge-fabric" }, { status: dbOk ? 200 : 503 });
  }

  // Internal DO bridges (strictly gated by constant-time internal secret)
  if (url.pathname === "/internal/persistence/snapshot") {
    if (!verifyInternalSecret(request, env)) {
      return edgeErrorJson(403, "forbidden", "Invalid internal secret");
    }
    if (!env.ARTIFACTS) {
      return edgeErrorJson(503, "artifacts_unavailable", "Private R2 ARTIFACTS bucket not bound.");
    }
    const snapKey = "ledger/heav3ns_ledger.snapshot.json";
    if (request.method === "GET") {
      const obj = await env.ARTIFACTS.get(snapKey);
      if (!obj) {
        return edgeErrorJson(404, "not_found", "No durable ledger snapshot stored yet.");
      }
      const hdrs = new Headers({
        "content-type": obj.httpMetadata?.contentType ?? "application/json; charset=utf-8",
        "cache-control": "no-store",
      });
      if (obj.customMetadata?.encoding) {
        hdrs.set("x-heav3ns-snapshot-encoding", obj.customMetadata.encoding);
      }
      if (obj.customMetadata?.wal_seq) {
        hdrs.set("x-heav3ns-snapshot-wal-seq", obj.customMetadata.wal_seq);
      }
      return new Response(obj.body, { status: 200, headers: hdrs });
    }
    if (request.method === "PUT") {
      const body = await request.arrayBuffer();
      if (body.byteLength === 0 || body.byteLength > 32 * 1024 * 1024) {
        return edgeErrorJson(400, "invalid_snapshot", "Snapshot size out of bounds.");
      }
      const encoding = (request.headers.get("x-heav3ns-snapshot-encoding") ?? "").trim().toLowerCase();
      // Monotonicity / anti-wipe guard: never allow a lower wal_seq snapshot (e.g. an accidental
      // empty cold-boot container) to overwrite a higher-wal_seq durable R2 snapshot.
      const headerWalSeq = Number(request.headers.get("x-heav3ns-snapshot-wal-seq") ?? "");
      let incomingWalSeq = Number.isFinite(headerWalSeq) && headerWalSeq >= 0 ? Math.trunc(headerWalSeq) : -1;
      if (incomingWalSeq < 0 && encoding !== "gzip") {
        try {
          const headProbe = new TextDecoder().decode(body.slice(0, Math.min(256, body.byteLength)));
          const m = headProbe.match(/"wal_seq"\s*:\s*(\d+)/);
          if (m) incomingWalSeq = Number.parseInt(m[1], 10);
        } catch {
          // ignore probe parse error
        }
      }
      const forceOverwrite = request.headers.get("x-heav3ns-snapshot-force") === "1";
      if (!forceOverwrite && incomingWalSeq >= 0 && typeof env.ARTIFACTS.head === "function") {
        const existingHead = await env.ARTIFACTS.head(snapKey).catch(() => null);
        const existingSeq = Number(existingHead?.customMetadata?.wal_seq ?? "");
        if (Number.isFinite(existingSeq) && existingSeq > incomingWalSeq) {
          return edgeErrorJson(
            409,
            "snapshot_wal_seq_regression",
            `Rejected snapshot regression (incoming wal_seq=${incomingWalSeq} < stored wal_seq=${existingSeq}).`
          );
        }
      }
      const customMetadata: Record<string, string> = {};
      if (incomingWalSeq >= 0) customMetadata.wal_seq = String(incomingWalSeq);
      if (encoding === "gzip") customMetadata.encoding = "gzip";
      await env.ARTIFACTS.put(snapKey, body, {
        httpMetadata: {
          contentType: encoding === "gzip" ? "application/gzip" : "application/json; charset=utf-8",
        },
        ...(Object.keys(customMetadata).length > 0 ? { customMetadata } : {}),
      });
      return Response.json({
        ok: true,
        bytes: body.byteLength,
        wal_seq: incomingWalSeq >= 0 ? incomingWalSeq : null,
        encoding: encoding === "gzip" ? "gzip" : "identity",
      });
    }
    return edgeErrorJson(405, "method_not_allowed", "Only GET and PUT are supported.");
  }

  // Internal D1 durable chat log archive writer (strictly gated by HEAV3NS_INTERNAL_SECRET)
  if (url.pathname === "/internal/persistence/chat-log") {
    if (!verifyInternalSecret(request, env)) {
      return edgeErrorJson(403, "forbidden", "Invalid internal secret");
    }
    if (request.method !== "POST") {
      return edgeErrorJson(405, "method_not_allowed", "Only POST is supported.");
    }
    if (!env.DB) {
      return edgeErrorJson(503, "db_unavailable", "D1 DB binding not available.");
    }
    let body: Record<string, unknown>;
    try {
      body = (await request.json()) as Record<string, unknown>;
    } catch {
      return edgeErrorJson(400, "invalid_json", "Expected JSON chat log record.");
    }
    const id = String(body.id ?? "").trim();
    const channel = String(body.channel ?? "town").trim().slice(0, 32);
    const realmId = String(body.realm_id ?? "elrios-main").trim().slice(0, 64);
    const worldSlug = String(body.world_slug ?? "ruben_village").trim().slice(0, 64);
    const senderAccountId =
      typeof body.sender_account_id === "string" && body.sender_account_id.trim()
        ? body.sender_account_id.trim().slice(0, 64)
        : null;
    const senderUid = Number.isFinite(Number(body.sender_uid)) ? Math.trunc(Number(body.sender_uid)) : 0;
    const senderNick = String(body.sender_nick ?? "Player").trim().slice(0, 64);
    const recipientAccountId =
      typeof body.recipient_account_id === "string" && body.recipient_account_id.trim()
        ? body.recipient_account_id.trim().slice(0, 64)
        : null;
    const recipientNick =
      typeof body.recipient_nick === "string" && body.recipient_nick.trim()
        ? body.recipient_nick.trim().slice(0, 64)
        : null;
    const message = String(body.message ?? "").slice(0, 400);
    const createdAt = String(body.created_at ?? new Date().toISOString()).slice(0, 64);
    if (!id || !message) {
      return edgeErrorJson(400, "invalid_chat_log", "Missing id or message.");
    }
    await env.DB.prepare(
      `INSERT OR IGNORE INTO chat_logs (
        message_id, channel, realm_id, world_slug, sender_account_id, sender_uid,
        sender_nick, recipient_account_id, recipient_nick, message, created_at
      ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)`
    )
      .bind(
        id,
        channel,
        realmId,
        worldSlug,
        senderAccountId,
        senderUid,
        senderNick,
        recipientAccountId,
        recipientNick,
        message,
        createdAt
      )
      .run();
    return Response.json({ ok: true, id });
  }

  // Internal D1 zero-PII game observability & DAU/session rollup writer (gated by HEAV3NS_INTERNAL_SECRET)
  if (url.pathname === "/internal/persistence/telemetry") {
    if (!verifyInternalSecret(request, env)) {
      return edgeErrorJson(403, "forbidden", "Invalid internal secret");
    }
    if (request.method !== "POST") {
      return edgeErrorJson(405, "method_not_allowed", "Only POST is supported.");
    }
    if (!env.DB) {
      return edgeErrorJson(503, "db_unavailable", "D1 DB binding not available.");
    }
    let body: Record<string, unknown>;
    try {
      body = (await request.json()) as Record<string, unknown>;
    } catch {
      return edgeErrorJson(400, "invalid_json", "Expected JSON telemetry event.");
    }
    const kind = String(body.kind ?? "");
    if (kind === "daily_active") {
      const dayUtc = String(body.day_utc ?? "").slice(0, 16);
      const accountHash = String(body.account_hash ?? "").slice(0, 64);
      const seenAt = String(body.seen_at ?? new Date().toISOString()).slice(0, 64);
      if (!dayUtc || !accountHash) {
        return edgeErrorJson(400, "invalid_telemetry", "Missing day_utc or account_hash.");
      }
      await env.DB.prepare(
        `INSERT INTO daily_active_accounts (day_utc, account_hash, first_seen_at, last_seen_at, sessions_count)
         VALUES (?1, ?2, ?3, ?3, 1)
         ON CONFLICT(day_utc, account_hash) DO UPDATE SET
           last_seen_at = excluded.last_seen_at,
           sessions_count = daily_active_accounts.sessions_count + 1`
      )
        .bind(dayUtc, accountHash, seenAt)
        .run();
      return Response.json({ ok: true, kind });
    }
    if (kind === "session_ended") {
      const sessionId = String(body.session_id ?? "").slice(0, 96);
      const accountHash = String(body.account_hash ?? "").slice(0, 64);
      if (!sessionId || !accountHash) {
        return edgeErrorJson(400, "invalid_telemetry", "Missing session_id or account_hash.");
      }
      await env.DB.prepare(
        `INSERT INTO game_sessions_log (
           session_id, account_hash, realm_id, world_slug, hero_id, status,
           started_at, ended_at, duration_ms, chat_count, zone_transfers
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(session_id) DO UPDATE SET
           world_slug = excluded.world_slug,
           hero_id = excluded.hero_id,
           status = excluded.status,
           ended_at = excluded.ended_at,
           duration_ms = excluded.duration_ms,
           chat_count = excluded.chat_count,
           zone_transfers = excluded.zone_transfers`
      )
        .bind(
          sessionId,
          accountHash,
          String(body.realm_id ?? "elrios-main").slice(0, 64),
          String(body.world_slug ?? "ruben_village").slice(0, 64),
          String(body.hero_id ?? "elsword").slice(0, 32),
          String(body.status ?? "completed").slice(0, 32),
          String(body.started_at ?? new Date().toISOString()).slice(0, 64),
          String(body.ended_at ?? new Date().toISOString()).slice(0, 64),
          Math.max(0, Math.trunc(Number(body.duration_ms ?? 0))),
          Math.max(0, Math.trunc(Number(body.chat_count ?? 0))),
          Math.max(0, Math.trunc(Number(body.zone_transfers ?? 0)))
        )
        .run();
      return Response.json({ ok: true, kind });
    }
    if (kind === "daily_metrics_snapshot") {
      const dayUtc = String(body.day_utc ?? "").slice(0, 16);
      if (!dayUtc) {
        return edgeErrorJson(400, "invalid_telemetry", "Missing day_utc.");
      }
      await env.DB.prepare(
        `INSERT INTO daily_game_metrics (
           day_utc, registrations, logins, auth_failures, peak_ccu,
           sessions_started, sessions_completed, total_session_ms,
           town_chats, whispers, cashshop_purchases, gacha_wishes,
           iap_transactions, iap_revenue_cents, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
         ON CONFLICT(day_utc) DO UPDATE SET
           registrations = MAX(daily_game_metrics.registrations, excluded.registrations),
           logins = MAX(daily_game_metrics.logins, excluded.logins),
           auth_failures = MAX(daily_game_metrics.auth_failures, excluded.auth_failures),
           peak_ccu = MAX(daily_game_metrics.peak_ccu, excluded.peak_ccu),
           sessions_started = MAX(daily_game_metrics.sessions_started, excluded.sessions_started),
           sessions_completed = MAX(daily_game_metrics.sessions_completed, excluded.sessions_completed),
           total_session_ms = MAX(daily_game_metrics.total_session_ms, excluded.total_session_ms),
           town_chats = MAX(daily_game_metrics.town_chats, excluded.town_chats),
           whispers = MAX(daily_game_metrics.whispers, excluded.whispers),
           cashshop_purchases = MAX(daily_game_metrics.cashshop_purchases, excluded.cashshop_purchases),
           gacha_wishes = MAX(daily_game_metrics.gacha_wishes, excluded.gacha_wishes),
           iap_transactions = MAX(daily_game_metrics.iap_transactions, excluded.iap_transactions),
           iap_revenue_cents = MAX(daily_game_metrics.iap_revenue_cents, excluded.iap_revenue_cents),
           updated_at = excluded.updated_at`
      )
        .bind(
          dayUtc,
          Math.max(0, Math.trunc(Number(body.registrations ?? 0))),
          Math.max(0, Math.trunc(Number(body.logins ?? 0))),
          Math.max(0, Math.trunc(Number(body.auth_failures ?? 0))),
          Math.max(0, Math.trunc(Number(body.peak_ccu ?? 0))),
          Math.max(0, Math.trunc(Number(body.sessions_started ?? 0))),
          Math.max(0, Math.trunc(Number(body.sessions_completed ?? 0))),
          Math.max(0, Math.trunc(Number(body.total_session_ms ?? 0))),
          Math.max(0, Math.trunc(Number(body.town_chats ?? 0))),
          Math.max(0, Math.trunc(Number(body.whispers ?? 0))),
          Math.max(0, Math.trunc(Number(body.cashshop_purchases ?? 0))),
          Math.max(0, Math.trunc(Number(body.gacha_wishes ?? 0))),
          Math.max(0, Math.trunc(Number(body.iap_transactions ?? 0))),
          Math.max(0, Math.trunc(Number(body.iap_revenue_cents ?? 0))),
          String(body.updated_at ?? new Date().toISOString()).slice(0, 64)
        )
        .run();
      return Response.json({ ok: true, kind });
    }
    return edgeErrorJson(400, "unknown_telemetry_kind", `Unsupported telemetry kind '${kind}'.`);
  }

  // Authenticated high-throughput R2 public asset sync bridge (strictly gated by HEAV3NS_INTERNAL_SECRET)
  if (url.pathname === "/internal/assets/object") {
    if (!verifyInternalSecret(request, env)) {
      return edgeErrorJson(403, "forbidden", "Invalid internal secret");
    }
    if (request.method !== "PUT") {
      return edgeErrorJson(405, "method_not_allowed", "Only PUT is supported.");
    }
    if (!env.PUBLIC_ASSETS) {
      return edgeErrorJson(503, "public_assets_unavailable", "PUBLIC_ASSETS R2 bucket not bound.");
    }
    const key = (url.searchParams.get("key") ?? "").trim().replace(/^\/+/, "");
    if (!key || key.length > 256 || key.includes("..") || !/^[a-zA-Z0-9._/\-]+$/.test(key)) {
      return edgeErrorJson(400, "invalid_asset_key", "Invalid or unsafe R2 asset key.");
    }
    const body = await request.arrayBuffer();
    if (body.byteLength === 0 || body.byteLength > 32 * 1024 * 1024) {
      return edgeErrorJson(400, "invalid_asset_size", "Asset size out of bounds (1B..32MiB).");
    }
    const contentType = request.headers.get("content-type")?.trim() || guessAssetContentType(key);
    const cacheControl =
      request.headers.get("x-asset-cache-control")?.trim() ||
      (key.endsWith(".json")
        ? "public, max-age=60, stale-while-revalidate=300"
        : "public, max-age=31536000, immutable");
    await env.PUBLIC_ASSETS.put(key, body, {
      httpMetadata: { contentType, cacheControl },
    });
    return Response.json({ ok: true, key, bytes: body.byteLength });
  }

  const streamMatch = url.pathname.match(RE_INTERNAL_STREAM);
  if (streamMatch) {
    if (!verifyInternalSecret(request, env)) {
      return edgeErrorJson(403, "forbidden", "Invalid internal secret");
    }
    const stub = env.STREAM_HUB.get(env.STREAM_HUB.idFromName(streamMatch[1]));
    return stub.fetch(new Request(`http://stream.internal/${streamMatch[2]}`, request));
  }

  const coordMatch = url.pathname.match(RE_INTERNAL_COORD);
  if (coordMatch) {
    if (!verifyInternalSecret(request, env)) {
      return edgeErrorJson(403, "forbidden", "Invalid internal secret");
    }
    const stub = env.GAME_COORDINATION.get(env.GAME_COORDINATION.idFromName(coordMatch[1]));
    return stub.fetch(new Request(`http://coord.internal${coordMatch[2]}${url.search}`, request));
  }

  // Edge public asset CDN delivery from PUBLIC_ASSETS R2 bucket (supports GET/HEAD + 206 Range streaming)
  if (
    (request.method === "GET" || request.method === "HEAD") &&
    (url.pathname.startsWith("/v1/assets/") || url.pathname.startsWith("/staging/assets/"))
  ) {
    const rawKey = url.pathname.startsWith("/v1/assets/")
      ? url.pathname.slice("/v1/assets/".length)
      : url.pathname.slice("/staging/assets/".length);
    let key = decodeURIComponent(rawKey);
    // Self-heal double-prefixed CDN asset URLs from cached older clients
    // (e.g. `/v1/assets/https://play.onjoysword.top/v1/assets/cashshop/...` -> `cashshop/...`).
    if (/^https?:\/\//i.test(key)) {
      const nestedMarker = key.indexOf("/v1/assets/");
      if (nestedMarker !== -1) {
        key = key.slice(nestedMarker + "/v1/assets/".length);
      }
    }
    key = key.replace(/^\/+/, "");
    const r2Hit = await handlePublicAssetFromR2(request, env, key);
    if (r2Hit) return r2Hit;
  }

  // Strict Edge Cookie/CSRF guard before any container wakeup
  const csrfRejection = verifyEdgeCookieCsrf(request, url, env);
  if (csrfRejection) return csrfRejection;

  // Bounce House 64 KiB Edge mutation body cap (ADR-0011 P1-BH-03: reject 413 before container wakeup)
  if (
    (request.method === "POST" || request.method === "PUT") &&
    (url.pathname.startsWith("/v1/cashshop/") ||
      url.pathname.startsWith("/v1/economy/") ||
      url.pathname.startsWith("/v1/iap/") ||
      url.pathname.startsWith("/v1/profile/") ||
      url.pathname.startsWith("/v1/auth/"))
  ) {
    const contentLen = Number(request.headers.get("content-length") ?? "0");
    if (Number.isFinite(contentLen) && contentLen > MAX_MUTATION_BODY_BYTES) {
      return edgeErrorJson(413, "payload_too_large", "Request body exceeds 64 KiB edge limit.");
    }
  }

  // Edge rate limiting on auth, settlement, IAP verify & WebSocket world-instance upgrade storms
  if (
    url.pathname === "/v1/auth/login" ||
    url.pathname === "/v1/auth/register" ||
    url.pathname === "/v1/cashshop/purchase" ||
    url.pathname === "/v1/cashshop/locker/claim" ||
    url.pathname === "/v1/economy/wish" ||
    url.pathname === "/v1/economy/convert-kc" ||
    url.pathname.startsWith("/v1/iap/") ||
    url.pathname.startsWith("/v1/world/ws/")
  ) {
    const ip = request.headers.get("cf-connecting-ip") ?? "127.0.0.1";
    const isWorldUpgrade = url.pathname.startsWith("/v1/world/ws/");
    const bucketPath = isWorldUpgrade ? "/v1/world/ws" : url.pathname;
    const limit =
      url.pathname === "/v1/cashshop/purchase" ||
      url.pathname === "/v1/cashshop/locker/claim" ||
      url.pathname === "/v1/economy/wish" ||
      url.pathname === "/v1/economy/convert-kc" ||
      url.pathname.startsWith("/v1/iap/")
        ? 25
        : 30;
    const rl = await checkEdgeRateLimit(env, `edge:${bucketPath}:${ip}`, limit, 60_000);
    if (!rl.allowed) {
      return new Response(
        JSON.stringify({ ok: false, error: { code: "rate_limited", message: "Too many requests" } }),
        {
          status: 429,
          headers: { "content-type": "application/json", "retry-after": String(rl.retryAfterSecs) },
        }
      );
    }
  }

  // Invalidate isolate L1 & KV auth caches on logout, revoke-all, account deletion, or admin containment
  if (
    ((url.pathname === "/v1/auth/logout" || url.pathname === "/v1/auth/revoke-all") &&
      request.method === "POST") ||
    (url.pathname === "/v1/auth/account" && request.method === "DELETE") ||
    (url.pathname.startsWith("/v1/admin/accounts/") && request.method === "POST")
  ) {
    invalidateEdgeAuthCaches();
    await evictBearerAtEdge(request, env, false);
  }

  // Edge SSE stream subscription routed directly to GameStreamHubDO when topic is specified
  if (url.pathname === "/v1/edge/stream" && env.STREAM_HUB) {
    const topic = url.searchParams.get("topic") ?? "global:chat";
    const stub = env.STREAM_HUB.get(env.STREAM_HUB.idFromName(topic));
    return stub.fetch(request);
  }

  // Edge canonical L1 read cache for public Guild & Sparring Room directories
  const isCacheableDirectoryGet =
    request.method === "GET" &&
    (url.pathname === "/v1/guilds" || url.pathname === "/v1/sparring/rooms");
  const canonicalKey = isCacheableDirectoryGet ? canonicalizeEdgeCacheUrl(url) : "";
  if (isCacheableDirectoryGet) {
    const hit = l1DirectoryCache.get(canonicalKey);
    if (hit && hit.expiresAtMs > Date.now()) {
      return new Response(hit.body, {
        status: 200,
        headers: {
          "content-type": "application/json",
          "x-heav3ns-edge-cache": "HIT-L1",
        },
      });
    }
  }
  if (request.method !== "GET" && request.method !== "HEAD") {
    if (url.pathname.startsWith("/v1/guilds")) invalidateEdgeDirectoryCache("/v1/guilds");
    if (url.pathname.startsWith("/v1/sparring")) invalidateEdgeDirectoryCache("/v1/sparring");
  }

  // Strip caller-supplied untrusted internal headers BEFORE edge auth injects verified headers!
  const forwardedHeaders = new Headers(request.headers);
  stripUntrustedInternalHeaders(forwardedHeaders);
  const edgePrincipal = await verifyBearerAtEdge(request, env, url);
  if (edgePrincipal && env.HEAV3NS_INTERNAL_SECRET) {
    forwardedHeaders.set("x-heav3ns-internal-secret", env.HEAV3NS_INTERNAL_SECRET);
    forwardedHeaders.set("x-heav3ns-account-id", edgePrincipal.account_id);
    forwardedHeaders.set("x-heav3ns-user-uid", String(edgePrincipal.user_uid));
    forwardedHeaders.set("x-heav3ns-username", edgePrincipal.username);
  }

  // Route remaining stateful HTTP & WebSocket tunnels to Heav3nsContainer
  // A-EDGE-03: Allow single retry on container eviction (502/503/504) ONLY for GET/HEAD or
  // explicitly idempotent settlement POSTs carrying Idempotency-Key.
  const containerStub = selectContainerStub(env, url.pathname);
  const isWebSocketUpgrade = (request.headers.get("upgrade") ?? "").toLowerCase() === "websocket";
  if (isWebSocketUpgrade) {
    const buildWsReq = (isRetry: boolean) => {
      const hdrs = new Headers(forwardedHeaders);
      if (isRetry) hdrs.set("x-heav3ns-container-retry", "1");
      return new Request(request.url, {
        method: request.method,
        headers: hdrs,
      });
    };
    try {
      const wsResp = await containerStub.fetch(buildWsReq(false));
      if (wsResp.status === 502 || wsResp.status === 503 || wsResp.status === 504) {
        return containerStub.fetch(buildWsReq(true));
      }
      return wsResp;
    } catch {
      return containerStub.fetch(buildWsReq(true));
    }
  }
  const idemKey = request.headers.get("idempotency-key")?.trim() ?? "";
  const isIdempotentSettlement =
    request.method === "POST" &&
    (url.pathname === "/v1/cashshop/purchase" ||
      url.pathname === "/v1/cashshop/locker/claim" ||
      url.pathname === "/v1/economy/wish" ||
      url.pathname === "/v1/economy/convert-kc" ||
      url.pathname === "/v1/iap/apple/verify" ||
      url.pathname === "/v1/iap/google/verify" ||
      url.pathname === "/v1/iap/promo/redeem") &&
    idemKey.length > 0;
  const isSafeAuthOrCas =
    (request.method === "POST" &&
      (url.pathname === "/v1/auth/login" || url.pathname === "/v1/auth/logout")) ||
    (request.method === "PUT" && url.pathname === "/v1/profile/sync");
  const canRetryEviction =
    request.method === "GET" ||
    request.method === "HEAD" ||
    isSafeAuthOrCas ||
    isIdempotentSettlement;

  const bodyBuf =
    request.method === "GET" || request.method === "HEAD"
      ? undefined
      : await request.arrayBuffer();

  // Edge SingleFlightDO coalescing for idempotent settlement POSTs to stop cross-isolate duplicate work
  let sfStub: DurableObjectStub | null = null;
  let sfIdentity = "";
  let sfRunId = "";
  if (isIdempotentSettlement && env.SINGLE_FLIGHT) {
    const callerScope = edgePrincipal?.account_id ?? (request.headers.get("cf-connecting-ip") ?? "anon");
    sfIdentity = `settle:${url.pathname}:${callerScope}:${idemKey}`;
    const bodyText = bodyBuf ? new TextDecoder().decode(bodyBuf) : "";
    const payloadDigest = await sha256Hex(bodyText);
    sfStub = env.SINGLE_FLIGHT.get(env.SINGLE_FLIGHT.idFromName(sfIdentity));
    const acq = await sfStub
      .fetch(
        new Request("http://sf.internal/acquire", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ identity: sfIdentity, payload_digest: payloadDigest }),
        })
      )
      .then((r) => r.json() as Promise<{ role?: string; run_id?: string; error?: string }>)
      .catch(() => null);
    if (acq?.role === "conflict") {
      return new Response(
        JSON.stringify({
          ok: false,
          retryable: false,
          error: {
            code: "idempotency_payload_mismatch",
            message: "Idempotency-Key reused concurrently with a different payload digest.",
            run_id: acq.run_id ?? "",
          },
        }),
        {
          status: 409,
          headers: {
            "content-type": "application/json",
            "x-heav3ns-edge-singleflight": "payload_mismatch",
          },
        }
      );
    }
    if (acq?.role === "follower") {
      return new Response(
        JSON.stringify({
          ok: false,
          retryable: true,
          error: {
            code: "settlement_in_flight",
            message: "Identical idempotent settlement is currently in flight; retry momentarily.",
            run_id: acq.run_id ?? "",
          },
        }),
        {
          status: 409,
          headers: {
            "content-type": "application/json",
            "x-heav3ns-edge-singleflight": "coalesced_follower",
          },
        }
      );
    }
    sfRunId = acq?.run_id ?? "";
  }

  const makeReq = (isRetry: boolean) => {
    const hdrs = new Headers(forwardedHeaders);
    if (isRetry) hdrs.set("x-heav3ns-container-retry", "1");
    return new Request(request.url, {
      method: request.method,
      headers: hdrs,
      body: bodyBuf,
    });
  };

  try {
    let resp = await containerStub.fetch(makeReq(false));
    if (canRetryEviction && (resp.status === 502 || resp.status === 503 || resp.status === 504)) {
      resp = await containerStub.fetch(makeReq(true));
    }
    // Negative-cache confirmed 401 Bearer tokens (defeats invalid-token spray without poisoning
    // valid tokens when D1 auth_sessions mirror is not populated) and warm L1/KV on login/register.
    if (resp.status === 401 && request.headers.has("authorization")) {
      await evictBearerAtEdge(request, env, true);
    } else if (
      (resp.status === 200 || resp.status === 201) &&
      (url.pathname === "/v1/auth/login" || url.pathname === "/v1/auth/register")
    ) {
      const cloned = resp.clone();
      const authPayload = (await cloned.json().catch(() => null)) as {
        ok?: boolean;
        token?: string;
        account?: { account_id?: string; user_uid?: number; username?: string };
      } | null;
      if (
        authPayload?.ok &&
        typeof authPayload.token === "string" &&
        authPayload.account?.account_id &&
        typeof authPayload.account.user_uid === "number" &&
        typeof authPayload.account.username === "string"
      ) {
        await cacheVerifiedPrincipalAtEdge(
          authPayload.token,
          {
            account_id: authPayload.account.account_id,
            user_uid: authPayload.account.user_uid,
            username: authPayload.account.username,
          },
          env
        );
      }
    }
    if (resp.status === 409) {
      invalidateEdgeDirectoryCache();
      const hdrs = new Headers(resp.headers);
      hdrs.set("x-heav3ns-edge-cache", "CONFLICT-INVALIDATED");
      return new Response(resp.body, {
        status: resp.status,
        statusText: resp.statusText,
        headers: hdrs,
      });
    }
    if (isCacheableDirectoryGet && resp.status === 200) {
      const bodyText = await resp.text();
      if (l1DirectoryCache.size >= EDGE_READ_L1_MAX) {
        const oldest = l1DirectoryCache.keys().next().value;
        if (oldest) l1DirectoryCache.delete(oldest);
      }
      l1DirectoryCache.set(canonicalKey, {
        body: bodyText,
        expiresAtMs: Date.now() + EDGE_READ_TTL_MS,
      });
      const hdrs = new Headers(resp.headers);
      hdrs.set("x-heav3ns-edge-cache", "MISS");
      return new Response(bodyText, { status: 200, headers: hdrs });
    }
    return resp;
  } finally {
    if (sfStub && sfIdentity && sfRunId) {
      await sfStub
        .fetch(
          new Request("http://sf.internal/release", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ identity: sfIdentity, run_id: sfRunId }),
          })
        )
        .catch(() => {});
    }
  }
}
