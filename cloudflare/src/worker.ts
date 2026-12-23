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
const l1DirectoryCache = new Map<string, { body: string; expiresAtMs: number }>();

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

async function verifyBearerAtEdge(
  request: Request,
  env: Env
): Promise<CachedPrincipal | null> {
  const auth = request.headers.get("authorization") ?? "";
  const raw = auth.startsWith("Bearer ") ? auth.slice(7).trim() : "";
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
    // 15s bounded negative cache (4096 cap) to defeat invalid-token spray storms
    if (startedEpoch === authCacheEpoch) {
      if (l1NegativeTokenCache.size >= 4096) {
        const oldest = l1NegativeTokenCache.keys().next().value;
        if (oldest) l1NegativeTokenCache.delete(oldest);
      }
      l1NegativeTokenCache.set(tokenHash, now + 15_000);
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
      const resp = await stub.fetch(
        new Request("http://coord.internal/rl/check", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ key: rlKey, max_requests: maxRequests, window_ms: windowMs, cost: 1 }),
        })
      );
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

async function handlePublicAssetFromR2(request: Request, env: Env, key: string): Promise<Response | null> {
  if (!env.PUBLIC_ASSETS || !key || key.includes("..")) return null;
  const obj = await env.PUBLIC_ASSETS.get(key);
  if (!obj) return null;
  const etag = `"${obj.etag}"`;
  if (request.headers.get("if-none-match")?.trim() === etag) {
    return new Response(null, { status: 304, headers: { etag } });
  }
  const cacheControl = key.endsWith(".json")
    ? "public, max-age=60, stale-while-revalidate=300"
    : "public, max-age=31536000, immutable";
  return new Response(obj.body, {
    status: 200,
    headers: {
      "content-type": obj.httpMetadata?.contentType ?? "application/octet-stream",
      etag,
      "cache-control": cacheControl,
      "cdn-cache-control": cacheControl,
    },
  });
}

function selectContainerStub(env: Env, pathname: string): DurableObjectStub {
  // Preserve stateful affinity for real-time Shared-World Town WS, KNC/UDP tunnels & matchmaking on primary shard
  let shard = "primary";
  if (pathname.startsWith("/v1/world/") || pathname.startsWith("/v1/worlds/")) {
    shard = "primary";
  } else if (pathname.startsWith("/v1/profile") || pathname.startsWith("/v1/roster")) {
    shard = `profile-${fnv1a32(pathname) % 4}`;
  } else if (pathname.startsWith("/v1/guilds") || pathname.startsWith("/v1/sparring")) {
    shard = "social-0";
  }
  return env.HEAV3NS_CONTAINER.get(env.HEAV3NS_CONTAINER.idFromName(shard));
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
      resp = await handleRoute(request, url, env);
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

async function handleRoute(request: Request, url: URL, env: Env): Promise<Response> {
  if (url.pathname === "/healthz") {
    return Response.json({
      ok: true,
      edge: "heav3ns-edge-fabric",
      runtime: env.HEAV3NS_RUNTIME ?? "heav3ns-native",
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

  // Edge public asset CDN delivery from PUBLIC_ASSETS R2 bucket (fallback to container)
  if (
    request.method === "GET" &&
    (url.pathname.startsWith("/v1/assets/") || url.pathname.startsWith("/staging/assets/"))
  ) {
    const key = url.pathname.startsWith("/v1/assets/")
      ? url.pathname.slice("/v1/assets/".length)
      : url.pathname.slice("/staging/assets/".length);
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

  // Invalidate isolate L1 auth caches on logout or revoke-all
  if (
    (url.pathname === "/v1/auth/logout" || url.pathname === "/v1/auth/revoke-all") &&
    request.method === "POST"
  ) {
    invalidateEdgeAuthCaches();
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
  const edgePrincipal = await verifyBearerAtEdge(request, env);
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
  const idemKey = request.headers.get("idempotency-key")?.trim() ?? "";
  const isIdempotentSettlement =
    request.method === "POST" &&
    (url.pathname === "/v1/cashshop/purchase" ||
      url.pathname === "/v1/economy/wish" ||
      url.pathname === "/v1/economy/convert-kc" ||
      url.pathname === "/v1/iap/apple/verify" ||
      url.pathname === "/v1/iap/google/verify") &&
    idemKey.length > 0;
  const canRetryEviction =
    request.method === "GET" || request.method === "HEAD" || isIdempotentSettlement;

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
