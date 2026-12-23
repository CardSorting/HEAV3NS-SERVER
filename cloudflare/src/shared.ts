// [LAYER: INFRASTRUCTURE]
// Shared edge helpers: Env interface, constant-time secret verification, SHA-256, CORS, security headers.

export interface DispatchMessage {
  event_id: string;
  topic: string;
  payload: unknown;
}

export interface Env {
  DB: D1Database;
  ARTIFACTS: R2Bucket;
  PUBLIC_ASSETS: R2Bucket;
  TOKEN_CACHE: KVNamespace;
  DISPATCH_QUEUE: Queue<DispatchMessage>;
  STREAM_HUB: DurableObjectNamespace;
  SINGLE_FLIGHT: DurableObjectNamespace;
  GAME_COORDINATION: DurableObjectNamespace;
  HEAV3NS_CONTAINER: DurableObjectNamespace;
  HEAV3NS_RUNTIME?: string;
  LOCAL_CONTAINER_URL?: string;
  HEAV3NS_PUBLIC_BASE_URL?: string;
  HEAV3NS_CORS_ORIGINS?: string;
  HEAV3NS_PUBLIC_ASSET_BASE_URL?: string;
  HEAV3NS_CF_STREAM_HUB_URL?: string;
  HEAV3NS_CF_COORDINATION_URL?: string;
  HEAV3NS_INTERNAL_SECRET?: string;
  HEAV3NS_MASTER_SECRET?: string;
  HEAV3NS_ADMIN_KEY?: string;
  HEAV3NS_TRUST_FORWARDED_HOST?: string;
  HEAV3NS_APPLE_BUNDLE_ID?: string;
  HEAV3NS_GOOGLE_PACKAGE_NAME?: string;
  HEAV3NS_GOOGLE_PLAY_ACCESS_TOKEN?: string;
  HEAV3NS_IAP_ALLOW_SANDBOX?: string;
  CLOUDFLARE_ACCOUNT_ID?: string;
  CLOUDFLARE_D1_DATABASE_ID?: string;
}

const ENCODER = new TextEncoder();

export async function sha256Hex(input: string | Uint8Array): Promise<string> {
  const bytes = typeof input === "string" ? ENCODER.encode(input) : input;
  const copy = new Uint8Array(bytes.byteLength);
  copy.set(bytes);
  const digest = await crypto.subtle.digest("SHA-256", copy.buffer);
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

export function constantTimeEqual(a: string, b: string): boolean {
  if (a.length !== b.length || a.length === 0) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i += 1) {
    diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  }
  return diff === 0;
}

export function verifyInternalSecret(request: Request, env: Env): boolean {
  const expected = env.HEAV3NS_INTERNAL_SECRET ?? "";
  const candidate = request.headers.get("x-heav3ns-internal-secret") ?? "";
  return constantTimeEqual(expected, candidate);
}

export function resolveAllowedCorsOrigin(origin: string | null, env: Env): string | null {
  if (!origin) return null;
  const trimmed = origin.trim();
  if (!trimmed) return null;
  if (trimmed === "capacitor://localhost" || trimmed === "https://localhost") {
    return trimmed;
  }
  if (/^https:\/\/([a-z0-9-]+\.)?heav3ns-client\.pages\.dev$/i.test(trimmed)) {
    return trimmed;
  }
  if (
    env.LOCAL_CONTAINER_URL &&
    (trimmed.startsWith("http://127.0.0.1:") || trimmed.startsWith("http://localhost:"))
  ) {
    return trimmed;
  }
  const allowlist = (env.HEAV3NS_CORS_ORIGINS ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  return allowlist.find((item) => item.toLowerCase() === trimmed.toLowerCase()) ? trimmed : null;
}

export function edgeErrorJson(status: number, code: string, message: string): Response {
  return Response.json({ ok: false, error: { code, message } }, { status });
}

export function applyEdgeHeaders(
  resp: Response,
  requestId: string,
  pathname: string,
  allowOrigin: string | null,
  durMs: number
): Response {
  if (resp.status === 101 || (resp as { webSocket?: unknown }).webSocket) {
    return resp;
  }
  const hdrs = new Headers(resp.headers);
  hdrs.set("x-request-id", requestId);
  hdrs.set("x-content-type-options", "nosniff");
  hdrs.set("x-frame-options", "DENY");
  hdrs.set("referrer-policy", "strict-origin-when-cross-origin");
  hdrs.set("permissions-policy", "camera=(), microphone=(), geolocation=()");
  const existingTiming = hdrs.get("server-timing");
  const timing = `edge_total;dur=${durMs}`;
  hdrs.set("server-timing", existingTiming ? `${existingTiming}, ${timing}` : timing);
  if (
    pathname.startsWith("/v1/auth") ||
    pathname.startsWith("/v1/admin") ||
    pathname.startsWith("/v1/profile")
  ) {
    hdrs.set("cache-control", "no-store, max-age=0");
  }
  if (allowOrigin && !pathname.startsWith("/internal/")) {
    hdrs.set("access-control-allow-origin", allowOrigin);
    hdrs.set("access-control-allow-methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS");
    hdrs.set(
      "access-control-allow-headers",
      "authorization, content-type, idempotency-key, x-request-id, x-heav3ns-admin-key, last-event-id"
    );
    hdrs.set(
      "access-control-expose-headers",
      "x-request-id, etag, x-heav3ns-workload-lane, x-heav3ns-lane-limit, x-heav3ns-lane-circuit, x-heav3ns-work-status, x-heav3ns-work-sha256"
    );
    hdrs.set("vary", "Origin");
  }
  return new Response(resp.body, {
    status: resp.status,
    statusText: resp.statusText,
    headers: hdrs,
  });
}

export function fnv1a32(input: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash >>> 0;
}

const UNTRUSTED_INTERNAL_HEADERS = [
  "x-heav3ns-internal-secret",
  "x-heav3ns-account-id",
  "x-heav3ns-user-uid",
  "x-heav3ns-username",
  "x-heav3ns-permissions",
  "x-heav3ns-container-retry",
  "x-heav3ns-skip-if-stopped",
];

/**
 * Strips all caller-supplied internal trust headers before Edge auth injects verified headers
 * (mirrors GALXAI `CLOUDFLARE_NATIVE_ARCHITECTURE.md` Edge Trust Hardening).
 */
export function stripUntrustedInternalHeaders(headers: Headers): void {
  for (const name of UNTRUSTED_INTERNAL_HEADERS) {
    headers.delete(name);
  }
}

/**
 * Canonicalizes edge read cache keys by stripping tracking query params (`utm_*`, `fbclid`, `gclid`).
 */
export function canonicalizeEdgeCacheUrl(url: URL): string {
  const clean = new URL(url.toString());
  const toDelete: string[] = [];
  clean.searchParams.forEach((_val, key) => {
    const lower = key.toLowerCase();
    if (lower.startsWith("utm_") || lower === "fbclid" || lower === "gclid") {
      toDelete.push(key);
    }
  });
  for (const k of toDelete) {
    clean.searchParams.delete(k);
  }
  clean.searchParams.sort();
  return `${clean.pathname}${clean.search}`;
}
