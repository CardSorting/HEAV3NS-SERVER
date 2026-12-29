// [LAYER: INFRASTRUCTURE]
// SingleFlightDO & Heav3nsContainer Durable Objects (mirroring GALXAI durable_objects.ts).
import type { Env } from "./shared";

export { GameStreamHubDO } from "./stream_hub_do";
export { GameCoordinationDO } from "./coordination_do";

export class SingleFlightDO {
  private state: DurableObjectState;
  private active = new Map<
    string,
    { run_id: string; payload_digest: string; expires_at: number }
  >();

  constructor(state: DurableObjectState, _env: Env) {
    this.state = state;
  }

  async fetch(input: Request | string, init?: RequestInit): Promise<Response> {
    const request = typeof input === "string" ? new Request(input, init) : input;
    const url = new URL(request.url);
    const parsed = (await request.json().catch(() => null)) as {
      identity?: string;
      payload_digest?: string;
      run_id?: string;
    } | null;
    const identity = parsed?.identity ?? "";
    if (!identity) {
      return Response.json({ ok: false, error: "identity required" }, { status: 400 });
    }
    const key = `flight:${identity}`;
    const payloadDigest = parsed?.payload_digest ?? "";
    const now = Date.now();

    if (url.pathname.endsWith("/release")) {
      const existing =
        this.active.get(key) ??
        (await this.state.storage.get<{
          run_id: string;
          payload_digest: string;
          expires_at: number;
        }>(key));
      if (existing && (!parsed?.run_id || existing.run_id === parsed.run_id)) {
        this.active.delete(key);
        await this.state.storage.delete(key);
        return Response.json({ released: true });
      }
      return Response.json({ released: false });
    }

    const existing =
      this.active.get(key) ??
      (await this.state.storage.get<{
        run_id: string;
        payload_digest: string;
        expires_at: number;
      }>(key));
    if (existing && existing.expires_at > now) {
      this.active.set(key, existing);
      if (existing.payload_digest && payloadDigest && existing.payload_digest !== payloadDigest) {
        return Response.json(
          {
            role: "conflict",
            error: "payload_digest_mismatch",
            run_id: existing.run_id,
          },
          { status: 409 }
        );
      }
      return Response.json({ role: "follower", run_id: existing.run_id });
    }
    const runId = `flt_${crypto.randomUUID().replace(/-/g, "")}`;
    const record = { run_id: runId, payload_digest: payloadDigest, expires_at: now + 60_000 };
    this.active.set(key, record);
    await this.state.storage.put(key, record);
    if (typeof this.state.storage.setAlarm === "function") {
      await this.state.storage.setAlarm(now + 65_000);
    }
    return Response.json({ role: "leader", run_id: runId });
  }

  async alarm(): Promise<void> {
    const now = Date.now();
    for (const [k, v] of this.active.entries()) {
      if (v.expires_at <= now) {
        this.active.delete(k);
        await this.state.storage.delete(k);
      }
    }
  }
}

const CONTAINER_INACTIVITY_TIMEOUT_MS = 10 * 60 * 1000;

interface CloudflareWebSocket extends WebSocket {
  accept?: () => void;
}

function normalizeWsCloseCode(code: number): number {
  if (
    !Number.isInteger(code) ||
    code < 1000 ||
    code >= 5000 ||
    code === 1004 ||
    code === 1005 ||
    code === 1006 ||
    code === 1015
  ) {
    return 1000;
  }
  return code;
}

/**
 * Bridges a Container WebSocket upgrade through the Durable Object via `WebSocketPair`.
 * Per Cloudflare Containers runtime rules, a pass-through WebSocket does NOT keep the
 * container alive past its inactivity timeout; accepting both ends inside the DO keeps
 * active multiplayer town rooms (`WorldInstanceHub`) alive for as long as players are connected.
 */
export function bridgeContainerWebSocket(response: Response): Response {
  const upstream = (response as Response & { webSocket?: CloudflareWebSocket }).webSocket;
  if (!upstream) return response;
  const pair = new WebSocketPair();
  const client = pair[0] as CloudflareWebSocket;
  const server = pair[1] as CloudflareWebSocket;

  upstream.binaryType = "arraybuffer";
  server.binaryType = "arraybuffer";
  upstream.accept?.();
  server.accept?.();

  let closed = false;
  const safeClose = (sock: CloudflareWebSocket, code: number, reason: string) => {
    try {
      sock.close(normalizeWsCloseCode(code), reason);
    } catch {
      // already closed
    }
  };

  const relay = (from: CloudflareWebSocket, to: CloudflareWebSocket) => {
    from.addEventListener("message", (event: MessageEvent) => {
      if (closed) return;
      try {
        to.send(event.data as string | ArrayBuffer);
      } catch {
        closed = true;
        safeClose(from, 1011, "peer_closed");
        safeClose(to, 1011, "peer_closed");
      }
    });
    from.addEventListener("close", (event: CloseEvent) => {
      if (closed) return;
      closed = true;
      safeClose(to, event.code, event.reason ?? "");
    });
    from.addEventListener("error", () => {
      if (closed) return;
      closed = true;
      safeClose(to, 1011, "upstream_error");
      safeClose(from, 1011, "upstream_error");
    });
  };

  relay(server, upstream);
  relay(upstream, server);

  const headers = new Headers();
  const protocol = response.headers.get("sec-websocket-protocol");
  if (protocol) {
    headers.set("sec-websocket-protocol", protocol);
  }
  return new Response(null, {
    status: 101,
    webSocket: client,
    headers,
  } as ResponseInit & { webSocket: WebSocket });
}

export class Heav3nsContainer {
  private state: DurableObjectState;
  private env: Env;
  private bootPromise: Promise<void> | null = null;
  private tcpPort: ContainerTcpPort | null = null;
  private ready = false;

  constructor(state: DurableObjectState, env: Env) {
    this.state = state;
    this.env = env;
    const container = state.container;
    if (container?.running && typeof container.setInactivityTimeout === "function") {
      const arm = () => container.setInactivityTimeout!(CONTAINER_INACTIVITY_TIMEOUT_MS).catch(() => {});
      if (typeof state.blockConcurrencyWhile === "function") {
        void state.blockConcurrencyWhile(arm);
      } else {
        void arm();
      }
    }
  }

  private buildForwardedRequest(request: Request, bufferedBody?: ArrayBuffer): Request {
    const incoming = new URL(request.url);
    const fwdHeaders = new Headers(request.headers);
    fwdHeaders.delete("x-heav3ns-skip-if-stopped");
    if (!this.env.LOCAL_CONTAINER_URL || !fwdHeaders.has("x-forwarded-host")) {
      fwdHeaders.set("x-forwarded-host", incoming.host);
    }
    if (!this.env.LOCAL_CONTAINER_URL || !fwdHeaders.has("x-forwarded-proto")) {
      fwdHeaders.set("x-forwarded-proto", incoming.protocol.replace(/:$/, "") || "https");
    }
    // Canonical Cloudflare Containers TCP port forwarding URL (`http://container/...` with external Host stripped)
    const targetUrl = new URL(incoming.pathname + incoming.search, "http://container");
    fwdHeaders.delete("host");
    const isWs = (request.headers.get("upgrade") ?? "").toLowerCase() === "websocket";
    if (isWs) {
      return new Request(targetUrl.toString(), {
        method: request.method,
        headers: fwdHeaders,
      });
    }
    const hasBody = request.method !== "GET" && request.method !== "HEAD";
    const bodyPayload = hasBody ? (bufferedBody !== undefined ? bufferedBody : request.body) : undefined;
    const init: RequestInit & { duplex?: "half" } = {
      method: request.method,
      headers: fwdHeaders,
      body: bodyPayload,
      redirect: "manual",
    };
    if (hasBody && bufferedBody === undefined && request.body) {
      init.duplex = "half";
    }
    return new Request(targetUrl.toString(), init);
  }

  private async ensureBooted(): Promise<ContainerTcpPort> {
    if (this.ready && this.tcpPort && this.state.container?.running) return this.tcpPort;
    this.ready = false;
    this.tcpPort = null;
    if (!this.bootPromise) {
      this.bootPromise = (async () => {
        const container = this.state.container;
        if (!container) {
          throw new Error("Container binding unavailable");
        }
        if (!container.running) {
          const envVars: Record<string, string> = {
            HEAV3NS_BIND: "0.0.0.0:8080",
            HEAV3NS_CLOUDFLARE: "1",
          };
          for (const key of [
            "HEAV3NS_INTERNAL_SECRET",
            "HEAV3NS_MASTER_SECRET",
            "HEAV3NS_ADMIN_KEY",
            "HEAV3NS_PUBLIC_BASE_URL",
            "HEAV3NS_PUBLIC_ASSET_BASE_URL",
            "HEAV3NS_CORS_ORIGINS",
            "HEAV3NS_CF_STREAM_HUB_URL",
            "HEAV3NS_CF_COORDINATION_URL",
            "HEAV3NS_TRUST_FORWARDED_HOST",
            "HEAV3NS_APPLE_BUNDLE_ID",
            "HEAV3NS_GOOGLE_PACKAGE_NAME",
            "HEAV3NS_GOOGLE_PLAY_ACCESS_TOKEN",
            "HEAV3NS_IAP_ALLOW_SANDBOX",
            "CLOUDFLARE_ACCOUNT_ID",
            "CLOUDFLARE_D1_DATABASE_ID",
          ] as const) {
            const val = this.env[key];
            if (val) envVars[key] = val;
          }
          for (let startAttempt = 0; startAttempt < 3; startAttempt += 1) {
            try {
              await container.start({ enableInternet: true, env: envVars });
              break;
            } catch (err) {
              const msg = err instanceof Error ? err.message : String(err);
              if (/already running/i.test(msg)) break;
              if (startAttempt < 2 && /stopping|shutting down|busy|starting/i.test(msg)) {
                await new Promise((r) => setTimeout(r, 400 * (startAttempt + 1)));
                continue;
              }
              throw err;
            }
          }
        }
        if (typeof container.setInactivityTimeout === "function") {
          await container.setInactivityTimeout(CONTAINER_INACTIVITY_TIMEOUT_MS).catch(() => {});
        }
        const port = container.getTcpPort(8080);
        for (let attempt = 0; attempt < 50; attempt += 1) {
          try {
            const probeInit =
              typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function"
                ? { signal: AbortSignal.timeout(1500) }
                : undefined;
            const probe = await port.fetch("http://container/healthz", probeInit);
            if (probe.ok) {
              this.tcpPort = port;
              this.ready = true;
              return;
            }
          } catch {
            // wait for Rust server startup
          }
          await new Promise((r) => setTimeout(r, Math.min(250, 30 * (attempt + 1))));
        }
        throw new Error("Container failed healthz readiness within timeout");
      })().finally(() => {
        this.bootPromise = null;
      });
    }
    await this.bootPromise;
    return this.tcpPort!;
  }

  async fetch(request: Request): Promise<Response> {
    if (request.headers.get("x-heav3ns-skip-if-stopped") === "1") {
      if (!this.env.LOCAL_CONTAINER_URL && !this.state.container?.running) {
        return new Response(null, { status: 204 });
      }
    }

    if (this.env.LOCAL_CONTAINER_URL) {
      const incoming = new URL(request.url);
      const target = new URL(incoming.pathname + incoming.search, this.env.LOCAL_CONTAINER_URL);
      return fetch(new Request(target.toString(), request));
    }

    const pathname = new URL(request.url).pathname;
    const isSafeAuthOrCas =
      (request.method === "POST" &&
        (pathname === "/v1/auth/login" ||
          pathname === "/v1/auth/logout" ||
          Boolean(request.headers.get("idempotency-key")?.trim()))) ||
      (request.method === "PUT" && pathname === "/v1/profile/sync");
    const isSafeRetry =
      request.method === "GET" ||
      request.method === "HEAD" ||
      (request.headers.get("upgrade") ?? "").toLowerCase() === "websocket" ||
      isSafeAuthOrCas;
    const bufferedBody = isSafeAuthOrCas ? await request.arrayBuffer() : undefined;
    const wasReady = this.ready;
    try {
      const port = await this.ensureBooted();
      const resp = await port.fetch(this.buildForwardedRequest(request, bufferedBody));
      if ((resp as Response & { webSocket?: WebSocket }).webSocket) {
        return bridgeContainerWebSocket(resp);
      }
      return resp;
    } catch (err) {
      this.ready = false;
      this.tcpPort = null;
      if (wasReady && isSafeRetry) {
        const freshPort = await this.ensureBooted();
        const retryResp = await freshPort.fetch(this.buildForwardedRequest(request, bufferedBody));
        if ((retryResp as Response & { webSocket?: WebSocket }).webSocket) {
          return bridgeContainerWebSocket(retryResp);
        }
        return retryResp;
      }
      throw err;
    }
  }
}
