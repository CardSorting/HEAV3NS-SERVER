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

export class Heav3nsContainer {
  private state: DurableObjectState;
  private env: Env;
  private bootPromise: Promise<void> | null = null;
  private tcpPort: ContainerTcpPort | null = null;
  private ready = false;

  constructor(state: DurableObjectState, env: Env) {
    this.state = state;
    this.env = env;
  }

  private async ensureBooted(): Promise<ContainerTcpPort> {
    if (this.ready && this.tcpPort) return this.tcpPort;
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
          if (this.env.HEAV3NS_INTERNAL_SECRET) {
            envVars.HEAV3NS_INTERNAL_SECRET = this.env.HEAV3NS_INTERNAL_SECRET;
          }
          if (this.env.HEAV3NS_MASTER_SECRET) {
            envVars.HEAV3NS_MASTER_SECRET = this.env.HEAV3NS_MASTER_SECRET;
          }
          if (this.env.HEAV3NS_ADMIN_KEY) {
            envVars.HEAV3NS_ADMIN_KEY = this.env.HEAV3NS_ADMIN_KEY;
          }
          container.start({ enableInternet: true, env: envVars });
        }
        const port = container.getTcpPort(8080);
        for (let attempt = 0; attempt < 40; attempt += 1) {
          try {
            const probe = await port.fetch("http://container/healthz");
            if (probe.ok) {
              this.tcpPort = port;
              this.ready = true;
              return;
            }
          } catch {
            // wait for Rust server startup
          }
          await new Promise((r) => setTimeout(r, Math.min(200, 25 * (attempt + 1))));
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

    const port = await this.ensureBooted();
    return port.fetch(request);
  }
}
