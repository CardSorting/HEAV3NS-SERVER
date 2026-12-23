// [LAYER: INFRASTRUCTURE]
// GameStreamHubDO: Cloudflare Durable Object for live SSE & WebSocket Hibernation fanout
// with SQLite replay ring, slow-consumer backpressure drops, and coalesced alarms (mirroring GALXAI StreamHubDO).
import type { Env } from "./shared";

export class GameStreamHubDO {
  private state: DurableObjectState;
  private sseSubscribers = new Set<ReadableStreamDefaultController<Uint8Array>>();
  private sseBackpressureStrikes = new WeakMap<
    ReadableStreamDefaultController<Uint8Array>,
    number
  >();
  private encoder = new TextEncoder();
  private nextAlarmAtMs = 0;
  private publishedEvents = 0;
  private alarmWritesSaved = 0;
  private slowConsumersDropped = 0;
  private gapsSignaled = 0;

  constructor(state: DurableObjectState, _env: Env) {
    this.state = state;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event TEXT NOT NULL,
        data TEXT NOT NULL,
        created_at TEXT NOT NULL
      )
    `);
  }

  private armCoalescedAlarm(nowMs: number): void {
    if (typeof this.state.storage.setAlarm !== "function") return;
    if (this.nextAlarmAtMs > nowMs + 60_000) {
      this.alarmWritesSaved += 1;
      return;
    }
    const target = nowMs + 300_000;
    this.nextAlarmAtMs = target;
    this.state.waitUntil(this.state.storage.setAlarm(target).catch(() => {}));
  }

  private fanoutSseFrame(frame: Uint8Array): void {
    for (const ctrl of this.sseSubscribers) {
      try {
        if (ctrl.desiredSize !== null && ctrl.desiredSize <= 0) {
          const strikes = (this.sseBackpressureStrikes.get(ctrl) ?? 0) + 1;
          this.sseBackpressureStrikes.set(ctrl, strikes);
          if (strikes >= 16) {
            this.sseSubscribers.delete(ctrl);
            this.slowConsumersDropped += 1;
            try {
              ctrl.close();
            } catch {
              // ignore already closed
            }
          }
          continue;
        }
        this.sseBackpressureStrikes.set(ctrl, 0);
        ctrl.enqueue(frame);
      } catch {
        this.sseSubscribers.delete(ctrl);
      }
    }
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (request.method === "GET" && url.pathname.endsWith("/stats")) {
      return Response.json({
        sse_subscribers: this.sseSubscribers.size,
        ws_subscribers: this.state.getWebSockets().length,
        published_events: this.publishedEvents,
        alarm_writes_saved: this.alarmWritesSaved,
        slow_consumers_dropped: this.slowConsumersDropped,
        gaps_signaled: this.gapsSignaled,
      });
    }
    if (request.method === "POST" && url.pathname.endsWith("/publish-batch")) {
      const raw = await request.text();
      if (this.encoder.encode(raw).byteLength > 524_288) {
        return Response.json({ ok: false, error: "payload too large" }, { status: 413 });
      }
      const parsed = JSON.parse(raw || "{}") as {
        events?: Array<{ event?: string; data?: unknown }>;
      };
      if (!Array.isArray(parsed.events) || parsed.events.length === 0 || parsed.events.length > 64) {
        return Response.json({ ok: false, error: "events must be 1..64 items" }, { status: 400 });
      }
      const nowMs = Date.now();
      const nowIso = new Date(nowMs).toISOString();
      let sseBuf = "";
      let lastId = 0;
      for (const item of parsed.events) {
        if (!item?.event) continue;
        const dataStr = JSON.stringify(item.data ?? null);
        const inserted = this.state.storage.sql
          .exec<{ id: number }>(
            `INSERT INTO events (event, data, created_at) VALUES (?1, ?2, ?3) RETURNING id`,
            item.event,
            dataStr,
            nowIso
          )
          .one();
        lastId = inserted.id;
        this.publishedEvents += 1;
        sseBuf += `id: ${inserted.id}\nevent: ${item.event}\ndata: ${dataStr}\n\n`;
      }
      if (lastId > 2000) {
        this.state.storage.sql.exec(`DELETE FROM events WHERE id <= ?1`, lastId - 2000);
      }
      if (sseBuf.length > 0) {
        this.fanoutSseFrame(this.encoder.encode(sseBuf));
      }
      this.armCoalescedAlarm(nowMs);
      return Response.json({ ok: true, count: parsed.events.length, last_id: lastId });
    }
    if (request.method === "POST" && url.pathname.endsWith("/publish")) {
      const body = (await request.json().catch(() => null)) as {
        event?: string;
        data?: unknown;
      } | null;
      if (!body || typeof body.event !== "string") {
        return Response.json({ ok: false, error: "event required" }, { status: 400 });
      }
      const nowMs = Date.now();
      const nowIso = new Date(nowMs).toISOString();
      const dataStr = JSON.stringify(body.data ?? null);
      const inserted = this.state.storage.sql
        .exec<{ id: number }>(
          `INSERT INTO events (event, data, created_at) VALUES (?1, ?2, ?3) RETURNING id`,
          body.event,
          dataStr,
          nowIso
        )
        .one();
      if (inserted.id > 2000) {
        this.state.storage.sql.exec(`DELETE FROM events WHERE id <= ?1`, inserted.id - 2000);
      }
      this.publishedEvents += 1;
      const sseFrame = this.encoder.encode(
        `id: ${inserted.id}\nevent: ${body.event}\ndata: ${dataStr}\n\n`
      );
      this.fanoutSseFrame(sseFrame);
      const wsPayload = JSON.stringify({
        id: inserted.id,
        event: body.event,
        data: body.data ?? null,
        created_at: nowIso,
      });
      for (const ws of this.state.getWebSockets()) {
        try {
          ws.send(wsPayload);
        } catch {
          // closed peer
        }
      }
      this.armCoalescedAlarm(nowMs);
      return Response.json({ ok: true, id: inserted.id });
    }

    // Subscribe via WebSocket or SSE with Last-Event-ID replay
    const sinceId = Number(
      url.searchParams.get("last_event_id") ?? request.headers.get("last-event-id") ?? "0"
    );
    const validSince = Number.isFinite(sinceId) && sinceId > 0 ? sinceId : 0;
    const minRow = this.state.storage.sql
      .exec<{ min_id: number | null }>(`SELECT MIN(id) AS min_id FROM events`)
      .toArray()[0];
    const hasGap = validSince > 0 && minRow?.min_id != null && validSince < minRow.min_id - 1;
    if (hasGap) this.gapsSignaled += 1;
    const replay = this.state.storage.sql
      .exec<{ id: number; event: string; data: string; created_at: string }>(
        `SELECT id, event, data, created_at FROM events WHERE id > ?1 ORDER BY id ASC LIMIT 500`,
        validSince
      )
      .toArray();

    if ((request.headers.get("upgrade") ?? "").toLowerCase() === "websocket") {
      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];
      this.state.acceptWebSocket(server);
      for (const row of replay) {
        server.send(
          JSON.stringify({
            id: row.id,
            event: row.event,
            data: JSON.parse(row.data),
            created_at: row.created_at,
          })
        );
      }
      return new Response(null, { status: 101, webSocket: client } as ResponseInit & {
        webSocket: WebSocket;
      });
    }

    let attachedCtrl: ReadableStreamDefaultController<Uint8Array> | null = null;
    const stream = new ReadableStream<Uint8Array>({
      start: (ctrl) => {
        attachedCtrl = ctrl;
        this.sseSubscribers.add(ctrl);
        ctrl.enqueue(this.encoder.encode("retry: 2000\n\n"));
        if (hasGap) {
          ctrl.enqueue(
            this.encoder.encode(
              `event: stream.gap\ndata: ${JSON.stringify({ requested_after: validSince, oldest_available: minRow?.min_id })}\n\n`
            )
          );
        }
        for (const row of replay) {
          ctrl.enqueue(
            this.encoder.encode(`id: ${row.id}\nevent: ${row.event}\ndata: ${row.data}\n\n`)
          );
        }
      },
      cancel: () => {
        if (attachedCtrl) this.sseSubscribers.delete(attachedCtrl);
      },
    });
    return new Response(stream, {
      headers: {
        "content-type": "text/event-stream; charset=utf-8",
        "cache-control": "no-cache, no-transform",
        "x-accel-buffering": "no",
      },
    });
  }

  async alarm(): Promise<void> {
    this.nextAlarmAtMs = 0;
    if (this.sseSubscribers.size > 0) {
      this.fanoutSseFrame(this.encoder.encode(": keepalive\n\n"));
      this.armCoalescedAlarm(Date.now());
    } else if (this.state.getWebSockets().length === 0) {
      this.state.storage.sql.exec(`DELETE FROM events`);
    }
  }
}
