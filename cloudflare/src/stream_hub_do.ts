// [LAYER: INFRASTRUCTURE]
// GameStreamHubDO: Cloudflare Durable Object for multi-tenant live SSE & WebSocket Hibernation
// fanout with SQLite replay ring, O(1) realm_id tag filtering, 256-subscriber caps,
// per-realm /quarantine eviction, 16-strike slow-consumer backpressure drops, abort cleanup,
// amortized ring pruning, /publish-batch dual SSE+WS delivery, and coalesced alarms
// (full parity + extensions over GALXAI StreamHubDO).
import type { Env } from "./shared";

const MAX_SSE_SUBSCRIBERS = 256;
const MAX_WS_SUBSCRIBERS = 256;
const MAX_PUBLISH_BYTES = 262_144;
const MAX_BATCH_BYTES = 524_288;

function normalizeRealmTag(raw: string | null | undefined): string {
  const cleaned = String(raw ?? "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9_-]/g, "")
    .slice(0, 48);
  return cleaned || "*";
}

export class GameStreamHubDO {
  private state: DurableObjectState;
  private sseSubscribers = new Set<ReadableStreamDefaultController<Uint8Array>>();
  private sseSubscriberRealm = new WeakMap<
    ReadableStreamDefaultController<Uint8Array>,
    string
  >();
  private sseBackpressureStrikes = new WeakMap<
    ReadableStreamDefaultController<Uint8Array>,
    number
  >();
  private encoder = new TextEncoder();
  private nextAlarmAtMs = 0;
  private publishedEvents = 0;
  private batchesPublished = 0;
  private alarmWritesSaved = 0;
  private keepalivesSent = 0;
  private slowConsumersDropped = 0;
  private gapsSignaled = 0;
  private realmsQuarantined = 0;

  constructor(state: DurableObjectState, _env: Env) {
    this.state = state;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        realm_id TEXT NOT NULL DEFAULT '*',
        event TEXT NOT NULL,
        data TEXT NOT NULL,
        created_at TEXT NOT NULL
      )
    `);
    try {
      this.state.storage.sql.exec(
        `ALTER TABLE events ADD COLUMN realm_id TEXT NOT NULL DEFAULT '*'`
      );
    } catch {
      // column already exists on fresh tables
    }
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

  private fanoutSseFrame(frame: Uint8Array, realmId = "*"): void {
    for (const ctrl of this.sseSubscribers) {
      const subRealm = this.sseSubscriberRealm.get(ctrl) ?? "*";
      // O(1) ADR-0009 multi-tenant realm isolation filter
      if (realmId !== "*" && subRealm !== "*" && subRealm !== realmId) {
        continue;
      }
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

  private fanoutWsPayload(payload: string, realmId = "*"): void {
    const targets = new Set<WebSocket>();
    if (realmId === "*") {
      for (const ws of this.state.getWebSockets()) targets.add(ws);
    } else {
      for (const ws of this.state.getWebSockets(`realm:${realmId}`)) targets.add(ws);
      for (const ws of this.state.getWebSockets("realm:*")) targets.add(ws);
    }
    for (const ws of targets) {
      try {
        ws.send(payload);
      } catch {
        try {
          ws.close(1011, "send_failed");
        } catch {
          // socket already closed
        }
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
        batches_published: this.batchesPublished,
        alarm_writes_saved: this.alarmWritesSaved,
        keepalives_sent: this.keepalivesSent,
        slow_consumers_dropped: this.slowConsumersDropped,
        gaps_signaled: this.gapsSignaled,
        realms_quarantined: this.realmsQuarantined,
        alarm_armed: this.nextAlarmAtMs > Date.now(),
        next_alarm_at_ms: this.nextAlarmAtMs,
      });
    }

    // Per-realm edge quarantine eviction (`ADR-0009`): terminates ONLY targeted realm's WS + SSE streams
    if (request.method === "POST" && url.pathname.endsWith("/quarantine")) {
      const body = (await request.json().catch(() => null)) as {
        realm_id?: string;
        reason?: string;
      } | null;
      const targetRealm = normalizeRealmTag(body?.realm_id);
      if (targetRealm === "*") {
        return Response.json({ ok: false, error: "explicit realm_id required" }, { status: 400 });
      }
      const reason = String(body?.reason ?? "realm_quarantined").slice(0, 120);
      let evictedWs = 0;
      for (const ws of this.state.getWebSockets(`realm:${targetRealm}`)) {
        evictedWs += 1;
        try {
          ws.close(4001, `realm_quarantined:${reason}`);
        } catch {
          // already closed
        }
      }
      let evictedSse = 0;
      const notice = this.encoder.encode(
        `event: realm.quarantined\ndata: ${JSON.stringify({ realm_id: targetRealm, reason })}\n\n`
      );
      for (const ctrl of Array.from(this.sseSubscribers)) {
        if (this.sseSubscriberRealm.get(ctrl) === targetRealm) {
          evictedSse += 1;
          this.sseSubscribers.delete(ctrl);
          try {
            ctrl.enqueue(notice);
            ctrl.close();
          } catch {
            // already closed
          }
        }
      }
      this.realmsQuarantined += 1;
      return Response.json({
        ok: true,
        realm_id: targetRealm,
        evicted_ws: evictedWs,
        evicted_sse: evictedSse,
      });
    }

    if (request.method === "POST" && url.pathname.endsWith("/publish-batch")) {
      const contentLen = Number(request.headers.get("content-length") ?? "0");
      if (Number.isFinite(contentLen) && contentLen > MAX_BATCH_BYTES) {
        return Response.json({ ok: false, error: "payload too large" }, { status: 413 });
      }
      const raw = await request.text();
      if (this.encoder.encode(raw).byteLength > MAX_BATCH_BYTES) {
        return Response.json({ ok: false, error: "payload too large" }, { status: 413 });
      }
      let parsed: {
        realm_id?: string;
        events?: Array<{ event?: string; data?: unknown; realm_id?: string }>;
      };
      try {
        parsed = JSON.parse(raw || "{}");
      } catch {
        return Response.json({ ok: false, error: "invalid json" }, { status: 400 });
      }
      if (!Array.isArray(parsed.events) || parsed.events.length === 0 || parsed.events.length > 64) {
        return Response.json({ ok: false, error: "events must be 1..64 items" }, { status: 400 });
      }
      const defaultRealm = normalizeRealmTag(parsed.realm_id);
      const nowMs = Date.now();
      const nowIso = new Date(nowMs).toISOString();
      const sseByRealm = new Map<string, string>();
      const wsBatchByRealm = new Map<
        string,
        Array<{ id: number; realm_id: string; event: string; data: unknown; created_at: string }>
      >();
      let lastId = 0;
      let count = 0;

      for (const item of parsed.events) {
        if (!item?.event) continue;
        const itemRealm = normalizeRealmTag(item.realm_id ?? defaultRealm);
        const dataStr = JSON.stringify(item.data ?? null);
        const inserted = this.state.storage.sql
          .exec<{ id: number }>(
            `INSERT INTO events (realm_id, event, data, created_at) VALUES (?1, ?2, ?3, ?4) RETURNING id`,
            itemRealm,
            item.event,
            dataStr,
            nowIso
          )
          .one();
        lastId = inserted.id;
        count += 1;
        this.publishedEvents += 1;
        sseByRealm.set(
          itemRealm,
          (sseByRealm.get(itemRealm) ?? "") +
            `id: ${inserted.id}\nevent: ${item.event}\ndata: ${dataStr}\n\n`
        );
        const list = wsBatchByRealm.get(itemRealm) ?? [];
        list.push({
          id: inserted.id,
          realm_id: itemRealm,
          event: item.event,
          data: item.data ?? null,
          created_at: nowIso,
        });
        wsBatchByRealm.set(itemRealm, list);
      }

      if (lastId > 2000) {
        this.state.storage.sql.exec(`DELETE FROM events WHERE id <= ?1`, lastId - 2000);
      }
      for (const [realmId, buf] of sseByRealm.entries()) {
        if (buf.length > 0) {
          this.fanoutSseFrame(this.encoder.encode(buf), realmId);
        }
      }
      for (const [realmId, items] of wsBatchByRealm.entries()) {
        if (items.length === 1) {
          this.fanoutWsPayload(JSON.stringify(items[0]), realmId);
        } else if (items.length > 1) {
          this.fanoutWsPayload(
            JSON.stringify({
              type: "stream_batch",
              realm_id: realmId,
              last_id: items[items.length - 1].id,
              events: items,
            }),
            realmId
          );
        }
      }
      this.batchesPublished += 1;
      this.armCoalescedAlarm(nowMs);
      return Response.json({ ok: true, count, last_id: lastId });
    }

    if (request.method === "POST" && url.pathname.endsWith("/publish")) {
      const contentLen = Number(request.headers.get("content-length") ?? "0");
      if (Number.isFinite(contentLen) && contentLen > MAX_PUBLISH_BYTES) {
        return Response.json({ ok: false, error: "payload too large" }, { status: 413 });
      }
      const raw = await request.text();
      if (this.encoder.encode(raw).byteLength > MAX_PUBLISH_BYTES) {
        return Response.json({ ok: false, error: "payload too large" }, { status: 413 });
      }
      let body: { event?: string; data?: unknown; realm_id?: string } | null = null;
      try {
        body = JSON.parse(raw) as { event?: string; data?: unknown; realm_id?: string };
      } catch {
        return Response.json({ ok: false, error: "invalid json" }, { status: 400 });
      }
      if (!body || typeof body.event !== "string") {
        return Response.json({ ok: false, error: "event required" }, { status: 400 });
      }
      const realmId = normalizeRealmTag(body.realm_id);
      const nowMs = Date.now();
      const nowIso = new Date(nowMs).toISOString();
      const dataStr = JSON.stringify(body.data ?? null);
      const inserted = this.state.storage.sql
        .exec<{ id: number }>(
          `INSERT INTO events (realm_id, event, data, created_at) VALUES (?1, ?2, ?3, ?4) RETURNING id`,
          realmId,
          body.event,
          dataStr,
          nowIso
        )
        .one();
      // Amortized SQLite ring trim every 250 writes (exact GALXAI StreamHubDO pattern)
      if (inserted.id > 2000 && inserted.id % 250 === 0) {
        this.state.storage.sql.exec(`DELETE FROM events WHERE id <= ?1`, inserted.id - 2000);
      }
      this.publishedEvents += 1;
      const sseFrame = this.encoder.encode(
        `id: ${inserted.id}\nevent: ${body.event}\ndata: ${dataStr}\n\n`
      );
      this.fanoutSseFrame(sseFrame, realmId);
      const wsPayload = JSON.stringify({
        id: inserted.id,
        realm_id: realmId,
        event: body.event,
        data: body.data ?? null,
        created_at: nowIso,
      });
      this.fanoutWsPayload(wsPayload, realmId);
      this.armCoalescedAlarm(nowMs);
      return Response.json({ ok: true, id: inserted.id, realm_id: realmId });
    }

    // Subscribe via WebSocket or SSE with Last-Event-ID replay, subscriber caps & O(1) realm_id scoping
    const subRealm = normalizeRealmTag(url.searchParams.get("realm_id"));
    const sinceId = Number(
      url.searchParams.get("last_event_id") ?? request.headers.get("last-event-id") ?? "0"
    );
    const validSince = Number.isFinite(sinceId) && sinceId > 0 ? sinceId : 0;
    const minRow =
      subRealm === "*"
        ? this.state.storage.sql
            .exec<{ min_id: number | null }>(`SELECT MIN(id) AS min_id FROM events`)
            .toArray()[0]
        : this.state.storage.sql
            .exec<{ min_id: number | null }>(
              `SELECT MIN(id) AS min_id FROM events WHERE realm_id = ?1 OR realm_id = '*'`,
              subRealm
            )
            .toArray()[0];
    const hasGap = validSince > 0 && minRow?.min_id != null && validSince < minRow.min_id - 1;
    if (hasGap) this.gapsSignaled += 1;

    // Only replay historical events when the client explicitly supplies a positive Last-Event-ID
    // cursor from an active session drop; fresh logins/relogs (`validSince === 0`) receive live events only.
    const replay =
      validSince === 0
        ? []
        : subRealm === "*"
          ? this.state.storage.sql
              .exec<{ id: number; realm_id: string; event: string; data: string; created_at: string }>(
                `SELECT id, realm_id, event, data, created_at FROM events WHERE id > ?1 ORDER BY id ASC LIMIT 500`,
                validSince
              )
              .toArray()
          : this.state.storage.sql
              .exec<{ id: number; realm_id: string; event: string; data: string; created_at: string }>(
                `SELECT id, realm_id, event, data, created_at FROM events
                 WHERE id > ?1 AND (realm_id = ?2 OR realm_id = '*')
                 ORDER BY id ASC LIMIT 500`,
                validSince,
                subRealm
              )
              .toArray();

    if ((request.headers.get("upgrade") ?? "").toLowerCase() === "websocket") {
      if (this.state.getWebSockets().length >= MAX_WS_SUBSCRIBERS) {
        return new Response("too many active stream subscribers", { status: 503 });
      }
      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];
      this.state.acceptWebSocket(server, [`realm:${subRealm}`]);
      if (hasGap) {
        server.send(
          JSON.stringify({
            type: "stream_gap",
            requested_after: validSince,
            oldest_available: minRow?.min_id ?? null,
            realm_id: subRealm,
          })
        );
      }
      for (const row of replay) {
        server.send(
          JSON.stringify({
            id: row.id,
            realm_id: row.realm_id,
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

    if (this.sseSubscribers.size >= MAX_SSE_SUBSCRIBERS) {
      return new Response("too many active stream subscribers", { status: 503 });
    }

    let attachedCtrl: ReadableStreamDefaultController<Uint8Array> | null = null;
    const stream = new ReadableStream<Uint8Array>({
      start: (ctrl) => {
        attachedCtrl = ctrl;
        this.sseSubscribers.add(ctrl);
        this.sseSubscriberRealm.set(ctrl, subRealm);
        ctrl.enqueue(this.encoder.encode("retry: 2000\n\n"));
        if (hasGap) {
          ctrl.enqueue(
            this.encoder.encode(
              `event: stream.gap\ndata: ${JSON.stringify({
                requested_after: validSince,
                oldest_available: minRow?.min_id,
                realm_id: subRealm,
              })}\n\n`
            )
          );
        }
        // Batched 64-row SSE replay enqueueing (exact GALXAI StreamHubDO parity)
        let buf = "";
        let buffered = 0;
        for (const row of replay) {
          buf += `id: ${row.id}\nevent: ${row.event}\ndata: ${row.data}\n\n`;
          buffered += 1;
          if (buffered >= 64) {
            ctrl.enqueue(this.encoder.encode(buf));
            buf = "";
            buffered = 0;
          }
        }
        if (buf.length > 0) {
          ctrl.enqueue(this.encoder.encode(buf));
        }
      },
      cancel: () => {
        if (attachedCtrl) {
          this.sseSubscribers.delete(attachedCtrl);
          attachedCtrl = null;
        }
      },
    });
    // Immediate cleanup when the HTTP client aborts the SSE request (prevents controller leak)
    if (attachedCtrl && request.signal) {
      request.signal.addEventListener("abort", () => {
        if (attachedCtrl) {
          this.sseSubscribers.delete(attachedCtrl);
          try {
            attachedCtrl.close();
          } catch {
            // already closed
          }
          attachedCtrl = null;
        }
      });
    }
    return new Response(stream, {
      headers: {
        "content-type": "text/event-stream; charset=utf-8",
        "cache-control": "no-cache, no-transform",
        "x-accel-buffering": "no",
      },
    });
  }

  /** WebSocket Hibernation handler (`ping` -> `pong` keepalive without waking full container). */
  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    if (typeof message !== "string") return;
    try {
      const parsed = JSON.parse(message) as { type?: string; ts?: number };
      if (parsed.type === "ping") {
        ws.send(
          JSON.stringify({
            type: "pong",
            ts: parsed.ts ?? 0,
            server_ms: Date.now(),
          })
        );
      }
    } catch {
      // ignore non-JSON frames
    }
  }

  async webSocketClose(ws: WebSocket, code = 1000, reason = ""): Promise<void> {
    try {
      ws.close(code, reason);
    } catch {
      // ignore
    }
  }

  async alarm(): Promise<void> {
    this.nextAlarmAtMs = 0;
    if (this.sseSubscribers.size > 0 || this.state.getWebSockets().length > 0) {
      if (this.sseSubscribers.size > 0) {
        this.fanoutSseFrame(this.encoder.encode(": keepalive\n\n"), "*");
        this.keepalivesSent += 1;
      }
      this.armCoalescedAlarm(Date.now());
    } else {
      this.state.storage.sql.exec(`DELETE FROM events`);
    }
  }
}
