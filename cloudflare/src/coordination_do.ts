// [LAYER: INFRASTRUCTURE]
// GameCoordinationDO: Cloudflare SQLite Durable Object for linearizable CAS state,
// ABA-safe tombstones, distributed leases, change-cursor invalidation, and sliding-window rate limits.
// Mirrors GALXAI's `CmsCoordinationDO`.
import type { Env } from "./shared";

export class GameCoordinationDO {
  private static readonly MAX_RL_ROWS = 10_000;
  private static readonly VERSION_CACHE_MAX = 2048;
  private state: DurableObjectState;
  private versionCache = new Map<string, number>();

  private cacheVersion(key: string, ver: number): void {
    if (this.versionCache.has(key)) {
      this.versionCache.delete(key);
    } else if (this.versionCache.size >= GameCoordinationDO.VERSION_CACHE_MAX) {
      const oldest = this.versionCache.keys().next().value;
      if (oldest !== undefined) this.versionCache.delete(oldest);
    }
    this.versionCache.set(key, ver);
  }

  constructor(state: DurableObjectState, _env: Env) {
    this.state = state;
    this.state.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS coord_state (
        state_key TEXT PRIMARY KEY,
        version INTEGER NOT NULL,
        value_b64 TEXT NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS coord_tombstones (
        state_key TEXT PRIMARY KEY,
        version INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS coord_leases (
        lock_key TEXT PRIMARY KEY,
        owner TEXT NOT NULL,
        expires_at_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS coord_changes (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        state_key TEXT NOT NULL,
        version INTEGER NOT NULL,
        deleted INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE IF NOT EXISTS coord_rl_windows (
        rl_key TEXT PRIMARY KEY,
        window_start_ms INTEGER NOT NULL,
        window_ms INTEGER NOT NULL,
        count INTEGER NOT NULL,
        expires_at_ms INTEGER NOT NULL
      );
    `);
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const nowMs = Date.now();

    if (request.method === "GET" && url.pathname.endsWith("/state")) {
      const key = url.searchParams.get("key") ?? "";
      const row = this.state.storage.sql
        .exec<{ version: number; value_b64: string }>(
          `SELECT version, value_b64 FROM coord_state WHERE state_key = ?1`,
          key
        )
        .toArray()[0];
      if (!row) {
        const tomb = this.state.storage.sql
          .exec<{ version: number }>(
            `SELECT version FROM coord_tombstones WHERE state_key = ?1`,
            key
          )
          .toArray()[0];
        return Response.json({ exists: false, version: tomb?.version ?? 0, value_b64: null });
      }
      return Response.json({ exists: true, version: row.version, value_b64: row.value_b64 });
    }

    if (request.method === "POST" && url.pathname.endsWith("/cas")) {
      const body = (await request.json().catch(() => null)) as {
        key?: string;
        expected_version?: number;
        value_b64?: string;
      } | null;
      if (!body?.key || typeof body.expected_version !== "number" || typeof body.value_b64 !== "string") {
        return Response.json({ ok: false, error: "invalid cas payload" }, { status: 400 });
      }
      const existing = this.state.storage.sql
        .exec<{ version: number }>(
          `SELECT version FROM coord_state WHERE state_key = ?1`,
          body.key
        )
        .toArray()[0];
      const tomb = this.state.storage.sql
        .exec<{ version: number }>(
          `SELECT version FROM coord_tombstones WHERE state_key = ?1`,
          body.key
        )
        .toArray()[0];
      const currentVer = existing?.version ?? tomb?.version ?? 0;
      if (currentVer !== body.expected_version) {
        return Response.json({ committed: false, version: currentVer }, { status: 409 });
      }
      const nextVer = currentVer + 1;
      this.state.storage.sql.exec(
        `INSERT INTO coord_state (state_key, version, value_b64, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(state_key) DO UPDATE SET
           version = excluded.version,
           value_b64 = excluded.value_b64,
           updated_at_ms = excluded.updated_at_ms`,
        body.key,
        nextVer,
        body.value_b64,
        nowMs
      );
      this.state.storage.sql.exec(
        `INSERT INTO coord_changes (state_key, version, deleted) VALUES (?1, ?2, 0)`,
        body.key,
        nextVer
      );
      this.cacheVersion(body.key, nextVer);
      return Response.json({ committed: true, version: nextVer });
    }

    if (request.method === "POST" && url.pathname.endsWith("/del")) {
      const body = (await request.json().catch(() => null)) as { keys?: string[] } | null;
      const keys = Array.isArray(body?.keys) ? body.keys.filter((k) => typeof k === "string") : [];
      let deletedCount = 0;
      for (const k of keys) {
        const cur = this.state.storage.sql
          .exec<{ version: number }>(`SELECT version FROM coord_state WHERE state_key = ?1`, k)
          .toArray()[0];
        const tomb = this.state.storage.sql
          .exec<{ version: number }>(`SELECT version FROM coord_tombstones WHERE state_key = ?1`, k)
          .toArray()[0];
        const nextTombVer = Math.max(cur?.version ?? 0, tomb?.version ?? 0) + 1;
        this.state.storage.sql.exec(`DELETE FROM coord_state WHERE state_key = ?1`, k);
        this.state.storage.sql.exec(
          `INSERT INTO coord_tombstones (state_key, version) VALUES (?1, ?2)
           ON CONFLICT(state_key) DO UPDATE SET version = excluded.version`,
          k,
          nextTombVer
        );
        this.state.storage.sql.exec(
          `INSERT INTO coord_changes (state_key, version, deleted) VALUES (?1, ?2, 1)`,
          k,
          nextTombVer
        );
        this.cacheVersion(k, nextTombVer);
        deletedCount += 1;
      }
      return Response.json({ ok: true, deleted: deletedCount });
    }

    if (request.method === "GET" && url.pathname.endsWith("/changes")) {
      const since = Number(url.searchParams.get("since") ?? "0");
      const validSince = Number.isFinite(since) && since > 0 ? since : 0;
      const bounds = this.state.storage.sql
        .exec<{ min_seq: number | null; max_seq: number | null }>(
          `SELECT MIN(seq) AS min_seq, MAX(seq) AS max_seq FROM coord_changes`
        )
        .toArray()[0];
      const resyncRequired =
        validSince > 0 && bounds?.min_seq != null && validSince < bounds.min_seq - 1;
      const changes = this.state.storage.sql
        .exec<{ seq: number; state_key: string; version: number; deleted: number }>(
          `SELECT seq, state_key, version, deleted FROM coord_changes WHERE seq > ?1 ORDER BY seq ASC LIMIT 500`,
          validSince
        )
        .toArray();
      return Response.json({
        ok: true,
        resync_required: resyncRequired,
        latest_seq: bounds?.max_seq ?? 0,
        changes,
      });
    }

    if (request.method === "POST" && url.pathname.endsWith("/lease/acquire")) {
      const body = (await request.json().catch(() => null)) as {
        lock_key?: string;
        owner?: string;
        ttl_ms?: number;
      } | null;
      if (!body?.lock_key || !body.owner) {
        return Response.json({ ok: false, error: "lock_key and owner required" }, { status: 400 });
      }
      const ttlMs = Math.max(100, Math.min(300_000, body.ttl_ms ?? 10_000));
      const existing = this.state.storage.sql
        .exec<{ owner: string; expires_at_ms: number }>(
          `SELECT owner, expires_at_ms FROM coord_leases WHERE lock_key = ?1`,
          body.lock_key
        )
        .toArray()[0];
      if (existing && existing.expires_at_ms > nowMs && existing.owner !== body.owner) {
        return Response.json({ acquired: false, owner: existing.owner }, { status: 409 });
      }
      this.state.storage.sql.exec(
        `INSERT INTO coord_leases (lock_key, owner, expires_at_ms)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(lock_key) DO UPDATE SET
           owner = excluded.owner,
           expires_at_ms = excluded.expires_at_ms`,
        body.lock_key,
        body.owner,
        nowMs + ttlMs
      );
      return Response.json({ acquired: true, expires_at_ms: nowMs + ttlMs });
    }

    if (request.method === "POST" && url.pathname.endsWith("/rl/check")) {
      const body = (await request.json().catch(() => null)) as {
        key?: string;
        max_requests?: number;
        window_ms?: number;
        cost?: number;
      } | null;
      if (!body?.key || !body.max_requests || !body.window_ms) {
        return Response.json({ ok: false, error: "invalid rl payload" }, { status: 400 });
      }
      const cost = Math.max(1, body.cost ?? 1);
      const countRow = this.state.storage.sql
        .exec<{ c: number }>(`SELECT COUNT(*) AS c FROM coord_rl_windows`)
        .toArray()[0];
      if ((countRow?.c ?? 0) >= GameCoordinationDO.MAX_RL_ROWS) {
        this.state.storage.sql.exec(`DELETE FROM coord_rl_windows WHERE expires_at_ms <= ?1`, nowMs);
      }
      const row = this.state.storage.sql
        .exec<{ window_start_ms: number; count: number; expires_at_ms: number }>(
          `SELECT window_start_ms, count, expires_at_ms FROM coord_rl_windows WHERE rl_key = ?1`,
          body.key
        )
        .toArray()[0];
      if (!row || row.expires_at_ms <= nowMs) {
        const exp = nowMs + body.window_ms;
        this.state.storage.sql.exec(
          `INSERT INTO coord_rl_windows (rl_key, window_start_ms, window_ms, count, expires_at_ms)
           VALUES (?1, ?2, ?3, ?4, ?5)
           ON CONFLICT(rl_key) DO UPDATE SET
             window_start_ms = excluded.window_start_ms,
             window_ms = excluded.window_ms,
             count = excluded.count,
             expires_at_ms = excluded.expires_at_ms`,
          body.key,
          nowMs,
          body.window_ms,
          cost,
          exp
        );
        return Response.json({ allowed: true, count: cost, retry_after_secs: 0 });
      }
      if (row.count + cost > body.max_requests) {
        const retrySecs = Math.max(1, Math.ceil((row.expires_at_ms - nowMs) / 1000));
        return Response.json({ allowed: false, count: row.count, retry_after_secs: retrySecs });
      }
      const nextCount = row.count + cost;
      this.state.storage.sql.exec(
        `UPDATE coord_rl_windows SET count = ?1 WHERE rl_key = ?2`,
        nextCount,
        body.key
      );
      return Response.json({ allowed: true, count: nextCount, retry_after_secs: 0 });
    }

    return Response.json({ ok: false, error: "not_found" }, { status: 404 });
  }
}
