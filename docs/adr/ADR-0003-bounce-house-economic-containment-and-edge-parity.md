<!-- [LAYER: UI] -->
# ADR-0003: Bounce House Economic Containment & Cloudflare Edge Hardening Parity

## Status

**Accepted** — Ported from `GALXAI` (`ADR-0011`, `PB-008`, `A-EDGE-03`, `W-01..W-04`).

## Decision

1. **Economic Containment & Explicit Scope Honesty** ([`src/core/economic_containment.rs`](../../src/core/economic_containment.rs)): Process-local RAII concurrency permits (`permits_acquired == permits_released`), optimistic `expected_revision` CAS policy updates, and emergency kill-switches (`cashshop_enabled`, `gacha_wish_enabled`, `matchmaking_enabled`, `registration_enabled`). `Auth` login and `/v1/admin/*` always bypass containment kill-switches so operators are never locked out.
2. **Cloudflare Edge Hardening** ([`cloudflare/src/worker.ts`](../../cloudflare/src/worker.ts), [`cloudflare/src/stream_hub_do.ts`](../../cloudflare/src/stream_hub_do.ts), [`cloudflare/src/coordination_do.ts`](../../cloudflare/src/coordination_do.ts)): `64 KiB` mutation body caps (`413` before container wakeup), epoch-fenced L1 + 15s negative bearer token caches, 256-shard `GameCoordinationDO` rate limiting with per-shard circuit breaker + KV fallback, ABA-safe monotonic `/del` tombstones + `/changes` cursor, `GameStreamHubDO` `/publish-batch` + `stream.gap` reconnect advisories, and `A-EDGE-03` container eviction retry safety (`GET`/`HEAD` and idempotent `POST /v1/cashshop/purchase` only).
3. **Static + Dynamic D1 SQL Parity Gate** ([`bin/d1-sql-parity.mjs`](../../bin/d1-sql-parity.mjs)): Compiles every D1 query literal in `cloudflare/src/*.ts` against the live migrated D1 schema in `node:sqlite` on every verification run.
