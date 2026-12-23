<!-- [LAYER: UI] -->
# ADR-0005: `REPORT-030` WAL Generation Safety, `ADR-0012` Fair Settlement Admission & Edge Chaos Verification

- **Status**: Accepted
- **Date**: 2026-12-22
- **Related**: `ADR-0001`–`ADR-0004`, GALXAI `REPORT-030`, `ADR-0012`, `PHASE6_CHAOS_MATRIX.md`

## Context

Pass 3 delivered durable settlement finality, `AsyncSingleFlight` coalescing, and `SessionContextBridge`. A Pass 4 forensic audit against GALXAI's `REPORT-030`, `ADR-0012`, and `PHASE6_CHAOS_MATRIX.md` uncovered five deeper infrastructure ceilings:
1. **Stale WAL File-Handle & In-Place Truncation Hazard (`REPORT-030`)**: Opening/truncating `heav3ns_wal.jsonl` in-place risked silent writes to an unlinked/replaced inode or mid-compaction record loss.
2. **Noisy-Neighbor Bulkhead Starvation & Lockstep Retries (`ADR-0012`)**: Hard immediate `503` rejection without a quiet-account fair reserve, round-robin wait queue, or desynchronized `Retry-After` allowed noisy accounts to starve quiet players and caused synchronized client retry waves.
3. **Cloudflare `SingleFlightDO` Key Collision & Invocation Bug**: Passing `(url, init)` instead of `new Request(...)` bypassed local DO test parity, keying by `identity:digest` allowed concurrent tampered payloads with the same `Idempotency-Key` to take separate leader locks, and `/release` omitted `payload_digest`.
4. **D1 Schema Parity Gap**: Cloudflare D1 lacked `durable_tx_outcomes`, `economic_containment_policy`, and `wal_generation_checkpoints` tables.
5. **Outbox-to-Queue Execution & Deterministic Chaos Verification**: Outbox events published to `StreamHub` without durable `BroccoliJobQueue` idempotent execution, and the repo lacked a fixed-seed (`0x51a7c0de`) staged edge chaos harness.

## Decision

1. **Persistent `ActiveWalHandle` + `FileIdentity` + Two-Phase Compaction Rotation (`src/infrastructure/ledger.rs`)**:
   - Maintain a persistent open WAL descriptor paired with OS `FileIdentity` (`dev`, `ino`) and `WalGenerationManifest` (`heav3ns_wal_gen.json` with `status: active | switching`, `previous_wal_file`).
   - Verify manifest generation + OS inode identity BEFORE mutating in-memory `LedgerState` on every write; fail closed on mismatch with zero memory divergence.
   - Rotate compactions cleanly (`heav3ns_wal.jsonl` -> `heav3ns_wal_g2.jsonl`) via atomic snapshot -> next-gen WAL sync -> `Switching` manifest -> old WAL removal -> `Active` manifest, with deterministic startup cleanup of any lingering `previous_wal_file`.
2. **`ADR-0012` Fair Settlement Admission (`src/core/economic_containment.rs`, `src/ui/http_helpers.rs`)**:
   - Reserve `25%` of `global_max` for quiet accounts (`< 2` active slots) when `global_in_flight >= global_max - reserve`.
   - Add bounded per-account round-robin async wait queue (`max_global = 64`, `max_per_account = 4`, `max_wait_ms <= 1500`) with zero-leak RAII `WaiterGuard` + `EconomicPermit` drop guards.
   - Emit semantic `classification` (`abuse` / `capacity` / `containment`) and deterministic saturation-aware desynchronized `Retry-After` (`2..=10s`, `>= 3` buckets at 100% saturation).
3. **Hardened `SingleFlightDO`, D1 Migration `0003` & Deterministic Chaos Harness (`cloudflare/`, `bin/bounce-house-chaos.mjs`)**:
   - Key `SingleFlightDO` by `flight:${identity}`, fail closed with `409 payload_digest_mismatch` on concurrent payload tampering, pass `new Request(...)` consistently, and release deterministically in `finally`.
   - Add `cloudflare/migrations/0003_settlement_finality_and_containment.sql`.
   - Add `bin/bounce-house-chaos.mjs` (seed `0x51a7c0de`) exercising the real transpiled Edge Worker + DOs under staged `1K -> 5K` load.
4. **Outbox -> `BroccoliJobQueue` Durable Pipeline (`src/core/fabric.rs`)**:
   - Enqueue outbox events idempotently (`outbox:{event_id}`) into `BroccoliJobQueue` during reconciliation ticks and drain ready jobs via `drain_job_queue_batch`.

## Verification

- `tests/zenith_pass4_wal_fairness_suite.rs` (3 adversarial drills)
- `node bin/bounce-house-chaos.mjs` (fixed-seed `0x51a7c0de` staged edge chaos)
- `npm run verify`, `tsc -p cloudflare/tsconfig.json --noEmit`, `node bin/d1-sql-parity.mjs`
