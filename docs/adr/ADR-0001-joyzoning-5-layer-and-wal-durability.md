<!-- [LAYER: UI] -->
# ADR-0001: 5-Layer Joyzoning, O(1) WAL Durability, 16-Shard LRU & 4-Heap `BroccoliJobQueue`

## Status

**Accepted** — Ported from `GALXAI` (`ADR-0006`, `ADR-0014`, `REPORT-030..032`).

## Decision

1. **5-Zone Spatial Sovereignty**: Enforced strictly via [`bin/joy-check.mjs`](../../bin/joy-check.mjs) (`PLUMBING`, `DOMAIN` 0% I/O, `INFRASTRUCTURE`, `CORE`, `UI`).
2. **O(1) Append-Only WAL & Fail-Closed Recovery** ([`src/infrastructure/ledger.rs`](../../src/infrastructure/ledger.rs)): Every ledger mutation appends a CRC32-framed JSONL record with `sync_data()`, compacting atomically into a CRC32-verified snapshot every `250` ops. Recovery cleanly truncates an incomplete trailing torn line while failing closed on middle-record CRC/JSON corruption.
3. **16-Shard Bounded Asset LRU & `IoCycleGuard`** ([`src/plumbing/sharded_lru.rs`](../../src/plumbing/sharded_lru.rs), [`src/infrastructure/storage.rs`](../../src/infrastructure/storage.rs)): Replaces unbounded map caching with 16-shard FNV-1a lock-striped dual entry/byte eviction and `IoCycleGuard`-bounded orphan reaping.
4. **4-Heap `BroccoliJobQueue`, 5-Phase `RuntimeLifecycleGate` & `RuntimeSweeper`** ([`src/infrastructure/broccoli_queue.rs`](../../src/infrastructure/broccoli_queue.rs), [`src/core/lifecycle_gate.rs`](../../src/core/lifecycle_gate.rs), [`src/core/runtime_sweeper.rs`](../../src/core/runtime_sweeper.rs)): Provides an immune control lane, 128-bit lease fencing, DLQ replay, strict flush-before-mark draining, and cooldown-protected multi-subsystem sweeping.
