<!-- [LAYER: UI] -->
# ADR-0004: Durable Settlement Finality, `AsyncSingleFlight` Coalescing & Cross-Transport `SessionContextBridge`

- **Status**: Accepted
- **Date**: 2026-12-22
- **Related**: `ADR-0001`, `ADR-0003`, GALXAI `ADR-0011`, `ADR-0014`, `ADR-0015`, `PORTABLE_IMPLEMENTATION_GUIDE.md`

## Context

Following Pass 2 (GALXAI architectural parity), a forensic audit identified five remaining production ceilings:
1. **Post-restart double-charge**: `EndpointWorkCoordinator` receipts were volatile in memory, and `EconomicContainmentPolicy` reset on restart.
2. **In-flight duplicate/triple work**: Concurrent identical `Idempotency-Key` requests hitting `EndpointWorkCoordinator` while `state == Running` raced past `claim_or_replay` and executed simultaneously.
3. **Cross-transport session/context leak**: Account containment and `revoke-all` invalidated HTTP Bearer tokens, while open KNC TCP WebSockets, UDP relay tunnels, Village presence entries, and PvP/Dungeon matchmaking tickets stayed alive.
4. **Optimistic multi-tab overwrite**: Profile state sync lacked `expected_revision` CAS conflict detection and automatic client self-healing.
5. **Edge CSRF & isolate coalescing**: Cloudflare Worker edge needed `SingleFlightDO` leader/follower coalescing around idempotent settlements and strict `Sec-Fetch-Site` + `Origin`/`Referer` Cookie/CSRF guards.

## Decision

1. **Atomic Single-WAL Settlement & Durable Policy (`src/domain/settlement.rs`, `src/infrastructure/ledger.rs`)**:
   - Extend `IGameLedger` with `commit_profile_with_tx_outcome`, `find_tx_outcome`, `list_tx_outcomes`, `save_profile_cas`, `wal_generation`, `load_economic_policy`, and `save_economic_policy`.
   - Persist `WalOp::CommitProfileWithTxOutcome` atomically so profile balance/inventory mutations and `DurableTxOutcome` (`payload_sha256`, `receipt_hash`, `wal_seq`) commit in one WAL frame.
   - Persist `WalOp::SaveEconomicPolicy` and hydrate `EconomicContainmentController` on boot.
   - Write an atomic `heav3ns_wal_gen.json` generation manifest on checkpoint compaction.
2. **True `AsyncSingleFlight` Coalescing (`src/core/workload_isolation.rs`, `src/core/settlement.rs`)**:
   - Add `watch::channel`-based leader/follower coalescing with a panic-safe `LeaderCleanupGuard` inside `EndpointWorkCoordinator::run_single_flight`.
   - Route `POST /v1/cashshop/purchase` and `POST /v1/economy/wish` through `SettlementFinalityEngine`, verifying durable replays before execution, rejecting mismatched `payload_sha256` with `409 Conflict`, and exposing `GET /v1/admin/settlement/audit` (`FinalityAuditReport`).
3. **Cross-Transport `SessionContextBridge` (`src/core/session_bridge.rs`, `src/ui/routes_tunnels.rs`)**:
   - Track live KNC TCP and UDP WebSocket cancel channels per `account_id` and `unit_uid`, superseding duplicate unit tunnels and enforcing per-account tunnel caps.
   - On account containment or `POST /v1/auth/revoke-all`, immediately close live KNC/UDP sockets (`CloseFrame 4001`), evict Village presence, and cancel PvP/Dungeon matchmaking tickets.
4. **Edge SingleFlight & Cookie/CSRF (`cloudflare/src/worker.ts`)**:
   - Enforce `verifyEdgeCookieCsrf` (`Sec-Fetch-Site: cross-site` + `Origin`/`Referer` match) and `SingleFlightDO` coalescing with `finally` release on settlement POSTs.
5. **Client Epoch-Fenced SWR (`HEAV3NS-CLIENT/web/src/net/onlineServiceClient.ts`)**:
   - Fence async auth/profile state writes with monotonic `authEpoch`, coalesce concurrent `registerOrLogin`/`syncProfileState`, attach deterministic `Idempotency-Key` headers, and self-heal `409 Conflict` revision drift.

## Verification

- `tests/settlement_and_session_bridge_suite.rs`: 16-way concurrent Cash Shop & 8-way Gacha Wish storm, crash/restart replay + payload tamper `409`, durable kill-switch survival, live KNC TCP `CloseFrame(4001)` containment termination, optimistic `409` revision conflict, abuse campaign detection, and `FinalityAuditReport`.
- `cloudflare/tests/worker-edge-parity.test.mjs`: Edge `SingleFlightDO` settlement coalescing & CSRF rejection.
- `HEAV3NS-CLIENT/web/tests/online-service-client.test.mjs`: Epoch fencing, single-flight dedup, `409` self-healing, and idempotent wishes.
