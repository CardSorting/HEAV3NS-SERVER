<!-- [LAYER: UI] -->
# ADR-0002: Adaptive 9-Lane Workload Isolation & Fenced Endpoint Work Coordination

## Status

**Accepted** — Ported from `GALXAI` (`ADR-0015`).

## Decision

1. **9 Game-Specialized Adaptive Lanes** ([`src/domain/workload.rs`](../../src/domain/workload.rs), [`src/core/workload_isolation.rs`](../../src/core/workload_isolation.rs)): `Auth`, `ProfileRead`, `ProfileWrite`, `EconomyCashShop`, `SocialGuildSparring`, `Matchmaking`, `AssetCdn`, `Streaming`, and `ControlPlane` — backed by lock-free CAS permits, Netflix Gradient2 RTT inflation backoff (`>= 1.8x` baseline), AIMD recovery, and Hystrix `Closed -> Open -> HalfOpen` circuit breakers.
2. **`Streaming` RTT Exemption**: Long-lived SSE, KNC TCP, and `CKTDNUDP` WebSocket sessions skip RTT latency sampling so sustained gameplay connections never poison Gradient2 governors.
3. **Fenced `EndpointWorkCoordinator` & `UncertainCompletion`**: Monotonic `(generation, fencing_token)` prevents stale overwrites; `ExternalMutating` timeouts transition to `UncertainCompletion` (`HTTP 504`, `uncertain_reconcile_required`) blocking blind retries until reconciled via `POST /v1/admin/infra/workload/reconcile`; every coordination transition appends to a bounded 512-event SHA-256 hash-chained audit ring.
