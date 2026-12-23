<!-- [LAYER: UI] -->
# ADR-0007: Multi-Tenant Real-Time World Streaming, 20 Hz Delta Batching & Backpressure

- **Status**: Accepted
- **Date**: 2026-12-22
- **Parity Reference**: `GALXAI` `ADR-0008` (Visibility Redaction), `ADR-0009` (Three-Boundary Multi-Tenant Isolation), `ADR-0014` (Batched Stream Publishing), `REPORT-043` (`StreamHubDO` Replay & Slow-Consumer Eviction)

## Context

Initial shared-world town sync (`WorldInstanceHub`) broadcast every individual `move` packet immediately to all peers in a room (`N * 15 Hz` frames/sec per client), keyed rooms only by `(world_slug, channel_id)` without sovereign realm/tenant isolation, silently ignored `tokio::sync::broadcast::RecvError::Lagged(n)`, and awaited unbounded WebSocket writes directly inside the room `select!` loop. On the Cloudflare edge, `GameStreamHubDO` `/publish-batch` fanned out only to SSE and omitted hibernated WebSocket subscribers and `realm_id` tag scoping.

## Decision

1. **Three-Boundary Multi-Tenant Realm Isolation (`ADR-0009`)**:
   - Key every room by `(realm_id, world_slug, channel_id)` with a per-realm `RealmIsolationState` (`Active` | `Quarantined`) and monotonic `generation_epoch`.
   - Expose `POST /v1/admin/realms/:realm_id/quarantine` so operators can quarantine a single realm (bumping `generation_epoch`, disconnecting ONLY that realm's live sockets with `CloseFrame 4001`, and rejecting new joins until recovered) while sibling realms remain unaffected.
2. **20 Hz Coalesced Delta Batching & Spatial AOI (`ADR-0014`)**:
   - Coalesce incoming `Move` frames into a per-room `dirty_moves` map flushed at 20 Hz (`50ms`) as a single `world_delta_batch` frame (reducing 64-player movement fanout from `960 fps` to `<= 20 fps` per client).
   - Apply spatial Area-of-Interest filtering (`3,500 cm` radius) per viewer while ALWAYS preserving same-guild peers.
3. **Monotonic Sequence Replay & Explicit `stream_gap` Self-Healing (`REPORT-043`)**:
   - Stamp every room broadcast with a monotonic `room_seq: u64` and maintain a bounded `256`-entry replay ring.
   - Support `resume_from_seq` in `Hello`; replay missed events in order, or emit `stream_gap` + fresh `world_snapshot` on ring eviction or `broadcast::RecvError::Lagged(skipped)`.
4. **O(1) Private Whisper Redaction (`ADR-0008`)**:
   - `world_whisper` events NEVER enter the public room replay ring and are filtered O(1) to deliver strictly to `from_peer_id` and `to_peer_id`.
5. **Bounded Outbound Queues, 16-Strike Slow-Consumer Eviction & Inbound Throttling**:
   - Isolate each WebSocket writer behind a bounded `mpsc::channel(64)` + dedicated writer task with priority `oneshot<CloseFrame>` termination. After `16` consecutive `TrySendError::Full` backpressure strikes, evict the stalled peer cleanly with `CloseFrame 4008 ("slow_consumer_evicted")`.
   - Enforce per-socket token-bucket inbound limits (`25` moves/sec, `5` chats or whispers/3s).
6. **Cloudflare `GameStreamHubDO` Parity**:
   - Scope `events` by `realm_id`, tag hibernated WebSockets with `realm:<realm_id>`, fan out `/publish-batch` to BOTH SSE and hibernated WebSockets, track `keepalives_sent` & `batches_published`, and handle hibernated `ping`/`pong` via `webSocketMessage`.

## Consequences

- Cross-realm isolation, whisper privacy, replay continuity, slow-consumer safety, and 20 Hz batch compression are enforced deterministically across Rust Origin, Cloudflare Edge, and the Browser Client, with live metrics exposed in `GET /v1/worlds/instances` and `GET /v1/admin/infra/telemetry`.
