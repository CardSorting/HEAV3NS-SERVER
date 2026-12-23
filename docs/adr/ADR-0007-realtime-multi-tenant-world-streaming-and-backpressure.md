<!-- [LAYER: UI] -->
# ADR-0007: Multi-Tenant Real-Time World Streaming, 20 Hz Delta Batching & Backpressure

- **Status**: Accepted
- **Date**: 2026-12-22
- **Parity Reference**: `GALXAI` `ADR-0008` (Visibility Redaction), `ADR-0009` (Three-Boundary Multi-Tenant Isolation), `ADR-0014` (Batched Stream Publishing), `REPORT-043` (`StreamHubDO` Replay & Slow-Consumer Eviction)

## Context

Initial shared-world town sync (`WorldInstanceHub`) broadcast every individual `move` packet immediately to all peers in a room (`N * 15 Hz` frames/sec per client), keyed rooms only by `(world_slug, channel_id)` without sovereign realm/tenant isolation, silently ignored `tokio::sync::broadcast::RecvError::Lagged(n)`, and awaited unbounded WebSocket writes directly inside the room `select!` loop. On the Cloudflare edge, `GameStreamHubDO` `/publish-batch` fanned out only to SSE and omitted hibernated WebSocket subscribers and `realm_id` tag scoping.

## Decision

1. **Per-Room Lock Isolation & Three-Boundary Multi-Tenant Quotas (`ADR-0009`)**:
   - Every `(realm_id, world_slug, channel_id)` room owns an independent `Arc<SharedState<WorldChannelRoom>>` so hot-path movement, 20 Hz delta flushes, chat/whisper fanout, and AOI filtering NEVER acquire a global write lock or starve sibling realms.
   - Enforce per-realm `RealmResourceQuota` (`max_players`, `max_rooms`, `PUT /v1/admin/realms/:realm_id/quota`), global realm caps, monotonic `generation_epoch` fencing, per-realm `POST /v1/admin/realms/:realm_id/quarantine`, and a bounded `512`-entry `SyncAttributionEvent` fault audit ring (`GET /v1/admin/realms/telemetry`).
2. **20 Hz Coalesced Delta Batching, Velocity Clamping & Spatial AOI Hysteresis (`ADR-0014`)**:
   - Coalesce incoming `Move` frames into a per-room `dirty_moves` map flushed at 20 Hz (`50ms`) as a single `world_delta_batch` frame, clamp velocity magnitudes (`<= 2500 cm/s`), and filter per viewer via AOI hysteresis (`enter <= 3500cm`, `exit > 4000cm`) while ALWAYS preserving same-guild peers.
3. **Zero-Rewind Monotonic Resume, `sync_request` & `stream_gap` Self-Healing (`REPORT-043`)**:
   - Stamp every room broadcast with monotonic `room_seq: u64` and a bounded `256`-entry replay ring; track per-socket `last_sent_seq` to prevent duplicate delivery.
   - `resume_from_seq` delivers an authoritative `world_snapshot` at `room_seq` plus ONLY missed append-only `world_chat` frames (never rewinding positions behind the snapshot), or emits `stream_gap` + `world_snapshot` on ring eviction / `RecvError::Lagged(n)`; clients can also issue rate-limited in-band `sync_request` frames.
4. **O(1) Private Whisper Redaction (`ADR-0008`) & Duplicate-Account Supersede**:
   - `world_whisper` NEVER enters the public room replay ring, enforces strict same-realm delivery (logging `CrossRealmWhisperDenied` on violation), and filters O(1) to sender & target.
   - Reconnecting with the same authenticated `account_id` immediately evicts any stale ghost peer via `PeerSuperseded` (`CloseFrame 4001`).
5. **Protocol Frame Caps, Liveness Watchdogs & 16-Strike Backpressure Eviction**:
   - Reject inbound frames `> 8,192` bytes (`CloseFrame 1009`), close un-handshaken sockets after `10s` (`CloseFrame 4002`), send `20s` server pings and evict silent half-open zombies at `45s` (`CloseFrame 4009`), and evict stalled outbound writers at `16` backpressure strikes (`CloseFrame 4008`).
   - Enforce per-socket token-bucket inbound limits (`25` moves/s, `5` chats or whispers/3s, `2` `sync_request`/5s).
6. **Cloudflare `GameStreamHubDO` & Edge WS Storm Shield**:
   - Enforce `256` WS / `256` SSE subscriber caps (`503`), `256 KiB` `/publish` & `512 KiB` `/publish-batch` caps (`413`), `request.signal` abort cleanup, amortized `id % 250 === 0` ring trimming, batched 64-row SSE replay, `realm_id` O(1) tag scoping, dual SSE + WS `/publish-batch` fanout, per-realm `POST /quarantine` eviction, and Edge WS upgrade rate limiting (`30/min/IP`) on `/v1/world/ws/*`.

## Consequences

- Cross-realm isolation, whisper privacy, replay continuity, slow-consumer safety, and 20 Hz batch compression are enforced deterministically across Rust Origin, Cloudflare Edge, and the Browser Client, with live metrics exposed in `GET /v1/worlds/instances` and `GET /v1/admin/infra/telemetry`.
