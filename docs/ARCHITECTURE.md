<!-- [LAYER: UI] -->
# Architecture & GALXAI Infrastructure Parity Map

`HEAV3NS-SERVER` mirrors `GALXAI`'s hardened Rust + Cloudflare Edge topology, specialized for the real-time and social requirements of `HEAV3NS-CLIENT`.

## Layer Map

| Zone | Paths | Responsibility |
|---|---|---|
| `PLUMBING` | `src/plumbing/` | `SharedState<T>`, `StripedLocks<N>`, `SlidingWindowRateLimiter`, Argon2id/AES-256-GCM/SHA-256/CRC32, KNC DES-CBC + HMAC-MD5-80, `CKTDNUDP` codec, secret redaction |
| `DOMAIN` | `src/domain/` | 0% I/O aggregates (`AccountRecord`, `CharacterUnit`, `PlayerProfileBundle`, `GuildRecord`, `SparringRoomRecord`, matchmaking tickets) & formal `I*` traits |
| `INFRASTRUCTURE` | `src/infrastructure/`, `cloudflare/`, `Dockerfile` | `HybridGameLedger` (CRC32 atomic disk / D1), `HybridAssetStore` (strict private/public R2), `AesGcmCredentialVault`, `HybridCoordinationSubstrate`, `HybridStreamHub`, Cloudflare Worker + 4 SQLite DOs |
| `CORE` | `src/core/`, `src/lib.rs` | `HeavensGameFabric`, `KncSessionState`, `UdpRelayCoordinator`, `MatchmakingCoordinator`, `SecurityTelemetryHub` |
| `UI` | `src/ui/`, `src/api.rs`, `src/main.rs`, `bin/`, `tests/` | Axum HTTP/WS/SSE gateway, security/CORS middleware, CLI, acceptance tests, verification/deploy scripts |

## Cloudflare Edge Topology

- **Worker (`cloudflare/src/worker.ts`)**: Request-ID, Security Headers, CORS allowlist, L1 + KV + D1 edge token auth, 256-shard `GameCoordinationDO` rate limiting, `PUBLIC_ASSETS` R2 CDN delivery with SHA-256 ETags, Queue batch consumer, and 1-minute Cron outbox/GC reconciler.
- **Durable Objects**: `GameStreamHubDO` (SSE + WebSocket Hibernation + SQLite replay ring), `GameCoordinationDO` (linearizable CAS + leases + tombstones + sliding-window RL), `SingleFlightDO` (leader/follower dedup), and `Heav3nsContainer` (cold-boot coalesced Rust container proxy with `LOCAL_CONTAINER_URL` dev fallback).
