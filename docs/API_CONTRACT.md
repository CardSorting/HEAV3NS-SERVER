<!-- [LAYER: UI] -->
# API & Protocol Contract (`HEAV3NS-SERVER`)

## HTTP & SSE Endpoints

| Endpoint | Method | Auth | Purpose |
|---|---|---|---|
| `/health`, `/healthz`, `/readyz` | `GET` | Public | Liveness, backend readiness, queue & presence telemetry |
| `/v1/bootstrap` | `GET` | Public | Client online capability discovery, asset CDN base URL, ADR-0009 flags |
| `/v1/login/register` | `POST` | Public | Idempotent legacy/WASM registration (`201` created / `409` exists) |
| `/v1/auth/register`, `/v1/auth/login` | `POST` | Public | Account creation & Argon2id login returning Bearer token + hydrated profile |
| `/v1/auth/logout`, `/v1/auth/revoke-all`, `/v1/auth/me` | `POST`/`GET` | Bearer | Session revocation, cross-transport tunnel eviction (`revoke-all`), & authenticated profile/guild hydration |
| `/v1/profile/state` | `GET`/`PUT` | Bearer | Full & partial cloud sync with optional `expected_revision` optimistic CAS (`409` returns authoritative snapshot) |
| `/v1/roster/characters` | `GET`/`POST` | Bearer | 16-slot Lv.65 character roster list & creation with KOG nickname validation |
| `/v1/roster/characters/:unit_uid`, `/v1/roster/select` | `DELETE`/`PUT` | Bearer | Character deletion & active unit selection |
| `/v1/cashshop/purchase`, `/v1/economy/wish` | `POST` | Bearer | Server-authoritative K-Ching & Gacha Wish settlement (`AsyncSingleFlight` coalesced + durable WAL `DurableTxOutcome`) |
| `/v1/guilds`, `/v1/guilds/:id/{join,leave}` | `GET`/`POST` | Public/Bearer | Guild board directory, founding, joining, and leaving |
| `/v1/sparring/rooms`, `/v1/sparring/rooms/:id/{join,chronicle}` | `GET`/`POST` | Public/Bearer | Live Sparring & Roleplay Room directory, 8-slot join, and RP chronicle entries |
| `/v1/presence`, `/v1/presence/heartbeat`, `/v1/chat/send` | `GET`/`POST` | Public/Bearer | Village presence discovery, position heartbeat, and live chat broadcast |
| `/v1/events/stream?topic=...` | `GET` | Public | Server-Sent Events (SSE) live stream with `Last-Event-ID` replay & 15s keepalive |
| `/v1/pvp/arena/{enqueue,queue/:uid,heartbeat/:uid}` | `POST`/`GET`/`DELETE` | Public | Exact `PvpQueueClient` matchmaking contract |
| `/api/dungeon/queue`, `/api/dungeon/queue/cancel` | `POST`/`GET` | Public | Exact `DungeonQueueClient` singular-difficulty dungeon matchmaking contract |
| `/v1/assets/*path`, `/staging/assets/*path` | `GET` | Public | Content-addressed public GLB/manifest/audio CDN with SHA-256 ETag & `304` support |
| `/v1/admin/security/telemetry`, `/v1/admin/audit`, `/v1/admin/accounts/:id/contain` | `GET`/`POST` | Admin | Fail-closed security telemetry, abuse intelligence, audit logs, and cross-transport account containment |
| `/v1/admin/settlement/{audit,outcomes}`, `/v1/admin/sessions/bridge` | `GET` | Admin | End-to-end finality audit report (`FinalityAuditReport`), durable tx outcomes, and live `SessionContextBridge` telemetry |
| `/v1/admin/infra/partitions`, `/v1/admin/persistence/{dr/verify,mirror/replay,compact}` | `GET`/`POST` | Admin | Multi-lane partition health (`fnv1a-64-utf8-v1`), `GSTR\x01` DR snapshot roundtrip verification, D1 mirror DLQ replay, and explicit WAL rotation |
| `/internal/storage/maintenance` | `POST` | Internal Secret | Cloudflare Cron hourly maintenance trigger executing bounded `RuntimeSweeper` |

## Binary WebSocket Tunnels

- **`WS /v1/tcp-tunnel/:port`**: Full KNC DES-CBC + HMAC-MD5-80 session (`0x0001` SA handshake, `0x001a`/`0x001b`, `0x001e`/`0x001f`, `0x0022`/`0x0023`, `0x0024`/`0x0025`, `0x0028`/`0x0029`/`0x002a`, `0x0231`–`0x0234`, `0x0088`–`0x008a` multi-client chat broadcast, `0x036f`/`0x0370`/`0x0379` BattleField).
- **`WS /v1/udp-tunnel/:port`**: Full `CKTDNUDP` & `KLBSUdpEcho` binary datagram relay (`0x12`→`0x13`, `0x03`→`0x04`, `0x0e`→`0x0f`, `0x10` broadcast, `0x06` send-to-peer, `0x14`→`0x15` virtual peer ping).
- **`WS /v1/world/ws/:world_slug`** & **`GET /v1/worlds/instances`**: Live MMORPG Shared-World Town Multiplayer WebSocket (`world_snapshot`, `player_join`, `player_leave`, 15–20 Hz `player_move`, `player_appearance`, `world_chat`, atomic zero-reconnect `zone_transfer`, automatic `ch-1..ch-N` 64-player overflow channeling, and `SessionContextBridge` `CloseFrame 4001` containment eviction).
