<!-- [LAYER: UI] -->
# AGENTS.md — Operational Governance for `HEAV3NS-SERVER`

Every source file belongs to exactly one of five Joyzoning layers enforced by [`bin/joy-check.mjs`](bin/joy-check.mjs) and [`stability.config.json`](stability.config.json):

1. **`PLUMBING` (`src/plumbing/`)**: Leaf stateless primitives (`SharedState`, `StripedLocks`, `SlidingWindowRateLimiter`, Argon2id/AES-256-GCM/SHA-256/CRC32, KNC DES-CBC + HMAC-MD5-80, `CKTDNUDP`, secret redaction). Zero upward imports.
2. **`DOMAIN` (`src/domain/`)**: Pure DDD aggregates, errors, and formal `I*` trait boundaries (`IGameLedger`, `IAssetObjectStore`, `ICredentialVault`, `ICoordinationSubstrate`, `IStreamHub`). **0% I/O**.
3. **`INFRASTRUCTURE` (`src/infrastructure/`, `cloudflare/`, `Dockerfile`, `Cargo.toml`)**: Concrete adapters implementing `src/domain/interfaces/` plus Cloudflare Worker, D1 migrations, R2 buckets, KV cache, Queues, and SQLite Durable Objects.
4. **`CORE` (`src/core/`, `src/lib.rs`)**: Application orchestration (`HeavensGameFabric`, matchmaking, KNC session processor, UDP relay, security telemetry). Binds to infrastructure exclusively through `I*` traits.
5. **`UI` (`src/ui/`, `src/api.rs`, `src/main.rs`, `bin/`, `tests/`, `docs/`)**: Axum HTTP/WebSocket/SSE gateway, CLI, acceptance tests, tooling, and documentation.

## Mandatory Verification Gate

```bash
npm run verify
```

Never run two Cargo commands concurrently against `target/`. Keep internal links repository-relative and never commit machine-specific paths.
