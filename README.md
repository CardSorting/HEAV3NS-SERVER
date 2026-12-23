<!-- [LAYER: UI] -->
# HEAV3NS-SERVER — Online Game Service for `HEAV3NS-CLIENT`

`HEAV3NS-SERVER` is a Joyzoned 5-layer Rust (Axum/Tokio) + Cloudflare Edge (Workers, D1, R2, KV, Queues, SQLite Durable Objects, and Containers) game service mirroring the production infrastructure patterns of `GALXAI`, purpose-built to transition `HEAV3NS-CLIENT` from an offline-only browser presentation client into a full online multiplayer game service.

## Quick Start

```bash
# 1. Run full parallel verification (Joyzoning + Security Policy + D1 Doctor + Worker DO Tests + Rust fmt/test/clippy)
npm run verify

# 2. Start local online server on http://127.0.0.1:8080 (auto-serves HEAV3NS-CLIENT/staging/assets)
npm run dev:local

# 3. Start local server + local Cloudflare Edge Worker on http://127.0.0.1:8787
npm run dev:local:worker
```

## Documentation Portal

- [Architecture & GALXAI Parity Map](docs/ARCHITECTURE.md)
- [ADRs: WAL/LRU/Queue](docs/adr/ADR-0001-joyzoning-5-layer-and-wal-durability.md) · [9-Lane Workload Isolation](docs/adr/ADR-0002-adaptive-9-lane-workload-and-fenced-work-coordination.md) · [Bounce House & Edge Hardening](docs/adr/ADR-0003-bounce-house-economic-containment-and-edge-parity.md)
- [HTTP, SSE & KNC/UDP WebSocket API Contract](docs/API_CONTRACT.md)
- [Code-to-Doc Ownership Map](docs/CODE_TO_DOC_MAP.md)
- [Operations & Cloudflare Deployment Guide](docs/OPERATIONS.md)
- [Agent Governance Guide](AGENTS.md)
- [Security Policy](SECURITY.md)
- [Changelog](CHANGELOG.md)
