<!-- [LAYER: UI] -->
# Code-to-Doc Ownership Map (`HEAV3NS-SERVER`)

| Module | Layer | Primary Doc |
|---|---|---|
| `src/plumbing/*` | `PLUMBING` | [ARCHITECTURE.md](ARCHITECTURE.md) · [ADR-0001](adr/ADR-0001-joyzoning-5-layer-and-wal-durability.md) · [ADR-0006](adr/ADR-0006-adaptive-codec-d1-mirror-partition-lanes-and-edge-trust.md) |
| `src/domain/*` | `DOMAIN` | [ARCHITECTURE.md](ARCHITECTURE.md) · [ADR-0002](adr/ADR-0002-adaptive-9-lane-workload-and-fenced-work-coordination.md) · [ADR-0004](adr/ADR-0004-settlement-finality-singleflight-and-session-bridge.md) · [ADR-0006](adr/ADR-0006-adaptive-codec-d1-mirror-partition-lanes-and-edge-trust.md) |
| `src/infrastructure/*` | `INFRASTRUCTURE` | [ARCHITECTURE.md](ARCHITECTURE.md) · [ADR-0001](adr/ADR-0001-joyzoning-5-layer-and-wal-durability.md) · [ADR-0004](adr/ADR-0004-settlement-finality-singleflight-and-session-bridge.md) · [ADR-0005](adr/ADR-0005-wal-generation-safety-and-fair-settlement-admission.md) · [ADR-0006](adr/ADR-0006-adaptive-codec-d1-mirror-partition-lanes-and-edge-trust.md) |
| `src/core/*` | `CORE` | [ARCHITECTURE.md](ARCHITECTURE.md) · [ADR-0002](adr/ADR-0002-adaptive-9-lane-workload-and-fenced-work-coordination.md) · [ADR-0003](adr/ADR-0003-bounce-house-economic-containment-and-edge-parity.md) · [ADR-0004](adr/ADR-0004-settlement-finality-singleflight-and-session-bridge.md) · [ADR-0005](adr/ADR-0005-wal-generation-safety-and-fair-settlement-admission.md) · [ADR-0006](adr/ADR-0006-adaptive-codec-d1-mirror-partition-lanes-and-edge-trust.md) |
| `src/ui/*`, `src/api.rs`, `src/main.rs` | `UI` | [API_CONTRACT.md](API_CONTRACT.md) · [PB-001](playbooks/PB-001-dr-recovery-and-mirror-reconciliation.md) |
| `cloudflare/*` | `INFRASTRUCTURE` | [OPERATIONS.md](OPERATIONS.md) · [ADR-0003](adr/ADR-0003-bounce-house-economic-containment-and-edge-parity.md) · [ADR-0005](adr/ADR-0005-wal-generation-safety-and-fair-settlement-admission.md) · [ADR-0006](adr/ADR-0006-adaptive-codec-d1-mirror-partition-lanes-and-edge-trust.md) |
| `bin/*` | `UI` | [OPERATIONS.md](OPERATIONS.md) · [ADR-0003](adr/ADR-0003-bounce-house-economic-containment-and-edge-parity.md) · [ADR-0005](adr/ADR-0005-wal-generation-safety-and-fair-settlement-admission.md) · [ADR-0006](adr/ADR-0006-adaptive-codec-d1-mirror-partition-lanes-and-edge-trust.md) |
