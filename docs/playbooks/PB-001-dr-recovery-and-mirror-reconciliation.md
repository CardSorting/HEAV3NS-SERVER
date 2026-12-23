<!-- [LAYER: UI] -->
# PB-001: Disaster Recovery, WAL Compaction & D1 Mirror Reconciliation Playbook

- **Scope**: `HybridGameLedger`, `D1MirrorDispatcher`, `BroccoliJobQueue`, `SessionContextBridge`
- **Related ADRs**: `ADR-0001`, `ADR-0004`, `ADR-0005`, `ADR-0006`

## 1. Routine Health & DR Verification

1. Inspect unified infrastructure telemetry:
   ```bash
   curl -sS -H "x-heav3ns-admin-key: $HEAV3NS_ADMIN_KEY" \
     "$HEAV3NS_BASE/v1/admin/infra/telemetry" | jq .
   ```
2. Run a live `GSTR\x01` Disaster Recovery snapshot roundtrip & SHA-256 verification:
   ```bash
   curl -sS -H "x-heav3ns-admin-key: $HEAV3NS_ADMIN_KEY" \
     "$HEAV3NS_BASE/v1/admin/persistence/dr/verify" | jq .
   ```
   Confirm `dr.verified == true` and note `wal_generation`, `wal_seq`, and `sha256_hex`.

## 2. Reconciling D1 Mirror Lag (`d1_mirror_lag > 0`)

When transient Cloudflare D1 5xx or network faults occur, `D1MirrorDispatcher` captures unmirrored batches inside its bounded `4,096`-entry dead-letter ring without dropping writes.
1. Check `ledger.d1_mirror.unresolved_mirror_count` and `d1_mirror_lag`.
2. Once D1 recovers, drain unresolved batches in strict FIFO sequence order:
   ```bash
   curl -sS -X POST -H "x-heav3ns-admin-key: $HEAV3NS_ADMIN_KEY" \
     "$HEAV3NS_BASE/v1/admin/persistence/mirror/replay" | jq .
   ```
3. Confirm `d1_mirror.d1_mirror_lag == 0` and `unresolved_mirror_count == 0`.

## 3. Two-Phase WAL Rotation & Emergency Maintenance

1. Trigger explicit `REPORT-030` two-phase compaction (`heav3ns_wal_g{N}.jsonl` → `heav3ns_wal_g{N+1}.jsonl`):
   ```bash
   curl -sS -X POST -H "x-heav3ns-admin-key: $HEAV3NS_ADMIN_KEY" \
     "$HEAV3NS_BASE/v1/admin/persistence/compact" | jq .
   ```
2. Before planned upgrades, transition lifecycle mode to `draining` (flushes WAL + `BroccoliJobQueue` before marking):
   ```bash
   curl -sS -X POST -H "x-heav3ns-admin-key: $HEAV3NS_ADMIN_KEY" \
     -H "content-type: application/json" \
     -d '{"mode":"draining","reason":"planned_release"}' \
     "$HEAV3NS_BASE/v1/admin/infra/lifecycle" | jq .
   ```
3. Run pre-deploy verification: `npm run preflight && npm run verify && npm run chaos:bounce-house`.
