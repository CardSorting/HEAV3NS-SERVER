<!-- [LAYER: UI] -->
# ADR-0006: Adaptive Compression (`GSTR\x01`), Zero-Loss D1 Mirror, Partitioned Realm Lanes & Edge Trust Hardening

- **Status**: Accepted
- **Date**: 2026-12-22
- **Related**: `ADR-0001`–`ADR-0005`, GALXAI `ADR-0004`, `ADR-0014`, `GALX-D1-MIRROR-RELIABILITY.md`, `REPORT-045`, `CLOUDFLARE_NATIVE_ARCHITECTURE.md`

## Context

To reach complete architectural parity with `GALXAI-NEW-main`, Pass 5 closed the final six infrastructure gaps:
1. Adaptive compression, decompression bomb protection, and O(1)-RAM `GSTR\x01` streaming (`ADR-0014`).
2. Zero-silent-loss Cloudflare D1 Mirror pipeline with transient/permanent classification, bounded dead-letter ring, and ordered replay (`GALX-D1-MIRROR-RELIABILITY.md`).
3. `ADR-0004` immutable conditional (`put_if_absent`) match event segments and SHA-256 verified `MatchResultManifest` persistence in `HybridAssetStore`.
4. `REPORT-045` deterministic `fnv1a-64-utf8-v1` multi-lane realm/account partitioning with `lane_0` control-plane isolation and fault containment.
5. Cloudflare Edge security & caching parity: unconditional stripping of caller-supplied `x-heav3ns-*` internal trust headers, canonical URL L1 read cache (`utm_*`/`fbclid`/`gclid` stripping) with `409 CONFLICT-INVALIDATED` eviction, Cron `/internal/storage/maintenance` (`x-heav3ns-skip-if-stopped: 1`) + expired session/outbox pruning, and D1 Wave 3 partial indexes (`0004`).
6. Fail-closed `bin/deploy-preflight.mjs` and operational DR/mirror recovery playbook `PB-001`.

## Decision

Implement all six subsystems cleanly across the 5 Joyzoning layers (`PLUMBING` → `DOMAIN` → `INFRASTRUCTURE` → `CORE` → `UI` + `cloudflare/` + `bin/`) with zero circular dependencies and full adversarial test proofs.

## Verification

- `tests/zenith_pass5_full_parity_suite.rs`: D1 mirror fault injection & FIFO replay, `ADR-0004` immutable event segments & manifest SHA-256 checks, `GSTR\x01` DR snapshot roundtrip, `PartitionedRealmRouter` lane fault isolation, and fail-closed `/internal/storage/maintenance`.
- `cloudflare/tests/worker-edge-parity.test.mjs`: Untrusted `x-heav3ns-*` header strip, canonical L1 directory cache, and Cron maintenance trigger.
- `npm run preflight && npm run verify && npm run chaos:bounce-house`.
