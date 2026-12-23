<!-- [LAYER: UI] -->
# ADR-0008: Mobile Packaging, Dual-Store IAP Settlement & Store Compliance

- **Status**: Accepted
- **Date**: 2026-12-23
- **Parity Reference**: Apple App Store Guidelines `3.1.1` / `3.1.1(a)` / `5.1.1(v)`, Google Play Billing Library v7, `ADR-0004` (`DurableTxOutcome` & `AsyncSingleFlight`), `ADR-0006` (D1 Migrations & Edge Parity)

## Context

`HEAV3NS-CLIENT` ships to iOS (Apple App Store) and Android (Google Play Store) via a Capacitor 7 native hybrid shell (`com.heav3ns.app`, `webDir: "web/dist"`). Real-money monetization for both the Cash Shop (`K-Ching`) and Astral Wishes (`Astrals`) must obey strict platform store rules: zero third-party web checkout links inside native shells, server-authoritative receipt verification before finishing store transactions, exact-once settlement across client retries/crashes, refund/chargeback clawback via store webhooks, loot-box probability disclosure, Restore Purchases, and in-app self-service Account Deletion.

## Decision

1. **Single Real-Money Entry Currency (`K-Ching`) + Atomic 1:1 `Astrals` Conversion**:
   - Define 7 canonical cross-platform SKUs in `src/domain/iap.rs` (`com.heav3ns.pass.astral_blessing_30d`, `com.heav3ns.kc.pack_{60,300,980,1980,3280,6480}`), mirrored identically in Apple App Store Connect / `HeavensProducts.storekit` and Google Play Console.
   - Real money purchases `K-Ching` exclusively (`paid_kching` + `bonus_kching`, with First-Time `2x` Bonus tracked per SKU in `first_bonus_claimed_skus` and 30-day Astral Blessing stacking up to 180 days).
   - `POST /v1/economy/convert-kc` atomically converts `K-Ching -> Astrals` 1:1 under `DurableTxOutcome` WAL finality + `AsyncSingleFlight` coalescing, unifying Cash Shop and Astral Wish monetization.
2. **Contractual Verification Boundary (`IIapReceiptVerifier`) & Fail-Closed Production Mode**:
   - `src/domain/interfaces/mod.rs` defines `IIapReceiptVerifier`; `src/infrastructure/iap_verifier.rs` (`StoreIapVerifier`) implements StoreKit 2 JWS (`ES256`, `x5c`, `bundleId`, `appAccountToken`), App Store Server Notifications V2 (`REFUND`/`REVOKE`/`CONSUMPTION_REQUEST`), Google Play Developer API v3 (`purchases.products.get` + `:consume` within the 3-day SLA + `PENDING` `202 Accepted`), and Google Play RTDN Pub/Sub (`voidedPurchaseNotification`).
   - `ServerRuntimeConfig.allow_sandbox_iap` defaults to `false` in non-local production mode (`HEAV3NS_LOCAL` unset) so Sandbox Apple JWS and `/v1/iap/sandbox/verify` fail closed with `403 Forbidden`.
3. **Exactly-Once WAL Finality & Refund Clawback Containment**:
   - Every IAP grant commits atomically inside `HybridGameLedger::commit_profile_with_tx_outcome` keyed by `iap:{platform}:{store_tx_id}` (`D1` table `iap_transactions` in `0005_iap_transactions_and_blessing.sql`).
   - Native clients MUST ONLY call StoreKit 2 `transaction.finish()` after receiving `200 OK` with `finish_allowed: true`.
   - Refund/revoke webhooks deduct the exact granted `K-Ching` idempotently (`iap_refund:{platform}:{store_tx_id}`); if balance goes negative, the account is immediately transitioned to `AccountStatus::Frozen` and live sessions/tunnels are evicted (`CloseFrame 4001`).
4. **Store Compliance & Capacitor CORS**:
   - `DELETE /v1/auth/account` implements Apple Guideline `5.1.1(v)` & Google Play in-app account deletion with exact username confirmation and immediate cross-transport session eviction.
   - `POST /v1/iap/restore` reconciles unconsumed/restorable StoreKit 2 & Google Play transactions cleanly.
   - Both Rust Axum CORS (`src/ui/middleware.rs`) and Cloudflare Edge (`cloudflare/src/shared.ts`) explicitly allow `capacitor://localhost` and `https://localhost`, and `cloudflare/src/worker.ts` enforces 64 KiB body caps, rate limits, and `SingleFlightDO` coalescing on `/v1/iap/*` and `/v1/economy/convert-kc`.

## Consequences

- Mobile players experience instant-start Capacitor packaging (~75 MB embedded core + R2 on-demand 3D GLBs), zero double-credits or lost purchases across network drops, full Apple/Google review compliance, and deterministic cross-platform wallet parity.
