// [LAYER: CORE]
//! Server-Authoritative Settlement, Durable Finality, and Knowledge Reconciliation Engine.
//! Eliminates post-restart double-charges, in-flight duplicate/triple mutation races, and
//! payload-tampering idempotency replays by composing:
//! 1. Durable WAL `DurableTxOutcome` pre-flight check + `payload_sha256` verification
//! 2. `AsyncSingleFlight` leader/follower coalescing (`EndpointWorkCoordinator::run_single_flight`)
//! 3. Single-record atomic `IGameLedger::commit_profile_with_tx_outcome` persistence
//! 4. End-to-end `FinalityAuditReport` verification across WAL, receipts, audit chain, and session bridge.

use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::core::fabric::HeavensGameFabric;
use crate::core::workload_isolation::{
    EndpointWorkCoordinator, SingleFlightOutcome, WorkClaimOutcome,
};
use crate::domain::economics::GameCostCenterKind;
use crate::domain::error::ServerError;
use crate::domain::iap::{
    compute_blessing_extension, compute_iap_grant, find_iap_sku, normalize_promo_code, IapPlatform,
    IapPurchaseState, VerifiedStoreReceipt, MAX_KC_CONVERT_PER_TX,
};
use crate::domain::settlement::{
    CashShopDeliveryMode, CashShopPurchaseLine, CashShopPurchaseOrder, DurableTxOutcome,
    FinalityAuditReport, SettlementStatus,
};
use crate::domain::types::{AccountStatus, Principal};
use crate::domain::workload::WorkloadLane;
use crate::plumbing::crypto::sha256_hex;

#[derive(Debug, Clone)]
pub struct SettlementResolution {
    pub status_code: u16,
    pub body: Value,
    pub work_status: &'static str,
    pub receipt_hash: String,
    pub deduplicated: bool,
}

pub struct SettlementFinalityEngine {
    cross_restart_replays_total: AtomicU64,
    payload_mismatch_blocks_total: AtomicU64,
    settled_transactions_total: AtomicU64,
}

impl Default for SettlementFinalityEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl SettlementFinalityEngine {
    pub fn new() -> Self {
        Self {
            cross_restart_replays_total: AtomicU64::new(0),
            payload_mismatch_blocks_total: AtomicU64::new(0),
            settled_transactions_total: AtomicU64::new(0),
        }
    }

    pub fn cross_restart_replays_total(&self) -> u64 {
        self.cross_restart_replays_total.load(Ordering::Relaxed)
    }

    pub fn payload_mismatch_blocks_total(&self) -> u64 {
        self.payload_mismatch_blocks_total.load(Ordering::Relaxed)
    }

    pub fn settled_transactions_total(&self) -> u64 {
        self.settled_transactions_total.load(Ordering::Relaxed)
    }

    fn resolve_tx_id(scope: &str, account_id: &str, idempotency_key: Option<&str>) -> String {
        match idempotency_key.map(str::trim).filter(|s| !s.is_empty()) {
            Some(idem) => EndpointWorkCoordinator::build_work_key(
                WorkloadLane::EconomyCashShop,
                scope,
                account_id,
                idem,
            ),
            None => format!("tx_{}_{}", scope, Uuid::new_v4().simple()),
        }
    }

    fn check_durable_replay(
        &self,
        fabric: &HeavensGameFabric,
        tx_id: &str,
        payload_sha256: &str,
    ) -> Result<Option<SettlementResolution>, ServerError> {
        let Some(existing) = fabric.ledger().find_tx_outcome(tx_id) else {
            return Ok(None);
        };
        if existing.payload_sha256 != payload_sha256 {
            self.payload_mismatch_blocks_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(ServerError::Conflict(format!(
                "Idempotency-Key reused with mismatched payload for tx '{tx_id}'"
            )));
        }
        self.cross_restart_replays_total
            .fetch_add(1, Ordering::Relaxed);
        let mut body = existing.response_body;
        if let Some(obj) = body.as_object_mut() {
            obj.insert("deduplicated".to_string(), json!(true));
            obj.insert("tx_id".to_string(), json!(existing.tx_id));
            obj.insert("receipt_hash".to_string(), json!(existing.receipt_hash));
        }
        Ok(Some(SettlementResolution {
            status_code: existing.status_code,
            body,
            work_status: "replayed_verified",
            receipt_hash: existing.receipt_hash,
            deduplicated: true,
        }))
    }

    fn error_to_outcome(err: &ServerError) -> SingleFlightOutcome {
        let (code_num, code_str, msg) = match err {
            ServerError::Validation(m) => (400, "validation_error", m.clone()),
            ServerError::Unauthorized(m) => (401, "unauthorized", m.clone()),
            ServerError::Forbidden(m) => (403, "forbidden", m.clone()),
            ServerError::NotFound(m) => (404, "not_found", m.clone()),
            ServerError::Conflict(m) => (409, "conflict", m.clone()),
            ServerError::RateLimited { message, .. } => (429, "rate_limited", message.clone()),
            ServerError::Unavailable(m) => (503, "service_unavailable", m.clone()),
            ServerError::Storage(m) | ServerError::Internal(m) => {
                (500, "internal_error", m.clone())
            }
        };
        SingleFlightOutcome::Error {
            status_code: code_num,
            code: code_str.to_string(),
            message: msg,
        }
    }

    fn outcome_to_resolution(
        outcome: SingleFlightOutcome,
        coalesced_follower: bool,
    ) -> Result<SettlementResolution, ServerError> {
        match outcome {
            SingleFlightOutcome::Success {
                status_code,
                mut body,
                receipt_hash,
            } => {
                if coalesced_follower {
                    if let Some(obj) = body.as_object_mut() {
                        obj.insert("deduplicated".to_string(), json!(true));
                        obj.insert("coalesced".to_string(), json!(true));
                    }
                }
                Ok(SettlementResolution {
                    status_code,
                    body,
                    work_status: if coalesced_follower {
                        "coalesced_singleflight"
                    } else {
                        "committed_verified"
                    },
                    receipt_hash,
                    deduplicated: coalesced_follower,
                })
            }
            SingleFlightOutcome::Error {
                status_code,
                message,
                ..
            } => Err(match status_code {
                400 => ServerError::Validation(message),
                401 => ServerError::Unauthorized(message),
                403 => ServerError::Forbidden(message),
                404 => ServerError::NotFound(message),
                409 => ServerError::Conflict(message),
                503 => ServerError::Unavailable(message),
                _ => ServerError::Internal(message),
            }),
            SingleFlightOutcome::LeaderAborted => Err(ServerError::Unavailable(
                "in-flight settlement leader aborted; safe to retry with same Idempotency-Key"
                    .to_string(),
            )),
        }
    }

    /// Server-authoritative single-item Cash Shop settlement (backwards-compatible wrapper
    /// delegating directly to `settle_cashshop_purchase_order`).
    pub async fn settle_cashshop_purchase(
        &self,
        fabric: &HeavensGameFabric,
        principal: &Principal,
        item_id: &str,
        price_kc: i64,
        quantity: u32,
        idempotency_key: Option<&str>,
    ) -> Result<SettlementResolution, ServerError> {
        let order = CashShopPurchaseOrder {
            items: vec![CashShopPurchaseLine {
                item_id: item_id.to_string(),
                product_no: None,
                product_id: None,
                name: None,
                category_label: None,
                archetype: None,
                hero_id: None,
                price_kc,
                quantity,
            }],
            delivery_mode: CashShopDeliveryMode::Locker,
            gift_recipient: None,
        };
        self.settle_cashshop_purchase_order(fabric, principal, order, idempotency_key)
            .await
    }

    /// Server-authoritative atomic single- or multi-item Cash Shop settlement (`POST /v1/cashshop/purchase`).
    /// Supports complete multi-slot Fitting Room Looks, Costume Packages, Accessories, Companions,
    /// Shopping Carts, Vault orders, and Gifts in ONE atomic WAL transaction with durable finality,
    /// checked arithmetic, proportional `paid_kching`/`bonus_kching` accounting, and `AsyncSingleFlight`.
    pub async fn settle_cashshop_purchase_order(
        &self,
        fabric: &HeavensGameFabric,
        principal: &Principal,
        order: CashShopPurchaseOrder,
        idempotency_key: Option<&str>,
    ) -> Result<SettlementResolution, ServerError> {
        const MAX_ORDER_LINES: usize = 32;
        const MAX_UNIT_PRICE_KC: i64 = 10_000_000;
        const MAX_TOTAL_ORDER_KC: i64 = 50_000_000;
        const MAX_LOCKER_HISTORY: usize = 300;

        if order.items.is_empty() || order.items.len() > MAX_ORDER_LINES {
            return Err(ServerError::Validation(format!(
                "Cash Shop order must contain between 1 and {MAX_ORDER_LINES} items."
            )));
        }

        let clean_recipient = order
            .gift_recipient
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(48).collect::<String>());
        if order.delivery_mode == CashShopDeliveryMode::Gift && clean_recipient.is_none() {
            return Err(ServerError::Validation(
                "Gift purchases require a non-empty gift_recipient.".to_string(),
            ));
        }

        struct NormalizedLine {
            item_id: String,
            product_no: Option<u64>,
            product_id: Option<u64>,
            name: String,
            category_label: String,
            archetype: String,
            hero_id: String,
            price_kc: i64,
            quantity: u32,
            line_total_kc: i64,
        }

        let mut normalized = Vec::with_capacity(order.items.len());
        let mut total_order_cost: i64 = 0;
        let mut canonical_hash_input = format!(
            "cashshop_purchase|{}|{}|{}",
            principal.account_id,
            order.delivery_mode.as_str(),
            clean_recipient.as_deref().unwrap_or("")
        );

        for raw in order.items {
            let trimmed_item = raw.item_id.trim();
            if trimmed_item.is_empty() || trimmed_item.len() > 128 {
                return Err(ServerError::Validation(
                    "item_id must be 1..=128 characters.".to_string(),
                ));
            }
            if !(1..=MAX_UNIT_PRICE_KC).contains(&raw.price_kc) {
                return Err(ServerError::Validation(
                    "price_kc must be between 1 and 10,000,000.".to_string(),
                ));
            }
            if raw.quantity == 0 || raw.quantity > 50 {
                return Err(ServerError::Validation(
                    "quantity must be between 1 and 50.".to_string(),
                ));
            }
            let line_total = raw
                .price_kc
                .checked_mul(i64::from(raw.quantity))
                .ok_or_else(|| ServerError::Validation("Order line price overflow.".to_string()))?;
            total_order_cost = total_order_cost.checked_add(line_total).ok_or_else(|| {
                ServerError::Validation("Order total price overflow.".to_string())
            })?;
            if total_order_cost > MAX_TOTAL_ORDER_KC {
                return Err(ServerError::Validation(
                    "Order total exceeds maximum allowed K-Ching per transaction.".to_string(),
                ));
            }

            let name = raw
                .name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(trimmed_item)
                .chars()
                .take(120)
                .collect::<String>();
            let category_label = raw
                .category_label
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Atelier")
                .chars()
                .take(48)
                .collect::<String>();
            let archetype = raw
                .archetype
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("costume")
                .chars()
                .take(24)
                .collect::<String>();
            let hero_id = raw
                .hero_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("all")
                .chars()
                .take(24)
                .collect::<String>();

            canonical_hash_input.push_str(&format!(
                "|{}:{}:{}:{}:{}",
                trimmed_item,
                raw.product_no.unwrap_or(0),
                raw.product_id.unwrap_or(0),
                raw.price_kc,
                raw.quantity
            ));

            normalized.push(NormalizedLine {
                item_id: trimmed_item.to_string(),
                product_no: raw.product_no,
                product_id: raw.product_id,
                name,
                category_label,
                archetype,
                hero_id,
                price_kc: raw.price_kc,
                quantity: raw.quantity,
                line_total_kc: line_total,
            });
        }

        let payload_sha256 = sha256_hex(canonical_hash_input.as_bytes());
        let tx_id =
            Self::resolve_tx_id("cashshop_purchase", &principal.account_id, idempotency_key);

        if let Some(replayed) = self.check_durable_replay(fabric, &tx_id, &payload_sha256)? {
            return Ok(replayed);
        }

        let delivery_mode = order.delivery_mode;
        let (outcome, coalesced) = fabric
            .workload()
            .coordinator()
            .run_single_flight(WorkloadLane::EconomyCashShop, &tx_id, || async {
                // Re-check durable ledger inside leader in case a previous flight just finished
                match self.check_durable_replay(fabric, &tx_id, &payload_sha256) {
                    Ok(Some(res)) => {
                        return SingleFlightOutcome::Success {
                            status_code: res.status_code,
                            body: res.body,
                            receipt_hash: res.receipt_hash,
                        };
                    }
                    Err(e) => return Self::error_to_outcome(&e),
                    Ok(None) => {}
                }

                let work_guard = match fabric.lifecycle_gate().try_enter_work() {
                    Ok(g) => g,
                    Err(e) => return Self::error_to_outcome(&e),
                };
                let econ_permit = match fabric
                    .economics()
                    .try_acquire_permit_fair(
                        GameCostCenterKind::CashShopSettlement,
                        &principal.account_id,
                        1_500,
                    )
                    .await
                {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                let coord = fabric.workload().coordinator();
                let claim = coord.claim_or_replay(WorkloadLane::EconomyCashShop, &tx_id);
                let (generation, fencing_token) = match claim {
                    WorkClaimOutcome::Claimed {
                        generation,
                        fencing_token,
                        ..
                    } => (generation, fencing_token),
                    WorkClaimOutcome::ReplayedVerified(rec) => {
                        return SingleFlightOutcome::Success {
                            status_code: rec.status_code,
                            body: rec.body,
                            receipt_hash: sha256_hex(tx_id.as_bytes()),
                        };
                    }
                    WorkClaimOutcome::UncertainHold { work_key, .. } => {
                        return SingleFlightOutcome::Error {
                            status_code: 504,
                            code: "uncertain_reconcile_required".to_string(),
                            message: format!(
                                "Transaction '{work_key}' is in UncertainCompletion hold; operator reconciliation required."
                            ),
                        };
                    }
                };

                let _acc_lock = fabric.lock_account(&principal.account_id);
                let mut profile = match fabric.ledger().get_or_init_profile(&principal.account_id) {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                if profile.kching_balance < total_order_cost {
                    return SingleFlightOutcome::Error {
                        status_code: 400,
                        code: "insufficient_balance".to_string(),
                        message: format!(
                            "Insufficient K-Ching balance (need {total_order_cost}, have {}).",
                            profile.kching_balance
                        ),
                    };
                }

                profile.kching_balance -= total_order_cost;
                let now = Utc::now().to_rfc3339();
                if !profile.cashshop_json.is_object() {
                    profile.cashshop_json = json!({});
                }
                let cs_obj = profile.cashshop_json.as_object_mut().expect("cs object");
                cs_obj.insert("walletKc".to_string(), json!(profile.kching_balance));

                // Deduct paid_kching / bonus_kching proportionally when tracked
                let prev_paid = cs_obj.get("paid_kching").and_then(Value::as_i64).unwrap_or(0);
                let prev_bonus = cs_obj.get("bonus_kching").and_then(Value::as_i64).unwrap_or(0);
                let spent_paid = prev_paid.min(total_order_cost);
                let rem = total_order_cost - spent_paid;
                let spent_bonus = prev_bonus.min(rem);
                let next_paid = prev_paid - spent_paid;
                let next_bonus = prev_bonus - spent_bonus;
                if prev_paid > 0 || prev_bonus > 0 {
                    cs_obj.insert("paid_kching".to_string(), json!(next_paid));
                    cs_obj.insert("bonus_kching".to_string(), json!(next_bonus));
                }

                let auto_claimed = delivery_mode != CashShopDeliveryMode::Locker;
                let mut created_entries = Vec::with_capacity(normalized.len());
                let mut response_items = Vec::with_capacity(normalized.len());

                let mut owned_nos: Vec<u64> = cs_obj
                    .get("owned_product_nos")
                    .and_then(Value::as_array)
                    .map(|arr| arr.iter().filter_map(Value::as_u64).collect())
                    .unwrap_or_default();

                {
                    let locker_val = cs_obj
                        .entry("locker".to_string())
                        .or_insert_with(|| json!([]));
                    if !locker_val.is_array() {
                        *locker_val = json!([]);
                    }
                    let arr = locker_val.as_array_mut().expect("locker array");

                    for (idx, line) in normalized.iter().enumerate() {
                        let entry_id = format!("csl_{}_{}", &sha256_hex(tx_id.as_bytes())[..12], idx + 1);
                        let record = json!({
                            "entry_id": entry_id,
                            "tx_id": tx_id,
                            "item_id": line.item_id,
                            "product_no": line.product_no,
                            "product_id": line.product_id,
                            "name": line.name,
                            "category_label": line.category_label,
                            "archetype": line.archetype,
                            "hero_id": line.hero_id,
                            "quantity": line.quantity,
                            "unit_price_kc": line.price_kc,
                            "spent_kc": line.line_total_kc,
                            "delivery_mode": delivery_mode.as_str(),
                            "claimed": auto_claimed,
                            "gift_recipient": clean_recipient,
                            "purchased_at": now,
                        });
                        if delivery_mode != CashShopDeliveryMode::Gift {
                            arr.push(record.clone());
                            if let Some(pno) = line.product_no {
                                if pno > 0 && !owned_nos.contains(&pno) {
                                    owned_nos.push(pno);
                                }
                            }
                        }
                        created_entries.push(record);
                        response_items.push(json!({
                            "entry_id": entry_id,
                            "item_id": line.item_id,
                            "product_no": line.product_no,
                            "product_id": line.product_id,
                            "name": line.name,
                            "quantity": line.quantity,
                            "unit_price_kc": line.price_kc,
                            "spent_kc": line.line_total_kc,
                            "claimed": auto_claimed,
                        }));
                    }

                    // Keep locker bounded while NEVER evicting unclaimed entries
                    if arr.len() > MAX_LOCKER_HISTORY {
                        let mut unclaimed = Vec::new();
                        let mut claimed = Vec::new();
                        for entry in arr.drain(..) {
                            if entry.get("claimed").and_then(Value::as_bool) == Some(false) {
                                unclaimed.push(entry);
                            } else {
                                claimed.push(entry);
                            }
                        }
                        let keep_claimed = MAX_LOCKER_HISTORY.saturating_sub(unclaimed.len());
                        if claimed.len() > keep_claimed {
                            let drop_n = claimed.len() - keep_claimed;
                            claimed.drain(0..drop_n);
                        }
                        arr.extend(claimed);
                        arr.extend(unclaimed);
                    }
                }
                if owned_nos.len() > 2_000 {
                    let drop_n = owned_nos.len() - 2_000;
                    owned_nos.drain(0..drop_n);
                }
                cs_obj.insert("owned_product_nos".to_string(), json!(owned_nos));

                let first_line = &normalized[0];
                let total_qty: u32 = normalized
                    .iter()
                    .fold(0u32, |acc, l| acc.saturating_add(l.quantity));
                let next_rev = profile.revision.saturating_add(1);
                let receipt_hash = sha256_hex(
                    format!(
                        "cashshop|{tx_id}|{}|{payload_sha256}|{next_rev}",
                        principal.account_id
                    )
                    .as_bytes(),
                );
                let response_body = json!({
                    "ok": true,
                    "tx_id": tx_id,
                    "receipt_hash": receipt_hash,
                    "deduplicated": false,
                    "item_id": first_line.item_id,
                    "quantity": total_qty,
                    "spent_kc": total_order_cost,
                    "total_spent_kc": total_order_cost,
                    "delivery_mode": delivery_mode.as_str(),
                    "gift_recipient": clean_recipient,
                    "items": response_items,
                    "locker_entries": created_entries,
                    "owned_product_nos": owned_nos,
                    "kching_balance": profile.kching_balance,
                    "paid_kching": next_paid,
                    "bonus_kching": next_bonus,
                    "revision": next_rev,
                });

                let durable_outcome = DurableTxOutcome {
                    tx_id: tx_id.clone(),
                    account_id: principal.account_id.clone(),
                    scope: "cashshop_purchase".to_string(),
                    payload_sha256: payload_sha256.clone(),
                    status: SettlementStatus::Finalized,
                    status_code: 200,
                    response_body: response_body.clone(),
                    wal_seq: 0,
                    receipt_hash: receipt_hash.clone(),
                    created_at: now.clone(),
                    finalized_at: now,
                };

                let commit_res = fabric
                    .ledger()
                    .commit_profile_with_tx_outcome(profile, durable_outcome);
                drop(econ_permit);
                drop(work_guard);

                match commit_res {
                    Ok((_saved_profile, saved_outcome)) => {
                        let _ = coord.commit_verified(
                            WorkloadLane::EconomyCashShop,
                            &tx_id,
                            generation,
                            fencing_token,
                            200,
                            saved_outcome.response_body.clone(),
                        );
                        self.settled_transactions_total
                            .fetch_add(1, Ordering::Relaxed);
                        fabric.obs().record_cashshop_purchase(
                            &principal.account_id,
                            total_order_cost.max(0) as u64,
                        );
                        SingleFlightOutcome::Success {
                            status_code: 200,
                            body: saved_outcome.response_body,
                            receipt_hash: saved_outcome.receipt_hash,
                        }
                    }
                    Err(e) => Self::error_to_outcome(&e),
                }
            })
            .await;

        Self::outcome_to_resolution(outcome, coalesced)
    }

    /// Server-authoritative idempotent Cash Locker claim (`POST /v1/cashshop/locker/claim`).
    /// Atomically transitions one specific `entry_id` or all unclaimed entries (`claim_all = true`)
    /// from `claimed: false` -> `claimed: true` in durable WAL finality so items can never be
    /// double-claimed across reloads or devices.
    pub async fn settle_cashshop_locker_claim(
        &self,
        fabric: &HeavensGameFabric,
        principal: &Principal,
        entry_id: Option<&str>,
        claim_all: bool,
        idempotency_key: Option<&str>,
    ) -> Result<SettlementResolution, ServerError> {
        let clean_entry = entry_id.map(str::trim).filter(|s| !s.is_empty());
        if !claim_all && clean_entry.is_none() {
            return Err(ServerError::Validation(
                "Provide either entry_id or claim_all=true.".to_string(),
            ));
        }

        let payload_sha256 = sha256_hex(
            format!(
                "cashshop_locker_claim|{}|{}|{}",
                principal.account_id,
                clean_entry.unwrap_or(""),
                claim_all
            )
            .as_bytes(),
        );
        let tx_id = Self::resolve_tx_id(
            "cashshop_locker_claim",
            &principal.account_id,
            idempotency_key,
        );

        if let Some(replayed) = self.check_durable_replay(fabric, &tx_id, &payload_sha256)? {
            return Ok(replayed);
        }

        let (outcome, coalesced) = fabric
            .workload()
            .coordinator()
            .run_single_flight(WorkloadLane::EconomyCashShop, &tx_id, || async {
                match self.check_durable_replay(fabric, &tx_id, &payload_sha256) {
                    Ok(Some(res)) => {
                        return SingleFlightOutcome::Success {
                            status_code: res.status_code,
                            body: res.body,
                            receipt_hash: res.receipt_hash,
                        };
                    }
                    Err(e) => return Self::error_to_outcome(&e),
                    Ok(None) => {}
                }

                let work_guard = match fabric.lifecycle_gate().try_enter_work() {
                    Ok(g) => g,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                let _acc_lock = fabric.lock_account(&principal.account_id);
                let mut profile = match fabric.ledger().get_or_init_profile(&principal.account_id) {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                let now = Utc::now().to_rfc3339();
                let mut claimed_entries: Vec<Value> = Vec::new();
                let mut found_already_claimed = false;

                if let Some(arr) = profile
                    .cashshop_json
                    .as_object_mut()
                    .and_then(|o| o.get_mut("locker"))
                    .and_then(Value::as_array_mut)
                {
                    for item in arr.iter_mut() {
                        let Some(obj) = item.as_object_mut() else {
                            continue;
                        };
                        let eid = obj
                            .get("entry_id")
                            .and_then(Value::as_str)
                            .or_else(|| obj.get("tx_id").and_then(Value::as_str))
                            .unwrap_or("");
                        let is_claimed =
                            obj.get("claimed").and_then(Value::as_bool).unwrap_or(false);
                        let matches = if claim_all {
                            !is_claimed
                        } else {
                            clean_entry == Some(eid)
                        };
                        if !matches {
                            continue;
                        }
                        if is_claimed {
                            found_already_claimed = true;
                            continue;
                        }
                        obj.insert("claimed".to_string(), json!(true));
                        obj.insert("claimed_at".to_string(), json!(now));
                        claimed_entries.push(Value::Object(obj.clone()));
                    }
                }

                if claimed_entries.is_empty() {
                    drop(work_guard);
                    if found_already_claimed {
                        return SingleFlightOutcome::Error {
                            status_code: 409,
                            code: "already_claimed".to_string(),
                            message: "Cash Locker entry has already been claimed.".to_string(),
                        };
                    }
                    return SingleFlightOutcome::Error {
                        status_code: 404,
                        code: "not_found".to_string(),
                        message: "No unclaimed Cash Locker entries found.".to_string(),
                    };
                }

                let next_rev = profile.revision.saturating_add(1);
                let receipt_hash = sha256_hex(
                    format!(
                        "locker_claim|{tx_id}|{}|{payload_sha256}|{next_rev}",
                        principal.account_id
                    )
                    .as_bytes(),
                );
                let response_body = json!({
                    "ok": true,
                    "tx_id": tx_id,
                    "receipt_hash": receipt_hash,
                    "deduplicated": false,
                    "claimed_count": claimed_entries.len(),
                    "claimed_entries": claimed_entries,
                    "kching_balance": profile.kching_balance,
                    "revision": next_rev,
                });

                let durable_outcome = DurableTxOutcome {
                    tx_id: tx_id.clone(),
                    account_id: principal.account_id.clone(),
                    scope: "cashshop_locker_claim".to_string(),
                    payload_sha256: payload_sha256.clone(),
                    status: SettlementStatus::Finalized,
                    status_code: 200,
                    response_body: response_body.clone(),
                    wal_seq: 0,
                    receipt_hash: receipt_hash.clone(),
                    created_at: now.clone(),
                    finalized_at: now,
                };

                let commit_res = fabric
                    .ledger()
                    .commit_profile_with_tx_outcome(profile, durable_outcome);
                drop(work_guard);

                match commit_res {
                    Ok((_saved_profile, saved_outcome)) => {
                        self.settled_transactions_total
                            .fetch_add(1, Ordering::Relaxed);
                        SingleFlightOutcome::Success {
                            status_code: 200,
                            body: saved_outcome.response_body,
                            receipt_hash: saved_outcome.receipt_hash,
                        }
                    }
                    Err(e) => Self::error_to_outcome(&e),
                }
            })
            .await;

        Self::outcome_to_resolution(outcome, coalesced)
    }

    /// Server-authoritative Gacha Wish settlement (`POST /v1/economy/wish`) with pity tracking,
    /// durable WAL finality, and `AsyncSingleFlight` coalescing.
    pub async fn settle_gacha_wish(
        &self,
        fabric: &HeavensGameFabric,
        principal: &Principal,
        banner_id: &str,
        count: u32,
        idempotency_key: Option<&str>,
    ) -> Result<SettlementResolution, ServerError> {
        let trimmed_banner = banner_id.trim();
        if trimmed_banner.is_empty() || trimmed_banner.len() > 64 {
            return Err(ServerError::Validation(
                "banner_id must be 1..=64 characters.".to_string(),
            ));
        }
        if count != 1 && count != 10 {
            return Err(ServerError::Validation(
                "wish count must be 1 or 10.".to_string(),
            ));
        }

        let payload_sha256 = sha256_hex(
            format!(
                "economy_wish|{}|{}|{}",
                principal.account_id, trimmed_banner, count
            )
            .as_bytes(),
        );
        let tx_id = Self::resolve_tx_id("economy_wish", &principal.account_id, idempotency_key);

        if let Some(replayed) = self.check_durable_replay(fabric, &tx_id, &payload_sha256)? {
            return Ok(replayed);
        }

        let (outcome, coalesced) = fabric
            .workload()
            .coordinator()
            .run_single_flight(WorkloadLane::EconomyCashShop, &tx_id, || async {
                match self.check_durable_replay(fabric, &tx_id, &payload_sha256) {
                    Ok(Some(res)) => {
                        return SingleFlightOutcome::Success {
                            status_code: res.status_code,
                            body: res.body,
                            receipt_hash: res.receipt_hash,
                        };
                    }
                    Err(e) => return Self::error_to_outcome(&e),
                    Ok(None) => {}
                }

                let work_guard = match fabric.lifecycle_gate().try_enter_work() {
                    Ok(g) => g,
                    Err(e) => return Self::error_to_outcome(&e),
                };
                let econ_permit = match fabric
                    .economics()
                    .try_acquire_permit_fair(
                        GameCostCenterKind::GachaWishRoll,
                        &principal.account_id,
                        1_500,
                    )
                    .await
                {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                let coord = fabric.workload().coordinator();
                let claim = coord.claim_or_replay(WorkloadLane::EconomyCashShop, &tx_id);
                let (generation, fencing_token) = match claim {
                    WorkClaimOutcome::Claimed {
                        generation,
                        fencing_token,
                        ..
                    } => (generation, fencing_token),
                    WorkClaimOutcome::ReplayedVerified(rec) => {
                        return SingleFlightOutcome::Success {
                            status_code: rec.status_code,
                            body: rec.body,
                            receipt_hash: sha256_hex(tx_id.as_bytes()),
                        };
                    }
                    WorkClaimOutcome::UncertainHold { work_key, .. } => {
                        return SingleFlightOutcome::Error {
                            status_code: 504,
                            code: "uncertain_reconcile_required".to_string(),
                            message: format!(
                                "Wish transaction '{work_key}' is in UncertainCompletion hold."
                            ),
                        };
                    }
                };

                let _acc_lock = fabric.lock_account(&principal.account_id);
                let mut profile = match fabric.ledger().get_or_init_profile(&principal.account_id) {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                // Canonical per-banner wish rules matching client `bannerCatalog.ts` & `gachaMath.ts`
                // (while preserving backwards-compatibility for legacy/test banner IDs).
                let (ticket_field, single_cost_astrals, ten_cost_tickets, hard_pity, max_lifetime): (
                    &str,
                    i64,
                    i64,
                    u64,
                    u64,
                ) = match trimmed_banner {
                    "ib_starlight_choir" => ("limitedVouchers", 160, 10, 90, 0),
                    "companion_pets" => ("limitedVouchers", 160, 10, 80, 0),
                    "companion_mounts" => ("limitedVouchers", 160, 10, 85, 0),
                    "departure_skies" => ("standardTickets", 128, 8, 50, 50),
                    "wanderers_atelier" => ("standardTickets", 160, 10, 90, 0),
                    other
                        if other.contains("limited") || other.contains("event") =>
                    {
                        ("limitedVouchers", 160, 10, 90, 0)
                    }
                    _ => ("standardTickets", 160, 10, 90, 0),
                };

                if !profile.economy_json.is_object() {
                    profile.economy_json = json!({
                        "wallet": {
                            "astrals": 0,
                            "limitedVouchers": 0,
                            "standardTickets": 0,
                            "radiantStardust": 0,
                            "lumenShards": 0
                        },
                        "pity": {}
                    });
                }

                // Enforce lifetime cap (e.g. 50-pull Welcome Departure banner) before deducting currency.
                let prior_banner_total_pulls = profile
                    .economy_json
                    .get("pity")
                    .and_then(|p| p.get(trimmed_banner))
                    .and_then(|b| b.get("totalPulls"))
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                if max_lifetime > 0 && prior_banner_total_pulls.saturating_add(u64::from(count)) > max_lifetime {
                    let rem = max_lifetime.saturating_sub(prior_banner_total_pulls);
                    return SingleFlightOutcome::Error {
                        status_code: 400,
                        code: "validation_error".to_string(),
                        message: if rem == 0 {
                            "This welcome banner has already reached its lifetime wish limit.".to_string()
                        } else {
                            format!("Only {rem} welcome wishes remain on '{trimmed_banner}'.")
                        },
                    };
                }

                let wallet_obj = profile
                    .economy_json
                    .as_object_mut()
                    .expect("economy object")
                    .entry("wallet".to_string())
                    .or_insert_with(|| {
                        json!({
                            "astrals": 0,
                            "limitedVouchers": 0,
                            "standardTickets": 0,
                            "radiantStardust": 0,
                            "lumenShards": 0
                        })
                    });
                if !wallet_obj.is_object() {
                    *wallet_obj = json!({
                        "astrals": 0,
                        "limitedVouchers": 0,
                        "standardTickets": 0,
                        "radiantStardust": 0,
                        "lumenShards": 0
                    });
                }
                let wallet_obj = wallet_obj.as_object_mut().expect("wallet object");

                let limited_vouchers = wallet_obj
                    .get("limitedVouchers")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    .max(0);
                let standard_tickets = wallet_obj
                    .get("standardTickets")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    .max(0);
                let tickets = if ticket_field == "limitedVouchers" {
                    limited_vouchers
                } else {
                    standard_tickets
                };
                let astrals = wallet_obj
                    .get("astrals")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    .max(0);

                let needed = if count == 10 { ten_cost_tickets } else { 1 };
                let tickets_used = tickets.min(needed);
                let shortfall = needed - tickets_used;
                let Some(astrals_needed) = shortfall.checked_mul(single_cost_astrals) else {
                    return SingleFlightOutcome::Error {
                        status_code: 400,
                        code: "validation_error".to_string(),
                        message: "Wish cost overflow.".to_string(),
                    };
                };
                if astrals < astrals_needed {
                    return SingleFlightOutcome::Error {
                        status_code: 400,
                        code: "validation_error".to_string(),
                        message: format!(
                            "Insufficient wish currency (need {astrals_needed} Astrals after {tickets_used} tickets; have {astrals})."
                        ),
                    };
                }

                let new_tickets = tickets - tickets_used;
                let new_limited = if ticket_field == "limitedVouchers" {
                    new_tickets
                } else {
                    limited_vouchers
                };
                let new_standard = if ticket_field == "standardTickets" {
                    new_tickets
                } else {
                    standard_tickets
                };
                let new_astrals = astrals - astrals_needed;
                let mut stardust = wallet_obj
                    .get("radiantStardust")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    .max(0);
                let lumen_shards = wallet_obj
                    .get("lumenShards")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    .max(0);

                wallet_obj.insert("limitedVouchers".to_string(), json!(new_limited));
                wallet_obj.insert("standardTickets".to_string(), json!(new_standard));
                wallet_obj.insert("astrals".to_string(), json!(new_astrals));

                // Deterministic server-authoritative pity rolls
                let pity_root = profile
                    .economy_json
                    .as_object_mut()
                    .expect("economy object")
                    .entry("pity".to_string())
                    .or_insert_with(|| json!({}));
                if !pity_root.is_object() {
                    *pity_root = json!({});
                }
                let banner_pity = pity_root
                    .as_object_mut()
                    .expect("pity object")
                    .entry(trimmed_banner.to_string())
                    .or_insert_with(|| json!({ "fiveStarPity": 0, "fourStarPity": 0, "totalPulls": 0 }));
                let mut five_pity = banner_pity
                    .get("fiveStarPity")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let mut four_pity = banner_pity
                    .get("fourStarPity")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let next_total_pulls = prior_banner_total_pulls.saturating_add(u64::from(count));

                let mut drops = Vec::with_capacity(count as usize);
                for idx in 0..count {
                    five_pity += 1;
                    four_pity += 1;
                    let seed_hex = sha256_hex(
                        format!("{tx_id}|{}|{idx}|{five_pity}|{four_pity}", profile.revision)
                            .as_bytes(),
                    );
                    let roll_bucket = u32::from_str_radix(&seed_hex[..4], 16).unwrap_or(0) % 1000;
                    let rarity = if five_pity >= hard_pity || roll_bucket < 12 {
                        five_pity = 0;
                        four_pity = 0;
                        stardust += 10;
                        5
                    } else if four_pity >= 10 || roll_bucket < 120 {
                        four_pity = 0;
                        stardust += 2;
                        4
                    } else {
                        3
                    };
                    let reward_id = format!(
                        "{trimmed_banner}_r{rarity}_{}",
                        &seed_hex[4..10]
                    );
                    drops.push(json!({
                        "pull_index": idx + 1,
                        "rarity": rarity,
                        "reward_id": reward_id,
                    }));
                }

                if let Some(p_obj) = banner_pity.as_object_mut() {
                    p_obj.insert("fiveStarPity".to_string(), json!(five_pity));
                    p_obj.insert("fourStarPity".to_string(), json!(four_pity));
                    p_obj.insert("totalPulls".to_string(), json!(next_total_pulls));
                }
                if let Some(w_obj) = profile
                    .economy_json
                    .as_object_mut()
                    .and_then(|o| o.get_mut("wallet"))
                    .and_then(|w| w.as_object_mut())
                {
                    w_obj.insert("radiantStardust".to_string(), json!(stardust));
                    w_obj.insert("lumenShards".to_string(), json!(lumen_shards));
                }

                let now = Utc::now().to_rfc3339();
                let next_rev = profile.revision.saturating_add(1);
                let receipt_hash = sha256_hex(
                    format!("wish|{tx_id}|{}|{payload_sha256}|{next_rev}", principal.account_id)
                        .as_bytes(),
                );
                let response_body = json!({
                    "ok": true,
                    "tx_id": tx_id,
                    "receipt_hash": receipt_hash,
                    "deduplicated": false,
                    "banner_id": trimmed_banner,
                    "count": count,
                    "spent_tickets": tickets_used,
                    "spent_astrals": astrals_needed,
                    "wallet": {
                        "astrals": new_astrals,
                        "limitedVouchers": new_limited,
                        "standardTickets": new_standard,
                        "radiantStardust": stardust,
                        "lumenShards": lumen_shards,
                    },
                    "pity": {
                        "fiveStarPity": five_pity,
                        "fourStarPity": four_pity,
                        "totalPulls": next_total_pulls,
                    },
                    "drops": drops,
                    "revision": next_rev,
                });

                let durable_outcome = DurableTxOutcome {
                    tx_id: tx_id.clone(),
                    account_id: principal.account_id.clone(),
                    scope: "economy_wish".to_string(),
                    payload_sha256: payload_sha256.clone(),
                    status: SettlementStatus::Finalized,
                    status_code: 200,
                    response_body: response_body.clone(),
                    wal_seq: 0,
                    receipt_hash: receipt_hash.clone(),
                    created_at: now.clone(),
                    finalized_at: now,
                };

                let commit_res = fabric
                    .ledger()
                    .commit_profile_with_tx_outcome(profile, durable_outcome);
                drop(econ_permit);
                drop(work_guard);

                match commit_res {
                    Ok((_saved_profile, saved_outcome)) => {
                        let _ = coord.commit_verified(
                            WorkloadLane::EconomyCashShop,
                            &tx_id,
                            generation,
                            fencing_token,
                            200,
                            saved_outcome.response_body.clone(),
                        );
                        self.settled_transactions_total
                            .fetch_add(1, Ordering::Relaxed);
                        fabric
                            .obs()
                            .record_gacha_wish(&principal.account_id, u64::from(count));
                        SingleFlightOutcome::Success {
                            status_code: 200,
                            body: saved_outcome.response_body,
                            receipt_hash: saved_outcome.receipt_hash,
                        }
                    }
                    Err(e) => Self::error_to_outcome(&e),
                }
            })
            .await;

        Self::outcome_to_resolution(outcome, coalesced)
    }

    /// Server-authoritative Apple StoreKit 2 / Google Play Billing v7 / Sandbox IAP grant settlement.
    /// Keyed strictly by `iap:{platform}:{store_tx_id}` inside durable WAL `DurableTxOutcome` so
    /// app crashes before `transaction.finish()` / retry storms can NEVER double-credit!
    pub async fn settle_iap_grant(
        &self,
        fabric: &HeavensGameFabric,
        principal: &Principal,
        receipt: VerifiedStoreReceipt,
    ) -> Result<SettlementResolution, ServerError> {
        if receipt.purchase_state == IapPurchaseState::Pending {
            let body = json!({
                "ok": true,
                "pending": true,
                "finish_allowed": false,
                "platform": receipt.platform,
                "store_tx_id": receipt.store_tx_id,
                "product_id": receipt.product_id,
                "message": "Store payment is pending settlement; currency will arrive automatically upon confirmation.",
            });
            return Ok(SettlementResolution {
                status_code: 202,
                body,
                work_status: "pending_store_settlement",
                receipt_hash: sha256_hex(receipt.store_tx_id.as_bytes()),
                deduplicated: false,
            });
        }
        let sku = find_iap_sku(&receipt.product_id).ok_or_else(|| {
            ServerError::Validation(format!("Unknown IAP product_id '{}'.", receipt.product_id))
        })?;
        let tx_id = format!("iap:{}:{}", receipt.platform.as_str(), receipt.store_tx_id);
        let payload_sha256 = sha256_hex(
            format!(
                "iap_grant|{}|{}|{}|{}",
                principal.account_id,
                receipt.platform.as_str(),
                receipt.store_tx_id,
                receipt.product_id
            )
            .as_bytes(),
        );

        if let Some(replayed) = self.check_durable_replay(fabric, &tx_id, &payload_sha256)? {
            return Ok(replayed);
        }

        let (outcome, coalesced) = fabric
            .workload()
            .coordinator()
            .run_single_flight(WorkloadLane::EconomyCashShop, &tx_id, || async {
                match self.check_durable_replay(fabric, &tx_id, &payload_sha256) {
                    Ok(Some(res)) => {
                        return SingleFlightOutcome::Success {
                            status_code: res.status_code,
                            body: res.body,
                            receipt_hash: res.receipt_hash,
                        };
                    }
                    Err(e) => return Self::error_to_outcome(&e),
                    Ok(None) => {}
                }

                let work_guard = match fabric.lifecycle_gate().try_enter_work() {
                    Ok(g) => g,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                let _acc_lock = fabric.lock_account(&principal.account_id);
                let mut profile = match fabric.ledger().get_or_init_profile(&principal.account_id) {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                if !profile.cashshop_json.is_object() {
                    profile.cashshop_json = json!({});
                }
                let cs_obj = profile.cashshop_json.as_object_mut().expect("cs object");
                let claimed_list: Vec<String> = cs_obj
                    .get("first_bonus_claimed_skus")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                let already_claimed = claimed_list.iter().any(|s| s == sku.product_id);
                let (paid_kc, bonus_kc, blessing_days, consumed_first) =
                    compute_iap_grant(sku, already_claimed);

                let now_ms = Utc::now().timestamp_millis();
                let cur_blessing = cs_obj.get("blessing_expires_at_ms").and_then(Value::as_i64);
                let next_blessing = if blessing_days > 0 {
                    match compute_blessing_extension(cur_blessing, now_ms, blessing_days) {
                        Ok(exp) => Some(exp),
                        Err(msg) => {
                            return SingleFlightOutcome::Error {
                                status_code: 400,
                                code: "validation_error".to_string(),
                                message: msg,
                            };
                        }
                    }
                } else {
                    cur_blessing
                };

                let total_granted = paid_kc + bonus_kc;
                profile.kching_balance = profile.kching_balance.saturating_add(total_granted);
                let prev_paid = cs_obj
                    .get("paid_kching")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let prev_bonus = cs_obj
                    .get("bonus_kching")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let next_paid = prev_paid.saturating_add(paid_kc);
                let next_bonus = prev_bonus.saturating_add(bonus_kc);
                cs_obj.insert("walletKc".to_string(), json!(profile.kching_balance));
                cs_obj.insert("paid_kching".to_string(), json!(next_paid));
                cs_obj.insert("bonus_kching".to_string(), json!(next_bonus));
                if let Some(exp) = next_blessing {
                    cs_obj.insert("blessing_expires_at_ms".to_string(), json!(exp));
                }
                if consumed_first {
                    let mut updated_claimed = claimed_list;
                    updated_claimed.push(sku.product_id.to_string());
                    cs_obj.insert(
                        "first_bonus_claimed_skus".to_string(),
                        json!(updated_claimed),
                    );
                }

                let now = Utc::now().to_rfc3339();
                let next_rev = profile.revision.saturating_add(1);
                let receipt_hash = sha256_hex(
                    format!(
                        "iap|{tx_id}|{}|{payload_sha256}|{next_rev}",
                        principal.account_id
                    )
                    .as_bytes(),
                );
                let response_body = json!({
                    "ok": true,
                    "finish_allowed": true,
                    "deduplicated": false,
                    "tx_id": tx_id,
                    "receipt_hash": receipt_hash,
                    "platform": receipt.platform,
                    "environment": receipt.environment,
                    "product_id": sku.product_id,
                    "store_tx_id": receipt.store_tx_id,
                    "paid_kching_granted": paid_kc,
                    "bonus_kching_granted": bonus_kc,
                    "total_kching_granted": total_granted,
                    "first_time_bonus_applied": consumed_first,
                    "kching_balance": profile.kching_balance,
                    "paid_kching": next_paid,
                    "bonus_kching": next_bonus,
                    "blessing_expires_at_ms": next_blessing,
                    "revision": next_rev,
                });

                let durable_outcome = DurableTxOutcome {
                    tx_id: tx_id.clone(),
                    account_id: principal.account_id.clone(),
                    scope: "iap_grant".to_string(),
                    payload_sha256: payload_sha256.clone(),
                    status: SettlementStatus::Finalized,
                    status_code: 200,
                    response_body: response_body.clone(),
                    wal_seq: 0,
                    receipt_hash: receipt_hash.clone(),
                    created_at: now.clone(),
                    finalized_at: now,
                };

                let commit_res = fabric
                    .ledger()
                    .commit_profile_with_tx_outcome(profile, durable_outcome);
                drop(work_guard);

                match commit_res {
                    Ok((_saved_profile, saved_outcome)) => {
                        let _ = fabric.ledger().enqueue_outbox(
                            "iap.settled",
                            json!({
                                "tx_id": saved_outcome.tx_id,
                                "account_id": principal.account_id,
                                "platform": receipt.platform,
                                "product_id": sku.product_id,
                                "total_kching_granted": total_granted,
                            }),
                        );
                        self.settled_transactions_total
                            .fetch_add(1, Ordering::Relaxed);
                        fabric.obs().record_iap_purchase(
                            &principal.account_id,
                            sku.product_id,
                            u64::from(sku.usd_cents),
                        );
                        SingleFlightOutcome::Success {
                            status_code: 200,
                            body: saved_outcome.response_body,
                            receipt_hash: saved_outcome.receipt_hash,
                        }
                    }
                    Err(e) => Self::error_to_outcome(&e),
                }
            })
            .await;

        Self::outcome_to_resolution(outcome, coalesced)
    }

    /// Atomic 1:1 `K-Ching -> Astrals` conversion (`POST /v1/economy/convert-kc`) with durable WAL
    /// finality and `AsyncSingleFlight` coalescing so Cash Shop currency cleanly feeds Astral Wishes.
    pub async fn settle_kc_to_astrals_conversion(
        &self,
        fabric: &HeavensGameFabric,
        principal: &Principal,
        amount_kc: i64,
        idempotency_key: Option<&str>,
    ) -> Result<SettlementResolution, ServerError> {
        if !(1..=MAX_KC_CONVERT_PER_TX).contains(&amount_kc) {
            return Err(ServerError::Validation(format!(
                "amount_kc must be between 1 and {MAX_KC_CONVERT_PER_TX}."
            )));
        }
        let payload_sha256 =
            sha256_hex(format!("convert_kc|{}|{}", principal.account_id, amount_kc).as_bytes());
        let tx_id = Self::resolve_tx_id("convert_kc", &principal.account_id, idempotency_key);

        if let Some(replayed) = self.check_durable_replay(fabric, &tx_id, &payload_sha256)? {
            return Ok(replayed);
        }

        let (outcome, coalesced) = fabric
            .workload()
            .coordinator()
            .run_single_flight(WorkloadLane::EconomyCashShop, &tx_id, || async {
                match self.check_durable_replay(fabric, &tx_id, &payload_sha256) {
                    Ok(Some(res)) => {
                        return SingleFlightOutcome::Success {
                            status_code: res.status_code,
                            body: res.body,
                            receipt_hash: res.receipt_hash,
                        };
                    }
                    Err(e) => return Self::error_to_outcome(&e),
                    Ok(None) => {}
                }

                let work_guard = match fabric.lifecycle_gate().try_enter_work() {
                    Ok(g) => g,
                    Err(e) => return Self::error_to_outcome(&e),
                };
                let econ_permit = match fabric
                    .economics()
                    .try_acquire_permit_fair(
                        GameCostCenterKind::CashShopSettlement,
                        &principal.account_id,
                        1_500,
                    )
                    .await
                {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                let _acc_lock = fabric.lock_account(&principal.account_id);
                let mut profile = match fabric.ledger().get_or_init_profile(&principal.account_id) {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                if profile.kching_balance < amount_kc {
                    return SingleFlightOutcome::Error {
                        status_code: 400,
                        code: "validation_error".to_string(),
                        message: "Insufficient K-Ching balance for Astrals conversion.".to_string(),
                    };
                }

                profile.kching_balance -= amount_kc;
                if !profile.cashshop_json.is_object() {
                    profile.cashshop_json = json!({});
                }
                if let Some(cs_obj) = profile.cashshop_json.as_object_mut() {
                    cs_obj.insert("walletKc".to_string(), json!(profile.kching_balance));
                    let paid = cs_obj
                        .get("paid_kching")
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    let bonus = cs_obj
                        .get("bonus_kching")
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    let spent_paid = paid.min(amount_kc);
                    let rem = amount_kc - spent_paid;
                    let spent_bonus = bonus.min(rem);
                    cs_obj.insert("paid_kching".to_string(), json!(paid - spent_paid));
                    cs_obj.insert("bonus_kching".to_string(), json!(bonus - spent_bonus));
                }

                if !profile.economy_json.is_object() {
                    profile.economy_json = json!({ "wallet": { "astrals": 0 } });
                }
                let wallet_obj = profile
                    .economy_json
                    .as_object_mut()
                    .expect("econ obj")
                    .entry("wallet".to_string())
                    .or_insert_with(|| json!({ "astrals": 0 }))
                    .as_object_mut()
                    .expect("wallet obj");
                let prev_astrals = wallet_obj
                    .get("astrals")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let next_astrals = prev_astrals.saturating_add(amount_kc);
                wallet_obj.insert("astrals".to_string(), json!(next_astrals));

                let now = Utc::now().to_rfc3339();
                let next_rev = profile.revision.saturating_add(1);
                let receipt_hash = sha256_hex(
                    format!(
                        "convert_kc|{tx_id}|{}|{payload_sha256}|{next_rev}",
                        principal.account_id
                    )
                    .as_bytes(),
                );
                let response_body = json!({
                    "ok": true,
                    "tx_id": tx_id,
                    "receipt_hash": receipt_hash,
                    "deduplicated": false,
                    "converted_kc": amount_kc,
                    "granted_astrals": amount_kc,
                    "kching_balance": profile.kching_balance,
                    "astrals": next_astrals,
                    "revision": next_rev,
                });

                let durable_outcome = DurableTxOutcome {
                    tx_id: tx_id.clone(),
                    account_id: principal.account_id.clone(),
                    scope: "convert_kc".to_string(),
                    payload_sha256: payload_sha256.clone(),
                    status: SettlementStatus::Finalized,
                    status_code: 200,
                    response_body: response_body.clone(),
                    wal_seq: 0,
                    receipt_hash: receipt_hash.clone(),
                    created_at: now.clone(),
                    finalized_at: now,
                };

                let commit_res = fabric
                    .ledger()
                    .commit_profile_with_tx_outcome(profile, durable_outcome);
                drop(econ_permit);
                drop(work_guard);

                match commit_res {
                    Ok((_saved_profile, saved_outcome)) => {
                        self.settled_transactions_total
                            .fetch_add(1, Ordering::Relaxed);
                        fabric.obs().record_kching_conversion(
                            &principal.account_id,
                            amount_kc.max(0) as u64,
                        );
                        SingleFlightOutcome::Success {
                            status_code: 200,
                            body: saved_outcome.response_body,
                            receipt_hash: saved_outcome.receipt_hash,
                        }
                    }
                    Err(e) => Self::error_to_outcome(&e),
                }
            })
            .await;

        Self::outcome_to_resolution(outcome, coalesced)
    }

    /// Server-authoritative Promo Code / Coupon redemption (`POST /v1/iap/promo/redeem`).
    /// Enforces normalized code validation, active/expiry checks, per-account one-time redemption,
    /// global redemption cap enforcement, durable WAL finality, and `AsyncSingleFlight` coalescing.
    pub async fn settle_promo_code_redemption(
        &self,
        fabric: &HeavensGameFabric,
        principal: &Principal,
        raw_code: &str,
        idempotency_key: Option<&str>,
    ) -> Result<SettlementResolution, ServerError> {
        let code = normalize_promo_code(raw_code).map_err(ServerError::Validation)?;
        let payload_sha256 =
            sha256_hex(format!("promo_redeem|{}|{}", principal.account_id, code).as_bytes());
        let tx_id = Self::resolve_tx_id("promo_redeem", &principal.account_id, idempotency_key);

        if let Some(replayed) = self.check_durable_replay(fabric, &tx_id, &payload_sha256)? {
            return Ok(replayed);
        }

        let (outcome, coalesced) = fabric
            .workload()
            .coordinator()
            .run_single_flight(WorkloadLane::EconomyCashShop, &tx_id, || async {
                match self.check_durable_replay(fabric, &tx_id, &payload_sha256) {
                    Ok(Some(res)) => {
                        return SingleFlightOutcome::Success {
                            status_code: res.status_code,
                            body: res.body,
                            receipt_hash: res.receipt_hash,
                        };
                    }
                    Err(e) => return Self::error_to_outcome(&e),
                    Ok(None) => {}
                }

                let work_guard = match fabric.lifecycle_gate().try_enter_work() {
                    Ok(g) => g,
                    Err(e) => return Self::error_to_outcome(&e),
                };
                let econ_permit = match fabric
                    .economics()
                    .try_acquire_permit_fair(
                        GameCostCenterKind::CashShopSettlement,
                        &principal.account_id,
                        1_500,
                    )
                    .await
                {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                let _acc_lock = fabric.lock_account(&principal.account_id);
                let mut profile = match fabric.ledger().get_or_init_profile(&principal.account_id) {
                    Ok(p) => p,
                    Err(e) => return Self::error_to_outcome(&e),
                };

                if !profile.cashshop_json.is_object() {
                    profile.cashshop_json = json!({});
                }
                let already_redeemed = profile
                    .cashshop_json
                    .get("redeemed_promo_codes")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .any(|c| c.eq_ignore_ascii_case(&code))
                    })
                    .unwrap_or(false);
                if already_redeemed {
                    return SingleFlightOutcome::Error {
                        status_code: 409,
                        code: "conflict".to_string(),
                        message: format!(
                            "Promo code '{code}' has already been redeemed on your account."
                        ),
                    };
                }

                let Some(promo) = fabric.ledger().find_promo_code(&code) else {
                    return SingleFlightOutcome::Error {
                        status_code: 404,
                        code: "not_found".to_string(),
                        message: "Promo code not found. Double-check the code and try again."
                            .to_string(),
                    };
                };
                if !promo.active {
                    return SingleFlightOutcome::Error {
                        status_code: 400,
                        code: "validation_error".to_string(),
                        message: "This promo code is no longer active.".to_string(),
                    };
                }
                let now_ms = Utc::now().timestamp_millis();
                if let Some(exp_ms) = promo.expires_at_ms {
                    if now_ms > exp_ms {
                        return SingleFlightOutcome::Error {
                            status_code: 400,
                            code: "validation_error".to_string(),
                            message: "This promo code has expired.".to_string(),
                        };
                    }
                }
                if let Some(max) = promo.max_redemptions {
                    if promo.redemption_count >= max {
                        return SingleFlightOutcome::Error {
                            status_code: 409,
                            code: "conflict".to_string(),
                            message: "This promo code has reached its redemption limit."
                                .to_string(),
                        };
                    }
                }

                let cs_obj = profile.cashshop_json.as_object_mut().expect("cs object");
                let cur_blessing = cs_obj.get("blessing_expires_at_ms").and_then(Value::as_i64);
                let next_blessing = if promo.blessing_days > 0 {
                    match compute_blessing_extension(cur_blessing, now_ms, promo.blessing_days) {
                        Ok(exp) => Some(exp),
                        Err(msg) => {
                            return SingleFlightOutcome::Error {
                                status_code: 400,
                                code: "validation_error".to_string(),
                                message: msg,
                            };
                        }
                    }
                } else {
                    cur_blessing
                };

                let now = Utc::now().to_rfc3339();
                profile.kching_balance = profile.kching_balance.saturating_add(promo.kching_amount);
                let prev_bonus = cs_obj
                    .get("bonus_kching")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let next_bonus = prev_bonus.saturating_add(promo.kching_amount);
                cs_obj.insert("walletKc".to_string(), json!(profile.kching_balance));
                cs_obj.insert("bonus_kching".to_string(), json!(next_bonus));
                if let Some(exp) = next_blessing {
                    cs_obj.insert("blessing_expires_at_ms".to_string(), json!(exp));
                }

                let mut redeemed_codes: Vec<String> = cs_obj
                    .get("redeemed_promo_codes")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                redeemed_codes.push(promo.code.clone());
                cs_obj.insert("redeemed_promo_codes".to_string(), json!(redeemed_codes));

                let mut history: Vec<Value> = cs_obj
                    .get("promo_history")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                history.insert(
                    0,
                    json!({
                        "code": promo.code,
                        "title": promo.title,
                        "kching_granted": promo.kching_amount,
                        "astrals_granted": promo.astrals_amount,
                        "blessing_days_granted": promo.blessing_days,
                        "redeemed_at": now,
                    }),
                );
                history.truncate(50);
                cs_obj.insert("promo_history".to_string(), json!(history));

                if !profile.economy_json.is_object() {
                    profile.economy_json = json!({ "wallet": { "astrals": 0 } });
                }
                let wallet_obj = profile
                    .economy_json
                    .as_object_mut()
                    .expect("econ obj")
                    .entry("wallet".to_string())
                    .or_insert_with(|| json!({ "astrals": 0 }))
                    .as_object_mut()
                    .expect("wallet obj");
                let prev_astrals = wallet_obj
                    .get("astrals")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let next_astrals = prev_astrals.saturating_add(promo.astrals_amount);
                wallet_obj.insert("astrals".to_string(), json!(next_astrals));

                let next_rev = profile.revision.saturating_add(1);
                let receipt_hash = sha256_hex(
                    format!(
                        "promo|{tx_id}|{}|{}|{payload_sha256}|{next_rev}",
                        principal.account_id, promo.code
                    )
                    .as_bytes(),
                );
                let response_body = json!({
                    "ok": true,
                    "tx_id": tx_id,
                    "receipt_hash": receipt_hash,
                    "deduplicated": false,
                    "code": promo.code,
                    "title": promo.title,
                    "kching_granted": promo.kching_amount,
                    "astrals_granted": promo.astrals_amount,
                    "blessing_days_granted": promo.blessing_days,
                    "kching_balance": profile.kching_balance,
                    "bonus_kching": next_bonus,
                    "astrals": next_astrals,
                    "blessing_expires_at_ms": next_blessing,
                    "redeemed_at": now,
                    "revision": next_rev,
                });

                let durable_outcome = DurableTxOutcome {
                    tx_id: tx_id.clone(),
                    account_id: principal.account_id.clone(),
                    scope: "promo_redeem".to_string(),
                    payload_sha256: payload_sha256.clone(),
                    status: SettlementStatus::Finalized,
                    status_code: 200,
                    response_body: response_body.clone(),
                    wal_seq: 0,
                    receipt_hash: receipt_hash.clone(),
                    created_at: now.clone(),
                    finalized_at: now,
                };

                let commit_res = fabric.ledger().commit_promo_redemption(
                    profile,
                    promo.clone(),
                    durable_outcome,
                );
                drop(econ_permit);
                drop(work_guard);

                match commit_res {
                    Ok((_saved_profile, saved_promo, saved_outcome)) => {
                        let _ = fabric.ledger().enqueue_outbox(
                            "iap.promo_redeemed",
                            json!({
                                "tx_id": saved_outcome.tx_id,
                                "account_id": principal.account_id,
                                "code": saved_promo.code,
                                "kching_granted": saved_promo.kching_amount,
                                "astrals_granted": saved_promo.astrals_amount,
                            }),
                        );
                        self.settled_transactions_total
                            .fetch_add(1, Ordering::Relaxed);
                        fabric.obs().record_promo_redemption(
                            &principal.account_id,
                            &saved_promo.code,
                            saved_promo.kching_amount.max(0) as u64,
                            saved_promo.astrals_amount.max(0) as u64,
                        );
                        SingleFlightOutcome::Success {
                            status_code: 200,
                            body: saved_outcome.response_body,
                            receipt_hash: saved_outcome.receipt_hash,
                        }
                    }
                    Err(e) => Self::error_to_outcome(&e),
                }
            })
            .await;

        Self::outcome_to_resolution(outcome, coalesced)
    }

    /// Idempotent Apple/Google refund & chargeback clawback triggered by Server Notifications V2 / RTDN.
    /// Deducts the refunded K-Ching; if balance falls negative, freezes the account (`AccountStatus::Frozen`)
    /// and evicts active live sessions (`CloseFrame 4001`) until reconciled.
    pub async fn settle_iap_refund_clawback(
        &self,
        fabric: &HeavensGameFabric,
        platform: IapPlatform,
        store_tx_id: &str,
        reason: &str,
    ) -> Result<Value, ServerError> {
        let orig_tx_id = format!("iap:{}:{}", platform.as_str(), store_tx_id);
        let refund_tx_id = format!("iap_refund:{}:{}", platform.as_str(), store_tx_id);
        if let Some(existing) = fabric.ledger().find_tx_outcome(&refund_tx_id) {
            return Ok(existing.response_body);
        }
        let Some(orig) = fabric.ledger().find_tx_outcome(&orig_tx_id) else {
            return Ok(json!({
                "ok": true,
                "clawed_back": false,
                "reason": "original_tx_not_found",
                "store_tx_id": store_tx_id,
            }));
        };
        let granted_kc = orig
            .response_body
            .get("total_kching_granted")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let account_id = orig.account_id.clone();

        let _acc_lock = fabric.lock_account(&account_id);
        let mut profile = fabric.ledger().get_or_init_profile(&account_id)?;
        profile.kching_balance -= granted_kc;
        if let Some(cs_obj) = profile.cashshop_json.as_object_mut() {
            cs_obj.insert("walletKc".to_string(), json!(profile.kching_balance));
        }
        let frozen = profile.kching_balance < 0;
        let now = Utc::now().to_rfc3339();
        let payload_sha256 = sha256_hex(format!("refund|{orig_tx_id}|{granted_kc}").as_bytes());
        let receipt_hash = sha256_hex(format!("refund_rcpt|{refund_tx_id}|{now}").as_bytes());
        let response_body = json!({
            "ok": true,
            "clawed_back": true,
            "refund_tx_id": refund_tx_id,
            "original_tx_id": orig_tx_id,
            "account_id": account_id,
            "deducted_kc": granted_kc,
            "kching_balance": profile.kching_balance,
            "account_frozen": frozen,
            "reason": reason,
        });

        let durable_outcome = DurableTxOutcome {
            tx_id: refund_tx_id,
            account_id: account_id.clone(),
            scope: "iap_refund".to_string(),
            payload_sha256,
            status: SettlementStatus::Finalized,
            status_code: 200,
            response_body: response_body.clone(),
            wal_seq: 0,
            receipt_hash,
            created_at: now.clone(),
            finalized_at: now,
        };
        let _ = fabric
            .ledger()
            .commit_profile_with_tx_outcome(profile, durable_outcome)?;

        if frozen {
            let _ = fabric.contain_account(
                &account_id,
                AccountStatus::Frozen,
                Some(format!("iap_refund_negative_balance:{reason}")),
                "iap_webhook",
            );
        }
        Ok(response_body)
    }

    /// Generates an end-to-end knowledge & finality reconciliation audit report.
    pub fn generate_finality_audit(&self, fabric: &HeavensGameFabric) -> FinalityAuditReport {
        let (_, _, wal_seq, _) = fabric.ledger().wal_telemetry();
        let wal_generation = fabric.ledger().wal_generation();
        let outcomes = fabric.ledger().list_tx_outcomes(10_000);
        let (_, uncertain_holds) = fabric.workload().coordinator().counts();
        let (audit_chain_valid, audit_events_count, latest_audit_hash) =
            fabric.workload().coordinator().verify_audit_chain();

        let mut anomalies = Vec::new();
        if !audit_chain_valid {
            anomalies.push("endpoint_work_audit_hash_chain_invalid".to_string());
        }
        for tx in &outcomes {
            if tx.receipt_hash.len() != 64 {
                anomalies.push(format!("tx '{}' has invalid receipt_hash length", tx.tx_id));
            }
            if tx.payload_sha256.len() != 64 {
                anomalies.push(format!(
                    "tx '{}' has invalid payload_sha256 length",
                    tx.tx_id
                ));
            }
            if wal_seq > 0 && tx.wal_seq > wal_seq {
                anomalies.push(format!(
                    "tx '{}' wal_seq {} exceeds ledger wal_seq {}",
                    tx.tx_id, tx.wal_seq, wal_seq
                ));
            }
        }

        let (bridged_accounts, knc_tunnels, udp_tunnels) = fabric.session_bridge().counts();

        FinalityAuditReport {
            verified: anomalies.is_empty() && audit_chain_valid && uncertain_holds == 0,
            total_finalized_txs: outcomes.len(),
            uncertain_holds,
            audit_chain_valid,
            audit_events_count,
            latest_audit_hash,
            wal_seq,
            wal_generation,
            active_sessions_bridged: bridged_accounts,
            active_knc_tunnels: knc_tunnels,
            active_udp_tunnels: udp_tunnels,
            duplicate_work_coalesced_total: fabric
                .workload()
                .coordinator()
                .duplicate_work_coalesced_total(),
            cross_restart_replays_total: self.cross_restart_replays_total(),
            payload_mismatch_blocks_total: self.payload_mismatch_blocks_total(),
            anomalies,
        }
    }
}
