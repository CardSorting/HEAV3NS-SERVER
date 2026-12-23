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
use crate::domain::settlement::{DurableTxOutcome, FinalityAuditReport, SettlementStatus};
use crate::domain::types::Principal;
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

    /// Server-authoritative Cash Shop settlement with durable WAL finality and `AsyncSingleFlight` coalescing.
    pub async fn settle_cashshop_purchase(
        &self,
        fabric: &HeavensGameFabric,
        principal: &Principal,
        item_id: &str,
        price_kc: i64,
        quantity: u32,
        idempotency_key: Option<&str>,
    ) -> Result<SettlementResolution, ServerError> {
        let trimmed_item = item_id.trim();
        if trimmed_item.is_empty() || trimmed_item.len() > 128 {
            return Err(ServerError::Validation(
                "item_id must be 1..=128 characters.".to_string(),
            ));
        }
        if !(0..=10_000_000).contains(&price_kc) {
            return Err(ServerError::Validation(
                "price_kc out of allowed bounds.".to_string(),
            ));
        }
        let qty = quantity.clamp(1, 50);
        let payload_sha256 = sha256_hex(
            format!(
                "cashshop_purchase|{}|{}|{}|{}",
                principal.account_id, trimmed_item, price_kc, qty
            )
            .as_bytes(),
        );
        let tx_id =
            Self::resolve_tx_id("cashshop_purchase", &principal.account_id, idempotency_key);

        if let Some(replayed) = self.check_durable_replay(fabric, &tx_id, &payload_sha256)? {
            return Ok(replayed);
        }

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

                let total_cost = price_kc.saturating_mul(i64::from(qty));
                if profile.kching_balance < total_cost {
                    return SingleFlightOutcome::Error {
                        status_code: 400,
                        code: "validation_error".to_string(),
                        message: "Insufficient K-Ching balance.".to_string(),
                    };
                }

                profile.kching_balance -= total_cost;
                let now = Utc::now().to_rfc3339();
                // Keep cashshop_json walletKc and locker reconciled with authoritative K-Ching balance
                if let Some(cs_obj) = profile.cashshop_json.as_object_mut() {
                    cs_obj.insert("walletKc".to_string(), json!(profile.kching_balance));
                    let locker = cs_obj
                        .entry("locker".to_string())
                        .or_insert_with(|| json!([]));
                    if let Some(arr) = locker.as_array_mut() {
                        arr.push(json!({
                            "tx_id": tx_id,
                            "item_id": trimmed_item,
                            "quantity": qty,
                            "spent_kc": total_cost,
                            "purchased_at": now,
                        }));
                    }
                }

                let next_rev = profile.revision.saturating_add(1);
                let receipt_hash = sha256_hex(
                    format!("cashshop|{tx_id}|{}|{payload_sha256}|{next_rev}", principal.account_id)
                        .as_bytes(),
                );
                let response_body = json!({
                    "ok": true,
                    "tx_id": tx_id,
                    "receipt_hash": receipt_hash,
                    "deduplicated": false,
                    "item_id": trimmed_item,
                    "quantity": qty,
                    "spent_kc": total_cost,
                    "kching_balance": profile.kching_balance,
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

                let is_limited = trimmed_banner.contains("limited") || trimmed_banner.contains("event");
                let ticket_field = if is_limited {
                    "limitedVouchers"
                } else {
                    "standardTickets"
                };

                let wallet = profile
                    .economy_json
                    .as_object_mut()
                    .and_then(|o| o.get_mut("wallet"))
                    .and_then(|w| w.as_object_mut());
                let Some(wallet_obj) = wallet else {
                    return SingleFlightOutcome::Error {
                        status_code: 500,
                        code: "internal_error".to_string(),
                        message: "Economy wallet missing from profile.".to_string(),
                    };
                };

                let tickets = wallet_obj
                    .get(ticket_field)
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                let astrals = wallet_obj
                    .get("astrals")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);

                let needed = i64::from(count);
                let tickets_used = tickets.min(needed);
                let shortfall = needed - tickets_used;
                let astrals_needed = shortfall * 160;
                if astrals < astrals_needed {
                    return SingleFlightOutcome::Error {
                        status_code: 400,
                        code: "validation_error".to_string(),
                        message: format!(
                            "Insufficient wish currency (need {astrals_needed} Astrals after {tickets_used} tickets)."
                        ),
                    };
                }

                let new_tickets = tickets - tickets_used;
                let new_astrals = astrals - astrals_needed;
                let mut stardust = wallet_obj
                    .get("radiantStardust")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);

                wallet_obj.insert(ticket_field.to_string(), json!(new_tickets));
                wallet_obj.insert("astrals".to_string(), json!(new_astrals));

                // Deterministic server-authoritative pity rolls
                let pity_root = profile
                    .economy_json
                    .as_object_mut()
                    .expect("economy object")
                    .entry("pity".to_string())
                    .or_insert_with(|| json!({}));
                let banner_pity = pity_root
                    .as_object_mut()
                    .expect("pity object")
                    .entry(trimmed_banner.to_string())
                    .or_insert_with(|| json!({ "fiveStarPity": 0, "fourStarPity": 0 }));
                let mut five_pity = banner_pity
                    .get("fiveStarPity")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let mut four_pity = banner_pity
                    .get("fourStarPity")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);

                let mut drops = Vec::with_capacity(count as usize);
                for idx in 0..count {
                    five_pity += 1;
                    four_pity += 1;
                    let seed_hex = sha256_hex(
                        format!("{tx_id}|{}|{idx}|{five_pity}|{four_pity}", profile.revision)
                            .as_bytes(),
                    );
                    let roll_bucket = u32::from_str_radix(&seed_hex[..4], 16).unwrap_or(0) % 1000;
                    let rarity = if five_pity >= 90 || roll_bucket < 12 {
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
                }
                if let Some(w_obj) = profile
                    .economy_json
                    .as_object_mut()
                    .and_then(|o| o.get_mut("wallet"))
                    .and_then(|w| w.as_object_mut())
                {
                    w_obj.insert("radiantStardust".to_string(), json!(stardust));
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
                        ticket_field: new_tickets,
                        "radiantStardust": stardust,
                    },
                    "pity": {
                        "fiveStarPity": five_pity,
                        "fourStarPity": four_pity,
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
