// [LAYER: CORE]
//! Economic Containment & Deterministic Fair Settlement Admission (`ADR-0011`, `ADR-0012`, `PB-008`).
//! - Emergency kill-switches + optimistic `expected_revision` CAS updates (persisted in WAL)
//! - Anti-monopoly Fair Reserve (`25%` of `global_max` reserved for quiet accounts `< 2` active slots)
//! - Strictly bounded per-account Round-Robin async wait queue (`max_global = 64`, `max_per_acc = 4`)
//! - Zero-leak RAII `Drop` guards on both permits (`permits_acquired == permits_released`) and waiters
//!   (`waiters_entered == waiters_exited`)
//! - Deterministic saturation-aware desynchronized `Retry-After` (`2..=10s`, `>= 3` buckets at 100%).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use tokio::sync::Notify;

use crate::domain::economics::{EconomicContainmentPolicy, GameCostCenterKind};
use crate::domain::error::ServerError;

const MAX_WAIT_QUEUE_GLOBAL: usize = 64;
const MAX_WAIT_QUEUE_PER_ACCOUNT: usize = 4;

/// Computes deterministic saturation-aware desynchronized `Retry-After` (`2..=10s`) with `2s`
/// top-end jitter headroom (`8s`/`9s`/`10s` at 100% saturation) + `retry_jitter_ms` (`0..=900ms`)
/// so rejected callers never synchronize into lockstep retry storms (`ADR-0012`).
pub fn compute_desynchronized_retry_after(saturation_ratio: f64, seed_key: &str) -> (u64, u64) {
    let clamped = saturation_ratio.clamp(0.0, 1.0);
    // FNV-1a 64-bit deterministic hash over caller/request key
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in seed_key.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    // Base scales 2..=8s so +0..=2s jitter yields 8s/9s/10s at 100% saturation (>=3 distinct buckets)
    let base_secs = 2 + (clamped * 6.0).round() as u64;
    let bucket_offset = hash % 3; // 0, 1, or 2
    let retry_after_secs = (base_secs + bucket_offset).clamp(2, 10);
    let retry_jitter_ms = (hash >> 8) % 901;
    (retry_after_secs, retry_jitter_ms)
}

#[derive(Default)]
struct SlotTracker {
    global_in_flight: HashMap<GameCostCenterKind, usize>,
    per_account_in_flight: HashMap<(GameCostCenterKind, String), usize>,
    wait_queue_global: usize,
    wait_queue_per_account: HashMap<(GameCostCenterKind, String), usize>,
    rr_accounts: HashMap<GameCostCenterKind, VecDeque<String>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct EconomicContainmentSnapshot {
    pub enforcement_scope: &'static str,
    pub policy: EconomicContainmentPolicy,
    pub permits_acquired: u64,
    pub permits_released: u64,
    pub waiters_entered: u64,
    pub waiters_exited: u64,
    pub active_waiters: usize,
    pub fair_reserve_grants: u64,
    pub kill_switch_blocks: u64,
    pub capacity_blocks: u64,
}

pub struct EconomicContainmentController {
    policy: RwLock<EconomicContainmentPolicy>,
    slots: Arc<Mutex<SlotTracker>>,
    slot_notify: Arc<Notify>,
    permits_acquired: Arc<AtomicU64>,
    permits_released: Arc<AtomicU64>,
    waiters_entered: Arc<AtomicU64>,
    waiters_exited: Arc<AtomicU64>,
    fair_reserve_grants: AtomicU64,
    kill_switch_blocks: AtomicU64,
    capacity_blocks: AtomicU64,
}

impl Default for EconomicContainmentController {
    fn default() -> Self {
        Self::new()
    }
}

impl EconomicContainmentController {
    pub fn new() -> Self {
        Self {
            policy: RwLock::new(EconomicContainmentPolicy::default()),
            slots: Arc::new(Mutex::new(SlotTracker::default())),
            slot_notify: Arc::new(Notify::new()),
            permits_acquired: Arc::new(AtomicU64::new(0)),
            permits_released: Arc::new(AtomicU64::new(0)),
            waiters_entered: Arc::new(AtomicU64::new(0)),
            waiters_exited: Arc::new(AtomicU64::new(0)),
            fair_reserve_grants: AtomicU64::new(0),
            kill_switch_blocks: AtomicU64::new(0),
            capacity_blocks: AtomicU64::new(0),
        }
    }

    pub fn policy(&self) -> EconomicContainmentPolicy {
        self.policy.read().clone()
    }

    /// Hydrate persisted policy from durable ledger on boot.
    pub fn hydrate_policy(&self, policy: EconomicContainmentPolicy) {
        *self.policy.write() = policy;
    }

    /// Optimistic CAS update rejecting stale `expected_revision` (`409 Conflict`).
    pub fn update_policy_cas(
        &self,
        expected_revision: u64,
        mut next: EconomicContainmentPolicy,
        actor: &str,
    ) -> Result<EconomicContainmentPolicy, ServerError> {
        let mut cur = self.policy.write();
        if cur.revision != expected_revision {
            return Err(ServerError::Conflict(format!(
                "economic containment revision conflict (expected {}, current {})",
                expected_revision, cur.revision
            )));
        }
        next.revision = cur.revision.saturating_add(1);
        next.updated_by = actor.to_string();
        next.updated_at = Utc::now().to_rfc3339();
        *cur = next.clone();
        Ok(next)
    }

    pub fn check_registration_allowed(&self) -> Result<(), ServerError> {
        if !self.policy.read().registration_enabled {
            self.kill_switch_blocks.fetch_add(1, Ordering::Relaxed);
            return Err(ServerError::Unavailable(
                "new account registrations are temporarily paused by containment policy"
                    .to_string(),
            ));
        }
        Ok(())
    }

    pub fn check_matchmaking_allowed(&self) -> Result<(), ServerError> {
        if !self.policy.read().matchmaking_enabled {
            self.kill_switch_blocks.fetch_add(1, Ordering::Relaxed);
            return Err(ServerError::Unavailable(
                "matchmaking queues are temporarily paused by containment policy".to_string(),
            ));
        }
        Ok(())
    }

    fn bounds_for(&self, cost_center: GameCostCenterKind) -> (bool, usize, usize) {
        let pol = self.policy.read().clone();
        match cost_center {
            GameCostCenterKind::CashShopSettlement => (
                pol.cashshop_enabled,
                pol.global_max_cashshop.max(1),
                pol.per_account_max_cashshop.max(1),
            ),
            GameCostCenterKind::GachaWishRoll => (
                pol.gacha_wish_enabled,
                pol.global_max_gacha.max(1),
                pol.per_account_max_gacha.max(1),
            ),
            GameCostCenterKind::ProfileSyncWrite
            | GameCostCenterKind::KncHandshake
            | GameCostCenterKind::AssetCdnRead => (true, 256, 16),
        }
    }

    /// Evaluates immediate admission with `ADR-0012` anti-monopoly fair reserve:
    /// reserves `25%` of `global_max` once `g >= global_max - reserve` for quiet accounts (`a < 2`).
    fn try_claim_slot_locked(
        &self,
        tracker: &mut SlotTracker,
        cost_center: GameCostCenterKind,
        account_id: &str,
        global_max: usize,
        per_acc_max: usize,
    ) -> Result<EconomicPermit, (usize, usize)> {
        let g = *tracker.global_in_flight.get(&cost_center).unwrap_or(&0);
        let key = (cost_center, account_id.to_string());
        let a = *tracker.per_account_in_flight.get(&key).unwrap_or(&0);

        if g >= global_max || a >= per_acc_max {
            return Err((g, a));
        }

        // Anti-monopoly Fair Reserve (`ADR-0012`):
        // When `global_max >= 4`, reserve 25% of slots for quiet accounts (< 2 active slots)
        let fair_reserve = if global_max >= 4 {
            (global_max / 4).max(1)
        } else {
            0
        };
        let regular_ceiling = global_max.saturating_sub(fair_reserve);
        if fair_reserve > 0 && g >= regular_ceiling {
            if a >= 2 {
                // Noisy account denied access to the quiet-account fair reserve
                return Err((g, a));
            }
            self.fair_reserve_grants.fetch_add(1, Ordering::Relaxed);
        }

        *tracker.global_in_flight.entry(cost_center).or_insert(0) += 1;
        *tracker.per_account_in_flight.entry(key).or_insert(0) += 1;
        self.permits_acquired.fetch_add(1, Ordering::Relaxed);

        Ok(EconomicPermit {
            slots: Arc::clone(&self.slots),
            slot_notify: Arc::clone(&self.slot_notify),
            permits_released: Arc::clone(&self.permits_released),
            cost_center,
            account_id: account_id.to_string(),
        })
    }

    /// Synchronous immediate permit attempt (respecting kill-switch + anti-monopoly fair reserve).
    pub fn try_acquire_permit(
        &self,
        cost_center: GameCostCenterKind,
        account_id: &str,
    ) -> Result<EconomicPermit, ServerError> {
        let (enabled, global_max, per_acc_max) = self.bounds_for(cost_center);
        if !enabled {
            self.kill_switch_blocks.fetch_add(1, Ordering::Relaxed);
            return Err(ServerError::Unavailable(format!(
                "cost center '{}' is paused by economic containment kill-switch",
                cost_center.as_str()
            )));
        }
        let mut tracker = self.slots.lock();
        match self.try_claim_slot_locked(
            &mut tracker,
            cost_center,
            account_id,
            global_max,
            per_acc_max,
        ) {
            Ok(permit) => Ok(permit),
            Err((g, a)) => {
                self.capacity_blocks.fetch_add(1, Ordering::Relaxed);
                Err(ServerError::Unavailable(format!(
                    "cost center '{}' at fair capacity limit ({g}/{global_max}, account {a}/{per_acc_max})",
                    cost_center.as_str()
                )))
            }
        }
    }

    /// `ADR-0012` Fair Async Admission:
    /// 1. Attempts immediate claim (including quiet-account fair reserve).
    /// 2. If full, enters bounded per-account round-robin wait queue (`max_global=64`, `max_per_acc=4`,
    ///    `max_wait_ms <= 1500ms`) guarded by RAII `WaiterGuard` so cancellation/timeout leaks zero waiters.
    pub async fn try_acquire_permit_fair(
        &self,
        cost_center: GameCostCenterKind,
        account_id: &str,
        max_wait_ms: u64,
    ) -> Result<EconomicPermit, ServerError> {
        let (enabled, global_max, per_acc_max) = self.bounds_for(cost_center);
        if !enabled {
            self.kill_switch_blocks.fetch_add(1, Ordering::Relaxed);
            return Err(ServerError::Unavailable(format!(
                "cost center '{}' is paused by economic containment kill-switch",
                cost_center.as_str()
            )));
        }

        // Fast-path immediate claim
        {
            let mut tracker = self.slots.lock();
            if let Ok(permit) = self.try_claim_slot_locked(
                &mut tracker,
                cost_center,
                account_id,
                global_max,
                per_acc_max,
            ) {
                return Ok(permit);
            }
            let key = (cost_center, account_id.to_string());
            let acc_q = *tracker.wait_queue_per_account.get(&key).unwrap_or(&0);
            if max_wait_ms == 0
                || tracker.wait_queue_global >= MAX_WAIT_QUEUE_GLOBAL
                || acc_q >= MAX_WAIT_QUEUE_PER_ACCOUNT
            {
                self.capacity_blocks.fetch_add(1, Ordering::Relaxed);
                return Err(ServerError::Unavailable(format!(
                    "cost center '{}' fair wait queue full (global={}/{MAX_WAIT_QUEUE_GLOBAL}, account={acc_q}/{MAX_WAIT_QUEUE_PER_ACCOUNT})",
                    cost_center.as_str(),
                    tracker.wait_queue_global
                )));
            }
            tracker.wait_queue_global += 1;
            *tracker.wait_queue_per_account.entry(key).or_insert(0) += 1;
            let rr = tracker.rr_accounts.entry(cost_center).or_default();
            if !rr.iter().any(|a| a == account_id) {
                rr.push_back(account_id.to_string());
            }
            self.waiters_entered.fetch_add(1, Ordering::Relaxed);
        }

        let _waiter_guard = WaiterGuard {
            slots: Arc::clone(&self.slots),
            waiters_exited: Arc::clone(&self.waiters_exited),
            cost_center,
            account_id: account_id.to_string(),
        };

        let deadline = Instant::now() + Duration::from_millis(max_wait_ms.min(1_500));
        loop {
            let notified = self.slot_notify.notified();
            {
                let (still_enabled, g_max, a_max) = self.bounds_for(cost_center);
                if !still_enabled {
                    self.kill_switch_blocks.fetch_add(1, Ordering::Relaxed);
                    return Err(ServerError::Unavailable(format!(
                        "cost center '{}' paused by kill-switch while waiting",
                        cost_center.as_str()
                    )));
                }
                let mut tracker = self.slots.lock();
                // Round-robin fairness: rotate queue when front account claims a slot
                let is_rr_turn = tracker
                    .rr_accounts
                    .get(&cost_center)
                    .and_then(|q| q.front())
                    .map(|front| front == account_id)
                    .unwrap_or(true);
                let a_active = *tracker
                    .per_account_in_flight
                    .get(&(cost_center, account_id.to_string()))
                    .unwrap_or(&0);
                // Quiet accounts (< 2 active) or current round-robin turn may claim immediately
                if is_rr_turn || a_active < 2 {
                    if let Ok(permit) = self.try_claim_slot_locked(
                        &mut tracker,
                        cost_center,
                        account_id,
                        g_max,
                        a_max,
                    ) {
                        if let Some(rr) = tracker.rr_accounts.get_mut(&cost_center) {
                            if rr.front().map(|s| s.as_str()) == Some(account_id) {
                                if let Some(front) = rr.pop_front() {
                                    rr.push_back(front);
                                }
                            }
                        }
                        return Ok(permit);
                    }
                }
            }

            let now = Instant::now();
            if now >= deadline {
                self.capacity_blocks.fetch_add(1, Ordering::Relaxed);
                return Err(ServerError::Unavailable(format!(
                    "cost center '{}' fair admission wait timed out after {}ms",
                    cost_center.as_str(),
                    max_wait_ms.min(1_500)
                )));
            }
            let remaining = (deadline - now).min(Duration::from_millis(50));
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }

    pub fn snapshot(&self) -> EconomicContainmentSnapshot {
        let active_waiters = self.slots.lock().wait_queue_global;
        EconomicContainmentSnapshot {
            enforcement_scope: "process_local_per_replica",
            policy: self.policy.read().clone(),
            permits_acquired: self.permits_acquired.load(Ordering::Relaxed),
            permits_released: self.permits_released.load(Ordering::Relaxed),
            waiters_entered: self.waiters_entered.load(Ordering::Relaxed),
            waiters_exited: self.waiters_exited.load(Ordering::Relaxed),
            active_waiters,
            fair_reserve_grants: self.fair_reserve_grants.load(Ordering::Relaxed),
            kill_switch_blocks: self.kill_switch_blocks.load(Ordering::Relaxed),
            capacity_blocks: self.capacity_blocks.load(Ordering::Relaxed),
        }
    }
}

struct WaiterGuard {
    slots: Arc<Mutex<SlotTracker>>,
    waiters_exited: Arc<AtomicU64>,
    cost_center: GameCostCenterKind,
    account_id: String,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        let mut tracker = self.slots.lock();
        tracker.wait_queue_global = tracker.wait_queue_global.saturating_sub(1);
        let key = (self.cost_center, self.account_id.clone());
        let empty = if let Some(c) = tracker.wait_queue_per_account.get_mut(&key) {
            *c = c.saturating_sub(1);
            *c == 0
        } else {
            false
        };
        if empty {
            tracker.wait_queue_per_account.remove(&key);
            if let Some(rr) = tracker.rr_accounts.get_mut(&self.cost_center) {
                rr.retain(|a| a != &self.account_id);
            }
        }
        self.waiters_exited.fetch_add(1, Ordering::Relaxed);
    }
}

pub struct EconomicPermit {
    slots: Arc<Mutex<SlotTracker>>,
    slot_notify: Arc<Notify>,
    permits_released: Arc<AtomicU64>,
    cost_center: GameCostCenterKind,
    account_id: String,
}

impl Drop for EconomicPermit {
    fn drop(&mut self) {
        {
            let mut tracker = self.slots.lock();
            if let Some(g) = tracker.global_in_flight.get_mut(&self.cost_center) {
                *g = g.saturating_sub(1);
            }
            let key = (self.cost_center, self.account_id.clone());
            let remove = if let Some(a) = tracker.per_account_in_flight.get_mut(&key) {
                *a = a.saturating_sub(1);
                *a == 0
            } else {
                false
            };
            if remove {
                tracker.per_account_in_flight.remove(&key);
            }
        }
        self.permits_released.fetch_add(1, Ordering::Relaxed);
        self.slot_notify.notify_waiters();
    }
}
