// [LAYER: CORE]
//! Adaptive 9-Lane Workload Bulkhead (`LaneBulkhead`) + Fenced `EndpointWorkCoordinator` (`ADR-0015`).
//! Features Netflix Gradient2 + AIMD concurrency adaptation, Hystrix Closed/Open/HalfOpen circuit
//! breakers, `Streaming` RTT exemption, monotonic `(generation, fencing_token)` receipt fencing,
//! `UncertainCompletion` barriers for `ExternalMutating` work, and SHA-256 hash-chained audit logs.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::{watch, Notify};

use crate::domain::error::ServerError;
use crate::domain::workload::{
    CircuitState, EndpointAuditRecord, EndpointWorkState, LaneSnapshot, SideEffectClass,
    WorkloadCoordinationOverview, WorkloadLane,
};
use crate::plumbing::crypto::sha256_hex;
use crate::plumbing::work_coordination_math::{
    compute_endpoint_audit_chain_hash, compute_gradient2_aimd_step, rolling_window_p95_ms,
    Gradient2AimdSignals,
};

const MAX_VERIFIED_RECEIPTS: usize = 2_048;
const RECEIPT_TTL_MS: i64 = 15 * 60 * 1_000;
const MAX_AUDIT_EVENTS: usize = 512;
const CIRCUIT_OPEN_COOLDOWN_MS: i64 = 10_000;
const CIRCUIT_FAILURE_THRESHOLD: u32 = 5;

struct LaneAdaptiveState {
    rtt_samples: VecDeque<u64>,
    outcomes: VecDeque<bool>,
    baseline_rtt_ms: u64,
    clean_completions: u32,
    throttle_events: u32,
    consecutive_failures: u32,
    circuit_state: CircuitState,
    circuit_opened_at_ms: i64,
    last_increase_at_ms: i64,
    last_adjust_reason: &'static str,
}

impl Default for LaneAdaptiveState {
    fn default() -> Self {
        Self {
            rtt_samples: VecDeque::with_capacity(64),
            outcomes: VecDeque::with_capacity(32),
            baseline_rtt_ms: 0,
            clean_completions: 0,
            throttle_events: 0,
            consecutive_failures: 0,
            circuit_state: CircuitState::Closed,
            circuit_opened_at_ms: 0,
            last_increase_at_ms: 0,
            last_adjust_reason: "steady_state",
        }
    }
}

pub struct LaneBulkhead {
    lane: WorkloadLane,
    min_limit: usize,
    max_limit: usize,
    current_limit: AtomicUsize,
    in_flight: AtomicUsize,
    queued_waiters: AtomicUsize,
    accepted_total: AtomicU64,
    rejected_total: AtomicU64,
    failures_total: AtomicU64,
    half_open_probe_active: AtomicBool,
    notify: Notify,
    adaptive: Mutex<LaneAdaptiveState>,
}

impl LaneBulkhead {
    pub fn new(lane: WorkloadLane) -> Arc<Self> {
        let (min_l, init_l, max_l) = lane.default_bounds();
        Arc::new(Self {
            lane,
            min_limit: min_l,
            max_limit: max_l,
            current_limit: AtomicUsize::new(init_l),
            in_flight: AtomicUsize::new(0),
            queued_waiters: AtomicUsize::new(0),
            accepted_total: AtomicU64::new(0),
            rejected_total: AtomicU64::new(0),
            failures_total: AtomicU64::new(0),
            half_open_probe_active: AtomicBool::new(false),
            notify: Notify::new(),
            adaptive: Mutex::new(LaneAdaptiveState::default()),
        })
    }

    pub fn lane(&self) -> WorkloadLane {
        self.lane
    }

    pub fn current_limit(&self) -> usize {
        self.current_limit.load(Ordering::Acquire)
    }

    pub fn circuit_state(&self) -> CircuitState {
        self.adaptive.lock().circuit_state
    }

    pub async fn try_acquire(self: &Arc<Self>, wait_ms: u64) -> Result<LanePermit, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut is_half_open_probe = false;
        {
            let mut st = self.adaptive.lock();
            match st.circuit_state {
                CircuitState::Open => {
                    if now_ms - st.circuit_opened_at_ms >= CIRCUIT_OPEN_COOLDOWN_MS {
                        if !self.half_open_probe_active.swap(true, Ordering::AcqRel) {
                            st.circuit_state = CircuitState::HalfOpen;
                            is_half_open_probe = true;
                        } else {
                            self.rejected_total.fetch_add(1, Ordering::Relaxed);
                            return Err(ServerError::Unavailable(format!(
                                "lane '{}' circuit half-open probe in flight",
                                self.lane.as_str()
                            )));
                        }
                    } else {
                        self.rejected_total.fetch_add(1, Ordering::Relaxed);
                        return Err(ServerError::Unavailable(format!(
                            "lane '{}' circuit breaker open",
                            self.lane.as_str()
                        )));
                    }
                }
                CircuitState::HalfOpen => {
                    if self.half_open_probe_active.swap(true, Ordering::AcqRel) {
                        self.rejected_total.fetch_add(1, Ordering::Relaxed);
                        return Err(ServerError::Unavailable(format!(
                            "lane '{}' circuit half-open probe in flight",
                            self.lane.as_str()
                        )));
                    }
                    is_half_open_probe = true;
                }
                CircuitState::Closed => {}
            }
        }

        let deadline = Instant::now() + Duration::from_millis(wait_ms.max(1));
        loop {
            let limit = self.current_limit.load(Ordering::Acquire);
            let cur = self.in_flight.load(Ordering::Acquire);
            if cur < limit {
                if self
                    .in_flight
                    .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    self.accepted_total.fetch_add(1, Ordering::Relaxed);
                    return Ok(LanePermit {
                        bulkhead: Arc::clone(self),
                        started: Instant::now(),
                        is_half_open_probe,
                        recorded: false,
                    });
                }
                continue;
            }
            if Instant::now() >= deadline {
                if is_half_open_probe {
                    self.half_open_probe_active.store(false, Ordering::Release);
                }
                self.rejected_total.fetch_add(1, Ordering::Relaxed);
                return Err(ServerError::Unavailable(format!(
                    "lane '{}' saturated ({cur}/{limit})",
                    self.lane.as_str()
                )));
            }
            self.queued_waiters.fetch_add(1, Ordering::AcqRel);
            let remaining = deadline.saturating_duration_since(Instant::now());
            let _ = tokio::time::timeout(remaining, self.notify.notified()).await;
            self.queued_waiters.fetch_sub(1, Ordering::AcqRel);
        }
    }

    pub fn record_outcome(
        &self,
        rtt_ms: u64,
        is_server_failure: bool,
        is_throttled: bool,
        is_half_open_probe: bool,
    ) {
        let now_ms = Utc::now().timestamp_millis();
        let mut st = self.adaptive.lock();

        if is_half_open_probe {
            self.half_open_probe_active.store(false, Ordering::Release);
            if is_server_failure || is_throttled {
                st.circuit_state = CircuitState::Open;
                st.circuit_opened_at_ms = now_ms;
            } else {
                st.circuit_state = CircuitState::Closed;
                st.consecutive_failures = 0;
            }
        }

        if is_server_failure {
            self.failures_total.fetch_add(1, Ordering::Relaxed);
            st.consecutive_failures = st.consecutive_failures.saturating_add(1);
            st.clean_completions = 0;
            if st.consecutive_failures >= CIRCUIT_FAILURE_THRESHOLD
                && st.circuit_state == CircuitState::Closed
            {
                st.circuit_state = CircuitState::Open;
                st.circuit_opened_at_ms = now_ms;
            }
        } else {
            st.consecutive_failures = 0;
            st.clean_completions = st.clean_completions.saturating_add(1);
        }

        if is_throttled {
            st.throttle_events = st.throttle_events.saturating_add(1);
        }

        if st.outcomes.len() >= 32 {
            st.outcomes.pop_front();
        }
        st.outcomes.push_back(!is_server_failure);

        // ADR-0015 invariant: Streaming lane skips RTT sampling so long-lived sockets never distort Gradient2.
        let mut current_p95 = 0;
        if !self.lane.skips_rtt_sampling() {
            if st.rtt_samples.len() >= 64 {
                st.rtt_samples.pop_front();
            }
            st.rtt_samples.push_back(rtt_ms);
            if st.baseline_rtt_ms == 0 {
                st.baseline_rtt_ms = rtt_ms.max(1);
            } else if !is_server_failure {
                // Slow EMA baseline update
                st.baseline_rtt_ms = ((st.baseline_rtt_ms * 9) + rtt_ms).max(1) / 10;
            }
            current_p95 = rolling_window_p95_ms(&st.rtt_samples);
        }

        let failed_count = st.outcomes.iter().filter(|ok| !**ok).count();
        let failure_pct = if st.outcomes.is_empty() {
            0
        } else {
            ((failed_count * 100) / st.outcomes.len()) as u8
        };

        let cur_limit = self.current_limit.load(Ordering::Acquire);
        let decision = compute_gradient2_aimd_step(Gradient2AimdSignals {
            current_limit: cur_limit,
            min_limit: self.min_limit,
            max_limit: self.max_limit,
            observed_throttle_events: st.throttle_events,
            observed_failure_rate_pct: failure_pct,
            queued_waiters: self.queued_waiters.load(Ordering::Relaxed),
            baseline_rtt_ms: st.baseline_rtt_ms,
            current_p95_ms: current_p95,
            clean_completions_since_adjust: st.clean_completions,
            ms_since_last_increase: now_ms.saturating_sub(st.last_increase_at_ms) as u64,
            min_increase_dwell_ms: 500,
        });

        st.throttle_events = 0;
        if decision.next_limit != cur_limit {
            self.current_limit
                .store(decision.next_limit, Ordering::Release);
            st.last_adjust_reason = decision.reason;
            st.clean_completions = 0;
            if decision.next_limit > cur_limit {
                st.last_increase_at_ms = now_ms;
            }
        }
    }

    pub fn snapshot(&self) -> LaneSnapshot {
        let st = self.adaptive.lock();
        LaneSnapshot {
            lane: self.lane,
            current_limit: self.current_limit.load(Ordering::Relaxed),
            min_limit: self.min_limit,
            max_limit: self.max_limit,
            in_flight: self.in_flight.load(Ordering::Relaxed),
            queued_waiters: self.queued_waiters.load(Ordering::Relaxed),
            circuit_state: st.circuit_state,
            baseline_rtt_ms: st.baseline_rtt_ms,
            current_p95_ms: rolling_window_p95_ms(&st.rtt_samples),
            accepted_total: self.accepted_total.load(Ordering::Relaxed),
            rejected_total: self.rejected_total.load(Ordering::Relaxed),
            failures_total: self.failures_total.load(Ordering::Relaxed),
            last_adjust_reason: st.last_adjust_reason.to_string(),
        }
    }
}

pub struct LanePermit {
    bulkhead: Arc<LaneBulkhead>,
    started: Instant,
    is_half_open_probe: bool,
    recorded: bool,
}

impl LanePermit {
    pub fn lane(&self) -> WorkloadLane {
        self.bulkhead.lane()
    }

    pub fn current_limit(&self) -> usize {
        self.bulkhead.current_limit()
    }

    pub fn circuit_state(&self) -> CircuitState {
        self.bulkhead.circuit_state()
    }

    pub fn record_http_status(mut self, status_code: u16) {
        let is_throttled = status_code == 429;
        let is_server_failure = status_code >= 500;
        let rtt_ms = self.started.elapsed().as_millis() as u64;
        self.bulkhead.record_outcome(
            rtt_ms,
            is_server_failure,
            is_throttled,
            self.is_half_open_probe,
        );
        self.recorded = true;
    }
}

impl Drop for LanePermit {
    fn drop(&mut self) {
        if !self.recorded {
            let rtt_ms = self.started.elapsed().as_millis() as u64;
            self.bulkhead
                .record_outcome(rtt_ms, false, false, self.is_half_open_probe);
        }
        self.bulkhead.in_flight.fetch_sub(1, Ordering::AcqRel);
        self.bulkhead.notify.notify_one();
    }
}

#[derive(Debug, Clone)]
pub struct VerifiedWorkReceipt {
    pub work_key: String,
    pub generation: u64,
    pub fencing_token: u64,
    pub state: EndpointWorkState,
    pub status_code: u16,
    pub body: Value,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone)]
pub enum WorkClaimOutcome {
    Claimed {
        work_key: String,
        generation: u64,
        fencing_token: u64,
    },
    ReplayedVerified(VerifiedWorkReceipt),
    UncertainHold {
        work_key: String,
        generation: u64,
    },
}

struct WorkCoordinatorInner {
    receipts: HashMap<String, VerifiedWorkReceipt>,
    receipt_order: VecDeque<String>,
    next_fencing_token: u64,
    audit_seq: u64,
    latest_hash: String,
    audit_ring: VecDeque<EndpointAuditRecord>,
}

impl Default for WorkCoordinatorInner {
    fn default() -> Self {
        Self {
            receipts: HashMap::new(),
            receipt_order: VecDeque::new(),
            next_fencing_token: 1,
            audit_seq: 0,
            latest_hash: "0".repeat(64),
            audit_ring: VecDeque::with_capacity(MAX_AUDIT_EVENTS),
        }
    }
}

#[derive(Debug, Clone)]
pub enum SingleFlightOutcome {
    Success {
        status_code: u16,
        body: Value,
        receipt_hash: String,
    },
    Error {
        status_code: u16,
        code: String,
        message: String,
    },
    LeaderAborted,
}

type SingleFlightMap = HashMap<String, watch::Receiver<Option<SingleFlightOutcome>>>;

struct LeaderCleanupGuard {
    flights: Arc<Mutex<SingleFlightMap>>,
    key: String,
    tx: Option<watch::Sender<Option<SingleFlightOutcome>>>,
}

impl LeaderCleanupGuard {
    fn finish(mut self, outcome: SingleFlightOutcome) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(outcome));
        }
        self.flights.lock().remove(&self.key);
    }
}

impl Drop for LeaderCleanupGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(SingleFlightOutcome::LeaderAborted));
        }
        self.flights.lock().remove(&self.key);
    }
}

/// Fenced endpoint work coordinator with monotonic `(generation, fencing_token)`,
/// true `AsyncSingleFlight` in-flight coalescing (`watch` channel + panic-safe `LeaderCleanupGuard`),
/// `UncertainCompletion` barrier, and SHA-256 hash-chained audit ring.
pub struct EndpointWorkCoordinator {
    inner: Mutex<WorkCoordinatorInner>,
    in_flight: Arc<Mutex<SingleFlightMap>>,
    duplicate_work_coalesced_total: AtomicU64,
}

impl Default for EndpointWorkCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl EndpointWorkCoordinator {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(WorkCoordinatorInner::default()),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            duplicate_work_coalesced_total: AtomicU64::new(0),
        }
    }

    pub fn duplicate_work_coalesced_total(&self) -> u64 {
        self.duplicate_work_coalesced_total.load(Ordering::Relaxed)
    }

    /// Executes `exec` under true `AsyncSingleFlight` coalescing for `work_key`.
    /// Concurrent callers with the same `work_key` wait on the single leader's `watch` channel
    /// instead of launching duplicate/triple work. Returns `(outcome, was_coalesced_follower)`.
    pub async fn run_single_flight<F, Fut>(
        &self,
        lane: WorkloadLane,
        work_key: &str,
        exec: F,
    ) -> (SingleFlightOutcome, bool)
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = SingleFlightOutcome>,
    {
        enum FlightRole {
            Leader(LeaderCleanupGuard),
            Follower(watch::Receiver<Option<SingleFlightOutcome>>),
        }

        let role = {
            let mut flights = self.in_flight.lock();
            if let Some(rx) = flights.get(work_key) {
                self.duplicate_work_coalesced_total
                    .fetch_add(1, Ordering::Relaxed);
                FlightRole::Follower(rx.clone())
            } else {
                let (tx, rx) = watch::channel(None);
                flights.insert(work_key.to_string(), rx);
                FlightRole::Leader(LeaderCleanupGuard {
                    flights: Arc::clone(&self.in_flight),
                    key: work_key.to_string(),
                    tx: Some(tx),
                })
            }
        };

        match role {
            FlightRole::Follower(mut rx) => {
                {
                    let mut inner = self.inner.lock();
                    Self::append_audit_locked(
                        &mut inner,
                        lane.as_str(),
                        work_key,
                        "singleflight_coalesced",
                        "awaited_in_flight_leader",
                    );
                }
                loop {
                    if let Some(outcome) = rx.borrow().clone() {
                        return (outcome, true);
                    }
                    if rx.changed().await.is_err() {
                        return (SingleFlightOutcome::LeaderAborted, true);
                    }
                }
            }
            FlightRole::Leader(guard) => {
                let outcome = exec().await;
                guard.finish(outcome.clone());
                (outcome, false)
            }
        }
    }

    pub fn build_work_key(
        lane: WorkloadLane,
        scope: &str,
        caller_id: &str,
        idempotency_key: &str,
    ) -> String {
        let digest = sha256_hex(
            format!("{}:{scope}:{caller_id}:{idempotency_key}", lane.as_str()).as_bytes(),
        );
        format!("{}:{scope}:{}", lane.as_str(), &digest[..32])
    }

    fn append_audit_locked(
        inner: &mut WorkCoordinatorInner,
        lane: &str,
        work_key: &str,
        action: &str,
        detail: &str,
    ) -> String {
        inner.audit_seq = inner.audit_seq.saturating_add(1);
        let at_ms = Utc::now().timestamp_millis().max(0) as u64;
        let prev_hash = inner.latest_hash.clone();
        let hash = compute_endpoint_audit_chain_hash(
            &prev_hash,
            inner.audit_seq,
            at_ms,
            lane,
            work_key,
            action,
            detail,
        );
        let rec = EndpointAuditRecord {
            seq: inner.audit_seq,
            at_ms,
            lane: lane.to_string(),
            work_key: work_key.to_string(),
            action: action.to_string(),
            detail: detail.to_string(),
            prev_hash,
            hash: hash.clone(),
        };
        inner.latest_hash = hash.clone();
        inner.audit_ring.push_back(rec);
        while inner.audit_ring.len() > MAX_AUDIT_EVENTS {
            inner.audit_ring.pop_front();
        }
        hash
    }

    pub fn claim_or_replay(&self, lane: WorkloadLane, work_key: &str) -> WorkClaimOutcome {
        let now_ms = Utc::now().timestamp_millis();
        let mut inner = self.inner.lock();
        if let Some(existing) = inner.receipts.get(work_key).cloned() {
            if existing.expires_at_ms > now_ms {
                match existing.state {
                    EndpointWorkState::Verified => {
                        Self::append_audit_locked(
                            &mut inner,
                            lane.as_str(),
                            work_key,
                            "replay_verified",
                            &format!("gen={}", existing.generation),
                        );
                        return WorkClaimOutcome::ReplayedVerified(existing);
                    }
                    EndpointWorkState::UncertainCompletion => {
                        Self::append_audit_locked(
                            &mut inner,
                            lane.as_str(),
                            work_key,
                            "blocked_uncertain_retry",
                            &format!("gen={}", existing.generation),
                        );
                        return WorkClaimOutcome::UncertainHold {
                            work_key: work_key.to_string(),
                            generation: existing.generation,
                        };
                    }
                    EndpointWorkState::Running | EndpointWorkState::Failed => {}
                }
            }
        }
        let next_gen = inner
            .receipts
            .get(work_key)
            .map(|r| r.generation.saturating_add(1))
            .unwrap_or(1);
        let token = inner.next_fencing_token;
        inner.next_fencing_token = inner.next_fencing_token.saturating_add(1);
        let entry = VerifiedWorkReceipt {
            work_key: work_key.to_string(),
            generation: next_gen,
            fencing_token: token,
            state: EndpointWorkState::Running,
            status_code: 0,
            body: Value::Null,
            expires_at_ms: now_ms + RECEIPT_TTL_MS,
        };
        if !inner.receipts.contains_key(work_key) {
            inner.receipt_order.push_back(work_key.to_string());
        }
        inner.receipts.insert(work_key.to_string(), entry);
        while inner.receipts.len() > MAX_VERIFIED_RECEIPTS {
            if let Some(old_k) = inner.receipt_order.pop_front() {
                inner.receipts.remove(&old_k);
            }
        }
        Self::append_audit_locked(
            &mut inner,
            lane.as_str(),
            work_key,
            "claimed",
            &format!("gen={next_gen};fence={token}"),
        );
        WorkClaimOutcome::Claimed {
            work_key: work_key.to_string(),
            generation: next_gen,
            fencing_token: token,
        }
    }

    pub fn commit_verified(
        &self,
        lane: WorkloadLane,
        work_key: &str,
        generation: u64,
        fencing_token: u64,
        status_code: u16,
        body: Value,
    ) -> Result<String, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut inner = self.inner.lock();
        let cur = inner
            .receipts
            .get(work_key)
            .ok_or_else(|| ServerError::Conflict("work key missing on commit".to_string()))?;
        if cur.state == EndpointWorkState::Verified && cur.expires_at_ms > now_ms {
            return Err(ServerError::Conflict(
                "cannot overwrite an existing verified receipt".to_string(),
            ));
        }
        if cur.generation != generation || cur.fencing_token != fencing_token {
            return Err(ServerError::Conflict(
                "stale generation or fencing token rejected".to_string(),
            ));
        }
        let rec = VerifiedWorkReceipt {
            work_key: work_key.to_string(),
            generation,
            fencing_token,
            state: EndpointWorkState::Verified,
            status_code,
            body,
            expires_at_ms: now_ms + RECEIPT_TTL_MS,
        };
        inner.receipts.insert(work_key.to_string(), rec);
        let hash = Self::append_audit_locked(
            &mut inner,
            lane.as_str(),
            work_key,
            "commit_verified",
            &format!("gen={generation};fence={fencing_token};status={status_code}"),
        );
        Ok(hash)
    }

    pub fn mark_uncertain_on_timeout(
        &self,
        lane: WorkloadLane,
        side_effect: SideEffectClass,
        work_key: &str,
        generation: u64,
        fencing_token: u64,
    ) -> String {
        let now_ms = Utc::now().timestamp_millis();
        let mut inner = self.inner.lock();
        let next_state = if side_effect == SideEffectClass::ExternalMutating {
            EndpointWorkState::UncertainCompletion
        } else {
            EndpointWorkState::Failed
        };
        if let Some(cur) = inner.receipts.get_mut(work_key) {
            if cur.generation == generation && cur.fencing_token == fencing_token {
                cur.state = next_state;
                cur.expires_at_ms = now_ms + RECEIPT_TTL_MS;
            }
        }
        Self::append_audit_locked(
            &mut inner,
            lane.as_str(),
            work_key,
            if next_state == EndpointWorkState::UncertainCompletion {
                "uncertain_completion_hold"
            } else {
                "failed_timeout"
            },
            &format!("gen={generation};fence={fencing_token}"),
        )
    }

    pub fn reconcile_uncertain(
        &self,
        work_key: &str,
        resolved_status: u16,
        resolved_body: Value,
        actor: &str,
    ) -> Result<String, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut inner = self.inner.lock();
        let cur = inner
            .receipts
            .get_mut(work_key)
            .ok_or_else(|| ServerError::NotFound(format!("work key '{work_key}' not found")))?;
        if cur.state != EndpointWorkState::UncertainCompletion {
            return Err(ServerError::Conflict(
                "work key is not in UncertainCompletion state".to_string(),
            ));
        }
        cur.state = EndpointWorkState::Verified;
        cur.status_code = resolved_status;
        cur.body = resolved_body;
        cur.expires_at_ms = now_ms + RECEIPT_TTL_MS;
        let hash = Self::append_audit_locked(
            &mut inner,
            "control_plane",
            work_key,
            "reconcile_uncertain",
            &format!("actor={actor};status={resolved_status}"),
        );
        Ok(hash)
    }

    pub fn verify_audit_chain(&self) -> (bool, usize, String) {
        let inner = self.inner.lock();
        let mut prev: Option<String> = None;
        for rec in &inner.audit_ring {
            if let Some(ref expected_prev) = prev {
                if &rec.prev_hash != expected_prev {
                    return (false, inner.audit_ring.len(), inner.latest_hash.clone());
                }
            }
            let recomputed = compute_endpoint_audit_chain_hash(
                &rec.prev_hash,
                rec.seq,
                rec.at_ms,
                &rec.lane,
                &rec.work_key,
                &rec.action,
                &rec.detail,
            );
            if recomputed != rec.hash {
                return (false, inner.audit_ring.len(), inner.latest_hash.clone());
            }
            prev = Some(rec.hash.clone());
        }
        (true, inner.audit_ring.len(), inner.latest_hash.clone())
    }

    pub fn sweep_expired_receipts(&self) -> usize {
        let now_ms = Utc::now().timestamp_millis();
        let mut inner = self.inner.lock();
        let before = inner.receipts.len();
        inner.receipts.retain(|_, rec| {
            rec.expires_at_ms > now_ms || rec.state == EndpointWorkState::UncertainCompletion
        });
        let live_keys: std::collections::HashSet<String> = inner.receipts.keys().cloned().collect();
        inner.receipt_order.retain(|k| live_keys.contains(k));
        before.saturating_sub(inner.receipts.len())
    }

    pub fn counts(&self) -> (usize, usize) {
        let inner = self.inner.lock();
        let verified = inner
            .receipts
            .values()
            .filter(|r| r.state == EndpointWorkState::Verified)
            .count();
        let uncertain = inner
            .receipts
            .values()
            .filter(|r| r.state == EndpointWorkState::UncertainCompletion)
            .count();
        (verified, uncertain)
    }
}

/// Top-level 9-lane workload isolation + fenced endpoint work coordination engine (`ADR-0015`).
pub struct WorkloadIsolationEngine {
    lanes: HashMap<WorkloadLane, Arc<LaneBulkhead>>,
    coordinator: EndpointWorkCoordinator,
}

impl Default for WorkloadIsolationEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkloadIsolationEngine {
    pub fn new() -> Self {
        let mut lanes = HashMap::new();
        for lane in WorkloadLane::ALL {
            lanes.insert(lane, LaneBulkhead::new(lane));
        }
        Self {
            lanes,
            coordinator: EndpointWorkCoordinator::new(),
        }
    }

    pub fn lane(&self, lane: WorkloadLane) -> Arc<LaneBulkhead> {
        Arc::clone(self.lanes.get(&lane).expect("all 9 lanes initialized"))
    }

    pub fn coordinator(&self) -> &EndpointWorkCoordinator {
        &self.coordinator
    }

    pub fn overview(&self) -> WorkloadCoordinationOverview {
        let lanes = WorkloadLane::ALL
            .iter()
            .map(|l| self.lane(*l).snapshot())
            .collect();
        let (cached_verified_receipts, uncertain_holds) = self.coordinator.counts();
        let (audit_chain_valid, audit_events_count, latest_audit_hash) =
            self.coordinator.verify_audit_chain();
        WorkloadCoordinationOverview {
            lanes,
            cached_verified_receipts,
            uncertain_holds,
            audit_events_count,
            audit_chain_valid,
            latest_audit_hash,
        }
    }
}
