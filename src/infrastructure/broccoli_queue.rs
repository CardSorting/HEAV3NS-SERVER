// [LAYER: INFRASTRUCTURE]
//! Durable 4-heap `BroccoliJobQueue` implementing `IJobQueue` (`ADR-0014`).
//! Features: reserved control lane, strict FIFO priority tie-breaking (`ReadyHeapKey`),
//! delayed retry min-heap, 128-bit CSPRNG lease fencing, SHA-256 idempotency dedup,
//! bounded DLQ + replay, fenced resource locks, and `audit_and_heal()`.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::domain::error::ServerError;
use crate::domain::interfaces::IJobQueue;
use crate::domain::queue::{
    BackoffStrategy, ClaimedJob, JobPriority, JobRecord, JobState, QueueIntegrityReport,
    QueueJobOptions, QueueOverview,
};
use crate::plumbing::crypto::{crc32_ieee, sha256_hex};
use crate::plumbing::storage_telemetry::BoundedIdDedupRing;
use crate::plumbing::sync::SharedState;

const MAX_DLQ_ENTRIES: usize = 1_024;
const MAX_COMPLETED_RETENTION: usize = 2_048;

#[derive(Debug, Clone, Eq, PartialEq)]
struct ReadyHeapKey {
    priority: JobPriority,
    seq_version: u64,
    job_id: String,
}

impl Ord for ReadyHeapKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.seq_version.cmp(&self.seq_version))
            .then_with(|| other.job_id.cmp(&self.job_id))
    }
}

impl PartialOrd for ReadyHeapKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct DelayedHeapKey {
    run_at_ms: i64,
    seq_version: u64,
    job_id: String,
}

impl Ord for DelayedHeapKey {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .run_at_ms
            .cmp(&self.run_at_ms)
            .then_with(|| other.seq_version.cmp(&self.seq_version))
    }
}

impl PartialOrd for DelayedHeapKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedQueueSnapshot {
    crc32: u32,
    jobs: Vec<JobRecord>,
    seq_version: u64,
    total_enqueued: u64,
    total_completed: u64,
    total_dead_lettered: u64,
}

struct QueueInner {
    jobs: HashMap<String, JobRecord>,
    ready_heap: BinaryHeap<ReadyHeapKey>,
    control_heap: BinaryHeap<ReadyHeapKey>,
    delayed_heap: BinaryHeap<DelayedHeapKey>,
    dlq_order: VecDeque<String>,
    completed_order: VecDeque<String>,
    idempotency_ring: BoundedIdDedupRing,
    idempotency_index: HashMap<String, String>,
    resource_locks: HashMap<String, (String, i64)>,
    fair_cursor: usize,
    seq_version: u64,
    total_enqueued: u64,
    total_completed: u64,
    total_dead_lettered: u64,
}

impl Default for QueueInner {
    fn default() -> Self {
        Self {
            jobs: HashMap::new(),
            ready_heap: BinaryHeap::new(),
            control_heap: BinaryHeap::new(),
            delayed_heap: BinaryHeap::new(),
            dlq_order: VecDeque::new(),
            completed_order: VecDeque::new(),
            idempotency_ring: BoundedIdDedupRing::new(4_096),
            idempotency_index: HashMap::new(),
            resource_locks: HashMap::new(),
            fair_cursor: 0,
            seq_version: 0,
            total_enqueued: 0,
            total_completed: 0,
            total_dead_lettered: 0,
        }
    }
}

#[derive(Clone)]
pub struct BroccoliJobQueue {
    inner: SharedState<QueueInner>,
    persist_path: Option<PathBuf>,
}

impl BroccoliJobQueue {
    pub fn in_memory() -> Self {
        Self {
            inner: SharedState::default(),
            persist_path: None,
        }
    }

    pub fn open_local(dir: impl AsRef<Path>) -> Result<Self, ServerError> {
        let dir_path = dir.as_ref();
        fs::create_dir_all(dir_path)
            .map_err(|e| ServerError::Storage(format!("broccoli dir error: {e}")))?;
        let snap_path = dir_path.join("broccoli_queue.json");
        let mut inner = QueueInner::default();
        if snap_path.exists() {
            let raw = fs::read_to_string(&snap_path)
                .map_err(|e| ServerError::Storage(format!("broccoli read error: {e}")))?;
            if let Ok(snap) = serde_json::from_str::<PersistedQueueSnapshot>(&raw) {
                let payload_bytes = serde_json::to_vec(&snap.jobs).unwrap_or_default();
                if crc32_ieee(&payload_bytes) == snap.crc32 {
                    inner.seq_version = snap.seq_version;
                    inner.total_enqueued = snap.total_enqueued;
                    inner.total_completed = snap.total_completed;
                    inner.total_dead_lettered = snap.total_dead_lettered;
                    for job in snap.jobs {
                        let key = ReadyHeapKey {
                            priority: job.priority,
                            seq_version: job.seq_version,
                            job_id: job.job_id.clone(),
                        };
                        match job.state {
                            JobState::Queued => {
                                if job.priority == JobPriority::Control {
                                    inner.control_heap.push(key);
                                } else {
                                    inner.ready_heap.push(key);
                                }
                            }
                            JobState::Delayed => {
                                inner.delayed_heap.push(DelayedHeapKey {
                                    run_at_ms: job.run_at_ms,
                                    seq_version: job.seq_version,
                                    job_id: job.job_id.clone(),
                                });
                            }
                            JobState::DeadLettered => inner.dlq_order.push_back(job.job_id.clone()),
                            JobState::Completed => {
                                inner.completed_order.push_back(job.job_id.clone())
                            }
                            JobState::Active => {}
                        }
                        if let Some(ref idem) = job.idempotency_key {
                            inner.idempotency_ring.insert_if_new(idem);
                            inner
                                .idempotency_index
                                .insert(idem.clone(), job.job_id.clone());
                        }
                        inner.jobs.insert(job.job_id.clone(), job);
                    }
                }
            }
        }
        Ok(Self {
            inner: SharedState::new(inner),
            persist_path: Some(snap_path),
        })
    }

    fn push_ready(inner: &mut QueueInner, job: &JobRecord) {
        let key = ReadyHeapKey {
            priority: job.priority,
            seq_version: job.seq_version,
            job_id: job.job_id.clone(),
        };
        if job.priority == JobPriority::Control {
            inner.control_heap.push(key);
        } else {
            inner.ready_heap.push(key);
        }
    }

    fn promote_due_delayed_locked(inner: &mut QueueInner, now_ms: i64) -> usize {
        let mut promoted = 0usize;
        while let Some(top) = inner.delayed_heap.peek() {
            if top.run_at_ms > now_ms {
                break;
            }
            let item = inner.delayed_heap.pop().expect("peeked item");
            if let Some(job) = inner.jobs.get_mut(&item.job_id) {
                if job.state == JobState::Delayed {
                    job.state = JobState::Queued;
                    job.updated_at_ms = now_ms;
                    let snapshot = job.clone();
                    Self::push_ready(inner, &snapshot);
                    promoted += 1;
                }
            }
        }
        promoted
    }

    fn compute_backoff_ms(strategy: BackoffStrategy, attempts: u32) -> u64 {
        match strategy {
            BackoffStrategy::FixedMs(ms) => ms.max(10),
            BackoffStrategy::ExponentialMs { base_ms, max_ms } => {
                let shift = attempts.saturating_sub(1).min(10);
                base_ms
                    .max(10)
                    .saturating_mul(1u64 << shift)
                    .min(max_ms.max(base_ms))
            }
        }
    }
}

impl IJobQueue for BroccoliJobQueue {
    fn enqueue(&self, payload: Value, opts: QueueJobOptions) -> Result<JobRecord, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.inner.write();
        if let Some(ref raw_idem) = opts.idempotency_key {
            let hash_key = sha256_hex(format!("{}:{raw_idem}", opts.queue_name).as_bytes());
            if let Some(existing_id) = guard.idempotency_index.get(&hash_key).cloned() {
                if let Some(existing_job) = guard.jobs.get(&existing_id) {
                    return Ok(existing_job.clone());
                }
            }
            guard.idempotency_ring.insert_if_new(&hash_key);
            let job_id = format!("job_{}", Uuid::new_v4().simple());
            guard
                .idempotency_index
                .insert(hash_key.clone(), job_id.clone());
            guard.seq_version = guard.seq_version.saturating_add(1);
            let seq = guard.seq_version;
            let state = if opts.delay_ms > 0 {
                JobState::Delayed
            } else {
                JobState::Queued
            };
            let run_at_ms = now_ms + (opts.delay_ms as i64);
            let job = JobRecord {
                job_id: job_id.clone(),
                queue_name: opts.queue_name,
                priority: opts.priority,
                state,
                payload,
                idempotency_key: Some(hash_key),
                attempts: 0,
                max_attempts: opts.max_attempts.max(1),
                backoff: opts.backoff,
                lease_token: None,
                lease_expires_at_ms: 0,
                run_at_ms,
                seq_version: seq,
                last_error: None,
                created_at_ms: now_ms,
                updated_at_ms: now_ms,
            };
            if state == JobState::Delayed {
                guard.delayed_heap.push(DelayedHeapKey {
                    run_at_ms,
                    seq_version: seq,
                    job_id: job_id.clone(),
                });
            } else {
                Self::push_ready(&mut guard, &job);
            }
            guard.total_enqueued = guard.total_enqueued.saturating_add(1);
            guard.jobs.insert(job_id, job.clone());
            return Ok(job);
        }

        let job_id = format!("job_{}", Uuid::new_v4().simple());
        guard.seq_version = guard.seq_version.saturating_add(1);
        let seq = guard.seq_version;
        let state = if opts.delay_ms > 0 {
            JobState::Delayed
        } else {
            JobState::Queued
        };
        let run_at_ms = now_ms + (opts.delay_ms as i64);
        let job = JobRecord {
            job_id: job_id.clone(),
            queue_name: opts.queue_name,
            priority: opts.priority,
            state,
            payload,
            idempotency_key: None,
            attempts: 0,
            max_attempts: opts.max_attempts.max(1),
            backoff: opts.backoff,
            lease_token: None,
            lease_expires_at_ms: 0,
            run_at_ms,
            seq_version: seq,
            last_error: None,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        };
        if state == JobState::Delayed {
            guard.delayed_heap.push(DelayedHeapKey {
                run_at_ms,
                seq_version: seq,
                job_id: job_id.clone(),
            });
        } else {
            Self::push_ready(&mut guard, &job);
        }
        guard.total_enqueued = guard.total_enqueued.saturating_add(1);
        guard.jobs.insert(job_id, job.clone());
        Ok(job)
    }

    fn claim_next(&self, queue_name: &str) -> Result<Option<ClaimedJob>, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.inner.write();
        let _ = Self::promote_due_delayed_locked(&mut guard, now_ms);

        // Always inspect immune control lane first, then normal ready heap.
        for use_control in [true, false] {
            let mut deferred = Vec::new();
            let mut claimed: Option<ClaimedJob> = None;
            while let Some(key) = if use_control {
                guard.control_heap.pop()
            } else {
                guard.ready_heap.pop()
            } {
                let matches = guard.jobs.get(&key.job_id).map(|j| {
                    j.state == JobState::Queued && (queue_name == "*" || j.queue_name == queue_name)
                });
                match matches {
                    Some(true) => {
                        let lease_token = format!("fnce_{}", Uuid::new_v4().simple());
                        let job = guard.jobs.get_mut(&key.job_id).expect("verified job");
                        job.state = JobState::Active;
                        job.attempts = job.attempts.saturating_add(1);
                        job.lease_token = Some(lease_token.clone());
                        job.lease_expires_at_ms = now_ms + 30_000;
                        job.updated_at_ms = now_ms;
                        claimed = Some(ClaimedJob {
                            job: job.clone(),
                            lease_token,
                        });
                        break;
                    }
                    Some(false) => {
                        // Still queued for another queue_name; put back
                        if guard
                            .jobs
                            .get(&key.job_id)
                            .is_some_and(|j| j.state == JobState::Queued)
                        {
                            deferred.push(key);
                        }
                    }
                    None => {}
                }
            }
            for item in deferred {
                if use_control {
                    guard.control_heap.push(item);
                } else {
                    guard.ready_heap.push(item);
                }
            }
            if claimed.is_some() {
                return Ok(claimed);
            }
        }
        Ok(None)
    }

    fn claim_fair(&self) -> Result<Option<ClaimedJob>, ServerError> {
        let queue_names: Vec<String> = {
            let guard = self.inner.read();
            let mut names: Vec<String> = guard
                .jobs
                .values()
                .filter(|j| j.state == JobState::Queued)
                .map(|j| j.queue_name.clone())
                .collect();
            names.sort();
            names.dedup();
            names
        };
        if queue_names.is_empty() {
            return self.claim_next("*");
        }
        let idx = {
            let mut guard = self.inner.write();
            let cur = guard.fair_cursor % queue_names.len();
            guard.fair_cursor = guard.fair_cursor.wrapping_add(1);
            cur
        };
        if let Some(hit) = self.claim_next(&queue_names[idx])? {
            return Ok(Some(hit));
        }
        self.claim_next("*")
    }

    fn complete(&self, job_id: &str, lease_token: &str) -> Result<bool, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.inner.write();
        let Some(job) = guard.jobs.get_mut(job_id) else {
            return Ok(false);
        };
        if job.state != JobState::Active || job.lease_token.as_deref() != Some(lease_token) {
            return Ok(false); // Reject stale/unfenced completion
        }
        job.state = JobState::Completed;
        job.lease_token = None;
        job.updated_at_ms = now_ms;
        guard.total_completed = guard.total_completed.saturating_add(1);
        guard.completed_order.push_back(job_id.to_string());
        while guard.completed_order.len() > MAX_COMPLETED_RETENTION {
            if let Some(old_id) = guard.completed_order.pop_front() {
                guard.jobs.remove(&old_id);
            }
        }
        Ok(true)
    }

    fn fail(&self, job_id: &str, lease_token: &str, error: &str) -> Result<JobRecord, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.inner.write();
        let (attempts, max_attempts, backoff, seq_version) = {
            let job = guard
                .jobs
                .get(job_id)
                .ok_or_else(|| ServerError::NotFound(format!("job '{job_id}' not found")))?;
            if job.state != JobState::Active || job.lease_token.as_deref() != Some(lease_token) {
                return Err(ServerError::Conflict(
                    "fencing token mismatch on job fail".to_string(),
                ));
            }
            (job.attempts, job.max_attempts, job.backoff, job.seq_version)
        };

        if attempts >= max_attempts {
            let out = {
                let job = guard.jobs.get_mut(job_id).expect("verified");
                job.state = JobState::DeadLettered;
                job.lease_token = None;
                job.last_error = Some(error.to_string());
                job.updated_at_ms = now_ms;
                job.clone()
            };
            guard.total_dead_lettered = guard.total_dead_lettered.saturating_add(1);
            guard.dlq_order.push_back(job_id.to_string());
            while guard.dlq_order.len() > MAX_DLQ_ENTRIES {
                if let Some(old_id) = guard.dlq_order.pop_front() {
                    guard.jobs.remove(&old_id);
                }
            }
            Ok(out)
        } else {
            let delay_ms = Self::compute_backoff_ms(backoff, attempts);
            let run_at_ms = now_ms + (delay_ms as i64);
            let out = {
                let job = guard.jobs.get_mut(job_id).expect("verified");
                job.state = JobState::Delayed;
                job.lease_token = None;
                job.run_at_ms = run_at_ms;
                job.last_error = Some(error.to_string());
                job.updated_at_ms = now_ms;
                job.clone()
            };
            guard.delayed_heap.push(DelayedHeapKey {
                run_at_ms,
                seq_version,
                job_id: job_id.to_string(),
            });
            Ok(out)
        }
    }

    fn list_dlq(&self, limit: usize) -> Vec<JobRecord> {
        let guard = self.inner.read();
        guard
            .dlq_order
            .iter()
            .rev()
            .filter_map(|id| guard.jobs.get(id))
            .filter(|j| j.state == JobState::DeadLettered)
            .take(limit)
            .cloned()
            .collect()
    }

    fn replay_dlq(&self, job_id: &str) -> Result<Option<JobRecord>, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.inner.write();
        let replayed = {
            let Some(job) = guard.jobs.get_mut(job_id) else {
                return Ok(None);
            };
            if job.state != JobState::DeadLettered {
                return Ok(None);
            }
            job.state = JobState::Queued;
            job.attempts = 0;
            job.lease_token = None;
            job.last_error = None;
            job.updated_at_ms = now_ms;
            job.clone()
        };
        guard.dlq_order.retain(|id| id != job_id);
        Self::push_ready(&mut guard, &replayed);
        Ok(Some(replayed))
    }

    fn acquire_lock(&self, resource_key: &str, owner: &str, ttl_ms: u64) -> bool {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.inner.write();
        if let Some((cur_owner, exp)) = guard.resource_locks.get(resource_key) {
            if *exp > now_ms && cur_owner != owner {
                return false;
            }
        }
        guard.resource_locks.insert(
            resource_key.to_string(),
            (owner.to_string(), now_ms + (ttl_ms.max(100) as i64)),
        );
        true
    }

    fn release_lock(&self, resource_key: &str, owner: &str) -> bool {
        let mut guard = self.inner.write();
        if guard
            .resource_locks
            .get(resource_key)
            .is_some_and(|(o, _)| o == owner)
        {
            guard.resource_locks.remove(resource_key);
            return true;
        }
        false
    }

    fn audit_and_heal(&self) -> QueueIntegrityReport {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.inner.write();
        let mut report = QueueIntegrityReport::default();

        // 1. Reclaim expired active leases back to Queued
        let expired_ids: Vec<String> = guard
            .jobs
            .values()
            .filter(|j| j.state == JobState::Active && j.lease_expires_at_ms <= now_ms)
            .map(|j| j.job_id.clone())
            .collect();
        for id in expired_ids {
            if let Some(job) = guard.jobs.get_mut(&id) {
                job.state = JobState::Queued;
                job.lease_token = None;
                job.updated_at_ms = now_ms;
                let snap = job.clone();
                Self::push_ready(&mut guard, &snap);
                report.expired_leases_reclaimed += 1;
            }
        }

        // 2. Promote matured delayed jobs
        report.delayed_promoted = Self::promote_due_delayed_locked(&mut guard, now_ms);

        // 3. Purge expired resource locks
        let locks_before = guard.resource_locks.len();
        guard.resource_locks.retain(|_, (_, exp)| *exp > now_ms);
        report.expired_locks_purged = locks_before.saturating_sub(guard.resource_locks.len());

        // 4. Prune terminal overflow
        while guard.completed_order.len() > MAX_COMPLETED_RETENTION {
            if let Some(old_id) = guard.completed_order.pop_front() {
                guard.jobs.remove(&old_id);
                report.terminal_pruned += 1;
            }
        }
        drop(guard);
        if self.flush().is_ok() && self.persist_path.is_some() {
            report.wal_compacted = true;
        }
        report
    }

    fn overview(&self) -> QueueOverview {
        let guard = self.inner.read();
        let mut ov = QueueOverview {
            total_enqueued: guard.total_enqueued,
            total_completed: guard.total_completed,
            total_dead_lettered: guard.total_dead_lettered,
            active_locks: guard.resource_locks.len(),
            ..QueueOverview::default()
        };
        for job in guard.jobs.values() {
            match job.state {
                JobState::Queued => {
                    if job.priority == JobPriority::Control {
                        ov.control_ready_count += 1;
                    } else {
                        ov.ready_count += 1;
                    }
                }
                JobState::Delayed => ov.delayed_count += 1,
                JobState::Active => ov.active_count += 1,
                JobState::Completed => ov.completed_count += 1,
                JobState::DeadLettered => ov.dlq_count += 1,
            }
        }
        ov
    }

    fn flush(&self) -> Result<(), ServerError> {
        let Some(ref path) = self.persist_path else {
            return Ok(());
        };
        let guard = self.inner.read();
        let jobs: Vec<JobRecord> = guard.jobs.values().cloned().collect();
        let crc = crc32_ieee(&serde_json::to_vec(&jobs).unwrap_or_default());
        let snap = PersistedQueueSnapshot {
            crc32: crc,
            jobs,
            seq_version: guard.seq_version,
            total_enqueued: guard.total_enqueued,
            total_completed: guard.total_completed,
            total_dead_lettered: guard.total_dead_lettered,
        };
        drop(guard);
        let bytes = serde_json::to_vec(&snap)
            .map_err(|e| ServerError::Storage(format!("broccoli serialize error: {e}")))?;
        let tmp = path.with_extension(format!("{}.tmp", Uuid::new_v4().simple()));
        fs::write(&tmp, bytes)
            .map_err(|e| ServerError::Storage(format!("broccoli write error: {e}")))?;
        fs::rename(&tmp, path)
            .map_err(|e| ServerError::Storage(format!("broccoli rename error: {e}")))?;
        Ok(())
    }
}
