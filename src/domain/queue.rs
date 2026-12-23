// [LAYER: DOMAIN]
//! Pure 4-heap durable `BroccoliJobQueue` domain types (`ADR-0014`).

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobPriority {
    Low = 0,
    Normal = 1,
    High = 2,
    Control = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Delayed,
    Active,
    Completed,
    DeadLettered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackoffStrategy {
    FixedMs(u64),
    ExponentialMs { base_ms: u64, max_ms: u64 },
}

impl Default for BackoffStrategy {
    fn default() -> Self {
        Self::ExponentialMs {
            base_ms: 250,
            max_ms: 30_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueJobOptions {
    pub queue_name: String,
    pub priority: JobPriority,
    pub idempotency_key: Option<String>,
    pub max_attempts: u32,
    pub backoff: BackoffStrategy,
    pub delay_ms: u64,
    pub lease_ttl_ms: u64,
}

impl Default for QueueJobOptions {
    fn default() -> Self {
        Self {
            queue_name: "default".to_string(),
            priority: JobPriority::Normal,
            idempotency_key: None,
            max_attempts: 3,
            backoff: BackoffStrategy::default(),
            delay_ms: 0,
            lease_ttl_ms: 30_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub job_id: String,
    pub queue_name: String,
    pub priority: JobPriority,
    pub state: JobState,
    pub payload: Value,
    pub idempotency_key: Option<String>,
    pub attempts: u32,
    pub max_attempts: u32,
    pub backoff: BackoffStrategy,
    pub lease_token: Option<String>,
    pub lease_expires_at_ms: i64,
    pub run_at_ms: i64,
    pub seq_version: u64,
    pub last_error: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimedJob {
    pub job: JobRecord,
    pub lease_token: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueueOverview {
    pub ready_count: usize,
    pub control_ready_count: usize,
    pub delayed_count: usize,
    pub active_count: usize,
    pub dlq_count: usize,
    pub completed_count: usize,
    pub total_enqueued: u64,
    pub total_completed: u64,
    pub total_dead_lettered: u64,
    pub active_locks: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueueIntegrityReport {
    pub expired_leases_reclaimed: usize,
    pub delayed_promoted: usize,
    pub terminal_pruned: usize,
    pub expired_locks_purged: usize,
    pub wal_compacted: bool,
}
