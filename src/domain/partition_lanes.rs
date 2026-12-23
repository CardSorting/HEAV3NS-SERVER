// [LAYER: DOMAIN]
//! Pure Partitioned Multi-Lane Ledger, D1 Mirror Telemetry, DR Snapshot, and Immutable Match
//! Result Manifest domain contracts (0% I/O; mirrors GALXAI `REPORT-045`, `GALX-D1-MIRROR-RELIABILITY`, `ADR-0004`).

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const DEFAULT_MAX_REALM_LANES: usize = 8;
pub const ROUTING_CONFIG_VERSION: &str = "fnv1a-64-utf8-v1";

/// Deterministic `fnv1a-64-utf8-v1` partition lane routing (`REPORT-045`).
/// Control-plane / cross-realm ops always route to Lane `0`; single-domain realm/account ops stripe `0..lane_count`.
pub fn deterministic_lane_index(domain_id: &str, lane_count: usize) -> usize {
    let lanes = lane_count.clamp(1, DEFAULT_MAX_REALM_LANES);
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in domain_id.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as usize) % lanes
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaneHealthStatus {
    Active,
    Degraded,
    Unavailable,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionLaneSnapshot {
    pub lane_index: usize,
    pub lane_name: String,
    pub is_control_lane: bool,
    pub status: LaneHealthStatus,
    pub authoritative_seq: u64,
    pub wal_generation: u64,
    pub queue_depth: usize,
    pub queue_cap: usize,
    pub operations_routed: u64,
    pub failure_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionHealthReport {
    pub routing_version: String,
    pub lane_count: usize,
    pub active_lanes: usize,
    pub degraded_lanes: usize,
    pub unavailable_lanes: usize,
    pub failed_lanes: usize,
    pub aggregate_queue_depth: usize,
    pub aggregate_queue_cap: usize,
    pub aggregate_authoritative_seq: u64,
    pub lanes: Vec<PartitionLaneSnapshot>,
}

/// Async bounded D1 Mirror telemetry (`GALX-D1-MIRROR-RELIABILITY.md`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct D1MirrorTelemetry {
    pub enabled: bool,
    pub authoritative_seq: u64,
    pub mirrored_seq: u64,
    pub d1_mirror_lag: u64,
    pub unresolved_mirror_count: usize,
    pub d1_mirror_rejected_queue_full: u64,
    pub d1_mirror_failures: u64,
    pub replay_count: u64,
    pub total_batches_mirrored: u64,
}

/// Disaster Recovery (`DR`) cryptographically verified snapshot export report.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrSnapshotVerification {
    pub verified: bool,
    pub wal_generation: u64,
    pub wal_seq: u64,
    pub raw_bytes: usize,
    pub compressed_bytes: usize,
    pub compression_ratio: f64,
    pub sha256_hex: String,
    pub accounts_count: usize,
    pub tx_outcomes_count: usize,
    pub created_at: String,
}

/// Immutable Match/Dungeon Event Segment & Result Manifest (`ADR-0004`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchEventSegment {
    pub seq: u64,
    pub match_id: String,
    pub event_type: String,
    pub payload: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchResultManifest {
    pub match_id: String,
    pub realm: String,
    pub input_checksum_sha256: String,
    pub result_checksum_sha256: String,
    pub event_segment_keys: Vec<String>,
    pub terminal_status: String,
    pub result: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AssetCompressionStats {
    pub single_flight_read_hits: u64,
    pub conditional_puts_accepted: u64,
    pub conditional_puts_conflict: u64,
    pub raw_bytes_stored: u64,
    pub compressed_bytes_stored: u64,
}
