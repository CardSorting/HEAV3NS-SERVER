// [LAYER: CORE]
//! Partitioned Multi-Lane Realm & Account Router (mirrors GALXAI `REPORT-045`..`REPORT-049`).
//! - Enforces Safe Striping Rule: control-plane / cross-realm ops route strictly to `lane_0`;
//!   single-domain realm/account ops stripe deterministically across `0..L` via `fnv1a-64-utf8-v1`.
//! - Supports per-lane health tracking (`Active` / `Degraded` / `Unavailable` / `Failed`) and
//!   fault containment so a degraded hot lane never disrupts healthy sibling lanes.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use parking_lot::RwLock;

use crate::domain::error::ServerError;
use crate::domain::partition_lanes::{
    deterministic_lane_index, LaneHealthStatus, PartitionHealthReport, PartitionLaneSnapshot,
    DEFAULT_MAX_REALM_LANES, ROUTING_CONFIG_VERSION,
};

const DEFAULT_LANE_QUEUE_CAP: usize = 256;

struct RealmLaneSlot {
    lane_index: usize,
    lane_name: String,
    is_control_lane: bool,
    status: RwLock<LaneHealthStatus>,
    authoritative_seq: AtomicU64,
    wal_generation: AtomicU64,
    queue_depth: AtomicUsize,
    queue_cap: usize,
    operations_routed: AtomicU64,
    failure_count: AtomicU64,
}

impl RealmLaneSlot {
    fn new(index: usize) -> Self {
        let is_control_lane = index == 0;
        let lane_name = if is_control_lane {
            "lane-0-control".to_string()
        } else {
            format!("lane-{index}-realm")
        };
        Self {
            lane_index: index,
            lane_name,
            is_control_lane,
            status: RwLock::new(LaneHealthStatus::Active),
            authoritative_seq: AtomicU64::new(0),
            wal_generation: AtomicU64::new(1),
            queue_depth: AtomicUsize::new(0),
            queue_cap: DEFAULT_LANE_QUEUE_CAP,
            operations_routed: AtomicU64::new(0),
            failure_count: AtomicU64::new(0),
        }
    }

    fn snapshot(&self) -> PartitionLaneSnapshot {
        PartitionLaneSnapshot {
            lane_index: self.lane_index,
            lane_name: self.lane_name.clone(),
            is_control_lane: self.is_control_lane,
            status: *self.status.read(),
            authoritative_seq: self.authoritative_seq.load(Ordering::Acquire),
            wal_generation: self.wal_generation.load(Ordering::Acquire),
            queue_depth: self.queue_depth.load(Ordering::Relaxed),
            queue_cap: self.queue_cap,
            operations_routed: self.operations_routed.load(Ordering::Relaxed),
            failure_count: self.failure_count.load(Ordering::Relaxed),
        }
    }
}

pub struct PartitionedRealmRouter {
    lanes: Vec<RealmLaneSlot>,
}

impl Default for PartitionedRealmRouter {
    fn default() -> Self {
        Self::new(4)
    }
}

impl PartitionedRealmRouter {
    pub fn new(lane_count: usize) -> Self {
        let n = lane_count.clamp(1, DEFAULT_MAX_REALM_LANES);
        let lanes = (0..n).map(RealmLaneSlot::new).collect();
        Self { lanes }
    }

    pub fn lane_count(&self) -> usize {
        self.lanes.len()
    }

    /// Safe Striping Rule: control-plane / cross-realm ops route strictly to Lane `0`.
    pub fn route_control_op(&self) -> Result<(usize, u64), ServerError> {
        self.record_lane_op(0)
    }

    /// Single-domain realm/account op stripes deterministically across `0..L` via `fnv1a-64-utf8-v1`.
    pub fn route_domain_op(&self, domain_id: &str) -> Result<(usize, u64), ServerError> {
        let idx = deterministic_lane_index(domain_id, self.lanes.len());
        self.record_lane_op(idx)
    }

    fn record_lane_op(&self, lane_idx: usize) -> Result<(usize, u64), ServerError> {
        let lane = self
            .lanes
            .get(lane_idx)
            .ok_or_else(|| ServerError::Internal(format!("invalid partition lane {lane_idx}")))?;
        let st = *lane.status.read();
        if matches!(st, LaneHealthStatus::Unavailable | LaneHealthStatus::Failed) {
            lane.failure_count.fetch_add(1, Ordering::Relaxed);
            return Err(ServerError::Unavailable(format!(
                "partition lane '{}' is {st:?}; sibling lanes remain isolated and healthy",
                lane.lane_name
            )));
        }
        let seq = lane.authoritative_seq.fetch_add(1, Ordering::AcqRel) + 1;
        lane.operations_routed.fetch_add(1, Ordering::Relaxed);
        Ok((lane_idx, seq))
    }

    /// Isolates a single lane without disrupting healthy sibling lanes (`REPORT-038`).
    pub fn set_lane_health(
        &self,
        lane_idx: usize,
        status: LaneHealthStatus,
    ) -> Result<(), ServerError> {
        let lane = self
            .lanes
            .get(lane_idx)
            .ok_or_else(|| ServerError::NotFound(format!("lane {lane_idx} not found")))?;
        *lane.status.write() = status;
        Ok(())
    }

    pub fn health_report(&self) -> PartitionHealthReport {
        let snaps: Vec<PartitionLaneSnapshot> = self.lanes.iter().map(|l| l.snapshot()).collect();
        let active_lanes = snaps
            .iter()
            .filter(|l| l.status == LaneHealthStatus::Active)
            .count();
        let degraded_lanes = snaps
            .iter()
            .filter(|l| l.status == LaneHealthStatus::Degraded)
            .count();
        let unavailable_lanes = snaps
            .iter()
            .filter(|l| l.status == LaneHealthStatus::Unavailable)
            .count();
        let failed_lanes = snaps
            .iter()
            .filter(|l| l.status == LaneHealthStatus::Failed)
            .count();
        let aggregate_queue_depth = snaps.iter().map(|l| l.queue_depth).sum();
        let aggregate_queue_cap = snaps.iter().map(|l| l.queue_cap).sum();
        let aggregate_authoritative_seq = snaps.iter().map(|l| l.authoritative_seq).sum();
        PartitionHealthReport {
            routing_version: ROUTING_CONFIG_VERSION.to_string(),
            lane_count: snaps.len(),
            active_lanes,
            degraded_lanes,
            unavailable_lanes,
            failed_lanes,
            aggregate_queue_depth,
            aggregate_queue_cap,
            aggregate_authoritative_seq,
            lanes: snaps,
        }
    }
}
