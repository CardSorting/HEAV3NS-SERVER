// [LAYER: DOMAIN]
//! Pure 9-lane adaptive workload bulkhead & fenced endpoint work-coordination domain contracts.
//! Mirrors GALXAI `ADR-0015` (`src/domain/workload/`), specialized for `HEAV3NS-CLIENT` traffic classes.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadLane {
    Auth,
    ProfileRead,
    ProfileWrite,
    EconomyCashShop,
    SocialGuildSparring,
    Matchmaking,
    AssetCdn,
    Streaming,
    ControlPlane,
}

impl WorkloadLane {
    pub const ALL: [WorkloadLane; 9] = [
        Self::Auth,
        Self::ProfileRead,
        Self::ProfileWrite,
        Self::EconomyCashShop,
        Self::SocialGuildSparring,
        Self::Matchmaking,
        Self::AssetCdn,
        Self::Streaming,
        Self::ControlPlane,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auth => "auth",
            Self::ProfileRead => "profile_read",
            Self::ProfileWrite => "profile_write",
            Self::EconomyCashShop => "economy_cashshop",
            Self::SocialGuildSparring => "social_guild_sparring",
            Self::Matchmaking => "matchmaking",
            Self::AssetCdn => "asset_cdn",
            Self::Streaming => "streaming",
            Self::ControlPlane => "control_plane",
        }
    }

    /// `Streaming` (long-lived SSE, KNC TCP, UDP WS) is exempt from RTT latency backoff (`ADR-0015`).
    pub fn skips_rtt_sampling(&self) -> bool {
        matches!(self, Self::Streaming)
    }

    pub fn default_bounds(&self) -> (usize, usize, usize) {
        // (min_limit, initial_limit, max_limit)
        match self {
            Self::Auth => (4, 32, 128),
            Self::ProfileRead => (8, 64, 256),
            Self::ProfileWrite => (4, 32, 128),
            Self::EconomyCashShop => (2, 16, 32),
            Self::SocialGuildSparring => (4, 48, 192),
            Self::Matchmaking => (4, 32, 128),
            Self::AssetCdn => (8, 96, 384),
            Self::Streaming => (16, 256, 1024),
            Self::ControlPlane => (2, 16, 64),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideEffectClass {
    IdempotentRead,
    IdempotentWrite,
    ExternalMutating,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointWorkState {
    Running,
    Verified,
    UncertainCompletion,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

impl CircuitState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Open => "open",
            Self::HalfOpen => "half_open",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaneSnapshot {
    pub lane: WorkloadLane,
    pub current_limit: usize,
    pub min_limit: usize,
    pub max_limit: usize,
    pub in_flight: usize,
    pub queued_waiters: usize,
    pub circuit_state: CircuitState,
    pub baseline_rtt_ms: u64,
    pub current_p95_ms: u64,
    pub accepted_total: u64,
    pub rejected_total: u64,
    pub failures_total: u64,
    pub last_adjust_reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointAuditRecord {
    pub seq: u64,
    pub at_ms: u64,
    pub lane: String,
    pub work_key: String,
    pub action: String,
    pub detail: String,
    pub prev_hash: String,
    pub hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadCoordinationOverview {
    pub lanes: Vec<LaneSnapshot>,
    pub cached_verified_receipts: usize,
    pub uncertain_holds: usize,
    pub audit_events_count: usize,
    pub audit_chain_valid: bool,
    pub latest_audit_hash: String,
}
