// [LAYER: DOMAIN]
//! Pure domain value objects, multi-tenant realm isolation state (`ADR-0009`),
//! coalesced delta batch schemas (`ADR-0014`), monotonic replay outcomes (`REPORT-043`),
//! and Area-of-Interest (AOI) spatial relevance rules for shared-world real-time sync.
//! Hard Invariant: 0% I/O.

use serde::{Deserialize, Serialize};

pub const DEFAULT_REALM_ID: &str = "elrios-main";
pub const MAX_PLAYERS_PER_CHANNEL: usize = 64;
pub const MAX_ROOM_REPLAY_RING: usize = 256;
pub const DEFAULT_AOI_RADIUS_CM: f32 = 3_500.0;
pub const WORLD_TICK_INTERVAL_MS: u64 = 50; // 20 Hz server delta batch cadence
const COORD_LIMIT: f32 = 1_000_000.0;

pub fn default_realm_id() -> String {
    DEFAULT_REALM_ID.to_string()
}

pub fn sanitize_realm_id(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .take(48)
        .collect();
    if cleaned.is_empty() {
        DEFAULT_REALM_ID.to_string()
    } else {
        cleaned
    }
}

pub fn sanitize_world_slug(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .take(64)
        .collect();
    if cleaned.is_empty() {
        "ruben_village".to_string()
    } else {
        cleaned
    }
}

pub fn sanitize_vec3(v: [f32; 3]) -> [f32; 3] {
    [
        if v[0].is_finite() {
            v[0].clamp(-COORD_LIMIT, COORD_LIMIT)
        } else {
            0.0
        },
        if v[1].is_finite() {
            v[1].clamp(-COORD_LIMIT, COORD_LIMIT)
        } else {
            0.0
        },
        if v[2].is_finite() {
            v[2].clamp(-COORD_LIMIT, COORD_LIMIT)
        } else {
            0.0
        },
    ]
}

/// Pure spatial Area-of-Interest check in Elsword centimeter coordinates.
pub fn within_aoi(a: [f32; 3], b: [f32; 3], radius_cm: f32) -> bool {
    let dx = a[0] - b[0];
    let dy = a[1] - b[1];
    let dz = a[2] - b[2];
    (dx * dx + dy * dy + dz * dz) <= (radius_cm * radius_cm)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RealmStatus {
    Active,
    Quarantined,
}

/// Three-Boundary Multi-Tenant Realm Isolation state (`ADR-0009`).
/// Quarantining a realm bumps `generation_epoch` and isolates/evicts only that realm.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RealmIsolationState {
    pub realm_id: String,
    pub status: RealmStatus,
    pub generation_epoch: u64,
    pub quarantine_reason: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorldAvatarState {
    pub peer_id: String,
    pub account_id: Option<String>,
    pub user_uid: i64,
    pub unit_uid: i64,
    pub nickname: String,
    pub hero_id: String,
    pub second_class_id: String,
    pub level: u32,
    pub guild_name: Option<String>,
    pub guild_emblem: Option<String>,
    #[serde(default = "default_realm_id")]
    pub realm_id: String,
    pub world_slug: String,
    pub channel_id: String,
    pub pos: [f32; 3],
    pub vel: [f32; 3],
    pub is_right: bool,
    pub anim_state: String,
    pub pose_id: Option<String>,
    pub mount_id: Option<String>,
    pub pet_id: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactMoveDelta {
    pub peer_id: String,
    pub pos: [f32; 3],
    pub vel: [f32; 3],
    pub is_right: bool,
    pub anim_state: String,
    pub pose_id: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorldBroadcastEvent {
    PlayerJoin {
        avatar: WorldAvatarState,
        online_count: usize,
    },
    PlayerLeave {
        peer_id: String,
        nickname: String,
        realm_id: String,
        world_slug: String,
        channel_id: String,
        online_count: usize,
    },
    PlayerMove {
        peer_id: String,
        pos: [f32; 3],
        vel: [f32; 3],
        is_right: bool,
        anim_state: String,
        pose_id: Option<String>,
        updated_at_ms: i64,
    },
    /// 20 Hz coalesced movement delta batch (`ADR-0014`) replacing N² per-move frame amplification.
    WorldDeltaBatch {
        server_ms: i64,
        deltas: Vec<CompactMoveDelta>,
    },
    PlayerAppearance {
        avatar: WorldAvatarState,
    },
    WorldChat {
        peer_id: String,
        sender_nick: String,
        message: String,
        realm_id: String,
        world_slug: String,
        channel_id: String,
        created_at: String,
    },
    /// Private whisper strictly filtered O(1) to sender & target (`ADR-0008` visibility redaction).
    WorldWhisper {
        from_peer_id: String,
        from_nick: String,
        to_peer_id: String,
        message: String,
        realm_id: String,
        world_slug: String,
        created_at: String,
    },
    /// Emitted when an operator quarantines a realm tenant (`ADR-0009`).
    RealmQuarantined {
        realm_id: String,
        generation_epoch: u64,
        reason: String,
    },
}

/// Monotonically sequenced broadcast envelope (`REPORT-043` / `StreamHubDO` parity).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequencedWorldEvent {
    pub seq: u64,
    pub realm_id: String,
    pub generation_epoch: u64,
    pub event: WorldBroadcastEvent,
}

#[derive(Debug, Clone)]
pub enum WorldReplayOutcome {
    NoneRequested,
    Replayed {
        current_seq: u64,
        events: Vec<SequencedWorldEvent>,
    },
    Gap {
        requested_after: u64,
        oldest_available: u64,
        current_seq: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorldInstanceSummary {
    pub realm_id: String,
    pub world_slug: String,
    pub channel_id: String,
    pub player_count: usize,
    pub capacity: usize,
    pub generation_epoch: u64,
    pub room_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorldSyncTelemetry {
    pub total_online: usize,
    pub active_rooms: usize,
    pub active_realms: usize,
    pub quarantined_realms: usize,
    pub delta_batches_sent: u64,
    pub raw_moves_coalesced: u64,
    pub replays_served: u64,
    pub gaps_signaled: u64,
    pub whispers_delivered: u64,
    pub slow_consumers_dropped: u64,
    pub inbound_throttled_total: u64,
    pub aoi_deltas_filtered: u64,
}
