// [LAYER: DOMAIN]
//! Pure domain aggregates and value objects for the HEAV3NS online game service.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Maximum character slots per account (parity with `HEAV3NS-CLIENT/web/src/lobby/lobbyState.ts`).
pub const MAX_CHARACTER_SLOTS: usize = 16;
/// Canonical Lv.65 PvP/Lobby start level (`ADR-0007`).
pub const PVP_START_LEVEL: u8 = 65;
/// Default starting ED currency.
pub const DEFAULT_STARTING_ED: i32 = 10_000;
/// Default starting K-Ching sandbox/service balance.
pub const DEFAULT_STARTING_KCHING: i64 = 100_000;
/// Default starting Astrals (`✦`) matching `EconomyLedger` welcome grant.
pub const DEFAULT_STARTING_ASTRALS: i64 = 1_600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
    Active,
    Frozen,
    Banned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlatformRole {
    Player,
    Moderator,
    PlatformAdmin,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountRecord {
    pub account_id: String,
    pub user_uid: i64,
    pub username: String,
    pub password_hash: String,
    pub status: AccountStatus,
    pub platform_role: PlatformRole,
    pub session_version: u64,
    pub containment_reason: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthSession {
    pub session_id: String,
    pub token_hash: String,
    pub account_id: String,
    pub user_uid: i64,
    pub username: String,
    pub platform_role: PlatformRole,
    pub session_version: u64,
    pub created_at: String,
    pub expires_at: String,
    pub revoked: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Principal {
    pub account_id: String,
    pub user_uid: i64,
    pub username: String,
    pub platform_role: PlatformRole,
    pub session_version: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterUnit {
    pub unit_uid: i64,
    pub owner_user_uid: i64,
    pub account_id: String,
    pub client_uid: String,
    pub hero_id: String,
    pub second_class_id: String,
    pub unit_class: u8,
    pub nickname: String,
    pub level: u8,
    pub exp: i32,
    pub ed: i32,
    pub base_hp: i32,
    pub total_hp: i32,
    pub last_map_id: i32,
    pub last_world_slug: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlayerProfileBundle {
    pub account_id: String,
    pub user_uid: i64,
    pub username: String,
    pub selected_unit_uid: Option<i64>,
    pub selected_client_uid: Option<String>,
    pub kching_balance: i64,
    pub characters: Vec<CharacterUnit>,
    /// Opaque structured snapshots mirroring `HEAV3NS-CLIENT` pure state stores.
    pub inventory_json: Value,
    pub cashshop_json: Value,
    pub economy_json: Value,
    pub companions_json: Value,
    pub skills_json: Value,
    pub poses_json: Value,
    pub worlds_favorites: Vec<String>,
    pub revision: u64,
    pub updated_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GuildMemberGrade {
    #[serde(rename = "GUG_MASTER")]
    Master,
    #[serde(rename = "GUG_SYSOP")]
    Sysop,
    #[serde(rename = "GUG_OLD_USER")]
    OldUser,
    #[serde(rename = "GUG_VIP_USER")]
    VipUser,
    #[serde(rename = "GUG_NORMAL_USER")]
    NormalUser,
    #[serde(rename = "GUG_NEW_USER")]
    NewUser,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuildMember {
    pub account_id: String,
    pub user_uid: i64,
    pub nickname: String,
    pub hero_id: String,
    pub second_class_id: String,
    pub grade: GuildMemberGrade,
    pub honor_contributed: i64,
    pub online: bool,
    pub joined_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuildRecord {
    pub guild_id: String,
    pub name: String,
    pub emblem: String,
    pub tagline: String,
    pub notice: String,
    pub level: u32,
    pub honor_exp: i64,
    pub max_members: usize,
    pub skills: BTreeMap<String, u32>,
    pub members: Vec<GuildMember>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SparringSlotRecord {
    pub slot_index: usize,
    pub team: String,
    pub open: bool,
    pub occupant_account_id: Option<String>,
    pub occupant_nickname: Option<String>,
    pub occupant_hero_id: Option<String>,
    pub ready: bool,
    pub is_host: bool,
    #[serde(default)]
    pub is_ai_harness: bool,
    #[serde(default)]
    pub model_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleplayChronicleEntry {
    pub id: String,
    pub sender: String,
    pub kind: String,
    pub text: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SparringRoomRecord {
    pub room_id: String,
    pub room_code: String,
    pub channel_id: String,
    pub mode: String,
    pub theme: String,
    pub mood: String,
    pub title: String,
    pub scenario: String,
    pub stage_slug: String,
    pub host_account_id: String,
    pub host_nickname: String,
    pub max_players: usize,
    pub intrude_allowed: bool,
    pub observers_allowed: bool,
    pub slots: Vec<SparringSlotRecord>,
    pub chronicles: Vec<RoleplayChronicleEntry>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PvpQueueTicket {
    pub unit_uid: i64,
    pub username: String,
    pub match_type: String,
    pub region: String,
    pub ping_ms: u32,
    pub enqueued_at_ms: i64,
    pub last_heartbeat_ms: i64,
    pub matched: bool,
    pub match_id: Option<String>,
    pub map_world_id: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DungeonQueueTicket {
    pub unit_uid: i64,
    pub username: String,
    pub dungeon_id: i32,
    pub difficulty: i32,
    pub mode: i32,
    pub room_uid: i64,
    pub enqueued_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VillagePresenceEntry {
    pub account_id: String,
    pub user_uid: i64,
    pub unit_uid: i64,
    pub nickname: String,
    pub hero_id: String,
    pub second_class_id: String,
    pub world_slug: String,
    pub map_id: i32,
    pub pos: [f32; 3],
    pub is_right: bool,
    pub pose_id: Option<String>,
    pub last_seen_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessageRecord {
    pub id: String,
    pub channel: String,
    #[serde(default = "default_chat_realm")]
    pub realm_id: String,
    pub world_slug: String,
    #[serde(default)]
    pub sender_account_id: Option<String>,
    pub sender_uid: i64,
    pub sender_nick: String,
    #[serde(default)]
    pub recipient_account_id: Option<String>,
    #[serde(default)]
    pub recipient_nick: Option<String>,
    pub message: String,
    pub created_at: String,
}

fn default_chat_realm() -> String {
    "elrios-main".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamEventEnvelope {
    pub id: u64,
    pub topic: String,
    pub event: String,
    pub data: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxEvent {
    pub event_id: String,
    pub topic: String,
    pub payload: Value,
    pub attempts: u32,
    pub dispatched: bool,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityAuditEvent {
    pub event_id: String,
    pub category: String,
    pub severity: String,
    pub actor: String,
    pub detail: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetBucketClass {
    PrivateArtifacts,
    PublicAssets,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecyclePhase {
    Active,
    Announcing,
    Draining,
    Maintenance,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitDecision {
    pub allowed: bool,
    pub retry_after_secs: u64,
    pub backend: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CasStateResult {
    pub committed: bool,
    pub version: u64,
}

/// Validates KOG-compatible character nicknames (2..=12 chars, letters/digits/`_`/`-`, no spaces).
pub fn validate_character_nickname(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    let count = trimmed.chars().count();
    if count < 2 {
        return Err("Nickname must be at least 2 characters.".to_string());
    }
    if count > 12 {
        return Err("Nickname must be 12 characters or fewer.".to_string());
    }
    if !trimmed
        .chars()
        .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
    {
        return Err("Use letters, numbers, underscores, or hyphens only (no spaces).".to_string());
    }
    Ok(trimmed.to_string())
}

/// Validates username format (3..=32 ASCII alphanumeric / `_` / `-` / `.`).
pub fn validate_username(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.len() < 3 || trimmed.len() > 32 {
        return Err("Username must be between 3 and 32 characters.".to_string());
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
    {
        return Err(
            "Username may only contain ASCII letters, digits, '_', '-', or '.'.".to_string(),
        );
    }
    Ok(trimmed.to_string())
}

/// Maps `HEAV3NS-CLIENT` hero slug -> KNC `unit_class` byte.
pub fn hero_id_to_knc_class(hero_id: &str) -> u8 {
    match hero_id.trim().to_ascii_lowercase().as_str() {
        "elsword" => 1,
        "aisha" => 2,
        "rena" => 3,
        "raven" => 4,
        "eve" => 5,
        "chung" => 6,
        "ara" => 7,
        "elesis" => 8,
        _ => 1,
    }
}

/// Maps KNC `unit_class` byte -> canonical hero slug & default Lv.65 2nd class.
pub fn knc_class_to_hero(unit_class: u8) -> (&'static str, &'static str) {
    match unit_class {
        1 => ("elsword", "lord_knight"),
        2 => ("aisha", "elemental_master"),
        3 => ("rena", "wind_sneaker"),
        4 => ("raven", "blade_master"),
        5 => ("eve", "code_nemesis"),
        6 => ("chung", "iron_paladin"),
        7 => ("ara", "sakra_devanam"),
        8 => ("elesis", "grand_master"),
        _ => ("elsword", "lord_knight"),
    }
}

/// Computes authentic Elsword Guild Level (1..=30) from cumulative Honor EXP (`GuildData.lua`).
pub fn guild_level_from_honor_exp(honor_exp: i64) -> u32 {
    const TABLE: [i64; 30] = [
        0, 70, 145, 229, 327, 448, 603, 814, 1112, 1557, 2251, 2959, 3716, 4564, 5557, 6777, 8352,
        10478, 13497, 17995, 25011, 32168, 39826, 48403, 58438, 70781, 86704, 108199, 138722,
        184202,
    ];
    let mut level = 1u32;
    for (idx, &threshold) in TABLE.iter().enumerate() {
        if honor_exp >= threshold {
            level = (idx as u32) + 1;
        }
    }
    level
}
