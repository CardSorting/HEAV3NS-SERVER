// [LAYER: DOMAIN]
//! Pure 0%-I/O live game observability, zero-PII session diagnostics, DAU/WAU/MAU retention,
//! monetization KPIs, and bounded ring-buffer event types (`heav3ns.game.telemetry/v1`).
//!
//! Adapted directly from `HEAV3NS-MICRO`'s `ObservabilityHub` (ADR-0023), `SessionDiagnostics`,
//! and zero-PII `TelemetryEnvelopeProjection` (ADR-0028) for live MMORPG service operations.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::plumbing::crypto::sha256_hex;

pub const GAME_TELEMETRY_SCHEMA: &str = "heav3ns.game.telemetry/v1";
pub const MAX_OBS_RING_EVENTS: usize = 512;
pub const MAX_ROLLING_TELEMETRY_DAYS: usize = 35;
pub const MAX_RECENT_COMPLETED_SESSIONS: usize = 256;
pub const MAX_SESSION_REPORTED_DURATION_MS: u64 = 24 * 60 * 60 * 1_000;

/// Deterministic zero-PII account pseudonym (`acct_<24hex>`) for DAU/WAU/MAU & retention cohorts.
/// Never emits raw usernames, session tokens, or IP addresses into telemetry streams or D1 rollups.
pub fn pseudonymize_account_id(account_id: &str) -> String {
    let trimmed = account_id.trim();
    if trimmed.is_empty() {
        return "acct_anonymous".to_string();
    }
    let digest = sha256_hex(format!("heav3ns:obs:v1:{trimmed}").as_bytes());
    format!("acct_{}", &digest[..24])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObsSeverity {
    Info,
    Warn,
    Error,
    Critical,
}

impl ObsSeverity {
    pub fn parse_label(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "info" => Some(Self::Info),
            "warn" | "warning" => Some(Self::Warn),
            "error" | "err" => Some(Self::Error),
            "critical" | "crit" => Some(Self::Critical),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ObsEvent {
    pub seq: u64,
    pub at_ms: i64,
    pub severity: ObsSeverity,
    pub subsystem: String,
    pub category: String,
    pub event: String,
    pub outcome: String,
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ObsSummary {
    pub capacity: usize,
    pub buffered: usize,
    pub total_emitted: u64,
    pub dropped_oldest: u64,
    pub info_count: u64,
    pub warn_count: u64,
    pub error_count: u64,
    pub critical_count: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GameSessionStatus {
    #[default]
    Active,
    Completed,
    Disconnected,
    Revoked,
    TimedOut,
}

impl GameSessionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Completed => "completed",
            Self::Disconnected => "disconnected",
            Self::Revoked => "revoked",
            Self::TimedOut => "timed_out",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GameSessionRecord {
    pub session_id: String,
    pub account_hash: String,
    pub realm_id: String,
    pub world_slug: String,
    pub hero_id: String,
    pub status: GameSessionStatus,
    pub started_at_ms: i64,
    pub last_seen_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub duration_ms: u64,
    pub chat_messages_sent: u64,
    pub zone_transfers: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DailyTelemetryRollup {
    pub day_utc: String,
    #[serde(default)]
    pub active_account_hashes: BTreeSet<String>,
    #[serde(default)]
    pub new_account_hashes: BTreeSet<String>,
    #[serde(default)]
    pub paying_account_hashes: BTreeSet<String>,
    #[serde(default)]
    pub registrations: u64,
    #[serde(default)]
    pub logins: u64,
    #[serde(default)]
    pub auth_failures: u64,
    #[serde(default)]
    pub peak_ccu: u64,
    #[serde(default)]
    pub sessions_started: u64,
    #[serde(default)]
    pub sessions_completed: u64,
    #[serde(default)]
    pub total_session_ms: u64,
    #[serde(default)]
    pub town_chats: u64,
    #[serde(default)]
    pub whispers: u64,
    #[serde(default)]
    pub cashshop_purchases: u64,
    #[serde(default)]
    pub kching_spent_cashshop: u64,
    #[serde(default)]
    pub kching_converted_astrals: u64,
    #[serde(default)]
    pub gacha_wishes: u64,
    #[serde(default)]
    pub iap_transactions: u64,
    #[serde(default)]
    pub iap_revenue_cents: u64,
    #[serde(default)]
    pub world_joins: BTreeMap<String, u64>,
    #[serde(default)]
    pub hero_joins: BTreeMap<String, u64>,
}

impl DailyTelemetryRollup {
    pub fn new(day_utc: impl Into<String>) -> Self {
        Self {
            day_utc: day_utc.into(),
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SessionDurationStats {
    pub active_sessions: usize,
    pub completed_sessions_today: u64,
    pub sessions_started_today: u64,
    pub avg_ms: u64,
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub p99_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MonetizationKpis {
    pub iap_revenue_usd_cents_today: u64,
    pub iap_transactions_today: u64,
    pub paying_users_today: u64,
    pub arpdau_cents: f64,
    pub arppu_cents: f64,
    pub payer_conversion_pct: f64,
    pub kching_spent_cashshop_today: u64,
    pub kching_converted_to_astrals_today: u64,
    pub cashshop_purchases_today: u64,
    pub gacha_wishes_today: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DailyTrendPoint {
    pub day_utc: String,
    pub dau: u64,
    pub new_users: u64,
    pub peak_ccu: u64,
    pub sessions_started: u64,
    pub town_chats: u64,
    pub whispers: u64,
    pub iap_revenue_cents: u64,
    pub paying_users: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GameObservabilitySummary {
    pub schema: String,
    pub generated_at: String,
    pub day_utc: String,
    pub live_ccu: u64,
    pub peak_ccu_today: u64,
    pub dau: u64,
    pub wau: u64,
    pub mau: u64,
    pub dau_mau_stickiness_pct: f64,
    pub new_users_today: u64,
    pub returning_users_today: u64,
    pub d1_retention_pct: Option<f64>,
    pub d7_retention_pct: Option<f64>,
    pub total_registered_accounts: u64,
    pub auth_logins_today: u64,
    pub auth_failures_today: u64,
    pub town_chats_today: u64,
    pub whispers_today: u64,
    pub sessions: SessionDurationStats,
    pub monetization: MonetizationKpis,
    pub world_popularity_today: BTreeMap<String, u64>,
    pub hero_popularity_today: BTreeMap<String, u64>,
    pub daily_trend_14d: Vec<DailyTrendPoint>,
    pub event_ring: ObsSummary,
}

/// Zero-PII asynchronous telemetry event shipped from the container to Cloudflare D1.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TelemetrySinkEvent {
    DailyActive {
        day_utc: String,
        account_hash: String,
        seen_at: String,
    },
    SessionEnded {
        session_id: String,
        account_hash: String,
        realm_id: String,
        world_slug: String,
        hero_id: String,
        status: String,
        started_at: String,
        ended_at: String,
        duration_ms: u64,
        chat_count: u64,
        zone_transfers: u64,
    },
    DailyMetricsSnapshot {
        day_utc: String,
        registrations: u64,
        logins: u64,
        auth_failures: u64,
        peak_ccu: u64,
        sessions_started: u64,
        sessions_completed: u64,
        total_session_ms: u64,
        town_chats: u64,
        whispers: u64,
        cashshop_purchases: u64,
        gacha_wishes: u64,
        iap_transactions: u64,
        iap_revenue_cents: u64,
        updated_at: String,
    },
}

/// Computes exact nearest-rank percentile over a mutable slice of durations.
pub fn percentile_u64(samples: &mut [u64], pct: f64) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let clamped = pct.clamp(0.0, 100.0);
    let idx = (((clamped / 100.0) * (samples.len().saturating_sub(1) as f64)).round() as usize)
        .min(samples.len() - 1);
    samples[idx]
}
