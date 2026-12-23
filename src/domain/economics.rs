// [LAYER: DOMAIN]
//! Pure Economic Containment & Cost-Center Bulkhead policies (`ADR-0011`, `PB-008`).
//! Specialized for `HEAV3NS-CLIENT` economy: Cash Shop settlement, Gacha Wish rolls,
//! profile sync writes, and KNC session admission.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GameCostCenterKind {
    CashShopSettlement,
    GachaWishRoll,
    ProfileSyncWrite,
    KncHandshake,
    AssetCdnRead,
}

impl GameCostCenterKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CashShopSettlement => "cashshop_settlement",
            Self::GachaWishRoll => "gacha_wish_roll",
            Self::ProfileSyncWrite => "profile_sync_write",
            Self::KncHandshake => "knc_handshake",
            Self::AssetCdnRead => "asset_cdn_read",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EconomicContainmentPolicy {
    pub revision: u64,
    pub cashshop_enabled: bool,
    pub gacha_wish_enabled: bool,
    pub matchmaking_enabled: bool,
    pub registration_enabled: bool,
    pub global_max_cashshop: usize,
    pub per_account_max_cashshop: usize,
    pub global_max_gacha: usize,
    pub per_account_max_gacha: usize,
    pub updated_by: String,
    pub updated_at: String,
}

impl Default for EconomicContainmentPolicy {
    fn default() -> Self {
        Self {
            revision: 1,
            cashshop_enabled: true,
            gacha_wish_enabled: true,
            matchmaking_enabled: true,
            registration_enabled: true,
            global_max_cashshop: 32,
            per_account_max_cashshop: 4,
            global_max_gacha: 64,
            per_account_max_gacha: 4,
            updated_by: "system".to_string(),
            updated_at: "1970-01-01T00:00:00Z".to_string(),
        }
    }
}
