// [LAYER: DOMAIN]
//! Pure domain In-App Purchase (IAP) SKU catalog, dual-store (Apple StoreKit 2 & Google Play
//! Billing v7) receipt value objects, First-Time 2x Bonus math, and Blessing Pass stacking rules.
//! Hard Invariant: 0% I/O.

use serde::{Deserialize, Serialize};

pub const MAX_BLESSING_STACK_DAYS: i64 = 180;
pub const BLESSING_DAILY_ASTRALS: i64 = 90;
pub const MAX_KC_CONVERT_PER_TX: i64 = 100_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IapPlatform {
    Apple,
    Google,
    Sandbox,
}

impl IapPlatform {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Apple => "apple",
            Self::Google => "google",
            Self::Sandbox => "sandbox",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IapProductKind {
    Consumable,
    NonRenewingPass,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IapPurchaseState {
    Purchased,
    Pending,
    Revoked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IapSkuSpec {
    pub product_id: &'static str,
    pub title: &'static str,
    pub subtitle: &'static str,
    pub kind: IapProductKind,
    pub usd_cents: u32,
    pub display_price_usd: &'static str,
    pub base_kching: i64,
    pub first_time_bonus_kching: i64,
    pub repeat_bonus_kching: i64,
    pub blessing_days: i64,
    pub badge: Option<&'static str>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IapCatalogEntry {
    pub product_id: String,
    pub title: String,
    pub subtitle: String,
    pub kind: IapProductKind,
    pub usd_cents: u32,
    pub display_price_usd: String,
    pub base_kching: i64,
    pub first_time_bonus_kching: i64,
    pub repeat_bonus_kching: i64,
    pub blessing_days: i64,
    pub badge: Option<String>,
    pub first_time_bonus_available: bool,
    pub effective_bonus_kching: i64,
    pub total_kching: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifiedStoreReceipt {
    pub platform: IapPlatform,
    pub environment: String,
    pub product_id: String,
    pub store_tx_id: String,
    pub original_tx_id: Option<String>,
    pub app_account_token: Option<String>,
    pub purchase_state: IapPurchaseState,
    pub purchased_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum IapWebhookEvent {
    Refunded {
        platform: IapPlatform,
        store_tx_id: String,
        reason: String,
    },
    Revoked {
        platform: IapPlatform,
        store_tx_id: String,
        reason: String,
    },
    ConsumptionRequested {
        platform: IapPlatform,
        store_tx_id: String,
    },
    Ignored {
        notification_type: String,
    },
}

/// Canonical Cross-Platform SKU Catalog (identical Product IDs in App Store Connect & Google Play Console).
pub const CANONICAL_IAP_SKUS: &[IapSkuSpec] = &[
    IapSkuSpec {
        product_id: "com.heav3ns.pass.astral_blessing_30d",
        title: "Blessing of the Astral Sky",
        subtitle: "300 instant K-Ching + 90 Astrals/day for 30 days (2,700 Astrals)",
        kind: IapProductKind::NonRenewingPass,
        usd_cents: 499,
        display_price_usd: "$4.99",
        base_kching: 300,
        first_time_bonus_kching: 0,
        repeat_bonus_kching: 0,
        blessing_days: 30,
        badge: Some("BEST VALUE"),
    },
    IapSkuSpec {
        product_id: "com.heav3ns.kc.pack_60",
        title: "60 K-Ching Pouch",
        subtitle: "Starter crystal pouch for Boutique items & Astral Wishes",
        kind: IapProductKind::Consumable,
        usd_cents: 99,
        display_price_usd: "$0.99",
        base_kching: 60,
        first_time_bonus_kching: 60,
        repeat_bonus_kching: 0,
        blessing_days: 0,
        badge: None,
    },
    IapSkuSpec {
        product_id: "com.heav3ns.kc.pack_300",
        title: "300 K-Ching Casket",
        subtitle: "Boutique accessories & 1:1 Astrals conversion",
        kind: IapProductKind::Consumable,
        usd_cents: 499,
        display_price_usd: "$4.99",
        base_kching: 300,
        first_time_bonus_kching: 300,
        repeat_bonus_kching: 30,
        blessing_days: 0,
        badge: None,
    },
    IapSkuSpec {
        product_id: "com.heav3ns.kc.pack_980",
        title: "980 K-Ching Chest",
        subtitle: "Ideal for outfits, pets, or 10× Astral Wishes",
        kind: IapProductKind::Consumable,
        usd_cents: 1499,
        display_price_usd: "$14.99",
        base_kching: 980,
        first_time_bonus_kching: 980,
        repeat_bonus_kching: 110,
        blessing_days: 0,
        badge: Some("POPULAR"),
    },
    IapSkuSpec {
        product_id: "com.heav3ns.kc.pack_1980",
        title: "1,980 K-Ching Reliquary",
        subtitle: "Full 6-piece costume sets & multi-pull Astrals",
        kind: IapProductKind::Consumable,
        usd_cents: 2999,
        display_price_usd: "$29.99",
        base_kching: 1980,
        first_time_bonus_kching: 1980,
        repeat_bonus_kching: 260,
        blessing_days: 0,
        badge: None,
    },
    IapSkuSpec {
        product_id: "com.heav3ns.kc.pack_3280",
        title: "3,280 K-Ching Vault",
        subtitle: "Collector's Boutique & Starlight Wish reserve",
        kind: IapProductKind::Consumable,
        usd_cents: 4999,
        display_price_usd: "$49.99",
        base_kching: 3280,
        first_time_bonus_kching: 3280,
        repeat_bonus_kching: 600,
        blessing_days: 0,
        badge: None,
    },
    IapSkuSpec {
        product_id: "com.heav3ns.kc.pack_6480",
        title: "6,480 K-Ching Treasury",
        subtitle: "Maximum Astralyn treasury + highest bonus yield",
        kind: IapProductKind::Consumable,
        usd_cents: 9999,
        display_price_usd: "$99.99",
        base_kching: 6480,
        first_time_bonus_kching: 6480,
        repeat_bonus_kching: 1600,
        blessing_days: 0,
        badge: Some("MAX BONUS"),
    },
];

pub fn find_iap_sku(product_id: &str) -> Option<&'static IapSkuSpec> {
    let trimmed = product_id.trim();
    CANONICAL_IAP_SKUS
        .iter()
        .find(|sku| sku.product_id == trimmed)
}

/// Computes `(paid_kching, bonus_kching, blessing_days, consumed_first_time_bonus)`.
pub fn compute_iap_grant(
    sku: &IapSkuSpec,
    already_claimed_first_bonus: bool,
) -> (i64, i64, i64, bool) {
    let has_first = sku.first_time_bonus_kching > 0 && !already_claimed_first_bonus;
    let bonus = if has_first {
        sku.first_time_bonus_kching
    } else {
        sku.repeat_bonus_kching
    };
    (sku.base_kching, bonus, sku.blessing_days, has_first)
}

/// Extends Blessing of the Astral Sky expiry capped strictly at `MAX_BLESSING_STACK_DAYS` (180 days).
pub fn compute_blessing_extension(
    current_expires_ms: Option<i64>,
    now_ms: i64,
    add_days: i64,
) -> Result<i64, String> {
    if add_days <= 0 {
        return Ok(current_expires_ms.unwrap_or(now_ms));
    }
    let day_ms: i64 = 86_400_000;
    let max_expiry = now_ms.saturating_add(MAX_BLESSING_STACK_DAYS.saturating_mul(day_ms));
    let base = current_expires_ms.unwrap_or(now_ms).max(now_ms);
    let next = base.saturating_add(add_days.saturating_mul(day_ms));
    if next > max_expiry {
        return Err(format!(
            "Blessing pass cannot exceed {MAX_BLESSING_STACK_DAYS} days remaining."
        ));
    }
    Ok(next)
}

pub fn build_catalog_for_claimed(claimed_first_skus: &[String]) -> Vec<IapCatalogEntry> {
    CANONICAL_IAP_SKUS
        .iter()
        .map(|sku| {
            let already = claimed_first_skus.iter().any(|s| s == sku.product_id);
            let (paid, bonus, blessing_days, first_avail) = compute_iap_grant(sku, already);
            IapCatalogEntry {
                product_id: sku.product_id.to_string(),
                title: sku.title.to_string(),
                subtitle: sku.subtitle.to_string(),
                kind: sku.kind,
                usd_cents: sku.usd_cents,
                display_price_usd: sku.display_price_usd.to_string(),
                base_kching: paid,
                first_time_bonus_kching: sku.first_time_bonus_kching,
                repeat_bonus_kching: sku.repeat_bonus_kching,
                blessing_days,
                badge: sku.badge.map(str::to_string),
                first_time_bonus_available: first_avail,
                effective_bonus_kching: bonus,
                total_kching: paid + bonus,
            }
        })
        .collect()
}
