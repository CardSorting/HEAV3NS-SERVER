// [LAYER: DOMAIN]
//! Pure Settlement, Finality, Durable Tx Idempotency, and Knowledge Reconciliation domain contracts.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettlementStatus {
    Pending,
    Finalized,
    Uncertain,
    Reconciled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DurableTxOutcome {
    pub tx_id: String,
    pub account_id: String,
    pub scope: String,
    pub payload_sha256: String,
    pub status: SettlementStatus,
    pub status_code: u16,
    pub response_body: Value,
    pub wal_seq: u64,
    pub receipt_hash: String,
    pub created_at: String,
    pub finalized_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalityAuditReport {
    pub verified: bool,
    pub total_finalized_txs: usize,
    pub uncertain_holds: usize,
    pub audit_chain_valid: bool,
    pub audit_events_count: usize,
    pub latest_audit_hash: String,
    pub wal_seq: u64,
    pub wal_generation: u64,
    pub active_sessions_bridged: usize,
    pub active_knc_tunnels: usize,
    pub active_udp_tunnels: usize,
    pub duplicate_work_coalesced_total: u64,
    pub cross_restart_replays_total: u64,
    pub payload_mismatch_blocks_total: u64,
    pub anomalies: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CashShopDeliveryMode {
    #[default]
    Locker,
    Equip,
    Bag,
    Gift,
}

impl CashShopDeliveryMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Locker => "locker",
            Self::Equip => "equip",
            Self::Bag => "bag",
            Self::Gift => "gift",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CashShopPurchaseLine {
    pub item_id: String,
    pub product_no: Option<u64>,
    pub product_id: Option<u64>,
    pub name: Option<String>,
    pub category_label: Option<String>,
    pub archetype: Option<String>,
    pub hero_id: Option<String>,
    pub price_kc: i64,
    pub quantity: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CashShopPurchaseOrder {
    pub items: Vec<CashShopPurchaseLine>,
    pub delivery_mode: CashShopDeliveryMode,
    pub gift_recipient: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionBridgeSummary {
    pub account_id: String,
    pub session_version: u64,
    pub active_knc_tunnels: usize,
    pub active_udp_units: Vec<i64>,
    pub active_presence_worlds: Vec<String>,
}
