// [LAYER: INFRASTRUCTURE]
//! Concrete infrastructure adapters implementing `src/domain/interfaces/`.
//! Never imports `ui` or concrete `core` orchestrators.

pub mod broccoli_queue;
pub mod cf_coordination;
pub mod crypto_vault;
pub mod d1_mirror;
pub mod iap_verifier;
pub mod ledger;
pub mod remote_snapshot_bridge;
pub mod storage;
pub mod stream_hub;
