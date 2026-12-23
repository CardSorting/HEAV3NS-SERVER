// [LAYER: CORE]
//! Composition root and library entrypoint for `heav3ns-server`.
//! Mirrors GALXAI's `src/lib.rs` constructors (`build_in_memory_fabric`, `build_fabric`).

pub mod api;
pub mod core;
pub mod domain;
pub mod infrastructure;
pub mod plumbing;
pub mod ui;

use std::path::PathBuf;
use std::sync::Arc;

use crate::core::HeavensGameFabric;
use crate::domain::error::ServerError;
use crate::infrastructure::broccoli_queue::BroccoliJobQueue;
use crate::infrastructure::cf_coordination::HybridCoordinationSubstrate;
use crate::infrastructure::crypto_vault::AesGcmCredentialVault;
use crate::infrastructure::ledger::HybridGameLedger;
use crate::infrastructure::storage::HybridAssetStore;
use crate::infrastructure::stream_hub::HybridStreamHub;

pub struct ServerRuntimeConfig {
    pub data_dir: Option<PathBuf>,
    pub assets_dir: Option<PathBuf>,
    pub master_secret: String,
    pub internal_secret: String,
    pub admin_key: String,
    pub public_asset_base_url: String,
    pub cf_coordination_url: Option<String>,
    pub cf_stream_hub_url: Option<String>,
}

impl Default for ServerRuntimeConfig {
    fn default() -> Self {
        Self {
            data_dir: None,
            assets_dir: None,
            master_secret: "heav3ns-local-dev-master-secret-32b".to_string(),
            internal_secret: "heav3ns-local-dev-internal-secret".to_string(),
            admin_key: "heav3ns-local-dev-admin-key".to_string(),
            public_asset_base_url: "/staging/assets".to_string(),
            cf_coordination_url: None,
            cf_stream_hub_url: None,
        }
    }
}

pub fn build_in_memory_fabric() -> HeavensGameFabric {
    build_fabric(ServerRuntimeConfig::default()).expect("in-memory fabric init cannot fail")
}

pub fn build_fabric(cfg: ServerRuntimeConfig) -> Result<HeavensGameFabric, ServerError> {
    let (ledger, job_queue) = match cfg.data_dir {
        Some(ref dir) => (
            Arc::new(HybridGameLedger::open_local(dir)?),
            Arc::new(BroccoliJobQueue::open_local(dir)?),
        ),
        None => (
            Arc::new(HybridGameLedger::in_memory()),
            Arc::new(BroccoliJobQueue::in_memory()),
        ),
    };
    let assets = Arc::new(HybridAssetStore::new(cfg.assets_dir));
    let vault = Arc::new(AesGcmCredentialVault::new(
        cfg.master_secret,
        cfg.internal_secret,
    ));
    let coordination = Arc::new(HybridCoordinationSubstrate::new(cfg.cf_coordination_url));
    let stream_hub = Arc::new(HybridStreamHub::new(cfg.cf_stream_hub_url));

    Ok(HeavensGameFabric::new(
        ledger,
        assets,
        vault,
        coordination,
        stream_hub,
        job_queue,
        cfg.admin_key,
        cfg.public_asset_base_url,
    ))
}
