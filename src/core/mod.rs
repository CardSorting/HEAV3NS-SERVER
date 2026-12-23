// [LAYER: CORE]
//! Application use-case orchestration, 9-lane workload isolation, lifecycle gate, economic
//! containment, runtime sweeper, KNC/UDP session processors, matchmaking, and telemetry.
//! Binds to infrastructure exclusively via formal `src/domain/interfaces/I*` traits.

pub mod economic_containment;
pub mod fabric;
pub mod game_observability;
pub mod knc_session;
pub mod lifecycle_gate;
pub mod matchmaking;
pub mod partitioned_ledger;
pub mod runtime_sweeper;
pub mod security_telemetry;
pub mod session_bridge;
pub mod settlement;
pub mod udp_relay;
pub mod workload_isolation;
pub mod world_instance;

pub use fabric::HeavensGameFabric;
