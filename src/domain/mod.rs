// [LAYER: DOMAIN]
//! Pure Domain-Driven Design aggregates, value objects, errors, and formal `I*` interfaces.
//! Hard Invariant: 0% I/O. Never imports from `infrastructure`, `core`, or `ui`.

pub mod economics;
pub mod error;
pub mod iap;
pub mod interfaces;
pub mod observability;
pub mod partition_lanes;
pub mod queue;
pub mod settlement;
pub mod types;
pub mod workload;
pub mod world_sync;

pub use economics::*;
pub use error::ServerError;
pub use iap::*;
pub use observability::*;
pub use partition_lanes::*;
pub use queue::*;
pub use settlement::*;
pub use types::*;
pub use workload::*;
pub use world_sync::*;
