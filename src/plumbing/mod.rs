// [LAYER: PLUMBING]
//! Leaf stateless primitives: poison-free synchronization, cryptography, KNC/UDP wire codecs,
//! secret redaction, 16-shard LRU cache, storage telemetry, IO cycle guard, and Gradient2+AIMD math.
//! Never imports from `domain`, `core`, `infrastructure`, or `ui`.

pub mod adaptive_codec;
pub mod crypto;
pub mod io_loop_guard;
pub mod knc_security;
pub mod secret_redactor;
pub mod sharded_lru;
pub mod storage_telemetry;
pub mod sync;
pub mod udp_protocol;
pub mod work_coordination_math;
