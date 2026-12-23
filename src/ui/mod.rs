// [LAYER: UI]
//! HTTP, WebSocket, and SSE gateway modules (Axum).
//! Never imports `infrastructure` directly; routes all actions through `core::HeavensGameFabric`.

pub mod http_helpers;
pub mod middleware;
pub mod routes_admin;
pub mod routes_assets;
pub mod routes_auth;
pub mod routes_health;
pub mod routes_iap;
pub mod routes_matchmaking;
pub mod routes_profile;
pub mod routes_social;
pub mod routes_tunnels;
pub mod routes_world;
pub mod workload_guard;
