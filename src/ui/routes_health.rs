// [LAYER: UI]
//! Health, readiness, and client online bootstrap discovery endpoints.

use axum::extract::State;
use axum::response::Response;
use serde_json::json;

use crate::core::HeavensGameFabric;
use crate::ui::http_helpers::json_ok;

pub async fn health(State(fabric): State<HeavensGameFabric>) -> Response {
    let (pvp_depth, dungeon_depth) = fabric.matchmaking().queue_depths();
    json_ok(json!({
        "ok": true,
        "service": "heav3ns-server",
        "version": env!("CARGO_PKG_VERSION"),
        "lifecycle": fabric.lifecycle_phase(),
        "ledger_backend": fabric.ledger().backend_label(),
        "assets_backend": fabric.assets().backend_label(),
        "coordination_backend": fabric.coordination().backend_label(),
        "active_presence": fabric.list_presence(None).len(),
        "active_udp_peers": fabric.udp_relay().active_peer_count(),
        "pvp_queue_depth": pvp_depth,
        "dungeon_queue_depth": dungeon_depth,
    }))
}

pub async fn readyz(State(fabric): State<HeavensGameFabric>) -> Response {
    let healthy = fabric.ledger().is_healthy();
    json_ok(json!({
        "ready": healthy,
        "ledger": fabric.ledger().backend_label(),
        "assets": fabric.assets().backend_label(),
        "coordination": fabric.coordination().backend_label(),
        "stream_topics": fabric.stream_hub().active_topics(),
    }))
}

pub async fn bootstrap(State(fabric): State<HeavensGameFabric>) -> Response {
    json_ok(json!({
        "ok": true,
        "service": "heav3ns-server",
        "online_mode": true,
        "asset_base_url": fabric.public_asset_base_url(),
        "capabilities": {
            "auth_sessions": true,
            "cloud_profile_sync": true,
            "knc_tcp_tunnel": "/v1/tcp-tunnel/9300",
            "knc_udp_tunnel": "/v1/udp-tunnel/9401",
            "live_sse_stream": "/v1/events/stream",
            "guilds": true,
            "sparring_rooms": true,
            "pvp_queue": "/v1/pvp/arena/enqueue",
            "dungeon_queue": "/api/dungeon/queue",
        },
        "release_policy": {
            "initial_release_pvp_disabled": true,
            "sparring_stage_combat_enabled": true,
            "dungeon_combat_enabled": true,
        }
    }))
}
