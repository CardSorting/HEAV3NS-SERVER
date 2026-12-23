// [LAYER: UI]
//! Matchmaking routes matching the exact HTTP contracts of `HEAV3NS-CLIENT`'s
//! `PvpQueueClient` (`/v1/pvp/arena/*`) and `DungeonQueueClient` (`/api/dungeon/queue*`).

use axum::extract::{Path, State};
use axum::response::Response;
use axum::Json;
use serde::Deserialize;
use serde_json::json;

use crate::core::HeavensGameFabric;
use crate::ui::http_helpers::{error_response, json_ok};

#[derive(Debug, Deserialize)]
pub struct PvpEnqueuePayload {
    pub username: String,
    pub unit_uid: i64,
    pub match_type: String,
    pub region: Option<String>,
    pub ping_ms: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct DungeonEnqueuePayload {
    pub dungeon_id: i32,
    pub difficulty: Option<i32>,
    pub mode: Option<i32>,
    pub unit_uid: i64,
    pub username: String,
}

#[derive(Debug, Deserialize)]
pub struct DungeonCancelPayload {
    pub unit_uid: i64,
}

pub async fn pvp_enqueue(
    State(fabric): State<HeavensGameFabric>,
    Json(req): Json<PvpEnqueuePayload>,
) -> Response {
    if let Err(e) = fabric.economics().check_matchmaking_allowed() {
        return error_response(e);
    }
    let (ticket, depth, est_wait_ms) = fabric.matchmaking().enqueue_pvp(
        req.unit_uid,
        req.username,
        req.match_type,
        req.region.unwrap_or_else(|| "global".to_string()),
        req.ping_ms.unwrap_or(25),
    );
    json_ok(json!({
        "ok": true,
        "queued": true,
        "in_match": ticket.matched,
        "match_id": ticket.match_id,
        "world_id": ticket.map_world_id,
        "queue_depth": depth,
        "estimated_wait_ms": est_wait_ms,
    }))
}

pub async fn pvp_poll(
    State(fabric): State<HeavensGameFabric>,
    Path(unit_uid): Path<i64>,
) -> Response {
    let (ticket_opt, depth) = fabric.matchmaking().poll_pvp(unit_uid);
    match ticket_opt {
        Some(t) => json_ok(json!({
            "ok": true,
            "queued": true,
            "in_match": t.matched,
            "match_id": t.match_id,
            "world_id": t.map_world_id,
            "map_id": t.map_world_id,
            "queue_depth": depth,
            "estimated_wait_ms": if t.matched { 1000 } else { 5000 },
        })),
        None => json_ok(json!({
            "ok": true,
            "queued": false,
            "in_match": false,
            "queue_depth": depth,
        })),
    }
}

pub async fn pvp_heartbeat(
    State(fabric): State<HeavensGameFabric>,
    Path(unit_uid): Path<i64>,
) -> Response {
    let alive = fabric.matchmaking().heartbeat_pvp(unit_uid);
    json_ok(json!({ "ok": true, "alive": alive }))
}

pub async fn pvp_cancel(
    State(fabric): State<HeavensGameFabric>,
    Path(unit_uid): Path<i64>,
) -> Response {
    let removed = fabric.matchmaking().cancel_pvp(unit_uid);
    json_ok(json!({ "ok": true, "cancelled": removed }))
}

pub async fn dungeon_enqueue(
    State(fabric): State<HeavensGameFabric>,
    Json(req): Json<DungeonEnqueuePayload>,
) -> Response {
    if let Err(e) = fabric.economics().check_matchmaking_allowed() {
        return error_response(e);
    }
    let (ticket, waiting, est_wait_secs) = fabric.matchmaking().enqueue_dungeon(
        req.unit_uid,
        req.username,
        req.dungeon_id,
        req.difficulty.unwrap_or(0),
        req.mode.unwrap_or(0),
    );
    json_ok(json!({
        "ok": true,
        "waiting": waiting,
        "estimated_wait_secs": est_wait_secs,
        "room_uid": ticket.room_uid,
        "dungeon_id": ticket.dungeon_id,
        "difficulty": ticket.difficulty,
    }))
}

pub async fn dungeon_cancel(
    State(fabric): State<HeavensGameFabric>,
    Json(req): Json<DungeonCancelPayload>,
) -> Response {
    let cancelled = fabric.matchmaking().cancel_dungeon(req.unit_uid);
    json_ok(json!({ "ok": true, "cancelled": cancelled }))
}

pub async fn dungeon_poll(
    State(fabric): State<HeavensGameFabric>,
    Path(unit_uid): Path<i64>,
) -> Response {
    let ticket = fabric.matchmaking().poll_dungeon(unit_uid);
    json_ok(json!({
        "ok": true,
        "queued": ticket.is_some(),
        "ticket": ticket,
    }))
}
