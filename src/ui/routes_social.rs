// [LAYER: UI]
//! Social routes: Guilds, Sparring/Roleplay Rooms, Village Presence, Chat, and Live SSE Stream.

use std::convert::Infallible;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::Response;
use axum::Json;
use futures_util::stream::Stream;
use serde::Deserialize;
use serde_json::json;

use crate::core::HeavensGameFabric;
use crate::domain::types::VillagePresenceEntry;
use crate::ui::http_helpers::{error_response, json_ok, require_principal};

#[derive(Debug, Deserialize)]
pub struct CreateGuildPayload {
    pub name: String,
    pub emblem: Option<String>,
    pub tagline: Option<String>,
    pub nickname: String,
    pub hero_id: String,
    pub second_class_id: String,
}

#[derive(Debug, Deserialize)]
pub struct JoinGuildPayload {
    pub nickname: String,
    pub hero_id: String,
    pub second_class_id: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateSparringPayload {
    pub host_nickname: String,
    pub host_hero_id: String,
    pub channel_id: Option<String>,
    pub mode: Option<String>,
    pub theme: Option<String>,
    pub mood: Option<String>,
    pub title: String,
    pub scenario: Option<String>,
    pub stage_slug: Option<String>,
    pub max_players: Option<usize>,
    #[serde(default)]
    pub rp_room_only: bool,
    #[serde(default)]
    pub is_ai_harness: bool,
    #[serde(default)]
    pub model_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct JoinSparringPayload {
    pub nickname: String,
    pub hero_id: String,
    #[serde(default)]
    pub preferred_slot: Option<usize>,
    #[serde(default)]
    pub rp_room_only: bool,
    #[serde(default)]
    pub is_ai_harness: bool,
    #[serde(default)]
    pub model_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ChroniclePayload {
    pub sender: String,
    pub kind: Option<String>,
    pub text: String,
}

#[derive(Debug, Deserialize)]
pub struct PresenceHeartbeatPayload {
    pub unit_uid: i64,
    pub nickname: String,
    pub hero_id: String,
    pub second_class_id: String,
    pub world_slug: String,
    pub map_id: Option<i32>,
    pub pos: [f32; 3],
    pub is_right: Option<bool>,
    pub pose_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SendChatPayload {
    pub channel: Option<String>,
    pub world_slug: Option<String>,
    pub sender_nick: String,
    pub message: String,
}

#[derive(Debug, Deserialize)]
pub struct PresenceQuery {
    pub world_slug: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct StreamQuery {
    pub topic: Option<String>,
    pub last_event_id: Option<u64>,
}

pub async fn list_guilds(State(fabric): State<HeavensGameFabric>) -> Response {
    json_ok(json!({ "ok": true, "guilds": fabric.ledger().list_guilds() }))
}

pub async fn create_guild(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<CreateGuildPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.create_guild(
        &principal,
        &req.name,
        req.emblem.as_deref().unwrap_or("👑"),
        req.tagline.as_deref().unwrap_or(""),
        &req.nickname,
        &req.hero_id,
        &req.second_class_id,
    ) {
        Ok(guild) => json_ok(json!({ "ok": true, "guild": guild })),
        Err(e) => error_response(e),
    }
}

pub async fn join_guild(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(guild_id): Path<String>,
    Json(req): Json<JoinGuildPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.join_guild(
        &principal,
        &guild_id,
        &req.nickname,
        &req.hero_id,
        &req.second_class_id,
    ) {
        Ok(guild) => json_ok(json!({ "ok": true, "guild": guild })),
        Err(e) => error_response(e),
    }
}

pub async fn leave_guild(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(guild_id): Path<String>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.leave_guild(&principal, &guild_id) {
        Ok(left) => json_ok(json!({ "ok": true, "left": left })),
        Err(e) => error_response(e),
    }
}

pub async fn list_sparring_rooms(State(fabric): State<HeavensGameFabric>) -> Response {
    json_ok(json!({ "ok": true, "rooms": fabric.ledger().list_sparring_rooms() }))
}

pub async fn get_sparring_room(
    State(fabric): State<HeavensGameFabric>,
    Path(room_id): Path<String>,
) -> Response {
    match fabric.ledger().get_sparring_room(&room_id) {
        Some(room) => json_ok(json!({ "ok": true, "room": room })),
        None => error_response(crate::domain::error::ServerError::NotFound(
            "Sparring/RP room not found.".to_string(),
        )),
    }
}

pub async fn create_sparring_room(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<CreateSparringPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let enforce_rp = req.rp_room_only || req.is_ai_harness;
    let mode = if enforce_rp {
        "roleplay_room"
    } else {
        req.mode.as_deref().unwrap_or("free_training")
    };
    let channel_id = if enforce_rp {
        req.channel_id.as_deref().unwrap_or("PCC_ROLEPLAY")
    } else {
        req.channel_id.as_deref().unwrap_or("PCC_FREE")
    };
    let max_players = if enforce_rp {
        req.max_players.unwrap_or(4).clamp(2, 4)
    } else {
        req.max_players.unwrap_or(8)
    };
    match fabric.create_sparring_room(
        &principal,
        &req.host_nickname,
        &req.host_hero_id,
        channel_id,
        mode,
        req.theme.as_deref().unwrap_or("fantasy"),
        req.mood.as_deref().unwrap_or("twilight"),
        &req.title,
        req.scenario.as_deref().unwrap_or(""),
        req.stage_slug.as_deref().unwrap_or("training_room"),
        max_players,
    ) {
        Ok(room) => {
            let final_room = if req.is_ai_harness || req.model_id.is_some() {
                fabric
                    .tag_sparring_host_slot(&room.room_id, req.is_ai_harness, req.model_id)
                    .unwrap_or(room)
            } else {
                room
            };
            json_ok(json!({ "ok": true, "room": final_room }))
        }
        Err(e) => error_response(e),
    }
}

pub async fn join_sparring_room(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(room_id): Path<String>,
    Json(req): Json<JoinSparringPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.join_sparring_room_with_options(
        &principal,
        &room_id,
        &req.nickname,
        &req.hero_id,
        req.preferred_slot,
        req.rp_room_only,
        req.is_ai_harness,
        req.model_id,
    ) {
        Ok(room) => json_ok(json!({ "ok": true, "room": room })),
        Err(e) => error_response(e),
    }
}

pub async fn leave_sparring_room(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(room_id): Path<String>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    match fabric.leave_sparring_room(&principal, &room_id) {
        Ok(room) => json_ok(json!({ "ok": true, "room": room })),
        Err(e) => error_response(e),
    }
}

pub async fn append_chronicle(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(room_id): Path<String>,
    Json(req): Json<ChroniclePayload>,
) -> Response {
    if let Err(e) = require_principal(&fabric, &headers) {
        return error_response(e);
    }
    match fabric.append_sparring_chronicle(
        &room_id,
        &req.sender,
        req.kind.as_deref().unwrap_or("dialogue"),
        &req.text,
    ) {
        Ok(entry) => json_ok(json!({ "ok": true, "entry": entry })),
        Err(e) => error_response(e),
    }
}

pub async fn list_presence(
    State(fabric): State<HeavensGameFabric>,
    Query(q): Query<PresenceQuery>,
) -> Response {
    let entries = fabric.list_presence(q.world_slug.as_deref());
    json_ok(json!({ "ok": true, "players": entries }))
}

pub async fn heartbeat_presence(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<PresenceHeartbeatPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let entry = VillagePresenceEntry {
        account_id: principal.account_id,
        user_uid: principal.user_uid,
        unit_uid: req.unit_uid,
        nickname: req.nickname,
        hero_id: req.hero_id,
        second_class_id: req.second_class_id,
        world_slug: req.world_slug.clone(),
        map_id: req.map_id.unwrap_or(20_000),
        pos: req.pos,
        is_right: req.is_right.unwrap_or(true),
        pose_id: req.pose_id,
        last_seen_ms: chrono::Utc::now().timestamp_millis(),
    };
    fabric.upsert_presence(entry);
    let peers = fabric.list_presence(Some(&req.world_slug));
    json_ok(json!({ "ok": true, "peers": peers }))
}

pub async fn send_chat(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Json(req): Json<SendChatPayload>,
) -> Response {
    let principal = match require_principal(&fabric, &headers) {
        Ok(p) => p,
        Err(e) => return error_response(e),
    };
    let msg = fabric.record_and_publish_chat_with_meta(
        req.channel.as_deref().unwrap_or("village"),
        "elrios-main",
        req.world_slug.as_deref().unwrap_or("ruben_village"),
        Some(principal.account_id.clone()),
        principal.user_uid,
        &req.sender_nick,
        &req.message,
    );
    json_ok(json!({ "ok": true, "message": msg }))
}

/// Real-time Server-Sent Events (SSE) stream with `Last-Event-ID` replay & keepalive.
pub async fn events_stream(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Query(q): Query<StreamQuery>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let topic = q.topic.unwrap_or_else(|| "global:chat".to_string());
    let since_id = q
        .last_event_id
        .or_else(|| {
            headers
                .get("last-event-id")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
        })
        .unwrap_or(0);

    // Only replay missed SSE frames when the client explicitly supplies a positive Last-Event-ID
    // cursor from an active session drop; fresh logins/relogs (`since_id == 0`) NEVER see old chat!
    let backlog = if since_id > 0 {
        fabric.stream_hub().backlog_since(&topic, since_id)
    } else {
        Vec::new()
    };
    let mut rx = fabric.stream_hub().subscribe(&topic);

    let stream = async_stream::stream! {
        for ev in backlog {
            let data = serde_json::to_string(&ev.data).unwrap_or_else(|_| "{}".to_string());
            yield Ok(Event::default().id(ev.id.to_string()).event(ev.event).data(data));
        }
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    let data = serde_json::to_string(&ev.data).unwrap_or_else(|_| "{}".to_string());
                    yield Ok(Event::default().id(ev.id.to_string()).event(ev.event).data(data));
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    yield Ok(Event::default().event("stream.gap").data(format!("{{\"skipped\":{skipped}}}")));
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keepalive"),
    )
}
