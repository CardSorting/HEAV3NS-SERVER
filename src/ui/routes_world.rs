// [LAYER: UI]
//! Live Shared-World & Town Multiplayer WebSocket (`WS /v1/world/ws/:world_slug`) and
//! World Instance Population Directory (`GET /v1/worlds/instances`).
//! Integrated with `SessionContextBridge` so account containment / `revoke-all` closes active
//! town sockets (`CloseFrame 4001`) and immediately broadcasts `player_leave` to peers.

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::response::Response;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::core::world_instance::{sanitize_world_slug, WorldAvatarState, WorldBroadcastEvent};
use crate::core::HeavensGameFabric;
use crate::domain::types::VillagePresenceEntry;
use crate::ui::http_helpers::json_ok;

#[derive(Debug, Deserialize)]
pub struct WorldWsQuery {
    pub token: Option<String>,
    pub channel: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientWorldMessage {
    Hello {
        token: Option<String>,
        nickname: Option<String>,
        hero_id: Option<String>,
        second_class_id: Option<String>,
        unit_uid: Option<i64>,
        level: Option<u32>,
        guild_name: Option<String>,
        guild_emblem: Option<String>,
        pos: Option<[f32; 3]>,
        is_right: Option<bool>,
        channel_id: Option<String>,
        mount_id: Option<String>,
        pet_id: Option<String>,
    },
    Move {
        pos: [f32; 3],
        vel: Option<[f32; 3]>,
        is_right: Option<bool>,
        anim_state: Option<String>,
        pose_id: Option<String>,
    },
    Appearance {
        nickname: Option<String>,
        hero_id: Option<String>,
        second_class_id: Option<String>,
        level: Option<u32>,
        guild_name: Option<String>,
        guild_emblem: Option<String>,
        mount_id: Option<String>,
        pet_id: Option<String>,
    },
    ZoneTransfer {
        target_world_slug: String,
        pos: Option<[f32; 3]>,
        channel_id: Option<String>,
    },
    Chat {
        message: String,
    },
    Ping {
        ts: Option<i64>,
    },
}

pub async fn list_world_instances(State(fabric): State<HeavensGameFabric>) -> Response {
    let (total_online, instances) = fabric.world_hub().list_instances();
    json_ok(json!({
        "ok": true,
        "total_online": total_online,
        "instances": instances,
    }))
}

pub async fn world_instance_ws(
    State(fabric): State<HeavensGameFabric>,
    Path(world_slug): Path<String>,
    Query(q): Query<WorldWsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    let clean_slug = sanitize_world_slug(&world_slug);
    ws.on_upgrade(move |socket| handle_world_socket(socket, fabric, clean_slug, q.token, q.channel))
}

async fn send_json_frame(
    ws_tx: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    val: serde_json::Value,
) -> bool {
    ws_tx.send(Message::Text(val.to_string())).await.is_ok()
}

async fn handle_world_socket(
    socket: WebSocket,
    fabric: HeavensGameFabric,
    initial_world: String,
    query_token: Option<String>,
    query_channel: Option<String>,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (tunnel_id, mut cancel_rx) = fabric.session_bridge().register_knc_tunnel();
    let peer_id = format!("peer_{}", &Uuid::new_v4().simple().to_string()[..16]);

    let mut current_avatar: Option<WorldAvatarState> = None;
    let mut room_rx: Option<broadcast::Receiver<WorldBroadcastEvent>> = None;

    // Optional instant auth if token provided in query string
    let initial_principal = query_token
        .as_deref()
        .and_then(|t| fabric.authenticate_bearer(t).ok());
    if let Some(ref p) = initial_principal {
        fabric.session_bridge().bind_knc_identity(
            &tunnel_id,
            &p.account_id,
            None,
            Some(initial_world.clone()),
        );
    }

    loop {
        tokio::select! {
            changed = cancel_rx.changed() => {
                if changed.is_ok() {
                    let reason_opt = cancel_rx.borrow().clone();
                    if let Some(reason) = reason_opt {
                        let _ = ws_tx
                            .send(Message::Close(Some(CloseFrame {
                                code: 4001,
                                reason: reason.into(),
                            })))
                            .await;
                        break;
                    }
                } else {
                    break;
                }
            }
            maybe_room_ev = async {
                match room_rx.as_mut() {
                    Some(rx) => Some(rx.recv().await),
                    None => std::future::pending().await,
                }
            } => {
                if let Some(Ok(ev)) = maybe_room_ev {
                    // Avoid echoing our own move/join/leave back to ourselves
                    let is_self_echo = match &ev {
                        WorldBroadcastEvent::PlayerMove { peer_id: pid, .. } => pid == &peer_id,
                        WorldBroadcastEvent::PlayerJoin { avatar, .. } => avatar.peer_id == peer_id,
                        WorldBroadcastEvent::PlayerLeave { peer_id: pid, .. } => pid == &peer_id,
                        WorldBroadcastEvent::PlayerAppearance { avatar } => avatar.peer_id == peer_id,
                        WorldBroadcastEvent::WorldChat { .. } => false,
                    };
                    if !is_self_echo {
                        if let Ok(val) = serde_json::to_value(&ev) {
                            if !send_json_frame(&mut ws_tx, val).await {
                                break;
                            }
                        }
                    }
                }
            }
            maybe_msg = ws_rx.next() => {
                let Some(Ok(msg)) = maybe_msg else {
                    break;
                };
                match msg {
                    Message::Text(txt) => {
                        let Ok(cmd) = serde_json::from_str::<ClientWorldMessage>(&txt) else {
                            continue;
                        };
                        match cmd {
                            ClientWorldMessage::Hello {
                                token,
                                nickname,
                                hero_id,
                                second_class_id,
                                unit_uid,
                                level,
                                guild_name,
                                guild_emblem,
                                pos,
                                is_right,
                                channel_id,
                                mount_id,
                                pet_id,
                            } => {
                                let principal = token
                                    .as_deref()
                                    .and_then(|t| fabric.authenticate_bearer(t).ok())
                                    .or_else(|| initial_principal.clone());
                                let (acc_id, user_uid, resolved_guild) = if let Some(ref p) = principal {
                                    let g = fabric.ledger().find_guild_for_account(&p.account_id);
                                    (Some(p.account_id.clone()), p.user_uid, g)
                                } else {
                                    (None, 0, None)
                                };
                                if let Some(ref aid) = acc_id {
                                    fabric.session_bridge().bind_knc_identity(
                                        &tunnel_id,
                                        aid,
                                        unit_uid,
                                        Some(initial_world.clone()),
                                    );
                                }
                                let nick = nickname
                                    .filter(|s| !s.trim().is_empty())
                                    .or_else(|| principal.as_ref().map(|p| p.username.clone()))
                                    .unwrap_or_else(|| format!("Adventurer_{}", &peer_id[5..9]));
                                let avatar = WorldAvatarState {
                                    peer_id: peer_id.clone(),
                                    account_id: acc_id,
                                    user_uid,
                                    unit_uid: unit_uid.unwrap_or(0),
                                    nickname: nick.chars().take(24).collect(),
                                    hero_id: hero_id.unwrap_or_else(|| "elsword".to_string()).to_ascii_lowercase(),
                                    second_class_id: second_class_id.unwrap_or_else(|| "lord_knight".to_string()).to_ascii_lowercase(),
                                    level: level.unwrap_or(65).clamp(1, 99),
                                    guild_name: guild_name.or_else(|| resolved_guild.as_ref().map(|g| g.name.clone())),
                                    guild_emblem: guild_emblem.or_else(|| resolved_guild.as_ref().map(|g| g.emblem.clone())),
                                    world_slug: initial_world.clone(),
                                    channel_id: String::new(),
                                    pos: pos.unwrap_or([0.0, 0.0, 0.0]),
                                    vel: [0.0, 0.0, 0.0],
                                    is_right: is_right.unwrap_or(true),
                                    anim_state: "wait".to_string(),
                                    pose_id: None,
                                    mount_id,
                                    pet_id,
                                    updated_at_ms: Utc::now().timestamp_millis(),
                                };
                                let pref_ch = channel_id.as_deref().or(query_channel.as_deref());
                                let (joined, snapshot, rx) = fabric.world_hub().join_or_transfer(avatar, pref_ch);
                                sync_presence_mirror(&fabric, &joined);
                                let payload = json!({
                                    "type": "world_snapshot",
                                    "self_peer_id": joined.peer_id,
                                    "world_slug": joined.world_slug,
                                    "channel_id": joined.channel_id,
                                    "online_count": snapshot.len(),
                                    "players": snapshot,
                                });
                                current_avatar = Some(joined);
                                room_rx = Some(rx);
                                if !send_json_frame(&mut ws_tx, payload).await {
                                    break;
                                }
                            }
                            ClientWorldMessage::Move {
                                pos,
                                vel,
                                is_right,
                                anim_state,
                                pose_id,
                            } => {
                                if let Some(updated) = fabric.world_hub().update_movement(
                                    &peer_id,
                                    pos,
                                    vel.unwrap_or([0.0, 0.0, 0.0]),
                                    is_right.unwrap_or(true),
                                    anim_state.unwrap_or_else(|| "wait".to_string()),
                                    pose_id,
                                ) {
                                    sync_presence_mirror(&fabric, &updated);
                                    current_avatar = Some(updated);
                                }
                            }
                            ClientWorldMessage::Appearance {
                                nickname,
                                hero_id,
                                second_class_id,
                                level,
                                guild_name,
                                guild_emblem,
                                mount_id,
                                pet_id,
                            } => {
                                if let Some(updated) = fabric.world_hub().update_appearance(
                                    &peer_id,
                                    nickname,
                                    hero_id,
                                    second_class_id,
                                    level,
                                    guild_name,
                                    guild_emblem,
                                    mount_id,
                                    pet_id,
                                ) {
                                    sync_presence_mirror(&fabric, &updated);
                                    current_avatar = Some(updated);
                                }
                            }
                            ClientWorldMessage::ZoneTransfer {
                                target_world_slug,
                                pos,
                                channel_id,
                            } => {
                                if let Some(mut cur) = current_avatar.clone() {
                                    cur.world_slug = sanitize_world_slug(&target_world_slug);
                                    if let Some(p) = pos {
                                        cur.pos = p;
                                    }
                                    cur.vel = [0.0, 0.0, 0.0];
                                    cur.anim_state = "wait".to_string();
                                    let (joined, snapshot, rx) = fabric
                                        .world_hub()
                                        .join_or_transfer(cur, channel_id.as_deref());
                                    if let Some(ref aid) = joined.account_id {
                                        fabric.session_bridge().bind_knc_identity(
                                            &tunnel_id,
                                            aid,
                                            if joined.unit_uid > 0 { Some(joined.unit_uid) } else { None },
                                            Some(joined.world_slug.clone()),
                                        );
                                    }
                                    sync_presence_mirror(&fabric, &joined);
                                    let payload = json!({
                                        "type": "world_snapshot",
                                        "self_peer_id": joined.peer_id,
                                        "world_slug": joined.world_slug,
                                        "channel_id": joined.channel_id,
                                        "online_count": snapshot.len(),
                                        "players": snapshot,
                                    });
                                    current_avatar = Some(joined);
                                    room_rx = Some(rx);
                                    if !send_json_frame(&mut ws_tx, payload).await {
                                        break;
                                    }
                                }
                            }
                            ClientWorldMessage::Chat { message } => {
                                if let Some((av, clean_msg)) = fabric.world_hub().broadcast_chat(&peer_id, &message) {
                                    let _ = fabric.record_and_publish_chat(
                                        "town",
                                        &av.world_slug,
                                        av.unit_uid,
                                        &av.nickname,
                                        &clean_msg,
                                    );
                                }
                            }
                            ClientWorldMessage::Ping { ts } => {
                                if !send_json_frame(&mut ws_tx, json!({
                                    "type": "pong",
                                    "ts": ts.unwrap_or(0),
                                    "server_ms": Utc::now().timestamp_millis(),
                                })).await {
                                    break;
                                }
                            }
                        }
                    }
                    Message::Close(_) => break,
                    Message::Ping(p) => {
                        let _ = ws_tx.send(Message::Pong(p)).await;
                    }
                    _ => {}
                }
            }
        }
    }

    fabric.world_hub().leave(&peer_id);
    fabric.session_bridge().unregister_knc_tunnel(&tunnel_id);
}

fn sync_presence_mirror(fabric: &HeavensGameFabric, av: &WorldAvatarState) {
    fabric.upsert_presence(VillagePresenceEntry {
        account_id: av.account_id.clone().unwrap_or_else(|| av.peer_id.clone()),
        user_uid: av.user_uid,
        unit_uid: av.unit_uid,
        nickname: av.nickname.clone(),
        hero_id: av.hero_id.clone(),
        second_class_id: av.second_class_id.clone(),
        world_slug: av.world_slug.clone(),
        map_id: 20_000,
        pos: av.pos,
        is_right: av.is_right,
        pose_id: av.pose_id.clone(),
        last_seen_ms: av.updated_at_ms,
    });
}
