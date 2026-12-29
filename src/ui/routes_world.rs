// [LAYER: UI]
//! Multi-Tenant Live Shared-World & Town Multiplayer WebSocket (`WS /v1/world/ws/:world_slug`)
//! and World Instance Population Directory (`GET /v1/worlds/instances`).
//!
//! Zenith Streaming & Tenant Hardening (`ADR-0007`, GALXAI `ADR-0008`/`ADR-0009`/`ADR-0014`/`REPORT-043`):
//! - Per-room lock-isolated hot path via cached `RoomHandle` (zero global lock on move/chat/AOI).
//! - Hard `8 KiB` inbound frame cap (`CloseFrame 1009`), `10s` pre-Hello handshake timeout
//!   (`CloseFrame 4002`), and server-initiated `20s` Ping / `45s` zombie eviction (`CloseFrame 4009`).
//! - Bounded `64`-frame outbound MPSC queue + dedicated writer task with `16`-strike slow-consumer
//!   eviction (`CloseFrame 4008`) and priority `oneshot<CloseFrame>` termination.
//! - Zero-rewind seamless resume (`resume_from_seq` replays missed event-log frames without rewinding
//!   positions behind the newer authoritative snapshot) + monotonic `last_sent_seq` deduplication +
//!   explicit `stream_gap` self-healing + on-demand `sync_request` reconciliation.
//! - Instant `CloseFrame 4001` eviction on account containment, per-realm quarantine, or duplicate
//!   authenticated account reconnect (`PeerSuperseded`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::Response;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, oneshot};
use uuid::Uuid;

use crate::core::world_instance::{
    sanitize_realm_id, sanitize_world_slug, RoomHandle, SequencedWorldEvent, WorldAvatarState,
    WorldBroadcastEvent, WorldInstanceHub, WorldReplayOutcome, DEFAULT_REALM_ID,
};
use crate::core::HeavensGameFabric;
use crate::domain::observability::GameSessionStatus;
use crate::domain::types::{Principal, VillagePresenceEntry};
use crate::ui::http_helpers::{json_ok, require_principal};

const OUTBOUND_QUEUE_CAP: usize = 64;
const MAX_BACKPRESSURE_STRIKES: u32 = 16;
const MAX_WORLD_WS_FRAME_BYTES: usize = 8_192;
const MOVE_LIMIT_PER_SEC: u32 = 25;
const CHAT_LIMIT_PER_3SEC: u32 = 5;
const SYNC_REQ_LIMIT_PER_5SEC: u32 = 2;
const HELLO_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const SERVER_PING_IDLE_THRESHOLD: Duration = Duration::from_secs(25);
const ZOMBIE_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

fn deserialize_nullable_field<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Some(Option::deserialize(deserializer)?))
}

#[derive(Debug, Deserialize)]
pub struct WorldWsQuery {
    pub token: Option<String>,
    pub realm_id: Option<String>,
    pub channel: Option<String>,
    pub resume_from_seq: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct WorldInstancesQuery {
    pub realm_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientWorldMessage {
    Hello {
        token: Option<String>,
        realm_id: Option<String>,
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
        resume_from_seq: Option<u64>,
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
        #[serde(default, deserialize_with = "deserialize_nullable_field")]
        mount_id: Option<Option<String>>,
        #[serde(default, deserialize_with = "deserialize_nullable_field")]
        pet_id: Option<Option<String>>,
    },
    ZoneTransfer {
        target_world_slug: String,
        target_realm_id: Option<String>,
        pos: Option<[f32; 3]>,
        channel_id: Option<String>,
    },
    Chat {
        message: String,
    },
    Whisper {
        to_peer_id: String,
        message: String,
    },
    SyncRequest {},
    Ping {
        ts: Option<i64>,
    },
}

struct RateWindow {
    window_start: Instant,
    window_len: Duration,
    max_events: u32,
    count: u32,
}

impl RateWindow {
    fn new(window_len: Duration, max_events: u32) -> Self {
        Self {
            window_start: Instant::now(),
            window_len,
            max_events,
            count: 0,
        }
    }

    fn allow(&mut self) -> bool {
        let now = Instant::now();
        if now.duration_since(self.window_start) >= self.window_len {
            self.window_start = now;
            self.count = 0;
        }
        if self.count >= self.max_events {
            return false;
        }
        self.count += 1;
        true
    }
}

pub async fn list_world_instances(
    State(fabric): State<HeavensGameFabric>,
    Query(q): Query<WorldInstancesQuery>,
) -> Response {
    let (total_online, instances) = fabric
        .world_hub()
        .list_instances_filtered(q.realm_id.as_deref());
    let telemetry = fabric.world_hub().telemetry();
    let realms = fabric.world_hub().list_realms();
    json_ok(json!({
        "ok": true,
        "total_online": total_online,
        "instances": instances,
        "realms": realms,
        "telemetry": telemetry,
    }))
}

pub async fn world_instance_ws(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(world_slug): Path<String>,
    Query(q): Query<WorldWsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    WorldInstanceHub::ensure_tick_loop(Arc::clone(fabric.world_hub()));
    let clean_slug = sanitize_world_slug(&world_slug);
    let initial_realm = q
        .realm_id
        .as_deref()
        .map(sanitize_realm_id)
        .unwrap_or_else(|| DEFAULT_REALM_ID.to_string());
    let edge_principal = require_principal(&fabric, &headers).ok();
    ws.on_upgrade(move |socket| {
        handle_world_socket(
            socket,
            fabric,
            initial_realm,
            clean_slug,
            q.token,
            edge_principal,
            q.channel,
            q.resume_from_seq,
        )
    })
}

enum EnqueueStatus {
    Sent,
    DroppedSlowWarning,
    EvictSlowConsumer,
    Closed,
}

fn enqueue_message(
    out_tx: &mpsc::Sender<Message>,
    strikes: &mut u32,
    hub: &WorldInstanceHub,
    realm_id: &str,
    peer_id: &str,
    msg: Message,
) -> EnqueueStatus {
    match out_tx.try_send(msg) {
        Ok(()) => {
            *strikes = 0;
            EnqueueStatus::Sent
        }
        Err(mpsc::error::TrySendError::Full(_)) => {
            *strikes += 1;
            if *strikes >= MAX_BACKPRESSURE_STRIKES {
                hub.record_slow_consumer_drop(realm_id, peer_id);
                EnqueueStatus::EvictSlowConsumer
            } else {
                EnqueueStatus::DroppedSlowWarning
            }
        }
        Err(mpsc::error::TrySendError::Closed(_)) => EnqueueStatus::Closed,
    }
}

fn enqueue_json(
    out_tx: &mpsc::Sender<Message>,
    strikes: &mut u32,
    hub: &WorldInstanceHub,
    realm_id: &str,
    peer_id: &str,
    val: Value,
) -> EnqueueStatus {
    enqueue_message(
        out_tx,
        strikes,
        hub,
        realm_id,
        peer_id,
        Message::Text(val.to_string()),
    )
}

fn format_sequenced_event_for_peer(
    hub: &WorldInstanceHub,
    room: &RoomHandle,
    peer_id: &str,
    env: &SequencedWorldEvent,
) -> Option<Value> {
    let mut val = match &env.event {
        WorldBroadcastEvent::PlayerMove { peer_id: pid, .. } if pid == peer_id => return None,
        WorldBroadcastEvent::PlayerJoin { avatar, .. } if avatar.peer_id == peer_id => return None,
        WorldBroadcastEvent::PlayerLeave { peer_id: pid, .. } if pid == peer_id => return None,
        WorldBroadcastEvent::PlayerAppearance { avatar } if avatar.peer_id == peer_id => {
            return None
        }
        WorldBroadcastEvent::WorldDeltaBatch { server_ms, deltas } => {
            let filtered = hub.filter_batch_for_peer_in_room(room, peer_id, deltas);
            if filtered.is_empty() {
                return None;
            }
            json!({
                "type": "world_delta_batch",
                "server_ms": server_ms,
                "deltas": filtered,
            })
        }
        WorldBroadcastEvent::WorldWhisper {
            from_peer_id,
            to_peer_id,
            ..
        } => {
            // Strict O(1) ADR-0008 whisper privacy gate: ONLY sender & target receive it!
            if peer_id != from_peer_id && peer_id != to_peer_id {
                return None;
            }
            serde_json::to_value(&env.event).ok()?
        }
        WorldBroadcastEvent::RealmQuarantined { .. }
        | WorldBroadcastEvent::PeerSuperseded { .. } => return None,
        _ => serde_json::to_value(&env.event).ok()?,
    };
    if let Some(obj) = val.as_object_mut() {
        obj.insert("seq".to_string(), json!(env.seq));
        obj.insert("realm_id".to_string(), json!(env.realm_id));
        obj.insert("generation_epoch".to_string(), json!(env.generation_epoch));
    }
    Some(val)
}

#[allow(clippy::too_many_arguments)]
async fn handle_world_socket(
    socket: WebSocket,
    fabric: HeavensGameFabric,
    initial_realm: String,
    initial_world: String,
    query_token: Option<String>,
    edge_principal: Option<Principal>,
    query_channel: Option<String>,
    query_resume_seq: Option<u64>,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(OUTBOUND_QUEUE_CAP);
    let (close_tx, mut close_rx) = oneshot::channel::<CloseFrame<'static>>();

    // Dedicated outbound writer task so stalled consumers NEVER block broadcast/select loops.
    let writer_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                Ok(cf) = &mut close_rx => {
                    let _ = ws_tx.send(Message::Close(Some(cf))).await;
                    break;
                }
                maybe_msg = out_rx.recv() => {
                    let Some(msg) = maybe_msg else {
                        break;
                    };
                    if ws_tx.send(msg).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    let (tunnel_id, mut cancel_rx) = fabric.session_bridge().register_knc_tunnel();
    let peer_id = format!("peer_{}", &Uuid::new_v4().simple().to_string()[..16]);

    let connected_at = Instant::now();
    let mut last_activity = Instant::now();
    let mut last_server_ping = Instant::now();
    let mut hello_completed = false;
    let mut active_realm = initial_realm.clone();
    let mut current_avatar: Option<WorldAvatarState> = None;
    let mut current_room: Option<RoomHandle> = None;
    let mut room_rx: Option<broadcast::Receiver<SequencedWorldEvent>> = None;
    let mut last_sent_seq: u64 = 0;
    let mut backpressure_strikes: u32 = 0;
    let mut move_limiter = RateWindow::new(Duration::from_secs(1), MOVE_LIMIT_PER_SEC);
    let mut chat_limiter = RateWindow::new(Duration::from_secs(3), CHAT_LIMIT_PER_3SEC);
    let mut sync_req_limiter = RateWindow::new(Duration::from_secs(5), SYNC_REQ_LIMIT_PER_5SEC);
    let mut close_tx_opt = Some(close_tx);

    let mut liveness_interval = tokio::time::interval(Duration::from_secs(2));
    liveness_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let send_terminal_close = |close_slot: &mut Option<oneshot::Sender<CloseFrame<'static>>>,
                               code: u16,
                               reason: String| {
        if let Some(tx) = close_slot.take() {
            let _ = tx.send(CloseFrame {
                code,
                reason: reason.into(),
            });
        }
    };

    // Optional instant auth if token provided in query string or verified at Cloudflare Edge
    let initial_principal = query_token
        .as_deref()
        .and_then(|t| fabric.authenticate_bearer(t).ok())
        .or(edge_principal);
    if let Some(ref p) = initial_principal {
        fabric.session_bridge().bind_knc_identity(
            &tunnel_id,
            &p.account_id,
            None,
            Some(format!("{initial_realm}:{initial_world}")),
        );
    }

    loop {
        tokio::select! {
            _ = liveness_interval.tick() => {
                if !hello_completed && connected_at.elapsed() >= HELLO_HANDSHAKE_TIMEOUT {
                    fabric.world_hub().record_hello_timeout(&active_realm, &peer_id);
                    send_terminal_close(&mut close_tx_opt, 4002, "hello_timeout".to_string());
                    break;
                }
                if hello_completed {
                    if last_activity.elapsed() >= ZOMBIE_IDLE_TIMEOUT {
                        fabric.world_hub().record_zombie_timeout(&active_realm, &peer_id);
                        send_terminal_close(&mut close_tx_opt, 4009, "heartbeat_timeout".to_string());
                        break;
                    }
                    if last_activity.elapsed() >= SERVER_PING_IDLE_THRESHOLD
                        && last_server_ping.elapsed() >= SERVER_PING_IDLE_THRESHOLD
                    {
                        last_server_ping = Instant::now();
                        let _ = enqueue_message(
                            &out_tx,
                            &mut backpressure_strikes,
                            fabric.world_hub(),
                            &active_realm,
                            &peer_id,
                            Message::Ping(b"hb".to_vec()),
                        );
                    }
                }
            }
            changed = cancel_rx.changed() => {
                if changed.is_ok() {
                    let reason_opt = cancel_rx.borrow().clone();
                    if let Some(reason) = reason_opt {
                        send_terminal_close(&mut close_tx_opt, 4001, reason);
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
                match maybe_room_ev {
                    Some(Ok(env)) => {
                        match &env.event {
                            WorldBroadcastEvent::RealmQuarantined { reason, .. } => {
                                send_terminal_close(
                                    &mut close_tx_opt,
                                    4001,
                                    format!("realm_quarantined:{reason}"),
                                );
                                break;
                            }
                            WorldBroadcastEvent::PeerSuperseded { superseded_peer_id, reason } => {
                                if superseded_peer_id == &peer_id {
                                    send_terminal_close(&mut close_tx_opt, 4001, reason.clone());
                                    break;
                                }
                                continue;
                            }
                            _ => {}
                        }
                        // Monotonic seq deduplication: never re-deliver events already covered by snapshot/replay
                        if env.seq <= last_sent_seq {
                            continue;
                        }
                        if let Some(ref room) = current_room {
                            if let Some(val) = format_sequenced_event_for_peer(
                                fabric.world_hub(),
                                room,
                                &peer_id,
                                &env,
                            ) {
                                last_sent_seq = env.seq;
                                match enqueue_json(
                                    &out_tx,
                                    &mut backpressure_strikes,
                                    fabric.world_hub(),
                                    &active_realm,
                                    &peer_id,
                                    val,
                                ) {
                                    EnqueueStatus::EvictSlowConsumer => {
                                        send_terminal_close(
                                            &mut close_tx_opt,
                                            4008,
                                            "slow_consumer_evicted".to_string(),
                                        );
                                        break;
                                    }
                                    EnqueueStatus::Closed => break,
                                    EnqueueStatus::Sent | EnqueueStatus::DroppedSlowWarning => {}
                                }
                            } else {
                                last_sent_seq = env.seq;
                            }
                        }
                    }
                    Some(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                        // Explicit stream_gap + authoritative full snapshot self-healing (zero ghost drift!)
                        fabric.world_hub().record_gap_signaled();
                        if let Some(ref room) = current_room {
                            let snap = fabric.world_hub().snapshot_for_room(room);
                            last_sent_seq = snap.room_seq;
                            let gap_frame = json!({
                                "type": "stream_gap",
                                "reason": "consumer_lagged",
                                "skipped": skipped,
                                "realm_id": snap.realm_id,
                                "generation_epoch": snap.generation_epoch,
                                "current_seq": snap.room_seq,
                            });
                            let snap_frame = json!({
                                "type": "world_snapshot",
                                "self_peer_id": peer_id,
                                "realm_id": snap.realm_id,
                                "world_slug": snap.world_slug,
                                "channel_id": snap.channel_id,
                                "generation_epoch": snap.generation_epoch,
                                "room_seq": snap.room_seq,
                                "online_count": snap.players.len(),
                                "players": snap.players,
                            });
                            let s1 = enqueue_json(
                                &out_tx,
                                &mut backpressure_strikes,
                                fabric.world_hub(),
                                &active_realm,
                                &peer_id,
                                gap_frame,
                            );
                            let s2 = enqueue_json(
                                &out_tx,
                                &mut backpressure_strikes,
                                fabric.world_hub(),
                                &active_realm,
                                &peer_id,
                                snap_frame,
                            );
                            if matches!(s1, EnqueueStatus::EvictSlowConsumer)
                                || matches!(s2, EnqueueStatus::EvictSlowConsumer)
                            {
                                send_terminal_close(
                                    &mut close_tx_opt,
                                    4008,
                                    "slow_consumer_evicted".to_string(),
                                );
                                break;
                            }
                            if matches!(s1, EnqueueStatus::Closed) || matches!(s2, EnqueueStatus::Closed) {
                                break;
                            }
                        }
                    }
                    Some(Err(broadcast::error::RecvError::Closed)) => {
                        room_rx = None;
                    }
                    None => {}
                }
            }
            maybe_msg = ws_rx.next() => {
                let Some(Ok(msg)) = maybe_msg else {
                    break;
                };
                last_activity = Instant::now();
                match msg {
                    Message::Text(txt) => {
                        if txt.len() > MAX_WORLD_WS_FRAME_BYTES {
                            fabric
                                .world_hub()
                                .record_oversized_frame(&active_realm, &peer_id, txt.len());
                            send_terminal_close(
                                &mut close_tx_opt,
                                1009,
                                "frame_too_large".to_string(),
                            );
                            break;
                        }
                        let Ok(cmd) = serde_json::from_str::<ClientWorldMessage>(&txt) else {
                            continue;
                        };
                        match cmd {
                            ClientWorldMessage::Hello {
                                token,
                                realm_id,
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
                                resume_from_seq,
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
                                let resolved_realm = realm_id
                                    .as_deref()
                                    .map(sanitize_realm_id)
                                    .unwrap_or_else(|| initial_realm.clone());
                                active_realm = resolved_realm.clone();
                                if let Some(ref aid) = acc_id {
                                    fabric.session_bridge().bind_knc_identity(
                                        &tunnel_id,
                                        aid,
                                        unit_uid,
                                        Some(format!("{resolved_realm}:{initial_world}")),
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
                                    realm_id: resolved_realm,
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
                                let resume_seq = resume_from_seq.or(query_resume_seq);
                                match fabric.world_hub().join_or_transfer(avatar, pref_ch, resume_seq) {
                                    Ok(joined) => {
                                        hello_completed = true;
                                        sync_presence_mirror(&fabric, &joined.avatar);
                                        if let WorldReplayOutcome::Gap {
                                            requested_after,
                                            oldest_available,
                                            current_seq,
                                        } = &joined.replay
                                        {
                                            let gap_val = json!({
                                                "type": "stream_gap",
                                                "reason": "replay_ring_evicted",
                                                "requested_after": requested_after,
                                                "oldest_available": oldest_available,
                                                "current_seq": current_seq,
                                                "realm_id": joined.avatar.realm_id,
                                                "generation_epoch": joined.generation_epoch,
                                            });
                                            if matches!(
                                                enqueue_json(
                                                    &out_tx,
                                                    &mut backpressure_strikes,
                                                    fabric.world_hub(),
                                                    &active_realm,
                                                    &peer_id,
                                                    gap_val,
                                                ),
                                                EnqueueStatus::Closed | EnqueueStatus::EvictSlowConsumer
                                            ) {
                                                break;
                                            }
                                        }
                                        let resumed_meta = match &joined.replay {
                                            WorldReplayOutcome::Replayed {
                                                requested_after,
                                                events,
                                                ..
                                            } => Some((*requested_after, events.len())),
                                            _ => None,
                                        };
                                        let payload = json!({
                                            "type": "world_snapshot",
                                            "self_peer_id": joined.avatar.peer_id,
                                            "realm_id": joined.avatar.realm_id,
                                            "world_slug": joined.avatar.world_slug,
                                            "channel_id": joined.avatar.channel_id,
                                            "generation_epoch": joined.generation_epoch,
                                            "room_seq": joined.room_seq,
                                            "resumed_from_seq": resumed_meta.map(|(a, _)| a),
                                            "online_count": joined.snapshot.len(),
                                            "players": joined.snapshot,
                                        });
                                        let room_handle = joined.room;
                                        fabric.obs().start_game_session(
                                            &peer_id,
                                            joined.avatar.account_id.as_deref(),
                                            &joined.avatar.realm_id,
                                            &joined.avatar.world_slug,
                                            &joined.avatar.hero_id,
                                        );
                                        current_avatar = Some(joined.avatar);
                                        current_room = Some(Arc::clone(&room_handle));
                                        room_rx = Some(joined.rx);
                                        last_sent_seq = joined.room_seq;
                                        if matches!(
                                            enqueue_json(
                                                &out_tx,
                                                &mut backpressure_strikes,
                                                fabric.world_hub(),
                                                &active_realm,
                                                &peer_id,
                                                payload,
                                            ),
                                            EnqueueStatus::Closed | EnqueueStatus::EvictSlowConsumer
                                        ) {
                                            break;
                                        }
                                        // Zero-rewind replay: snapshot already contains authoritative positions at
                                        // `joined.room_seq`, so replay ONLY append-only event-log frames (`WorldChat`)
                                        // missed since `resume_from_seq` in strictly ascending seq order!
                                        if let WorldReplayOutcome::Replayed { events, .. } = joined.replay {
                                            for ev in events {
                                                if !matches!(ev.event, WorldBroadcastEvent::WorldChat { .. }) {
                                                    continue;
                                                }
                                                if let Some(val) = format_sequenced_event_for_peer(
                                                    fabric.world_hub(),
                                                    &room_handle,
                                                    &peer_id,
                                                    &ev,
                                                ) {
                                                    if matches!(
                                                        enqueue_json(
                                                            &out_tx,
                                                            &mut backpressure_strikes,
                                                            fabric.world_hub(),
                                                            &active_realm,
                                                            &peer_id,
                                                            val,
                                                        ),
                                                        EnqueueStatus::Closed | EnqueueStatus::EvictSlowConsumer
                                                    ) {
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        send_terminal_close(
                                            &mut close_tx_opt,
                                            4001,
                                            err.to_string(),
                                        );
                                        break;
                                    }
                                }
                            }
                            ClientWorldMessage::Move {
                                pos,
                                vel,
                                is_right,
                                anim_state,
                                pose_id,
                            } => {
                                if !move_limiter.allow() {
                                    fabric
                                        .world_hub()
                                        .record_inbound_throttle(&active_realm, &peer_id);
                                    continue;
                                }
                                if let Some(ref room) = current_room {
                                    if let Some(updated) = fabric.world_hub().update_movement_in_room(
                                        room,
                                        &peer_id,
                                        pos,
                                        vel.unwrap_or([0.0, 0.0, 0.0]),
                                        is_right.unwrap_or(true),
                                        anim_state.unwrap_or_else(|| "wait".to_string()),
                                        pose_id,
                                    ) {
                                        sync_presence_mirror(&fabric, &updated);
                                        fabric.obs().note_session_hero_change(&peer_id, &updated.hero_id);
                                        current_avatar = Some(updated);
                                    }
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
                                if let Some(ref room) = current_room {
                                    if let Some(updated) = fabric.world_hub().update_appearance_in_room(
                                        room,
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
                                        fabric.obs().note_session_hero_change(&peer_id, &updated.hero_id);
                                        current_avatar = Some(updated);
                                    }
                                }
                            }
                            ClientWorldMessage::ZoneTransfer {
                                target_world_slug,
                                target_realm_id,
                                pos,
                                channel_id,
                            } => {
                                if let Some(mut cur) = current_avatar.clone() {
                                    if let Some(tr) = target_realm_id {
                                        cur.realm_id = sanitize_realm_id(&tr);
                                    }
                                    cur.world_slug = sanitize_world_slug(&target_world_slug);
                                    if let Some(p) = pos {
                                        cur.pos = p;
                                    }
                                    cur.vel = [0.0, 0.0, 0.0];
                                    cur.anim_state = "wait".to_string();
                                    match fabric.world_hub().join_or_transfer(
                                        cur,
                                        channel_id.as_deref(),
                                        None,
                                    ) {
                                        Ok(joined) => {
                                            active_realm = joined.avatar.realm_id.clone();
                                            if let Some(ref aid) = joined.avatar.account_id {
                                                fabric.session_bridge().bind_knc_identity(
                                                    &tunnel_id,
                                                    aid,
                                                    if joined.avatar.unit_uid > 0 {
                                                        Some(joined.avatar.unit_uid)
                                                    } else {
                                                        None
                                                    },
                                                    Some(format!(
                                                        "{}:{}",
                                                        joined.avatar.realm_id,
                                                        joined.avatar.world_slug
                                                    )),
                                                );
                                            }
                                            sync_presence_mirror(&fabric, &joined.avatar);
                                            fabric.obs().note_session_zone_transfer(
                                                &peer_id,
                                                &joined.avatar.world_slug,
                                            );
                                            let payload = json!({
                                                "type": "world_snapshot",
                                                "self_peer_id": joined.avatar.peer_id,
                                                "realm_id": joined.avatar.realm_id,
                                                "world_slug": joined.avatar.world_slug,
                                                "channel_id": joined.avatar.channel_id,
                                                "generation_epoch": joined.generation_epoch,
                                                "room_seq": joined.room_seq,
                                                "online_count": joined.snapshot.len(),
                                                "players": joined.snapshot,
                                            });
                                            current_avatar = Some(joined.avatar);
                                            current_room = Some(joined.room);
                                            room_rx = Some(joined.rx);
                                            last_sent_seq = joined.room_seq;
                                            if matches!(
                                                enqueue_json(
                                                    &out_tx,
                                                    &mut backpressure_strikes,
                                                    fabric.world_hub(),
                                                    &active_realm,
                                                    &peer_id,
                                                    payload,
                                                ),
                                                EnqueueStatus::Closed | EnqueueStatus::EvictSlowConsumer
                                            ) {
                                                break;
                                            }
                                        }
                                        Err(err) => {
                                            send_terminal_close(
                                                &mut close_tx_opt,
                                                4001,
                                                err.to_string(),
                                            );
                                            break;
                                        }
                                    }
                                }
                            }
                            ClientWorldMessage::Chat { message } => {
                                if !chat_limiter.allow() {
                                    fabric
                                        .world_hub()
                                        .record_inbound_throttle(&active_realm, &peer_id);
                                    continue;
                                }
                                if let Some(ref room) = current_room {
                                    if let Some((av, clean_msg)) = fabric
                                        .world_hub()
                                        .broadcast_chat_in_room(room, &peer_id, &message)
                                    {
                                        let _ = fabric.record_and_publish_chat_with_meta(
                                            "town",
                                            &av.realm_id,
                                            &av.world_slug,
                                            av.account_id.clone(),
                                            av.unit_uid,
                                            &av.nickname,
                                            &clean_msg,
                                        );
                                    }
                                }
                            }
                            ClientWorldMessage::Whisper {
                                to_peer_id,
                                message,
                            } => {
                                if !chat_limiter.allow() {
                                    fabric
                                        .world_hub()
                                        .record_inbound_throttle(&active_realm, &peer_id);
                                    continue;
                                }
                                if let Some((sender, recipient, clean_msg)) = fabric
                                    .world_hub()
                                    .send_whisper_with_meta(&peer_id, &to_peer_id, &message)
                                {
                                    let _ = fabric.record_whisper_log(
                                        &sender.realm_id,
                                        &sender.world_slug,
                                        sender.account_id.clone(),
                                        sender.unit_uid,
                                        &sender.nickname,
                                        recipient.account_id.clone(),
                                        &recipient.nickname,
                                        &clean_msg,
                                    );
                                }
                            }
                            ClientWorldMessage::SyncRequest {} => {
                                if !sync_req_limiter.allow() {
                                    fabric
                                        .world_hub()
                                        .record_inbound_throttle(&active_realm, &peer_id);
                                    continue;
                                }
                                if let Some(ref room) = current_room {
                                    let snap = fabric.world_hub().snapshot_for_room(room);
                                    last_sent_seq = snap.room_seq;
                                    let payload = json!({
                                        "type": "world_snapshot",
                                        "self_peer_id": peer_id,
                                        "realm_id": snap.realm_id,
                                        "world_slug": snap.world_slug,
                                        "channel_id": snap.channel_id,
                                        "generation_epoch": snap.generation_epoch,
                                        "room_seq": snap.room_seq,
                                        "online_count": snap.players.len(),
                                        "players": snap.players,
                                    });
                                    if matches!(
                                        enqueue_json(
                                            &out_tx,
                                            &mut backpressure_strikes,
                                            fabric.world_hub(),
                                            &active_realm,
                                            &peer_id,
                                            payload,
                                        ),
                                        EnqueueStatus::Closed | EnqueueStatus::EvictSlowConsumer
                                    ) {
                                        break;
                                    }
                                }
                            }
                            ClientWorldMessage::Ping { ts } => {
                                if matches!(
                                    enqueue_json(
                                        &out_tx,
                                        &mut backpressure_strikes,
                                        fabric.world_hub(),
                                        &active_realm,
                                        &peer_id,
                                        json!({
                                            "type": "pong",
                                            "ts": ts.unwrap_or(0),
                                            "server_ms": Utc::now().timestamp_millis(),
                                        }),
                                    ),
                                    EnqueueStatus::Closed | EnqueueStatus::EvictSlowConsumer
                                ) {
                                    break;
                                }
                            }
                        }
                    }
                    Message::Close(_) => break,
                    Message::Ping(p) => {
                        let _ = enqueue_message(
                            &out_tx,
                            &mut backpressure_strikes,
                            fabric.world_hub(),
                            &active_realm,
                            &peer_id,
                            Message::Pong(p),
                        );
                    }
                    Message::Pong(_) => {}
                    _ => {}
                }
            }
        }
    }

    drop(out_tx);
    let _ = tokio::time::timeout(Duration::from_millis(250), writer_task).await;
    fabric
        .obs()
        .end_game_session(&peer_id, GameSessionStatus::Completed);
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
