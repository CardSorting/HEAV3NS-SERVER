// [LAYER: CORE]
//! Authoritative Real-Time Shared-World & Town Instance Hub (`WorldInstanceHub`).
//! Powers live MMORPG co-presence across all towns/zones (`ruben_village`, `elder_village`,
//! `velder_village`, `hamel_village`, `guild_hall`, etc.) with automatic channel overflow
//! (`ch-1..ch-N`, 64 players/channel), atomic zero-reconnect zone transfers, movement delta fanout,
//! live appearance/pose/mount updates, town chat bubbles, and immediate containment eviction.

use std::collections::HashMap;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::plumbing::sync::SharedState;

pub const MAX_PLAYERS_PER_CHANNEL: usize = 64;
const ROOM_BROADCAST_CAPACITY: usize = 512;
const COORD_LIMIT: f32 = 1_000_000.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorldAvatarState {
    pub peer_id: String,
    pub account_id: Option<String>,
    pub user_uid: i64,
    pub unit_uid: i64,
    pub nickname: String,
    pub hero_id: String,
    pub second_class_id: String,
    pub level: u32,
    pub guild_name: Option<String>,
    pub guild_emblem: Option<String>,
    pub world_slug: String,
    pub channel_id: String,
    pub pos: [f32; 3],
    pub vel: [f32; 3],
    pub is_right: bool,
    pub anim_state: String,
    pub pose_id: Option<String>,
    pub mount_id: Option<String>,
    pub pet_id: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorldBroadcastEvent {
    PlayerJoin {
        avatar: WorldAvatarState,
        online_count: usize,
    },
    PlayerLeave {
        peer_id: String,
        nickname: String,
        world_slug: String,
        channel_id: String,
        online_count: usize,
    },
    PlayerMove {
        peer_id: String,
        pos: [f32; 3],
        vel: [f32; 3],
        is_right: bool,
        anim_state: String,
        pose_id: Option<String>,
        updated_at_ms: i64,
    },
    PlayerAppearance {
        avatar: WorldAvatarState,
    },
    WorldChat {
        peer_id: String,
        sender_nick: String,
        message: String,
        world_slug: String,
        channel_id: String,
        created_at: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorldInstanceSummary {
    pub world_slug: String,
    pub channel_id: String,
    pub player_count: usize,
    pub capacity: usize,
}

struct WorldChannelRoom {
    world_slug: String,
    channel_id: String,
    players: HashMap<String, WorldAvatarState>,
    tx: broadcast::Sender<WorldBroadcastEvent>,
}

#[derive(Default)]
struct HubInner {
    rooms: HashMap<(String, String), WorldChannelRoom>,
    peer_location: HashMap<String, (String, String)>,
}

pub struct WorldInstanceHub {
    inner: SharedState<HubInner>,
}

impl Default for WorldInstanceHub {
    fn default() -> Self {
        Self::new()
    }
}

pub fn sanitize_world_slug(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .take(64)
        .collect();
    if cleaned.is_empty() {
        "ruben_village".to_string()
    } else {
        cleaned
    }
}

pub fn sanitize_vec3(v: [f32; 3]) -> [f32; 3] {
    [
        if v[0].is_finite() {
            v[0].clamp(-COORD_LIMIT, COORD_LIMIT)
        } else {
            0.0
        },
        if v[1].is_finite() {
            v[1].clamp(-COORD_LIMIT, COORD_LIMIT)
        } else {
            0.0
        },
        if v[2].is_finite() {
            v[2].clamp(-COORD_LIMIT, COORD_LIMIT)
        } else {
            0.0
        },
    ]
}

impl WorldInstanceHub {
    pub fn new() -> Self {
        Self {
            inner: SharedState::default(),
        }
    }

    fn choose_channel_locked(
        inner: &HubInner,
        world_slug: &str,
        preferred_channel: Option<&str>,
    ) -> String {
        if let Some(pref) = preferred_channel.map(str::trim).filter(|s| !s.is_empty()) {
            let key = (world_slug.to_string(), pref.to_string());
            let count = inner.rooms.get(&key).map(|r| r.players.len()).unwrap_or(0);
            if count < MAX_PLAYERS_PER_CHANNEL {
                return pref.to_string();
            }
        }
        for idx in 1..=32u32 {
            let ch = format!("ch-{idx}");
            let key = (world_slug.to_string(), ch.clone());
            let count = inner.rooms.get(&key).map(|r| r.players.len()).unwrap_or(0);
            if count < MAX_PLAYERS_PER_CHANNEL {
                return ch;
            }
        }
        "ch-1".to_string()
    }

    fn leave_locked(inner: &mut HubInner, peer_id: &str) {
        let Some(old_loc) = inner.peer_location.remove(peer_id) else {
            return;
        };
        let mut remove_room = false;
        if let Some(room) = inner.rooms.get_mut(&old_loc) {
            if let Some(removed) = room.players.remove(peer_id) {
                let online_count = room.players.len();
                let _ = room.tx.send(WorldBroadcastEvent::PlayerLeave {
                    peer_id: removed.peer_id,
                    nickname: removed.nickname,
                    world_slug: room.world_slug.clone(),
                    channel_id: room.channel_id.clone(),
                    online_count,
                });
            }
            if room.players.is_empty() && room.tx.receiver_count() == 0 {
                remove_room = true;
            }
        }
        if remove_room {
            inner.rooms.remove(&old_loc);
        }
    }

    /// Atomically places `avatar` into `(world_slug, channel_id)` (removing from any prior town),
    /// broadcasts `PlayerJoin` to existing peers, and returns `(assigned_channel, current_players_snapshot, rx)`.
    pub fn join_or_transfer(
        &self,
        mut avatar: WorldAvatarState,
        preferred_channel: Option<&str>,
    ) -> (
        WorldAvatarState,
        Vec<WorldAvatarState>,
        broadcast::Receiver<WorldBroadcastEvent>,
    ) {
        avatar.world_slug = sanitize_world_slug(&avatar.world_slug);
        avatar.pos = sanitize_vec3(avatar.pos);
        avatar.vel = sanitize_vec3(avatar.vel);
        avatar.updated_at_ms = Utc::now().timestamp_millis();

        let mut guard = self.inner.write();
        Self::leave_locked(&mut guard, &avatar.peer_id);

        let channel_id = Self::choose_channel_locked(&guard, &avatar.world_slug, preferred_channel);
        avatar.channel_id = channel_id.clone();

        let room_key = (avatar.world_slug.clone(), channel_id.clone());
        let room = guard
            .rooms
            .entry(room_key.clone())
            .or_insert_with(|| WorldChannelRoom {
                world_slug: avatar.world_slug.clone(),
                channel_id: channel_id.clone(),
                players: HashMap::new(),
                tx: broadcast::channel(ROOM_BROADCAST_CAPACITY).0,
            });

        room.players.insert(avatar.peer_id.clone(), avatar.clone());
        let snapshot: Vec<WorldAvatarState> = room.players.values().cloned().collect();
        let online_count = snapshot.len();
        let rx = room.tx.subscribe();
        let _ = room.tx.send(WorldBroadcastEvent::PlayerJoin {
            avatar: avatar.clone(),
            online_count,
        });
        guard.peer_location.insert(avatar.peer_id.clone(), room_key);
        (avatar, snapshot, rx)
    }

    /// Updates player position/velocity/facing/animation and broadcasts a compact delta to room peers.
    pub fn update_movement(
        &self,
        peer_id: &str,
        pos: [f32; 3],
        vel: [f32; 3],
        is_right: bool,
        anim_state: String,
        pose_id: Option<String>,
    ) -> Option<WorldAvatarState> {
        let clean_pos = sanitize_vec3(pos);
        let clean_vel = sanitize_vec3(vel);
        let clean_anim: String = anim_state.trim().chars().take(32).collect();
        let now_ms = Utc::now().timestamp_millis();

        let mut guard = self.inner.write();
        let loc = guard.peer_location.get(peer_id)?.clone();
        let room = guard.rooms.get_mut(&loc)?;
        let avatar = room.players.get_mut(peer_id)?;
        avatar.pos = clean_pos;
        avatar.vel = clean_vel;
        avatar.is_right = is_right;
        avatar.anim_state = if clean_anim.is_empty() {
            "wait".to_string()
        } else {
            clean_anim
        };
        avatar.pose_id = pose_id;
        avatar.updated_at_ms = now_ms;
        let out = avatar.clone();
        let _ = room.tx.send(WorldBroadcastEvent::PlayerMove {
            peer_id: out.peer_id.clone(),
            pos: out.pos,
            vel: out.vel,
            is_right: out.is_right,
            anim_state: out.anim_state.clone(),
            pose_id: out.pose_id.clone(),
            updated_at_ms: now_ms,
        });
        Some(out)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_appearance(
        &self,
        peer_id: &str,
        nickname: Option<String>,
        hero_id: Option<String>,
        second_class_id: Option<String>,
        level: Option<u32>,
        guild_name: Option<String>,
        guild_emblem: Option<String>,
        mount_id: Option<String>,
        pet_id: Option<String>,
    ) -> Option<WorldAvatarState> {
        let mut guard = self.inner.write();
        let loc = guard.peer_location.get(peer_id)?.clone();
        let room = guard.rooms.get_mut(&loc)?;
        let avatar = room.players.get_mut(peer_id)?;
        if let Some(n) = nickname.filter(|s| !s.trim().is_empty()) {
            avatar.nickname = n.trim().chars().take(24).collect();
        }
        if let Some(h) = hero_id.filter(|s| !s.trim().is_empty()) {
            avatar.hero_id = h.trim().to_ascii_lowercase();
        }
        if let Some(sc) = second_class_id {
            avatar.second_class_id = sc.trim().to_ascii_lowercase();
        }
        if let Some(lv) = level {
            avatar.level = lv.clamp(1, 99);
        }
        if guild_name.is_some() {
            avatar.guild_name = guild_name;
        }
        if guild_emblem.is_some() {
            avatar.guild_emblem = guild_emblem;
        }
        avatar.mount_id = mount_id;
        avatar.pet_id = pet_id;
        avatar.updated_at_ms = Utc::now().timestamp_millis();
        let out = avatar.clone();
        let _ = room.tx.send(WorldBroadcastEvent::PlayerAppearance {
            avatar: out.clone(),
        });
        Some(out)
    }

    pub fn broadcast_chat(
        &self,
        peer_id: &str,
        message: &str,
    ) -> Option<(WorldAvatarState, String)> {
        let clean: String = message.trim().chars().take(240).collect();
        if clean.is_empty() {
            return None;
        }
        let guard = self.inner.read();
        let loc = guard.peer_location.get(peer_id)?;
        let room = guard.rooms.get(loc)?;
        let avatar = room.players.get(peer_id)?.clone();
        let _ = room.tx.send(WorldBroadcastEvent::WorldChat {
            peer_id: avatar.peer_id.clone(),
            sender_nick: avatar.nickname.clone(),
            message: clean.clone(),
            world_slug: room.world_slug.clone(),
            channel_id: room.channel_id.clone(),
            created_at: Utc::now().to_rfc3339(),
        });
        Some((avatar, clean))
    }

    pub fn leave(&self, peer_id: &str) {
        let mut guard = self.inner.write();
        Self::leave_locked(&mut guard, peer_id);
    }

    /// Immediately removes all live town avatars belonging to `account_id` (e.g., on containment / revoke-all).
    pub fn evict_account(&self, account_id: &str) -> usize {
        let mut guard = self.inner.write();
        let to_evict: Vec<String> = guard
            .rooms
            .values()
            .flat_map(|r| r.players.values())
            .filter(|a| a.account_id.as_deref() == Some(account_id))
            .map(|a| a.peer_id.clone())
            .collect();
        let count = to_evict.len();
        for peer_id in to_evict {
            Self::leave_locked(&mut guard, &peer_id);
        }
        count
    }

    pub fn list_instances(&self) -> (usize, Vec<WorldInstanceSummary>) {
        let guard = self.inner.read();
        let mut total = 0usize;
        let mut list: Vec<WorldInstanceSummary> = guard
            .rooms
            .values()
            .filter(|r| !r.players.is_empty())
            .map(|r| {
                total += r.players.len();
                WorldInstanceSummary {
                    world_slug: r.world_slug.clone(),
                    channel_id: r.channel_id.clone(),
                    player_count: r.players.len(),
                    capacity: MAX_PLAYERS_PER_CHANNEL,
                }
            })
            .collect();
        list.sort_by(|a, b| {
            a.world_slug
                .cmp(&b.world_slug)
                .then_with(|| a.channel_id.cmp(&b.channel_id))
        });
        (total, list)
    }

    pub fn total_online(&self) -> usize {
        self.inner
            .read()
            .rooms
            .values()
            .map(|r| r.players.len())
            .sum()
    }
}
