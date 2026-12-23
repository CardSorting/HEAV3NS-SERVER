// [LAYER: CORE]
//! Authoritative Multi-Tenant Real-Time Shared-World & Town Instance Hub (`WorldInstanceHub`).
//! Applies GALXAI's `ADR-0008`, `ADR-0009`, `ADR-0014`, and `REPORT-043` streaming invariants:
//! - Three-boundary tenant isolation keyed by `(realm_id, world_slug, channel_id)` with
//!   monotonic `generation_epoch` fencing and per-realm quarantine/recovery.
//! - 20 Hz (`50ms`) server-side movement delta coalescing (`world_delta_batch`) eliminating N²
//!   per-move frame amplification, plus spatial Area-of-Interest (AOI) + guild visibility filtering.
//! - Monotonic per-room `seq` + bounded `256`-entry replay ring (`resume_from_seq` & `stream_gap`).
//! - O(1) private whisper isolation (`WorldWhisper` never enters the public room replay ring).
//! - Full real-time telemetry (`delta_batches_sent`, `raw_moves_coalesced`, `slow_consumers_dropped`).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::broadcast;

use crate::domain::error::ServerError;
pub use crate::domain::world_sync::{
    sanitize_realm_id, sanitize_vec3, sanitize_world_slug, within_aoi, CompactMoveDelta,
    RealmIsolationState, RealmStatus, SequencedWorldEvent, WorldAvatarState, WorldBroadcastEvent,
    WorldInstanceSummary, WorldReplayOutcome, WorldSyncTelemetry, DEFAULT_AOI_RADIUS_CM,
    DEFAULT_REALM_ID, MAX_PLAYERS_PER_CHANNEL, MAX_ROOM_REPLAY_RING, WORLD_TICK_INTERVAL_MS,
};
use crate::plumbing::sync::SharedState;

const ROOM_BROADCAST_CAPACITY: usize = 512;

type RoomKey = (String, String, String); // (realm_id, world_slug, channel_id)

pub struct JoinWorldResult {
    pub avatar: WorldAvatarState,
    pub snapshot: Vec<WorldAvatarState>,
    pub rx: broadcast::Receiver<SequencedWorldEvent>,
    pub generation_epoch: u64,
    pub room_seq: u64,
    pub replay: WorldReplayOutcome,
}

pub struct PeerRoomSnapshot {
    pub realm_id: String,
    pub world_slug: String,
    pub channel_id: String,
    pub generation_epoch: u64,
    pub room_seq: u64,
    pub players: Vec<WorldAvatarState>,
}

struct WorldChannelRoom {
    realm_id: String,
    world_slug: String,
    channel_id: String,
    next_seq: u64,
    players: HashMap<String, WorldAvatarState>,
    dirty_moves: HashMap<String, CompactMoveDelta>,
    replay_ring: VecDeque<SequencedWorldEvent>,
    tx: broadcast::Sender<SequencedWorldEvent>,
}

impl WorldChannelRoom {
    fn emit(
        &mut self,
        generation_epoch: u64,
        event: WorldBroadcastEvent,
        record_in_replay: bool,
    ) -> SequencedWorldEvent {
        self.next_seq += 1;
        let env = SequencedWorldEvent {
            seq: self.next_seq,
            realm_id: self.realm_id.clone(),
            generation_epoch,
            event,
        };
        if record_in_replay {
            if self.replay_ring.len() >= MAX_ROOM_REPLAY_RING {
                self.replay_ring.pop_front();
            }
            self.replay_ring.push_back(env.clone());
        }
        let _ = self.tx.send(env.clone());
        env
    }

    fn replay_after(&self, after_seq: u64) -> WorldReplayOutcome {
        let current_seq = self.next_seq;
        if after_seq >= current_seq {
            return WorldReplayOutcome::Replayed {
                current_seq,
                events: Vec::new(),
            };
        }
        let Some(oldest) = self.replay_ring.front().map(|e| e.seq) else {
            return WorldReplayOutcome::Gap {
                requested_after: after_seq,
                oldest_available: current_seq,
                current_seq,
            };
        };
        if after_seq + 1 < oldest {
            return WorldReplayOutcome::Gap {
                requested_after: after_seq,
                oldest_available: oldest,
                current_seq,
            };
        }
        let events = self
            .replay_ring
            .iter()
            .filter(|e| e.seq > after_seq)
            .cloned()
            .collect();
        WorldReplayOutcome::Replayed {
            current_seq,
            events,
        }
    }
}

#[derive(Default)]
struct HubInner {
    realms: HashMap<String, RealmIsolationState>,
    rooms: HashMap<RoomKey, WorldChannelRoom>,
    peer_location: HashMap<String, RoomKey>,
}

struct SyncCounters {
    delta_batches_sent: AtomicU64,
    raw_moves_coalesced: AtomicU64,
    replays_served: AtomicU64,
    gaps_signaled: AtomicU64,
    whispers_delivered: AtomicU64,
    slow_consumers_dropped: AtomicU64,
    inbound_throttled_total: AtomicU64,
    aoi_deltas_filtered: AtomicU64,
}

impl Default for SyncCounters {
    fn default() -> Self {
        Self {
            delta_batches_sent: AtomicU64::new(0),
            raw_moves_coalesced: AtomicU64::new(0),
            replays_served: AtomicU64::new(0),
            gaps_signaled: AtomicU64::new(0),
            whispers_delivered: AtomicU64::new(0),
            slow_consumers_dropped: AtomicU64::new(0),
            inbound_throttled_total: AtomicU64::new(0),
            aoi_deltas_filtered: AtomicU64::new(0),
        }
    }
}

pub struct WorldInstanceHub {
    inner: SharedState<HubInner>,
    counters: SyncCounters,
    tick_loop_started: AtomicBool,
}

impl Default for WorldInstanceHub {
    fn default() -> Self {
        Self::new()
    }
}

impl WorldInstanceHub {
    pub fn new() -> Self {
        Self {
            inner: SharedState::default(),
            counters: SyncCounters::default(),
            tick_loop_started: AtomicBool::new(false),
        }
    }

    /// Lazily spawns a single 20 Hz (`50ms`) coalesced delta broadcaster task per hub instance.
    pub fn ensure_tick_loop(hub: Arc<Self>) {
        if hub
            .tick_loop_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(WORLD_TICK_INTERVAL_MS));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let _ = hub.flush_dirty_deltas();
            }
        });
    }

    fn ensure_realm_locked<'a>(
        realms: &'a mut HashMap<String, RealmIsolationState>,
        realm_id: &str,
    ) -> &'a RealmIsolationState {
        realms
            .entry(realm_id.to_string())
            .or_insert_with(|| RealmIsolationState {
                realm_id: realm_id.to_string(),
                status: RealmStatus::Active,
                generation_epoch: 1,
                quarantine_reason: None,
                updated_at: Utc::now().to_rfc3339(),
            })
    }

    fn realm_epoch_locked(inner: &HubInner, realm_id: &str) -> u64 {
        inner
            .realms
            .get(realm_id)
            .map(|r| r.generation_epoch)
            .unwrap_or(1)
    }

    fn choose_channel_locked(
        inner: &HubInner,
        realm_id: &str,
        world_slug: &str,
        preferred_channel: Option<&str>,
    ) -> String {
        if let Some(pref) = preferred_channel.map(str::trim).filter(|s| !s.is_empty()) {
            let key = (
                realm_id.to_string(),
                world_slug.to_string(),
                pref.to_string(),
            );
            let count = inner.rooms.get(&key).map(|r| r.players.len()).unwrap_or(0);
            if count < MAX_PLAYERS_PER_CHANNEL {
                return pref.to_string();
            }
        }
        for idx in 1..=32u32 {
            let ch = format!("ch-{idx}");
            let key = (realm_id.to_string(), world_slug.to_string(), ch.clone());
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
        let epoch = Self::realm_epoch_locked(inner, &old_loc.0);
        let mut remove_room = false;
        if let Some(room) = inner.rooms.get_mut(&old_loc) {
            room.dirty_moves.remove(peer_id);
            if let Some(removed) = room.players.remove(peer_id) {
                let online_count = room.players.len();
                let ev = WorldBroadcastEvent::PlayerLeave {
                    peer_id: removed.peer_id,
                    nickname: removed.nickname,
                    realm_id: room.realm_id.clone(),
                    world_slug: room.world_slug.clone(),
                    channel_id: room.channel_id.clone(),
                    online_count,
                };
                room.emit(epoch, ev, true);
            }
            if room.players.is_empty() && room.tx.receiver_count() == 0 {
                remove_room = true;
            }
        }
        if remove_room {
            inner.rooms.remove(&old_loc);
        }
    }

    /// Quarantines a single realm tenant (`ADR-0009`): bumps `generation_epoch`, broadcasts
    /// `RealmQuarantined` to rooms in ONLY that realm, and evicts all avatars in that realm.
    /// Sibling realms remain 100% unaffected.
    pub fn quarantine_realm(&self, realm_id: &str, reason: &str) -> (RealmIsolationState, usize) {
        let clean_realm = sanitize_realm_id(realm_id);
        let clean_reason: String = reason.trim().chars().take(160).collect();
        let clean_reason = if clean_reason.is_empty() {
            "operator_realm_quarantine".to_string()
        } else {
            clean_reason
        };

        let mut guard = self.inner.write();
        let entry =
            guard
                .realms
                .entry(clean_realm.clone())
                .or_insert_with(|| RealmIsolationState {
                    realm_id: clean_realm.clone(),
                    status: RealmStatus::Active,
                    generation_epoch: 1,
                    quarantine_reason: None,
                    updated_at: Utc::now().to_rfc3339(),
                });
        entry.status = RealmStatus::Quarantined;
        entry.generation_epoch += 1;
        entry.quarantine_reason = Some(clean_reason.clone());
        entry.updated_at = Utc::now().to_rfc3339();
        let state = entry.clone();

        let room_keys: Vec<RoomKey> = guard
            .rooms
            .keys()
            .filter(|(r, _, _)| r == &clean_realm)
            .cloned()
            .collect();

        let mut evicted_peers = Vec::new();
        for key in &room_keys {
            if let Some(room) = guard.rooms.get_mut(key) {
                evicted_peers.extend(room.players.keys().cloned());
                room.players.clear();
                room.dirty_moves.clear();
                room.emit(
                    state.generation_epoch,
                    WorldBroadcastEvent::RealmQuarantined {
                        realm_id: clean_realm.clone(),
                        generation_epoch: state.generation_epoch,
                        reason: clean_reason.clone(),
                    },
                    false,
                );
            }
        }
        for peer_id in &evicted_peers {
            guard.peer_location.remove(peer_id);
        }
        for key in room_keys {
            if guard
                .rooms
                .get(&key)
                .map(|r| r.players.is_empty() && r.tx.receiver_count() == 0)
                .unwrap_or(false)
            {
                guard.rooms.remove(&key);
            }
        }
        (state, evicted_peers.len())
    }

    /// Re-activates a previously quarantined realm with a bumped `generation_epoch`.
    pub fn recover_realm(&self, realm_id: &str) -> RealmIsolationState {
        let clean_realm = sanitize_realm_id(realm_id);
        let mut guard = self.inner.write();
        let entry =
            guard
                .realms
                .entry(clean_realm.clone())
                .or_insert_with(|| RealmIsolationState {
                    realm_id: clean_realm,
                    status: RealmStatus::Active,
                    generation_epoch: 1,
                    quarantine_reason: None,
                    updated_at: Utc::now().to_rfc3339(),
                });
        entry.status = RealmStatus::Active;
        entry.generation_epoch += 1;
        entry.quarantine_reason = None;
        entry.updated_at = Utc::now().to_rfc3339();
        entry.clone()
    }

    pub fn list_realms(&self) -> Vec<RealmIsolationState> {
        let guard = self.inner.read();
        let mut out: Vec<RealmIsolationState> = guard.realms.values().cloned().collect();
        out.sort_by(|a, b| a.realm_id.cmp(&b.realm_id));
        out
    }

    /// Atomically places `avatar` into `(realm_id, world_slug, channel_id)` (leaving any prior
    /// room), enforces `ADR-0009` realm quarantine fencing, computes optional `resume_from_seq`
    /// replay or `stream_gap`, and broadcasts `PlayerJoin`.
    pub fn join_or_transfer(
        &self,
        mut avatar: WorldAvatarState,
        preferred_channel: Option<&str>,
        resume_from_seq: Option<u64>,
    ) -> Result<JoinWorldResult, ServerError> {
        avatar.realm_id = sanitize_realm_id(&avatar.realm_id);
        avatar.world_slug = sanitize_world_slug(&avatar.world_slug);
        avatar.pos = sanitize_vec3(avatar.pos);
        avatar.vel = sanitize_vec3(avatar.vel);
        avatar.updated_at_ms = Utc::now().timestamp_millis();

        let mut guard = self.inner.write();
        let realm_state = Self::ensure_realm_locked(&mut guard.realms, &avatar.realm_id).clone();
        if realm_state.status == RealmStatus::Quarantined {
            return Err(ServerError::Unavailable(format!(
                "realm_quarantined:{}",
                realm_state
                    .quarantine_reason
                    .unwrap_or_else(|| "realm_unavailable".to_string())
            )));
        }

        Self::leave_locked(&mut guard, &avatar.peer_id);

        let channel_id = Self::choose_channel_locked(
            &guard,
            &avatar.realm_id,
            &avatar.world_slug,
            preferred_channel,
        );
        avatar.channel_id = channel_id.clone();

        let room_key = (
            avatar.realm_id.clone(),
            avatar.world_slug.clone(),
            channel_id.clone(),
        );
        let room = guard
            .rooms
            .entry(room_key.clone())
            .or_insert_with(|| WorldChannelRoom {
                realm_id: avatar.realm_id.clone(),
                world_slug: avatar.world_slug.clone(),
                channel_id: channel_id.clone(),
                next_seq: 0,
                players: HashMap::new(),
                dirty_moves: HashMap::new(),
                replay_ring: VecDeque::with_capacity(MAX_ROOM_REPLAY_RING),
                tx: broadcast::channel(ROOM_BROADCAST_CAPACITY).0,
            });

        let replay = match resume_from_seq.filter(|s| *s > 0) {
            Some(after) => {
                let outcome = room.replay_after(after);
                match &outcome {
                    WorldReplayOutcome::Replayed { events, .. } if !events.is_empty() => {
                        self.counters.replays_served.fetch_add(1, Ordering::Relaxed);
                    }
                    WorldReplayOutcome::Gap { .. } => {
                        self.counters.gaps_signaled.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {}
                }
                outcome
            }
            None => WorldReplayOutcome::NoneRequested,
        };

        room.players.insert(avatar.peer_id.clone(), avatar.clone());
        let snapshot: Vec<WorldAvatarState> = room.players.values().cloned().collect();
        let online_count = snapshot.len();
        let rx = room.tx.subscribe();
        let env = room.emit(
            realm_state.generation_epoch,
            WorldBroadcastEvent::PlayerJoin {
                avatar: avatar.clone(),
                online_count,
            },
            true,
        );
        guard.peer_location.insert(avatar.peer_id.clone(), room_key);
        Ok(JoinWorldResult {
            avatar,
            snapshot,
            rx,
            generation_epoch: realm_state.generation_epoch,
            room_seq: env.seq,
            replay,
        })
    }

    /// Records movement into the room's coalescing dirty map; flushed at 20 Hz (`50ms`) as a
    /// compact `WorldDeltaBatch` frame (`ADR-0014`).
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
        let delta = CompactMoveDelta {
            peer_id: out.peer_id.clone(),
            pos: out.pos,
            vel: out.vel,
            is_right: out.is_right,
            anim_state: out.anim_state.clone(),
            pose_id: out.pose_id.clone(),
            updated_at_ms: now_ms,
        };
        if room
            .dirty_moves
            .insert(out.peer_id.clone(), delta)
            .is_some()
        {
            self.counters
                .raw_moves_coalesced
                .fetch_add(1, Ordering::Relaxed);
        }
        Some(out)
    }

    /// Flushes all rooms with pending dirty movement deltas into compact `WorldDeltaBatch` frames.
    /// Called automatically every `50ms` (20 Hz) and callable deterministically in tests.
    pub fn flush_dirty_deltas(&self) -> usize {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.inner.write();
        let epochs: HashMap<String, u64> = guard
            .realms
            .iter()
            .map(|(k, v)| (k.clone(), v.generation_epoch))
            .collect();

        let mut batches_emitted = 0usize;
        for room in guard.rooms.values_mut() {
            if room.dirty_moves.is_empty() {
                continue;
            }
            let deltas: Vec<CompactMoveDelta> = room.dirty_moves.drain().map(|(_, d)| d).collect();
            let epoch = epochs.get(&room.realm_id).copied().unwrap_or(1);
            room.emit(
                epoch,
                WorldBroadcastEvent::WorldDeltaBatch {
                    server_ms: now_ms,
                    deltas,
                },
                true,
            );
            batches_emitted += 1;
        }
        if batches_emitted > 0 {
            self.counters
                .delta_batches_sent
                .fetch_add(batches_emitted as u64, Ordering::Relaxed);
        }
        batches_emitted
    }

    /// Filters a `WorldDeltaBatch` for `viewer_peer_id`: excludes self-echo and remote peers
    /// outside spatial AOI (`DEFAULT_AOI_RADIUS_CM`), while ALWAYS preserving same-guild peers.
    pub fn filter_batch_for_peer(
        &self,
        viewer_peer_id: &str,
        deltas: &[CompactMoveDelta],
    ) -> Vec<CompactMoveDelta> {
        let guard = self.inner.read();
        let Some(loc) = guard.peer_location.get(viewer_peer_id) else {
            return Vec::new();
        };
        let Some(room) = guard.rooms.get(loc) else {
            return Vec::new();
        };
        let Some(viewer) = room.players.get(viewer_peer_id) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(deltas.len());
        let mut filtered = 0u64;
        for d in deltas {
            if d.peer_id == viewer_peer_id {
                continue;
            }
            let same_guild = viewer.guild_name.as_deref().is_some_and(|vg| {
                room.players
                    .get(&d.peer_id)
                    .and_then(|p| p.guild_name.as_deref())
                    == Some(vg)
            });
            if same_guild || within_aoi(viewer.pos, d.pos, DEFAULT_AOI_RADIUS_CM) {
                out.push(d.clone());
            } else {
                filtered += 1;
            }
        }
        if filtered > 0 {
            self.counters
                .aoi_deltas_filtered
                .fetch_add(filtered, Ordering::Relaxed);
        }
        out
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
        let epoch = Self::realm_epoch_locked(&guard, &loc.0);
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
        room.emit(
            epoch,
            WorldBroadcastEvent::PlayerAppearance {
                avatar: out.clone(),
            },
            true,
        );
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
        let mut guard = self.inner.write();
        let loc = guard.peer_location.get(peer_id)?.clone();
        let epoch = Self::realm_epoch_locked(&guard, &loc.0);
        let room = guard.rooms.get_mut(&loc)?;
        let avatar = room.players.get(peer_id)?.clone();
        let ev = WorldBroadcastEvent::WorldChat {
            peer_id: avatar.peer_id.clone(),
            sender_nick: avatar.nickname.clone(),
            message: clean.clone(),
            realm_id: room.realm_id.clone(),
            world_slug: room.world_slug.clone(),
            channel_id: room.channel_id.clone(),
            created_at: Utc::now().to_rfc3339(),
        };
        room.emit(epoch, ev, true);
        Some((avatar, clean))
    }

    /// Sends a private whisper scoped strictly to `(from_peer_id, to_peer_id)` within the same
    /// realm & room (`ADR-0008`: NEVER stored in the room-wide replay ring).
    pub fn send_whisper(
        &self,
        from_peer_id: &str,
        to_peer_id: &str,
        message: &str,
    ) -> Option<String> {
        let clean: String = message.trim().chars().take(240).collect();
        if clean.is_empty() || from_peer_id == to_peer_id {
            return None;
        }
        let mut guard = self.inner.write();
        let loc = guard.peer_location.get(from_peer_id)?.clone();
        let target_loc = guard.peer_location.get(to_peer_id)?;
        // Enforce strict same-realm & same-room target resolution
        if target_loc != &loc {
            return None;
        }
        let epoch = Self::realm_epoch_locked(&guard, &loc.0);
        let room = guard.rooms.get_mut(&loc)?;
        let sender = room.players.get(from_peer_id)?.clone();
        let ev = WorldBroadcastEvent::WorldWhisper {
            from_peer_id: sender.peer_id.clone(),
            from_nick: sender.nickname.clone(),
            to_peer_id: to_peer_id.to_string(),
            message: clean.clone(),
            realm_id: room.realm_id.clone(),
            world_slug: room.world_slug.clone(),
            created_at: Utc::now().to_rfc3339(),
        };
        // record_in_replay = false so private whispers never leak via room replay!
        room.emit(epoch, ev, false);
        self.counters
            .whispers_delivered
            .fetch_add(1, Ordering::Relaxed);
        Some(clean)
    }

    /// Returns a fresh authoritative room snapshot for `peer_id` (used to recover after `Lagged`).
    pub fn snapshot_for_peer(&self, peer_id: &str) -> Option<PeerRoomSnapshot> {
        let guard = self.inner.read();
        let loc = guard.peer_location.get(peer_id)?;
        let epoch = Self::realm_epoch_locked(&guard, &loc.0);
        let room = guard.rooms.get(loc)?;
        Some(PeerRoomSnapshot {
            realm_id: room.realm_id.clone(),
            world_slug: room.world_slug.clone(),
            channel_id: room.channel_id.clone(),
            generation_epoch: epoch,
            room_seq: room.next_seq,
            players: room.players.values().cloned().collect(),
        })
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

    pub fn record_slow_consumer_drop(&self) {
        self.counters
            .slow_consumers_dropped
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_inbound_throttle(&self) {
        self.counters
            .inbound_throttled_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_gap_signaled(&self) {
        self.counters.gaps_signaled.fetch_add(1, Ordering::Relaxed);
    }

    pub fn list_instances_filtered(
        &self,
        realm_filter: Option<&str>,
    ) -> (usize, Vec<WorldInstanceSummary>) {
        let clean_filter = realm_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(sanitize_realm_id);
        let guard = self.inner.read();
        let mut total = 0usize;
        let mut list: Vec<WorldInstanceSummary> = guard
            .rooms
            .values()
            .filter(|r| !r.players.is_empty())
            .filter(|r| {
                clean_filter
                    .as_deref()
                    .map(|rf| r.realm_id == rf)
                    .unwrap_or(true)
            })
            .map(|r| {
                total += r.players.len();
                WorldInstanceSummary {
                    realm_id: r.realm_id.clone(),
                    world_slug: r.world_slug.clone(),
                    channel_id: r.channel_id.clone(),
                    player_count: r.players.len(),
                    capacity: MAX_PLAYERS_PER_CHANNEL,
                    generation_epoch: Self::realm_epoch_locked(&guard, &r.realm_id),
                    room_seq: r.next_seq,
                }
            })
            .collect();
        list.sort_by(|a, b| {
            a.realm_id
                .cmp(&b.realm_id)
                .then_with(|| a.world_slug.cmp(&b.world_slug))
                .then_with(|| a.channel_id.cmp(&b.channel_id))
        });
        (total, list)
    }

    pub fn list_instances(&self) -> (usize, Vec<WorldInstanceSummary>) {
        self.list_instances_filtered(None)
    }

    pub fn total_online(&self) -> usize {
        self.inner
            .read()
            .rooms
            .values()
            .map(|r| r.players.len())
            .sum()
    }

    pub fn telemetry(&self) -> WorldSyncTelemetry {
        let guard = self.inner.read();
        let total_online: usize = guard.rooms.values().map(|r| r.players.len()).sum();
        let active_rooms = guard
            .rooms
            .values()
            .filter(|r| !r.players.is_empty())
            .count();
        let active_realms = guard
            .realms
            .values()
            .filter(|r| r.status == RealmStatus::Active)
            .count();
        let quarantined_realms = guard
            .realms
            .values()
            .filter(|r| r.status == RealmStatus::Quarantined)
            .count();
        WorldSyncTelemetry {
            total_online,
            active_rooms,
            active_realms,
            quarantined_realms,
            delta_batches_sent: self.counters.delta_batches_sent.load(Ordering::Relaxed),
            raw_moves_coalesced: self.counters.raw_moves_coalesced.load(Ordering::Relaxed),
            replays_served: self.counters.replays_served.load(Ordering::Relaxed),
            gaps_signaled: self.counters.gaps_signaled.load(Ordering::Relaxed),
            whispers_delivered: self.counters.whispers_delivered.load(Ordering::Relaxed),
            slow_consumers_dropped: self.counters.slow_consumers_dropped.load(Ordering::Relaxed),
            inbound_throttled_total: self
                .counters
                .inbound_throttled_total
                .load(Ordering::Relaxed),
            aoi_deltas_filtered: self.counters.aoi_deltas_filtered.load(Ordering::Relaxed),
        }
    }
}
