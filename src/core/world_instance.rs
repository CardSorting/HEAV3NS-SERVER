// [LAYER: CORE]
//! Authoritative Per-Room Lock-Isolated Multi-Tenant Shared-World Hub (`WorldInstanceHub`).
//!
//! Zenith Architectural Guarantees (`ADR-0007`, GALXAI `ADR-0008`/`ADR-0009`/`ADR-0014`/`REPORT-043`):
//! - **Per-Room Lock Isolation**: Every `(realm_id, world_slug, channel_id)` room owns an
//!   independent `Arc<SharedState<WorldChannelRoom>>`. Hot-path movement updates, 20 Hz delta
//!   flushes, chat/whisper fanout, and AOI filtering NEVER acquire a global write lock, so a
//!   busy realm can never jitter-spike sibling realms.
//! - **Three-Boundary Multi-Tenant Isolation & Quotas**: Enforces per-realm `max_players` &
//!   `max_rooms` quotas, global realm cap, monotonic `generation_epoch` fencing, per-realm
//!   quarantine/recovery, and a bounded `512`-entry `SyncAttributionEvent` fault audit ring.
//! - **Zero-Rewind Seamless Resume**: `resume_from_seq` replays missed events cleanly with
//!   strictly ascending `seq` (and `snapshot_seq` watermark fencing) without ever rewinding
//!   positions behind a newer snapshot; stale cursors emit explicit `WorldReplayOutcome::Gap`.
//! - **Duplicate-Account Supersede**: Reconnecting with the same authenticated `account_id`
//!   immediately evicts any stale ghost `peer_id` via `PeerSuperseded` (`CloseFrame 4001`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::broadcast;

use crate::domain::error::ServerError;
pub use crate::domain::world_sync::{
    sanitize_channel_id, sanitize_realm_id, sanitize_vec3, sanitize_velocity, sanitize_world_slug,
    within_aoi, CompactMoveDelta, RealmIsolationState, RealmResourceQuota, RealmStatus,
    RealmTelemetrySummary, SequencedWorldEvent, SyncAttributionEvent, SyncBoundaryFaultKind,
    WorldAvatarState, WorldBroadcastEvent, WorldInstanceSummary, WorldReplayOutcome,
    WorldSyncTelemetry, DEFAULT_AOI_ENTER_CM, DEFAULT_AOI_EXIT_CM, DEFAULT_REALM_ID,
    MAX_ATTRIBUTION_EVENTS, MAX_CHANNELS_PER_WORLD, MAX_GLOBAL_REALMS, MAX_PLAYERS_PER_CHANNEL,
    MAX_ROOM_REPLAY_RING, MAX_SPEED_CM_PER_SEC, WORLD_TICK_INTERVAL_MS,
};
use crate::plumbing::sync::SharedState;

const ROOM_BROADCAST_CAPACITY: usize = 512;

type RoomKey = (String, String, String); // (realm_id, world_slug, channel_id)
pub type RoomHandle = Arc<SharedState<WorldChannelRoom>>;

pub struct JoinWorldResult {
    pub avatar: WorldAvatarState,
    pub room: RoomHandle,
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

pub struct WorldChannelRoom {
    realm_id: String,
    world_slug: String,
    channel_id: String,
    generation_epoch: u64,
    next_seq: u64,
    players: HashMap<String, WorldAvatarState>,
    dirty_moves: HashMap<String, CompactMoveDelta>,
    /// Per-viewer AOI hysteresis memory (`enter <= 3500cm`, `exit > 4000cm`) to prevent boundary flicker.
    aoi_visible_peers: HashMap<String, HashSet<String>>,
    replay_ring: VecDeque<SequencedWorldEvent>,
    tx: broadcast::Sender<SequencedWorldEvent>,
}

impl WorldChannelRoom {
    fn new(
        realm_id: String,
        world_slug: String,
        channel_id: String,
        generation_epoch: u64,
    ) -> Self {
        Self {
            realm_id,
            world_slug,
            channel_id,
            generation_epoch,
            next_seq: 0,
            players: HashMap::new(),
            dirty_moves: HashMap::new(),
            aoi_visible_peers: HashMap::new(),
            replay_ring: VecDeque::with_capacity(MAX_ROOM_REPLAY_RING),
            tx: broadcast::channel(ROOM_BROADCAST_CAPACITY).0,
        }
    }

    fn emit(&mut self, event: WorldBroadcastEvent, record_in_replay: bool) -> SequencedWorldEvent {
        self.next_seq += 1;
        let env = SequencedWorldEvent {
            seq: self.next_seq,
            realm_id: self.realm_id.clone(),
            generation_epoch: self.generation_epoch,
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
                requested_after: after_seq,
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
            requested_after: after_seq,
            current_seq,
            events,
        }
    }
}

#[derive(Default)]
struct DirectoryInner {
    realms: HashMap<String, RealmIsolationState>,
    rooms: HashMap<RoomKey, RoomHandle>,
    peer_room: HashMap<String, (RoomKey, RoomHandle)>,
    /// Tracks active authenticated `account_id -> peer_id` for zero-ghost reconnect superseding.
    account_peer: HashMap<String, String>,
    attribution_log: VecDeque<SyncAttributionEvent>,
}

impl DirectoryInner {
    fn record_attribution(
        &mut self,
        realm_id: impl Into<String>,
        peer_id: Option<String>,
        fault: SyncBoundaryFaultKind,
        detail: impl Into<String>,
    ) {
        if self.attribution_log.len() >= MAX_ATTRIBUTION_EVENTS {
            self.attribution_log.pop_front();
        }
        self.attribution_log.push_back(SyncAttributionEvent {
            realm_id: realm_id.into(),
            peer_id,
            fault,
            detail: detail.into(),
            created_at: Utc::now().to_rfc3339(),
        });
    }
}

#[derive(Default)]
struct SyncCounters {
    delta_batches_sent: AtomicU64,
    raw_moves_coalesced: AtomicU64,
    replays_served: AtomicU64,
    gaps_signaled: AtomicU64,
    whispers_delivered: AtomicU64,
    cross_realm_violations_denied: AtomicU64,
    quota_rejections_total: AtomicU64,
    slow_consumers_dropped: AtomicU64,
    inbound_throttled_total: AtomicU64,
    oversized_frames_rejected: AtomicU64,
    hello_timeouts_evicted: AtomicU64,
    zombie_timeouts_evicted: AtomicU64,
    duplicate_peers_superseded: AtomicU64,
    aoi_deltas_filtered: AtomicU64,
}

pub struct WorldInstanceHub {
    dir: SharedState<DirectoryInner>,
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
            dir: SharedState::default(),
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
        dir: &'a mut DirectoryInner,
        realm_id: &str,
    ) -> Result<&'a RealmIsolationState, ServerError> {
        if !dir.realms.contains_key(realm_id) && dir.realms.len() >= MAX_GLOBAL_REALMS {
            return Err(ServerError::Unavailable(
                "global_realm_cap_exceeded".to_string(),
            ));
        }
        Ok(dir
            .realms
            .entry(realm_id.to_string())
            .or_insert_with(|| RealmIsolationState {
                realm_id: realm_id.to_string(),
                status: RealmStatus::Active,
                generation_epoch: 1,
                quota: RealmResourceQuota::default(),
                quarantine_reason: None,
                updated_at: Utc::now().to_rfc3339(),
            }))
    }

    fn realm_usage_locked(dir: &DirectoryInner, realm_id: &str) -> (usize, usize) {
        let mut players = 0usize;
        let mut rooms = 0usize;
        for ((r, _, _), handle) in &dir.rooms {
            if r == realm_id {
                let count = handle.read().players.len();
                if count > 0 {
                    rooms += 1;
                    players += count;
                }
            }
        }
        (players, rooms)
    }

    fn choose_channel_locked(
        dir: &DirectoryInner,
        realm_id: &str,
        world_slug: &str,
        preferred_channel: Option<&str>,
    ) -> String {
        if let Some(pref) = preferred_channel.and_then(sanitize_channel_id) {
            let key = (realm_id.to_string(), world_slug.to_string(), pref.clone());
            let count = dir
                .rooms
                .get(&key)
                .map(|r| r.read().players.len())
                .unwrap_or(0);
            if count < MAX_PLAYERS_PER_CHANNEL {
                return pref;
            }
        }
        for idx in 1..=(MAX_CHANNELS_PER_WORLD as u32) {
            let ch = format!("ch-{idx}");
            let key = (realm_id.to_string(), world_slug.to_string(), ch.clone());
            let count = dir
                .rooms
                .get(&key)
                .map(|r| r.read().players.len())
                .unwrap_or(0);
            if count < MAX_PLAYERS_PER_CHANNEL {
                return ch;
            }
        }
        "ch-1".to_string()
    }

    fn detach_peer_locked(
        dir: &mut DirectoryInner,
        peer_id: &str,
    ) -> Option<(RoomKey, RoomHandle)> {
        let entry = dir.peer_room.remove(peer_id)?;
        dir.account_peer.retain(|_, pid| pid != peer_id);
        Some(entry)
    }

    fn leave_room_and_prune(
        dir: &SharedState<DirectoryInner>,
        key: RoomKey,
        room: RoomHandle,
        peer_id: &str,
    ) {
        let should_prune = {
            let mut r = room.write();
            r.dirty_moves.remove(peer_id);
            r.aoi_visible_peers.remove(peer_id);
            for vis in r.aoi_visible_peers.values_mut() {
                vis.remove(peer_id);
            }
            if let Some(removed) = r.players.remove(peer_id) {
                let online_count = r.players.len();
                let ev = WorldBroadcastEvent::PlayerLeave {
                    peer_id: removed.peer_id,
                    nickname: removed.nickname,
                    realm_id: r.realm_id.clone(),
                    world_slug: r.world_slug.clone(),
                    channel_id: r.channel_id.clone(),
                    online_count,
                };
                r.emit(ev, true);
            }
            r.players.is_empty() && r.tx.receiver_count() == 0
        };
        if should_prune {
            let mut d = dir.write();
            if let Some(cur) = d.rooms.get(&key) {
                let r = cur.read();
                if r.players.is_empty() && r.tx.receiver_count() == 0 {
                    drop(r);
                    d.rooms.remove(&key);
                }
            }
        }
    }

    /// Updates a realm's per-tenant player & room quotas (`ADR-0009`).
    pub fn set_realm_quota(
        &self,
        realm_id: &str,
        quota: RealmResourceQuota,
    ) -> Result<RealmIsolationState, ServerError> {
        let clean_realm = sanitize_realm_id(realm_id);
        let clamped = RealmResourceQuota {
            max_players: quota.max_players.clamp(1, 16_384),
            max_rooms: quota.max_rooms.clamp(1, 1_024),
        };
        let mut d = self.dir.write();
        Self::ensure_realm_locked(&mut d, &clean_realm)?;
        let entry = d.realms.get_mut(&clean_realm).expect("realm ensured");
        entry.quota = clamped;
        entry.updated_at = Utc::now().to_rfc3339();
        Ok(entry.clone())
    }

    /// Quarantines a single realm tenant (`ADR-0009`): bumps `generation_epoch`, broadcasts
    /// `RealmQuarantined` to rooms in ONLY that realm, and evicts all avatars in that realm.
    pub fn quarantine_realm(&self, realm_id: &str, reason: &str) -> (RealmIsolationState, usize) {
        let clean_realm = sanitize_realm_id(realm_id);
        let clean_reason: String = reason.trim().chars().take(160).collect();
        let clean_reason = if clean_reason.is_empty() {
            "operator_realm_quarantine".to_string()
        } else {
            clean_reason
        };

        let (state, realm_rooms) = {
            let mut d = self.dir.write();
            let entry =
                d.realms
                    .entry(clean_realm.clone())
                    .or_insert_with(|| RealmIsolationState {
                        realm_id: clean_realm.clone(),
                        status: RealmStatus::Active,
                        generation_epoch: 1,
                        quota: RealmResourceQuota::default(),
                        quarantine_reason: None,
                        updated_at: Utc::now().to_rfc3339(),
                    });
            entry.status = RealmStatus::Quarantined;
            entry.generation_epoch += 1;
            entry.quarantine_reason = Some(clean_reason.clone());
            entry.updated_at = Utc::now().to_rfc3339();
            let state = entry.clone();

            let rooms: Vec<(RoomKey, RoomHandle)> = d
                .rooms
                .iter()
                .filter(|((r, _, _), _)| r == &clean_realm)
                .map(|(k, h)| (k.clone(), Arc::clone(h)))
                .collect();
            d.record_attribution(
                &clean_realm,
                None,
                SyncBoundaryFaultKind::RealmQuarantined,
                format!("epoch={} reason={clean_reason}", state.generation_epoch),
            );
            (state, rooms)
        };

        let mut evicted_peers = Vec::new();
        for (_, handle) in &realm_rooms {
            let mut room = handle.write();
            room.generation_epoch = state.generation_epoch;
            evicted_peers.extend(room.players.keys().cloned());
            room.players.clear();
            room.dirty_moves.clear();
            room.aoi_visible_peers.clear();
            room.emit(
                WorldBroadcastEvent::RealmQuarantined {
                    realm_id: clean_realm.clone(),
                    generation_epoch: state.generation_epoch,
                    reason: clean_reason.clone(),
                },
                false,
            );
        }

        if !evicted_peers.is_empty() || !realm_rooms.is_empty() {
            let mut d = self.dir.write();
            for pid in &evicted_peers {
                d.peer_room.remove(pid);
            }
            let ev_set: HashSet<&str> = evicted_peers.iter().map(String::as_str).collect();
            d.account_peer
                .retain(|_, pid| !ev_set.contains(pid.as_str()));
            for (k, _) in &realm_rooms {
                if let Some(cur) = d.rooms.get(k) {
                    let r = cur.read();
                    if r.players.is_empty() && r.tx.receiver_count() == 0 {
                        drop(r);
                        d.rooms.remove(k);
                    }
                }
            }
        }
        (state, evicted_peers.len())
    }

    /// Re-activates a previously quarantined realm with a bumped `generation_epoch`.
    pub fn recover_realm(&self, realm_id: &str) -> RealmIsolationState {
        let clean_realm = sanitize_realm_id(realm_id);
        let mut d = self.dir.write();
        let entry = d
            .realms
            .entry(clean_realm.clone())
            .or_insert_with(|| RealmIsolationState {
                realm_id: clean_realm.clone(),
                status: RealmStatus::Active,
                generation_epoch: 1,
                quota: RealmResourceQuota::default(),
                quarantine_reason: None,
                updated_at: Utc::now().to_rfc3339(),
            });
        entry.status = RealmStatus::Active;
        entry.generation_epoch += 1;
        entry.quarantine_reason = None;
        entry.updated_at = Utc::now().to_rfc3339();
        let out = entry.clone();
        d.record_attribution(
            &clean_realm,
            None,
            SyncBoundaryFaultKind::RealmRecovered,
            format!("recovered at epoch={}", out.generation_epoch),
        );
        out
    }

    pub fn list_realms(&self) -> Vec<RealmIsolationState> {
        let d = self.dir.read();
        let mut out: Vec<RealmIsolationState> = d.realms.values().cloned().collect();
        out.sort_by(|a, b| a.realm_id.cmp(&b.realm_id));
        out
    }

    pub fn realm_telemetry(&self) -> Vec<RealmTelemetrySummary> {
        let d = self.dir.read();
        let mut out: Vec<RealmTelemetrySummary> = d
            .realms
            .values()
            .map(|r| {
                let (online_players, active_rooms) = Self::realm_usage_locked(&d, &r.realm_id);
                RealmTelemetrySummary {
                    realm: r.clone(),
                    online_players,
                    active_rooms,
                }
            })
            .collect();
        out.sort_by(|a, b| a.realm.realm_id.cmp(&b.realm.realm_id));
        out
    }

    pub fn attribution_events(&self, limit: usize) -> Vec<SyncAttributionEvent> {
        let d = self.dir.read();
        let take = limit.clamp(1, MAX_ATTRIBUTION_EVENTS);
        d.attribution_log.iter().rev().take(take).cloned().collect()
    }

    /// Atomically places `avatar` into `(realm_id, world_slug, channel_id)` (leaving any prior
    /// room), enforces `ADR-0009` quarantine & realm quotas, supersedes duplicate authenticated
    /// ghost peers, computes `resume_from_seq` replay or `Gap`, and returns a direct `RoomHandle`
    /// for lock-isolated hot-path streaming.
    pub fn join_or_transfer(
        &self,
        mut avatar: WorldAvatarState,
        preferred_channel: Option<&str>,
        resume_from_seq: Option<u64>,
    ) -> Result<JoinWorldResult, ServerError> {
        avatar.realm_id = sanitize_realm_id(&avatar.realm_id);
        avatar.world_slug = sanitize_world_slug(&avatar.world_slug);
        avatar.pos = sanitize_vec3(avatar.pos);
        avatar.vel = sanitize_velocity(avatar.vel);
        avatar.updated_at_ms = Utc::now().timestamp_millis();

        // Phase 1: Validate realm policy, quotas, duplicate-account supersede, and resolve room handle under directory lock.
        let (prior_entry, superseded_entry, room_key, room_handle, generation_epoch) = {
            let mut d = self.dir.write();
            let realm_state = match Self::ensure_realm_locked(&mut d, &avatar.realm_id) {
                Ok(s) => s.clone(),
                Err(e) => {
                    self.counters
                        .quota_rejections_total
                        .fetch_add(1, Ordering::Relaxed);
                    d.record_attribution(
                        &avatar.realm_id,
                        Some(avatar.peer_id.clone()),
                        SyncBoundaryFaultKind::GlobalRealmCapExceeded,
                        e.to_string(),
                    );
                    return Err(e);
                }
            };
            if realm_state.status == RealmStatus::Quarantined {
                return Err(ServerError::Unavailable(format!(
                    "realm_quarantined:{}",
                    realm_state
                        .quarantine_reason
                        .unwrap_or_else(|| "realm_unavailable".to_string())
                )));
            }

            // Check per-realm player quota (excluding self if transferring within the same realm)
            let already_in_same_realm = d
                .peer_room
                .get(&avatar.peer_id)
                .map(|((r, _, _), _)| r == &avatar.realm_id)
                .unwrap_or(false);
            let (realm_players, realm_rooms) = Self::realm_usage_locked(&d, &avatar.realm_id);
            if !already_in_same_realm && realm_players >= realm_state.quota.max_players {
                self.counters
                    .quota_rejections_total
                    .fetch_add(1, Ordering::Relaxed);
                d.record_attribution(
                    &avatar.realm_id,
                    Some(avatar.peer_id.clone()),
                    SyncBoundaryFaultKind::RealmQuotaExceeded,
                    format!(
                        "realm player cap reached ({}/{})",
                        realm_players, realm_state.quota.max_players
                    ),
                );
                return Err(ServerError::Unavailable(
                    "realm_player_quota_exceeded".to_string(),
                ));
            }

            let channel_id = Self::choose_channel_locked(
                &d,
                &avatar.realm_id,
                &avatar.world_slug,
                preferred_channel,
            );
            avatar.channel_id = channel_id.clone();
            let target_key = (
                avatar.realm_id.clone(),
                avatar.world_slug.clone(),
                channel_id.clone(),
            );
            let creating_new_room = !d.rooms.contains_key(&target_key);
            if creating_new_room && realm_rooms >= realm_state.quota.max_rooms {
                self.counters
                    .quota_rejections_total
                    .fetch_add(1, Ordering::Relaxed);
                d.record_attribution(
                    &avatar.realm_id,
                    Some(avatar.peer_id.clone()),
                    SyncBoundaryFaultKind::RealmQuotaExceeded,
                    format!(
                        "realm room cap reached ({}/{})",
                        realm_rooms, realm_state.quota.max_rooms
                    ),
                );
                return Err(ServerError::Unavailable(
                    "realm_room_quota_exceeded".to_string(),
                ));
            }

            let prior = Self::detach_peer_locked(&mut d, &avatar.peer_id);

            // Supersede any stale ghost peer belonging to the SAME authenticated account_id!
            let superseded = if let Some(ref aid) = avatar.account_id {
                if let Some(old_pid) = d.account_peer.get(aid).cloned() {
                    if old_pid != avatar.peer_id {
                        self.counters
                            .duplicate_peers_superseded
                            .fetch_add(1, Ordering::Relaxed);
                        d.record_attribution(
                            &avatar.realm_id,
                            Some(old_pid.clone()),
                            SyncBoundaryFaultKind::DuplicateAccountSuperseded,
                            format!("superseded by peer {}", avatar.peer_id),
                        );
                        Self::detach_peer_locked(&mut d, &old_pid).map(|(k, h)| (old_pid, k, h))
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            };

            let handle = d
                .rooms
                .entry(target_key.clone())
                .or_insert_with(|| {
                    Arc::new(SharedState::new(WorldChannelRoom::new(
                        avatar.realm_id.clone(),
                        avatar.world_slug.clone(),
                        channel_id.clone(),
                        realm_state.generation_epoch,
                    )))
                })
                .clone();

            d.peer_room.insert(
                avatar.peer_id.clone(),
                (target_key.clone(), Arc::clone(&handle)),
            );
            if let Some(ref aid) = avatar.account_id {
                d.account_peer.insert(aid.clone(), avatar.peer_id.clone());
            }
            (
                prior,
                superseded,
                target_key,
                handle,
                realm_state.generation_epoch,
            )
        };

        // Phase 2: Leave old room & supersede stale ghost peer OUTSIDE directory lock.
        if let Some((old_key, old_room)) = prior_entry {
            if old_key != room_key {
                Self::leave_room_and_prune(&self.dir, old_key, old_room, &avatar.peer_id);
            }
        }
        if let Some((old_pid, sup_key, sup_room)) = superseded_entry {
            {
                let mut r = sup_room.write();
                r.emit(
                    WorldBroadcastEvent::PeerSuperseded {
                        superseded_peer_id: old_pid.clone(),
                        reason: "duplicate_account_reconnected".to_string(),
                    },
                    false,
                );
            }
            Self::leave_room_and_prune(&self.dir, sup_key, sup_room, &old_pid);
        }

        // Phase 3: Lock ONLY the target room for atomic join + replay evaluation + broadcast subscribe.
        let (snapshot, rx, room_seq, replay) = {
            let mut room = room_handle.write();
            room.generation_epoch = generation_epoch;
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
            // Seed bidirectional AOI hysteresis sets against existing in-range & same-guild peers
            // so initial town visibility matches `world_snapshot` without missing the first move delta.
            let mut joined_visible = HashSet::new();
            let mut in_range_peers = Vec::new();
            for (other_id, other_av) in &room.players {
                if other_id == &avatar.peer_id {
                    continue;
                }
                let same_guild = avatar
                    .guild_name
                    .as_deref()
                    .is_some_and(|g| other_av.guild_name.as_deref() == Some(g));
                if same_guild || within_aoi(avatar.pos, other_av.pos, DEFAULT_AOI_ENTER_CM) {
                    joined_visible.insert(other_id.clone());
                    in_range_peers.push(other_id.clone());
                }
            }
            room.aoi_visible_peers
                .insert(avatar.peer_id.clone(), joined_visible);
            for other_id in in_range_peers {
                room.aoi_visible_peers
                    .entry(other_id)
                    .or_default()
                    .insert(avatar.peer_id.clone());
            }
            let snapshot: Vec<WorldAvatarState> = room.players.values().cloned().collect();
            let online_count = snapshot.len();
            let rx = room.tx.subscribe();
            let env = room.emit(
                WorldBroadcastEvent::PlayerJoin {
                    avatar: avatar.clone(),
                    online_count,
                },
                true,
            );
            (snapshot, rx, env.seq, replay)
        };

        Ok(JoinWorldResult {
            avatar,
            room: room_handle,
            snapshot,
            rx,
            generation_epoch,
            room_seq,
            replay,
        })
    }

    /// Hot-path movement update locked ONLY on the caller's `RoomHandle` (zero global lock!).
    #[allow(clippy::too_many_arguments)]
    pub fn update_movement_in_room(
        &self,
        room: &RoomHandle,
        peer_id: &str,
        pos: [f32; 3],
        vel: [f32; 3],
        is_right: bool,
        anim_state: String,
        pose_id: Option<String>,
    ) -> Option<WorldAvatarState> {
        let clean_pos = sanitize_vec3(pos);
        let clean_vel = sanitize_velocity(vel);
        let clean_anim: String = anim_state.trim().chars().take(32).collect();
        let now_ms = Utc::now().timestamp_millis();

        let mut r = room.write();
        let avatar = r.players.get_mut(peer_id)?;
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
        if r.dirty_moves.insert(out.peer_id.clone(), delta).is_some() {
            self.counters
                .raw_moves_coalesced
                .fetch_add(1, Ordering::Relaxed);
        }
        // When `peer_id` walks into AOI of previously out-of-range stationary peers, also mark those
        // stationary peers dirty once so `peer_id` receives their authoritative position immediately.
        let newly_entered_peers: Vec<CompactMoveDelta> = {
            let vis = r.aoi_visible_peers.get(peer_id);
            r.players
                .iter()
                .filter(|(other_id, other_av)| {
                    *other_id != peer_id
                        && !r.dirty_moves.contains_key(*other_id)
                        && !vis.is_some_and(|s| s.contains(*other_id))
                        && within_aoi(clean_pos, other_av.pos, DEFAULT_AOI_ENTER_CM)
                })
                .map(|(_, other_av)| CompactMoveDelta {
                    peer_id: other_av.peer_id.clone(),
                    pos: other_av.pos,
                    vel: other_av.vel,
                    is_right: other_av.is_right,
                    anim_state: other_av.anim_state.clone(),
                    pose_id: other_av.pose_id.clone(),
                    updated_at_ms: other_av.updated_at_ms,
                })
                .collect()
        };
        for d in newly_entered_peers {
            r.dirty_moves.insert(d.peer_id.clone(), d);
        }
        Some(out)
    }

    /// Convenience wrapper when caller only has `peer_id`.
    pub fn update_movement(
        &self,
        peer_id: &str,
        pos: [f32; 3],
        vel: [f32; 3],
        is_right: bool,
        anim_state: String,
        pose_id: Option<String>,
    ) -> Option<WorldAvatarState> {
        let room = self.dir.read().peer_room.get(peer_id)?.1.clone();
        self.update_movement_in_room(&room, peer_id, pos, vel, is_right, anim_state, pose_id)
    }

    /// Flushes dirty movement deltas per-room without holding any global write lock!
    pub fn flush_dirty_deltas(&self) -> usize {
        let rooms: Vec<RoomHandle> = self.dir.read().rooms.values().cloned().collect();
        let now_ms = Utc::now().timestamp_millis();
        let mut batches_emitted = 0usize;
        for handle in rooms {
            // Fast read-check to skip idle rooms without acquiring a write lock
            if handle.read().dirty_moves.is_empty() {
                continue;
            }
            let mut r = handle.write();
            if r.dirty_moves.is_empty() {
                continue;
            }
            let deltas: Vec<CompactMoveDelta> = r.dirty_moves.drain().map(|(_, d)| d).collect();
            r.emit(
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

    /// Filters a `WorldDeltaBatch` for `viewer_peer_id` using spatial AOI hysteresis
    /// (`enter <= 3500cm`, `exit > 4000cm`) and always-visible guild mates.
    pub fn filter_batch_for_peer_in_room(
        &self,
        room: &RoomHandle,
        viewer_peer_id: &str,
        deltas: &[CompactMoveDelta],
    ) -> Vec<CompactMoveDelta> {
        let mut r = room.write();
        let Some(viewer) = r.players.get(viewer_peer_id).cloned() else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(deltas.len());
        let mut filtered = 0u64;

        // Collect guild match flags before mutating aoi_visible_peers
        let guild_matches: Vec<bool> = deltas
            .iter()
            .map(|d| {
                viewer.guild_name.as_deref().is_some_and(|vg| {
                    r.players
                        .get(&d.peer_id)
                        .and_then(|p| p.guild_name.as_deref())
                        == Some(vg)
                })
            })
            .collect();

        let vis_set = r
            .aoi_visible_peers
            .entry(viewer_peer_id.to_string())
            .or_default();

        for (d, same_guild) in deltas.iter().zip(guild_matches) {
            if d.peer_id == viewer_peer_id {
                continue;
            }
            let was_visible = vis_set.contains(&d.peer_id);
            let keep = if same_guild {
                true
            } else if was_visible {
                within_aoi(viewer.pos, d.pos, DEFAULT_AOI_EXIT_CM)
            } else {
                within_aoi(viewer.pos, d.pos, DEFAULT_AOI_ENTER_CM)
            };
            if keep {
                vis_set.insert(d.peer_id.clone());
                out.push(d.clone());
            } else {
                vis_set.remove(&d.peer_id);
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
    pub fn update_appearance_in_room(
        &self,
        room: &RoomHandle,
        peer_id: &str,
        nickname: Option<String>,
        hero_id: Option<String>,
        second_class_id: Option<String>,
        level: Option<u32>,
        guild_name: Option<String>,
        guild_emblem: Option<String>,
        mount_id: Option<Option<String>>,
        pet_id: Option<Option<String>>,
    ) -> Option<WorldAvatarState> {
        let mut r = room.write();
        let avatar = r.players.get_mut(peer_id)?;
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
        if let Some(mid) = mount_id {
            avatar.mount_id = mid;
        }
        if let Some(pid) = pet_id {
            avatar.pet_id = pid;
        }
        avatar.updated_at_ms = Utc::now().timestamp_millis();
        let out = avatar.clone();
        r.emit(
            WorldBroadcastEvent::PlayerAppearance {
                avatar: out.clone(),
            },
            true,
        );
        Some(out)
    }

    pub fn broadcast_chat_in_room(
        &self,
        room: &RoomHandle,
        peer_id: &str,
        message: &str,
    ) -> Option<(WorldAvatarState, String)> {
        let clean: String = message.trim().chars().take(240).collect();
        if clean.is_empty() {
            return None;
        }
        let mut r = room.write();
        let avatar = r.players.get(peer_id)?.clone();
        let ev = WorldBroadcastEvent::WorldChat {
            peer_id: avatar.peer_id.clone(),
            sender_nick: avatar.nickname.clone(),
            message: clean.clone(),
            realm_id: r.realm_id.clone(),
            world_slug: r.world_slug.clone(),
            channel_id: r.channel_id.clone(),
            created_at: Utc::now().to_rfc3339(),
        };
        r.emit(ev, true);
        Some((avatar, clean))
    }

    pub fn broadcast_chat(
        &self,
        peer_id: &str,
        message: &str,
    ) -> Option<(WorldAvatarState, String)> {
        let room = self.dir.read().peer_room.get(peer_id)?.1.clone();
        self.broadcast_chat_in_room(&room, peer_id, message)
    }

    /// Sends a private whisper strictly scoped to the same realm & room (`ADR-0008`).
    /// Cross-realm whisper attempts are explicitly denied & recorded in the attribution log.
    pub fn send_whisper(
        &self,
        from_peer_id: &str,
        to_peer_id: &str,
        message: &str,
    ) -> Option<String> {
        self.send_whisper_with_meta(from_peer_id, to_peer_id, message)
            .map(|(_, _, clean)| clean)
    }

    pub fn send_whisper_with_meta(
        &self,
        from_peer_id: &str,
        to_peer_id: &str,
        message: &str,
    ) -> Option<(WorldAvatarState, WorldAvatarState, String)> {
        let clean: String = message.trim().chars().take(240).collect();
        if clean.is_empty() || from_peer_id == to_peer_id {
            return None;
        }
        let (from_key, from_room, target_key) = {
            let d = self.dir.read();
            let (fk, fr) = d.peer_room.get(from_peer_id)?;
            let tk = d.peer_room.get(to_peer_id).map(|(k, _)| k.clone());
            (fk.clone(), Arc::clone(fr), tk)
        };
        let tk = target_key?;
        if tk.0 != from_key.0 {
            self.counters
                .cross_realm_violations_denied
                .fetch_add(1, Ordering::Relaxed);
            self.dir.write().record_attribution(
                &from_key.0,
                Some(from_peer_id.to_string()),
                SyncBoundaryFaultKind::CrossRealmWhisperDenied,
                format!(
                    "denied whisper from realm '{}' to realm '{}'",
                    from_key.0, tk.0
                ),
            );
            return None;
        }
        if tk != from_key {
            return None;
        }
        let mut r = from_room.write();
        let sender = r.players.get(from_peer_id)?.clone();
        let recipient = r.players.get(to_peer_id)?.clone();
        let ev = WorldBroadcastEvent::WorldWhisper {
            from_peer_id: sender.peer_id.clone(),
            from_nick: sender.nickname.clone(),
            to_peer_id: to_peer_id.to_string(),
            message: clean.clone(),
            realm_id: r.realm_id.clone(),
            world_slug: r.world_slug.clone(),
            created_at: Utc::now().to_rfc3339(),
        };
        // NEVER persisted in room-wide replay ring so private whispers cannot leak during replay!
        r.emit(ev, false);
        self.counters
            .whispers_delivered
            .fetch_add(1, Ordering::Relaxed);
        Some((sender, recipient, clean))
    }

    pub fn snapshot_for_room(&self, room: &RoomHandle) -> PeerRoomSnapshot {
        let r = room.read();
        PeerRoomSnapshot {
            realm_id: r.realm_id.clone(),
            world_slug: r.world_slug.clone(),
            channel_id: r.channel_id.clone(),
            generation_epoch: r.generation_epoch,
            room_seq: r.next_seq,
            players: r.players.values().cloned().collect(),
        }
    }

    pub fn leave(&self, peer_id: &str) {
        let detached = {
            let mut d = self.dir.write();
            Self::detach_peer_locked(&mut d, peer_id)
        };
        if let Some((key, room)) = detached {
            Self::leave_room_and_prune(&self.dir, key, room, peer_id);
        }
    }

    /// Immediately removes all live town avatars belonging to `account_id`.
    pub fn evict_account(&self, account_id: &str) -> usize {
        let rooms: Vec<(RoomKey, RoomHandle)> = self
            .dir
            .read()
            .rooms
            .iter()
            .map(|(k, h)| (k.clone(), Arc::clone(h)))
            .collect();
        let mut to_evict = Vec::new();
        for (key, handle) in rooms {
            let r = handle.read();
            for av in r.players.values() {
                if av.account_id.as_deref() == Some(account_id) {
                    to_evict.push((av.peer_id.clone(), key.clone(), Arc::clone(&handle)));
                }
            }
        }
        let count = to_evict.len();
        if count > 0 {
            let mut d = self.dir.write();
            for (pid, _, _) in &to_evict {
                Self::detach_peer_locked(&mut d, pid);
            }
        }
        for (pid, key, handle) in to_evict {
            Self::leave_room_and_prune(&self.dir, key, handle, &pid);
        }
        count
    }

    pub fn record_slow_consumer_drop(&self, realm_id: &str, peer_id: &str) {
        self.counters
            .slow_consumers_dropped
            .fetch_add(1, Ordering::Relaxed);
        self.dir.write().record_attribution(
            realm_id,
            Some(peer_id.to_string()),
            SyncBoundaryFaultKind::SlowConsumerEvicted,
            "exceeded 16 consecutive outbound backpressure strikes",
        );
    }

    pub fn record_inbound_throttle(&self, realm_id: &str, peer_id: &str) {
        let prev = self
            .counters
            .inbound_throttled_total
            .fetch_add(1, Ordering::Relaxed);
        // Sample attribution every 1st or 16th throttle hit to avoid flooding the audit ring
        if prev == 0 || (prev + 1).is_multiple_of(16) {
            self.dir.write().record_attribution(
                realm_id,
                Some(peer_id.to_string()),
                SyncBoundaryFaultKind::InboundFloodThrottled,
                "per-socket inbound rate limit exceeded",
            );
        }
    }

    pub fn record_oversized_frame(&self, realm_id: &str, peer_id: &str, bytes: usize) {
        self.counters
            .oversized_frames_rejected
            .fetch_add(1, Ordering::Relaxed);
        self.dir.write().record_attribution(
            realm_id,
            Some(peer_id.to_string()),
            SyncBoundaryFaultKind::OversizedFrameRejected,
            format!("rejected inbound WS frame ({bytes} bytes > 8192 limit)"),
        );
    }

    pub fn record_hello_timeout(&self, realm_id: &str, peer_id: &str) {
        self.counters
            .hello_timeouts_evicted
            .fetch_add(1, Ordering::Relaxed);
        self.dir.write().record_attribution(
            realm_id,
            Some(peer_id.to_string()),
            SyncBoundaryFaultKind::HelloHandshakeTimeout,
            "socket did not complete Hello handshake within deadline",
        );
    }

    pub fn record_zombie_timeout(&self, realm_id: &str, peer_id: &str) {
        self.counters
            .zombie_timeouts_evicted
            .fetch_add(1, Ordering::Relaxed);
        self.dir.write().record_attribution(
            realm_id,
            Some(peer_id.to_string()),
            SyncBoundaryFaultKind::HeartbeatZombieEvicted,
            "half-open client failed heartbeat liveness window",
        );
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
        let rooms: Vec<RoomHandle> = self.dir.read().rooms.values().cloned().collect();
        let mut total = 0usize;
        let mut list = Vec::new();
        for handle in rooms {
            let r = handle.read();
            if r.players.is_empty() {
                continue;
            }
            if let Some(ref rf) = clean_filter {
                if &r.realm_id != rf {
                    continue;
                }
            }
            total += r.players.len();
            list.push(WorldInstanceSummary {
                realm_id: r.realm_id.clone(),
                world_slug: r.world_slug.clone(),
                channel_id: r.channel_id.clone(),
                player_count: r.players.len(),
                capacity: MAX_PLAYERS_PER_CHANNEL,
                generation_epoch: r.generation_epoch,
                room_seq: r.next_seq,
            });
        }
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
        self.dir
            .read()
            .rooms
            .values()
            .map(|h| h.read().players.len())
            .sum()
    }

    pub fn telemetry(&self) -> WorldSyncTelemetry {
        let d = self.dir.read();
        let mut total_online = 0usize;
        let mut active_rooms = 0usize;
        for handle in d.rooms.values() {
            let count = handle.read().players.len();
            if count > 0 {
                active_rooms += 1;
                total_online += count;
            }
        }
        let active_realms = d
            .realms
            .values()
            .filter(|r| r.status == RealmStatus::Active)
            .count();
        let quarantined_realms = d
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
            cross_realm_violations_denied: self
                .counters
                .cross_realm_violations_denied
                .load(Ordering::Relaxed),
            quota_rejections_total: self.counters.quota_rejections_total.load(Ordering::Relaxed),
            slow_consumers_dropped: self.counters.slow_consumers_dropped.load(Ordering::Relaxed),
            inbound_throttled_total: self
                .counters
                .inbound_throttled_total
                .load(Ordering::Relaxed),
            oversized_frames_rejected: self
                .counters
                .oversized_frames_rejected
                .load(Ordering::Relaxed),
            hello_timeouts_evicted: self.counters.hello_timeouts_evicted.load(Ordering::Relaxed),
            zombie_timeouts_evicted: self
                .counters
                .zombie_timeouts_evicted
                .load(Ordering::Relaxed),
            duplicate_peers_superseded: self
                .counters
                .duplicate_peers_superseded
                .load(Ordering::Relaxed),
            aoi_deltas_filtered: self.counters.aoi_deltas_filtered.load(Ordering::Relaxed),
        }
    }
}
