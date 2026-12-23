// [LAYER: CORE]
//! Authoritative PvP Arena & Singular-Difficulty Dungeon matchmaking queues.
//! Implements exact HTTP contracts consumed by `HEAV3NS-CLIENT` `PvpQueueClient` and `DungeonQueueClient`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};

use chrono::Utc;
use uuid::Uuid;

use crate::domain::types::{DungeonQueueTicket, PvpQueueTicket};
use crate::plumbing::sync::SharedState;

const PVP_TICKET_STALE_MS: i64 = 60_000;
const DUNGEON_TICKET_STALE_MS: i64 = 120_000;
const ARENA_WORLD_IDS: [i32; 4] = [30_001, 30_002, 30_003, 30_004];

#[derive(Debug, Default)]
struct MatchmakingState {
    pvp_tickets: HashMap<i64, PvpQueueTicket>,
    dungeon_tickets: HashMap<i64, DungeonQueueTicket>,
}

pub struct MatchmakingCoordinator {
    state: SharedState<MatchmakingState>,
    next_room_uid: AtomicI64,
}

impl Default for MatchmakingCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl MatchmakingCoordinator {
    pub fn new() -> Self {
        Self {
            state: SharedState::default(),
            next_room_uid: AtomicI64::new(50_000),
        }
    }

    pub fn enqueue_pvp(
        &self,
        unit_uid: i64,
        username: String,
        match_type: String,
        region: String,
        ping_ms: u32,
    ) -> (PvpQueueTicket, usize, u64) {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.state.write();

        // Check if another player is waiting in the same match_type + region to pair immediately.
        let partner_uid = guard
            .pvp_tickets
            .values()
            .find(|t| {
                t.unit_uid != unit_uid
                    && !t.matched
                    && t.match_type == match_type
                    && t.region == region
            })
            .map(|t| t.unit_uid);

        let (matched, match_id, map_world_id) = if let Some(p_uid) = partner_uid {
            let m_id = format!("pvp_{}", Uuid::new_v4().simple());
            let world_id =
                ARENA_WORLD_IDS[(unit_uid.unsigned_abs() as usize) % ARENA_WORLD_IDS.len()];
            if let Some(partner) = guard.pvp_tickets.get_mut(&p_uid) {
                partner.matched = true;
                partner.match_id = Some(m_id.clone());
                partner.map_world_id = Some(world_id);
            }
            (true, Some(m_id), Some(world_id))
        } else {
            (false, None, None)
        };

        let ticket = PvpQueueTicket {
            unit_uid,
            username,
            match_type,
            region,
            ping_ms,
            enqueued_at_ms: now_ms,
            last_heartbeat_ms: now_ms,
            matched,
            match_id,
            map_world_id,
        };
        guard.pvp_tickets.insert(unit_uid, ticket.clone());
        let depth = guard.pvp_tickets.len();
        let est_wait_ms = if matched { 1_000 } else { 6_000 };
        (ticket, depth, est_wait_ms)
    }

    pub fn poll_pvp(&self, unit_uid: i64) -> (Option<PvpQueueTicket>, usize) {
        let guard = self.state.read();
        (
            guard.pvp_tickets.get(&unit_uid).cloned(),
            guard.pvp_tickets.len(),
        )
    }

    pub fn heartbeat_pvp(&self, unit_uid: i64) -> bool {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.state.write();
        if let Some(t) = guard.pvp_tickets.get_mut(&unit_uid) {
            t.last_heartbeat_ms = now_ms;
            true
        } else {
            false
        }
    }

    pub fn cancel_pvp(&self, unit_uid: i64) -> bool {
        self.state.write().pvp_tickets.remove(&unit_uid).is_some()
    }

    pub fn enqueue_dungeon(
        &self,
        unit_uid: i64,
        username: String,
        dungeon_id: i32,
        difficulty: i32,
        mode: i32,
    ) -> (DungeonQueueTicket, usize, u64) {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.state.write();
        // Reuse an existing party room for the same dungeon if mode == 1 (party) and room has <4 players.
        let room_uid = if mode == 1 {
            let mut counts: HashMap<i64, usize> = HashMap::new();
            for t in guard.dungeon_tickets.values() {
                if t.dungeon_id == dungeon_id && t.mode == 1 {
                    *counts.entry(t.room_uid).or_insert(0) += 1;
                }
            }
            counts
                .into_iter()
                .find(|(_, c)| *c < 4)
                .map(|(r, _)| r)
                .unwrap_or_else(|| self.next_room_uid.fetch_add(1, Ordering::Relaxed))
        } else {
            self.next_room_uid.fetch_add(1, Ordering::Relaxed)
        };

        let ticket = DungeonQueueTicket {
            unit_uid,
            username,
            dungeon_id,
            difficulty,
            mode,
            room_uid,
            enqueued_at_ms: now_ms,
        };
        guard.dungeon_tickets.insert(unit_uid, ticket.clone());
        let waiting = guard
            .dungeon_tickets
            .values()
            .filter(|t| t.dungeon_id == dungeon_id)
            .count();
        let est_wait_secs = if mode == 0 || waiting >= 2 { 1 } else { 3 };
        (ticket, waiting, est_wait_secs)
    }

    pub fn poll_dungeon(&self, unit_uid: i64) -> Option<DungeonQueueTicket> {
        self.state.read().dungeon_tickets.get(&unit_uid).cloned()
    }

    pub fn cancel_dungeon(&self, unit_uid: i64) -> bool {
        self.state
            .write()
            .dungeon_tickets
            .remove(&unit_uid)
            .is_some()
    }

    pub fn sweep_stale_tickets(&self) -> (usize, usize) {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.state.write();
        let pvp_before = guard.pvp_tickets.len();
        guard
            .pvp_tickets
            .retain(|_, t| now_ms - t.last_heartbeat_ms <= PVP_TICKET_STALE_MS);
        let dg_before = guard.dungeon_tickets.len();
        guard
            .dungeon_tickets
            .retain(|_, t| now_ms - t.enqueued_at_ms <= DUNGEON_TICKET_STALE_MS);
        (
            pvp_before.saturating_sub(guard.pvp_tickets.len()),
            dg_before.saturating_sub(guard.dungeon_tickets.len()),
        )
    }

    pub fn queue_depths(&self) -> (usize, usize) {
        let guard = self.state.read();
        (guard.pvp_tickets.len(), guard.dungeon_tickets.len())
    }
}
