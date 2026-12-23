// [LAYER: CORE]
//! Cross-Transport `SessionContextBridge` preventing ghost/duplicate sessions and runaway context leaks.
//! Connects HTTP Bearer sessions, KNC TCP WebSocket tunnels, `CKTDNUDP` relay tunnels, Village Presence,
//! and Matchmaking tickets under a single `account_id` lifecycle authority:
//! - Account containment / `revoke-all` immediately cancels live KNC & UDP WebSockets and evicts runtime contexts.
//! - Reconnecting on the same `(account_id, unit_uid)` deterministically supersedes the prior KNC tunnel.
//! - Hard per-account tunnel cap prevents socket/memory leaks under reconnect storms.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use serde::Serialize;
use tokio::sync::watch;
use uuid::Uuid;

use crate::domain::settlement::SessionBridgeSummary;
use crate::plumbing::sync::SharedState;

const MAX_KNC_TUNNELS_PER_ACCOUNT: usize = 4;

struct KncTunnelEntry {
    tunnel_id: String,
    account_id: Option<String>,
    unit_uid: Option<i64>,
    world_slug: Option<String>,
    connected_at_ms: i64,
    cancel_tx: watch::Sender<Option<String>>,
}

struct UdpTunnelEntry {
    tunnel_id: String,
    account_id: Option<String>,
    unit_uid: Option<i64>,
    cancel_tx: watch::Sender<Option<String>>,
}

#[derive(Default)]
struct BridgeState {
    knc_tunnels: HashMap<String, KncTunnelEntry>,
    udp_tunnels: HashMap<String, UdpTunnelEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionTerminationReport {
    pub account_id: String,
    pub reason: String,
    pub terminated_knc_tunnels: usize,
    pub terminated_udp_tunnels: usize,
    pub terminated_unit_uids: Vec<i64>,
    pub evicted_presence_entries: usize,
    pub cancelled_pvp_tickets: usize,
    pub cancelled_dungeon_tickets: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionBridgeTelemetry {
    pub bridged_accounts: usize,
    pub active_knc_tunnels: usize,
    pub active_udp_tunnels: usize,
    pub duplicate_sessions_superseded_total: u64,
    pub context_terminations_total: u64,
    pub accounts: Vec<SessionBridgeSummary>,
}

pub struct SessionContextBridge {
    state: SharedState<BridgeState>,
    duplicate_sessions_superseded_total: AtomicU64,
    context_terminations_total: AtomicU64,
}

impl Default for SessionContextBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionContextBridge {
    pub fn new() -> Self {
        Self {
            state: SharedState::default(),
            duplicate_sessions_superseded_total: AtomicU64::new(0),
            context_terminations_total: AtomicU64::new(0),
        }
    }

    /// Registers a newly opened KNC TCP WebSocket tunnel and returns `(tunnel_id, cancel_rx)`.
    pub fn register_knc_tunnel(&self) -> (String, watch::Receiver<Option<String>>) {
        let tunnel_id = format!("knc_{}", Uuid::new_v4().simple());
        let (cancel_tx, cancel_rx) = watch::channel(None);
        let mut guard = self.state.write();
        guard.knc_tunnels.insert(
            tunnel_id.clone(),
            KncTunnelEntry {
                tunnel_id: tunnel_id.clone(),
                account_id: None,
                unit_uid: None,
                world_slug: None,
                connected_at_ms: Utc::now().timestamp_millis(),
                cancel_tx,
            },
        );
        (tunnel_id, cancel_rx)
    }

    /// Binds an authenticated `account_id` (and optional `unit_uid` / `world_slug`) to a live KNC tunnel.
    /// Automatically supersedes any duplicate KNC tunnel holding the same `(account_id, unit_uid)`
    /// or exceeding `MAX_KNC_TUNNELS_PER_ACCOUNT`.
    pub fn bind_knc_identity(
        &self,
        tunnel_id: &str,
        account_id: &str,
        unit_uid: Option<i64>,
        world_slug: Option<String>,
    ) {
        let mut to_cancel: Vec<watch::Sender<Option<String>>> = Vec::new();
        {
            let mut guard = self.state.write();
            if let Some(entry) = guard.knc_tunnels.get_mut(tunnel_id) {
                entry.account_id = Some(account_id.to_string());
                if unit_uid.is_some() {
                    entry.unit_uid = unit_uid;
                }
                if world_slug.is_some() {
                    entry.world_slug = world_slug;
                }
            } else {
                return;
            }

            // Supersede any existing tunnel bound to the same (account_id, unit_uid)
            if let Some(uid) = unit_uid {
                let dup_ids: Vec<String> = guard
                    .knc_tunnels
                    .values()
                    .filter(|e| {
                        e.tunnel_id != tunnel_id
                            && e.account_id.as_deref() == Some(account_id)
                            && e.unit_uid == Some(uid)
                    })
                    .map(|e| e.tunnel_id.clone())
                    .collect();
                for id in dup_ids {
                    if let Some(old) = guard.knc_tunnels.remove(&id) {
                        to_cancel.push(old.cancel_tx);
                    }
                }
            }

            // Enforce hard per-account tunnel cap to prevent runaway context/socket leaks
            let mut same_account: Vec<(String, i64)> = guard
                .knc_tunnels
                .values()
                .filter(|e| e.account_id.as_deref() == Some(account_id))
                .map(|e| (e.tunnel_id.clone(), e.connected_at_ms))
                .collect();
            if same_account.len() > MAX_KNC_TUNNELS_PER_ACCOUNT {
                same_account.sort_by_key(|(_, ts)| *ts);
                let overflow = same_account.len() - MAX_KNC_TUNNELS_PER_ACCOUNT;
                for (old_id, _) in same_account.into_iter().take(overflow) {
                    if old_id != tunnel_id {
                        if let Some(old) = guard.knc_tunnels.remove(&old_id) {
                            to_cancel.push(old.cancel_tx);
                        }
                    }
                }
            }
        }

        if !to_cancel.is_empty() {
            self.duplicate_sessions_superseded_total
                .fetch_add(to_cancel.len() as u64, Ordering::Relaxed);
            for tx in to_cancel {
                let _ = tx.send(Some("superseded_by_newer_session".to_string()));
            }
        }
    }

    pub fn unregister_knc_tunnel(&self, tunnel_id: &str) {
        self.state.write().knc_tunnels.remove(tunnel_id);
    }

    /// Registers a newly opened UDP relay WebSocket tunnel and returns `(tunnel_id, cancel_rx)`.
    pub fn register_udp_tunnel(&self) -> (String, watch::Receiver<Option<String>>) {
        let tunnel_id = format!("udp_{}", Uuid::new_v4().simple());
        let (cancel_tx, cancel_rx) = watch::channel(None);
        let mut guard = self.state.write();
        guard.udp_tunnels.insert(
            tunnel_id.clone(),
            UdpTunnelEntry {
                tunnel_id: tunnel_id.clone(),
                account_id: None,
                unit_uid: None,
                cancel_tx,
            },
        );
        (tunnel_id, cancel_rx)
    }

    pub fn bind_udp_unit(&self, tunnel_id: &str, unit_uid: i64, account_id: Option<String>) {
        let mut to_cancel = Vec::new();
        {
            let mut guard = self.state.write();
            if let Some(entry) = guard.udp_tunnels.get_mut(tunnel_id) {
                entry.unit_uid = Some(unit_uid);
                if account_id.is_some() {
                    entry.account_id = account_id;
                }
            } else {
                return;
            }
            let dup_ids: Vec<String> = guard
                .udp_tunnels
                .values()
                .filter(|e| e.tunnel_id != tunnel_id && e.unit_uid == Some(unit_uid))
                .map(|e| e.tunnel_id.clone())
                .collect();
            for id in dup_ids {
                if let Some(old) = guard.udp_tunnels.remove(&id) {
                    to_cancel.push(old.cancel_tx);
                }
            }
        }
        if !to_cancel.is_empty() {
            self.duplicate_sessions_superseded_total
                .fetch_add(to_cancel.len() as u64, Ordering::Relaxed);
            for tx in to_cancel {
                let _ = tx.send(Some("superseded_by_newer_udp_tunnel".to_string()));
            }
        }
    }

    pub fn unregister_udp_tunnel(&self, tunnel_id: &str) {
        self.state.write().udp_tunnels.remove(tunnel_id);
    }

    /// Immediately terminates all live KNC & UDP WebSockets bound to `account_id` (or its `unit_uids`).
    pub fn terminate_account_tunnels(
        &self,
        account_id: &str,
        owned_unit_uids: &[i64],
        reason: &str,
    ) -> (usize, usize, Vec<i64>) {
        let owned_set: BTreeSet<i64> = owned_unit_uids.iter().copied().collect();
        let mut knc_cancels = Vec::new();
        let mut udp_cancels = Vec::new();
        let mut units = owned_set.clone();

        {
            let mut guard = self.state.write();
            let knc_ids: Vec<String> = guard
                .knc_tunnels
                .values()
                .filter(|e| {
                    e.account_id.as_deref() == Some(account_id)
                        || e.unit_uid.map(|u| owned_set.contains(&u)).unwrap_or(false)
                })
                .map(|e| e.tunnel_id.clone())
                .collect();
            for id in knc_ids {
                if let Some(entry) = guard.knc_tunnels.remove(&id) {
                    if let Some(u) = entry.unit_uid {
                        units.insert(u);
                    }
                    knc_cancels.push(entry.cancel_tx);
                }
            }

            let udp_ids: Vec<String> = guard
                .udp_tunnels
                .values()
                .filter(|e| {
                    e.account_id.as_deref() == Some(account_id)
                        || e.unit_uid.map(|u| units.contains(&u)).unwrap_or(false)
                })
                .map(|e| e.tunnel_id.clone())
                .collect();
            for id in udp_ids {
                if let Some(entry) = guard.udp_tunnels.remove(&id) {
                    if let Some(u) = entry.unit_uid {
                        units.insert(u);
                    }
                    udp_cancels.push(entry.cancel_tx);
                }
            }
        }

        let knc_count = knc_cancels.len();
        let udp_count = udp_cancels.len();
        for tx in knc_cancels {
            let _ = tx.send(Some(reason.to_string()));
        }
        for tx in udp_cancels {
            let _ = tx.send(Some(reason.to_string()));
        }
        if knc_count > 0 || udp_count > 0 {
            self.context_terminations_total
                .fetch_add(1, Ordering::Relaxed);
        }
        (knc_count, udp_count, units.into_iter().collect())
    }

    pub fn counts(&self) -> (usize, usize, usize) {
        let guard = self.state.read();
        let mut accounts: BTreeSet<&str> = BTreeSet::new();
        for e in guard.knc_tunnels.values() {
            if let Some(ref a) = e.account_id {
                accounts.insert(a.as_str());
            }
        }
        for e in guard.udp_tunnels.values() {
            if let Some(ref a) = e.account_id {
                accounts.insert(a.as_str());
            }
        }
        (
            accounts.len(),
            guard.knc_tunnels.len(),
            guard.udp_tunnels.len(),
        )
    }

    pub fn telemetry(&self, session_versions: &HashMap<String, u64>) -> SessionBridgeTelemetry {
        let guard = self.state.read();
        let mut by_acc: BTreeMap<String, (usize, BTreeSet<i64>, BTreeSet<String>)> =
            BTreeMap::new();
        for e in guard.knc_tunnels.values() {
            if let Some(ref acc) = e.account_id {
                let entry = by_acc.entry(acc.clone()).or_default();
                entry.0 += 1;
                if let Some(ref w) = e.world_slug {
                    entry.2.insert(w.clone());
                }
            }
        }
        for e in guard.udp_tunnels.values() {
            if let Some(ref acc) = e.account_id {
                let entry = by_acc.entry(acc.clone()).or_default();
                if let Some(u) = e.unit_uid {
                    entry.1.insert(u);
                }
            }
        }
        let accounts: Vec<SessionBridgeSummary> = by_acc
            .into_iter()
            .map(
                |(account_id, (knc_n, udp_units, worlds))| SessionBridgeSummary {
                    session_version: session_versions.get(&account_id).copied().unwrap_or(1),
                    account_id,
                    active_knc_tunnels: knc_n,
                    active_udp_units: udp_units.into_iter().collect(),
                    active_presence_worlds: worlds.into_iter().collect(),
                },
            )
            .collect();

        SessionBridgeTelemetry {
            bridged_accounts: accounts.len(),
            active_knc_tunnels: guard.knc_tunnels.len(),
            active_udp_tunnels: guard.udp_tunnels.len(),
            duplicate_sessions_superseded_total: self
                .duplicate_sessions_superseded_total
                .load(Ordering::Relaxed),
            context_terminations_total: self.context_terminations_total.load(Ordering::Relaxed),
            accounts,
        }
    }
}
