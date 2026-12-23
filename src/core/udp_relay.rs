// [LAYER: CORE]
//! Authoritative `CKTDNUDP` & `KLBSUdpEcho` WebSocket tunnel relay coordinator.
//! Routes binary datagrams cleanly between browser WebSocket clients (`/v1/udp-tunnel/:port`).

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddrV4};

use tokio::sync::mpsc;

use crate::plumbing::sync::SharedState;
use crate::plumbing::udp_protocol::{
    decode_ingress_datagram, encode_connect_ack, encode_nat_echo_ack, encode_set_peers_ack,
    encode_stripped_forward, encode_unit_ping_ack, RelayIngressPacket, UDP_OP_UNIT_PING_REQ,
    VIRTUAL_PEER_UID_BASE,
};

struct UdpPeerEntry {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    peers: Vec<i64>,
}

#[derive(Default)]
pub struct UdpRelayCoordinator {
    sessions: SharedState<HashMap<i64, UdpPeerEntry>>,
}

impl UdpRelayCoordinator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn unregister(&self, unit_uid: i64) {
        if unit_uid > 0 {
            self.sessions.write().remove(&unit_uid);
        }
    }

    pub fn active_peer_count(&self) -> usize {
        self.sessions.read().len()
    }

    /// Processes a single incoming binary datagram from a UDP WebSocket tunnel.
    /// Returns optional direct reply bytes to send back to the caller, plus any newly bound `unit_uid`.
    pub fn handle_datagram(
        &self,
        raw: &[u8],
        observed_port: u16,
        caller_tx: &mpsc::UnboundedSender<Vec<u8>>,
    ) -> (Option<Vec<u8>>, Option<i64>) {
        let Ok(pkt) = decode_ingress_datagram(raw) else {
            return (None, None);
        };

        match pkt {
            RelayIngressPacket::NatEchoReq { .. } => {
                let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, observed_port);
                (Some(encode_nat_echo_ack(addr).to_vec()), None)
            }
            RelayIngressPacket::ConnectReq {
                unit_uid,
                peer_list_seq,
                timestamp,
            } => {
                let mut guard = self.sessions.write();
                let peers = guard
                    .get(&unit_uid)
                    .map(|e| e.peers.clone())
                    .unwrap_or_default();
                guard.insert(
                    unit_uid,
                    UdpPeerEntry {
                        tx: caller_tx.clone(),
                        peers,
                    },
                );
                (
                    Some(encode_connect_ack(unit_uid, peer_list_seq, timestamp).to_vec()),
                    Some(unit_uid),
                )
            }
            RelayIngressPacket::SetPeersReq {
                sender_unit_uid,
                peer_list_seq,
                peer_uids,
            } => {
                let mut guard = self.sessions.write();
                guard.insert(
                    sender_unit_uid,
                    UdpPeerEntry {
                        tx: caller_tx.clone(),
                        peers: peer_uids,
                    },
                );
                (
                    Some(encode_set_peers_ack(sender_unit_uid, peer_list_seq).to_vec()),
                    Some(sender_unit_uid),
                )
            }
            RelayIngressPacket::BroadcastData {
                inner_op,
                sender_unit_uid,
                inner_payload,
            } => {
                let Ok(forwarded) = encode_stripped_forward(inner_op, &inner_payload) else {
                    return (None, None);
                };
                let guard = self.sessions.read();
                let targets: Vec<i64> = guard
                    .get(&sender_unit_uid)
                    .map(|e| e.peers.clone())
                    .filter(|p| !p.is_empty())
                    .unwrap_or_else(|| {
                        guard
                            .keys()
                            .copied()
                            .filter(|&uid| uid != sender_unit_uid)
                            .collect()
                    });
                for target_uid in targets {
                    if target_uid >= VIRTUAL_PEER_UID_BASE && inner_op == UDP_OP_UNIT_PING_REQ {
                        let ts = inner_payload
                            .get(8..12)
                            .and_then(|s| s.try_into().ok())
                            .map_or(0, u32::from_le_bytes);
                        let _ = caller_tx.send(encode_unit_ping_ack(target_uid, ts, 0).to_vec());
                    } else if let Some(peer) = guard.get(&target_uid) {
                        let _ = peer.tx.send(forwarded.clone());
                    }
                }
                (None, None)
            }
            RelayIngressPacket::SendToPeerData {
                inner_op,
                target_unit_uids,
                inner_payload,
            } => {
                let Ok(forwarded) = encode_stripped_forward(inner_op, &inner_payload) else {
                    return (None, None);
                };
                let guard = self.sessions.read();
                for target_uid in target_unit_uids {
                    if target_uid >= VIRTUAL_PEER_UID_BASE && inner_op == UDP_OP_UNIT_PING_REQ {
                        let ts = inner_payload
                            .get(8..12)
                            .and_then(|s| s.try_into().ok())
                            .map_or(0, u32::from_le_bytes);
                        let _ = caller_tx.send(encode_unit_ping_ack(target_uid, ts, 0).to_vec());
                    } else if let Some(peer) = guard.get(&target_uid) {
                        let _ = peer.tx.send(forwarded.clone());
                    }
                }
                (None, None)
            }
            RelayIngressPacket::HolepunchProbe { .. } | RelayIngressPacket::LanBugAck { .. } => {
                (None, None)
            }
        }
    }
}
