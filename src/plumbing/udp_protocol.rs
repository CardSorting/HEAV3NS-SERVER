// [LAYER: PLUMBING]
//! Retail-verified Elsword `CKTDNUDP` & `KLBSUdpEcho` wire codec.
//! Byte-for-byte parity with `HEAV3NS-CLIENT/core/src/udp_relay/protocol.rs`.

use std::net::{Ipv4Addr, SocketAddrV4};

pub const UDP_OP_HOLEPUNCH_REQ: u8 = 0x01;
pub const UDP_OP_HOLEPUNCH_ACK: u8 = 0x02;
pub const UDP_OP_RELAY_CONNECT_REQ: u8 = 0x03;
pub const UDP_OP_RELAY_CONNECT_ACK: u8 = 0x04;
pub const UDP_OP_RELAY_SEND_TO_PEER: u8 = 0x06;
pub const UDP_OP_LAN_BUG_ACK_A: u8 = 0x08;
pub const UDP_OP_LAN_BUG_ACK_B: u8 = 0x0a;
pub const UDP_OP_RELAY_SET_PEERS_REQ: u8 = 0x0e;
pub const UDP_OP_RELAY_SET_PEERS_ACK: u8 = 0x0f;
pub const UDP_OP_RELAY_BROADCAST: u8 = 0x10;
pub const UDP_OP_NAT_ECHO_REQ: u8 = 0x12;
pub const UDP_OP_NAT_ECHO_ACK: u8 = 0x13;
pub const UDP_OP_UNIT_PING_REQ: u8 = 0x14;
pub const UDP_OP_UNIT_PING_ACK: u8 = 0x15;
pub const UDP_OP_COMBAT_SYNC_BATCH: u8 = 0x16;

pub const VIRTUAL_PEER_UID_BASE: i64 = 9_000_000_000;
pub const CLIENT_MAX_RX_DATAGRAM_BYTES: usize = 508;
pub const SERVER_MAX_INGRESS_DATAGRAM_BYTES: usize = 1024;
pub const MAX_RELAY_PEERS_PER_PACKET: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayIngressPacket {
    HolepunchProbe {
        opcode: u8,
        unit_uid: i64,
        flag: u8,
    },
    NatEchoReq {
        user_uid: i64,
        internal_ip: Ipv4Addr,
        internal_port: u16,
    },
    ConnectReq {
        unit_uid: i64,
        peer_list_seq: u32,
        timestamp: u32,
    },
    SetPeersReq {
        sender_unit_uid: i64,
        peer_list_seq: u32,
        peer_uids: Vec<i64>,
    },
    BroadcastData {
        inner_op: u8,
        sender_unit_uid: i64,
        inner_payload: Vec<u8>,
    },
    SendToPeerData {
        inner_op: u8,
        target_unit_uids: Vec<i64>,
        inner_payload: Vec<u8>,
    },
    LanBugAck {
        opcode: u8,
        payload: Vec<u8>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProtocolDecodeError {
    Empty,
    IngressTooLarge {
        len: usize,
        max: usize,
    },
    InvalidLength {
        opcode: u8,
        len: usize,
        expected: &'static str,
    },
    InvalidRecipientCount {
        count_byte: u8,
    },
    TooManyPeers {
        count: usize,
        max: usize,
    },
    InnerFrameTooLargeForClient {
        len: usize,
        max: usize,
    },
    UnknownOpcode(u8),
}

fn read_i64_le(buf: &[u8], off: usize) -> i64 {
    i64::from_le_bytes(buf[off..off + 8].try_into().expect("8-byte slice"))
}

fn read_u32_le(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(buf[off..off + 4].try_into().expect("4-byte slice"))
}

fn read_u16_le(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes(buf[off..off + 2].try_into().expect("2-byte slice"))
}

pub fn decode_ingress_datagram(raw: &[u8]) -> Result<RelayIngressPacket, ProtocolDecodeError> {
    if raw.is_empty() {
        return Err(ProtocolDecodeError::Empty);
    }
    if raw.len() > SERVER_MAX_INGRESS_DATAGRAM_BYTES {
        return Err(ProtocolDecodeError::IngressTooLarge {
            len: raw.len(),
            max: SERVER_MAX_INGRESS_DATAGRAM_BYTES,
        });
    }
    let op = raw[0];
    match op {
        UDP_OP_HOLEPUNCH_REQ | UDP_OP_HOLEPUNCH_ACK => {
            if raw.len() != 10 {
                return Err(ProtocolDecodeError::InvalidLength {
                    opcode: op,
                    len: raw.len(),
                    expected: "10 bytes",
                });
            }
            Ok(RelayIngressPacket::HolepunchProbe {
                opcode: op,
                unit_uid: read_i64_le(raw, 1),
                flag: raw[9],
            })
        }
        UDP_OP_NAT_ECHO_REQ => {
            if raw.len() != 15 {
                return Err(ProtocolDecodeError::InvalidLength {
                    opcode: op,
                    len: raw.len(),
                    expected: "15 bytes",
                });
            }
            Ok(RelayIngressPacket::NatEchoReq {
                user_uid: read_i64_le(raw, 1),
                internal_ip: Ipv4Addr::new(raw[9], raw[10], raw[11], raw[12]),
                internal_port: read_u16_le(raw, 13),
            })
        }
        UDP_OP_RELAY_CONNECT_REQ => {
            if raw.len() != 17 {
                return Err(ProtocolDecodeError::InvalidLength {
                    opcode: op,
                    len: raw.len(),
                    expected: "17 bytes",
                });
            }
            Ok(RelayIngressPacket::ConnectReq {
                unit_uid: read_i64_le(raw, 1),
                peer_list_seq: read_u32_le(raw, 9),
                timestamp: read_u32_le(raw, 13),
            })
        }
        UDP_OP_LAN_BUG_ACK_A | UDP_OP_LAN_BUG_ACK_B => {
            if raw.len() != 17 {
                return Err(ProtocolDecodeError::InvalidLength {
                    opcode: op,
                    len: raw.len(),
                    expected: "17 bytes",
                });
            }
            Ok(RelayIngressPacket::LanBugAck {
                opcode: op,
                payload: raw[1..].to_vec(),
            })
        }
        UDP_OP_RELAY_SET_PEERS_REQ => {
            if raw.len() < 13 || !(raw.len() - 13).is_multiple_of(8) {
                return Err(ProtocolDecodeError::InvalidLength {
                    opcode: op,
                    len: raw.len(),
                    expected: "13 + 8*N bytes",
                });
            }
            let count = (raw.len() - 13) / 8;
            if count > MAX_RELAY_PEERS_PER_PACKET {
                return Err(ProtocolDecodeError::TooManyPeers {
                    count,
                    max: MAX_RELAY_PEERS_PER_PACKET,
                });
            }
            let mut peer_uids = Vec::with_capacity(count);
            for i in 0..count {
                peer_uids.push(read_i64_le(raw, 13 + i * 8));
            }
            Ok(RelayIngressPacket::SetPeersReq {
                sender_unit_uid: read_i64_le(raw, 1),
                peer_list_seq: read_u32_le(raw, 9),
                peer_uids,
            })
        }
        UDP_OP_RELAY_BROADCAST => {
            if raw.len() < 10 {
                return Err(ProtocolDecodeError::InvalidLength {
                    opcode: op,
                    len: raw.len(),
                    expected: ">= 10 bytes",
                });
            }
            let inner_op = raw[1];
            let sender_unit_uid = read_i64_le(raw, 2);
            let inner_payload = &raw[10..];
            let forwarded_len = 1 + inner_payload.len();
            if forwarded_len > CLIENT_MAX_RX_DATAGRAM_BYTES {
                return Err(ProtocolDecodeError::InnerFrameTooLargeForClient {
                    len: forwarded_len,
                    max: CLIENT_MAX_RX_DATAGRAM_BYTES,
                });
            }
            Ok(RelayIngressPacket::BroadcastData {
                inner_op,
                sender_unit_uid,
                inner_payload: inner_payload.to_vec(),
            })
        }
        UDP_OP_RELAY_SEND_TO_PEER => {
            if raw.len() < 11 {
                return Err(ProtocolDecodeError::InvalidLength {
                    opcode: op,
                    len: raw.len(),
                    expected: ">= 11 bytes",
                });
            }
            let inner_op = raw[1];
            let signed_count = raw[2] as i8;
            if signed_count <= 0 {
                return Err(ProtocolDecodeError::InvalidRecipientCount { count_byte: raw[2] });
            }
            let count = signed_count as usize;
            if count > MAX_RELAY_PEERS_PER_PACKET {
                return Err(ProtocolDecodeError::TooManyPeers {
                    count,
                    max: MAX_RELAY_PEERS_PER_PACKET,
                });
            }
            let header_len = 3 + count * 8;
            if raw.len() < header_len {
                return Err(ProtocolDecodeError::InvalidLength {
                    opcode: op,
                    len: raw.len(),
                    expected: "3 + 8*count + inner_payload",
                });
            }
            let mut target_unit_uids = Vec::with_capacity(count);
            for i in 0..count {
                target_unit_uids.push(read_i64_le(raw, 3 + i * 8));
            }
            let inner_payload = &raw[header_len..];
            let forwarded_len = 1 + inner_payload.len();
            if forwarded_len > CLIENT_MAX_RX_DATAGRAM_BYTES {
                return Err(ProtocolDecodeError::InnerFrameTooLargeForClient {
                    len: forwarded_len,
                    max: CLIENT_MAX_RX_DATAGRAM_BYTES,
                });
            }
            Ok(RelayIngressPacket::SendToPeerData {
                inner_op,
                target_unit_uids,
                inner_payload: inner_payload.to_vec(),
            })
        }
        other => Err(ProtocolDecodeError::UnknownOpcode(other)),
    }
}

pub fn encode_nat_echo_ack(observed: SocketAddrV4) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[0] = UDP_OP_NAT_ECHO_ACK;
    out[1..5].copy_from_slice(&observed.ip().octets());
    out[5..9].copy_from_slice(&u32::from(observed.port()).to_le_bytes());
    out
}

pub fn encode_connect_ack(unit_uid: i64, synced_seq: u32, timestamp: u32) -> [u8; 17] {
    let mut out = [0u8; 17];
    out[0] = UDP_OP_RELAY_CONNECT_ACK;
    out[1..9].copy_from_slice(&unit_uid.to_le_bytes());
    out[9..13].copy_from_slice(&synced_seq.to_le_bytes());
    out[13..17].copy_from_slice(&timestamp.to_le_bytes());
    out
}

pub fn encode_set_peers_ack(unit_uid: i64, peer_list_seq: u32) -> [u8; 13] {
    let mut out = [0u8; 13];
    out[0] = UDP_OP_RELAY_SET_PEERS_ACK;
    out[1..9].copy_from_slice(&unit_uid.to_le_bytes());
    out[9..13].copy_from_slice(&peer_list_seq.to_le_bytes());
    out
}

pub fn encode_stripped_forward(
    inner_op: u8,
    inner_payload: &[u8],
) -> Result<Vec<u8>, ProtocolDecodeError> {
    let total = 1 + inner_payload.len();
    if total > CLIENT_MAX_RX_DATAGRAM_BYTES {
        return Err(ProtocolDecodeError::InnerFrameTooLargeForClient {
            len: total,
            max: CLIENT_MAX_RX_DATAGRAM_BYTES,
        });
    }
    let mut out = Vec::with_capacity(total);
    out.push(inner_op);
    out.extend_from_slice(inner_payload);
    Ok(out)
}

pub fn encode_unit_ping_ack(unit_uid: i64, timestamp: u32, flag: u8) -> [u8; 14] {
    let mut out = [0u8; 14];
    out[0] = UDP_OP_UNIT_PING_ACK;
    out[1..9].copy_from_slice(&unit_uid.to_le_bytes());
    out[9..13].copy_from_slice(&timestamp.to_le_bytes());
    out[13] = flag;
    out
}
