// [LAYER: CORE]
//! Authoritative KNC TCP session state machine (`/v1/tcp-tunnel/:port`).
//! Produces exact `KEvent` wire frames parsed by `HEAV3NS-CLIENT/core/src/client_session.rs`
//! and verified end-to-end by `HEAV3NS-CLIENT/web/tests/live-server-proof.mjs`.

use serde_json::json;

use crate::core::fabric::HeavensGameFabric;
use crate::domain::types::{
    knc_class_to_hero, CharacterUnit, ChatMessageRecord, VillagePresenceEntry,
};
use crate::plumbing::knc_security::{
    build_accept_connection_not, decrypt_inner, deserialize_event, random_ascii_key, random_iv,
    serialize_event, try_encrypt_frame, KReader, KWriter, SecurityAssociation,
    EVENT_EGS_BATTLE_FIELD_JOIN_USER_LOAD_COMPLETE_NOT,
    EVENT_EGS_BATTLE_FIELD_NPC_LOAD_COMPLETE_ACK, EVENT_EGS_BATTLE_FIELD_NPC_LOAD_COMPLETE_REQ,
    EVENT_EGS_CHAT_ACK, EVENT_EGS_CHAT_NOT, EVENT_EGS_CHAT_REQ, EVENT_EGS_CONNECT_ACK,
    EVENT_EGS_CONNECT_REQ, EVENT_EGS_CREATE_UNIT_ACK, EVENT_EGS_CREATE_UNIT_REQ,
    EVENT_EGS_FIELD_LOADING_COMPLETE_ACK, EVENT_EGS_FIELD_LOADING_COMPLETE_REQ,
    EVENT_EGS_JOIN_BATTLE_FIELD_ACK, EVENT_EGS_JOIN_BATTLE_FIELD_REQ,
    EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_ACK, EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_REQ,
    EVENT_EGS_SELECT_UNIT_1_NOT, EVENT_EGS_SELECT_UNIT_4_NOT, EVENT_EGS_SELECT_UNIT_ACK,
    EVENT_EGS_SELECT_UNIT_REQ, EVENT_EGS_STATE_CHANGE_FIELD_ACK, EVENT_EGS_STATE_CHANGE_FIELD_REQ,
    EVENT_EGS_UPDATE_BATTLE_FIELD_USER_POS_NOT, EVENT_EGS_VERIFY_ACCOUNT_ACK,
    EVENT_EGS_VERIFY_ACCOUNT_REQ, EVENT_HEART_BEAT,
};

pub struct KncSessionState {
    sa0: SecurityAssociation,
    session_sa: SecurityAssociation,
    rx_buf: Vec<u8>,
    pub account_id: Option<String>,
    pub user_uid: i64,
    pub username: String,
    pub active_unit: Option<CharacterUnit>,
    pub current_map_id: i32,
}

impl KncSessionState {
    pub fn new() -> (Self, Vec<u8>) {
        let mut sa0 = SecurityAssociation::default_sa0();
        let crypto_key = random_ascii_key();
        let auth_key = random_ascii_key();
        let session_sa = SecurityAssociation::new_session(1, crypto_key, auth_key);
        let accept_plain = build_accept_connection_not(1, &crypto_key, &auth_key);
        let handshake_frame =
            try_encrypt_frame(&mut sa0, random_iv(), &accept_plain).unwrap_or_default();

        let state = Self {
            sa0,
            session_sa,
            rx_buf: Vec::with_capacity(8192),
            account_id: None,
            user_uid: 0,
            username: String::new(),
            active_unit: None,
            current_map_id: 20_000,
        };
        (state, handshake_frame)
    }

    pub fn encrypt_event(&mut self, event_id: u16, payload: &[u8]) -> Option<Vec<u8>> {
        let plain = serialize_event(event_id, payload);
        try_encrypt_frame(&mut self.session_sa, random_iv(), &plain).ok()
    }

    pub fn encode_chat_not(&mut self, msg: &ChatMessageRecord) -> Option<Vec<u8>> {
        let mut w = KWriter::default();
        w.write_u8(1); // packet_type
        w.write_i64(msg.sender_uid);
        w.write_wstring(&msg.sender_nick);
        w.write_wstring("");
        w.write_i64(-1);
        w.write_u8(0); // chat_type
        w.write_wstring(&msg.message);
        self.encrypt_event(EVENT_EGS_CHAT_NOT, &w.buf)
    }

    pub fn feed_bytes(
        &mut self,
        fabric: &HeavensGameFabric,
        bytes: &[u8],
    ) -> (Vec<Vec<u8>>, Option<ChatMessageRecord>) {
        self.rx_buf.extend_from_slice(bytes);
        let mut outbound = Vec::new();
        let mut broadcast_chat = None;

        while self.rx_buf.len() >= 2 {
            let total_len = u16::from_le_bytes([self.rx_buf[0], self.rx_buf[1]]) as usize;
            if !(26..=65_535).contains(&total_len) {
                self.rx_buf.clear();
                break;
            }
            if self.rx_buf.len() < total_len {
                break;
            }
            let frame: Vec<u8> = self.rx_buf.drain(..total_len).collect();
            let Some((_spi, _seq, plain)) =
                decrypt_inner(&frame[2..], &self.sa0, Some(&self.session_sa))
            else {
                continue;
            };
            let Some((event_id, payload)) = deserialize_event(&plain) else {
                continue;
            };
            let (frames, chat_opt) = self.handle_event(fabric, event_id, &payload);
            outbound.extend(frames);
            if chat_opt.is_some() {
                broadcast_chat = chat_opt;
            }
        }
        (outbound, broadcast_chat)
    }

    fn handle_event(
        &mut self,
        fabric: &HeavensGameFabric,
        event_id: u16,
        payload: &[u8],
    ) -> (Vec<Vec<u8>>, Option<ChatMessageRecord>) {
        let mut out = Vec::new();
        let mut broadcast_chat = None;

        match event_id {
            EVENT_HEART_BEAT => {
                if let Some(f) = self.encrypt_event(EVENT_HEART_BEAT, &[]) {
                    out.push(f);
                }
            }
            EVENT_EGS_CONNECT_REQ => {
                let mut w = KWriter::default();
                w.write_i32(0); // ok = NET_OK
                w.write_i32(9401); // udp_port
                if let Some(f) = self.encrypt_event(EVENT_EGS_CONNECT_ACK, &w.buf) {
                    out.push(f);
                }
            }
            EVENT_EGS_VERIFY_ACCOUNT_REQ => {
                let mut r = KReader::new(payload);
                let _is_nexon = r.read_bool().unwrap_or(false);
                let username = r.read_wstring().unwrap_or_default();
                let password = r.read_wstring().unwrap_or_default();
                let _uid_hint = r.read_i64().unwrap_or(0);

                let mut w = KWriter::default();
                match fabric.authenticate_knc_credentials(&username, &password) {
                    Ok(acc) => {
                        self.account_id = Some(acc.account_id);
                        self.user_uid = acc.user_uid;
                        self.username = acc.username;
                        w.write_i32(0);
                        w.write_i64(self.user_uid);
                    }
                    Err(_) => {
                        w.write_i32(-1);
                        w.write_i64(0);
                    }
                }
                if let Some(f) = self.encrypt_event(EVENT_EGS_VERIFY_ACCOUNT_ACK, &w.buf) {
                    out.push(f);
                }
            }
            EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_REQ => {
                let mut w = KWriter::default();
                if let Some(ref account_id) = self.account_id {
                    let units = fabric
                        .ledger()
                        .get_or_init_profile(account_id)
                        .map(|p| p.characters)
                        .unwrap_or_default();
                    w.write_i32(0);
                    w.write_i32(16);
                    w.write_u32(units.len() as u32);
                    for u in &units {
                        write_kunit_info(&mut w, u);
                    }
                } else {
                    w.write_i32(-1);
                    w.write_i32(16);
                    w.write_u32(0);
                }
                if let Some(f) =
                    self.encrypt_event(EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_ACK, &w.buf)
                {
                    out.push(f);
                }
            }
            EVENT_EGS_CREATE_UNIT_REQ => {
                let mut r = KReader::new(payload);
                let nickname = r.read_wstring().unwrap_or_default();
                let unit_class = r.read_i32().unwrap_or(1).clamp(1, 8) as u8;
                let (hero_id, second_class_id) = knc_class_to_hero(unit_class);

                let mut w = KWriter::default();
                if let Some(ref account_id) = self.account_id {
                    match fabric.ledger().create_character(
                        account_id,
                        &nickname,
                        hero_id,
                        second_class_id,
                        unit_class,
                        None,
                    ) {
                        Ok(u) => {
                            w.write_i32(0);
                            w.write_i64(u.owner_user_uid);
                            w.write_i64(u.unit_uid);
                        }
                        Err(_) => {
                            w.write_i32(-1);
                            w.write_i64(self.user_uid);
                            w.write_i64(0);
                        }
                    }
                } else {
                    w.write_i32(-1);
                    w.write_i64(0);
                    w.write_i64(0);
                }
                if let Some(f) = self.encrypt_event(EVENT_EGS_CREATE_UNIT_ACK, &w.buf) {
                    out.push(f);
                }
            }
            EVENT_EGS_SELECT_UNIT_REQ => {
                let mut r = KReader::new(payload);
                let unit_uid = r.read_i64().unwrap_or(0);
                if let Some(ref account_id) = self.account_id {
                    match fabric.ledger().select_character(account_id, unit_uid) {
                        Ok(unit) => {
                            self.active_unit = Some(unit.clone());
                            // 0x002a SELECT_UNIT_1_NOT
                            let mut w1 = KWriter::default();
                            w1.write_i32(0);
                            write_kunit_info(&mut w1, &unit);
                            if let Some(f) =
                                self.encrypt_event(EVENT_EGS_SELECT_UNIT_1_NOT, &w1.buf)
                            {
                                out.push(f);
                            }
                            // 0x002d SELECT_UNIT_4_NOT
                            let mut w4 = KWriter::default();
                            w4.write_i32(0);
                            if let Some(f) =
                                self.encrypt_event(EVENT_EGS_SELECT_UNIT_4_NOT, &w4.buf)
                            {
                                out.push(f);
                            }
                            // 0x0029 SELECT_UNIT_ACK
                            let mut wack = KWriter::default();
                            wack.write_i32(0);
                            if let Some(f) =
                                self.encrypt_event(EVENT_EGS_SELECT_UNIT_ACK, &wack.buf)
                            {
                                out.push(f);
                            }
                        }
                        Err(_) => {
                            let mut wack = KWriter::default();
                            wack.write_i32(-1);
                            if let Some(f) =
                                self.encrypt_event(EVENT_EGS_SELECT_UNIT_ACK, &wack.buf)
                            {
                                out.push(f);
                            }
                        }
                    }
                }
            }
            EVENT_EGS_STATE_CHANGE_FIELD_REQ => {
                let mut r = KReader::new(payload);
                self.current_map_id = r.read_i32().unwrap_or(20_000);
                let mut w = KWriter::default();
                w.write_i32(0);
                if let Some(f) = self.encrypt_event(EVENT_EGS_STATE_CHANGE_FIELD_ACK, &w.buf) {
                    out.push(f);
                }
            }
            EVENT_EGS_FIELD_LOADING_COMPLETE_REQ => {
                if let (Some(ref account_id), Some(ref u)) = (&self.account_id, &self.active_unit) {
                    fabric.upsert_presence(VillagePresenceEntry {
                        account_id: account_id.clone(),
                        user_uid: self.user_uid,
                        unit_uid: u.unit_uid,
                        nickname: u.nickname.clone(),
                        hero_id: u.hero_id.clone(),
                        second_class_id: u.second_class_id.clone(),
                        world_slug: u.last_world_slug.clone(),
                        map_id: self.current_map_id,
                        pos: [0.0, 0.0, 0.0],
                        is_right: true,
                        pose_id: None,
                        last_seen_ms: chrono::Utc::now().timestamp_millis(),
                    });
                }
                let mut w = KWriter::default();
                w.write_i32(0);
                if let Some(f) = self.encrypt_event(EVENT_EGS_FIELD_LOADING_COMPLETE_ACK, &w.buf) {
                    out.push(f);
                }
            }
            EVENT_EGS_CHAT_REQ => {
                let mut r = KReader::new(payload);
                let _packet_type = r.read_u8().unwrap_or(1);
                let _chat_type = r.read_u8().unwrap_or(0);
                let _receiver_uid = r.read_i64().unwrap_or(-1);
                let _receiver_nick = r.read_wstring().unwrap_or_default();
                let message = r.read_wstring().unwrap_or_default();

                let mut wack = KWriter::default();
                wack.write_i32(0);
                if let Some(f) = self.encrypt_event(EVENT_EGS_CHAT_ACK, &wack.buf) {
                    out.push(f);
                }

                let sender_nick = self
                    .active_unit
                    .as_ref()
                    .map(|u| u.nickname.clone())
                    .unwrap_or_else(|| self.username.clone());
                let world_slug = self
                    .active_unit
                    .as_ref()
                    .map(|u| u.last_world_slug.clone())
                    .unwrap_or_else(|| "ruben_village".to_string());
                let rec = fabric.record_and_publish_chat(
                    "village",
                    &world_slug,
                    self.user_uid,
                    &sender_nick,
                    &message,
                );
                broadcast_chat = Some(rec);
            }
            EVENT_EGS_JOIN_BATTLE_FIELD_REQ => {
                let mut r = KReader::new(payload);
                self.current_map_id = r.read_i32().unwrap_or(100_001);
                let mut w = KWriter::default();
                w.write_i32(0);
                if let Some(f) = self.encrypt_event(EVENT_EGS_JOIN_BATTLE_FIELD_ACK, &w.buf) {
                    out.push(f);
                }
            }
            EVENT_EGS_BATTLE_FIELD_NPC_LOAD_COMPLETE_REQ => {
                let mut w = KWriter::default();
                w.write_i32(0);
                if let Some(f) =
                    self.encrypt_event(EVENT_EGS_BATTLE_FIELD_NPC_LOAD_COMPLETE_ACK, &w.buf)
                {
                    out.push(f);
                }
            }
            EVENT_EGS_BATTLE_FIELD_JOIN_USER_LOAD_COMPLETE_NOT => {}
            EVENT_EGS_UPDATE_BATTLE_FIELD_USER_POS_NOT => {
                let mut r = KReader::new(payload);
                let x = r.read_f32().unwrap_or(0.0);
                let y = r.read_f32().unwrap_or(0.0);
                let z = r.read_f32().unwrap_or(0.0);
                if let (Some(ref account_id), Some(ref u)) = (&self.account_id, &self.active_unit) {
                    fabric.upsert_presence(VillagePresenceEntry {
                        account_id: account_id.clone(),
                        user_uid: self.user_uid,
                        unit_uid: u.unit_uid,
                        nickname: u.nickname.clone(),
                        hero_id: u.hero_id.clone(),
                        second_class_id: u.second_class_id.clone(),
                        world_slug: "ruben_battlefield".to_string(),
                        map_id: self.current_map_id,
                        pos: [x, y, z],
                        is_right: true,
                        pose_id: None,
                        last_seen_ms: chrono::Utc::now().timestamp_millis(),
                    });
                    fabric.stream_hub().publish(
                        "world:ruben_battlefield",
                        "presence.move",
                        json!({
                            "unit_uid": u.unit_uid,
                            "nickname": u.nickname,
                            "pos": [x, y, z],
                        }),
                    );
                }
            }
            _ => {}
        }

        (out, broadcast_chat)
    }
}

/// Exact `KUnitInfo` wire serializer parsed by `HEAV3NS-CLIENT/core/src/client_session.rs::parse_kunit_info_prefix`.
pub fn write_kunit_info(w: &mut KWriter, u: &CharacterUnit) {
    w.write_i64(u.owner_user_uid);
    w.write_u8(0); // auth_level
    w.write_i64(u.unit_uid);
    w.write_u32(1); // server_group
    w.write_u8(u.unit_class);
    w.write_wstring(&u.nickname);
    w.write_wstring("127.0.0.1"); // ip
    w.write_u16(9401); // port
    w.write_i32(u.ed);
    w.write_u8(u.level);
    w.write_i32(u.exp);
    // 31-byte `write_kunit_pvp_summary` block:
    w.write_i32(0); // vs_point
    w.write_i32(0); // win
    w.write_i32(0); // lose
    w.write_i32(0); // seceder
    w.write_i32(1200); // rating
    w.write_bool(false); // b0
    w.write_u8(1); // rank
    w.write_u32(16); // k_factor
    w.write_bool(false); // b1
    w.write_i32(0); // apoint
    w.write_i32(0); // sp
    w.write_i32(0); // csp
    w.write_i32(0); // z0
    w.write_wstring(""); // guild/title placeholder
    w.write_i32(0); // now_base_exp
    w.write_i32(1000); // next_base_exp
    w.write_i32(0); // z1
    w.write_i32(u.base_hp);
    for _ in 0..4 {
        w.write_i32(500);
    }
    w.write_i32(u.total_hp);
    for _ in 0..4 {
        w.write_i32(500);
    }
    w.write_i32(u.last_map_id);
}
