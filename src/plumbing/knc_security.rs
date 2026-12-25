// [LAYER: PLUMBING]
//! Retail-verified KOG `KncSecurity` (DES-CBC + HMAC-MD5-80 + KOG padding) and `KSerializer` (`KEvent`) codec.
//! Byte-for-byte wire parity with `HEAV3NS-CLIENT/core/src/knc_security.rs`.

use cbc::cipher::{block_padding::NoPadding, BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use des::Des;
use flate2::read::ZlibDecoder;
use hmac::{Hmac, Mac};
use md5::Md5;
use std::io::Read;

type DesCbcEnc = cbc::Encryptor<Des>;
type DesCbcDec = cbc::Decryptor<Des>;
type HmacMd5 = Hmac<Md5>;

pub const DEFAULT_AUTH_KEY: [u8; 8] = [0xc0, 0xd3, 0xbd, 0xc3, 0xb7, 0xce, 0xb8, 0xb8];
pub const DEFAULT_CRYPTO_KEY: [u8; 8] = [0xc7, 0xd8, 0xc4, 0xbf, 0xb5, 0xe9, 0xc0, 0xfd];

pub const EVENT_HEART_BEAT: u16 = 0x0000;
pub const EVENT_ACCEPT_CONNECTION_NOT: u16 = 0x0001;
pub const EVENT_EGS_CONNECT_REQ: u16 = 0x001a;
pub const EVENT_EGS_CONNECT_ACK: u16 = 0x001b;
pub const EVENT_EGS_VERIFY_ACCOUNT_REQ: u16 = 0x001e;
pub const EVENT_EGS_VERIFY_ACCOUNT_ACK: u16 = 0x001f;
pub const EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_REQ: u16 = 0x0022;
pub const EVENT_EGS_MY_UNIT_AND_INVENTORY_INFO_LIST_ACK: u16 = 0x0023;
pub const EVENT_EGS_CREATE_UNIT_REQ: u16 = 0x0024;
pub const EVENT_EGS_CREATE_UNIT_ACK: u16 = 0x0025;
pub const EVENT_EGS_SELECT_UNIT_REQ: u16 = 0x0028;
pub const EVENT_EGS_SELECT_UNIT_ACK: u16 = 0x0029;
pub const EVENT_EGS_SELECT_UNIT_1_NOT: u16 = 0x002a;
pub const EVENT_EGS_SELECT_UNIT_4_NOT: u16 = 0x002d;
pub const EVENT_EGS_CHAT_REQ: u16 = 0x0088;
pub const EVENT_EGS_CHAT_ACK: u16 = 0x0089;
pub const EVENT_EGS_CHAT_NOT: u16 = 0x008a;
pub const EVENT_EGS_STATE_CHANGE_FIELD_REQ: u16 = 0x0231;
pub const EVENT_EGS_STATE_CHANGE_FIELD_ACK: u16 = 0x0232;
pub const EVENT_EGS_FIELD_LOADING_COMPLETE_REQ: u16 = 0x0233;
pub const EVENT_EGS_FIELD_LOADING_COMPLETE_ACK: u16 = 0x0234;
pub const EVENT_EGS_JOIN_BATTLE_FIELD_REQ: u16 = 0x036f;
pub const EVENT_EGS_JOIN_BATTLE_FIELD_ACK: u16 = 0x0370;
pub const EVENT_EGS_BATTLE_FIELD_JOIN_USER_LOAD_COMPLETE_NOT: u16 = 0x0373;
pub const EVENT_EGS_BATTLE_FIELD_NPC_LOAD_COMPLETE_REQ: u16 = 0x0375;
pub const EVENT_EGS_BATTLE_FIELD_NPC_LOAD_COMPLETE_ACK: u16 = 0x0376;
pub const EVENT_EGS_UPDATE_BATTLE_FIELD_USER_POS_NOT: u16 = 0x0379;

pub const MAX_EVENT_PAYLOAD_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug)]
pub struct SecurityAssociation {
    pub spi: u16,
    pub crypto_key: [u8; 8],
    pub auth_key: [u8; 8],
    pub send_seq: u32,
}

impl SecurityAssociation {
    pub fn default_sa0() -> Self {
        Self {
            spi: 0,
            crypto_key: DEFAULT_CRYPTO_KEY,
            auth_key: DEFAULT_AUTH_KEY,
            send_seq: 0,
        }
    }

    pub fn new_session(spi: u16, crypto_key: [u8; 8], auth_key: [u8; 8]) -> Self {
        Self {
            spi,
            crypto_key,
            auth_key,
            send_seq: 0,
        }
    }
}

pub const fn checked_kog_padded_len(plaintext_len: usize) -> Option<usize> {
    let Some(plus_one) = plaintext_len.checked_add(1) else {
        return None;
    };
    let pad_len = 8 - (plus_one & 7);
    plus_one.checked_add(pad_len)
}

pub fn kog_unpad(padded: &[u8]) -> Option<&[u8]> {
    let &pad_len_byte = padded.last()?;
    let pad_len = pad_len_byte as usize;
    if pad_len > 8 || padded.len() < pad_len + 1 {
        return None;
    }
    let split = padded.len() - pad_len - 1;
    for (idx, &b) in padded[split..padded.len() - 1].iter().enumerate() {
        if b != (idx + 1) as u8 {
            return None;
        }
    }
    Some(&padded[..split])
}

pub fn random_iv() -> [u8; 8] {
    let u = uuid::Uuid::new_v4();
    u.as_bytes()[..8].try_into().expect("8-byte IV")
}

pub fn random_ascii_key() -> [u8; 8] {
    let mut out = [0u8; 8];
    let mut idx = 0;
    while idx < 8 {
        let u = uuid::Uuid::new_v4();
        for &b in u.as_bytes() {
            if (0x21..=0x7e).contains(&b) {
                out[idx] = b;
                idx += 1;
                if idx == 8 {
                    break;
                }
            }
        }
    }
    out
}

pub fn try_encrypt_frame(
    sa: &mut SecurityAssociation,
    iv: [u8; 8],
    plaintext: &[u8],
) -> Result<Vec<u8>, &'static str> {
    let padded_len =
        checked_kog_padded_len(plaintext.len()).ok_or("KNC frame length exceeds u16::MAX")?;
    let inner_len = 2usize
        .saturating_add(4)
        .saturating_add(8)
        .saturating_add(padded_len)
        .saturating_add(10);
    let total_len = u16::try_from(2usize.saturating_add(inner_len))
        .map_err(|_| "KNC frame length exceeds u16::MAX")?;

    let next_seq = sa.send_seq.wrapping_add(1);
    let mut frame = Vec::with_capacity(total_len as usize);
    frame.extend_from_slice(&total_len.to_le_bytes());
    frame.extend_from_slice(&sa.spi.to_le_bytes());
    frame.extend_from_slice(&next_seq.to_le_bytes());
    frame.extend_from_slice(&iv);

    let cipher_start = frame.len();
    let pad_len = 8 - ((plaintext.len() + 1) & 7);
    frame.extend_from_slice(plaintext);
    for i in 1..=pad_len {
        frame.push(i as u8);
    }
    frame.push(pad_len as u8);
    let cipher_len = frame.len() - cipher_start;
    if cipher_len != padded_len {
        return Err("KNC padding length invariant violated");
    }

    let enc = DesCbcEnc::new(&sa.crypto_key.into(), &iv.into());
    enc.encrypt_padded_mut::<NoPadding>(&mut frame[cipher_start..], cipher_len)
        .map_err(|_| "KNC encryption alignment error")?;

    let mut mac = <HmacMd5 as Mac>::new_from_slice(&sa.auth_key).map_err(|_| "HMAC key error")?;
    mac.update(&frame[2..]);
    let tag = mac.finalize().into_bytes();
    frame.extend_from_slice(&tag[..10]);
    if frame.len() != total_len as usize {
        return Err("KNC wire frame length invariant violated");
    }
    sa.send_seq = next_seq;
    Ok(frame)
}

pub fn decrypt_inner(
    inner: &[u8],
    sa0: &SecurityAssociation,
    session_sa: Option<&SecurityAssociation>,
) -> Option<(u16, u32, Vec<u8>)> {
    if inner.len() < 24 {
        return None;
    }
    let spi = u16::from_le_bytes([inner[0], inner[1]]);
    let seq = u32::from_le_bytes([inner[2], inner[3], inner[4], inner[5]]);
    let sa = if spi == 0 { sa0 } else { session_sa? };

    let data_end = inner.len() - 10;
    let mut mac = <HmacMd5 as Mac>::new_from_slice(&sa.auth_key).ok()?;
    mac.update(&inner[..data_end]);
    let expected = mac.finalize().into_bytes();
    let tag = &inner[data_end..];
    let mut diff = 0u8;
    for i in 0..10 {
        diff |= expected[i] ^ tag[i];
    }
    if diff != 0 {
        return None;
    }

    let iv: [u8; 8] = inner[6..14].try_into().ok()?;
    let mut buf = inner[14..data_end].to_vec();
    if buf.is_empty() || !buf.len().is_multiple_of(8) {
        return None;
    }
    let dec = DesCbcDec::new(&sa.crypto_key.into(), &iv.into());
    dec.decrypt_padded_mut::<NoPadding>(&mut buf).ok()?;
    let unpadded_len = kog_unpad(&buf)?.len();
    buf.truncate(unpadded_len);
    Some((spi, seq, buf))
}

#[derive(Default)]
pub struct KWriter {
    pub buf: Vec<u8>,
}

impl KWriter {
    pub fn write_u8(&mut self, v: u8) {
        self.buf.push(v);
    }
    pub fn write_bool(&mut self, v: bool) {
        self.buf.push(u8::from(v));
    }
    pub fn write_u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }
    pub fn write_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }
    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }
    pub fn write_f32(&mut self, v: f32) {
        self.write_u32(v.to_bits());
    }
    pub fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }
    pub fn write_bytes_str(&mut self, b: &[u8]) {
        self.write_u32(b.len() as u32);
        self.buf.extend_from_slice(b);
    }
    pub fn write_wstring(&mut self, s: &str) {
        let byte_len = s.encode_utf16().count().saturating_mul(2);
        self.write_u32(byte_len as u32);
        self.buf.reserve(byte_len);
        for u in s.encode_utf16() {
            self.buf.extend_from_slice(&u.to_le_bytes());
        }
    }
}

pub struct KReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> KReader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }
    pub fn read_u8(&mut self) -> Option<u8> {
        let b = *self.data.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }
    pub fn read_bool(&mut self) -> Option<bool> {
        Some(self.read_u8()? != 0)
    }
    pub fn read_u16(&mut self) -> Option<u16> {
        let end = self.pos.checked_add(2)?;
        let s: [u8; 2] = self.data.get(self.pos..end)?.try_into().ok()?;
        self.pos = end;
        Some(u16::from_be_bytes(s))
    }
    pub fn read_u32(&mut self) -> Option<u32> {
        let end = self.pos.checked_add(4)?;
        let s: [u8; 4] = self.data.get(self.pos..end)?.try_into().ok()?;
        self.pos = end;
        Some(u32::from_be_bytes(s))
    }
    pub fn read_i32(&mut self) -> Option<i32> {
        Some(self.read_u32()? as i32)
    }
    pub fn read_f32(&mut self) -> Option<f32> {
        Some(f32::from_bits(self.read_u32()?))
    }
    pub fn read_i64(&mut self) -> Option<i64> {
        let end = self.pos.checked_add(8)?;
        let s: [u8; 8] = self.data.get(self.pos..end)?.try_into().ok()?;
        self.pos = end;
        Some(i64::from_be_bytes(s))
    }
    pub fn read_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(len)?;
        let s = self.data.get(self.pos..end)?;
        self.pos = end;
        Some(s)
    }
    pub fn read_wstring(&mut self) -> Option<String> {
        let byte_len = self.read_u32()? as usize;
        if !byte_len.is_multiple_of(2) {
            return None;
        }
        let bytes = self.read_bytes(byte_len)?;
        let units: Vec<u16> = bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes(*c))
            .collect();
        Some(String::from_utf16_lossy(&units))
    }
}

pub fn serialize_event(event_id: u16, payload: &[u8]) -> Vec<u8> {
    let extra = if payload.is_empty() {
        0
    } else {
        1 + payload.len()
    };
    let mut w = KWriter {
        buf: Vec::with_capacity(30 + extra),
    };
    w.write_u32(0);
    w.write_u32(0);
    w.write_i64(0);
    w.write_i64(0);
    w.write_u16(event_id);
    w.write_u32(payload.len() as u32);
    if !payload.is_empty() {
        w.write_bool(false);
        w.buf.extend_from_slice(payload);
    }
    w.buf
}

pub fn deserialize_event(raw: &[u8]) -> Option<(u16, Vec<u8>)> {
    let mut r = KReader::new(raw);
    let _performer_id = r.read_u32()?;
    let uid_count = r.read_u32()? as usize;
    if uid_count > 1_024 {
        return None;
    }
    for _ in 0..uid_count {
        let _ = r.read_i64()?;
    }
    let _from = r.read_i64()?;
    let _to = r.read_i64()?;
    let event_id = r.read_u16()?;
    let buf_len = r.read_u32()? as usize;
    if buf_len == 0 {
        return Some((event_id, Vec::new()));
    }
    if buf_len > MAX_EVENT_PAYLOAD_BYTES {
        return None;
    }
    let compressed = r.read_bool()?;
    let body = r.read_bytes(buf_len)?;
    if compressed {
        let dec = ZlibDecoder::new(body);
        let mut out = Vec::new();
        dec.take((MAX_EVENT_PAYLOAD_BYTES + 1) as u64)
            .read_to_end(&mut out)
            .ok()?;
        if out.len() > MAX_EVENT_PAYLOAD_BYTES {
            return None;
        }
        Some((event_id, out))
    } else {
        Some((event_id, body.to_vec()))
    }
}

pub fn build_accept_connection_not(spi: u16, crypto_key: &[u8; 8], auth_key: &[u8; 8]) -> Vec<u8> {
    let mut w = KWriter::default();
    w.write_u16(spi);
    w.write_bytes_str(auth_key);
    w.write_bytes_str(crypto_key);
    w.write_u32(0);
    w.write_u32(0);
    w.write_u32(0);
    serialize_event(EVENT_ACCEPT_CONNECTION_NOT, &w.buf)
}
