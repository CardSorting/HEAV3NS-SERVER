// [LAYER: PLUMBING]
//! Stateless cryptographic primitives: SHA-256, HMAC-SHA256, AES-256-GCM sealing,
//! Argon2id password hashing, CRC32 integrity checksums, and constant-time equality.

use aes_gcm::{
    aead::{Aead, KeyInit},
    Aes256Gcm, Nonce,
};
use argon2::{
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Algorithm, Argon2, Params, Version,
};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

pub fn sha256_hex(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    hex::encode(h.finalize())
}

pub fn hmac_sha256_hex(secret: &[u8], message: &[u8]) -> String {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(secret).expect("HMAC accepts any key size");
    mac.update(message);
    hex::encode(mac.finalize().into_bytes())
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn derive_aes256_key(master_secret: &str, domain_tag: &str) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(domain_tag.as_bytes());
    h.update(b":");
    h.update(master_secret.as_bytes());
    h.finalize().into()
}

pub fn seal_aes_gcm(key: &[u8; 32], plaintext: &[u8]) -> Result<Vec<u8>, String> {
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|e| format!("aes key error: {e}"))?;
    let u = Uuid::new_v4();
    let nonce_bytes: [u8; 12] = u.as_bytes()[..12]
        .try_into()
        .map_err(|_| "nonce slice failed".to_string())?;
    let nonce = Nonce::from_slice(&nonce_bytes);
    let ct = cipher
        .encrypt(nonce, plaintext)
        .map_err(|e| format!("aes encrypt error: {e}"))?;
    let mut out = Vec::with_capacity(12 + ct.len());
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&ct);
    Ok(out)
}

pub fn open_aes_gcm(key: &[u8; 32], sealed: &[u8]) -> Result<Vec<u8>, String> {
    if sealed.len() < 13 {
        return Err("sealed payload too short".to_string());
    }
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|e| format!("aes key error: {e}"))?;
    let nonce = Nonce::from_slice(&sealed[..12]);
    cipher
        .decrypt(nonce, &sealed[12..])
        .map_err(|_| "aes decrypt authentication failed".to_string())
}

fn build_argon2() -> Argon2<'static> {
    // Balanced production-safe Argon2id params (19 MiB, 2 iterations, 1 lane — OWASP compliant).
    let params = Params::new(19_456, 2, 1, None).expect("valid Argon2id params");
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
}

pub fn hash_password_argon2id(password: &str) -> Result<String, String> {
    let salt_bytes = *Uuid::new_v4().as_bytes();
    let salt =
        SaltString::encode_b64(&salt_bytes).map_err(|e| format!("salt encode error: {e}"))?;
    build_argon2()
        .hash_password(password.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| format!("argon2 hash error: {e}"))
}

pub fn verify_password_argon2id(password: &str, encoded_hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(encoded_hash) else {
        return false;
    };
    build_argon2()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

pub fn generate_opaque_token(prefix: &str) -> String {
    let a = Uuid::new_v4().simple().to_string();
    let b = Uuid::new_v4().simple().to_string();
    format!("{prefix}_{a}{b}")
}

/// IEEE 802.3 CRC32 checksum (matches GALXAI `workspace-doctor.mjs` integrity envelopes).
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xffff_ffff;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0xedb8_8320;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aes_gcm_and_argon2id_roundtrip() {
        let key = derive_aes256_key("test-master-secret", "vault");
        let sealed = seal_aes_gcm(&key, b"heav3ns-secret-payload").unwrap();
        let opened = open_aes_gcm(&key, &sealed).unwrap();
        assert_eq!(opened, b"heav3ns-secret-payload");

        let hash = hash_password_argon2id("Phase1Proof!2026").unwrap();
        assert!(verify_password_argon2id("Phase1Proof!2026", &hash));
        assert!(!verify_password_argon2id("wrong-pass", &hash));
        assert_eq!(crc32_ieee(b"123456789"), 0xcbf4_3926);
    }
}
