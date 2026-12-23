// [LAYER: INFRASTRUCTURE]
//! Concrete `ICredentialVault` implementation using Argon2id, AES-256-GCM, and SHA-256.

use crate::domain::error::ServerError;
use crate::domain::interfaces::ICredentialVault;
use crate::plumbing::crypto::{
    constant_time_eq, derive_aes256_key, generate_opaque_token, hash_password_argon2id,
    open_aes_gcm, seal_aes_gcm, sha256_hex, verify_password_argon2id,
};

pub struct AesGcmCredentialVault {
    master_secret: String,
    internal_secret: String,
}

impl std::fmt::Debug for AesGcmCredentialVault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AesGcmCredentialVault")
            .field("master_secret", &"[REDACTED]")
            .field("internal_secret", &"[REDACTED]")
            .finish()
    }
}

impl AesGcmCredentialVault {
    pub fn new(master_secret: String, internal_secret: String) -> Self {
        Self {
            master_secret,
            internal_secret,
        }
    }
}

impl ICredentialVault for AesGcmCredentialVault {
    fn hash_password(&self, password: &str) -> Result<String, ServerError> {
        hash_password_argon2id(password).map_err(ServerError::Internal)
    }

    fn verify_password(&self, password: &str, encoded_hash: &str) -> bool {
        verify_password_argon2id(password, encoded_hash)
    }

    fn mint_session_token(&self) -> (String, String) {
        let raw = generate_opaque_token("hv_tok");
        let hash = self.hash_token(&raw);
        (raw, hash)
    }

    fn hash_token(&self, raw_token: &str) -> String {
        format!("sha256:{}", sha256_hex(raw_token.as_bytes()))
    }

    fn seal_secret(&self, scope: &str, plaintext: &[u8]) -> Result<Vec<u8>, ServerError> {
        let key = derive_aes256_key(&self.master_secret, scope);
        seal_aes_gcm(&key, plaintext).map_err(ServerError::Internal)
    }

    fn open_secret(&self, scope: &str, sealed: &[u8]) -> Result<Vec<u8>, ServerError> {
        let key = derive_aes256_key(&self.master_secret, scope);
        open_aes_gcm(&key, sealed).map_err(ServerError::Unauthorized)
    }

    fn verify_internal_secret(&self, candidate: &str) -> bool {
        if self.internal_secret.is_empty() || candidate.is_empty() {
            return false;
        }
        constant_time_eq(self.internal_secret.as_bytes(), candidate.as_bytes())
    }
}
