//! Envelope encryption module.
//!
//! DEK (Data Encryption Key) encrypts/decrypts Tokens via AES-256-GCM.
//! KEK (Key Encryption Key) is derived via Argon2id(password, salt) and used only
//! to wrap/unwrap the DEK.

use std::path::Path;

use argon2::{
    Algorithm, Argon2, Params, Version,
    password_hash::{PasswordHasher, SaltString},
};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use ring::rand::{SecureRandom, SystemRandom};
use base64::{engine::general_purpose::STANDARD as B64, Engine};

use crate::error::{CryptoSnafu, AppError};

const DEK_FILE: &str = "data/dek.enc";
const NONCE_LEN: usize = 12; // AES-256-GCM nonce = 96 bits

pub struct CryptoStore {
    dek: LessSafeKey,
    /// DEK plaintext, only used for change_password
    dek_plaintext: [u8; 32],
}

impl CryptoStore {
    /// First boot: randomly generate DEK → encrypt with KEK → write to file.
    pub fn init(password: &str) -> Result<Self, AppError> {
        let rng = SystemRandom::new();

        // Generate random DEK (256-bit)
        let mut dek_bytes = [0u8; 32];
        rng.fill(&mut dek_bytes)
            .map_err(|e| CryptoSnafu { message: format!("failed to generate DEK: {e}") }.build())?;

        // Persist DEK to file
        let salt = generate_salt(&rng);
        let kek = derive_kek(password, &salt)?;
        let encrypted_dek = seal(&kek, &dek_bytes, &rng)
            .map_err(|e| CryptoSnafu { message: format!("failed to encrypt DEK: {e}") }.build())?;

        // Write to file: salt (16) + nonce (12) + ciphertext
        let mut payload = Vec::new();
        payload.extend_from_slice(&salt);
        payload.extend_from_slice(&encrypted_dek.nonce);
        payload.extend_from_slice(&encrypted_dek.ciphertext);

        let dir = Path::new("data");
        std::fs::create_dir_all(dir)
            .map_err(|e| CryptoSnafu { message: format!("mkdir data: {e}") }.build())?;
        std::fs::write(DEK_FILE, payload)
            .map_err(|e| CryptoSnafu { message: format!("write dek.enc: {e}") }.build())?;

        let unbound = UnboundKey::new(&AES_256_GCM, &dek_bytes)
            .map_err(|_| CryptoSnafu { message: "bad DEK".to_string() }.build())?;
        Ok(Self {
            dek: LessSafeKey::new(unbound),
            dek_plaintext: dek_bytes,
        })
    }

    /// Subsequent boots: read file → KEK decrypt → DEK stays in memory.
    pub fn unlock(password: &str) -> Result<Self, AppError> {
        let payload = std::fs::read(DEK_FILE).map_err(|e| {
            CryptoSnafu {
                message: format!("read dek.enc: {e} — run with ENCRYPTION_PASSWORD to init"),
            }.build()
        })?;

        if payload.len() < 16 + 12 + 1 {
            return CryptoSnafu { message: "dek.enc corrupted".to_string() }.fail();
        }

        let salt: [u8; 16] = payload[..16].try_into().unwrap();
        let nonce_bytes: [u8; 12] = payload[16..28].try_into().unwrap();
        let ciphertext = &payload[28..];

        let kek = derive_kek(password, &salt)?;
        let dek_bytes = open(&kek, &nonce_bytes, ciphertext)
            .map_err(|e| CryptoSnafu { message: format!("wrong password or corrupted DEK: {e}") }.build())?;

        let mut dek_arr = [0u8; 32];
        dek_arr.copy_from_slice(&dek_bytes);

        let unbound = UnboundKey::new(&AES_256_GCM, &dek_arr)
            .map_err(|_| CryptoSnafu { message: "bad DEK".to_string() }.build())?;
        Ok(Self {
            dek: LessSafeKey::new(unbound),
            dek_plaintext: dek_arr,
        })
    }

    /// Change password: re-encrypt DEK with new password.
    pub fn change_password(&self, _old_password: &str, new_password: &str) -> Result<(), AppError> {
        let rng = SystemRandom::new();
        let salt = generate_salt(&rng);
        let new_kek = derive_kek(new_password, &salt)?;
        let encrypted_dek = seal(&new_kek, &self.dek_plaintext, &rng)
            .map_err(|e| CryptoSnafu { message: format!("failed to re-encrypt DEK: {e}") }.build())?;

        let mut payload = Vec::new();
        payload.extend_from_slice(&salt);
        payload.extend_from_slice(&encrypted_dek.nonce);
        payload.extend_from_slice(&encrypted_dek.ciphertext);

        std::fs::write(DEK_FILE, payload)
            .map_err(|e| CryptoSnafu { message: format!("write dek.enc: {e}") }.build())?;

        Ok(())
    }

    /// Reset password: generate new DEK, overwrite file, all old Tokens invalidated.
    pub fn reset_password(new_password: &str) -> Result<Self, AppError> {
        let _ = std::fs::remove_file(DEK_FILE);
        Self::init(new_password)
    }

    /// AES-256-GCM encrypt → Base64.
    pub fn encrypt(&self, plaintext: &str) -> Result<String, AppError> {
        let rng = SystemRandom::new();
        let encrypted = seal(&self.dek, plaintext.as_bytes(), &rng)
            .map_err(|e| CryptoSnafu { message: format!("encrypt: {e}") }.build())?;
        let mut combined = Vec::new();
        combined.extend_from_slice(&encrypted.nonce);
        combined.extend_from_slice(&encrypted.ciphertext);
        Ok(B64.encode(&combined))
    }

    /// Base64 → AES-256-GCM decrypt → String.
    pub fn decrypt(&self, encoded: &str) -> Result<String, AppError> {
        let combined = B64
            .decode(encoded)
            .map_err(|e| CryptoSnafu { message: format!("base64 decode: {e}") }.build())?;
        if combined.len() < 12 + 1 {
            return CryptoSnafu { message: "ciphertext too short".to_string() }.fail();
        }
        let nonce_bytes: [u8; 12] = combined[..12].try_into().unwrap();
        let ciphertext = &combined[12..];
        let plaintext = open(&self.dek, &nonce_bytes, ciphertext)
            .map_err(|e| CryptoSnafu { message: format!("decrypt: {e}") }.build())?;
        String::from_utf8(plaintext)
            .map_err(|e| CryptoSnafu { message: format!("utf8: {e}") }.build())
    }
}

// ─── Internal utilities ─────────────────────────────────────────────────────

struct SealResult {
    nonce: [u8; NONCE_LEN],
    ciphertext: Vec<u8>,
}

fn seal(
    key: &LessSafeKey,
    plaintext: &[u8],
    rng: &SystemRandom,
) -> Result<SealResult, ring::error::Unspecified> {
    let mut nonce_bytes = [0u8; NONCE_LEN];
    rng.fill(&mut nonce_bytes)?;
    let nonce = Nonce::assume_unique_for_key(nonce_bytes);
    let mut ciphertext = plaintext.to_vec();
    key.seal_in_place_append_tag(nonce, Aad::empty(), &mut ciphertext)?;
    Ok(SealResult {
        nonce: nonce_bytes,
        ciphertext,
    })
}

fn open(
    key: &LessSafeKey,
    nonce: &[u8; NONCE_LEN],
    ciphertext: &[u8],
) -> Result<Vec<u8>, ring::error::Unspecified> {
    let nonce = Nonce::assume_unique_for_key(*nonce);
    let mut data = ciphertext.to_vec();
    key.open_in_place(nonce, Aad::empty(), &mut data)?;
    let plaintext_len = data.len() - 16;
    data.truncate(plaintext_len);
    Ok(data)
}

fn generate_salt(rng: &SystemRandom) -> [u8; 16] {
    let mut salt = [0u8; 16];
    rng.fill(&mut salt)
        .expect("SystemRandom::fill should not fail");
    salt
}

fn derive_kek(password: &str, salt: &[u8; 16]) -> Result<LessSafeKey, AppError> {
    let salt_string = SaltString::encode_b64(salt)
        .map_err(|e| CryptoSnafu { message: format!("salt encode: {e}") }.build())?;

    let argon2 = Argon2::new(
        Algorithm::Argon2id,
        Version::V0x13,
        Params::new(19 * 1024, 2, 1, None)
            .map_err(|e| CryptoSnafu { message: format!("argon2 params: {e}") }.build())?,
    );

    let hash = argon2
        .hash_password(password.as_bytes(), &salt_string)
        .map_err(|e| CryptoSnafu { message: format!("argon2 hash: {e}") }.build())?;
    let hash_bytes = hash.hash
        .ok_or_else(|| CryptoSnafu { message: "argon2: no hash output".to_string() }.build())?;

    let mut kek_bytes = [0u8; 32];
    kek_bytes.copy_from_slice(hash_bytes.as_bytes());

    let unbound = UnboundKey::new(&AES_256_GCM, &kek_bytes)
        .map_err(|_| CryptoSnafu { message: "bad KEK".to_string() }.build())?;
    Ok(LessSafeKey::new(unbound))
}
