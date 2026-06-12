use std::env;

use aes_gcm::aead::{Aead, AeadCore};
use aes_gcm::{Aes256Gcm, Key, KeyInit, Nonce};
use anyhow::{Result, anyhow};
use argon2::password_hash::{
    PasswordHash, PasswordHasher, PasswordVerifier, SaltString, rand_core::OsRng,
};
use argon2::{Algorithm, Argon2, Params, Version};
use base64::{Engine as _, engine::general_purpose};
use serde::{Deserialize, Serialize};

const ARGON2_MEMORY_COST_KIB: u32 = 65_536;
const ARGON2_TIME_COST: u32 = 3;
const ARGON2_THREADS: u32 = 2;
const PASSWORD_PEPPER_ENV: &str = "PASSWORD_PEPPER";

#[derive(Serialize, Deserialize)]
struct EncryptedData {
    ciphertext: String,
    nonce: String,
    salt: String,
}

/// Secure password hashing using Argon2id with a per-hash salt stored in the PHC string.
pub fn hash_password_secure(password: &str) -> Result<String> {
    let salt = SaltString::generate(&mut OsRng);
    configured_argon2()?
        .hash_password(&peppered_password(password)?, &salt)
        .map(|hash| hash.to_string())
        .map_err(|e| anyhow!("Password hashing failed: {}", e))
}

/// Verify password against the current peppered Argon2id configuration.
pub fn verify_password_secure(password: &str, hash: &str) -> Result<bool> {
    let parsed_hash = PasswordHash::new(hash).map_err(|e| anyhow!("Invalid hash format: {}", e))?;

    match configured_argon2()?.verify_password(&peppered_password(password)?, &parsed_hash) {
        Ok(()) => Ok(true),
        Err(argon2::password_hash::Error::Password) => Ok(false),
        Err(e) => Err(anyhow!("Password verification failed: {}", e)),
    }
}

/// Derive a 256-bit key from the provided password using Argon2id and a supplied salt
fn derive_key(password: &str, salt: &[u8]) -> Result<[u8; 32]> {
    let mut key = [0u8; 32];
    Argon2::default()
        .hash_password_into(password.as_bytes(), salt, &mut key)
        .map_err(|e| anyhow!("Key derivation failed: {}", e))?;
    Ok(key)
}

/// Encrypt API keys and sensitive data using AES-256-GCM
pub fn encrypt_api_key(api_key: &str, master_key: &str) -> Result<String> {
    let salt_bytes: [u8; 16] = rand::random();
    let salt_b64 = general_purpose::STANDARD.encode(salt_bytes);
    let key_bytes = derive_key(master_key, &salt_bytes)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);

    let cipher = Aes256Gcm::new(key);
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);

    let ciphertext = cipher
        .encrypt(&nonce, api_key.as_bytes())
        .map_err(|e| anyhow!("Encryption failed: {}", e))?;

    let encrypted_data = EncryptedData {
        ciphertext: general_purpose::STANDARD.encode(ciphertext),
        nonce: general_purpose::STANDARD.encode(nonce),
        salt: salt_b64,
    };

    let json = serde_json::to_string(&encrypted_data)?;
    Ok(general_purpose::STANDARD.encode(json))
}

/// Decrypt API keys
pub fn decrypt_api_key(encrypted_data: &str, master_key: &str) -> Result<String> {
    let json_bytes = general_purpose::STANDARD
        .decode(encrypted_data)
        .map_err(|e| anyhow!("Invalid base64: {}", e))?;

    let json_str = String::from_utf8(json_bytes)?;
    let encrypted: EncryptedData = serde_json::from_str(&json_str)?;

    let salt_bytes = general_purpose::STANDARD
        .decode(&encrypted.salt)
        .map_err(|e| anyhow!("Invalid salt encoding: {}", e))?;
    let key_bytes = derive_key(master_key, &salt_bytes)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);

    let cipher = Aes256Gcm::new(key);
    let nonce = general_purpose::STANDARD.decode(&encrypted.nonce)?;
    let ciphertext = general_purpose::STANDARD.decode(&encrypted.ciphertext)?;

    let plaintext = cipher
        .decrypt(Nonce::from_slice(&nonce), ciphertext.as_ref())
        .map_err(|e| anyhow!("Decryption failed: {}", e))?;

    Ok(String::from_utf8(plaintext)?)
}

/// Generate cryptographically secure random string
pub fn generate_secure_token(length: usize) -> String {
    let bytes: Vec<u8> = (0..length).map(|_| rand::random::<u8>()).collect();
    general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn configured_argon2() -> Result<Argon2<'static>> {
    let params = Params::new(
        ARGON2_MEMORY_COST_KIB,
        ARGON2_TIME_COST,
        ARGON2_THREADS,
        Some(32),
    )
    .map_err(|e| anyhow!("Invalid Argon2 parameters: {}", e))?;
    Ok(Argon2::new(Algorithm::Argon2id, Version::V0x13, params))
}

fn peppered_password(password: &str) -> Result<Vec<u8>> {
    let pepper = env::var(PASSWORD_PEPPER_ENV).map_err(|_| {
        anyhow!(
            "Missing required {} environment variable",
            PASSWORD_PEPPER_ENV
        )
    })?;
    let mut combined = Vec::with_capacity(pepper.len() + password.len() + 1);
    combined.extend_from_slice(pepper.as_bytes());
    combined.push(0);
    combined.extend_from_slice(password.as_bytes());
    Ok(combined)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_password_hashing() {
        unsafe {
            std::env::set_var(PASSWORD_PEPPER_ENV, "test-pepper");
        }
        let password = "test_password_123!";
        let hash = hash_password_secure(password).unwrap();

        assert!(verify_password_secure(password, &hash).unwrap());
        assert!(!verify_password_secure("wrong_password", &hash).unwrap());
    }

    #[test]
    fn test_api_key_encryption() {
        let api_key = "test_api_key_12345";
        let master_key = "master_encryption_key";

        let encrypted = encrypt_api_key(api_key, master_key).unwrap();
        let decrypted = decrypt_api_key(&encrypted, master_key).unwrap();

        assert_eq!(api_key, decrypted);
    }
}
