//! Read-only decryption of EpochalQuant **Vault** credentials, so the arbitrage
//! service can trade with the SAME exchange API keys the main trading bot uses
//! (single source of truth — no separate copy, no re-entry).
//!
//! This is a **decrypt-only** port of the platform's credential crypto
//! (`EpochalQuant_Bot/src/security/crypto.rs` + `tenant_keys.rs`): the master
//! keyring (KEK), the Argon2id/HKDF key-derivation envelope, and the per-tenant
//! Data Encryption Key (software KMS). Vault secrets live in
//! `public.credential_vault`, encrypted under a per-tenant DEK whose *wrapped*
//! form is in `public.tenant_data_keys`; we unwrap the DEK under the shared
//! master keyring (`MASTER_ENCRYPTION_KEYS`, or legacy `MASTER_ENCRYPTION_KEY`)
//! and decrypt. Everything stays on the shared Postgres + env keyring — the SAME
//! key material the bot uses — so a credential the user added once in the Vault
//! decrypts identically here.
//!
//! ENCRYPT/WRAP is intentionally NOT ported: the arbitrage never writes Vault
//! credentials. Keys are managed in one place (the EpochalQuant Vault) and only
//! *read* here.

use std::collections::HashMap;
use std::env;

use aes_gcm::aead::Aead;
use aes_gcm::{Aes256Gcm, Key, KeyInit, Nonce};
use anyhow::{Result, anyhow};
use argon2::Argon2;
use base64::{Engine as _, engine::general_purpose};
use serde::Deserialize;
use sqlx::{PgPool, Row};
use uuid::Uuid;

const KEYRING_ENV: &str = "MASTER_ENCRYPTION_KEYS";
const KEYRING_PRIMARY_ENV: &str = "MASTER_ENCRYPTION_KEY_ID";
const KDF_VERSION_HKDF: u8 = 2;
const HKDF_INFO: &[u8] = b"epochalquant-credential-key-v2";

/// The credential envelope, matching the platform's `EncryptedData`. Only the
/// fields we need to *read* are kept; serde ignores the rest.
#[derive(Deserialize)]
struct EncryptedData {
    ciphertext: String,
    nonce: String,
    salt: String,
    #[serde(default)]
    version: Option<u8>,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    dek_version: Option<u32>,
}

/// A resolved set of master keys plus which is primary (mirrors the platform).
struct Keyring {
    keys: HashMap<String, String>,
}

impl Keyring {
    fn secret_for(&self, kid: &str) -> Option<&str> {
        self.keys.get(kid).map(String::as_str)
    }
}

/// Parse a keyring from raw env values. `Ok(None)` = legacy single-key mode.
fn parse_keyring(keys_json: Option<&str>, key_id: Option<&str>) -> Result<Option<Keyring>> {
    let keys_json = match keys_json.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => s,
        None => return Ok(None),
    };
    let keys: HashMap<String, String> = serde_json::from_str(keys_json).map_err(|e| {
        anyhow!("{KEYRING_ENV} must be a JSON object of {{\"kid\":\"secret\"}}: {e}")
    })?;
    if keys.is_empty() {
        return Ok(None);
    }
    if keys.values().any(|v| v.trim().is_empty()) {
        return Err(anyhow!("{KEYRING_ENV} contains an empty secret"));
    }
    // The primary kid only matters for new writes (which we never do); decrypt
    // resolves the per-record kid directly. We just validate it when present.
    if let Some(id) = key_id.map(str::trim).filter(|s| !s.is_empty()) {
        if !keys.contains_key(id) {
            return Err(anyhow!(
                "{KEYRING_PRIMARY_ENV} '{id}' is not present in {KEYRING_ENV}"
            ));
        }
    }
    Ok(Some(Keyring { keys }))
}

fn load_keyring() -> Result<Option<Keyring>> {
    parse_keyring(
        env::var(KEYRING_ENV).ok().as_deref(),
        env::var(KEYRING_PRIMARY_ENV).ok().as_deref(),
    )
}

fn parse_envelope(encrypted_data: &str) -> Result<EncryptedData> {
    let json_bytes = general_purpose::STANDARD
        .decode(encrypted_data)
        .map_err(|e| anyhow!("Invalid base64: {e}"))?;
    let json_str = String::from_utf8(json_bytes)?;
    Ok(serde_json::from_str(&json_str)?)
}

fn derive_key_argon2(password: &str, salt: &[u8]) -> Result<[u8; 32]> {
    let mut key = [0u8; 32];
    Argon2::default()
        .hash_password_into(password.as_bytes(), salt, &mut key)
        .map_err(|e| anyhow!("Key derivation failed: {e}"))?;
    Ok(key)
}

fn derive_key_hkdf(master_key: &str, salt: &[u8]) -> Result<[u8; 32]> {
    let hk = hkdf::Hkdf::<sha2::Sha256>::new(Some(salt), master_key.as_bytes());
    let mut key = [0u8; 32];
    hk.expand(HKDF_INFO, &mut key)
        .map_err(|e| anyhow!("HKDF key derivation failed: {e}"))?;
    Ok(key)
}

/// Derive the data key for an envelope version. Absent/unknown → Argon2id (how
/// legacy records were written); `Some(2)` → HKDF.
fn derive_key_for_version(master_key: &str, salt: &[u8], version: Option<u8>) -> Result<[u8; 32]> {
    match version {
        Some(KDF_VERSION_HKDF) => derive_key_hkdf(master_key, salt),
        _ => derive_key_argon2(master_key, salt),
    }
}

/// AES-256-GCM open of a parsed envelope with an already-derived key.
fn open(encrypted: &EncryptedData, secret: &str) -> Result<String> {
    let salt_bytes = general_purpose::STANDARD
        .decode(&encrypted.salt)
        .map_err(|e| anyhow!("Invalid salt encoding: {e}"))?;
    let key_bytes = derive_key_for_version(secret, &salt_bytes, encrypted.version)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);
    let cipher = Aes256Gcm::new(key);
    let nonce = general_purpose::STANDARD.decode(&encrypted.nonce)?;
    let ciphertext = general_purpose::STANDARD.decode(&encrypted.ciphertext)?;
    let plaintext = cipher
        .decrypt(Nonce::from_slice(&nonce), ciphertext.as_ref())
        .map_err(|e| anyhow!("Decryption failed: {e}"))?;
    Ok(String::from_utf8(plaintext)?)
}

/// Decrypt a master-key/keyring envelope (no DEK). Records carrying a `kid` use
/// that key from the ring; records without use the legacy `master_key`.
fn decrypt_with(
    encrypted_data: &str,
    keyring: Option<&Keyring>,
    fallback_master_key: &str,
) -> Result<String> {
    let encrypted = parse_envelope(encrypted_data)?;
    let secret: &str = match encrypted.kid.as_deref() {
        Some(kid) => {
            let kr = keyring.ok_or_else(|| {
                anyhow!(
                    "ciphertext is keyed (kid={kid}) but no keyring is configured ({KEYRING_ENV})"
                )
            })?;
            kr.secret_for(kid).ok_or_else(|| {
                anyhow!("unknown key id '{kid}' — a retired key is missing from {KEYRING_ENV}")
            })?
        }
        None => fallback_master_key,
    };
    open(&encrypted, secret)
}

/// Resolve the KEK material (keyring + legacy master key); errors if neither is
/// configured, so a DEK is never unwrapped under an empty/predictable key.
fn kek_material() -> Result<(Option<Keyring>, String)> {
    let keyring = load_keyring()?;
    let master = env::var("MASTER_ENCRYPTION_KEY").unwrap_or_default();
    if keyring.is_none() && master.trim().is_empty() {
        return Err(anyhow!(
            "No master key configured (set MASTER_ENCRYPTION_KEY or MASTER_ENCRYPTION_KEYS)"
        ));
    }
    Ok((keyring, master))
}

/// Unwrap a per-tenant DEK previously wrapped by the platform's `wrap_dek`.
fn unwrap_dek(wrapped: &str) -> Result<[u8; 32]> {
    let (keyring, master) = kek_material()?;
    let dek_b64 = decrypt_with(wrapped, keyring.as_ref(), &master)?;
    let bytes = general_purpose::STANDARD
        .decode(dek_b64.trim())
        .map_err(|e| anyhow!("wrapped DEK is not valid base64: {e}"))?;
    bytes
        .as_slice()
        .try_into()
        .map_err(|_| anyhow!("wrapped DEK is not 32 bytes"))
}

/// Decrypt a secret encrypted under a tenant DEK (`encrypt_with_dek`).
fn decrypt_with_dek(encrypted_data: &str, dek: &[u8; 32]) -> Result<String> {
    let encrypted = parse_envelope(encrypted_data)?;
    let dek_b64 = general_purpose::STANDARD.encode(dek);
    open(&encrypted, &dek_b64)
}

/// Whether a stored blob was encrypted under a per-tenant DEK (vs the legacy
/// master-key path) — lets us pick the right key without a side flag.
fn blob_is_dek_encrypted(encrypted_data: &str) -> bool {
    parse_envelope(encrypted_data)
        .ok()
        .and_then(|e| e.dek_version)
        .is_some()
}

/// The user's active wrapped DEK, unwrapped to raw bytes. Reads
/// `public.tenant_data_keys` (the arbitrage pool's `search_path` is the
/// `arbitrage` schema, so the platform table is qualified explicitly).
async fn dek_for_user(pool: &PgPool, user_id: Uuid) -> Result<[u8; 32]> {
    let row = sqlx::query(
        "SELECT dek_wrapped FROM public.tenant_data_keys \
         WHERE scope_type = 'user' AND scope_id = $1 AND is_active = TRUE",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| anyhow!("no active tenant DEK for user {user_id}"))?;
    let wrapped: String = row.try_get("dek_wrapped")?;
    unwrap_dek(&wrapped)
}

/// Decrypt one Vault credential field for a user. DEK-encrypted blobs use the
/// tenant DEK; legacy master-key/keyring blobs fall back to the keyring — the
/// same two-path logic as the platform's `tenant_decrypt`, so every credential
/// the bot can read, the arbitrage can read too.
pub async fn vault_decrypt_user(pool: &PgPool, user_id: Uuid, blob: &str) -> Result<String> {
    if blob_is_dek_encrypted(blob) {
        let dek = dek_for_user(pool, user_id).await?;
        decrypt_with_dek(blob, &dek)
    } else {
        let (keyring, master) = kek_material()?;
        decrypt_with(blob, keyring.as_ref(), &master)
    }
}
