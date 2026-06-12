use anyhow::{anyhow, Result};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::observability::AuditService;
use crate::security::crypto::{decrypt_api_key, encrypt_api_key};

#[derive(Debug, Clone)]
pub struct VaultCredentials {
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
}

#[derive(Debug, Clone, FromRow)]
struct VaultRow {
    pub exchange: String,
    pub label: String,
    pub api_key_encrypted: String,
    pub secret_key_encrypted: String,
    pub passphrase_encrypted: Option<String>,
    pub is_active: bool,
}

pub struct VaultService {
    pg_pool: PgPool,
    audit: AuditService,
}

impl VaultService {
    pub fn new() -> Self {
        let database_url = std::env::var("POSTGRES_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
        let pg_pool = crate::database::create_pool_disabled(&database_url)
            .expect("Failed to initialize Postgres pool for VaultService");
        let audit = AuditService::new();
        Self { pg_pool, audit }
    }

    pub async fn list_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
    ) -> Result<Vec<(Uuid, String, String, bool)>> {
        #[derive(FromRow)]
        struct ListRow {
            credential_id: Uuid,
            exchange: String,
            label: String,
            is_active: bool,
        }

        let rows: Vec<ListRow> = if let Some(org_id) = org_id {
            sqlx::query_as::<_, ListRow>(
                "SELECT credential_id, exchange, label, is_active FROM org_credential_vault WHERE org_id = $1 ORDER BY created_at DESC",
            )
            .bind(org_id)
            .fetch_all(&self.pg_pool)
            .await?
        } else {
            sqlx::query_as::<_, ListRow>(
                "SELECT credential_id, exchange, label, is_active FROM credential_vault WHERE user_id = $1 ORDER BY created_at DESC",
            )
            .bind(user_id)
            .fetch_all(&self.pg_pool)
            .await?
        };

        Ok(rows
            .into_iter()
            .map(|row| (row.credential_id, row.exchange, row.label, row.is_active))
            .collect())
    }

    pub async fn store_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        exchange: &str,
        label: &str,
        credentials: VaultCredentials,
        actor_id: Option<Uuid>,
    ) -> Result<Uuid> {
        let master_key = std::env::var("MASTER_ENCRYPTION_KEY")
            .map_err(|_| anyhow!("Missing MASTER_ENCRYPTION_KEY"))?;

        let credential_id = Uuid::new_v4();
        let api_key_encrypted = encrypt_api_key(&credentials.api_key, &master_key)?;
        let secret_key_encrypted = encrypt_api_key(&credentials.secret_key, &master_key)?;
        let passphrase_encrypted = credentials
            .passphrase
            .as_ref()
            .map(|p| encrypt_api_key(p, &master_key))
            .transpose()?;

        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                INSERT INTO org_credential_vault (
                    org_id, credential_id, exchange, label,
                    api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                    is_active, created_at, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, TRUE, NOW(), NOW())
                "#,
            )
            .bind(org_id)
            .bind(credential_id)
            .bind(exchange)
            .bind(label)
            .bind(api_key_encrypted)
            .bind(secret_key_encrypted)
            .bind(passphrase_encrypted)
            .execute(&self.pg_pool)
            .await?;

            self.audit
                .record_event(
                    user_id,
                    Some(org_id),
                    actor_id,
                    "credential.create",
                    "credential_vault",
                    serde_json::json!({
                        "credential_id": credential_id.to_string(),
                        "exchange": exchange,
                        "label": label,
                    }),
                )
                .await?;
        } else {
            sqlx::query(
                r#"
                INSERT INTO credential_vault (
                    user_id, credential_id, exchange, label,
                    api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                    is_active, created_at, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, TRUE, NOW(), NOW())
                "#,
            )
            .bind(user_id)
            .bind(credential_id)
            .bind(exchange)
            .bind(label)
            .bind(api_key_encrypted)
            .bind(secret_key_encrypted)
            .bind(passphrase_encrypted)
            .execute(&self.pg_pool)
            .await?;

            self.audit
                .record_event(
                    user_id,
                    None,
                    actor_id,
                    "credential.create",
                    "credential_vault",
                    serde_json::json!({
                        "credential_id": credential_id.to_string(),
                        "exchange": exchange,
                        "label": label,
                    }),
                )
                .await?;
        }

        Ok(credential_id)
    }

    pub async fn load_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        actor_id: Option<Uuid>,
    ) -> Result<VaultCredentials> {
        let rows: Vec<VaultRow> = if let Some(org_id) = org_id {
            sqlx::query_as::<_, VaultRow>(
                r#"
                SELECT exchange, label, api_key_encrypted, secret_key_encrypted, passphrase_encrypted, is_active
                FROM org_credential_vault
                WHERE org_id = $1 AND credential_id = $2
                "#,
            )
            .bind(org_id)
            .bind(credential_id)
            .fetch_all(&self.pg_pool)
            .await?
        } else {
            sqlx::query_as::<_, VaultRow>(
                r#"
                SELECT exchange, label, api_key_encrypted, secret_key_encrypted, passphrase_encrypted, is_active
                FROM credential_vault
                WHERE user_id = $1 AND credential_id = $2
                "#,
            )
            .bind(user_id)
            .bind(credential_id)
            .fetch_all(&self.pg_pool)
            .await?
        };

        let row = rows
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("Credential not found"))?;
        if !row.is_active {
            return Err(anyhow!("Credential is inactive"));
        }

        let master_key = std::env::var("MASTER_ENCRYPTION_KEY")
            .map_err(|_| anyhow!("Missing MASTER_ENCRYPTION_KEY"))?;

        let api_key = decrypt_api_key(&row.api_key_encrypted, &master_key)?;
        let secret_key = decrypt_api_key(&row.secret_key_encrypted, &master_key)?;
        let passphrase = match row.passphrase_encrypted {
            Some(enc) => Some(decrypt_api_key(&enc, &master_key)?),
            None => None,
        };

        self.record_access(user_id, org_id, credential_id, actor_id, "load")
            .await?;

        Ok(VaultCredentials {
            api_key,
            secret_key,
            passphrase,
        })
    }

    pub async fn rotate_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        credentials: VaultCredentials,
        actor_id: Option<Uuid>,
    ) -> Result<()> {
        let master_key = std::env::var("MASTER_ENCRYPTION_KEY")
            .map_err(|_| anyhow!("Missing MASTER_ENCRYPTION_KEY"))?;

        let api_key_encrypted = encrypt_api_key(&credentials.api_key, &master_key)?;
        let secret_key_encrypted = encrypt_api_key(&credentials.secret_key, &master_key)?;
        let passphrase_encrypted = credentials
            .passphrase
            .as_ref()
            .map(|p| encrypt_api_key(p, &master_key))
            .transpose()?;

        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                UPDATE org_credential_vault
                SET api_key_encrypted = $1, secret_key_encrypted = $2, passphrase_encrypted = $3,
                    updated_at = NOW(), rotated_at = NOW()
                WHERE org_id = $4 AND credential_id = $5
                "#,
            )
            .bind(api_key_encrypted)
            .bind(secret_key_encrypted)
            .bind(passphrase_encrypted)
            .bind(org_id)
            .bind(credential_id)
            .execute(&self.pg_pool)
            .await?;

            self.audit
                .record_event(
                    user_id,
                    Some(org_id),
                    actor_id,
                    "credential.rotate",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await?;
        } else {
            sqlx::query(
                r#"
                UPDATE credential_vault
                SET api_key_encrypted = $1, secret_key_encrypted = $2, passphrase_encrypted = $3,
                    updated_at = NOW(), rotated_at = NOW()
                WHERE user_id = $4 AND credential_id = $5
                "#,
            )
            .bind(api_key_encrypted)
            .bind(secret_key_encrypted)
            .bind(passphrase_encrypted)
            .bind(user_id)
            .bind(credential_id)
            .execute(&self.pg_pool)
            .await?;

            self.audit
                .record_event(
                    user_id,
                    None,
                    actor_id,
                    "credential.rotate",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await?;
        }

        Ok(())
    }

    pub async fn revoke_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        actor_id: Option<Uuid>,
    ) -> Result<()> {
        if let Some(org_id) = org_id {
            sqlx::query(
                "UPDATE org_credential_vault SET is_active = false, updated_at = NOW() WHERE org_id = $1 AND credential_id = $2",
            )
            .bind(org_id)
            .bind(credential_id)
            .execute(&self.pg_pool)
            .await?;

            self.audit
                .record_event(
                    user_id,
                    Some(org_id),
                    actor_id,
                    "credential.revoke",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await?;
        } else {
            sqlx::query(
                "UPDATE credential_vault SET is_active = false, updated_at = NOW() WHERE user_id = $1 AND credential_id = $2",
            )
            .bind(user_id)
            .bind(credential_id)
            .execute(&self.pg_pool)
            .await?;

            self.audit
                .record_event(
                    user_id,
                    None,
                    actor_id,
                    "credential.revoke",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await?;
        }

        Ok(())
    }

    async fn record_access(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        actor_id: Option<Uuid>,
        action: &str,
    ) -> Result<()> {
        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                INSERT INTO org_credential_access_log (
                    org_id, credential_id, access_id, actor_id, action, created_at
                ) VALUES ($1, $2, $3, $4, $5, NOW())
                "#,
            )
            .bind(org_id)
            .bind(credential_id)
            .bind(Uuid::new_v4())
            .bind(actor_id)
            .bind(action)
            .execute(&self.pg_pool)
            .await?;
        } else {
            sqlx::query(
                r#"
                INSERT INTO credential_access_log (
                    user_id, credential_id, access_id, actor_id, action, created_at
                ) VALUES ($1, $2, $3, $4, $5, NOW())
                "#,
            )
            .bind(user_id)
            .bind(credential_id)
            .bind(Uuid::new_v4())
            .bind(actor_id)
            .bind(action)
            .execute(&self.pg_pool)
            .await?;
        }

        Ok(())
    }
}
