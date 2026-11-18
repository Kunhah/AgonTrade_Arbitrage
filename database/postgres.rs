use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::Value;
use sqlx::Connection;
use sqlx::Row;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions, PgSslMode};
use tracing::{debug, info};
use uuid::Uuid;

/// Fixed advisory-lock key used to elect the single trading leader across
/// every bot replica. Same value for blue, green, or any future replica.
/// Hex-encoded ASCII "Arbtrage" — distinctive, never collides with random
/// app keys.
pub const BOT_LEADER_LOCK_KEY: i64 = 0x4172_6274_7261_6765_i64;

use super::models::{
    ConversionRecord, OpportunityRecord, StoredArbitrageProfile, StoredAutoSweepSettings,
    StoredExchangeAccount, TradeRecord,
};

/// A carry position row for the dashboard read (`GET /carry-positions`).
/// Timestamps are epoch-ms for JSON consistency with the rest of the API.
#[derive(Debug, Clone, Serialize)]
pub struct CarryPositionRow {
    pub carry_id: i64,
    pub profile_id: Option<String>,
    pub symbol: String,
    pub spot_exchange: String,
    pub perp_exchange: String,
    pub notional_usd: Decimal,
    pub quantity: Decimal,
    pub spot_entry_price: Decimal,
    pub perp_entry_price: Decimal,
    pub leverage: i32,
    pub entry_funding_apr_pct: Decimal,
    pub accrued_funding_usd: Decimal,
    pub status: String,
    pub close_reason: Option<String>,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub updated_at_ms: i64,
}

/// A row from `carry_positions` loaded on restart. Maps back into a live
/// [`crate::carry_position::CarryPosition`] so the manager resumes monitoring.
#[derive(Debug, Clone)]
pub struct StoredCarryPosition {
    pub carry_id: i64,
    pub symbol: String,
    pub spot_exchange: String,
    pub perp_exchange: String,
    pub notional_usd: Decimal,
    pub quantity: Decimal,
    pub spot_entry_price: Decimal,
    pub perp_entry_price: Decimal,
    pub leverage: i32,
    pub entry_funding_apr_pct: Decimal,
    pub accrued_funding_usd: Decimal,
    pub opened_at_ms: i64,
    pub last_accrual_ms: i64,
    /// 'open' or 'unwinding'.
    pub status: String,
    pub close_reason: Option<String>,
    pub spot_remaining: Decimal,
    pub perp_remaining: Decimal,
}

impl StoredCarryPosition {
    pub fn into_position(self) -> crate::carry_position::CarryPosition {
        use crate::carry_position::{CarryPosition, CarryPositionStatus};
        use crate::domain::{ExchangeId, Symbol};
        CarryPosition {
            id: self.carry_id as u64,
            db_id: Some(self.carry_id),
            symbol: Symbol::new(self.symbol),
            spot_venue: ExchangeId::new(self.spot_exchange),
            perp_venue: ExchangeId::new(self.perp_exchange),
            notional_usd: self.notional_usd,
            quantity: self.quantity,
            spot_entry_price: self.spot_entry_price,
            perp_entry_price: self.perp_entry_price,
            leverage: self.leverage.max(0) as u32,
            entry_funding_apr_pct: self.entry_funding_apr_pct,
            accrued_funding_usd: self.accrued_funding_usd,
            opened_at_ms: self.opened_at_ms,
            // Resume accrual from the persisted watermark so funding that
            // accrued during the downtime isn't silently lost. The discrete
            // settlement-counting accrual then credits only whole funding
            // intervals that actually settled in the gap (at the current rate).
            last_accrual_ms: self.last_accrual_ms,
            // An interrupted unwind resumes as Unwinding with its persisted
            // per-leg residuals, so the retry sends only what's still held
            // instead of re-closing the full size (which could flip a closed
            // perp short into a naked long).
            status: if self.status == "unwinding" {
                CarryPositionStatus::Unwinding
            } else {
                CarryPositionStatus::Open
            },
            close_reason: self.close_reason,
            closed_at_ms: None,
            spot_remaining: self.spot_remaining,
            perp_remaining: self.perp_remaining,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct TradeFilter {
    pub profile_id: Option<Uuid>,
    pub symbol: Option<String>,
    pub status: Option<String>,
    /// Cursor: return rows with `trade_id` strictly less than this. Use the
    /// last `trade_id` from the previous page.
    pub before_trade_id: Option<i64>,
    /// Hard-capped at 200 server-side.
    pub limit: i64,
}

#[derive(Debug, Clone, Default)]
pub struct ConversionFilter {
    pub account_id: Option<Uuid>,
    pub source: Option<String>,
    pub status: Option<String>,
    /// Cursor: rows with `conversion_id` strictly less than this.
    pub before_conversion_id: Option<i64>,
    /// Hard-capped at 200 server-side.
    pub limit: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConversionRow {
    pub conversion_id: i64,
    pub user_id: String,
    pub account_id: Uuid,
    pub exchange: String,
    pub from_asset: String,
    pub to_asset: String,
    pub requested_amount: Decimal,
    pub executed_amount: Option<Decimal>,
    pub executed_price: Option<Decimal>,
    pub source: String,
    pub status: String,
    pub failure_reason: Option<String>,
    pub metadata: Value,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TradeRow {
    pub trade_id: i64,
    pub user_id: String,
    pub profile_id: Uuid,
    pub opportunity_id: Option<i64>,
    pub symbol: String,
    pub buy_exchange: String,
    pub sell_exchange: String,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub buy_executed_price: Option<Decimal>,
    pub sell_executed_price: Option<Decimal>,
    pub quantity: Decimal,
    pub expected_edge_bps: Decimal,
    pub realized_edge_bps: Option<Decimal>,
    pub status: String,
    pub failure_reason: Option<String>,
    pub metadata: Value,
    pub detected_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
}

/// One month's realized-PnL aggregate of a user's successful instant trades.
/// Produced by [`PgClient::monthly_trade_metrics`] for the metrics endpoint.
#[derive(Debug, Clone)]
pub struct MonthlyTradeAgg {
    pub month_ms: i64,
    pub trades: i64,
    pub wins: i64,
    pub losses: i64,
    pub gross_profit: Decimal,
    pub gross_loss: Decimal,
    pub net: Decimal,
    pub volume: Decimal,
    pub best: Decimal,
    pub worst: Decimal,
    pub max_notional: Decimal,
}

/// Cost basis + recency of a user's still-held lots for one base asset.
/// Returned by [`PgClient::held_basis_summary`] and consumed by the
/// auto-sweep break-even guard and min-hold-age gate.
#[derive(Debug, Clone)]
pub struct HeldBasis {
    pub cost_basis: Decimal,
    pub newest_age_secs: i64,
}

/// A recorded Polymarket prediction-arb opportunity, as read back for the API
/// (`GET /api/v1/prediction/opportunities`). Timestamps are epoch-ms for JSON
/// consistency with the rest of the surface.
#[derive(Debug, Clone, Serialize)]
pub struct PredictionOpportunityRow {
    pub opportunity_id: i64,
    pub strategy: String,
    pub side: String,
    pub market_id: String,
    pub question: String,
    pub neg_risk: bool,
    pub legs: Value,
    pub cost_per_set: Decimal,
    pub gross_edge_bps: Decimal,
    pub net_edge_bps: Decimal,
    pub sets: Decimal,
    pub notional_usd: Decimal,
    pub est_profit_usd: Decimal,
    /// Bot that found it — `None` for the system-wide env scanner.
    pub bot_id: Option<Uuid>,
    pub detected_at_ms: i64,
    pub recorded_at_ms: i64,
}

#[derive(Clone)]
pub struct PgClient {
    pool: PgPool,
    database_url: String,
}

/// Holds the dedicated Postgres connection that owns the trading-leader
/// advisory lock. Dropping it closes the connection, which auto-releases
/// the lock so a standby replica can take over.
pub struct LeaderHandle {
    conn: PgConnection,
    key: i64,
}

impl LeaderHandle {
    /// Sends a no-op query to confirm the connection (and therefore the
    /// lock) is still alive. If the connection has died, this returns Err
    /// and the caller should treat itself as no longer the leader.
    pub async fn ping(&mut self) -> Result<()> {
        sqlx::query("SELECT 1")
            .execute(&mut self.conn)
            .await
            .context("leader connection ping failed")?;
        Ok(())
    }

    pub fn key(&self) -> i64 {
        self.key
    }
}

/// Dedicated Postgres schema the arbitrage service lives in. AgonTrade
/// shares a single Postgres instance/database (`agontrade`) across services;
/// keeping every arbitrage table in its own schema guarantees we never collide
/// with the backend's `public` tables (e.g. a generic `trades`). Override with
/// `ARB_PG_SCHEMA` if a deployment wants a different namespace.
fn arb_schema() -> String {
    std::env::var("ARB_PG_SCHEMA")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "arbitrage".to_string())
}

/// Validate the schema name is a bare identifier before interpolating it into
/// DDL / `SET search_path` (it can't be bound as a parameter). Anything other
/// than `[A-Za-z0-9_]` is rejected so the env var can't smuggle SQL.
fn sanitize_ident(name: &str) -> Result<String> {
    if !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.chars().next().unwrap().is_ascii_digit()
    {
        Ok(name.to_string())
    } else {
        Err(anyhow::anyhow!("invalid ARB_PG_SCHEMA identifier: {name}"))
    }
}

/// Apply `DATABASE_SSLMODE` (disable|allow|prefer|require|verify-ca|verify-full)
/// and `DATABASE_SSL_ROOT_CERT` to the connect options, mirroring the Bot and
/// Frontend Postgres pools so all three services encrypt transit identically.
/// When the env is unset, the sslmode parsed from the URL (if any) is kept.
/// Production should set `DATABASE_SSLMODE=verify-full` + the CA path.
fn apply_ssl_env(mut options: PgConnectOptions) -> PgConnectOptions {
    if let Ok(mode) = std::env::var("DATABASE_SSLMODE") {
        let ssl = match mode.trim().to_ascii_lowercase().as_str() {
            "disable" => Some(PgSslMode::Disable),
            "allow" => Some(PgSslMode::Allow),
            "prefer" => Some(PgSslMode::Prefer),
            "require" => Some(PgSslMode::Require),
            "verify-ca" | "verify_ca" => Some(PgSslMode::VerifyCa),
            "verify-full" | "verify_full" => Some(PgSslMode::VerifyFull),
            other => {
                if !other.is_empty() {
                    tracing::warn!(mode = %other, "DATABASE_SSLMODE unrecognized; keeping sslmode from URL");
                }
                None
            }
        };
        if let Some(ssl) = ssl {
            options = options.ssl_mode(ssl);
        }
    }
    if let Ok(cert) = std::env::var("DATABASE_SSL_ROOT_CERT") {
        if !cert.trim().is_empty() {
            options = options.ssl_root_cert(cert.trim());
        }
    }
    options
}

impl PgClient {
    pub async fn new(database_url: &str, max_connections: u32) -> Result<Self> {
        let schema = sanitize_ident(&arb_schema())?;
        let search_path = format!("SET search_path TO {schema}, public");
        let connect_options = apply_ssl_env(
            database_url
                .parse::<PgConnectOptions>()
                .with_context(|| format!("invalid Postgres URL: {database_url}"))?,
        );
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            // Keep a couple of connections warm so the trading/sweep hot paths
            // don't pay a TLS handshake + `SET search_path` round-trip on the
            // first query after an idle dip. Capped at max_connections so a
            // tiny pool (e.g. max=1 in tests) stays valid.
            .min_connections(max_connections.min(2))
            .after_connect({
                let search_path = search_path.clone();
                move |conn, _meta| {
                    let search_path = search_path.clone();
                    Box::pin(async move {
                        sqlx::query(&search_path).execute(conn).await?;
                        Ok(())
                    })
                }
            })
            .connect_with(connect_options)
            .await
            .with_context(|| format!("failed to connect to Postgres at {database_url}"))?;

        // Ensure the namespace exists before any pooled connection (which has
        // already run `SET search_path` above) tries to create tables in it.
        sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS {schema}"))
            .execute(&pool)
            .await
            .with_context(|| format!("failed to create schema {schema}"))?;

        let client = Self {
            pool,
            database_url: database_url.to_string(),
        };
        client.run_migrations().await?;
        client.ensure_recent_partitions().await?;
        info!(schema = %schema, "postgres ready");
        Ok(client)
    }

    pub async fn from_env() -> Result<Self> {
        let url = std::env::var("DATABASE_URL")
            .context("DATABASE_URL must be set for the bot to start")?;
        let max_connections: u32 = std::env::var("PG_MAX_CONNECTIONS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
        Self::new(&url, max_connections).await
    }

    /// Try to become the trading leader. Acquires a Postgres SESSION-scoped
    /// advisory lock on a dedicated connection (held in the returned
    /// LeaderHandle). The lock auto-releases if the connection drops or the
    /// process exits, so failover is automatic without operator action.
    ///
    /// Returns Ok(Some(handle)) if leadership was acquired, Ok(None) if
    /// another replica already holds it.
    pub async fn try_become_leader(&self, key: i64) -> Result<Option<LeaderHandle>> {
        let mut conn = PgConnection::connect(&self.database_url)
            .await
            .context("failed to open dedicated connection for leader lock")?;
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(key)
            .fetch_one(&mut conn)
            .await
            .context("failed to issue pg_try_advisory_lock")?;
        if acquired {
            Ok(Some(LeaderHandle { conn, key }))
        } else {
            // Drop conn here; we never held the lock so nothing to release.
            Ok(None)
        }
    }

    /// Resolve a user's authoritative subscription entitlement from the shared
    /// `public.users` row (tier, live-risk acknowledgement, Enterprise config).
    /// The JWT carries a `tier` claim but it is NOT trusted for enforcement —
    /// we always re-read the DB, mirroring the backend. Falls back to
    /// `fallback_tier` with live disabled if the row can't be read, so a schema
    /// mismatch fails safe (no live trading) rather than open.
    pub async fn lookup_entitlement(
        &self,
        user_id: &str,
        fallback_tier: crate::security::tiers::UserTier,
    ) -> crate::security::tiers::UserEntitlement {
        use crate::security::tiers::{UserEntitlement, UserTier};

        let Ok(uuid) = Uuid::parse_str(user_id) else {
            return UserEntitlement::new(fallback_tier, false, None);
        };

        let row = sqlx::query(
            "SELECT tier, risk_acknowledged, enterprise_config, tier_expires_at \
             FROM public.users WHERE id = $1 AND is_active = TRUE",
        )
        .bind(uuid)
        .fetch_optional(&self.pool)
        .await;

        match row {
            Ok(Some(row)) => {
                let mut tier = UserTier::from_i32(row.try_get::<i32, _>("tier").unwrap_or(0));
                // Honor tier expiry (mirrors the backend's downgrade worker):
                // an elapsed paid window reverts to Free until renewed.
                if let Ok(Some(exp)) = row.try_get::<Option<DateTime<Utc>>, _>("tier_expires_at") {
                    if exp <= Utc::now() {
                        tier = UserTier::Free;
                    }
                }
                let risk = row
                    .try_get::<Option<bool>, _>("risk_acknowledged")
                    .ok()
                    .flatten()
                    .unwrap_or(false);
                let enterprise = row
                    .try_get::<Option<Value>, _>("enterprise_config")
                    .ok()
                    .flatten();
                UserEntitlement::new(tier, risk, enterprise.as_ref())
            }
            Ok(None) => UserEntitlement::new(fallback_tier, false, None),
            Err(error) => {
                tracing::warn!(
                    ?error,
                    "entitlement lookup failed; falling back to JWT tier with live disabled"
                );
                UserEntitlement::new(fallback_tier, false, None)
            }
        }
    }

    async fn run_migrations(&self) -> Result<()> {
        let migrations: &[(&str, &str)] = &[
            ("0001_init.sql", include_str!("../migrations/0001_init.sql")),
            (
                "0002_conversions.sql",
                include_str!("../migrations/0002_conversions.sql"),
            ),
            (
                "0003_rename_broker_to_exchange.sql",
                include_str!("../migrations/0003_rename_broker_to_exchange.sql"),
            ),
            (
                "0004_sweep_breakeven.sql",
                include_str!("../migrations/0004_sweep_breakeven.sql"),
            ),
            (
                "0005_sweep_options.sql",
                include_str!("../migrations/0005_sweep_options.sql"),
            ),
            (
                "0006_onchain_text.sql",
                include_str!("../migrations/0006_onchain_text.sql"),
            ),
            (
                "0007_carry_positions.sql",
                include_str!("../migrations/0007_carry_positions.sql"),
            ),
            (
                "0008_query_optimization_indexes.sql",
                include_str!("../migrations/0008_query_optimization_indexes.sql"),
            ),
            (
                "0009_carry_last_accrual.sql",
                include_str!("../migrations/0009_carry_last_accrual.sql"),
            ),
            (
                "0010_prediction_opportunities.sql",
                include_str!("../migrations/0010_prediction_opportunities.sql"),
            ),
            (
                "0011_prediction_bots.sql",
                include_str!("../migrations/0011_prediction_bots.sql"),
            ),
            (
                "0012_polymarket_strategy_events.sql",
                include_str!("../migrations/0012_polymarket_strategy_events.sql"),
            ),
            (
                "0013_prediction_edge_quality.sql",
                include_str!("../migrations/0013_prediction_edge_quality.sql"),
            ),
            (
                "0014_polymarket_delegations.sql",
                include_str!("../migrations/0014_polymarket_delegations.sql"),
            ),
            (
                "0015_carry_unwind_residuals.sql",
                include_str!("../migrations/0015_carry_unwind_residuals.sql"),
            ),
            (
                "0016_p2p_paper.sql",
                include_str!("../migrations/0016_p2p_paper.sql"),
            ),
        ];
        for (name, sql) in migrations {
            let statements = split_sql_statements(sql);
            info!(
                migration = name,
                count = statements.len(),
                "applying bot schema migration"
            );
            for (idx, stmt) in statements.iter().enumerate() {
                sqlx::query(stmt)
                    .execute(&self.pool)
                    .await
                    .with_context(|| {
                        format!(
                            "migration {} statement #{} failed (first line: {})",
                            name,
                            idx + 1,
                            stmt.lines().next().unwrap_or("").trim()
                        )
                    })?;
            }
        }
        debug!("postgres migrations applied");
        Ok(())
    }

    /// Create partitions for the current and next month so writes never hit
    /// "no partition of relation" errors near month boundaries.
    pub async fn ensure_recent_partitions(&self) -> Result<()> {
        let now = Utc::now();
        let next_month = now + chrono::Duration::days(31);
        for table in [
            "opportunities",
            "trades",
            "conversions",
            "prediction_opportunities",
            "polymarket_strategy_events",
        ] {
            for anchor in [now, next_month] {
                sqlx::query("SELECT ensure_monthly_partition($1, $2)")
                    .bind(table)
                    .bind(anchor)
                    .execute(&self.pool)
                    .await
                    .with_context(|| format!("failed to ensure partition for {table}"))?;
            }
        }
        Ok(())
    }

    pub async fn upsert_exchange_account(&self, account: &StoredExchangeAccount) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO exchange_accounts (
                account_id, user_id, label, exchange_type,
                api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                is_testnet, onchain, metadata, created_at, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8,
                NULLIF($9, ''), $10::jsonb,
                to_timestamp($11::double precision / 1000.0),
                to_timestamp($12::double precision / 1000.0)
            )
            ON CONFLICT (account_id) DO UPDATE SET
                user_id = EXCLUDED.user_id,
                label = EXCLUDED.label,
                exchange_type = EXCLUDED.exchange_type,
                api_key_encrypted = EXCLUDED.api_key_encrypted,
                secret_key_encrypted = EXCLUDED.secret_key_encrypted,
                passphrase_encrypted = EXCLUDED.passphrase_encrypted,
                is_testnet = EXCLUDED.is_testnet,
                onchain = EXCLUDED.onchain,
                metadata = EXCLUDED.metadata,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(account.account_id)
        .bind(&account.user_id)
        .bind(&account.label)
        .bind(&account.exchange_type)
        .bind(&account.api_key_encrypted)
        .bind(&account.secret_key_encrypted)
        .bind(&account.passphrase_encrypted)
        .bind(account.is_testnet)
        .bind(account.onchain_json.clone().unwrap_or_default())
        .bind(&account.metadata_json)
        .bind(account.created_at_ms)
        .bind(account.updated_at_ms)
        .execute(&self.pool)
        .await
        .context("failed to upsert exchange_account")?;
        Ok(())
    }

    /// List the caller's exchange accounts. These are the user's AgonTrade
    /// **Vault** credentials (`public.credential_vault`) — the SAME accounts the
    /// trading bot uses — so a key added once in the platform works for both the
    /// bot and arbitrage. Each Vault secret is decrypted under the shared tenant
    /// KMS and re-wrapped under the arbitrage's local key (see
    /// [`Self::vault_row_to_account`]), keeping every downstream consumer's
    /// `StoredExchangeAccount` + `.decrypt()` contract unchanged. A credential
    /// that fails to decrypt is skipped (logged) rather than blanking the list.
    pub async fn list_exchange_accounts(
        &self,
        user_id: &str,
    ) -> Result<Vec<StoredExchangeAccount>> {
        let user_uuid = Uuid::parse_str(user_id).context("user id is not a valid UUID")?;
        let rows = sqlx::query(
            r#"
            SELECT credential_id, broker, label,
                   api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                   (EXTRACT(EPOCH FROM created_at) * 1000)::bigint AS created_at_ms,
                   (EXTRACT(EPOCH FROM updated_at) * 1000)::bigint AS updated_at_ms
            FROM public.credential_vault
            WHERE user_id = $1 AND is_active = TRUE
            ORDER BY created_at DESC
            "#,
        )
        .bind(user_uuid)
        .fetch_all(&self.pool)
        .await
        .context("failed to list AgonTrade Vault accounts")?;

        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            match self.vault_row_to_account(user_uuid, user_id, row).await {
                Ok(account) => out.push(account),
                Err(error) => {
                    debug!(%user_id, ?error, "skipping undecryptable Vault credential");
                }
            }
        }
        Ok(out)
    }

    /// Build a `StoredExchangeAccount` view over one `public.credential_vault`
    /// row. The Vault secret is decrypted under the shared tenant KMS
    /// ([`crate::security::vault_crypto`]) and immediately RE-encrypted under the
    /// arbitrage's local `MASTER_ENCRYPTION_KEY`, so the rest of the service goes
    /// on using the same `StoredExchangeAccount` + sync `.decrypt()` it always
    /// has. Nothing is persisted — the Vault remains the single source of truth,
    /// and a key rotation in the Vault takes effect on the next read.
    async fn vault_row_to_account(
        &self,
        user_uuid: Uuid,
        user_id: &str,
        row: &sqlx::postgres::PgRow,
    ) -> Result<StoredExchangeAccount> {
        use crate::security::vault_crypto::vault_decrypt_user;

        let credential_id: Uuid = row.try_get("credential_id")?;
        let broker: String = row.try_get("broker")?;
        let label: String = row.try_get("label")?;
        let api_enc: String = row.try_get("api_key_encrypted")?;
        let sec_enc: String = row.try_get("secret_key_encrypted")?;
        let pass_enc: Option<String> = row.try_get("passphrase_encrypted")?;
        let created_at_ms: i64 = row.try_get("created_at_ms")?;
        let updated_at_ms: i64 = row.try_get("updated_at_ms")?;

        let master = std::env::var("MASTER_ENCRYPTION_KEY")
            .context("MASTER_ENCRYPTION_KEY is required to use AgonTrade Vault accounts")?;
        let api_plain = vault_decrypt_user(&self.pool, user_uuid, &api_enc).await?;
        let sec_plain = vault_decrypt_user(&self.pool, user_uuid, &sec_enc).await?;
        let pass_plain = match &pass_enc {
            Some(p) => Some(vault_decrypt_user(&self.pool, user_uuid, p).await?),
            None => None,
        };

        Ok(StoredExchangeAccount {
            account_id: credential_id,
            user_id: user_id.to_string(),
            label,
            // The Vault stores the trading bot's snake_case slug; normalize it to
            // the canonical `ExchangeType` name so the arbitrage engine can parse
            // and use credentials connected through the standard Vault flow.
            exchange_type: crate::user_profiles::canonical_exchange_type(&broker),
            api_key_encrypted: crate::security::crypto::encrypt_api_key(&api_plain, &master)?,
            secret_key_encrypted: crate::security::crypto::encrypt_api_key(&sec_plain, &master)?,
            passphrase_encrypted: match pass_plain {
                Some(p) => Some(crate::security::crypto::encrypt_api_key(&p, &master)?),
                None => None,
            },
            is_testnet: false,
            onchain_json: None,
            metadata_json: "{}".to_string(),
            created_at_ms,
            updated_at_ms,
        })
    }

    /// Names of profiles that reference this account in their `exchanges`
    /// JSONB. Empty vec ⇒ safe to delete.
    pub async fn profiles_referencing_account(
        &self,
        user_id: &str,
        account_id: Uuid,
    ) -> Result<Vec<String>> {
        let rows = sqlx::query(
            r#"
            SELECT name
            FROM arbitrage_profiles
            WHERE user_id = $1
              AND exchanges @> jsonb_build_array(jsonb_build_object('account_id', $2::text))
            "#,
        )
        .bind(user_id)
        .bind(account_id.to_string())
        .fetch_all(&self.pool)
        .await
        .context("failed to scan profiles for account reference")?;

        rows.into_iter()
            .map(|row| row.try_get::<String, _>("name").context("missing name"))
            .collect()
    }

    pub async fn delete_exchange_account(&self, user_id: &str, account_id: Uuid) -> Result<bool> {
        let result = sqlx::query(
            r#"
            DELETE FROM exchange_accounts
            WHERE user_id = $1 AND account_id = $2
            "#,
        )
        .bind(user_id)
        .bind(account_id)
        .execute(&self.pool)
        .await
        .context("failed to delete exchange_account")?;
        Ok(result.rows_affected() > 0)
    }

    /// Replace stored credentials in-place, leaving label / exchange_type /
    /// is_testnet untouched. Bumps `updated_at`.
    pub async fn rotate_exchange_account_credentials(
        &self,
        user_id: &str,
        account_id: Uuid,
        api_key_encrypted: &str,
        secret_key_encrypted: &str,
        passphrase_encrypted: Option<&str>,
        updated_at_ms: i64,
    ) -> Result<bool> {
        let result = sqlx::query(
            r#"
            UPDATE exchange_accounts
               SET api_key_encrypted = $3,
                   secret_key_encrypted = $4,
                   passphrase_encrypted = $5,
                   updated_at = to_timestamp($6::double precision / 1000.0)
             WHERE user_id = $1 AND account_id = $2
            "#,
        )
        .bind(user_id)
        .bind(account_id)
        .bind(api_key_encrypted)
        .bind(secret_key_encrypted)
        .bind(passphrase_encrypted)
        .bind(updated_at_ms)
        .execute(&self.pool)
        .await
        .context("failed to rotate exchange_account credentials")?;
        Ok(result.rows_affected() > 0)
    }

    /// Fetch one of the caller's AgonTrade Vault accounts by id
    /// (the Vault `credential_id`). Same source + on-read decrypt/re-wrap as
    /// [`Self::list_exchange_accounts`].
    pub async fn get_exchange_account(
        &self,
        user_id: &str,
        account_id: Uuid,
    ) -> Result<Option<StoredExchangeAccount>> {
        let user_uuid = Uuid::parse_str(user_id).context("user id is not a valid UUID")?;
        let row = sqlx::query(
            r#"
            SELECT credential_id, broker, label,
                   api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                   (EXTRACT(EPOCH FROM created_at) * 1000)::bigint AS created_at_ms,
                   (EXTRACT(EPOCH FROM updated_at) * 1000)::bigint AS updated_at_ms
            FROM public.credential_vault
            WHERE user_id = $1 AND credential_id = $2 AND is_active = TRUE
            "#,
        )
        .bind(user_uuid)
        .bind(account_id)
        .fetch_optional(&self.pool)
        .await
        .context("failed to fetch AgonTrade Vault account")?;

        match row {
            Some(row) => Ok(Some(
                self.vault_row_to_account(user_uuid, user_id, &row).await?,
            )),
            None => Ok(None),
        }
    }

    pub async fn upsert_arbitrage_profile(&self, profile: &StoredArbitrageProfile) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO arbitrage_profiles (
                profile_id, user_id, name, description, is_active,
                symbols, exchanges, execution, scoring, metadata,
                created_at, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5,
                $6::jsonb, $7::jsonb, $8::jsonb, $9::jsonb, $10::jsonb,
                to_timestamp($11::double precision / 1000.0),
                to_timestamp($12::double precision / 1000.0)
            )
            ON CONFLICT (profile_id) DO UPDATE SET
                user_id = EXCLUDED.user_id,
                name = EXCLUDED.name,
                description = EXCLUDED.description,
                is_active = EXCLUDED.is_active,
                symbols = EXCLUDED.symbols,
                exchanges = EXCLUDED.exchanges,
                execution = EXCLUDED.execution,
                scoring = EXCLUDED.scoring,
                metadata = EXCLUDED.metadata,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(profile.profile_id)
        .bind(&profile.user_id)
        .bind(&profile.name)
        .bind(&profile.description)
        .bind(profile.is_active)
        .bind(&profile.symbols_json)
        .bind(&profile.exchanges_json)
        .bind(&profile.execution_json)
        .bind(&profile.scoring_json)
        .bind(&profile.metadata_json)
        .bind(profile.created_at_ms)
        .bind(profile.updated_at_ms)
        .execute(&self.pool)
        .await
        .context("failed to upsert arbitrage_profile")?;
        Ok(())
    }

    pub async fn list_arbitrage_profiles(
        &self,
        user_id: &str,
    ) -> Result<Vec<StoredArbitrageProfile>> {
        let rows = sqlx::query(
            r#"
            SELECT profile_id, user_id, name, description, is_active,
                   symbols, exchanges, execution, scoring, metadata,
                   created_at, updated_at
            FROM arbitrage_profiles
            WHERE user_id = $1
            ORDER BY updated_at DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await
        .context("failed to list arbitrage_profiles")?;
        rows.into_iter().map(row_to_arbitrage_profile).collect()
    }

    pub async fn get_arbitrage_profile(
        &self,
        user_id: &str,
        profile_id: Uuid,
    ) -> Result<Option<StoredArbitrageProfile>> {
        let row = sqlx::query(
            r#"
            SELECT profile_id, user_id, name, description, is_active,
                   symbols, exchanges, execution, scoring, metadata,
                   created_at, updated_at
            FROM arbitrage_profiles
            WHERE user_id = $1 AND profile_id = $2
            "#,
        )
        .bind(user_id)
        .bind(profile_id)
        .fetch_optional(&self.pool)
        .await
        .context("failed to fetch arbitrage_profile")?;
        row.map(row_to_arbitrage_profile).transpose()
    }

    /// Hard-delete a profile. Returns true if a row was removed. Caller is
    /// responsible for stopping any running bot for this profile first
    /// (`UserBotManager::stop_profile`) so the runtime task winds down before
    /// the row vanishes from under it.
    pub async fn delete_arbitrage_profile(&self, user_id: &str, profile_id: Uuid) -> Result<bool> {
        let result = sqlx::query(
            r#"
            DELETE FROM arbitrage_profiles
            WHERE user_id = $1 AND profile_id = $2
            "#,
        )
        .bind(user_id)
        .bind(profile_id)
        .execute(&self.pool)
        .await
        .context("failed to delete arbitrage_profile")?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn load_all_active_profiles(&self) -> Result<Vec<StoredArbitrageProfile>> {
        let rows = sqlx::query(
            r#"
            SELECT profile_id, user_id, name, description, is_active,
                   symbols, exchanges, execution, scoring, metadata,
                   created_at, updated_at
            FROM arbitrage_profiles
            WHERE is_active = TRUE
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .context("failed to load active profiles")?;
        rows.into_iter().map(row_to_arbitrage_profile).collect()
    }

    /// Append a detected opportunity. Returns its server-assigned id.
    pub async fn record_opportunity(&self, record: &OpportunityRecord) -> Result<i64> {
        let row = sqlx::query(
            r#"
            INSERT INTO opportunities (
                user_id, profile_id, symbol, buy_exchange, sell_exchange,
                buy_price, sell_price, quantity, gross_spread_bps, net_edge_bps,
                detected_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11
            )
            RETURNING opportunity_id
            "#,
        )
        .bind(&record.user_id)
        .bind(record.profile_id)
        .bind(&record.symbol)
        .bind(&record.buy_exchange)
        .bind(&record.sell_exchange)
        .bind(record.buy_price)
        .bind(record.sell_price)
        .bind(record.quantity)
        .bind(record.gross_spread_bps)
        .bind(record.net_edge_bps)
        .bind(record.detected_at)
        .fetch_one(&self.pool)
        .await
        .context("failed to insert opportunity")?;
        Ok(row.try_get::<i64, _>("opportunity_id")?)
    }

    /// Persist a Polymarket prediction-arb opportunity. `bot_id`/`user_id` scope
    /// it to the bot that found it (both `None` for the system-wide env scanner).
    /// Returns the assigned `opportunity_id`.
    pub async fn record_prediction_opportunity(
        &self,
        opp: &crate::prediction::PredictionOpportunity,
        bot_id: Option<Uuid>,
        user_id: Option<&str>,
        persistence: Option<&crate::prediction::OppPersistence>,
    ) -> Result<i64> {
        let side = match opp.side {
            crate::prediction::PredictionSide::Buy => "buy",
            crate::prediction::PredictionSide::Sell => "sell",
        };
        let legs = serde_json::to_value(&opp.legs).context("failed to serialize legs")?;
        // Persistence is only tracked on the market-wide scanner feed; per-bot
        // rows record a fresh single-scan episode.
        let first_seen_at = persistence.map(|p| {
            chrono::DateTime::<Utc>::from_timestamp_millis(p.first_seen_ms).unwrap_or_else(Utc::now)
        });
        let scans_seen = persistence.map(|p| p.scans_seen).unwrap_or(1);
        let row = sqlx::query(
            r#"
            INSERT INTO prediction_opportunities (
                strategy, side, market_id, question, neg_risk, legs,
                cost_per_set, gross_edge_bps, net_edge_bps, sets,
                notional_usd, est_profit_usd, bot_id, user_id,
                depth_sets, depth_avg_price, depth_net_edge_bps,
                first_seen_at, scans_seen
            ) VALUES (
                $1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11, $12, $13, $14,
                $15, $16, $17, $18, $19
            )
            RETURNING opportunity_id
            "#,
        )
        .bind(opp.strategy.as_str())
        .bind(side)
        .bind(&opp.market_id)
        .bind(&opp.question)
        .bind(opp.neg_risk)
        .bind(legs)
        .bind(opp.cost_per_set)
        .bind(opp.gross_edge_bps)
        .bind(opp.net_edge_bps)
        .bind(opp.sets)
        .bind(opp.notional_usd)
        .bind(opp.est_profit_usd)
        .bind(bot_id)
        .bind(user_id)
        .bind(opp.depth_sets)
        .bind(opp.depth_avg_price)
        .bind(opp.depth_net_edge_bps)
        .bind(first_seen_at)
        .bind(scans_seen)
        .fetch_one(&self.pool)
        .await
        .context("failed to insert prediction opportunity")?;
        Ok(row.try_get::<i64, _>("opportunity_id")?)
    }

    /// Aggregate the recorded market-wide arb observations into a plain
    /// verdict on whether a fillable, fee-clearing edge actually exists.
    ///
    /// Rows are grouped into *episodes* — a continuous run of scans on the same
    /// (market, strategy) — so persistence is measured per real opportunity,
    /// not per recorded snapshot. Only the scanner feed (`bot_id IS NULL`) is
    /// counted; per-bot rows are user-config noise for this question.
    ///
    /// `hours` bounds the window; `min_depth_edge_bps` is the net depth edge an
    /// episode must reach to count as "genuinely profitable".
    pub async fn prediction_edge_summary(
        &self,
        hours: i64,
        min_depth_edge_bps: rust_decimal::Decimal,
    ) -> Result<serde_json::Value> {
        let hours = hours.clamp(1, 24 * 90);
        let row = sqlx::query(
            r#"
            WITH episodes AS (
                SELECT
                    market_id,
                    strategy,
                    first_seen_at,
                    max(scans_seen)          AS persistence,
                    max(net_edge_bps)        AS best_touch_edge_bps,
                    max(depth_net_edge_bps)  AS best_depth_edge_bps,
                    max(depth_sets)          AS best_depth_sets,
                    max(est_profit_usd)      AS best_est_profit_usd
                FROM prediction_opportunities
                WHERE bot_id IS NULL
                  AND recorded_at > now() - make_interval(hours => $1)
                GROUP BY market_id, strategy, first_seen_at
            )
            SELECT
                count(*)                                                          AS episodes,
                count(DISTINCT market_id)                                         AS markets,
                coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY persistence), 0)          AS median_persistence,
                coalesce(max(persistence), 0)                                     AS max_persistence,
                coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY best_touch_edge_bps), 0)  AS median_touch_edge_bps,
                coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY best_depth_edge_bps), 0)  AS median_depth_edge_bps,
                coalesce(percentile_cont(0.9) WITHIN GROUP (ORDER BY best_depth_edge_bps), 0)  AS p90_depth_edge_bps,
                coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY best_depth_sets), 0)      AS median_depth_sets,
                count(*) FILTER (WHERE best_depth_edge_bps >= $2)                 AS depth_profitable_episodes,
                count(*) FILTER (WHERE best_depth_edge_bps >= $2 AND persistence >= 2)         AS fillable_episodes,
                coalesce(sum(best_est_profit_usd) FILTER (WHERE best_depth_edge_bps >= $2), 0) AS theoretical_profit_usd
            FROM episodes
            "#,
        )
        .bind(hours)
        .bind(min_depth_edge_bps)
        .fetch_one(&self.pool)
        .await
        .context("failed to summarize prediction edge")?;

        let episodes: i64 = row.try_get("episodes").unwrap_or(0);
        let depth_profitable: i64 = row.try_get("depth_profitable_episodes").unwrap_or(0);
        let fillable: i64 = row.try_get("fillable_episodes").unwrap_or(0);
        let dec = |name: &str| -> rust_decimal::Decimal {
            row.try_get::<rust_decimal::Decimal, _>(name)
                .unwrap_or_default()
        };

        // A blunt, honest verdict. "fillable" = clears the depth edge AND stood
        // for at least two scans (long enough to actually work both legs).
        let verdict = if episodes == 0 {
            "no_data"
        } else if fillable == 0 {
            "no_fillable_edge"
        } else if fillable * 5 >= episodes {
            "edge_present"
        } else {
            "marginal"
        };

        Ok(serde_json::json!({
            "window_hours": hours,
            "min_depth_edge_bps": min_depth_edge_bps,
            "verdict": verdict,
            "episodes": episodes,
            "markets": row.try_get::<i64, _>("markets").unwrap_or(0),
            "depth_profitable_episodes": depth_profitable,
            "fillable_episodes": fillable,
            "median_persistence_scans": dec("median_persistence"),
            "max_persistence_scans": row.try_get::<i32, _>("max_persistence").unwrap_or(0),
            "median_touch_edge_bps": dec("median_touch_edge_bps"),
            "median_depth_edge_bps": dec("median_depth_edge_bps"),
            "p90_depth_edge_bps": dec("p90_depth_edge_bps"),
            "median_depth_sets": dec("median_depth_sets"),
            "theoretical_profit_usd": dec("theoretical_profit_usd"),
        }))
    }

    // --- Polymarket strategy events (dip-arb / copy-trading / trend) -------

    /// Append one strategy event to the shared journal.
    ///
    /// `paper` is not optional by accident: a paper row and a live row are
    /// indistinguishable once written unless the flag is recorded, and every
    /// PnL rollup filters on it.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_polymarket_event(
        &self,
        strategy: &str,
        event_type: &str,
        market_id: &str,
        market_slug: Option<&str>,
        side: Option<&str>,
        price: Option<rust_decimal::Decimal>,
        size: Option<rust_decimal::Decimal>,
        notional_usd: Option<rust_decimal::Decimal>,
        paper: bool,
        detail: &serde_json::Value,
    ) -> Result<i64> {
        let row = sqlx::query(
            r#"
            INSERT INTO polymarket_strategy_events (
                strategy, event_type, market_id, market_slug, side,
                price, size, notional_usd, paper, detail
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb)
            RETURNING event_id
            "#,
        )
        .bind(strategy)
        .bind(event_type)
        .bind(market_id)
        .bind(market_slug)
        .bind(side)
        .bind(price)
        .bind(size)
        .bind(notional_usd)
        .bind(paper)
        .bind(detail)
        .fetch_one(&self.pool)
        .await
        .context("failed to insert polymarket strategy event")?;
        Ok(row.try_get::<i64, _>("event_id")?)
    }

    /// Convenience wrapper for [`crate::dip_arb`]'s leg signals.
    pub async fn record_dip_arb_event(
        &self,
        event_type: &str,
        market: &crate::exchanges::polymarket_data::UpDownMarket,
        detail: &serde_json::Value,
        paper: bool,
    ) -> Result<i64> {
        self.record_polymarket_event(
            "dip_arb",
            event_type,
            &market.condition_id,
            Some(&market.slug),
            detail.get("side").and_then(|v| v.as_str()),
            detail
                .get("target_price")
                .and_then(|v| v.as_str().and_then(|s| s.parse().ok())),
            detail
                .get("shares")
                .and_then(|v| v.as_str().and_then(|s| s.parse().ok())),
            None,
            paper,
            detail,
        )
        .await
    }

    /// Most recent strategy events, newest first. `strategy` filters to one
    /// strategy when supplied.
    pub async fn list_polymarket_events(
        &self,
        strategy: Option<&str>,
        limit: i64,
    ) -> Result<Vec<serde_json::Value>> {
        let rows = sqlx::query(
            r#"
            SELECT event_id, strategy, event_type, market_id, market_slug, side,
                   price, size, notional_usd, paper, detail, recorded_at
            FROM polymarket_strategy_events
            WHERE ($1::text IS NULL OR strategy = $1)
            ORDER BY recorded_at DESC
            LIMIT $2
            "#,
        )
        .bind(strategy)
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pool)
        .await
        .context("failed to list polymarket strategy events")?;

        Ok(rows
            .into_iter()
            .map(|row| {
                serde_json::json!({
                    "event_id": row.try_get::<i64, _>("event_id").unwrap_or_default(),
                    "strategy": row.try_get::<String, _>("strategy").unwrap_or_default(),
                    "event_type": row.try_get::<String, _>("event_type").unwrap_or_default(),
                    "market_id": row.try_get::<String, _>("market_id").unwrap_or_default(),
                    "market_slug": row.try_get::<Option<String>, _>("market_slug").unwrap_or_default(),
                    "side": row.try_get::<Option<String>, _>("side").unwrap_or_default(),
                    "price": row.try_get::<Option<rust_decimal::Decimal>, _>("price").unwrap_or_default(),
                    "size": row.try_get::<Option<rust_decimal::Decimal>, _>("size").unwrap_or_default(),
                    "notional_usd": row.try_get::<Option<rust_decimal::Decimal>, _>("notional_usd").unwrap_or_default(),
                    "paper": row.try_get::<bool, _>("paper").unwrap_or(true),
                    "detail": row.try_get::<serde_json::Value, _>("detail").unwrap_or(serde_json::Value::Null),
                    "recorded_at": row.try_get::<chrono::DateTime<Utc>, _>("recorded_at").ok(),
                })
            })
            .collect())
    }

    // --- Polymarket per-user delegations (non-custodial D3) ----------------

    /// A recorded non-custodial delegation: the user authorised the platform's
    /// session signer to trade against their deposit wallet.
    pub async fn upsert_polymarket_delegation(
        &self,
        user_id: &str,
        deposit_wallet: &str,
        session_signer: &str,
        signature_type: i16,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO polymarket_delegations
                (user_id, deposit_wallet, session_signer, signature_type, revoked, updated_at)
            VALUES ($1, $2, $3, $4, FALSE, now())
            ON CONFLICT (user_id) DO UPDATE SET
                deposit_wallet = EXCLUDED.deposit_wallet,
                session_signer = EXCLUDED.session_signer,
                signature_type = EXCLUDED.signature_type,
                revoked = FALSE,
                updated_at = now()
            "#,
        )
        .bind(user_id)
        .bind(deposit_wallet)
        .bind(session_signer)
        .bind(signature_type)
        .execute(&self.pool)
        .await
        .context("failed to upsert polymarket delegation")?;
        Ok(())
    }

    /// Soft-revoke a user's delegation (they should also revoke on-chain).
    /// Returns whether a row was affected.
    pub async fn revoke_polymarket_delegation(&self, user_id: &str) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE polymarket_delegations SET revoked = TRUE, updated_at = now() \
             WHERE user_id = $1 AND revoked = FALSE",
        )
        .bind(user_id)
        .execute(&self.pool)
        .await
        .context("failed to revoke polymarket delegation")?;
        Ok(res.rows_affected() > 0)
    }

    /// The active (non-revoked) deposit wallet + signature type for a user, if
    /// they have completed the delegation flow.
    pub async fn active_polymarket_delegation(
        &self,
        user_id: &str,
    ) -> Result<Option<(String, i16)>> {
        let row = sqlx::query(
            "SELECT deposit_wallet, signature_type FROM polymarket_delegations \
             WHERE user_id = $1 AND revoked = FALSE",
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await
        .context("failed to load polymarket delegation")?;
        Ok(row.map(|r| {
            (
                r.try_get::<String, _>("deposit_wallet").unwrap_or_default(),
                r.try_get::<i16, _>("signature_type").unwrap_or(3),
            )
        }))
    }

    // --- P2P paper bots (per-user simulated P2P arbitrage) -----------------

    pub async fn upsert_p2p_paper_bot(&self, bot: &crate::p2p_paper::P2pPaperBot) -> Result<()> {
        let config =
            serde_json::to_value(&bot.config).context("failed to serialize p2p bot config")?;
        sqlx::query(
            r#"
            INSERT INTO p2p_paper_bots (bot_id, user_id, name, is_active, config, updated_at)
            VALUES ($1, $2, $3, $4, $5::jsonb, now())
            ON CONFLICT (bot_id) DO UPDATE SET
                name = EXCLUDED.name,
                is_active = EXCLUDED.is_active,
                config = EXCLUDED.config,
                updated_at = now()
            "#,
        )
        .bind(bot.bot_id)
        .bind(&bot.user_id)
        .bind(&bot.name)
        .bind(bot.is_active)
        .bind(config)
        .execute(&self.pool)
        .await
        .context("failed to upsert p2p paper bot")?;
        Ok(())
    }

    pub async fn list_p2p_paper_bots(
        &self,
        user_id: &str,
    ) -> Result<Vec<crate::p2p_paper::P2pPaperBot>> {
        let rows = sqlx::query(
            "SELECT bot_id, user_id, name, is_active, config, created_at, updated_at \
             FROM p2p_paper_bots WHERE user_id = $1 ORDER BY created_at DESC",
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await
        .context("failed to list p2p paper bots")?;
        rows.into_iter().map(row_to_p2p_paper_bot).collect()
    }

    /// Every active P2P paper bot across all users - the runner's work list.
    pub async fn active_p2p_paper_bots(&self) -> Result<Vec<crate::p2p_paper::P2pPaperBot>> {
        let rows = sqlx::query(
            "SELECT bot_id, user_id, name, is_active, config, created_at, updated_at \
             FROM p2p_paper_bots WHERE is_active = TRUE",
        )
        .fetch_all(&self.pool)
        .await
        .context("failed to load active p2p paper bots")?;
        rows.into_iter().map(row_to_p2p_paper_bot).collect()
    }

    /// One bot scoped to its owner (authorization guard).
    pub async fn get_p2p_paper_bot(
        &self,
        bot_id: Uuid,
        user_id: &str,
    ) -> Result<Option<crate::p2p_paper::P2pPaperBot>> {
        let row = sqlx::query(
            "SELECT bot_id, user_id, name, is_active, config, created_at, updated_at \
             FROM p2p_paper_bots WHERE bot_id = $1 AND user_id = $2",
        )
        .bind(bot_id)
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await
        .context("failed to fetch p2p paper bot")?;
        row.map(row_to_p2p_paper_bot).transpose()
    }

    pub async fn set_p2p_paper_bot_active(
        &self,
        bot_id: Uuid,
        user_id: &str,
        is_active: bool,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE p2p_paper_bots SET is_active = $3, updated_at = now() \
             WHERE bot_id = $1 AND user_id = $2",
        )
        .bind(bot_id)
        .bind(user_id)
        .bind(is_active)
        .execute(&self.pool)
        .await
        .context("failed to set p2p paper bot active")?;
        Ok(res.rows_affected() > 0)
    }

    /// Delete a bot and, by cascade, its trades (owner-scoped).
    pub async fn delete_p2p_paper_bot(&self, bot_id: Uuid, user_id: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM p2p_paper_bots WHERE bot_id = $1 AND user_id = $2")
            .bind(bot_id)
            .bind(user_id)
            .execute(&self.pool)
            .await
            .context("failed to delete p2p paper bot")?;
        Ok(res.rows_affected() > 0)
    }

    /// Clear a bot's trade history so a changed config starts from zero.
    pub async fn reset_p2p_paper_trades(&self, bot_id: Uuid, user_id: &str) -> Result<u64> {
        let res = sqlx::query("DELETE FROM p2p_paper_trades WHERE bot_id = $1 AND user_id = $2")
            .bind(bot_id)
            .bind(user_id)
            .execute(&self.pool)
            .await
            .context("failed to reset p2p paper trades")?;
        Ok(res.rows_affected())
    }

    pub async fn upsert_p2p_paper_trade(
        &self,
        bot_id: Uuid,
        user_id: &str,
        trade: &crate::p2p_paper::PaperTrade,
    ) -> Result<()> {
        let body = serde_json::to_value(trade).context("failed to serialize p2p paper trade")?;
        sqlx::query(
            r#"
            INSERT INTO p2p_paper_trades
                (trade_id, bot_id, user_id, is_open, pnl_fiat, opened_at, closed_at, trade, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, now())
            ON CONFLICT (trade_id) DO UPDATE SET
                is_open = EXCLUDED.is_open,
                pnl_fiat = EXCLUDED.pnl_fiat,
                closed_at = EXCLUDED.closed_at,
                trade = EXCLUDED.trade,
                updated_at = now()
            "#,
        )
        .bind(trade.trade_id)
        .bind(bot_id)
        .bind(user_id)
        .bind(trade.is_open())
        .bind(trade.pnl_fiat)
        .bind(trade.opened_at)
        .bind(trade.closed_at)
        .bind(body)
        .execute(&self.pool)
        .await
        .context("failed to upsert p2p paper trade")?;
        Ok(())
    }

    /// A bot's trades still in flight, oldest first - the engine's state.
    pub async fn open_p2p_paper_trades(
        &self,
        bot_id: Uuid,
    ) -> Result<Vec<crate::p2p_paper::PaperTrade>> {
        let rows = sqlx::query(
            "SELECT trade FROM p2p_paper_trades WHERE bot_id = $1 AND is_open = TRUE ORDER BY opened_at",
        )
        .bind(bot_id)
        .fetch_all(&self.pool)
        .await
        .context("failed to load open p2p paper trades")?;
        rows.into_iter()
            .map(|r| {
                let body: Value = r.try_get("trade")?;
                serde_json::from_value(body).context("failed to deserialize p2p paper trade")
            })
            .collect()
    }

    /// A bot's trades, newest first (owner-scoped). `limit` is clamped to
    /// [1, 2000].
    pub async fn list_p2p_paper_trades(
        &self,
        bot_id: Uuid,
        user_id: &str,
        limit: i64,
    ) -> Result<Vec<crate::p2p_paper::PaperTrade>> {
        let rows = sqlx::query(
            "SELECT trade FROM p2p_paper_trades WHERE bot_id = $1 AND user_id = $2 \
             ORDER BY opened_at DESC LIMIT $3",
        )
        .bind(bot_id)
        .bind(user_id)
        .bind(limit.clamp(1, 2000))
        .fetch_all(&self.pool)
        .await
        .context("failed to list p2p paper trades")?;
        rows.into_iter()
            .map(|r| {
                let body: Value = r.try_get("trade")?;
                serde_json::from_value(body).context("failed to deserialize p2p paper trade")
            })
            .collect()
    }

    // --- Prediction bots (per-user Polymarket prediction-arb bots) ---------

    /// Create or update a prediction bot (upsert by `bot_id`).
    pub async fn upsert_prediction_bot(
        &self,
        bot: &crate::prediction::PredictionBot,
    ) -> Result<()> {
        let config = serde_json::to_value(&bot.config).context("failed to serialize bot config")?;
        sqlx::query(
            r#"
            INSERT INTO prediction_bots (bot_id, user_id, name, is_active, paper, config, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6::jsonb, now())
            ON CONFLICT (bot_id) DO UPDATE SET
                name = EXCLUDED.name,
                is_active = EXCLUDED.is_active,
                paper = EXCLUDED.paper,
                config = EXCLUDED.config,
                updated_at = now()
            "#,
        )
        .bind(bot.bot_id)
        .bind(&bot.user_id)
        .bind(&bot.name)
        .bind(bot.is_active)
        .bind(bot.paper)
        .bind(config)
        .execute(&self.pool)
        .await
        .context("failed to upsert prediction bot")?;
        Ok(())
    }

    /// List a user's prediction bots, newest first.
    pub async fn list_prediction_bots(
        &self,
        user_id: &str,
    ) -> Result<Vec<crate::prediction::PredictionBot>> {
        let rows = sqlx::query(
            r#"
            SELECT bot_id, user_id, name, is_active, paper, config, created_at, updated_at
            FROM prediction_bots WHERE user_id = $1 ORDER BY created_at DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await
        .context("failed to list prediction bots")?;
        rows.into_iter().map(row_to_prediction_bot).collect()
    }

    /// Roll up a user's paper-bot detections into the same decision metrics
    /// used elsewhere in the arbitrage console. The profit is explicitly
    /// theoretical: a paper prediction bot records opportunities, not fills.
    pub async fn prediction_bot_performance(
        &self,
        bot_id: Uuid,
        user_id: &str,
    ) -> Result<serde_json::Value> {
        let row = sqlx::query(
            r#"
            SELECT
                count(*) AS opportunities,
                count(DISTINCT market_id) AS markets,
                coalesce(sum(est_profit_usd), 0) AS theoretical_profit_usd,
                coalesce(avg(net_edge_bps), 0) AS avg_net_edge_bps,
                coalesce(max(net_edge_bps), 0) AS best_net_edge_bps,
                coalesce(sum(notional_usd), 0) AS total_notional_usd
            FROM prediction_opportunities
            WHERE bot_id = $1 AND user_id = $2
            "#,
        )
        .bind(bot_id)
        .bind(user_id)
        .fetch_one(&self.pool)
        .await
        .context("failed to summarize prediction bot performance")?;
        let dec = |name: &str| -> rust_decimal::Decimal {
            row.try_get::<rust_decimal::Decimal, _>(name)
                .unwrap_or_default()
        };
        Ok(serde_json::json!({
            "opportunities": row.try_get::<i64, _>("opportunities").unwrap_or(0),
            "markets": row.try_get::<i64, _>("markets").unwrap_or(0),
            "theoretical_profit_usd": dec("theoretical_profit_usd"),
            "avg_net_edge_bps": dec("avg_net_edge_bps"),
            "best_net_edge_bps": dec("best_net_edge_bps"),
            "total_notional_usd": dec("total_notional_usd"),
        }))
    }

    /// Every active prediction bot across all users — the runner's work list.
    pub async fn active_prediction_bots(&self) -> Result<Vec<crate::prediction::PredictionBot>> {
        let rows = sqlx::query(
            r#"
            SELECT bot_id, user_id, name, is_active, paper, config, created_at, updated_at
            FROM prediction_bots WHERE is_active = TRUE
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .context("failed to load active prediction bots")?;
        rows.into_iter().map(row_to_prediction_bot).collect()
    }

    /// Fetch one bot scoped to its owner (authorization guard).
    pub async fn get_prediction_bot(
        &self,
        bot_id: Uuid,
        user_id: &str,
    ) -> Result<Option<crate::prediction::PredictionBot>> {
        let row = sqlx::query(
            r#"
            SELECT bot_id, user_id, name, is_active, paper, config, created_at, updated_at
            FROM prediction_bots WHERE bot_id = $1 AND user_id = $2
            "#,
        )
        .bind(bot_id)
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await
        .context("failed to fetch prediction bot")?;
        row.map(row_to_prediction_bot).transpose()
    }

    /// Flip a bot's active flag (owner-scoped). Returns false if not found.
    pub async fn set_prediction_bot_active(
        &self,
        bot_id: Uuid,
        user_id: &str,
        is_active: bool,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE prediction_bots SET is_active = $3, updated_at = now() \
             WHERE bot_id = $1 AND user_id = $2",
        )
        .bind(bot_id)
        .bind(user_id)
        .bind(is_active)
        .execute(&self.pool)
        .await
        .context("failed to set prediction bot active")?;
        Ok(res.rows_affected() > 0)
    }

    /// Delete a bot (owner-scoped). Returns false if not found.
    pub async fn delete_prediction_bot(&self, bot_id: Uuid, user_id: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM prediction_bots WHERE bot_id = $1 AND user_id = $2")
            .bind(bot_id)
            .bind(user_id)
            .execute(&self.pool)
            .await
            .context("failed to delete prediction bot")?;
        Ok(res.rows_affected() > 0)
    }

    /// The most recent prediction-arb opportunities, newest first, filtered to
    /// those clearing `min_net_edge_bps`. `limit` is clamped to [1, 200].
    ///
    /// `bot_id` scopes the feed to one bot's own detections; `None` returns the
    /// whole feed (system scanner rows included). `user_id` is an authorization
    /// guard for the scoped form — a bot filter only ever matches rows stamped
    /// with that same owner, so one user can't read another's bot feed.
    pub async fn list_prediction_opportunities(
        &self,
        limit: i64,
        min_net_edge_bps: Decimal,
        bot_id: Option<Uuid>,
        user_id: Option<&str>,
    ) -> Result<Vec<PredictionOpportunityRow>> {
        let limit = limit.clamp(1, 200);
        let rows = sqlx::query(
            r#"
            SELECT opportunity_id, strategy, side, market_id, question, neg_risk,
                   legs, cost_per_set, gross_edge_bps, net_edge_bps, sets,
                   notional_usd, est_profit_usd, bot_id, detected_at, recorded_at
            FROM prediction_opportunities
            WHERE net_edge_bps >= $1
              AND ($3::uuid IS NULL OR (bot_id = $3 AND user_id = $4))
            ORDER BY recorded_at DESC
            LIMIT $2
            "#,
        )
        .bind(min_net_edge_bps)
        .bind(limit)
        .bind(bot_id)
        .bind(user_id)
        .fetch_all(&self.pool)
        .await
        .context("failed to list prediction opportunities")?;

        rows.into_iter()
            .map(|row| {
                Ok(PredictionOpportunityRow {
                    opportunity_id: row.try_get("opportunity_id")?,
                    strategy: row.try_get("strategy")?,
                    side: row.try_get("side")?,
                    market_id: row.try_get("market_id")?,
                    question: row.try_get("question")?,
                    neg_risk: row.try_get("neg_risk")?,
                    legs: row.try_get("legs")?,
                    cost_per_set: row.try_get("cost_per_set")?,
                    gross_edge_bps: row.try_get("gross_edge_bps")?,
                    net_edge_bps: row.try_get("net_edge_bps")?,
                    sets: row.try_get("sets")?,
                    notional_usd: row.try_get("notional_usd")?,
                    est_profit_usd: row.try_get("est_profit_usd")?,
                    bot_id: row.try_get("bot_id")?,
                    detected_at_ms: row
                        .try_get::<DateTime<Utc>, _>("detected_at")?
                        .timestamp_millis(),
                    recorded_at_ms: row
                        .try_get::<DateTime<Utc>, _>("recorded_at")?
                        .timestamp_millis(),
                })
            })
            .collect()
    }

    /// Persist a newly-opened carry position; returns its `carry_id`.
    pub async fn insert_carry_position(
        &self,
        user_id: &str,
        profile_id: &str,
        pos: &crate::carry_position::CarryPosition,
    ) -> Result<i64> {
        let opened_at =
            DateTime::<Utc>::from_timestamp_millis(pos.opened_at_ms).unwrap_or_else(Utc::now);
        let last_accrual_at =
            DateTime::<Utc>::from_timestamp_millis(pos.last_accrual_ms).unwrap_or(opened_at);
        let row = sqlx::query(
            r#"
            INSERT INTO carry_positions (
                user_id, profile_id, symbol, spot_exchange, perp_exchange,
                notional_usd, quantity, spot_entry_price, perp_entry_price,
                leverage, entry_funding_apr_pct, accrued_funding_usd,
                status, opened_at, last_accrual_at, close_reason,
                spot_remaining, perp_remaining
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                $16, $17, $18
            )
            RETURNING carry_id
            "#,
        )
        .bind(user_id)
        .bind(profile_id)
        .bind(&pos.symbol.0)
        .bind(&pos.spot_venue.0)
        .bind(&pos.perp_venue.0)
        .bind(pos.notional_usd)
        .bind(pos.quantity)
        .bind(pos.spot_entry_price)
        .bind(pos.perp_entry_price)
        .bind(pos.leverage as i32)
        .bind(pos.entry_funding_apr_pct)
        .bind(pos.accrued_funding_usd)
        .bind(pos.status.as_db_str())
        .bind(opened_at)
        .bind(last_accrual_at)
        .bind(pos.close_reason.as_deref())
        .bind(pos.spot_remaining)
        .bind(pos.perp_remaining)
        .fetch_one(&self.pool)
        .await
        .context("failed to insert carry position")?;
        Ok(row.try_get::<i64, _>("carry_id")?)
    }

    /// Update a carry position's accrued funding, status, close reason and
    /// per-leg residuals from its in-memory state. When the status is
    /// `"closed"`, stamps `closed_at`.
    pub async fn update_carry_position(
        &self,
        user_id: &str,
        profile_id: &str,
        carry_id: i64,
        pos: &crate::carry_position::CarryPosition,
    ) -> Result<()> {
        let last_accrual =
            DateTime::<Utc>::from_timestamp_millis(pos.last_accrual_ms).unwrap_or_else(Utc::now);
        // Scope by user_id + profile_id (not just the carry_id PK) so a stale or
        // crossed id can never mutate another tenant's row — defense-in-depth
        // matching every other mutation in this file.
        sqlx::query(
            r#"
            UPDATE carry_positions
            SET accrued_funding_usd = $1,
                last_accrual_at = $2,
                status = $3,
                close_reason = COALESCE($4, close_reason),
                closed_at = CASE WHEN $3 = 'closed' THEN now() ELSE closed_at END,
                spot_remaining = $8,
                perp_remaining = $9,
                updated_at = now()
            WHERE carry_id = $5 AND user_id = $6 AND profile_id = $7
            "#,
        )
        .bind(pos.accrued_funding_usd)
        .bind(last_accrual)
        .bind(pos.status.as_db_str())
        .bind(pos.close_reason.as_deref())
        .bind(carry_id)
        .bind(user_id)
        .bind(profile_id)
        .bind(pos.spot_remaining)
        .bind(pos.perp_remaining)
        .execute(&self.pool)
        .await
        .context("failed to update carry position")?;
        Ok(())
    }

    /// List carry positions for the dashboard (open and closed), newest first.
    /// Optionally filtered by profile and status.
    pub async fn list_carry_positions(
        &self,
        user_id: &str,
        profile_id: Option<Uuid>,
        status: Option<String>,
        limit: i64,
    ) -> Result<Vec<CarryPositionRow>> {
        let limit = limit.clamp(1, 500);
        let mut sql = String::from(
            "SELECT carry_id, profile_id, symbol, spot_exchange, perp_exchange, \
             notional_usd, quantity, spot_entry_price, perp_entry_price, leverage, \
             entry_funding_apr_pct, accrued_funding_usd, status, close_reason, \
             opened_at, closed_at, updated_at \
             FROM carry_positions WHERE user_id = $1",
        );
        let mut idx = 2;
        if profile_id.is_some() {
            sql.push_str(&format!(" AND profile_id = ${idx}"));
            idx += 1;
        }
        if status.is_some() {
            sql.push_str(&format!(" AND status = ${idx}"));
            idx += 1;
        }
        sql.push_str(&format!(
            " ORDER BY opened_at DESC, carry_id DESC LIMIT ${idx}"
        ));

        let mut q = sqlx::query(&sql).bind(user_id);
        if let Some(pid) = profile_id {
            q = q.bind(pid.to_string());
        }
        if let Some(s) = status.as_deref() {
            q = q.bind(s.to_string());
        }
        q = q.bind(limit);

        let rows = q
            .fetch_all(&self.pool)
            .await
            .context("failed to list carry positions")?;
        rows.into_iter()
            .map(|row| {
                Ok(CarryPositionRow {
                    carry_id: row.try_get("carry_id")?,
                    profile_id: row.try_get("profile_id")?,
                    symbol: row.try_get("symbol")?,
                    spot_exchange: row.try_get("spot_exchange")?,
                    perp_exchange: row.try_get("perp_exchange")?,
                    notional_usd: row.try_get("notional_usd")?,
                    quantity: row.try_get("quantity")?,
                    spot_entry_price: row.try_get("spot_entry_price")?,
                    perp_entry_price: row.try_get("perp_entry_price")?,
                    leverage: row.try_get("leverage")?,
                    entry_funding_apr_pct: row.try_get("entry_funding_apr_pct")?,
                    accrued_funding_usd: row.try_get("accrued_funding_usd")?,
                    status: row.try_get("status")?,
                    close_reason: row.try_get("close_reason")?,
                    opened_at_ms: row
                        .try_get::<DateTime<Utc>, _>("opened_at")?
                        .timestamp_millis(),
                    closed_at_ms: row
                        .try_get::<Option<DateTime<Utc>>, _>("closed_at")?
                        .map(|t| t.timestamp_millis()),
                    updated_at_ms: row
                        .try_get::<DateTime<Utc>, _>("updated_at")?
                        .timestamp_millis(),
                })
            })
            .collect()
    }

    /// Load a user/profile's still-live carry positions (open, or mid-unwind
    /// with residual legs) for restart recovery.
    pub async fn load_open_carry_positions(
        &self,
        user_id: &str,
        profile_id: &str,
    ) -> Result<Vec<StoredCarryPosition>> {
        let rows = sqlx::query(
            r#"
            SELECT carry_id, symbol, spot_exchange, perp_exchange, notional_usd,
                   quantity, spot_entry_price, perp_entry_price, leverage,
                   entry_funding_apr_pct, accrued_funding_usd, opened_at,
                   COALESCE(last_accrual_at, opened_at) AS last_accrual_at,
                   status, close_reason,
                   COALESCE(spot_remaining, quantity) AS spot_remaining,
                   COALESCE(perp_remaining, quantity) AS perp_remaining
            FROM carry_positions
            WHERE user_id = $1 AND profile_id = $2 AND status IN ('open', 'unwinding')
            "#,
        )
        .bind(user_id)
        .bind(profile_id)
        .fetch_all(&self.pool)
        .await
        .context("failed to load open carry positions")?;

        rows.into_iter()
            .map(|row| {
                Ok(StoredCarryPosition {
                    carry_id: row.try_get("carry_id")?,
                    symbol: row.try_get("symbol")?,
                    spot_exchange: row.try_get("spot_exchange")?,
                    perp_exchange: row.try_get("perp_exchange")?,
                    notional_usd: row.try_get("notional_usd")?,
                    quantity: row.try_get("quantity")?,
                    spot_entry_price: row.try_get("spot_entry_price")?,
                    perp_entry_price: row.try_get("perp_entry_price")?,
                    leverage: row.try_get("leverage")?,
                    entry_funding_apr_pct: row.try_get("entry_funding_apr_pct")?,
                    accrued_funding_usd: row.try_get("accrued_funding_usd")?,
                    opened_at_ms: row
                        .try_get::<DateTime<Utc>, _>("opened_at")?
                        .timestamp_millis(),
                    last_accrual_ms: row
                        .try_get::<DateTime<Utc>, _>("last_accrual_at")?
                        .timestamp_millis(),
                    status: row.try_get("status")?,
                    close_reason: row.try_get("close_reason")?,
                    spot_remaining: row.try_get("spot_remaining")?,
                    perp_remaining: row.try_get("perp_remaining")?,
                })
            })
            .collect()
    }

    /// Paginated trade history for a single user. Uses keyset pagination
    /// on `trade_id` so it stays fast no matter how deep the user scrolls.
    pub async fn list_trades(&self, user_id: &str, filter: TradeFilter) -> Result<Vec<TradeRow>> {
        let limit = filter.limit.clamp(1, 200);
        // Built dynamically because the optional filters change the WHERE shape.
        let mut sql = String::from(
            "SELECT trade_id, user_id, profile_id, opportunity_id, symbol, \
             buy_exchange, sell_exchange, buy_price, sell_price, \
             buy_executed_price, sell_executed_price, quantity, \
             expected_edge_bps, realized_edge_bps, status, failure_reason, \
             metadata, detected_at, recorded_at \
             FROM trades WHERE user_id = $1",
        );
        let mut idx = 2;
        if filter.profile_id.is_some() {
            sql.push_str(&format!(" AND profile_id = ${idx}"));
            idx += 1;
        }
        if filter.symbol.is_some() {
            sql.push_str(&format!(" AND symbol = ${idx}"));
            idx += 1;
        }
        if filter.status.is_some() {
            sql.push_str(&format!(" AND status = ${idx}"));
            idx += 1;
        }
        if filter.before_trade_id.is_some() {
            sql.push_str(&format!(" AND trade_id < ${idx}"));
            idx += 1;
        }
        // ORDER BY must match the keyset cursor column (`trade_id`). `recorded_at`
        // is now()/transaction-time, which is NOT monotonic with the BIGSERIAL
        // `trade_id` when a busy bot inserts executions concurrently — so ordering
        // by recorded_at while paging with `trade_id < $cursor` lets boundary rows
        // re-appear on the next page (duplicates) and skips others, inflating the
        // P&L the frontend sums. Since trade_id is insert-order ≈ time-order, this
        // keeps the displayed order while making the keyset walk gap/dup-free.
        sql.push_str(&format!(" ORDER BY trade_id DESC LIMIT ${idx}"));

        let mut q = sqlx::query(&sql).bind(user_id);
        if let Some(profile_id) = filter.profile_id {
            q = q.bind(profile_id);
        }
        if let Some(symbol) = filter.symbol.as_deref() {
            q = q.bind(symbol);
        }
        if let Some(status) = filter.status.as_deref() {
            q = q.bind(status);
        }
        if let Some(before) = filter.before_trade_id {
            q = q.bind(before);
        }
        q = q.bind(limit);

        let rows = q
            .fetch_all(&self.pool)
            .await
            .context("failed to list trades")?;
        rows.into_iter().map(row_to_trade).collect()
    }

    /// Per-month realized-PnL aggregates for a user's *successful* instant
    /// arbitrage trades, used by the performance/metrics endpoint. Realized PnL
    /// of a filled cash-and-carry-style spread trade is
    /// `quantity × (sell_executed_price − buy_executed_price)`; rows missing an
    /// executed price (never filled) are excluded. Returned ascending by month.
    pub async fn monthly_trade_metrics(&self, user_id: &str) -> Result<Vec<MonthlyTradeAgg>> {
        let rows = sqlx::query(
            r#"
            WITH t AS (
                SELECT date_trunc('month', recorded_at) AS m,
                       quantity * (sell_executed_price - buy_executed_price) AS pnl,
                       quantity * buy_executed_price AS notional
                FROM trades
                WHERE user_id = $1
                  AND status = 'success'
                  AND buy_executed_price IS NOT NULL
                  AND sell_executed_price IS NOT NULL
            )
            SELECT m,
                   count(*)                                        AS trades,
                   count(*) FILTER (WHERE pnl > 0)                 AS wins,
                   count(*) FILTER (WHERE pnl < 0)                 AS losses,
                   COALESCE(sum(pnl) FILTER (WHERE pnl > 0), 0)    AS gross_profit,
                   COALESCE(-sum(pnl) FILTER (WHERE pnl < 0), 0)   AS gross_loss,
                   COALESCE(sum(pnl), 0)                           AS net,
                   COALESCE(sum(notional), 0)                      AS volume,
                   COALESCE(max(pnl), 0)                           AS best,
                   COALESCE(min(pnl), 0)                           AS worst,
                   COALESCE(max(notional), 0)                      AS max_notional
            FROM t
            GROUP BY m
            ORDER BY m
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await
        .context("failed to aggregate monthly trade metrics")?;

        rows.into_iter()
            .map(|row| {
                Ok(MonthlyTradeAgg {
                    month_ms: row.try_get::<DateTime<Utc>, _>("m")?.timestamp_millis(),
                    trades: row.try_get("trades")?,
                    wins: row.try_get("wins")?,
                    losses: row.try_get("losses")?,
                    gross_profit: row.try_get("gross_profit")?,
                    gross_loss: row.try_get("gross_loss")?,
                    net: row.try_get("net")?,
                    volume: row.try_get("volume")?,
                    best: row.try_get("best")?,
                    worst: row.try_get("worst")?,
                    max_notional: row.try_get("max_notional")?,
                })
            })
            .collect()
    }

    /// Append an executed trade.
    pub async fn record_trade(&self, record: &TradeRecord) -> Result<i64> {
        let row = sqlx::query(
            r#"
            INSERT INTO trades (
                user_id, profile_id, opportunity_id,
                symbol, buy_exchange, sell_exchange,
                buy_price, sell_price, buy_executed_price, sell_executed_price,
                quantity, expected_edge_bps, realized_edge_bps,
                status, failure_reason, metadata, detected_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                $11, $12, $13, $14, $15, $16, $17
            )
            RETURNING trade_id
            "#,
        )
        .bind(&record.user_id)
        .bind(record.profile_id)
        .bind(record.opportunity_id)
        .bind(&record.symbol)
        .bind(&record.buy_exchange)
        .bind(&record.sell_exchange)
        .bind(record.buy_price)
        .bind(record.sell_price)
        .bind(record.buy_executed_price)
        .bind(record.sell_executed_price)
        .bind(record.quantity)
        .bind(record.expected_edge_bps)
        .bind(record.realized_edge_bps)
        .bind(&record.status)
        .bind(&record.failure_reason)
        .bind(&record.metadata)
        .bind(record.detected_at)
        .fetch_one(&self.pool)
        .await
        .context("failed to insert trade")?;
        Ok(row.try_get::<i64, _>("trade_id")?)
    }

    pub async fn get_auto_sweep_settings(
        &self,
        user_id: &str,
        account_id: Uuid,
    ) -> Result<Option<StoredAutoSweepSettings>> {
        let row = sqlx::query(
            r#"
            SELECT account_id, user_id, enabled, target_stable, threshold_usd,
                   min_notional_usd, min_reserves, excluded_assets,
                   min_sell_prices, breakeven_safety_bps, taker_fee_bps_override,
                   sweep_interval_secs, min_hold_age_secs, convert_style,
                   maker_ttl_secs, updated_at
            FROM auto_sweep_settings
            WHERE user_id = $1 AND account_id = $2
            "#,
        )
        .bind(user_id)
        .bind(account_id)
        .fetch_optional(&self.pool)
        .await
        .context("failed to fetch auto_sweep_settings")?;

        row.map(row_to_auto_sweep).transpose()
    }

    /// Cost basis (quantity-weighted average buy price) and the age in seconds
    /// of the most recent still-held lot, for the user's `base_asset` holdings
    /// (the base side of a `BASE/QUOTE` symbol). The auto-sweep break-even
    /// guard compares net proceeds against the cost basis so it never dumps a
    /// held position below what the failed arb leg paid; the age feeds the
    /// `min_hold_age` gate so the sweep doesn't race the deferred resell.
    ///
    /// Keyed on user + base asset (not venue) on purpose: the trade ledger's
    /// venue label is profile-defined and doesn't map cleanly to an account,
    /// and an asset's acquisition cost is essentially venue-independent for
    /// arbitrage-linked prices. Returns `None` when no held lot exists.
    pub async fn held_basis_summary(
        &self,
        user_id: &str,
        base_asset: &str,
    ) -> Result<Option<HeldBasis>> {
        let row = sqlx::query(
            r#"
            SELECT SUM(buy_executed_price * quantity)
                       / NULLIF(SUM(quantity), 0) AS wavg_price,
                   EXTRACT(EPOCH FROM (now() - MAX(recorded_at)))::bigint
                       AS newest_age_secs
            FROM trades
            WHERE user_id = $1
              AND status = 'buy_only_held'
              AND buy_executed_price IS NOT NULL
              AND quantity > 0
              AND upper(split_part(symbol, '/', 1)) = $2
            "#,
        )
        .bind(user_id)
        .bind(base_asset.to_uppercase())
        .fetch_one(&self.pool)
        .await
        .context("failed to compute held cost basis")?;

        let cost_basis = row.try_get::<Option<Decimal>, _>("wavg_price")?;
        let newest_age_secs = row.try_get::<Option<i64>, _>("newest_age_secs")?;
        match (cost_basis, newest_age_secs) {
            (Some(cost_basis), Some(newest_age_secs)) => Ok(Some(HeldBasis {
                cost_basis,
                newest_age_secs,
            })),
            _ => Ok(None),
        }
    }

    pub async fn upsert_auto_sweep_settings(
        &self,
        settings: &StoredAutoSweepSettings,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO auto_sweep_settings (
                account_id, user_id, enabled, target_stable, threshold_usd,
                min_notional_usd, min_reserves, excluded_assets,
                min_sell_prices, breakeven_safety_bps, taker_fee_bps_override,
                sweep_interval_secs, min_hold_age_secs, convert_style,
                maker_ttl_secs, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9::jsonb, $10,
                $11, $12, $13, $14, $15,
                to_timestamp($16::double precision / 1000.0)
            )
            ON CONFLICT (account_id) DO UPDATE SET
                user_id = EXCLUDED.user_id,
                enabled = EXCLUDED.enabled,
                target_stable = EXCLUDED.target_stable,
                threshold_usd = EXCLUDED.threshold_usd,
                min_notional_usd = EXCLUDED.min_notional_usd,
                min_reserves = EXCLUDED.min_reserves,
                excluded_assets = EXCLUDED.excluded_assets,
                min_sell_prices = EXCLUDED.min_sell_prices,
                breakeven_safety_bps = EXCLUDED.breakeven_safety_bps,
                taker_fee_bps_override = EXCLUDED.taker_fee_bps_override,
                sweep_interval_secs = EXCLUDED.sweep_interval_secs,
                min_hold_age_secs = EXCLUDED.min_hold_age_secs,
                convert_style = EXCLUDED.convert_style,
                maker_ttl_secs = EXCLUDED.maker_ttl_secs,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(settings.account_id)
        .bind(&settings.user_id)
        .bind(settings.enabled)
        .bind(&settings.target_stable)
        .bind(settings.threshold_usd)
        .bind(settings.min_notional_usd)
        .bind(settings.min_reserves.to_string())
        .bind(settings.excluded_assets.to_string())
        .bind(settings.min_sell_prices.to_string())
        .bind(settings.breakeven_safety_bps)
        .bind(settings.taker_fee_bps_override)
        .bind(settings.sweep_interval_secs as i32)
        .bind(settings.min_hold_age_secs as i32)
        .bind(&settings.convert_style)
        .bind(settings.maker_ttl_secs as i32)
        .bind(settings.updated_at_ms)
        .execute(&self.pool)
        .await
        .context("failed to upsert auto_sweep_settings")?;
        Ok(())
    }

    /// All accounts with sweep currently enabled. Used by the global
    /// auto-sweep worker (runs at the leader replica, not per profile).
    pub async fn list_enabled_auto_sweeps(&self) -> Result<Vec<StoredAutoSweepSettings>> {
        let rows = sqlx::query(
            r#"
            SELECT account_id, user_id, enabled, target_stable, threshold_usd,
                   min_notional_usd, min_reserves, excluded_assets,
                   min_sell_prices, breakeven_safety_bps, taker_fee_bps_override,
                   sweep_interval_secs, min_hold_age_secs, convert_style,
                   maker_ttl_secs, updated_at
            FROM auto_sweep_settings
            WHERE enabled = TRUE
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .context("failed to list enabled auto_sweep_settings")?;
        rows.into_iter().map(row_to_auto_sweep).collect()
    }

    pub async fn record_conversion(&self, record: &ConversionRecord) -> Result<i64> {
        let row = sqlx::query(
            r#"
            INSERT INTO conversions (
                user_id, account_id, exchange, from_asset, to_asset,
                requested_amount, executed_amount, executed_price,
                source, status, failure_reason, metadata
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12
            )
            RETURNING conversion_id
            "#,
        )
        .bind(&record.user_id)
        .bind(record.account_id)
        .bind(&record.exchange)
        .bind(&record.from_asset)
        .bind(&record.to_asset)
        .bind(record.requested_amount)
        .bind(record.executed_amount)
        .bind(record.executed_price)
        .bind(&record.source)
        .bind(&record.status)
        .bind(&record.failure_reason)
        .bind(&record.metadata)
        .fetch_one(&self.pool)
        .await
        .context("failed to insert conversion")?;
        Ok(row.try_get::<i64, _>("conversion_id")?)
    }

    pub async fn list_conversions(
        &self,
        user_id: &str,
        filter: ConversionFilter,
    ) -> Result<Vec<ConversionRow>> {
        let limit = filter.limit.clamp(1, 200);
        let mut sql = String::from(
            "SELECT conversion_id, user_id, account_id, exchange, \
             from_asset, to_asset, requested_amount, executed_amount, \
             executed_price, source, status, failure_reason, metadata, recorded_at \
             FROM conversions WHERE user_id = $1",
        );
        let mut idx = 2;
        if filter.account_id.is_some() {
            sql.push_str(&format!(" AND account_id = ${idx}"));
            idx += 1;
        }
        if filter.source.is_some() {
            sql.push_str(&format!(" AND source = ${idx}"));
            idx += 1;
        }
        if filter.status.is_some() {
            sql.push_str(&format!(" AND status = ${idx}"));
            idx += 1;
        }
        if filter.before_conversion_id.is_some() {
            sql.push_str(&format!(" AND conversion_id < ${idx}"));
            idx += 1;
        }
        // ORDER BY must match the keyset cursor column (`conversion_id`). See
        // `list_trades`: ordering by recorded_at (now()/transaction-time, not
        // monotonic with the BIGSERIAL id under concurrent inserts) while paging
        // with `conversion_id < $cursor` re-returns/skips boundary rows. Ordering
        // by conversion_id keeps insert ≈ time order and makes the walk dup-free.
        sql.push_str(&format!(" ORDER BY conversion_id DESC LIMIT ${idx}"));

        let mut q = sqlx::query(&sql).bind(user_id);
        if let Some(account_id) = filter.account_id {
            q = q.bind(account_id);
        }
        if let Some(source) = filter.source.as_deref() {
            q = q.bind(source);
        }
        if let Some(status) = filter.status.as_deref() {
            q = q.bind(status);
        }
        if let Some(before) = filter.before_conversion_id {
            q = q.bind(before);
        }
        q = q.bind(limit);

        let rows = q
            .fetch_all(&self.pool)
            .await
            .context("failed to list conversions")?;
        rows.into_iter().map(row_to_conversion).collect()
    }
}

// Legacy mapper for the old per-service `exchange_accounts` table. Accounts now
// come from the AgonTrade Vault (see `list_exchange_accounts`); kept for the
// unrouted legacy mutation handlers.
#[allow(dead_code)]
fn row_to_exchange_account(row: sqlx::postgres::PgRow) -> Result<StoredExchangeAccount> {
    // `onchain` is TEXT (an encrypted blob), not JSONB — see migration 0006.
    let onchain: Option<String> = row.try_get("onchain")?;
    let metadata: Value = row.try_get("metadata")?;
    let created: DateTime<Utc> = row.try_get("created_at")?;
    let updated: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(StoredExchangeAccount {
        account_id: row.try_get("account_id")?,
        user_id: row.try_get("user_id")?,
        label: row.try_get("label")?,
        exchange_type: row.try_get("exchange_type")?,
        api_key_encrypted: row.try_get("api_key_encrypted")?,
        secret_key_encrypted: row.try_get("secret_key_encrypted")?,
        passphrase_encrypted: row.try_get("passphrase_encrypted")?,
        is_testnet: row.try_get("is_testnet")?,
        onchain_json: onchain,
        metadata_json: metadata.to_string(),
        created_at_ms: created.timestamp_millis(),
        updated_at_ms: updated.timestamp_millis(),
    })
}

fn row_to_trade(row: sqlx::postgres::PgRow) -> Result<TradeRow> {
    Ok(TradeRow {
        trade_id: row.try_get("trade_id")?,
        user_id: row.try_get("user_id")?,
        profile_id: row.try_get("profile_id")?,
        opportunity_id: row.try_get("opportunity_id")?,
        symbol: row.try_get("symbol")?,
        buy_exchange: row.try_get("buy_exchange")?,
        sell_exchange: row.try_get("sell_exchange")?,
        buy_price: row.try_get("buy_price")?,
        sell_price: row.try_get("sell_price")?,
        buy_executed_price: row.try_get("buy_executed_price")?,
        sell_executed_price: row.try_get("sell_executed_price")?,
        quantity: row.try_get("quantity")?,
        expected_edge_bps: row.try_get("expected_edge_bps")?,
        realized_edge_bps: row.try_get("realized_edge_bps")?,
        status: row.try_get("status")?,
        failure_reason: row.try_get("failure_reason")?,
        metadata: row.try_get("metadata")?,
        detected_at: row.try_get("detected_at")?,
        recorded_at: row.try_get("recorded_at")?,
    })
}

fn row_to_auto_sweep(row: sqlx::postgres::PgRow) -> Result<StoredAutoSweepSettings> {
    let updated: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(StoredAutoSweepSettings {
        account_id: row.try_get("account_id")?,
        user_id: row.try_get("user_id")?,
        enabled: row.try_get("enabled")?,
        target_stable: row.try_get("target_stable")?,
        threshold_usd: row.try_get("threshold_usd")?,
        min_notional_usd: row.try_get("min_notional_usd")?,
        min_reserves: row.try_get("min_reserves")?,
        excluded_assets: row.try_get("excluded_assets")?,
        min_sell_prices: row.try_get("min_sell_prices")?,
        breakeven_safety_bps: row.try_get("breakeven_safety_bps")?,
        taker_fee_bps_override: row.try_get("taker_fee_bps_override")?,
        sweep_interval_secs: row.try_get::<i32, _>("sweep_interval_secs")? as i64,
        min_hold_age_secs: row.try_get::<i32, _>("min_hold_age_secs")? as i64,
        convert_style: row.try_get("convert_style")?,
        maker_ttl_secs: row.try_get::<i32, _>("maker_ttl_secs")? as i64,
        updated_at_ms: updated.timestamp_millis(),
    })
}

fn row_to_conversion(row: sqlx::postgres::PgRow) -> Result<ConversionRow> {
    Ok(ConversionRow {
        conversion_id: row.try_get("conversion_id")?,
        user_id: row.try_get("user_id")?,
        account_id: row.try_get("account_id")?,
        exchange: row.try_get("exchange")?,
        from_asset: row.try_get("from_asset")?,
        to_asset: row.try_get("to_asset")?,
        requested_amount: row.try_get("requested_amount")?,
        executed_amount: row.try_get("executed_amount")?,
        executed_price: row.try_get("executed_price")?,
        source: row.try_get("source")?,
        status: row.try_get("status")?,
        failure_reason: row.try_get("failure_reason")?,
        metadata: row.try_get("metadata")?,
        recorded_at: row.try_get("recorded_at")?,
    })
}

fn row_to_arbitrage_profile(row: sqlx::postgres::PgRow) -> Result<StoredArbitrageProfile> {
    let symbols: Value = row.try_get("symbols")?;
    let exchanges: Value = row.try_get("exchanges")?;
    let execution: Value = row.try_get("execution")?;
    let scoring: Value = row.try_get("scoring")?;
    let metadata: Value = row.try_get("metadata")?;
    let created: DateTime<Utc> = row.try_get("created_at")?;
    let updated: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(StoredArbitrageProfile {
        profile_id: row.try_get("profile_id")?,
        user_id: row.try_get("user_id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        is_active: row.try_get("is_active")?,
        symbols_json: symbols.to_string(),
        exchanges_json: exchanges.to_string(),
        execution_json: execution.to_string(),
        scoring_json: scoring.to_string(),
        metadata_json: metadata.to_string(),
        created_at_ms: created.timestamp_millis(),
        updated_at_ms: updated.timestamp_millis(),
    })
}

fn row_to_p2p_paper_bot(row: sqlx::postgres::PgRow) -> Result<crate::p2p_paper::P2pPaperBot> {
    let config_json: Value = row.try_get("config")?;
    let config =
        serde_json::from_value(config_json).context("failed to deserialize p2p bot config")?;
    let created: DateTime<Utc> = row.try_get("created_at")?;
    let updated: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(crate::p2p_paper::P2pPaperBot {
        bot_id: row.try_get("bot_id")?,
        user_id: row.try_get("user_id")?,
        name: row.try_get("name")?,
        is_active: row.try_get("is_active")?,
        config,
        created_at_ms: created.timestamp_millis(),
        updated_at_ms: updated.timestamp_millis(),
    })
}

fn row_to_prediction_bot(row: sqlx::postgres::PgRow) -> Result<crate::prediction::PredictionBot> {
    let config_json: Value = row.try_get("config")?;
    let config = serde_json::from_value(config_json)
        .context("failed to deserialize prediction bot config")?;
    let created: DateTime<Utc> = row.try_get("created_at")?;
    let updated: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(crate::prediction::PredictionBot {
        bot_id: row.try_get("bot_id")?,
        user_id: row.try_get("user_id")?,
        name: row.try_get("name")?,
        is_active: row.try_get("is_active")?,
        paper: row.try_get("paper")?,
        config,
        created_at_ms: created.timestamp_millis(),
        updated_at_ms: updated.timestamp_millis(),
    })
}

/// Split a multi-statement SQL script on `;` boundaries while respecting
/// `$$ ... $$` dollar quotes (so PL/pgSQL function bodies stay intact)
/// and skipping `--` line comments.
fn split_sql_statements(sql: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_dollar = false;
    let mut in_line_comment = false;

    while let Some(ch) = chars.next() {
        if in_line_comment {
            current.push(ch);
            if ch == '\n' {
                in_line_comment = false;
            }
            continue;
        }

        // `$$` toggles dollar-quoted block (where `;` is data, not a separator)
        if ch == '$' && chars.peek() == Some(&'$') {
            chars.next();
            current.push_str("$$");
            in_dollar = !in_dollar;
            continue;
        }

        // `--` starts a line comment (only outside dollar quotes)
        if !in_dollar && ch == '-' && chars.peek() == Some(&'-') {
            in_line_comment = true;
            current.push(ch);
            continue;
        }

        if ch == ';' && !in_dollar {
            current.push(';');
            push_if_meaningful(&mut statements, &current);
            current.clear();
        } else {
            current.push(ch);
        }
    }

    push_if_meaningful(&mut statements, &current);
    statements
}

fn push_if_meaningful(statements: &mut Vec<String>, raw: &str) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }
    let only_comments = trimmed.lines().all(|line| {
        let line = line.trim();
        line.is_empty() || line.starts_with("--")
    });
    if !only_comments {
        statements.push(trimmed.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::split_sql_statements;

    #[test]
    fn splits_basic_statements_and_skips_comments() {
        let sql = "
            -- create table
            CREATE TABLE a (id int);

            -- another
            CREATE INDEX a_idx ON a(id);
        ";
        let stmts = split_sql_statements(sql);
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].contains("CREATE TABLE a"));
        assert!(stmts[1].contains("CREATE INDEX a_idx"));
    }

    #[test]
    fn keeps_dollar_quoted_function_body_intact() {
        let sql = "
            CREATE TABLE a (id int);

            CREATE OR REPLACE FUNCTION f() RETURNS void AS $$
            DECLARE
              x int := 1;
            BEGIN
              RAISE NOTICE 'inside; with semicolons';
              x := x + 1;
            END;
            $$ LANGUAGE plpgsql;
        ";
        let stmts = split_sql_statements(sql);
        assert_eq!(stmts.len(), 2);
        assert!(stmts[1].contains("RAISE NOTICE"));
        assert!(stmts[1].contains("END;"));
        assert!(stmts[1].contains("LANGUAGE plpgsql"));
    }

    #[test]
    fn handles_real_migration_file() {
        let sql = include_str!("../migrations/0001_init.sql");
        let stmts = split_sql_statements(sql);
        // 4 tables + ~9 indexes + 1 function = 14 statements expected.
        // Looser bound to avoid flapping if the file evolves.
        assert!(stmts.len() >= 10, "got {}", stmts.len());
        // Function body must be one statement, not split on its inner `;`.
        let function_stmt = stmts
            .iter()
            .find(|s| s.contains("CREATE OR REPLACE FUNCTION"))
            .expect("function statement present");
        assert!(function_stmt.contains("LANGUAGE plpgsql"));
    }
}
