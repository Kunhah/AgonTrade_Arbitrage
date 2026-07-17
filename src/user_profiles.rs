use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Result, anyhow};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::exchanges::factory::ExchangeConfig;
use crate::exchanges::{ExchangeType, OnChainConfig};
use crate::config::{
    BotConfig, BotOwner, ExchangeVenueConfig, ExchangeSymbolConfig, ExecutionConfig, SymbolConfig,
};
use crate::database::{
    StoredArbitrageProfile, StoredExchangeAccount, normalize_json, now_ms,
};
use crate::domain::{ExchangeId, Symbol};
use crate::risk::RiskConfig;
use crate::scoring::ScoringConfig;
use crate::security::{decrypt_api_key, encrypt_api_key};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateExchangeAccountRequest {
    pub label: String,
    pub exchange_type: ExchangeType,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
    pub is_testnet: bool,
    pub onchain: Option<OnChainConfig>,
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateExchangeAccountRequest {
    pub label: String,
    pub exchange_type: ExchangeType,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
    pub is_testnet: bool,
    pub onchain: Option<OnChainConfig>,
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RotateCredentialsRequest {
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
}

pub struct EncryptedCredentials {
    pub api_key_encrypted: String,
    pub secret_key_encrypted: String,
    pub passphrase_encrypted: Option<String>,
}

impl RotateCredentialsRequest {
    pub fn encrypt(self) -> Result<EncryptedCredentials> {
        let master_key = master_encryption_key()?;
        Ok(EncryptedCredentials {
            api_key_encrypted: encrypt_api_key(&self.api_key, &master_key)?,
            secret_key_encrypted: encrypt_api_key(&self.secret_key, &master_key)?,
            passphrase_encrypted: self
                .passphrase
                .as_deref()
                .map(|value| encrypt_api_key(value, &master_key))
                .transpose()?,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeAccountResponse {
    pub account_id: Uuid,
    pub label: String,
    pub exchange_type: ExchangeType,
    pub is_testnet: bool,
    pub metadata: Value,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecryptedExchangeAccountResponse {
    pub account_id: Uuid,
    pub label: String,
    pub exchange_type: ExchangeType,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
    pub is_testnet: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileSymbolRequest {
    pub symbol: String,
    pub min_edge_bps: Decimal,
    pub max_quote_age_ms: u64,
    pub price_scale: u32,
    pub trade_size: Decimal,
    /// USD-denominated notional cap per trade (in quote currency). When set,
    /// it overrides the base-asset `trade_size`. Optional — older clients
    /// without this field continue to size by `trade_size`.
    #[serde(default)]
    pub trade_notional_usd: Option<Decimal>,
    /// Decimal places to round the order quantity to (matches the venue's
    /// LOT_SIZE `stepSize`). Defaults to 4 if omitted by older clients.
    #[serde(default = "default_quantity_scale")]
    pub quantity_scale: u32,
    /// Slippage cushion in bps. Defaults to 5 if omitted by older clients
    /// that don't send it yet.
    #[serde(default = "default_slippage_tolerance_bps")]
    pub slippage_tolerance_bps: Decimal,
}

fn default_quantity_scale() -> u32 {
    4
}

fn default_slippage_tolerance_bps() -> Decimal {
    // Was 5 bps — too tight for anything but the majors. A 5 bps hedge IOC
    // crosses nothing the moment the book ticks past it in the buy→sell gap,
    // stranding the bought leg. 10 is a safer baseline floor; the per-symbol
    // family floor (`config::min_slippage_cushion_bps`) raises it further for
    // fast/thin symbols.
    rust_decimal_macros::dec!(10)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeSymbolBindingRequest {
    pub canonical_symbol: String,
    pub exchange_symbol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileExchangeRequest {
    pub account_id: Uuid,
    pub exchange_id: String,
    pub taker_fee_bps: Decimal,
    /// Maker fee in bps for this venue. Only meaningful when the profile's
    /// execution style is `Maker`. `None`/absent falls back to the taker
    /// fee, preserving behaviour for taker profiles and older clients.
    #[serde(default)]
    pub maker_fee_bps: Option<Decimal>,
    pub poll_every_ms: u64,
    /// Per-venue simulated round-trip latency (ms) for shadow/paper mode.
    /// Absent/`None` → the bot's [`DEFAULT_SHADOW_LATENCY_MS`]. Ignored live.
    #[serde(default)]
    pub shadow_latency_ms: Option<u64>,
    pub symbols: Vec<ExchangeSymbolBindingRequest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileExecutionRequest {
    pub max_concurrent_executions: usize,
    /// Taker (default) or Maker. Maker mode routes opportunities through the
    /// post-only maker-then-hedge path. Absent → Taker (existing behaviour).
    #[serde(default)]
    pub execution_style: crate::config::ExecutionStyle,
    /// How long (ms) a resting maker order may sit before it's cancelled.
    /// Only used in Maker mode. Default 1500 — short, since the cross-venue
    /// edge it was posted against is only valid while both books hold.
    #[serde(default = "default_maker_ttl_ms")]
    pub maker_resting_ttl_ms: u64,
    /// Ticks to post a resting maker order inside the touch for queue priority.
    /// Default 1; 0 rests at the touch.
    #[serde(default = "default_maker_improve_ticks")]
    pub maker_improve_ticks: u32,
    /// Bps the resting-order edge re-check tolerates going negative before
    /// counting the edge as gone. Default 0.5.
    #[serde(default = "default_maker_edge_exit_buffer_bps")]
    pub maker_edge_exit_buffer_bps: Decimal,
    /// Consecutive "edge gone" polls required before cancelling a resting
    /// order. Default 2; 1 cancels on the first gone poll.
    #[serde(default = "default_maker_edge_exit_grace_polls")]
    pub maker_edge_exit_grace_polls: u32,
    /// Ticks the maker touch must move past our resting price before the order
    /// is repriced (order-chasing). Default 2; 0 posts once.
    #[serde(default = "default_maker_reprice_ticks")]
    pub maker_reprice_ticks: u32,
    /// Hold-on-failed-sell strategy. Default **true** — a missed sell parks
    /// the bought inventory for the resell loop to exit later (bounded by
    /// `max_hold_secs` / `hold_stop_loss_bps` / `max_held_positions`) instead
    /// of hedging at an immediate realized loss.
    #[serde(default = "default_true")]
    pub hold_on_failed_sell: bool,
    /// Auto-resell held positions when the venue's bid recovers enough
    /// to cover both fees. Default true — meaningless when
    /// `hold_on_failed_sell` is false.
    #[serde(default = "default_true")]
    pub auto_resell_held_breakeven: bool,
    /// Extra bps above pure breakeven to require before firing the
    /// deferred resell. Default 3 — each held position exits at a small
    /// real profit instead of an exact breakeven a tick of slippage could
    /// flip into a loss.
    #[serde(default = "default_breakeven_safety_bps")]
    pub breakeven_safety_bps: Decimal,
    /// Pre-trade re-check the sell venue's bid alongside the buy
    /// venue's ask to prevent half-fills before they happen. Default
    /// true — adds zero latency (in-memory check) and meaningfully
    /// reduces the hedge/hold rate.
    #[serde(default = "default_true")]
    pub prevent_half_fills: bool,
    /// Reject opportunities whose `net_edge - 2·slippage_cushion < 0`
    /// (mathematically guaranteed loss even at perfect fills). Default
    /// true — the safer policy.
    #[serde(default = "default_true")]
    pub require_breakeven_edge: bool,
    /// Max held positions per (symbol, venue). Falls back to hedging
    /// when the cap is reached. Default 10.
    #[serde(default = "default_max_held")]
    pub max_held_positions: usize,
    /// Force-exit a held position at market once it has been parked longer
    /// than this many seconds, to free locked capital. Default 3600 (1h);
    /// 0 disables (unbounded hold).
    #[serde(default = "default_max_hold_secs")]
    pub max_hold_secs: u64,
    /// Force-exit a held position at market if the holding venue's bid falls
    /// this many bps below the price we paid. Default 50; 0 disables.
    #[serde(default = "default_hold_stop_loss_bps")]
    pub hold_stop_loss_bps: Decimal,
    /// Advanced held-position exit: time-decaying exit target. Slides the
    /// acceptable exit price from breakeven down toward the stop floor as the
    /// position ages, so an unrecoverable hold exits at a small controlled loss
    /// early instead of riding to the full stop. Default false (off). Needs
    /// `max_hold_secs > 0`.
    #[serde(default)]
    pub hold_decay_to_stop: bool,
    /// Advanced held-position exit: volatility-aware stop. Derives the stop
    /// distance per liquidity family (thin alts cut sooner, majors ride
    /// longer) instead of the flat `hold_stop_loss_bps`. Default false (off).
    #[serde(default)]
    pub hold_volatility_aware_stop: bool,
    /// Advanced held-position exit: reverse-arb netting. Exits the inventory
    /// when the holding venue's bid becomes the rich side of the cross-venue
    /// book (clears a real reverse edge), capturing the spike. Default false
    /// (off).
    #[serde(default)]
    pub hold_reverse_arb_netting: bool,
    /// Advanced held-position exit: sell in this many equal tranches across
    /// favourable ticks instead of all-at-once. `0`/`1` = off. Forced backstop
    /// exits always dump the whole remainder. Default 0 (off).
    #[serde(default)]
    pub hold_ladder_tranches: u32,
    /// Triangular cycle definitions. Only meaningful when `execution_style`
    /// is `triangular`. Absent/empty for taker/maker profiles.
    #[serde(default)]
    pub triangles: Vec<ProfileTriangleRequest>,
    /// Edge-proportional sizing cap: an opportunity whose net edge is N× its
    /// entry bar trades up to `min(N, this)` × the base notional. Still
    /// clamped by displayed depth, venue filters and `max_trade_usd`. `1`
    /// (the default for profiles that don't set it) keeps the legacy flat
    /// sizing.
    #[serde(default = "default_edge_sizing_max_multiplier")]
    pub edge_sizing_max_multiplier: Decimal,
    /// Escape hatch: let derivative (perp/futures) venues pair in instant
    /// taker/maker arb. Default **false** — a spot↔perp gap is basis, not
    /// capturable-now edge (see `ExecutionConfig::allow_derivative_instant_arb`).
    #[serde(default)]
    pub allow_derivative_instant_arb: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileTriangleLegRequest {
    pub symbol: String,
    pub side: crate::domain::Side,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileTriangleRequest {
    /// Exchange id (matches a configured exchange's `exchange_id`) all three
    /// legs trade on.
    pub venue: String,
    pub legs: [ProfileTriangleLegRequest; 3],
    pub base_asset: String,
    pub min_edge_bps: Decimal,
    #[serde(default)]
    pub trade_notional_usd: Option<Decimal>,
    #[serde(default)]
    pub slippage_tolerance_bps: Decimal,
    #[serde(default = "default_triangle_max_quote_age_ms")]
    pub max_quote_age_ms: u64,
}

fn default_triangle_max_quote_age_ms() -> u64 {
    400
}

fn default_max_held() -> usize {
    10
}

fn default_breakeven_safety_bps() -> Decimal {
    rust_decimal_macros::dec!(3)
}

fn default_max_hold_secs() -> u64 {
    3600
}

fn default_hold_stop_loss_bps() -> Decimal {
    rust_decimal_macros::dec!(50)
}

fn default_maker_ttl_ms() -> u64 {
    1500
}

fn default_maker_improve_ticks() -> u32 {
    1
}

fn default_maker_edge_exit_buffer_bps() -> Decimal {
    rust_decimal_macros::dec!(0.5)
}

fn default_maker_edge_exit_grace_polls() -> u32 {
    2
}

fn default_maker_reprice_ticks() -> u32 {
    2
}

fn default_edge_sizing_max_multiplier() -> Decimal {
    Decimal::ONE
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateArbitrageProfileRequest {
    pub profile_id: Option<Uuid>,
    pub name: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub symbols: Vec<ProfileSymbolRequest>,
    pub exchanges: Vec<ProfileExchangeRequest>,
    pub execution: ProfileExecutionRequest,
    pub scoring: ScoringConfig,
    pub metadata: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArbitrageProfileResponse {
    pub profile_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub symbols: Vec<ProfileSymbolRequest>,
    pub exchanges: Vec<ProfileExchangeRequest>,
    pub execution: ProfileExecutionRequest,
    pub scoring: ScoringConfig,
    pub metadata: Value,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone)]
pub struct DecryptedExchangeAccount {
    pub account_id: Uuid,
    pub label: String,
    pub exchange_type: ExchangeType,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
    pub is_testnet: bool,
    pub onchain: Option<OnChainConfig>,
}

impl CreateExchangeAccountRequest {
    pub fn into_stored(self, user_id: &str) -> Result<StoredExchangeAccount> {
        self.into_stored_with_id(user_id, Uuid::new_v4(), None)
    }

    pub fn into_stored_with_id(
        self,
        user_id: &str,
        account_id: Uuid,
        created_at_ms: Option<i64>,
    ) -> Result<StoredExchangeAccount> {
        if matches!(self.exchange_type, ExchangeType::KrakenFutures) {
            return Err(anyhow!(
                "KrakenFutures is not implemented. Use Kraken (spot) or BinanceFutures."
            ));
        }

        let master_key = master_encryption_key()?;
        let timestamp = now_ms();
        let created_at_ms = created_at_ms.unwrap_or(timestamp);

        Ok(StoredExchangeAccount {
            account_id,
            user_id: user_id.to_string(),
            label: self.label,
            exchange_type: exchange_type_name(&self.exchange_type).to_string(),
            api_key_encrypted: encrypt_api_key(&self.api_key, &master_key)?,
            secret_key_encrypted: encrypt_api_key(&self.secret_key, &master_key)?,
            passphrase_encrypted: self
                .passphrase
                .as_deref()
                .map(|value| encrypt_api_key(value, &master_key))
                .transpose()?,
            is_testnet: self.is_testnet,
            onchain_json: self
                .onchain
                .map(|config| serde_json::to_string(&config))
                .transpose()?
                .map(|json| encrypt_api_key(&json, &master_key))
                .transpose()?,
            metadata_json: normalize_json(self.metadata),
            created_at_ms,
            updated_at_ms: timestamp,
        })
    }
}

impl UpdateExchangeAccountRequest {
    pub fn into_stored(
        self,
        user_id: &str,
        account_id: Uuid,
        created_at_ms: i64,
    ) -> Result<StoredExchangeAccount> {
        CreateExchangeAccountRequest {
            label: self.label,
            exchange_type: self.exchange_type,
            api_key: self.api_key,
            secret_key: self.secret_key,
            passphrase: self.passphrase,
            is_testnet: self.is_testnet,
            onchain: self.onchain,
            metadata: self.metadata,
        }
        .into_stored_with_id(user_id, account_id, Some(created_at_ms))
    }
}

impl StoredExchangeAccount {
    pub fn to_response(&self) -> Result<ExchangeAccountResponse> {
        Ok(ExchangeAccountResponse {
            account_id: self.account_id,
            label: self.label.clone(),
            exchange_type: parse_exchange_type(&self.exchange_type)?,
            is_testnet: self.is_testnet,
            metadata: serde_json::from_str(&self.metadata_json)?,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
        })
    }

    pub fn decrypt(&self) -> Result<DecryptedExchangeAccount> {
        let master_key = master_encryption_key()?;
        Ok(DecryptedExchangeAccount {
            account_id: self.account_id,
            label: self.label.clone(),
            exchange_type: parse_exchange_type(&self.exchange_type)?,
            api_key: decrypt_api_key(&self.api_key_encrypted, &master_key)?,
            secret_key: decrypt_api_key(&self.secret_key_encrypted, &master_key)?,
            passphrase: self
                .passphrase_encrypted
                .as_deref()
                .map(|value| decrypt_api_key(value, &master_key))
                .transpose()?,
            is_testnet: self.is_testnet,
            onchain: self
                .onchain_json
                .as_deref()
                .map(|value| decrypt_api_key(value, &master_key))
                .transpose()?
                .map(|json| serde_json::from_str(&json))
                .transpose()?,
        })
    }
}

impl DecryptedExchangeAccount {
    pub fn to_response(&self) -> DecryptedExchangeAccountResponse {
        DecryptedExchangeAccountResponse {
            account_id: self.account_id,
            label: self.label.clone(),
            exchange_type: self.exchange_type.clone(),
            api_key: self.api_key.clone(),
            secret_key: self.secret_key.clone(),
            passphrase: self.passphrase.clone(),
            is_testnet: self.is_testnet,
        }
    }
}

impl CreateArbitrageProfileRequest {
    pub fn into_stored(self, user_id: &str) -> Result<StoredArbitrageProfile> {
        if self.exchanges.len() < 2 {
            return Err(anyhow!(
                "an arbitrage profile must include at least two exchanges"
            ));
        }
        if self.symbols.is_empty() {
            return Err(anyhow!(
                "an arbitrage profile must include at least one symbol"
            ));
        }

        let profile_id = self.profile_id.unwrap_or_else(Uuid::new_v4);
        let timestamp = now_ms();

        Ok(StoredArbitrageProfile {
            profile_id,
            user_id: user_id.to_string(),
            name: self.name,
            description: self.description,
            is_active: self.is_active,
            symbols_json: serde_json::to_string(&self.symbols)?,
            exchanges_json: serde_json::to_string(&self.exchanges)?,
            execution_json: serde_json::to_string(&self.execution)?,
            scoring_json: serde_json::to_string(&self.scoring)?,
            metadata_json: normalize_json(self.metadata),
            created_at_ms: timestamp,
            updated_at_ms: timestamp,
        })
    }
}

impl StoredArbitrageProfile {
    pub fn to_response(&self) -> Result<ArbitrageProfileResponse> {
        Ok(ArbitrageProfileResponse {
            profile_id: self.profile_id,
            name: self.name.clone(),
            description: self.description.clone(),
            is_active: self.is_active,
            symbols: serde_json::from_str(&self.symbols_json)?,
            exchanges: serde_json::from_str(&self.exchanges_json)?,
            execution: serde_json::from_str(&self.execution_json)?,
            scoring: serde_json::from_str(&self.scoring_json)?,
            metadata: serde_json::from_str(&self.metadata_json)?,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
        })
    }

    pub fn to_bot_config(&self, accounts: &[DecryptedExchangeAccount]) -> Result<BotConfig> {
        let symbols: Vec<ProfileSymbolRequest> = serde_json::from_str(&self.symbols_json)?;
        let exchanges: Vec<ProfileExchangeRequest> = serde_json::from_str(&self.exchanges_json)?;
        let execution: ProfileExecutionRequest = serde_json::from_str(&self.execution_json)?;
        let scoring: ScoringConfig = serde_json::from_str(&self.scoring_json)?;
        let metadata: Value = serde_json::from_str(&self.metadata_json)?;
        let live_mode = matches!(metadata.get("mode").and_then(Value::as_str), Some("live"));
        // Paper trading lives in metadata.paper_trading (no DB migration —
        // metadata is jsonb). When true, the bot wraps every venue in a shadow
        // decorator: fills are simulated against the real book and no real
        // order is placed, regardless of live/simulation mode. Missing/false
        // preserves prior behavior.
        let paper_trading = metadata
            .get("paper_trading")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        // Risk lives in metadata.risk so we avoid a DB migration. Missing or
        // malformed = "unconfigured" = no limits, which preserves prior
        // behavior. Operators opt-in to safety by editing the profile.
        let risk = metadata
            .get("risk")
            .cloned()
            .map(serde_json::from_value::<RiskConfig>)
            .transpose()
            .unwrap_or(None)
            .unwrap_or_default();

        let accounts_by_id: HashMap<Uuid, &DecryptedExchangeAccount> = accounts
            .iter()
            .map(|account| (account.account_id, account))
            .collect();

        let exchange_venues = exchanges
            .into_iter()
            .map(|exchange| {
                let account = accounts_by_id
                    .get(&exchange.account_id)
                    .ok_or_else(|| anyhow!("missing exchange account {}", exchange.account_id))?;
                let connector = ExchangeConfig {
                    exchange_type: account.exchange_type.clone(),
                    api_key: account.api_key.clone(),
                    secret_key: account.secret_key.clone(),
                    passphrase: account.passphrase.clone(),
                    is_testnet: account.is_testnet,
                    onchain: account.onchain.clone(),
                    // Per-user GMX chain selection isn't stored on the account
                    // record yet — defaulting None routes the factory to Arbitrum.
                    gmx_chain_id: None,
                };

                Ok(ExchangeVenueConfig {
                    id: ExchangeId::new(exchange.exchange_id),
                    exchange: connector,
                    symbols: exchange
                        .symbols
                        .into_iter()
                        .map(|binding| ExchangeSymbolConfig {
                            canonical: Symbol::new(binding.canonical_symbol),
                            exchange_symbol: binding.exchange_symbol,
                        })
                        .collect(),
                    taker_fee_bps: exchange.taker_fee_bps,
                    maker_fee_bps: exchange.maker_fee_bps,
                    poll_every: Duration::from_millis(exchange.poll_every_ms),
                    shadow_latency_ms: exchange.shadow_latency_ms,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(BotConfig {
            symbols: symbols
                .into_iter()
                .map(|symbol| SymbolConfig {
                    symbol: Symbol::new(symbol.symbol),
                    min_edge_bps: symbol.min_edge_bps,
                    max_quote_age: Duration::from_millis(symbol.max_quote_age_ms),
                    price_scale: symbol.price_scale,
                    trade_size: symbol.trade_size,
                    trade_notional_usd: symbol.trade_notional_usd,
                    quantity_scale: symbol.quantity_scale,
                    slippage_tolerance_bps: symbol.slippage_tolerance_bps,
                })
                .collect(),
            mock_exchanges: vec![],
            exchange_venues,
            execution: ExecutionConfig {
                max_concurrent_executions: execution.max_concurrent_executions,
                execution_style: execution.execution_style,
                maker_resting_ttl_ms: execution.maker_resting_ttl_ms,
                maker_improve_ticks: execution.maker_improve_ticks,
                maker_edge_exit_buffer_bps: execution.maker_edge_exit_buffer_bps,
                maker_edge_exit_grace_polls: execution.maker_edge_exit_grace_polls,
                maker_reprice_ticks: execution.maker_reprice_ticks,
                hold_on_failed_sell: execution.hold_on_failed_sell,
                auto_resell_held_breakeven: execution.auto_resell_held_breakeven,
                breakeven_safety_bps: execution.breakeven_safety_bps,
                prevent_half_fills: execution.prevent_half_fills,
                require_breakeven_edge: execution.require_breakeven_edge,
                max_held_positions: execution.max_held_positions,
                max_hold_secs: execution.max_hold_secs,
                hold_stop_loss_bps: execution.hold_stop_loss_bps,
                hold_exit: crate::config::HoldExitConfig {
                    decay_to_stop: execution.hold_decay_to_stop,
                    volatility_aware_stop: execution.hold_volatility_aware_stop,
                    reverse_arb_netting: execution.hold_reverse_arb_netting,
                    ladder_tranches: execution.hold_ladder_tranches,
                },
                triangles: execution
                    .triangles
                    .iter()
                    .map(|t| crate::config::TriangleConfig {
                        venue: ExchangeId::new(t.venue.clone()),
                        legs: [
                            crate::config::TriangleLegConfig {
                                symbol: Symbol::new(t.legs[0].symbol.clone()),
                                side: t.legs[0].side,
                            },
                            crate::config::TriangleLegConfig {
                                symbol: Symbol::new(t.legs[1].symbol.clone()),
                                side: t.legs[1].side,
                            },
                            crate::config::TriangleLegConfig {
                                symbol: Symbol::new(t.legs[2].symbol.clone()),
                                side: t.legs[2].side,
                            },
                        ],
                        base_asset: t.base_asset.clone(),
                        min_edge_bps: t.min_edge_bps,
                        trade_notional_usd: t.trade_notional_usd,
                        slippage_tolerance_bps: t.slippage_tolerance_bps,
                        max_quote_age: Duration::from_millis(t.max_quote_age_ms),
                    })
                    .collect(),
                edge_sizing_max_multiplier: execution.edge_sizing_max_multiplier,
                allow_derivative_instant_arb: execution.allow_derivative_instant_arb,
            },
            scoring,
            risk,
            live_mode,
            paper_trading,
            owner: Some(BotOwner {
                user_id: self.user_id.clone(),
                profile_id: self.profile_id,
            }),
        })
    }
}

pub fn exchange_type_name(exchange_type: &ExchangeType) -> &'static str {
    match exchange_type {
        ExchangeType::BinanceSpot => "BinanceSpot",
        ExchangeType::BinanceFutures => "BinanceFutures",
        ExchangeType::Bybit => "Bybit",
        ExchangeType::Coinbase => "Coinbase",
        ExchangeType::MEXC => "MEXC",
        ExchangeType::OKX => "OKX",
        ExchangeType::BloFin => "BloFin",
        ExchangeType::Kraken => "Kraken",
        ExchangeType::KrakenFutures => "KrakenFutures",
        ExchangeType::KuCoin => "KuCoin",
        ExchangeType::CoinEx => "CoinEx",
        ExchangeType::CoinW => "CoinW",
        ExchangeType::PancakeSwap => "PancakeSwap",
        ExchangeType::SushiSwap => "SushiSwap",
        ExchangeType::OnChain => "OnChain",
        ExchangeType::GmxV2 => "GmxV2",
        ExchangeType::Polymarket => "Polymarket",
    }
}

/// Normalize a broker/exchange identifier to the canonical `ExchangeType`
/// variant name.
///
/// Exchange accounts are read from the shared EpochalQuant Vault
/// (`public.credential_vault`), where the trading bot stores its broker as a
/// **snake_case slug** (`binance_spot`, `okx`, `gmx_v2`, …). The arbitrage
/// engine, however, keys off the canonical **PascalCase** `ExchangeType` names
/// (`BinanceSpot`, `OKX`, `GmxV2`). Without normalization, a credential the user
/// connects through the standard Vault flow would list here but fail to parse —
/// so this maps every known Vault slug (and the canonical name itself) onto the
/// `ExchangeType` variant, falling back to the input unchanged when unknown
/// (e.g. Bitget, which the arbitrage engine doesn't support). A slug that lands
/// in the fallback fails later in `parse_exchange_type`, so every supported
/// venue must be listed here.
pub fn canonical_exchange_type(raw: &str) -> String {
    let key = raw.trim().to_ascii_lowercase().replace(['-', ' '], "_");
    let canonical = match key.as_str() {
        "binancespot" | "binance_spot" | "binance" => "BinanceSpot",
        "binancefutures" | "binance_futures" => "BinanceFutures",
        "bybit" => "Bybit",
        "coinbase" | "coinbase_pro" | "coinbase_advanced" => "Coinbase",
        "mexc" => "MEXC",
        "okx" => "OKX",
        "blofin" => "BloFin",
        "kraken" | "kraken_spot" => "Kraken",
        "krakenfutures" | "kraken_futures" => "KrakenFutures",
        "kucoin" => "KuCoin",
        "coinex" => "CoinEx",
        "coinw" => "CoinW",
        "pancakeswap" => "PancakeSwap",
        "sushiswap" => "SushiSwap",
        "onchain" | "on_chain" => "OnChain",
        "gmxv2" | "gmx_v2" | "gmx" => "GmxV2",
        "polymarket" | "poly_market" => "Polymarket",
        _ => return raw.to_string(),
    };
    canonical.to_string()
}

pub fn parse_exchange_type(value: &str) -> Result<ExchangeType> {
    match canonical_exchange_type(value).as_str() {
        "BinanceSpot" => Ok(ExchangeType::BinanceSpot),
        "BinanceFutures" => Ok(ExchangeType::BinanceFutures),
        "Bybit" => Ok(ExchangeType::Bybit),
        "Coinbase" => Ok(ExchangeType::Coinbase),
        "MEXC" => Ok(ExchangeType::MEXC),
        "OKX" => Ok(ExchangeType::OKX),
        "BloFin" => Ok(ExchangeType::BloFin),
        "Kraken" => Ok(ExchangeType::Kraken),
        "KrakenFutures" => Ok(ExchangeType::KrakenFutures),
        "KuCoin" => Ok(ExchangeType::KuCoin),
        "CoinEx" => Ok(ExchangeType::CoinEx),
        "CoinW" => Ok(ExchangeType::CoinW),
        "PancakeSwap" => Ok(ExchangeType::PancakeSwap),
        "SushiSwap" => Ok(ExchangeType::SushiSwap),
        "OnChain" => Ok(ExchangeType::OnChain),
        "GmxV2" => Ok(ExchangeType::GmxV2),
        "Polymarket" => Ok(ExchangeType::Polymarket),
        _ => Err(anyhow!("unsupported exchange type: {value}")),
    }
}

fn master_encryption_key() -> Result<String> {
    std::env::var("MASTER_ENCRYPTION_KEY").map_err(|_| anyhow!("missing MASTER_ENCRYPTION_KEY"))
}
