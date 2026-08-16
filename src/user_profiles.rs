use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Result, anyhow};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::config::{
    BotConfig, BotOwner, ExchangeSymbolConfig, ExchangeVenueConfig, ExecutionConfig, SymbolConfig,
};
use crate::database::{StoredArbitrageProfile, StoredExchangeAccount, normalize_json, now_ms};
use crate::domain::{ExchangeId, Symbol};
use crate::exchanges::factory::ExchangeConfig;
use crate::exchanges::{ExchangeType, OnChainConfig};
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
    /// Advanced held-position exit: rest the stablecoin grid's sell one tick
    /// before the resistance wall instead of taking the bid when it arrives,
    /// so both legs of the round trip pay the maker rate. Costs fill
    /// certainty. Default false (off).
    #[serde(default)]
    pub stablecoin_maker_exit: bool,
    /// Seconds a resting maker exit may work before the position takes the bid
    /// instead. Counted from when the position was opened.
    #[serde(default = "default_stablecoin_maker_exit_max_age_secs")]
    pub stablecoin_maker_exit_max_age_secs: u64,
    /// Enable intentional buy-now/sell-later entries after the immediate
    /// arbitrage path finds nothing. Default false: this carries directional
    /// exposure and must be explicitly selected by the profile owner.
    #[serde(default)]
    pub delayed_exit_enabled: bool,
    #[serde(default)]
    pub stablecoin_repeg_enabled: bool,
    #[serde(default = "default_stablecoin_min_consensus_venues")]
    pub stablecoin_min_consensus_venues: usize,
    #[serde(default = "default_stablecoin_max_consensus_deviation_bps")]
    pub stablecoin_max_consensus_deviation_bps: Decimal,
    #[serde(default = "default_stablecoin_grid_levels")]
    pub stablecoin_grid_levels: usize,
    #[serde(default = "default_stablecoin_wall_multiple")]
    pub stablecoin_wall_multiple: Decimal,
    #[serde(default = "default_stablecoin_min_wall_notional")]
    pub stablecoin_min_wall_notional: Decimal,
    #[serde(default = "default_stablecoin_grid_order_ttl_secs")]
    pub stablecoin_grid_order_ttl_secs: u64,
    /// Venue ask must be this far below the fresh cross-venue median.
    #[serde(default = "default_delayed_min_discount_bps")]
    pub delayed_min_entry_discount_bps: Decimal,
    /// Larger gaps are rejected as stale data, symbol mismatch, or a crash.
    #[serde(default = "default_delayed_max_discount_bps")]
    pub delayed_max_entry_discount_bps: Decimal,
    /// Consecutive qualifying updates required before entry.
    #[serde(default = "default_delayed_persistence_ticks")]
    pub delayed_persistence_ticks: u32,
    /// Maximum accepted spread on the venue where the position is opened.
    #[serde(default = "default_delayed_max_local_spread_bps")]
    pub delayed_max_local_spread_bps: Decimal,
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

fn validate_delayed_execution(execution: &ProfileExecutionRequest) -> Result<()> {
    if !execution.delayed_exit_enabled && !execution.stablecoin_repeg_enabled {
        return Ok(());
    }
    // The volatile delayed entry is dispatched only from the taker branch, so it
    // genuinely requires that style. The stablecoin grid is dispatched from both
    // (it is itself a maker strategy: post-only entry, optional resting exit),
    // so refusing maker here would reject a profile the bot can run.
    if execution.delayed_exit_enabled {
        anyhow::ensure!(
            matches!(execution.execution_style, crate::config::ExecutionStyle::Taker),
            "volatile buy-now/sell-later entries require taker execution style"
        );
    } else {
        anyhow::ensure!(
            matches!(
                execution.execution_style,
                crate::config::ExecutionStyle::Taker | crate::config::ExecutionStyle::Maker
            ),
            "the stablecoin grid requires taker or maker execution style"
        );
    }
    anyhow::ensure!(
        execution.auto_resell_held_breakeven,
        "buy-now/sell-later requires auto_resell_held_breakeven=true"
    );
    anyhow::ensure!(
        execution.max_held_positions > 0
            && execution.max_hold_secs > 0
            && execution.hold_stop_loss_bps > Decimal::ZERO,
        "buy-now/sell-later requires nonzero position cap, max hold time, and stop loss"
    );
    anyhow::ensure!(
        execution.delayed_min_entry_discount_bps > Decimal::ZERO
            && execution.delayed_max_entry_discount_bps
                >= execution.delayed_min_entry_discount_bps
            && execution.delayed_persistence_ticks > 0
            && execution.delayed_max_local_spread_bps > Decimal::ZERO,
        "invalid buy-now/sell-later entry thresholds"
    );
    if execution.stablecoin_repeg_enabled {
        anyhow::ensure!(
            execution.stablecoin_min_consensus_venues >= 1
                && execution.stablecoin_max_consensus_deviation_bps > Decimal::ZERO
                && (2..=4).contains(&execution.stablecoin_grid_levels)
                && execution.stablecoin_wall_multiple >= Decimal::ONE
                && execution.stablecoin_min_wall_notional > Decimal::ZERO
                && execution.stablecoin_grid_order_ttl_secs > 0,
            "stablecoin grid requires 2-4 levels, at least one consensus venue, positive peg/wall thresholds and a positive resting TTL"
        );
    }
    Ok(())
}

fn validate_scoring(scoring: &ScoringConfig) -> Result<()> {
    anyhow::ensure!(
        scoring.min_success_rate >= Decimal::ZERO
            && scoring.min_success_rate <= Decimal::ONE
            && scoring.min_fill_rate >= Decimal::ZERO
            && scoring.min_fill_rate <= Decimal::ONE,
        "scoring success and fill rates must be between 0 and 1"
    );
    anyhow::ensure!(
        scoring.min_expected_edge_bps >= Decimal::ZERO
            && scoring.miss_penalty_bps >= Decimal::ZERO
            && scoring.skip_penalty_bps >= Decimal::ZERO,
        "scoring edge and penalty values cannot be negative"
    );
    Ok(())
}

fn default_delayed_min_discount_bps() -> Decimal {
    Decimal::from(40)
}

fn default_delayed_max_discount_bps() -> Decimal {
    Decimal::from(150)
}

fn default_delayed_persistence_ticks() -> u32 {
    3
}

fn default_delayed_max_local_spread_bps() -> Decimal {
    Decimal::from(25)
}

fn default_stablecoin_min_consensus_venues() -> usize {
    3
}

fn default_stablecoin_max_consensus_deviation_bps() -> Decimal {
    Decimal::from(100)
}

fn default_stablecoin_maker_exit_max_age_secs() -> u64 { 900 }
fn default_stablecoin_grid_levels() -> usize { 3 }
fn default_stablecoin_wall_multiple() -> Decimal { Decimal::from(3) }
fn default_stablecoin_min_wall_notional() -> Decimal { Decimal::from(10_000) }
fn default_stablecoin_grid_order_ttl_secs() -> u64 { 300 }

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
        validate_delayed_execution(&self.execution)?;
        validate_scoring(&self.scoring)?;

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
        validate_delayed_execution(&execution)?;
        let scoring: ScoringConfig = serde_json::from_str(&self.scoring_json)?;
        validate_scoring(&scoring)?;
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
                    stablecoin_maker_exit: execution.stablecoin_maker_exit,
                    stablecoin_maker_exit_max_age_secs: execution
                        .stablecoin_maker_exit_max_age_secs,
                },
                delayed_exit: crate::config::DelayedExitConfig {
                    enabled: execution.delayed_exit_enabled,
                    stablecoin_repeg_enabled: execution.stablecoin_repeg_enabled,
                    stablecoin_min_consensus_venues: execution.stablecoin_min_consensus_venues,
                    stablecoin_max_consensus_deviation_bps: execution
                        .stablecoin_max_consensus_deviation_bps,
                    stablecoin_grid_levels: execution.stablecoin_grid_levels.clamp(2, 4),
                    stablecoin_wall_multiple: execution.stablecoin_wall_multiple,
                    stablecoin_min_wall_notional: execution.stablecoin_min_wall_notional,
                    stablecoin_grid_order_ttl_secs: execution.stablecoin_grid_order_ttl_secs,
                    min_entry_discount_bps: execution.delayed_min_entry_discount_bps,
                    max_entry_discount_bps: execution.delayed_max_entry_discount_bps,
                    persistence_ticks: execution.delayed_persistence_ticks,
                    max_local_spread_bps: execution.delayed_max_local_spread_bps,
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

#[cfg(test)]
mod execution_validation_tests {
    use super::*;

    /// A grid profile as the scanner preset builds one.
    fn grid_execution(style: &str, volatile_delayed: bool) -> ProfileExecutionRequest {
        serde_json::from_value(serde_json::json!({
            "max_concurrent_executions": 3,
            "execution_style": style,
            "maker_resting_ttl_ms": 1500,
            "maker_edge_exit_buffer_bps": "1",
            "maker_edge_exit_grace_polls": 2,
            "maker_improve_ticks": 1,
            "maker_reprice_ticks": 1,
            "hold_on_failed_sell": true,
            "auto_resell_held_breakeven": true,
            "breakeven_safety_bps": "3",
            "prevent_half_fills": true,
            "require_breakeven_edge": true,
            "max_held_positions": 3,
            "max_hold_secs": 432000,
            "hold_stop_loss_bps": "75",
            "hold_decay_to_stop": false,
            "hold_volatility_aware_stop": false,
            "hold_reverse_arb_netting": false,
            "hold_ladder_tranches": 0,
            "stablecoin_maker_exit": false,
            "stablecoin_maker_exit_max_age_secs": 900,
            "delayed_exit_enabled": volatile_delayed,
            "stablecoin_repeg_enabled": true,
            "stablecoin_min_consensus_venues": 1,
            "stablecoin_max_consensus_deviation_bps": "100",
            "stablecoin_grid_levels": 3,
            "stablecoin_wall_multiple": "3",
            "stablecoin_min_wall_notional": "1000",
            "stablecoin_grid_order_ttl_secs": 300,
            "delayed_min_entry_discount_bps": "10",
            "delayed_max_entry_discount_bps": "200",
            "delayed_persistence_ticks": 3,
            "delayed_max_local_spread_bps": "25",
            "triangles": [],
            "edge_sizing_max_multiplier": "1",
            "allow_derivative_instant_arb": false
        }))
        .expect("fixture must deserialize")
    }

    /// The grid is dispatched from the maker branch as well as the taker one,
    /// so rejecting maker here would refuse a profile the bot can actually run
    /// - and since this validator also runs on every *start*, a stored profile
    /// it rejects dies silently with no trades and no near-misses.
    #[test]
    fn the_stablecoin_grid_is_valid_under_taker_and_maker() {
        validate_delayed_execution(&grid_execution("taker", false))
            .expect("taker grid must validate");
        validate_delayed_execution(&grid_execution("maker", false))
            .expect("maker grid must validate");
    }

    /// The volatile delayed entry really is taker-only: it is dispatched from
    /// the taker branch alone, so accepting maker would store a profile whose
    /// strategy never runs.
    #[test]
    fn the_volatile_delayed_entry_is_still_taker_only() {
        validate_delayed_execution(&grid_execution("taker", true))
            .expect("taker delayed entry must validate");
        assert!(validate_delayed_execution(&grid_execution("maker", true)).is_err());
    }

    /// Triangular and carry dispatch neither strategy.
    #[test]
    fn a_style_that_runs_neither_strategy_is_rejected() {
        assert!(validate_delayed_execution(&grid_execution("triangular", false)).is_err());
    }
}
