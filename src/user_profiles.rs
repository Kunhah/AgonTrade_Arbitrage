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
    /// it overrides the base-asset `trade_size`. Optional - older clients
    /// without this field continue to size by `trade_size`.
    #[serde(default)]
    pub trade_notional_usd: Option<Decimal>,
    /// Decimal places to round the order quantity to (matches the venue's
    /// LOT_SIZE `stepSize`). Defaults to 4 if omitted by older clients.
    #[serde(default = "default_quantity_scale")]
    pub quantity_scale: u32,
    /// Slippage cushion in bps. Defaults to 10 if omitted by older clients
    /// that don't send it yet. This is the *requested* cushion; the executor
    /// floors it per liquidity family via `config::min_slippage_cushion_bps`,
    /// so thin alts widen further regardless of what the profile sends.
    #[serde(default = "default_slippage_tolerance_bps")]
    pub slippage_tolerance_bps: Decimal,
}

fn default_quantity_scale() -> u32 {
    4
}

fn default_slippage_tolerance_bps() -> Decimal {
    // Was 5 bps, too tight for anything but the majors: a 5 bps hedge IOC crosses
    // nothing once the book ticks past it, stranding the bought leg. The per-symbol
    // family floor raises this further for fast/thin symbols.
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
    /// Absent/`None` -> the bot's [`DEFAULT_SHADOW_LATENCY_MS`]. Ignored live.
    #[serde(default)]
    pub shadow_latency_ms: Option<u64>,
    pub symbols: Vec<ExchangeSymbolBindingRequest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileExecutionRequest {
    pub max_concurrent_executions: usize,
    /// Maker or Taker. Maker mode routes opportunities through the post-only
    /// maker-then-hedge path, and is what the dashboard picks for every new
    /// bot.
    ///
    /// Absent -> Taker, deliberately *not*
    /// [`crate::config::ExecutionStyle::default()`] (which is Maker). Stored
    /// profile JSON that predates this field belongs to bots that have been
    /// running as takers; inheriting the new default would silently restyle
    /// someone else's live bot. New profiles always carry an explicit style,
    /// so this only ever applies to that legacy JSON.
    #[serde(default = "legacy_execution_style")]
    pub execution_style: crate::config::ExecutionStyle,
    /// How long (ms) a resting maker order may sit before it's cancelled.
    /// Only used in Maker mode. Default 1500 - short, since the cross-venue
    /// edge it was posted against is only valid while both books hold.
    #[serde(default = "default_maker_ttl_ms")]
    pub maker_resting_ttl_ms: u64,
    /// Hysteresis buffer (bps) on the maker edge re-check - the cross-venue
    /// edge must go negative by this much before a resting order is cancelled,
    /// so sub-bp flicker doesn't kill it before it can fill. Only used in
    /// Maker mode. Default 0.5.
    #[serde(default = "default_maker_edge_exit_buffer_bps")]
    pub maker_edge_exit_buffer_bps: Decimal,
    /// How many consecutive polls the maker edge must read as gone before the
    /// resting order is cancelled - absorbs a single transient hedge-feed tick.
    /// Only used in Maker mode. Default 2.
    #[serde(default = "default_maker_edge_exit_grace_polls")]
    pub maker_edge_exit_grace_polls: u32,
    /// Queue-priority improvement (ticks) for the resting maker order: post
    /// this many ticks inside the touch to jump the FIFO queue while staying
    /// post-only. Edge is re-accounted against the improved price. Only used
    /// in Maker mode. Default 1.
    #[serde(default = "default_maker_improve_ticks")]
    pub maker_improve_ticks: u32,
    /// Repricing threshold (ticks): when the maker venue's touch runs away
    /// from a resting order by this many ticks, cancel the remainder and
    /// repost at the fresh touch so it keeps a fillable position. Essential
    /// for volatile pairs; near-inert on stablecoins. Edge-guarded and
    /// TTL-bounded. `0` disables. Only used in Maker mode. Default 2.
    #[serde(default = "default_maker_reprice_ticks")]
    pub maker_reprice_ticks: u32,
    /// Hold-on-failed-sell strategy. Default true: on a missed sell the bot
    /// parks the bought inventory and lets the auto-resell loop exit it at a
    /// profit rather than realizing a hedge loss. Bounded by
    /// `max_held_positions` + the per-symbol open-notional risk cap.
    #[serde(default = "default_true")]
    pub hold_on_failed_sell: bool,
    /// Auto-resell held positions when the venue's bid recovers enough
    /// to cover both fees. Default true - meaningless when
    /// `hold_on_failed_sell` is false.
    #[serde(default = "default_true")]
    pub auto_resell_held_breakeven: bool,
    /// Extra bps above pure breakeven to require before firing the
    /// deferred resell. Default 3 - so each held position exits at a small
    /// real profit instead of a bare breakeven that a tick of slippage could
    /// flip into a loss.
    #[serde(default = "default_breakeven_safety_bps")]
    pub breakeven_safety_bps: Decimal,
    /// Pre-trade re-check the sell venue's bid alongside the buy
    /// venue's ask to prevent half-fills before they happen. Default
    /// true - adds zero latency (in-memory check) and meaningfully
    /// reduces the hedge/hold rate.
    #[serde(default = "default_true")]
    pub prevent_half_fills: bool,
    /// Reject opportunities whose `net_edge - 2*slippage_cushion < 0`
    /// (mathematically guaranteed loss even at perfect fills). Default
    /// true - the safer policy.
    #[serde(default = "default_true")]
    pub require_breakeven_edge: bool,
    /// Max held positions per (symbol, venue). Falls back to hedging
    /// when the cap is reached. Default 10 - higher so a run of missed
    /// sells holds (and resells at a profit) instead of hedging at a loss;
    /// the per-symbol open-notional risk cap is the real backstop.
    #[serde(default = "default_max_held")]
    pub max_held_positions: usize,
    /// Force-exit a held position at market once it's been parked this long
    /// (seconds), even at a loss, to free locked capital. Default 3600 (1h).
    /// 0 disables the age bound.
    #[serde(default = "default_max_hold_secs")]
    pub max_hold_secs: u64,
    /// Force-exit a held position at market if the venue's bid drops this
    /// many bps below the price paid (stop-loss). Default 50. 0 disables.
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
    /// Held-position exit: rest the stablecoin grid's sell one tick before the
    /// resistance wall instead of taking the bid when it arrives, so both legs
    /// of the round trip pay the maker rate. Costs fill certainty. Defaults to
    /// on; see [`crate::config::HoldExitConfig::stablecoin_maker_exit`] for why
    /// it is not merely an optimization on a thin book. Profiles stored before
    /// this default changed deserialize as `true` along with everything else -
    /// the backstops that force a taker exit are unaffected.
    #[serde(default = "default_stablecoin_maker_exit")]
    pub stablecoin_maker_exit: bool,
    /// Seconds a resting maker exit may work before the position takes the bid
    /// instead. Counted from when the position was opened.
    #[serde(default = "default_stablecoin_maker_exit_max_age_secs")]
    pub stablecoin_maker_exit_max_age_secs: u64,
    /// Age backstop for grid inventory, in seconds, replacing the volatile
    /// `max_hold_secs` for those positions. Days rather than an hour: a pegged
    /// pair revisits its resistance on its own schedule. `0` disables it.
    #[serde(default = "default_stablecoin_max_hold_secs")]
    pub stablecoin_max_hold_secs: u64,
    /// Opt-in volatile buy-now/sell-later entries.
    #[serde(default)]
    pub delayed_exit_enabled: bool,
    /// Opt-in stablecoin discount/repeg entries. Kept separate from volatile
    /// delayed entries so the additional issuer risk is explicit.
    #[serde(default)]
    pub stablecoin_repeg_enabled: bool,
    #[serde(default = "default_stablecoin_min_consensus_venues")]
    pub stablecoin_min_consensus_venues: usize,
    #[serde(default = "default_stablecoin_max_consensus_deviation_bps")]
    pub stablecoin_max_consensus_deviation_bps: Decimal,
    /// Equal capital buckets used by the stablecoin support grid (2-4).
    #[serde(default = "default_stablecoin_grid_levels")]
    pub stablecoin_grid_levels: usize,
    /// Minimum L2 wall size relative to median visible level notional.
    #[serde(default = "default_stablecoin_wall_multiple")]
    pub stablecoin_wall_multiple: Decimal,
    /// Absolute quote-notional floor for a support/resistance wall.
    #[serde(default = "default_stablecoin_min_wall_notional")]
    pub stablecoin_min_wall_notional: Decimal,
    /// Maximum lifetime of each post-only support order.
    #[serde(default = "default_stablecoin_grid_order_ttl_secs")]
    pub stablecoin_grid_order_ttl_secs: u64,
    /// Refuse a grid entry whose exit needs a larger move than the pair has
    /// recently made. Defaults to on; see
    /// [`crate::config::DelayedExitConfig::stablecoin_require_observed_range`].
    /// Stored profiles written before this existed deserialize as `true`, which
    /// is the safe direction: the setting only ever removes entries that were
    /// asking the market for a move it has not been making.
    #[serde(default = "default_stablecoin_require_observed_range")]
    pub stablecoin_require_observed_range: bool,
    /// Lookback for that range measurement, in seconds. Defaults to one day;
    /// see [`crate::config::DelayedExitConfig::stablecoin_range_window_secs`]
    /// for why this needs to be read against the hold horizon rather than set
    /// to whatever feels responsive.
    #[serde(default = "default_stablecoin_range_window_secs")]
    pub stablecoin_range_window_secs: u64,
    #[serde(default = "default_delayed_min_discount_bps")]
    pub delayed_min_entry_discount_bps: Decimal,
    #[serde(default = "default_delayed_max_discount_bps")]
    pub delayed_max_entry_discount_bps: Decimal,
    #[serde(default = "default_delayed_persistence_ticks")]
    pub delayed_persistence_ticks: u32,
    #[serde(default = "default_delayed_max_local_spread_bps")]
    pub delayed_max_local_spread_bps: Decimal,
    /// The same limit for the stablecoin grid, which earns the touch spread
    /// rather than paying it. See
    /// [`crate::config::DelayedExitConfig::stablecoin_max_local_spread_bps`].
    #[serde(default = "default_stablecoin_max_local_spread_bps")]
    pub stablecoin_max_local_spread_bps: Decimal,
    /// Triangular cycle definitions. Only meaningful when `execution_style`
    /// is `triangular`. Absent/empty for taker/maker profiles.
    #[serde(default)]
    pub triangles: Vec<ProfileTriangleRequest>,
    /// Edge-proportional sizing cap: an opportunity whose net edge is Nx its
    /// entry bar trades up to `min(N, this)` x the base notional. Still
    /// clamped by displayed depth, venue filters and `max_trade_usd`. `1`
    /// (the default for profiles that don't set it) keeps the legacy flat
    /// sizing.
    #[serde(default = "default_edge_sizing_max_multiplier")]
    pub edge_sizing_max_multiplier: Decimal,
    /// Master switch for adaptive allocation (edge-proportional sizing plus
    /// the learned per-route multiplier, bounded to 0.1x..5x the base
    /// amount). Absent on profiles written before the switch existed, where
    /// the intent was carried by `edge_sizing_max_multiplier > 1` - so that
    /// is what an absent value falls back to, and those bots keep behaving as
    /// their operator set them up.
    #[serde(default)]
    pub adaptive_allocation_enabled: Option<bool>,
    /// Escape hatch: let derivative (perp/futures) venues pair in instant
    /// taker/maker arb. Default **false** - a spot↔perp gap is basis, not
    /// capturable-now edge (see `ExecutionConfig::allow_derivative_instant_arb`).
    #[serde(default)]
    pub allow_derivative_instant_arb: bool,
    /// Size two-leg taker trades off cached L2 depth rather than the displayed
    /// touch size. Default **false**; see
    /// `ExecutionConfig::depth_sizing_enabled` for what it changes.
    #[serde(default)]
    pub depth_sizing_enabled: bool,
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

/// Execution style for stored profile JSON that has no `execution_style` at
/// all. Those rows predate the field and belong to taker bots, so they keep
/// Taker even though [`crate::config::ExecutionStyle::default()`] is now
/// Maker; a saved bot must never change how it trades because the default
/// moved.
fn legacy_execution_style() -> crate::config::ExecutionStyle {
    crate::config::ExecutionStyle::Taker
}

fn default_maker_edge_exit_buffer_bps() -> Decimal {
    rust_decimal_macros::dec!(0.5)
}

fn default_maker_edge_exit_grace_polls() -> u32 {
    2
}

fn default_maker_improve_ticks() -> u32 {
    1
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

/// Generous, but still a limit: a book quoting a 500 bps spread is abandoned,
/// not an opportunity. See
/// `DelayedExitConfig::stablecoin_max_local_spread_bps`.
fn default_stablecoin_max_local_spread_bps() -> Decimal {
    Decimal::from(60)
}

fn default_stablecoin_min_consensus_venues() -> usize {
    3
}

fn default_stablecoin_max_consensus_deviation_bps() -> Decimal {
    Decimal::from(100)
}

/// On. See `HoldExitConfig::stablecoin_maker_exit`.
fn default_stablecoin_maker_exit() -> bool {
    true
}
/// One day. See `HoldExitConfig::stablecoin_maker_exit_max_age_secs`: fifteen
/// minutes cancelled the resting exit long before a thin pair's next fill.
fn default_stablecoin_maker_exit_max_age_secs() -> u64 {
    86_400
}
/// Three days. See `HoldExitConfig::stablecoin_max_hold_secs`.
fn default_stablecoin_max_hold_secs() -> u64 {
    259_200
}
fn default_stablecoin_grid_levels() -> usize {
    3
}
fn default_stablecoin_wall_multiple() -> Decimal {
    Decimal::from(3)
}
fn default_stablecoin_min_wall_notional() -> Decimal {
    Decimal::from(10_000)
}
/// One hour. See `DelayedExitConfig::stablecoin_grid_order_ttl_secs`: on a pair
/// that fills a few times a day, re-posting every five minutes throws away the
/// queue position that is most of the edge.
fn default_stablecoin_grid_order_ttl_secs() -> u64 {
    3_600
}
fn default_stablecoin_require_observed_range() -> bool {
    true
}
/// One day, matching the doc on the field and on
/// `DelayedExitConfig::stablecoin_range_window_secs`. The window used to be
/// held short because the slide-versus-swing guard depended on the high being
/// recent; the forward-swing statistic that replaced it holds up over any
/// lookback, so the window now matches the strategy's hold horizon instead of
/// the measurement's weakness.
fn default_stablecoin_range_window_secs() -> u64 {
    86_400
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
            matches!(
                execution.execution_style,
                crate::config::ExecutionStyle::Taker
            ),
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
            && execution.delayed_max_entry_discount_bps >= execution.delayed_min_entry_discount_bps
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
                && execution.stablecoin_grid_order_ttl_secs > 0
                && execution.stablecoin_max_local_spread_bps > Decimal::ZERO,
            "stablecoin grid requires 2-4 levels, at least one consensus venue, positive peg/wall thresholds, a positive resting TTL and a positive local-spread limit"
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

fn single_pair_stablecoin_grid(
    symbols: &[ProfileSymbolRequest],
    execution: &ProfileExecutionRequest,
) -> bool {
    execution.stablecoin_repeg_enabled
        && symbols.len() == 1
        && symbols
            .iter()
            .all(|symbol| crate::config::is_stable_pair(&symbol.symbol))
}

impl CreateArbitrageProfileRequest {
    pub fn into_stored(self, user_id: &str) -> Result<StoredArbitrageProfile> {
        // A stablecoin repeg grid is a same-venue, single-pair strategy. It can
        // run with a single exchange account even though ordinary arbitrage still
        // needs at least two venues to form a cross-venue edge.
        let single_pair_stablecoin_grid =
            single_pair_stablecoin_grid(&self.symbols, &self.execution);
        if !single_pair_stablecoin_grid && self.exchanges.len() < 2 {
            return Err(anyhow!(
                "an arbitrage profile must include at least two exchanges"
            ));
        }
        if self.symbols.is_empty() {
            return Err(anyhow!(
                "an arbitrage profile must include at least one symbol"
            ));
        }
        if single_pair_stablecoin_grid && self.exchanges.is_empty() {
            return Err(anyhow!(
                "a single-pair stablecoin grid profile must include at least one exchange"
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
        // Paper trading lives in metadata.paper_trading (jsonb, so no migration). When
        // true the bot wraps every venue in a shadow decorator: fills are simulated
        // against the real book and no order is placed, regardless of mode.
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
                    // record yet - defaulting None routes the factory to Arbitrum.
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
                maker_edge_exit_buffer_bps: execution.maker_edge_exit_buffer_bps,
                maker_edge_exit_grace_polls: execution.maker_edge_exit_grace_polls,
                maker_improve_ticks: execution.maker_improve_ticks,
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
                    stablecoin_max_hold_secs: execution.stablecoin_max_hold_secs,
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
                    stablecoin_range_window_secs: execution.stablecoin_range_window_secs.max(60),
                    stablecoin_require_observed_range: execution.stablecoin_require_observed_range,
                    min_entry_discount_bps: execution.delayed_min_entry_discount_bps,
                    max_entry_discount_bps: execution.delayed_max_entry_discount_bps,
                    persistence_ticks: execution.delayed_persistence_ticks,
                    max_local_spread_bps: execution.delayed_max_local_spread_bps,
                    stablecoin_max_local_spread_bps: execution.stablecoin_max_local_spread_bps,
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
                adaptive_allocation_enabled: execution
                    .adaptive_allocation_enabled
                    .unwrap_or(execution.edge_sizing_max_multiplier > Decimal::ONE),
                allow_derivative_instant_arb: execution.allow_derivative_instant_arb,
                depth_sizing_enabled: execution.depth_sizing_enabled,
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
        ExchangeType::BybitFutures => "BybitFutures",
        ExchangeType::Pacifica => "Pacifica",
        ExchangeType::Coinbase => "Coinbase",
        ExchangeType::MEXC => "MEXC",
        ExchangeType::MEXCFutures => "MEXCFutures",
        ExchangeType::OKX => "OKX",
        ExchangeType::BloFin => "BloFin",
        ExchangeType::Kraken => "Kraken",
        ExchangeType::KrakenFutures => "KrakenFutures",
        ExchangeType::KuCoin => "KuCoin",
        ExchangeType::CoinEx => "CoinEx",
        ExchangeType::CoinW => "CoinW",
        ExchangeType::Gate => "Gate",
        ExchangeType::Bitget => "Bitget",
        ExchangeType::HTX => "HTX",
        ExchangeType::Bitfinex => "Bitfinex",
        ExchangeType::Bitstamp => "Bitstamp",
        ExchangeType::Gemini => "Gemini",
        ExchangeType::CryptoCom => "CryptoCom",
        ExchangeType::BingX => "BingX",
        ExchangeType::BitMart => "BitMart",
        ExchangeType::Poloniex => "Poloniex",
        ExchangeType::XT => "XT",
        ExchangeType::WhiteBIT => "WhiteBIT",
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
/// Exchange accounts are read from the shared AgonTrade Vault
/// (`public.credential_vault`), where the trading bot stores its broker as a
/// **snake_case slug** (`binance_spot`, `okx`, `gmx_v2`, ...). The arbitrage
/// engine, however, keys off the canonical **PascalCase** `ExchangeType` names
/// (`BinanceSpot`, `OKX`, `GmxV2`). Without normalization, a credential the user
/// connects through the standard Vault flow would list here but fail to parse -
/// so this maps every known Vault slug (and the canonical name itself) onto the
/// `ExchangeType` variant, falling back to the input unchanged when unknown
/// (e.g. Deribit, which the arbitrage engine doesn't support). A slug that
/// lands in the fallback fails later in `parse_exchange_type`, so every
/// supported venue must be listed here.
pub fn canonical_exchange_type(raw: &str) -> String {
    let key = raw.trim().to_ascii_lowercase().replace(['-', ' '], "_");
    let canonical = match key.as_str() {
        "binancespot" | "binance_spot" | "binance" => "BinanceSpot",
        "binancefutures" | "binance_futures" => "BinanceFutures",
        "bybit" => "Bybit",
        "bybitfutures" | "bybit_futures" | "bybit_linear" => "BybitFutures",
        "pacifica" | "solana_perps" | "solanaperps" => "Pacifica",
        "coinbase" | "coinbase_pro" | "coinbase_advanced" => "Coinbase",
        "mexc" => "MEXC",
        "mexcfutures" | "mexc_futures" | "mexc_contract" => "MEXCFutures",
        "okx" => "OKX",
        "blofin" => "BloFin",
        "kraken" | "kraken_spot" => "Kraken",
        "krakenfutures" | "kraken_futures" => "KrakenFutures",
        "kucoin" => "KuCoin",
        "coinex" => "CoinEx",
        "coinw" => "CoinW",
        "gate" | "gateio" | "gate_io" => "Gate",
        "bitget" | "bitget_spot" => "Bitget",
        "htx" | "huobi" => "HTX",
        "bitfinex" => "Bitfinex",
        "bitstamp" => "Bitstamp",
        "gemini" => "Gemini",
        "cryptocom" | "crypto_com" | "crypto.com" => "CryptoCom",
        "bingx" => "BingX",
        "bitmart" => "BitMart",
        "poloniex" => "Poloniex",
        "xt" | "xt_com" | "xt.com" => "XT",
        "whitebit" => "WhiteBIT",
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
        "BybitFutures" => Ok(ExchangeType::BybitFutures),
        "Pacifica" => Ok(ExchangeType::Pacifica),
        "Coinbase" => Ok(ExchangeType::Coinbase),
        "MEXC" => Ok(ExchangeType::MEXC),
        "MEXCFutures" => Ok(ExchangeType::MEXCFutures),
        "OKX" => Ok(ExchangeType::OKX),
        "BloFin" => Ok(ExchangeType::BloFin),
        "Kraken" => Ok(ExchangeType::Kraken),
        "KrakenFutures" => Ok(ExchangeType::KrakenFutures),
        "KuCoin" => Ok(ExchangeType::KuCoin),
        "CoinEx" => Ok(ExchangeType::CoinEx),
        "CoinW" => Ok(ExchangeType::CoinW),
        "Gate" => Ok(ExchangeType::Gate),
        "Bitget" => Ok(ExchangeType::Bitget),
        "HTX" => Ok(ExchangeType::HTX),
        "Bitfinex" => Ok(ExchangeType::Bitfinex),
        "Bitstamp" => Ok(ExchangeType::Bitstamp),
        "Gemini" => Ok(ExchangeType::Gemini),
        "CryptoCom" => Ok(ExchangeType::CryptoCom),
        "BingX" => Ok(ExchangeType::BingX),
        "BitMart" => Ok(ExchangeType::BitMart),
        "Poloniex" => Ok(ExchangeType::Poloniex),
        "XT" => Ok(ExchangeType::XT),
        "WhiteBIT" => Ok(ExchangeType::WhiteBIT),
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

    /// Maker is the default style for anything that doesn't name one, but
    /// profile JSON stored before `execution_style` existed belongs to bots
    /// that have always crossed the spread. A plain `#[serde(default)]` here
    /// would restyle those bots the moment the default moved, so the absent
    /// case is pinned to Taker on purpose.
    #[test]
    fn profile_json_without_an_execution_style_stays_taker() {
        assert_eq!(
            crate::config::ExecutionStyle::default(),
            crate::config::ExecutionStyle::Maker
        );

        let mut raw =
            serde_json::to_value(grid_execution("taker", false)).expect("fixture must serialize");
        raw.as_object_mut()
            .expect("fixture is an object")
            .remove("execution_style")
            .expect("fixture carries a style to remove");

        let legacy: ProfileExecutionRequest =
            serde_json::from_value(raw).expect("legacy JSON must still deserialize");
        assert_eq!(legacy.execution_style, crate::config::ExecutionStyle::Taker);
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

    #[test]
    fn a_single_pair_stablecoin_grid_allows_one_exchange() {
        let profile = CreateArbitrageProfileRequest {
            profile_id: None,
            name: "stablecoin repeg".to_string(),
            description: None,
            is_active: true,
            symbols: vec![ProfileSymbolRequest {
                symbol: "USDC/USDT".to_string(),
                min_edge_bps: Decimal::from(5),
                max_quote_age_ms: 1_000,
                price_scale: 5,
                trade_size: Decimal::from(100),
                trade_notional_usd: None,
                quantity_scale: 0,
                slippage_tolerance_bps: Decimal::from(10),
            }],
            exchanges: vec![ProfileExchangeRequest {
                account_id: Uuid::new_v4(),
                exchange_id: "binance".to_string(),
                taker_fee_bps: Decimal::from(5),
                maker_fee_bps: None,
                poll_every_ms: 250,
                shadow_latency_ms: None,
                symbols: vec![ExchangeSymbolBindingRequest {
                    canonical_symbol: "USDC/USDT".to_string(),
                    exchange_symbol: "USDCUSDT".to_string(),
                }],
            }],
            execution: grid_execution("maker", false),
            scoring: serde_json::from_value(serde_json::json!({
                "min_success_rate": "0.5",
                "min_expected_edge_bps": "0",
                "miss_penalty_bps": "0",
                "warmup_attempts": 5,
                "require_breakeven_edge": true,
                "min_fill_rate": "0.1",
                "skip_penalty_bps": "0",
                "stats_half_life_secs": 1800
            }))
            .expect("scoring fixture must deserialize"),
            metadata: None,
        };

        profile
            .into_stored("user-42")
            .expect("single-pair stablecoin grid should validate");
    }

    /// The dashboard/bot contract for the retuned grid, exercised end to end.
    ///
    /// The dashboard writes this profile as snake_case JSON and the bot reads it
    /// back here; nothing type-checks across that boundary, so a renamed or
    /// forgotten key degrades silently to a default rather than failing. That is
    /// not hypothetical - the four settings below were, until recently, dropped
    /// by the dashboard's own API layer between the form and this JSON, so every
    /// grid ran on bot defaults no matter what the operator had configured. This
    /// pins the keys and asserts the values arrive intact.
    #[test]
    fn the_dashboards_retuned_grid_json_reaches_the_bot_intact() {
        let execution: ProfileExecutionRequest = serde_json::from_value(serde_json::json!({
            "max_concurrent_executions": 3,
            "execution_style": "maker",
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
            "stablecoin_repeg_enabled": true,
            "stablecoin_min_consensus_venues": 1,
            "stablecoin_max_consensus_deviation_bps": "100",
            "stablecoin_grid_levels": 3,
            "stablecoin_wall_multiple": "3",
            "stablecoin_min_wall_notional": "10000",
            "delayed_min_entry_discount_bps": "40",
            "delayed_max_entry_discount_bps": "200",
            "delayed_persistence_ticks": 3,
            "delayed_max_local_spread_bps": "25",
            // The four the retune button writes.
            "stablecoin_grid_order_ttl_secs": 3600,
            "stablecoin_maker_exit": true,
            "stablecoin_maker_exit_max_age_secs": 86400,
            "stablecoin_max_local_spread_bps": "60",
        }))
        .expect("the dashboard's grid JSON must deserialize");

        assert_eq!(execution.stablecoin_grid_order_ttl_secs, 3600);
        assert!(execution.stablecoin_maker_exit);
        assert_eq!(execution.stablecoin_maker_exit_max_age_secs, 86_400);
        assert_eq!(execution.stablecoin_max_local_spread_bps, Decimal::from(60));
        // The volatile path keeps its own, tighter limit - one number could not
        // mean "cost I pay to cross" and "spread I earn by resting" at once.
        assert_eq!(execution.delayed_max_local_spread_bps, Decimal::from(25));
        validate_delayed_execution(&execution).expect("the retuned grid must validate");
    }

    /// A profile stored before these keys existed must not silently disable the
    /// strategy: omitted keys take the bot's shipped defaults, which are the
    /// same values the retune button writes.
    #[test]
    fn a_profile_written_before_the_retune_defaults_to_the_new_values() {
        let execution = grid_execution("maker", false);
        assert_eq!(execution.stablecoin_max_local_spread_bps, Decimal::from(60));
        // `grid_execution` pins maker-exit off explicitly, so assert the serde
        // default separately rather than through that fixture.
        #[derive(serde::Deserialize)]
        struct Probe {
            #[serde(default = "default_stablecoin_maker_exit")]
            stablecoin_maker_exit: bool,
            #[serde(default = "default_stablecoin_maker_exit_max_age_secs")]
            stablecoin_maker_exit_max_age_secs: u64,
            #[serde(default = "default_stablecoin_grid_order_ttl_secs")]
            stablecoin_grid_order_ttl_secs: u64,
        }
        let bare: Probe = serde_json::from_value(serde_json::json!({}))
            .expect("every retuned key must carry a default");
        assert!(bare.stablecoin_maker_exit);
        assert_eq!(bare.stablecoin_maker_exit_max_age_secs, 86_400);
        assert_eq!(bare.stablecoin_grid_order_ttl_secs, 3_600);
    }

    /// Triangular and carry dispatch neither strategy.
    #[test]
    fn a_style_that_runs_neither_strategy_is_rejected() {
        assert!(validate_delayed_execution(&grid_execution("triangular", false)).is_err());
    }
}
